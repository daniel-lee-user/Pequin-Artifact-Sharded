#include "seq_scan_executor.h"
#include "index_scan_executor.h"
#include "join_executor.h"
#include "predicate_evaluator.h"
#include "../storage/table/table.h"
#include "../storage/table/row_key_utils.h"
#include "../type/value_factory.h"
#include "../../../common/table_kv_encoder.h"
#include <iostream>
#include <algorithm>

namespace sharddb {
namespace executor {

// ---------------------------------------------------------------------------
// Helper: EvaluatePredicate
// ---------------------------------------------------------------------------
bool SeqScanExecutor::EvaluatePredicate(
    const storage::Row* row,
    const catalog::TableSchema* schema) const {
  if (!plan_->HasPredicateExpression()) return true;
  return PredicateEvaluator::Evaluate(row, schema, plan_->GetPredicateExpression());
}

// ---------------------------------------------------------------------------
// Helper: EncodeRowPK — encode a row's PK columns for the read set
// ---------------------------------------------------------------------------
std::string SeqScanExecutor::EncodeRowPK(
    const storage::Row* row,
    const std::string& table_name,
    const std::vector<uint32_t>& pk_columns) {
  std::vector<std::string> pk_strs;
  pk_strs.reserve(pk_columns.size());
  for (uint32_t col : pk_columns) {
    pk_strs.push_back(row->GetValue(col).ToString());
  }
  return EncodeTableRow(table_name, pk_strs);
}

// ---------------------------------------------------------------------------
// Helper: AddMatchingRow — predicate check + read-set + dep-set management
// ---------------------------------------------------------------------------
bool SeqScanExecutor::AddMatchingRow(
    const std::shared_ptr<const storage::Row>& row,
    const catalog::TableSchema* schema,
    const std::string& table_name,
    const std::vector<uint32_t>& pk_columns,
    pequinstore::QueryReadSetMgr* read_set_mgr,
    std::vector<std::shared_ptr<const storage::Row>>& out_rows) const {

  if (!EvaluatePredicate(row.get(), schema)) return false;

  out_rows.push_back(row);

  if (read_set_mgr) {
    const Timestamp& row_time = row->GetVersionTimestamp();
    std::string encoded = EncodeRowPK(row.get(), table_name, pk_columns);
    read_set_mgr->AddToReadSet(std::move(encoded), row_time);
    if (!row->IsCommitted() && !row->GetTxnDigest().empty()) {
      read_set_mgr->AddToDepSet(row->GetTxnDigest(), row_time);
    } else if(!row->IsCommitted()) {
      Panic("row is not committed & no txn digest");
    }
  }
  return true;
}

ExecutionResult SeqScanExecutor::Execute(const QueryContext& context) {
  if (!plan_ || !catalog_) {
    return ExecutionResult::Error(Status::ExecutionError("Invalid plan or catalog"));
  }
  Debug("Executing seq scan plan for query %s", context.getQueryStr().c_str());

  // Check if we have child plans (e.g., from a JOIN)
  const auto& children = plan_->GetChildren();
  if (!children.empty()) {
    return ExecuteWithChild(context, children[0].get());
  }

  // Normal table scan path
  const std::string& table_name = plan_->GetTableName();
  
  auto* table_entry = catalog_->GetTable(table_name);
  if (!table_entry) {
    return ExecutionResult::Error(Status::TableNotFound(table_name));
  }

  const auto* schema = table_entry->GetSchema();
  auto* table = table_entry->GetTable();
  const auto& pk_columns = table_entry->GetPrimaryKeyColumns();
  const VersionId& version_id = context.GetVersionId();

  // Prepare column projection.
  // We only build the column_names list here; the actual physical-to-projected
  // mapping is handled lazily via BuildProjectionMap()/GetProjectedValue() at
  // serialization time, since we return zero-copy row_ptr results.
  std::vector<std::string> column_names;
  const auto& projection_cols = plan_->GetProjectionColumns();
  
  if (plan_->IsSelectAll()) {
    const auto& columns = schema->GetColumns();
    column_names.reserve(columns.size());
    for (size_t i = 0; i < columns.size(); ++i) {
      column_names.push_back(columns[i].name);
    }
  } else {
    column_names.reserve(projection_cols.size());
    for (const auto& col_name : projection_cols) {
      int col_idx = schema->GetColumnIndex(col_name);
      if (col_idx < 0) {
        return ExecutionResult::Error(
            Status::SchemaMismatch("Column '" + col_name + "' does not exist in table"));
      }
      column_names.push_back(col_name);
    }
  }

  std::vector<std::shared_ptr<const storage::Row>> matching_rows;
  auto* read_set_mgr = context.GetMutableQueryReadSetMgr();
  const bool perform_find_snapshot = context.HasSnapshotMgr();
  const bool perform_read_on_snapshot = context.IsSnapshotRead();
  assert(!(perform_find_snapshot && perform_read_on_snapshot));

  // =======================================================================
  // Mode 1: Eager + FindSnapshot (SnapshotMgr set, SnapshotRead false)
  // Matches Peloton eagerPlusSnapshot: read-path visibility plus snapshot
  // discovery in the same version-chain walk.
  // =======================================================================
  if (perform_find_snapshot && !perform_read_on_snapshot) {
    const auto* read_prepared_pred = context.GetReadPreparedPred();
    size_t snapshot_prepared_k = context.GetSnapshotPreparedK();

    bool found_committed = false;
    size_t num_prepared_iters = 0;

    table->ForEachKeyVersions(version_id, [&](const std::string& key, std::shared_ptr<const storage::Row> row, bool is_first) -> bool {
      // Per-key state (reset on first version of each key). Must run before any
      // early return below, or a key whose first version is skipped inherits the
      // previous key's state.
      if (is_first) {
        found_committed = false;
        num_prepared_iters = 0;
      }

      if (row->IsForceMaterialized()) return false;
      const Timestamp& row_time = row->GetVersionTimestamp();

      if (row->IsCommitted()) {
        found_committed = true;
        if (context.CollectSnapshotSources() && context.HasSnapshotMgr()) {
          context.AddSnapshotEvidence(table, key, row->GetTxnDigest(), row_time, true);
        }
        // Explicit tombstone suppression: if the first visible committed
        // version is a delete marker, stop and return no row for this key.
        if (row->IsDeleted()) {
          return true;
        }
        // Row visibility: first committed version is visible
        AddMatchingRow(row, schema, table_name, pk_columns, read_set_mgr, matching_rows);
        return true;  // done with this key
      }

      // Prepared version
      if (found_committed) return true;

      const std::string& txn_digest = row->GetTxnDigest();
      bool should_add = !txn_digest.empty() &&
                        num_prepared_iters < snapshot_prepared_k &&
                        read_prepared_pred && (*read_prepared_pred)(txn_digest);
      if (should_add) {
        num_prepared_iters++;
        if (context.CollectSnapshotSources() && context.HasSnapshotMgr()) {
          context.AddSnapshotEvidence(table, key, txn_digest, row_time, false);
        }

        if (num_prepared_iters == 1) {
          // Explicit tombstone suppression: if the first visible prepared
          // version is a delete marker, stop and return no row for this key.
          if (row->IsDeleted()) {
            return true;
          }
          AddMatchingRow(row, schema, table_name, pk_columns, read_set_mgr, matching_rows);
        }
      }
      return num_prepared_iters >= snapshot_prepared_k;
    });

    std::sort(matching_rows.begin(), matching_rows.end(),
      [&pk_columns](const std::shared_ptr<const storage::Row>& a, const std::shared_ptr<const storage::Row>& b) {
        for (uint32_t col : pk_columns) {
          auto val_a = a->GetValue(col);
          auto val_b = b->GetValue(col);
          if (val_a.CompareLessThan(val_b) == sharddb::CmpBool::CmpTrue) return true;
          if (val_b.CompareLessThan(val_a) == sharddb::CmpBool::CmpTrue) return false;
        }
        return false;
      });

    auto result = ExecutionResult::SelectSuccessFromRows(
        std::move(matching_rows), std::move(column_names), schema);
    if (context.CollectSnapshotSources()) {
      result.snapshot_source_rows.reserve(result.result_rows.size());
      for (const auto& rr : result.result_rows) {
        if (rr.row_ptr) {
          std::string pk = storage::SerializeKey(*rr.row_ptr, schema, pk_columns);
          result.snapshot_source_rows.push_back({table, std::move(pk)});
        }
      }
    }
    if(result.result_rows.size() == 0) {
      Warning("Seq Scan Find Snapshot: Result row size is empty");
    }
    return result;
  }

  // =======================================================================
  // Mode 2: MaterializedSnapshot — committed always visible, prepared only
  //         if txn_digest is in snapshot set
  // =======================================================================
  if (perform_read_on_snapshot) {
    const auto* snapshot_set = context.GetSnapshotSet();

    table->ForEachKeyVersions(version_id, [&](const std::string& /*key*/, std::shared_ptr<const storage::Row> row, bool /*is_first*/) -> bool {
      if (!row->IsCommitted()) {
        const std::string& txn_digest = row->GetTxnDigest();
        if (txn_digest.empty() || !snapshot_set ||
            snapshot_set->find(txn_digest) == snapshot_set->end()) {
          return false;  // not visible, continue to next version
        }
      }
      // Explicit tombstone suppression: if the first visible version is a
      // delete marker, stop and return no row for this key.
      if (row->IsDeleted()) {
        return true;
      }
      AddMatchingRow(row, schema, table_name, pk_columns, read_set_mgr, matching_rows);
      return true;  // done — first visible version
    });

    std::sort(matching_rows.begin(), matching_rows.end(),
      [&pk_columns](const std::shared_ptr<const storage::Row>& a, const std::shared_ptr<const storage::Row>& b) {
        for (uint32_t col : pk_columns) {
          auto val_a = a->GetValue(col);
          auto val_b = b->GetValue(col);
          if (val_a.CompareLessThan(val_b) == sharddb::CmpBool::CmpTrue) return true;
          if (val_b.CompareLessThan(val_a) == sharddb::CmpBool::CmpTrue) return false;
        }
        return false;
      });

    auto result = ExecutionResult::SelectSuccessFromRows(
        std::move(matching_rows), std::move(column_names), schema);
    if (context.CollectSnapshotSources()) {
      result.snapshot_source_rows.reserve(result.result_rows.size());
      for (const auto& rr : result.result_rows) {
        if (rr.row_ptr) {
          std::string pk = storage::SerializeKey(*rr.row_ptr, schema, pk_columns);
          result.snapshot_source_rows.push_back({table, std::move(pk)});
        }
      }
    }
    if(result.result_rows.size() == 0) {
      Warning("Seq Scan Mat Snapshot: Result row size is empty");
    }
    return result;
  }

  // =======================================================================
  // Mode 3: Normal scan (no snapshot)
  // =======================================================================
  bool include_purged = context.IsUndoDelete();

  table->ForEachRow(version_id, [&](const std::string& /*key*/, std::shared_ptr<const storage::Row> row) {
    if (!EvaluatePredicate(row.get(), schema)) return;

    if (read_set_mgr) {
      const Timestamp& row_time = row->GetVersionTimestamp();
      std::string encoded = EncodeRowPK(row.get(), table_name, pk_columns);
      Debug("SeqScan ReadSet: encoded key: %s. Version: [%lu:%lu]",
            encoded.c_str(), row_time.getTimestamp(), row_time.getID());
      read_set_mgr->AddToReadSet(std::move(encoded), row_time);
      if (!row->IsCommitted() && !row->GetTxnDigest().empty()) {
        read_set_mgr->AddToDepSet(row->GetTxnDigest(), row_time);
      } else if(!row->IsCommitted()) {
        Panic("row is not committed & no txn digest");
      }
    }

    matching_rows.push_back(std::move(row));
  }, include_purged);
  
  std::sort(matching_rows.begin(), matching_rows.end(),
    [&pk_columns](const std::shared_ptr<const storage::Row>& a, const std::shared_ptr<const storage::Row>& b) {
      for (uint32_t col : pk_columns) {
        auto val_a = a->GetValue(col);
        auto val_b = b->GetValue(col);
        if (val_a.CompareLessThan(val_b) == sharddb::CmpBool::CmpTrue) return true;
        if (val_b.CompareLessThan(val_a) == sharddb::CmpBool::CmpTrue) return false;
      }
      return false;
    });

  auto result = ExecutionResult::SelectSuccessFromRows(
      std::move(matching_rows), std::move(column_names), schema);
  if (context.CollectSnapshotSources()) {
    result.snapshot_source_rows.reserve(result.result_rows.size());
    for (const auto& rr : result.result_rows) {
      if (rr.row_ptr) {
        std::string pk = storage::SerializeKey(*rr.row_ptr, schema, pk_columns);
        result.snapshot_source_rows.push_back({table, std::move(pk)});
      }
    }
  }
  return result;
}

ExecutionResult SeqScanExecutor::ExecuteWithChild(const QueryContext& context, const planner::AbstractPlan* child_plan) {
  // Create executor for child plan
  std::unique_ptr<AbstractExecutor> child_executor;
  
  switch (child_plan->GetType()) {
    case planner::PlanType::SeqScan: {
      const auto* seq_scan_plan = static_cast<const planner::SeqScanPlan*>(child_plan);
      child_executor = std::make_unique<SeqScanExecutor>(seq_scan_plan, catalog_);
      break;
    }
    case planner::PlanType::IndexScan: {
      const auto* index_scan_plan = static_cast<const planner::IndexScanPlan*>(child_plan);
      child_executor = std::make_unique<IndexScanExecutor>(index_scan_plan, catalog_);
      break;
    }
    case planner::PlanType::Join: {
      const auto* join_plan = static_cast<const planner::JoinPlan*>(child_plan);
      child_executor = std::make_unique<JoinExecutor>(join_plan, catalog_);
      break;
    }
    default:
      return ExecutionResult::Error(Status::ExecutionError("Unsupported child plan type"));
  }
  
  if (!child_executor) {
    return ExecutionResult::Error(Status::ExecutionError("Failed to create child executor"));
  }
  
  // Execute child to get input rows
  ExecutionResult child_result = child_executor->Execute(context);
  if (!child_result.IsSuccess()) {
    return child_result;
  }
  
  // Child results are already filtered and materialized
  // No need to apply predicates again - they should have been handled by the child plan
  // Just pass through the results
  return child_result;
}

}  // namespace executor
}  // namespace sharddb
