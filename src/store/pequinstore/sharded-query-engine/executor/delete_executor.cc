#include "delete_executor.h"
#include "seq_scan_executor.h"
#include "index_scan_executor.h"
#include "predicate_evaluator.h"
#include "../storage/table/row_key_utils.h"
#include "../type/value_factory.h"
#include <iostream>

namespace sharddb {
namespace executor {

ExecutionResult DeleteExecutor::Execute(const QueryContext& context) {
  const std::string& table_name = plan_->GetTableName();
  
  // Use version from context
  const VersionId& version_id = context.GetVersionId();
  const bool is_committed = context.IsCommitted();
  const bool is_purge = context.IsUndoDelete();  // Purge flag from context

  // Get the table from catalog
  auto* table_entry = catalog_->GetTable(table_name);
  if (!table_entry) {
    return ExecutionResult::Error(Status::TableNotFound(table_name));
  }

  auto schema = table_entry->GetSchema();
  const auto& pk_cols = table_entry->GetPrimaryKeyColumns();
  
  if (pk_cols.empty()) {
    return ExecutionResult::Error(
        Status::InvalidOperation("Table '" + table_name + "' has no primary key defined"));
  }

  auto build_empty_tombstone = [&]() {
    std::vector<type::Value> tombstone_values;
    tombstone_values.reserve(schema->GetColumnCount());
    for (size_t i = 0; i < schema->GetColumnCount(); ++i) {
      tombstone_values.push_back(
          type::ValueFactory::GetNullValueByType(schema->GetColumns()[i].type));
    }
    return tombstone_values;
  };

  // Fast path: for point deletes (all PK columns constrained by equality),
  // directly insert a tombstone version instead of running a pre-select scan.
  // This matches MVCC semantics and keeps delete idempotent.
  const planner::AbstractPlan* select_plan = plan_->GetSelectPlan();
  const planner::PredicateExpression* predicate_expr = nullptr;
  if (select_plan) {
    switch (select_plan->GetType()) {
      case planner::PlanType::SeqScan:
        predicate_expr = static_cast<const planner::SeqScanPlan*>(select_plan)->GetPredicateExpression();
        break;
      case planner::PlanType::IndexScan:
        predicate_expr = static_cast<const planner::IndexScanPlan*>(select_plan)->GetPredicate();
        break;
      default:
        break;
    }
  }

  if (predicate_expr) {
    auto pk_eq = PredicateEvaluator::ExtractPrimaryKeyEquality(predicate_expr, pk_cols, schema);
    if (pk_eq.has_value()) {
      std::vector<type::Value> tombstone_values = build_empty_tombstone();

      for (uint32_t pk_col : pk_cols) {
        auto it = pk_eq->find(pk_col);
        if (it == pk_eq->end()) {
          return ExecutionResult::Success(0);
        }
        tombstone_values[pk_col] = it->second.Copy();
      }

      // Keep SQL rows_affected semantics based on pre-delete visibility,
      // while still inserting a tombstone version for MVCC idempotence.
      size_t affected_rows = 1;
      if (!is_purge) {
        const std::string key = storage::SerializeKey(tombstone_values, schema, pk_cols);
        auto before = table_entry->GetTable()->LookupByKey(key, version_id, false);
        affected_rows = before ? 1 : 0;
      }

      try {
        auto* result_row = table_entry->InsertRow(
            std::move(tombstone_values), version_id,
            is_committed, is_purge, true,
            context.GetTxnDigest(), context.IsForceMaterialized(),
            context.GetCommitProof());
        if (result_row) {
          Debug("DeleteExecutor direct tombstone insert table=%s ts=[%lu:%lu] purge=%d committed=%d rows_affected=%zu for query %s",
                  table_name.c_str(),
                  version_id.getTimestamp(), version_id.getID(),
                  is_purge, is_committed, affected_rows, context.getQueryStr().c_str());
          return ExecutionResult::Success(affected_rows);
        }
      } catch (const std::exception& e) {
        return ExecutionResult::Error(Status::ExecutionError(e.what()));
      }
      return ExecutionResult::Error(Status::ExecutionError("Failed to insert delete tombstone"));
    }
  }

  // STRATEGY: Reuse SELECT infrastructure to find rows to delete
  // The parser should provide a SELECT plan with the WHERE predicate
  std::unique_ptr<AbstractExecutor> select_executor;
  
  // Determine which executor to use based on the plan
  if (plan_->GetSelectPlan()) {
    // Use the embedded select plan provided by the parser
    select_plan = plan_->GetSelectPlan();
    switch (select_plan->GetType()) {
      case planner::PlanType::SeqScan:
        Debug("DeleteExecutor pre-select plan type: SeqScan for table=%s query=%s",
                table_name.c_str(), context.getQueryStr().c_str());
        select_executor = std::make_unique<SeqScanExecutor>(
            static_cast<const planner::SeqScanPlan*>(select_plan), catalog_);
        break;
      case planner::PlanType::IndexScan:
        Debug("DeleteExecutor pre-select plan type: IndexScan for table=%s query=%s",
                table_name.c_str(), context.getQueryStr().c_str());
        select_executor = std::make_unique<IndexScanExecutor>(
            static_cast<const planner::IndexScanPlan*>(select_plan), catalog_);
        break;
      default:
        return ExecutionResult::Error(Status::ExecutionError("Unsupported SELECT plan type"));
    }
  } else {
    // Fallback for legacy plans or no WHERE clause - should rarely happen now
    return ExecutionResult::Error(
        Status::ExecutionError("DELETE requires a WHERE clause with a SELECT plan"));
  }
  
  // Execute the SELECT to find matching rows
  ExecutionResult select_result = select_executor->Execute(context);
  if (!select_result.IsSuccess()) {
    return select_result;
  }
  // Build tombstones from only PK values (NULL for non-PK columns).
  // This avoids materializing/copying full old row payloads during delete.
  std::vector<int> pk_proj_idx(schema->GetColumnCount(), -1);
  for (uint32_t pk_col : pk_cols) {
    const std::string& col_name = schema->GetColumns()[pk_col].name;
    std::string qual_name = table_name + "." + col_name;
    for (size_t i = 0; i < select_result.column_names.size(); ++i) {
      if (select_result.column_names[i] == col_name ||
          select_result.column_names[i] == qual_name ||
          (i < select_result.unqual_column_names.size() &&
           select_result.unqual_column_names[i] == col_name)) {
        pk_proj_idx[pk_col] = static_cast<int>(i);
        break;
      }
    }
  }

  const auto proj_map = select_result.BuildProjectionMap();
  auto build_tombstone_from_result_row = [&](const ResultRow& rr,
                                             std::vector<type::Value>& out_values) {
    out_values = build_empty_tombstone();
    for (uint32_t pk_col : pk_cols) {
      if (rr.row_ptr) {
        out_values[pk_col] = rr.row_ptr->GetValue(pk_col).Copy();
        continue;
      }

      int proj_idx = pk_proj_idx[pk_col];
      if (proj_idx < 0) {
        return false;
      }
      out_values[pk_col] =
          select_result.GetProjectedValue(rr, static_cast<size_t>(proj_idx), proj_map).Copy();
    }
    return true;
  };

  Debug("DeleteExecutor selected %zu row(s) to delete on table=%s at ts=[%lu:%lu] purge=%d committed=%d for query %s",
          select_result.result_rows.size(), table_name.c_str(),
          version_id.getTimestamp(), version_id.getID(),
          is_purge, is_committed, context.getQueryStr().c_str());
  if (select_result.result_rows.empty()) {
    return ExecutionResult::Success(0);  // No rows matched
  }

  // Process each matching row (reuse INSERT logic to create deleted versions)
  size_t deleted_count = 0;
  
  for (const auto& result_row : select_result.result_rows) {
    std::vector<type::Value> tombstone_values;
    if (!build_tombstone_from_result_row(result_row, tombstone_values)) {
      return ExecutionResult::Error(Status::ExecutionError(
          "DELETE could not derive primary-key values from selected row"));
    }

    const std::string target_key = storage::SerializeKey(tombstone_values, schema, pk_cols);
    Debug("DeleteExecutor processing row key=%s table=%s ts=[%lu:%lu] purge=%d",
            target_key.c_str(), table_name.c_str(),
            version_id.getTimestamp(), version_id.getID(), is_purge);

    // PURGE LOGIC: If undo_delete=true, we're purging an uncommitted version
    if (is_purge) {
      // Validate: can only purge uncommitted versions (would need to check this at a higher level)
      // For now, assume validation happened earlier
      
      try {
        // Reuse INSERT logic: InsertRow with is_purge=true and transaction metadata
        auto* result_row = table_entry->InsertRow(
          std::move(tombstone_values), version_id,
            is_committed, true, true,  // is_purge=true, is_deleted=true
            context.GetTxnDigest(), context.IsForceMaterialized(),
            context.GetCommitProof());
        if (result_row) {
          Debug("DeleteExecutor wrote purge tombstone key=%s deleted=%d committed=%d txn=%s ts=[%lu:%lu]",
                  target_key.c_str(),
                  result_row->IsDeleted(),
                  result_row->IsCommitted(),
                  result_row->GetTxnDigest().empty() ? "(empty)" : result_row->GetTxnDigest().c_str(),
                  result_row->GetVersionTimestamp().getTimestamp(),
                  result_row->GetVersionTimestamp().getID());
          deleted_count++;
        } else {
          Debug("DeleteExecutor failed to write purge tombstone for key=%s", target_key.c_str());
        }
      } catch (const std::exception& e) {
        return ExecutionResult::Error(Status::ExecutionError(e.what()));
      }
    } else {
      // NORMAL DELETE LOGIC: Not a purge operation
      // Skip already deleted rows (would have been filtered by SELECT if using index)
      
      // Reuse INSERT logic: InsertRow with is_deleted=true and transaction metadata
      try {
        auto* result_row = table_entry->InsertRow(
          std::move(tombstone_values), version_id,
            is_committed, false, true,  // is_purge=false, is_deleted=true
            context.GetTxnDigest(), context.IsForceMaterialized(),
            context.GetCommitProof());
        if (result_row) {
          Debug("DeleteExecutor wrote delete tombstone key=%s deleted=%d committed=%d txn=%s ts=[%lu:%lu]",
                  target_key.c_str(),
                  result_row->IsDeleted(),
                  result_row->IsCommitted(),
                  result_row->GetTxnDigest().empty() ? "(empty)" : result_row->GetTxnDigest().c_str(),
                  result_row->GetVersionTimestamp().getTimestamp(),
                  result_row->GetVersionTimestamp().getID());
          deleted_count++;
        } else {
          Debug("DeleteExecutor failed to write delete tombstone for key=%s", target_key.c_str());
        }
      } catch (const std::exception& e) {
        return ExecutionResult::Error(Status::ExecutionError(e.what()));
      }
    }
  }

  return ExecutionResult::Success(deleted_count);
}

}  // namespace executor
}  // namespace sharddb
