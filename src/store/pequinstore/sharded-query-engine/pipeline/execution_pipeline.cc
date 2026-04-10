#include "execution_pipeline.h"
#include "../planner/create_plan.h"
#include "../planner/create_index_plan.h"
#include "../planner/insert_plan.h"
#include "../planner/update_plan.h"
#include "../planner/delete_plan.h"
#include "../planner/drop_plan.h"
#include "../planner/seq_scan_plan.h"
#include "../planner/index_scan_plan.h"
#include "../planner/limit_plan.h"
#include "../planner/order_by_plan.h"
#include "../planner/aggregate_plan.h"
#include "../planner/join_plan.h"
#include "../translator/statement_translator.h"
#include "../executor/create_executor.h"
#include "../executor/create_index_executor.h"
#include "../executor/insert_executor.h"
#include "../executor/update_executor.h"
#include "../executor/delete_executor.h"
#include "../executor/drop_executor.h"
#include "../executor/seq_scan_executor.h"
#include "../executor/index_scan_executor.h"
#include "../executor/limit_executor.h"
#include "../executor/order_by_executor.h"
#include "../executor/aggregate_executor.h"
#include "../executor/join_executor.h"
#include "../executor/abstract_executor.h"
#include "../parser/sql_parser_adapter.h"
#include <cstdint>
#include <iostream>
#include <unordered_set>

namespace sharddb {
namespace pipeline {

ExecutionPipeline::ExecutionPipeline(catalog::Catalog* catalog,
                                     uint64_t left_probe_nlj_threshold)
    : catalog_(catalog),
      left_probe_nlj_threshold_(left_probe_nlj_threshold) {}
// order is query, timestamp, timestamp_ID (client_id), committed, undo_delete, txn_digest, force_mat
executor::ExecutionResult ExecutionPipeline::ExecuteQuery(const std::string& query, uint64_t timestamp, uint32_t client_id,
                                     bool committed, bool undo_delete, const std::string &txn_digest, bool force_mat, bool print_results,
                                     pequinstore::QueryReadSetMgr *query_read_set_mgr,
                                     const std::shared_ptr<pequinstore::proto::CommittedProof> commit_proof,
                                     const pequinstore::proto::Write *write) {
  parser::SQLParserAdapter parser = parser::SQLParserAdapter();
  std::unique_ptr<hsql::SQLParserResult> result;
  result = parser.Parse(query);
  executor::ExecutionResult exec_result;

  if (!result || !result->isValid()) {
    if(result){
      Warning("SQL Parse Error: %s", result->errorMsg());
    }
    throw std::runtime_error(result->errorMsg());
  }

  // Create query context with timestamp, client_id, and purge flags
  QueryContext context(timestamp, client_id, 0, committed, undo_delete, txn_digest, force_mat);
  if(commit_proof) {
    context.SetCommitProof(commit_proof);
  }
  if(query_read_set_mgr) {
    context.SetQueryReadSetMgr(query_read_set_mgr);
    assert(write == nullptr);
  }
  // context.setQueryStr(query);
  if(write) {
    context.SetWrite(write);
    assert(query_read_set_mgr == nullptr);
  }
  for (size_t i = 0; i < result->getStatements().size(); ++i) {
    const hsql::SQLStatement* stmt = result->getStatement(i);

    auto plan = BuildPlanFromStatement(stmt, context.GetVersionId());
    if (!plan) {
      Warning("Unsupported statement type.");
      continue;
    }

    exec_result = ExecutePlan(plan.get(), context, print_results);
    
    // Check for errors
    if (exec_result.IsError()) {
      std::string error_msg = exec_result.status.Message();
      Warning("Error: %s", error_msg.c_str());
      throw std::runtime_error(error_msg);
    }
  }
  return exec_result;
}

executor::ExecutionResult ExecutionPipeline::ExecuteWrite(const std::string& statement, uint64_t timestamp, uint32_t client_id,
                                     bool committed, bool undo_delete, const std::string &txn_digest, bool force_mat,
                                     const std::shared_ptr<pequinstore::proto::CommittedProof> commit_proof) {
  return ExecuteQuery(statement, timestamp, client_id, committed, undo_delete, txn_digest, force_mat, false, nullptr, commit_proof);
}

executor::ExecutionResult ExecutionPipeline::ExecuteReadQuery(const std::string& statement, uint64_t timestamp, uint32_t client_id,
                                     pequinstore::QueryReadSetMgr *query_read_set_mgr) {
  return ExecuteQuery(statement, timestamp, client_id, false, false, "", false, false, query_read_set_mgr);
}

executor::ExecutionResult ExecutionPipeline::ExecutePointRead(const std::string& statement, uint64_t timestamp, uint32_t client_id,
                                     const pequinstore::proto::Write *write) {
  return ExecuteQuery(statement, timestamp, client_id, false, false, "", false, false, nullptr, nullptr, write);
}

executor::ExecutionResult ExecutionPipeline::ExecuteFindSnapshot(const std::string& statement, uint64_t timestamp, uint32_t client_id,
                                     pequinstore::SnapshotManager *snapshot_mgr,
                                     const pequinstore::read_prepared_pred *read_prepared_pred,
                                     size_t snapshot_prepared_k) {
  // Deferred snapshot: execute the query in normal mode (with the snapshot
  // manager set so scan executors still walk the version chain for visibility),
  // but also set CollectSnapshotSources so executors populate
  // snapshot_source_rows.  After execution, PopulateSnapshotFromResult walks
  // version chains for only the final-result rows and populates the snapshot.
  parser::SQLParserAdapter parser = parser::SQLParserAdapter();
  auto result = parser.Parse(statement);
  executor::ExecutionResult exec_result;

  if (!result || !result->isValid()) {
    if(result){
      Warning("SQL Parse Error: %s", result->errorMsg());
    }
    throw std::runtime_error(result->errorMsg());
  }

  QueryContext context(timestamp, client_id, 0, false, false, "", false);
  // Still set the snapshot manager so scan executors use Mode 1 (version-chain
  // walk) for row visibility.  But the scan executors will no longer eagerly
  // add to the snapshot — the deferred pass below handles that.
  context.SetSnapshotMgr(snapshot_mgr);
  context.SetReadPreparedPred(read_prepared_pred);
  context.SetSnapshotPreparedK(snapshot_prepared_k);
  context.SetCollectSnapshotSources(true);

  for (size_t i = 0; i < result->getStatements().size(); ++i) {
    const hsql::SQLStatement* stmt = result->getStatement(i);
    auto plan = BuildPlanFromStatement(stmt, context.GetVersionId());
    if (!plan) {
      Warning("Unsupported statement type.");
      continue;
    }
    exec_result = ExecutePlan(plan.get(), context, false);
    if (exec_result.IsError()) {
      std::string error_msg = exec_result.status.Message();
      Warning("Error: %s", error_msg.c_str());
      throw std::runtime_error(error_msg);
    }
  }

  // Post-execution snapshot pass: walk version chains only for rows that
  // survived all operators (joins, aggregates, etc.).
  PopulateSnapshotFromResult(exec_result, context,
                             snapshot_mgr, read_prepared_pred, snapshot_prepared_k);
  return exec_result;
}

executor::ExecutionResult ExecutionPipeline::ExecuteEagerExecAndSnapshot(const std::string& statement, uint64_t timestamp, uint32_t client_id,
                                     pequinstore::QueryReadSetMgr *query_read_set_mgr,
                                     pequinstore::SnapshotManager *snapshot_mgr,
                                     const pequinstore::read_prepared_pred *read_prepared_pred,
                                     size_t snapshot_prepared_k) {
  // Combined eager read + snapshot mode.  Scan executors walk the version
  // chain once (Mode 1) to determine row visibility and produce results,
  // while also populating the read set.  Snapshot population is deferred:
  // after the full query executes, PopulateSnapshotFromResult walks version
  // chains for only the final-result rows.
  parser::SQLParserAdapter parser = parser::SQLParserAdapter();
  auto result = parser.Parse(statement);
  executor::ExecutionResult exec_result;

  if (!result || !result->isValid()) {
    if(result){
      Warning("SQL Parse Error: %s", result->errorMsg());
    }
    throw std::runtime_error(result->errorMsg());
  }

  QueryContext context(timestamp, client_id, 0, false, false, "", false);
  // Set read set manager (eager read part)
  if (query_read_set_mgr) {
    context.SetQueryReadSetMgr(query_read_set_mgr);
  }
  // Set snapshot fields — scan executors still use Mode 1 for visibility
  context.SetSnapshotMgr(snapshot_mgr);
  context.SetReadPreparedPred(read_prepared_pred);
  context.SetSnapshotPreparedK(snapshot_prepared_k);
  context.SetCollectSnapshotSources(true);
  // context.setQueryStr(statement);

  for (size_t i = 0; i < result->getStatements().size(); ++i) {
    const hsql::SQLStatement* stmt = result->getStatement(i);
    auto plan = BuildPlanFromStatement(stmt, context.GetVersionId());
    if (!plan) {
      Warning("Unsupported statement type.");
      continue;
    }
    exec_result = ExecutePlan(plan.get(), context, false);
    if (exec_result.IsError()) {
      std::string error_msg = exec_result.status.Message();
      Warning("Error: %s", error_msg.c_str());
      throw std::runtime_error(error_msg);
    }
  }

  // Post-execution snapshot pass
  PopulateSnapshotFromResult(exec_result, context,
                             snapshot_mgr, read_prepared_pred, snapshot_prepared_k);
  return exec_result;
}

executor::ExecutionResult ExecutionPipeline::ExecuteReadOnMaterializedSnapshot(const std::string& statement, uint64_t timestamp, uint32_t client_id,
                                     pequinstore::QueryReadSetMgr *query_read_set_mgr,
                                     const google::protobuf::Map<std::string, pequinstore::proto::ReplicaList> *snapshot_set) {
  // Read-on-materialized-snapshot mode.  Visibility is determined by the
  // snapshot set: committed versions are always visible; prepared and
  // force-materialized versions are visible only if their txn_digest appears
  // as a key in snapshot_set.
  parser::SQLParserAdapter parser = parser::SQLParserAdapter();
  auto result = parser.Parse(statement);
  executor::ExecutionResult exec_result;

  if (!result || !result->isValid()) {
    if(result){
      Warning("SQL Parse Error: %s", result->errorMsg());
    }
    throw std::runtime_error(result->errorMsg());
  }

  QueryContext context(timestamp, client_id, 0, false, false, "", false);
  if (query_read_set_mgr) {
    context.SetQueryReadSetMgr(query_read_set_mgr);
  }
  context.SetSnapshotSet(snapshot_set);
  context.SetSnapshotRead(true);

  for (size_t i = 0; i < result->getStatements().size(); ++i) {
    const hsql::SQLStatement* stmt = result->getStatement(i);
    auto plan = BuildPlanFromStatement(stmt, context.GetVersionId());
    if (!plan) {
      Warning("Unsupported statement type.");
      continue;
    }
    exec_result = ExecutePlan(plan.get(), context, false);
    if (exec_result.IsError()) {
      std::string error_msg = exec_result.status.Message();
      Warning("Error: %s", error_msg.c_str());
      throw std::runtime_error(error_msg);
    }
  }
  return exec_result;
}



std::unique_ptr<planner::AbstractPlan> ExecutionPipeline::BuildPlanFromStatement(
    const hsql::SQLStatement* stmt, const VersionId& version_id) {
  parser::StatementTranslator translator(catalog_, left_probe_nlj_threshold_);
  return translator.Translate(stmt, version_id);
}

executor::ExecutionResult ExecutionPipeline::ExecutePlan(const planner::AbstractPlan* plan, const QueryContext& context, bool print_results) {
  using namespace planner;
  using namespace executor;

  ExecutionResult exec_result;

  switch (plan->GetType()) {
    case PlanType::Create: {
      auto* create_plan = dynamic_cast<const CreatePlan*>(plan);
      CreateExecutor executor(create_plan, catalog_);
      exec_result = executor.Execute(context);
      if (exec_result.IsSuccess() && print_results) {
        std::cout << "Table '" << create_plan->GetTableName() << "' created successfully." << std::endl;
      }
      break;
    }
    case PlanType::CreateIndex: {
      auto* create_index_plan = dynamic_cast<const CreateIndexPlan*>(plan);
      CreateIndexExecutor executor(create_index_plan, catalog_);
      exec_result = executor.Execute(context);
      break;
    }
    case PlanType::Insert: {
      auto* insert_plan = dynamic_cast<const InsertPlan*>(plan);
      InsertExecutor executor(insert_plan, catalog_);
      exec_result = executor.Execute(context);
      if (exec_result.IsSuccess() && print_results) {
        std::cout << "Inserted " << exec_result.rows_affected << " row(s) into table '" 
                  << insert_plan->GetTableName() << "' at version (" 
                  << context.GetTimestamp() << ":" << context.GetClientId() << ")." << std::endl;
      }
      break;
    }
    case PlanType::IndexScan: {
      auto* index_scan_plan = dynamic_cast<const IndexScanPlan*>(plan);
      IndexScanExecutor executor(index_scan_plan, catalog_);
      exec_result = executor.Execute(context);
      if (exec_result.IsSuccess() && print_results) {
        // Print query results
        std::cout << "Index Query returned " << exec_result.result_rows.size() << " row(s):" << std::endl;
        
        // Print column headers
        for (size_t i = 0; i < exec_result.column_names.size(); ++i) {
          std::cout << exec_result.column_names[i];
          if (i < exec_result.column_names.size() - 1) std::cout << " | ";
        }
        std::cout << std::endl;
        
        // Print separator
        for (size_t i = 0; i < exec_result.column_names.size(); ++i) {
          std::cout << std::string(exec_result.column_names[i].length(), '-');
          if (i < exec_result.column_names.size() - 1) std::cout << "-+-";
        }
        std::cout << std::endl;
        
        // Print rows
        for (const auto& result_row : exec_result.result_rows) {
          for (size_t i = 0; i < result_row.Size(); ++i) {
            std::cout << result_row.GetValue(i).ToString();
            if (i < result_row.Size() - 1) std::cout << " | ";
          }
          std::cout << std::endl;
        }
      }
      break;
    }
    case PlanType::Update: {
      auto* update_plan = dynamic_cast<const UpdatePlan*>(plan);
      UpdateExecutor executor(update_plan, catalog_);
      exec_result = executor.Execute(context);
      if (exec_result.IsSuccess() && print_results) {
        std::cout << "Updated " << exec_result.rows_affected << " row(s) in table '" 
                  << update_plan->GetTableName() << "' at version (" 
                  << context.GetTimestamp() << ":" << context.GetClientId() << ")." << std::endl;
      }
      break;
    }
    case PlanType::Delete: {
      auto* delete_plan = dynamic_cast<const DeletePlan*>(plan);
      DeleteExecutor executor(delete_plan, catalog_);
      exec_result = executor.Execute(context);
      if (exec_result.IsSuccess() && print_results) {
        std::cout << "Deleted " << exec_result.rows_affected << " row(s) from table '" 
                  << delete_plan->GetTableName() << "' at version (" 
                  << context.GetTimestamp() << ":" << context.GetClientId() << ")." << std::endl;
      }
      break;
    }
    case PlanType::Drop: {
      auto* drop_plan = dynamic_cast<const DropPlan*>(plan);
      DropExecutor executor(drop_plan, catalog_);
      exec_result = executor.Execute(context);
      if (exec_result.IsSuccess() && print_results) {
        std::cout << "Dropped table '" << drop_plan->GetTableName() << "'." << std::endl;
      }
      break;
    }
    case PlanType::Aggregate: {
      auto* aggregate_plan = dynamic_cast<const AggregatePlan*>(plan);
      AggregateExecutor executor(aggregate_plan, catalog_);
      exec_result = executor.Execute(context);
      if (exec_result.IsSuccess() && print_results) {
        // Print query results
        std::cout << "Query returned " << exec_result.result_rows.size() << " row(s):" << std::endl;
        
        // Print column headers
        for (size_t i = 0; i < exec_result.column_names.size(); ++i) {
          std::cout << exec_result.column_names[i];
          if (i < exec_result.column_names.size() - 1) std::cout << " | ";
        }
        std::cout << std::endl;
        
        // Print separator
        for (size_t i = 0; i < exec_result.column_names.size(); ++i) {
          std::cout << std::string(exec_result.column_names[i].length(), '-');
          if (i < exec_result.column_names.size() - 1) std::cout << "-+-";
        }
        std::cout << std::endl;
        
        // Print rows
        for (const auto& result_row : exec_result.result_rows) {
          for (size_t i = 0; i < result_row.Size(); ++i) {
            std::cout << result_row.GetValue(i).ToString();
            if (i < result_row.Size() - 1) std::cout << " | ";
          }
          std::cout << std::endl;
        }
      }
      break;
    }
    case PlanType::OrderBy: {
      auto* order_by_plan = dynamic_cast<const OrderByPlan*>(plan);
      OrderByExecutor executor(order_by_plan, catalog_);
      exec_result = executor.Execute(context);
      if (exec_result.IsSuccess() && print_results) {
        // Print query results (same as SeqScan)
        std::cout << "Query returned " << exec_result.result_rows.size() << " row(s):" << std::endl;
        
        // Print column headers
        for (size_t i = 0; i < exec_result.column_names.size(); ++i) {
          std::cout << exec_result.column_names[i];
          if (i < exec_result.column_names.size() - 1) std::cout << " | ";
        }
        std::cout << std::endl;
        
        // Print separator
        for (size_t i = 0; i < exec_result.column_names.size(); ++i) {
          std::cout << std::string(exec_result.column_names[i].length(), '-');
          if (i < exec_result.column_names.size() - 1) std::cout << "-+-";
        }
        std::cout << std::endl;
        
        // Print rows
        for (const auto& result_row : exec_result.result_rows) {
          for (size_t i = 0; i < result_row.Size(); ++i) {
            std::cout << result_row.GetValue(i).ToString();
            if (i < result_row.Size() - 1) std::cout << " | ";
          }
          std::cout << std::endl;
        }
      }
      break;
    }
    case PlanType::Limit: {
      auto* limit_plan = dynamic_cast<const LimitPlan*>(plan);
      LimitExecutor executor(limit_plan, catalog_);
      exec_result = executor.Execute(context);
      if (exec_result.IsSuccess() && print_results) {
        // Print query results (same as SeqScan)
        std::cout << "Query returned " << exec_result.result_rows.size() << " row(s):" << std::endl;
        
        // Print column headers
        for (size_t i = 0; i < exec_result.column_names.size(); ++i) {
          std::cout << exec_result.column_names[i];
          if (i < exec_result.column_names.size() - 1) std::cout << " | ";
        }
        std::cout << std::endl;
        
        // Print separator
        for (size_t i = 0; i < exec_result.column_names.size(); ++i) {
          std::cout << std::string(exec_result.column_names[i].length(), '-');
          if (i < exec_result.column_names.size() - 1) std::cout << "-+-";
        }
        std::cout << std::endl;
        
        // Print rows
        for (const auto& result_row : exec_result.result_rows) {
          for (size_t i = 0; i < result_row.Size(); ++i) {
            std::cout << result_row.GetValue(i).ToString();
            if (i < result_row.Size() - 1) std::cout << " | ";
          }
          std::cout << std::endl;
        }
      }
      break;
    }
    case PlanType::SeqScan: {
      auto* seq_scan_plan = dynamic_cast<const SeqScanPlan*>(plan);
      SeqScanExecutor executor(seq_scan_plan, catalog_);
      exec_result = executor.Execute(context);
      if (exec_result.IsSuccess() && print_results) {
        // Print query results
        std::cout << "Query returned " << exec_result.result_rows.size() << " row(s):" << std::endl;
        
        // Print column headers
        for (size_t i = 0; i < exec_result.column_names.size(); ++i) {
          std::cout << exec_result.column_names[i];
          if (i < exec_result.column_names.size() - 1) std::cout << " | ";
        }
        std::cout << std::endl;
        
        // Print separator
        for (size_t i = 0; i < exec_result.column_names.size(); ++i) {
          std::cout << std::string(exec_result.column_names[i].length(), '-');
          if (i < exec_result.column_names.size() - 1) std::cout << "-+-";
        }
        std::cout << std::endl;
        
        // Print rows
        for (const auto& result_row : exec_result.result_rows) {
          for (size_t i = 0; i < result_row.Size(); ++i) {
            std::cout << result_row.GetValue(i).ToString();
            if (i < result_row.Size() - 1) std::cout << " | ";
          }
          std::cout << std::endl;
        }
      }
      break;
    }
    case PlanType::Join: {
      auto* join_plan = dynamic_cast<const JoinPlan*>(plan);
      JoinExecutor executor(join_plan, catalog_);
      exec_result = executor.Execute(context);
      if (exec_result.IsSuccess() && print_results) {
        // Materialize join results for printing
        auto materialized_rows = exec_result.MaterializeJoinResult();
        std::cout << "Query returned " << materialized_rows.size() << " row(s):" << std::endl;
        
        // Print column headers
        const auto& col_names = exec_result.GetColumnNames();
        for (size_t i = 0; i < col_names.size(); ++i) {
          std::cout << col_names[i];
          if (i < col_names.size() - 1) std::cout << " | ";
        }
        std::cout << std::endl;
        
        // Print separator
        for (size_t i = 0; i < col_names.size(); ++i) {
          std::cout << std::string(col_names[i].length(), '-');
          if (i < col_names.size() - 1) std::cout << "-+-";
        }
        std::cout << std::endl;
        
        // Print rows
        for (const auto& row : materialized_rows) {
          for (size_t i = 0; i < row.size(); ++i) {
            std::cout << row[i].ToString();
            if (i < row.size() - 1) std::cout << " | ";
          }
          std::cout << std::endl;
        }
      }
      break;
    }
    default:
      exec_result = ExecutionResult::Error(
          Status::ExecutionError("Executor for this plan type not yet implemented"));
      break;
  }

  // Print error and throw exception if execution failed
  if (exec_result.IsError()) {
    std::string error_msg = exec_result.status.Message();
    Warning("Error: %s", error_msg.c_str());
    throw std::runtime_error(error_msg);
  }
  return exec_result;
}

// ---------------------------------------------------------------------------
// PopulateSnapshotFromResult — post-execution snapshot pass
// ---------------------------------------------------------------------------
// Walks the version chain for each (table, primary_key) pair in
// snapshot_source_rows and adds committed/prepared txn digests to the
// SnapshotManager.  This ensures only transactions that produced rows
// in the final query result are included in the snapshot.
// ---------------------------------------------------------------------------
void ExecutionPipeline::PopulateSnapshotFromResult(
    const executor::ExecutionResult& exec_result,
    const QueryContext& context,
    pequinstore::SnapshotManager* snapshot_mgr,
    const pequinstore::read_prepared_pred* read_prepared_pred,
    size_t snapshot_prepared_k) {

  if (!snapshot_mgr) return;
  const VersionId& version_id = context.GetVersionId();
  std::unordered_set<std::string> seen_sources;

  for (const auto& src : exec_result.snapshot_source_rows) {
    if (!src.table || src.primary_key.empty()) continue;

    std::string source_key = std::to_string(reinterpret_cast<uintptr_t>(src.table)) + "|" + src.primary_key;
    if (!seen_sources.insert(source_key).second) {
      continue;
    }

    // Fast path: if scan executor cached snapshot evidence for this row source,
    // reuse it instead of re-walking the version chain.
    std::vector<QueryContext::SnapshotEvidenceEntry> cached;
    if (context.GetSnapshotEvidence(src.table, src.primary_key, cached)) {
      size_t num_prepared_iters = 0;
      bool saw_committed = false;
      for (const auto& ev : cached) {
        if (ev.committed) {
          snapshot_mgr->AddToLocalSnapshot(
              ev.txn_digest, ev.timestamp, ev.client_id, true);
          saw_committed = true;
          break;
        }

        if (!read_prepared_pred || !(*read_prepared_pred)(ev.txn_digest)) {
          continue;
        }
        if (num_prepared_iters >= snapshot_prepared_k) {
          continue;
        }
        snapshot_mgr->AddToLocalSnapshot(
            ev.txn_digest, ev.timestamp, ev.client_id, false);
        num_prepared_iters++;
      }
      if (saw_committed || num_prepared_iters >= snapshot_prepared_k) {
        continue;
      }
      // If cache was incomplete, fall through to chain walk as safety net.
    }

    bool found_committed = false;
    size_t num_prepared_iters = 0;

    src.table->WalkKeyVersions(src.primary_key, version_id,
        [&](std::shared_ptr<const storage::Row> row_sp, bool /*is_first*/) -> bool {
      const storage::Row* row = row_sp.get();
      if (row->IsForceMaterialized()) return false;

      const Timestamp& row_time = row->GetVersionTimestamp();

      if (row->IsCommitted()) {
        found_committed = true;
        const std::string& txn_digest = row->GetTxnDigest();
        if (!txn_digest.empty()) {
          snapshot_mgr->AddToLocalSnapshot(
              txn_digest, row_time.getTimestamp(), row_time.getID(), true);
        }
        return true;  // done with this key
      }

      // Prepared version
      if (found_committed) return true;

      const std::string& txn_digest = row->GetTxnDigest();
      bool should_add = !txn_digest.empty() &&
                        num_prepared_iters < snapshot_prepared_k &&
                        read_prepared_pred && (*read_prepared_pred)(txn_digest);
      if (should_add) {
        snapshot_mgr->AddToLocalSnapshot(
            txn_digest, row_time.getTimestamp(), row_time.getID(), false);
        num_prepared_iters++;
      }
      return num_prepared_iters >= snapshot_prepared_k;
    });
  }
}

}  // namespace pipeline
}  // namespace sharddb
