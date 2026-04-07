#include "delete_executor.h"
#include "seq_scan_executor.h"
#include "index_scan_executor.h"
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

  // STRATEGY: Reuse SELECT infrastructure to find rows to delete
  // The parser should provide a SELECT plan with the WHERE predicate
  std::unique_ptr<AbstractExecutor> select_executor;
  
  // Determine which executor to use based on the plan
  if (plan_->GetSelectPlan()) {
    // Use the embedded select plan provided by the parser
    const auto* select_plan = plan_->GetSelectPlan();
    switch (select_plan->GetType()) {
      case planner::PlanType::SeqScan:
        select_executor = std::make_unique<SeqScanExecutor>(
            static_cast<const planner::SeqScanPlan*>(select_plan), catalog_);
        break;
      case planner::PlanType::IndexScan:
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
  
  // Get the rows to delete (make non-const copy so we can move values)
  auto rows_to_delete = select_result.GetRows();
  if (rows_to_delete.empty()) {
    return ExecutionResult::Success(0);  // No rows matched
  }

  // Process each matching row (reuse INSERT logic to create deleted versions)
  size_t deleted_count = 0;
  
  for (auto& existing_row_values : rows_to_delete) {
    // PURGE LOGIC: If undo_delete=true, we're purging an uncommitted version
    if (is_purge) {
      // Validate: can only purge uncommitted versions (would need to check this at a higher level)
      // For now, assume validation happened earlier
      
      try {
        // Reuse INSERT logic: InsertRow with is_purge=true and transaction metadata
        auto* result_row = table_entry->InsertRow(
            std::move(existing_row_values), version_id, 
            is_committed, true, true,  // is_purge=true, is_deleted=true
            context.GetTxnDigest(), context.IsForceMaterialized(),
            context.GetCommitProof());
        if (result_row) {
          deleted_count++;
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
            std::move(existing_row_values), version_id, 
            is_committed, false, true,  // is_purge=false, is_deleted=true
            context.GetTxnDigest(), context.IsForceMaterialized(),
            context.GetCommitProof());
        if (result_row) {
          deleted_count++;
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
