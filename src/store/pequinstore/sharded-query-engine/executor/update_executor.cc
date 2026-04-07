#include "update_executor.h"
#include "predicate_evaluator.h"
#include "seq_scan_executor.h"
#include "index_scan_executor.h"
#include "../storage/table/row_key_utils.h"
#include "../type/value_factory.h"
#include <iostream>

namespace sharddb {
namespace executor {

ExecutionResult UpdateExecutor::Execute(const QueryContext& context) {
  const std::string& table_name = plan_->GetTableName();
  const auto& update_columns = plan_->GetUpdateColumns();
  const auto& update_values = plan_->GetUpdateValues();
  
  // Use version from context
  const VersionId& version_id = context.GetVersionId();
  const bool is_committed = context.IsCommitted();

  // Get the table from catalog
  auto* table_entry = catalog_->GetTable(table_name);
  if (!table_entry) {
    return ExecutionResult::Error(Status::TableNotFound(table_name));
  }

  auto schema = table_entry->GetSchema();
  const auto& pk_cols = table_entry->GetPrimaryKeyColumns();
  
  // Validate update columns and check for primary key updates
  for (size_t i = 0; i < update_columns.size(); ++i) {
    int col_idx = schema->GetColumnIndex(update_columns[i]);
    if (col_idx < 0) {
      return ExecutionResult::Error(
          Status::SchemaMismatch("Column '" + update_columns[i] + "' does not exist"));
    }
    
    // Check if trying to update primary key
    for (uint32_t pk_col : pk_cols) {
      if (static_cast<uint32_t>(col_idx) == pk_col) {
        return ExecutionResult::Error(
            Status::InvalidOperation("Cannot update primary key column '" + update_columns[i] + "'"));
      }
    }
  }

  // STRATEGY: Reuse SELECT infrastructure to find rows to update
  // The parser provides a SELECT plan with the WHERE predicate
  if (!plan_->GetSelectPlan()) {
    return ExecutionResult::Error(
        Status::ExecutionError("UPDATE requires a SELECT plan to find rows"));
  }

  const auto* select_plan = plan_->GetSelectPlan();
  std::unique_ptr<AbstractExecutor> select_executor;
  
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
  
  // Execute the SELECT to find matching rows
  ExecutionResult select_result = select_executor->Execute(context);
  if (!select_result.IsSuccess()) {
    return select_result;
  }
  
  // Get the rows to update (make non-const copy so we can modify and move values)
  auto rows_to_update = select_result.GetRows();
  if (rows_to_update.empty()) {
    return ExecutionResult::Success(0);  // No rows matched
  }
  
  // Process each matching row (reuse INSERT logic to create updated versions)
  size_t updated_count = 0;
  
  for (auto& existing_row_values : rows_to_update) {
    // Apply updates
    for (size_t i = 0; i < update_columns.size(); ++i) {
      int col_idx = schema->GetColumnIndex(update_columns[i]);
      existing_row_values[col_idx] = update_values[i].Copy();
    }

    // Reuse INSERT logic: InsertRow to create the updated version with transaction metadata
    try {
      auto* updated_row = table_entry->InsertRow(
          std::move(existing_row_values), version_id, is_committed, false, false,
          context.GetTxnDigest(), context.IsForceMaterialized(),
          context.GetCommitProof());
      if (updated_row) {
        updated_count++;
      }
    } catch (const std::exception& e) {
      return ExecutionResult::Error(Status::ExecutionError(
          std::string("Failed to update row: ") + e.what()));
    }
  }
  
  return ExecutionResult::Success(updated_count);
}

}  // namespace executor
}  // namespace sharddb

