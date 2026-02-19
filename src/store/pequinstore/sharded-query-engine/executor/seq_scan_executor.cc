#include "seq_scan_executor.h"
#include "index_scan_executor.h"
#include "join_executor.h"
#include "predicate_evaluator.h"
#include "../storage/table/table.h"
#include "../storage/table/row_key_utils.h"
#include "../type/value_factory.h"
#include <iostream>

namespace sharddb {
namespace executor {

ExecutionResult SeqScanExecutor::Execute(const QueryContext& context) {
  if (!plan_ || !catalog_) {
    return ExecutionResult::Error(Status::ExecutionError("Invalid plan or catalog"));
  }

  // Check if we have child plans (e.g., from a JOIN)
  const auto& children = plan_->GetChildren();
  if (!children.empty()) {
    // Execute child plan and filter its results
    return ExecuteWithChild(context, children[0].get());
  }

  // Normal table scan path
  const std::string& table_name = plan_->GetTableName();
  
  // Get the table from catalog
  auto* table_entry = catalog_->GetTable(table_name);
  if (!table_entry) {
    return ExecutionResult::Error(Status::TableNotFound(table_name));
  }

  const auto* schema = table_entry->GetSchema();
  auto* table = table_entry->GetTable();
  const auto& pk_columns = table_entry->GetPrimaryKeyColumns();
  
  // Get the version from context
  const VersionId& version_id = context.GetVersionId();

  // Prepare result
  std::vector<std::vector<type::Value>> result_rows;
  std::vector<std::string> column_names;
  
  // Determine which columns to project
  const auto& projection_cols = plan_->GetProjectionColumns();
  std::vector<uint32_t> projected_col_indices;
  
  if (plan_->IsSelectAll()) {
    // SELECT * - all columns
    const auto& columns = schema->GetColumns();
    column_names.reserve(columns.size());  // OPTIMIZATION: Reserve capacity
    projected_col_indices.reserve(columns.size());  // OPTIMIZATION: Reserve capacity
    for (size_t i = 0; i < columns.size(); ++i) {
      column_names.push_back(columns[i].name);
      projected_col_indices.push_back(i);
    }
  } else {
    // SELECT specific columns
    column_names.reserve(projection_cols.size());  // OPTIMIZATION: Reserve capacity
    projected_col_indices.reserve(projection_cols.size());  // OPTIMIZATION: Reserve capacity
    for (const auto& col_name : projection_cols) {
      int col_idx = schema->GetColumnIndex(col_name);
      if (col_idx < 0) {
        return ExecutionResult::Error(
            Status::SchemaMismatch("Column '" + col_name + "' does not exist in table"));
      }
      column_names.push_back(col_name);
      projected_col_indices.push_back(static_cast<uint32_t>(col_idx));
    }
  }

  // Full table scan - iterate over all keys
  std::vector<const storage::Row*> matching_rows;
  
  // Include purged versions if this query is running in undo_delete (purge) mode
  bool include_purged = context.IsUndoDelete();
  
  table->ForEachRow(version_id, [&](const std::string& key, const storage::Row* row) {
    // Apply predicates
    bool matches = true;
    
    if (plan_->HasPredicateExpression()) {
      // Use predicate expression tree with shared evaluator
      const auto* pred_expr = plan_->GetPredicateExpression();
      matches = PredicateEvaluator::Evaluate(row, schema, pred_expr);
    }
    
    if (matches) {
      // Zero-copy: just store the pointer
      matching_rows.push_back(row);
    }
  }, include_purged);
  
  return ExecutionResult::SelectSuccessFromRows(std::move(matching_rows), std::move(column_names), schema);

  return ExecutionResult::SelectSuccess({}, std::move(column_names));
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
