#include "order_by_executor.h"
#include "seq_scan_executor.h"
#include "index_scan_executor.h"
#include "limit_executor.h"
#include "../planner/seq_scan_plan.h"
#include "../planner/index_scan_plan.h"
#include "../planner/limit_plan.h"
#include <algorithm>
#include <iostream>

namespace sharddb {
namespace executor {

ExecutionResult OrderByExecutor::Execute(const QueryContext& context) {
  if (!plan_) {
    return ExecutionResult::Error(Status::ExecutionError("Invalid ORDER BY plan"));
  }

  const auto& order_columns = plan_->GetOrderByColumns();
  if (order_columns.empty()) {
    return ExecutionResult::Error(Status::ExecutionError("ORDER BY has no columns"));
  }

  // Execute child plan first
  const auto& children = plan_->GetChildren();
  if (children.empty()) {
    return ExecutionResult::Error(Status::ExecutionError("ORDER BY plan has no child plan"));
  }

  // Create executor for child plan
  const auto* child_plan = children[0].get();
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
    case planner::PlanType::Limit: {
      const auto* limit_plan = static_cast<const planner::LimitPlan*>(child_plan);
      child_executor = std::make_unique<LimitExecutor>(limit_plan, catalog_);
      break;
    }
    // Add other plan types as needed
    default:
      return ExecutionResult::Error(Status::ExecutionError(
          "ORDER BY does not support this child plan type yet"));
  }

  // Execute child plan
  ExecutionResult child_result = child_executor->Execute(context);
  
  if (!child_result.IsSuccess()) {
    return child_result;  // Propagate error
  }

  // Get column indices for ordering
  const auto& column_names = child_result.column_names;
  std::vector<std::pair<size_t, planner::OrderByDirection>> order_specs;
  
  for (const auto& order_col : order_columns) {
    // Find column index
    auto it = std::find(column_names.begin(), column_names.end(), order_col.column_name);
    if (it == column_names.end()) {
      return ExecutionResult::Error(Status::ExecutionError(
          "ORDER BY column '" + order_col.column_name + "' not found in result set"));
    }
    size_t col_idx = std::distance(column_names.begin(), it);
    order_specs.push_back({col_idx, order_col.direction});
  }

  // Sort the result rows
  auto sorted_rows = child_result.GetRows();  // Materialize rows from ResultRow format
  
  std::stable_sort(sorted_rows.begin(), sorted_rows.end(),
      [&order_specs](const std::vector<type::Value>& row1, const std::vector<type::Value>& row2) {
        // Compare rows based on order specifications
        for (const auto& [col_idx, direction] : order_specs) {
          const auto& val1 = row1[col_idx];
          const auto& val2 = row2[col_idx];
          
          // Check if values are equal
          if (val1.CompareEquals(val2) == CmpBool::CmpTrue) {
            continue;  // Equal, check next column
          }
          
          // Not equal - determine order
          bool val1_less = val1.CompareLessThan(val2) == CmpBool::CmpTrue;
          
          if (direction == planner::OrderByDirection::ASC) {
            return val1_less;
          } else {
            return !val1_less;
          }
        }
        return false;  // All columns equal
      });

  // Return sorted result
  return ExecutionResult::SelectSuccess(
      std::move(sorted_rows),
      std::move(child_result.column_names));
}

}  // namespace executor
}  // namespace sharddb
