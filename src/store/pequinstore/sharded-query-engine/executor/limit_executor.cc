#include "limit_executor.h"
#include "seq_scan_executor.h"
#include "index_scan_executor.h"
#include "order_by_executor.h"
#include "../planner/seq_scan_plan.h"
#include "../planner/index_scan_plan.h"
#include "../planner/order_by_plan.h"
#include <iostream>

namespace sharddb {
namespace executor {

ExecutionResult LimitExecutor::Execute(const QueryContext& context) {
  if (!plan_) {
    return ExecutionResult::Error(Status::ExecutionError("Invalid LIMIT plan"));
  }

  // Get LIMIT and OFFSET values
  uint64_t limit = plan_->GetLimitAmount();
  uint64_t offset = plan_->GetOffsetAmount();

  // Execute child plan first
  const auto& children = plan_->GetChildren();
  if (children.empty()) {
    return ExecutionResult::Error(Status::ExecutionError("LIMIT plan has no child plan"));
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
    case planner::PlanType::OrderBy: {
      const auto* order_by_plan = static_cast<const planner::OrderByPlan*>(child_plan);
      child_executor = std::make_unique<OrderByExecutor>(order_by_plan, catalog_);
      break;
    }
    // Add other plan types as needed
    default:
      return ExecutionResult::Error(Status::ExecutionError(
          "LIMIT does not support this child plan type yet"));
  }

  // Execute child plan
  ExecutionResult child_result = child_executor->Execute(context);
  
  if (!child_result.IsSuccess()) {
    return child_result;  // Propagate error
  }

  // Apply OFFSET and LIMIT to the result
  std::vector<std::vector<type::Value>> limited_rows;
  const auto all_rows = child_result.GetRows();  // Materialize rows from ResultRow format

  // Skip OFFSET rows
  size_t start_idx = std::min(static_cast<size_t>(offset), all_rows.size());
  
  // Take up to LIMIT rows after offset
  size_t end_idx = std::min(start_idx + static_cast<size_t>(limit), all_rows.size());
  
  for (size_t i = start_idx; i < end_idx; ++i) {
    limited_rows.push_back(all_rows[i]);
  }

  // Return result with limited rows but same column names
  return ExecutionResult::SelectSuccess(
      std::move(limited_rows),
      std::move(child_result.column_names));
}

}  // namespace executor
}  // namespace sharddb
