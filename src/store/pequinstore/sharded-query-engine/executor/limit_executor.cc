#include "limit_executor.h"
#include "seq_scan_executor.h"
#include "index_scan_executor.h"
#include "order_by_executor.h"
#include "join_executor.h"
#include "../planner/seq_scan_plan.h"
#include "../planner/index_scan_plan.h"
#include "../planner/order_by_plan.h"
#include "../planner/join_plan.h"
#include <cstdint>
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
    case planner::PlanType::Join: {
      const auto* join_plan = static_cast<const planner::JoinPlan*>(child_plan);
      child_executor = std::make_unique<JoinExecutor>(join_plan, catalog_);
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

  // For join results, materialize into result_rows first.
  if (child_result.is_join_result && child_result.join_metadata) {
    auto materialized = child_result.MaterializeJoinResult();
    child_result.is_join_result = false;
    child_result.join_tuples.clear();
    child_result.join_metadata.reset();
    child_result.schema = nullptr;
    child_result.result_rows.clear();
    child_result.result_rows.reserve(materialized.size());
    for (auto& row_vals : materialized) {
      child_result.result_rows.push_back(ResultRow::FromValues(std::move(row_vals)));
    }
    child_result.rows_affected = child_result.result_rows.size();
    Debug("Limit executed for query %s", context.getQueryStr().c_str());
  }

  if(child_result.result_rows.size() == 0) {
    // empty child result
    Debug("Limit is empty for query %s", context.getQueryStr().c_str());
    return std::move(child_result);
  }

  // Apply OFFSET and LIMIT directly on result_rows — avoids materializing Values.
  auto& rows = child_result.result_rows;

  // Skip OFFSET rows
  size_t start_idx = std::min(static_cast<size_t>(offset), rows.size());
  
  // Take up to LIMIT rows after offset
  size_t end_idx = rows.size();
  if (limit != UINT64_MAX) {
    end_idx = std::min(start_idx + static_cast<size_t>(limit), rows.size());
  }
  
  // Erase rows outside the [start_idx, end_idx) window.
  // Erase tail first so indices stay valid.
  if (end_idx < rows.size()) {
    rows.erase(rows.begin() + end_idx, rows.end());
  }
  if (start_idx > 0) {
    rows.erase(rows.begin(), rows.begin() + start_idx);
  }
  child_result.rows_affected = rows.size();

  return std::move(child_result);
}

}  // namespace executor
}  // namespace sharddb
