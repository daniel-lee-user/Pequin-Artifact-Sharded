#include "order_by_executor.h"
#include "seq_scan_executor.h"
#include "index_scan_executor.h"
#include "limit_executor.h"
#include "join_executor.h"
#include "../planner/seq_scan_plan.h"
#include "../planner/index_scan_plan.h"
#include "../planner/limit_plan.h"
#include "../planner/join_plan.h"
#include <algorithm>
#include <cstdint>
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
    case planner::PlanType::Join: {
      const auto* join_plan = static_cast<const planner::JoinPlan*>(child_plan);
      child_executor = std::make_unique<JoinExecutor>(join_plan, catalog_);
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

  // For join results, materialize into result_rows first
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
    Debug("Order by executed for query %s", context.getQueryStr().c_str());
  }

  if(child_result.result_rows.size() == 0) {
    // empty result
    Debug("EMPTY RESULT for query %s", context.getQueryStr().c_str());
    return child_result;
  }
  // Get column indices for ordering
  const auto& column_names = child_result.column_names;
  std::vector<std::pair<size_t, planner::OrderByDirection>> order_specs;
  
  for (const auto& order_col : order_columns) {
    // Resolve ORDER BY column against fully-qualified and unqualified outputs.
    auto it = std::find(column_names.begin(), column_names.end(), order_col.column_name);
    size_t col_idx = 0;
    bool found = false;

    if (it != column_names.end()) {
      col_idx = std::distance(column_names.begin(), it);
      found = true;
    } else {
      std::string unqual = order_col.column_name;
      size_t dot = unqual.rfind('.');
      if (dot != std::string::npos && dot + 1 < unqual.size()) {
        unqual = unqual.substr(dot + 1);
      }

      size_t match_idx = 0;
      size_t match_count = 0;
      for (size_t i = 0; i < child_result.unqual_column_names.size(); ++i) {
        if (child_result.unqual_column_names[i] == unqual) {
          ++match_count;
          match_idx = i;
        }
      }

      if (match_count == 1) {
        col_idx = match_idx;
        found = true;
      } else if (match_count > 1) {
        return ExecutionResult::Error(Status::ExecutionError(
            "ORDER BY column '" + order_col.column_name + "' is ambiguous"));
      }
    }

    if (!found) {
      return ExecutionResult::Error(Status::ExecutionError(
          "ORDER BY column '" + order_col.column_name + "' not found in result set"));
    }

    order_specs.push_back({col_idx, order_col.direction});
  }

  // Sort result_rows in-place — avoids materializing Values.
  // Use GetProjectedValue for proper column mapping on row_ptr results.
  auto& rows = child_result.result_rows;
  auto proj_map = child_result.BuildProjectionMap();

  auto row_less = [&order_specs, &child_result, &proj_map](const ResultRow& row1, const ResultRow& row2) {
    for (const auto& [col_idx, direction] : order_specs) {
      const auto& val1 = child_result.GetProjectedValue(row1, col_idx, proj_map);
      const auto& val2 = child_result.GetProjectedValue(row2, col_idx, proj_map);

      if (val1.CompareEquals(val2) == CmpBool::CmpTrue) {
        continue;
      }

      bool val1_less = val1.CompareLessThan(val2) == CmpBool::CmpTrue;
      if (direction == planner::OrderByDirection::ASC) {
        return val1_less;
      }
      return !val1_less;
    }
    return false;
  };

  // Top-N path: ORDER BY fused with LIMIT/OFFSET.
  // Keep only (offset + limit) best rows, then trim offset and final limit.
  if (plan_->HasTopN()) {
    uint64_t limit_u64 = plan_->GetTopNLimit();
    uint64_t offset_u64 = plan_->GetTopNOffset();

    size_t offset = static_cast<size_t>(offset_u64);
    size_t needed = rows.size();
    if (limit_u64 != UINT64_MAX) {
      size_t limit = static_cast<size_t>(limit_u64);
      if (offset >= rows.size()) {
        rows.clear();
        child_result.rows_affected = 0;
        return std::move(child_result);
      }
      needed = std::min(rows.size(), offset + limit);
    }

    // Partial sort first N rows only, then fully order that prefix.
    if (needed < rows.size()) {
      std::partial_sort(rows.begin(), rows.begin() + needed, rows.end(), row_less);
      rows.erase(rows.begin() + needed, rows.end());
    } else {
      std::stable_sort(rows.begin(), rows.end(), row_less);
    }

    // Apply offset and final limit inside ORDER BY (fused plan).
    size_t start = std::min(offset, rows.size());
    if (start > 0) {
      rows.erase(rows.begin(), rows.begin() + start);
    }
    if (limit_u64 != UINT64_MAX) {
      size_t limit = static_cast<size_t>(limit_u64);
      if (rows.size() > limit) {
        rows.erase(rows.begin() + limit, rows.end());
      }
    }
    child_result.rows_affected = rows.size();
    return std::move(child_result);
  }

  std::stable_sort(rows.begin(), rows.end(), row_less);

  // Return the child result directly — result_rows are now sorted in-place
  return std::move(child_result);
}

}  // namespace executor
}  // namespace sharddb
