#include "aggregate_executor.h"
#include "seq_scan_executor.h"
#include "index_scan_executor.h"
#include "order_by_executor.h"
#include "limit_executor.h"
#include "../planner/seq_scan_plan.h"
#include "../planner/index_scan_plan.h"
#include "../planner/order_by_plan.h"
#include "../planner/limit_plan.h"
#include <unordered_map>
#include <algorithm>
#include <cmath>
#include <iostream>

namespace sharddb {
namespace executor {

// Helper to create a composite key from multiple group by values
std::string MakeGroupKey(const std::vector<type::Value>& values) {
  std::string key;
  // OPTIMIZATION: Pre-reserve approximate capacity to avoid reallocations
  // Assume average of 10 chars per value + 1 separator
  key.reserve(values.size() * 11);
  for (const auto& val : values) {
    key += val.ToString() + "|";
  }
  return key;
}

// Aggregate state for a single group
struct AggregateState {
  int64_t count = 0;
  double sum = 0.0;
  type::Value min_val = type::Value(type::TypeId::INTEGER, 0);
  type::Value max_val = type::Value(type::TypeId::INTEGER, 0);
  bool initialized = false;

  void Update(const type::Value& val) {
    count++;
    
    // Handle numeric aggregates
    if (val.GetTypeId() == type::TypeId::INTEGER || 
        val.GetTypeId() == type::TypeId::BIGINT ||
        val.GetTypeId() == type::TypeId::SMALLINT ||
        val.GetTypeId() == type::TypeId::TINYINT) {
      sum += val.GetAs<int64_t>();
    } else if (val.GetTypeId() == type::TypeId::DECIMAL) {
      sum += val.GetAs<double>();
    }
    
    // Handle MIN/MAX
    if (!initialized) {
      min_val = val;
      max_val = val;
      initialized = true;
    } else {
      if (val.CompareLessThan(min_val) == CmpBool::CmpTrue) {
        min_val = val;
      }
      if (val.CompareGreaterThan(max_val) == CmpBool::CmpTrue) {
        max_val = val;
      }
    }
  }
};

ExecutionResult AggregateExecutor::Execute(const QueryContext& context) {
  if (!plan_) {
    return ExecutionResult::Error(Status::ExecutionError("Invalid AGGREGATE plan"));
  }

  // Execute child plan first
  //TODO: What if there are multiple child plans?
  const auto& children = plan_->GetChildren();
  if (children.empty()) {
    return ExecutionResult::Error(Status::ExecutionError("AGGREGATE plan has no child plan"));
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
    case planner::PlanType::Limit: {
      const auto* limit_plan = static_cast<const planner::LimitPlan*>(child_plan);
      child_executor = std::make_unique<LimitExecutor>(limit_plan, catalog_);
      break;
    }
    default:
      return ExecutionResult::Error(Status::ExecutionError(
          "AGGREGATE does not support this child plan type yet"));
  }

  // Execute child plan
  ExecutionResult child_result = child_executor->Execute(context);
  
  if (!child_result.IsSuccess()) {
    return child_result;
  }

  const auto& group_by_columns = plan_->GetGroupByColumns();
  const auto& aggregates = plan_->GetAggregates();
  const auto& child_column_names = child_result.column_names;
  const auto child_rows = child_result.GetRows();  // Materialize rows from ResultRow format

  // Find indices for group by columns
  std::vector<size_t> group_by_indices;
  group_by_indices.reserve(group_by_columns.size());  // OPTIMIZATION: Reserve capacity
  for (const auto& col_name : group_by_columns) {
    auto it = std::find(child_column_names.begin(), child_column_names.end(), col_name);
    if (it == child_column_names.end()) {
      return ExecutionResult::Error(Status::ExecutionError(
          "GROUP BY column '" + col_name + "' not found in result set"));
    }
    group_by_indices.push_back(std::distance(child_column_names.begin(), it));
  }

  // Find indices for aggregate columns
  std::vector<std::pair<std::string, size_t>> aggregate_info;  // (function_name, column_index)
  aggregate_info.reserve(aggregates.size());  // OPTIMIZATION: Reserve capacity
  for (const auto& agg : aggregates) {
    if (agg.column_name == "*") {
      // COUNT(*) doesn't need a specific column
      aggregate_info.push_back({agg.function_name, SIZE_MAX});
    } else {
      auto it = std::find(child_column_names.begin(), child_column_names.end(), agg.column_name);
      if (it == child_column_names.end()) {
        return ExecutionResult::Error(Status::ExecutionError(
            "Aggregate column '" + agg.column_name + "' not found in result set"));
      }
      aggregate_info.push_back({agg.function_name, std::distance(child_column_names.begin(), it)});
    }
  }

  // Group rows and compute aggregates
  std::unordered_map<std::string, std::vector<AggregateState>> groups;
  std::unordered_map<std::string, std::vector<type::Value>> group_key_values;

  for (const auto& row : child_rows) {
    // Extract group by values
    std::vector<type::Value> group_values;
    group_values.reserve(group_by_indices.size());  // OPTIMIZATION: Reserve capacity
    for (size_t idx : group_by_indices) {
      group_values.push_back(row[idx]);
    }
    
    std::string group_key = MakeGroupKey(group_values);
    
    // Initialize aggregate states for this group if needed
    if (groups.find(group_key) == groups.end()) {
      groups[group_key] = std::vector<AggregateState>(aggregates.size());
      group_key_values[group_key] = group_values;
    }
    
    // Update aggregate states
    for (size_t i = 0; i < aggregate_info.size(); i++) {
      const auto& [func_name, col_idx] = aggregate_info[i];
      
      if (func_name == "COUNT") {
        groups[group_key][i].count++;
      } else if (col_idx != SIZE_MAX) {
        groups[group_key][i].Update(row[col_idx]);
      }
    }
  }

  // Build result rows
  std::vector<std::vector<type::Value>> result_rows;
  result_rows.reserve(groups.size());  // OPTIMIZATION: Reserve capacity for result rows
  std::vector<std::string> result_column_names;
  result_column_names.reserve(group_by_columns.size() + aggregates.size());  // OPTIMIZATION: Reserve capacity

  // Add group by column names
  for (const auto& col_name : group_by_columns) {
    result_column_names.push_back(col_name);
  }

  // Add aggregate column names
  for (const auto& agg : aggregates) {
    std::string agg_name = agg.function_name + "(" + agg.column_name + ")";
    result_column_names.push_back(agg_name);
  }

  // Generate result rows for each group
  for (const auto& [group_key, agg_states] : groups) {
    std::vector<type::Value> result_row;
    result_row.reserve(group_by_columns.size() + aggregates.size());  // OPTIMIZATION: Reserve capacity
    
    // Add group by values
    const auto& group_vals = group_key_values[group_key];
    for (const auto& val : group_vals) {
      result_row.push_back(val);
    }
    
    // Add aggregate values
    for (size_t i = 0; i < agg_states.size(); i++) {
      const auto& state = agg_states[i];
      const auto& [func_name, col_idx] = aggregate_info[i];
      
      if (func_name == "COUNT") {
        result_row.push_back(type::Value(type::TypeId::INTEGER, static_cast<int32_t>(state.count)));
      } else if (func_name == "SUM") {
        result_row.push_back(type::Value(type::TypeId::DECIMAL, state.sum));
      } else if (func_name == "AVG") {
        double avg = state.count > 0 ? state.sum / state.count : 0.0;
        result_row.push_back(type::Value(type::TypeId::DECIMAL, avg));
      } else if (func_name == "MIN") {
        result_row.push_back(state.min_val);
      } else if (func_name == "MAX") {
        result_row.push_back(state.max_val);
      } else {
        return ExecutionResult::Error(Status::ExecutionError(
            "Unsupported aggregate function: " + func_name));
      }
    }
    
    result_rows.push_back(std::move(result_row));
  }

  return ExecutionResult::SelectSuccess(std::move(result_rows), std::move(result_column_names));
}

}  // namespace executor
}  // namespace sharddb
