#include "aggregate_executor.h"
#include "seq_scan_executor.h"
#include "index_scan_executor.h"
#include "order_by_executor.h"
#include "limit_executor.h"
#include "join_executor.h"
#include "../planner/seq_scan_plan.h"
#include "../planner/index_scan_plan.h"
#include "../planner/order_by_plan.h"
#include "../planner/limit_plan.h"
#include "../planner/join_plan.h"
#include <unordered_map>
#include <unordered_set>
#include <algorithm>
#include <cmath>
#include <iostream>

namespace sharddb {
namespace executor {

// Helper to create a composite key from group-by column values in a ResultRow.
// Uses a projection map for correct column access on row_ptr results.
static std::string MakeGroupKeyFromRow(const ResultRow& row,
                                       const std::vector<size_t>& group_by_indices,
                                       const ExecutionResult& result,
                                       const std::vector<int>& proj_map) {
  std::string key;
  key.reserve(group_by_indices.size() * 11);
  for (size_t idx : group_by_indices) {
    key += result.GetProjectedValue(row, idx, proj_map).ToString() + "|";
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
  std::unordered_set<std::string> distinct_set;  // For DISTINCT aggregates

  void Update(const type::Value& val, bool distinct, const std::string &func_name) {
    if(val.IsNull()) {
      // don't consider null values for updating
      return;
    }
    if(distinct) {
      std::string key = val.ToString();
      if(distinct_set.find(key) != distinct_set.end()) {
        return;
      }
      distinct_set.insert(std::move(key));
    }
    count++;
    
    // Handle numeric aggregates
    if(func_name[0] == 'S') { // SUM
      if (val.GetTypeId() == type::TypeId::INTEGER) {
        sum += static_cast<double>(val.GetAs<int32_t>());
      } else if (val.GetTypeId() == type::TypeId::BIGINT) {
        sum += static_cast<double>(val.GetAs<int64_t>());
      } else if (val.GetTypeId() == type::TypeId::SMALLINT) {
        sum += static_cast<double>(val.GetAs<int16_t>());
      } else if (val.GetTypeId() == type::TypeId::TINYINT) {
        sum += static_cast<double>(val.GetAs<int8_t>());
      } else if (val.GetTypeId() == type::TypeId::DECIMAL) {
        sum += val.GetAs<double>();
      }
    } else if(func_name[0] == 'M') { // MIN or MAX
      if (!initialized) {
        min_val = val;
        max_val = val;
        initialized = true;
      } else {
        if (func_name == "MIN" && val.CompareLessThan(min_val) == CmpBool::CmpTrue) {
          min_val = val;
        } else if (func_name == "MAX" && val.CompareGreaterThan(max_val) == CmpBool::CmpTrue) {
          max_val = val;
        }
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
  Debug("executing aggregate");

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
    case planner::PlanType::Join: {
      const auto* join_plan = static_cast<const planner::JoinPlan*>(child_plan);
      child_executor = std::make_unique<JoinExecutor>(join_plan, catalog_);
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

  // Preserve snapshot source rows from the child — aggregates don't filter
  // rows, so all source rows contribute to the aggregate result.
  std::vector<SnapshotSourceRow> saved_snapshot_sources =
      std::move(child_result.snapshot_source_rows);

  const auto& group_by_columns = plan_->GetGroupByColumns();
  const auto& aggregates = plan_->GetAggregates();
  const auto& child_column_names = child_result.column_names;

  // Find indices for group by columns
  std::vector<size_t> group_by_indices;
  group_by_indices.reserve(group_by_columns.size());
  for (const auto& col_name : group_by_columns) {
    auto it = std::find(child_column_names.cbegin(), child_column_names.cend(), col_name);
    if (it != child_column_names.cend()) {
      group_by_indices.push_back(
          static_cast<size_t>(std::distance(child_column_names.cbegin(), it)));
      continue;
    }

    auto uit = std::find(child_result.unqual_column_names.cbegin(),
                         child_result.unqual_column_names.cend(), col_name);
    if (uit != child_result.unqual_column_names.cend()) {
      group_by_indices.push_back(static_cast<size_t>(
          std::distance(child_result.unqual_column_names.cbegin(), uit)));
      continue;
    }

    return ExecutionResult::Error(Status::ExecutionError(
        "GROUP BY column '" + col_name + "' not found in result set"));
  }

  // Find indices for aggregate columns
  std::vector<size_t> agg_col_idx;
  agg_col_idx.reserve(aggregates.size());
  for (const auto& agg : aggregates) {
    if (agg.column_name == "*") {
      agg_col_idx.push_back(SIZE_MAX);
    } else {
      auto it = std::find(child_column_names.cbegin(), child_column_names.cend(),
                          agg.column_name);
      if (it != child_column_names.cend()) {
        agg_col_idx.push_back(
            static_cast<size_t>(std::distance(child_column_names.cbegin(), it)));
        continue;
      }

      auto uit = std::find(child_result.unqual_column_names.cbegin(),
                           child_result.unqual_column_names.cend(),
                           agg.column_name);
      if (uit != child_result.unqual_column_names.cend()) {
        agg_col_idx.push_back(static_cast<size_t>(
            std::distance(child_result.unqual_column_names.cbegin(), uit)));
        continue;
      }

      return ExecutionResult::Error(Status::ExecutionError(
          "Aggregate column '" + agg.column_name + "' not found in result set"));
    }
  }

  // Group rows and compute aggregates — iterate result_rows directly (no GetRows() copy).
  // For join results, we must materialize first since data is in join_tuples, not result_rows.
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
  }
  
  // Build projection map for correct column access on row_ptr results.
  auto proj_map = child_result.BuildProjectionMap();
  std::unordered_map<std::string, std::vector<AggregateState>> groups;
  std::unordered_map<std::string, std::vector<type::Value>> group_key_values;
  Debug("result rows size is %lu", child_result.result_rows.size());
  if (group_by_columns.empty()) {
    groups["__global__"] = std::vector<AggregateState>(aggregates.size());
    group_key_values["__global__"] = {};
  }
  for (const auto& result_row : child_result.result_rows) {
    std::string group_key;
    if (group_by_columns.empty()) {
      group_key = "__global__";
    } else {
      group_key = MakeGroupKeyFromRow(result_row, group_by_indices, child_result, proj_map);
    }
    
    // Initialize aggregate states for this group if needed
    if (groups.find(group_key) == groups.end()) {
      groups[group_key] = std::vector<AggregateState>(aggregates.size());
      // Copy group-by values only once per unique group
      std::vector<type::Value> group_values;
      group_values.reserve(group_by_indices.size());
      for (size_t idx : group_by_indices) {
        group_values.push_back(child_result.GetProjectedValue(result_row, idx, proj_map).Copy());
      }
      group_key_values[group_key] = std::move(group_values);
    }
    
    // Update aggregate states — GetProjectedValue() returns const Value& (zero-copy)
    for (size_t i = 0; i < agg_col_idx.size(); i++) {
      if (agg_col_idx[i] == SIZE_MAX) {
        groups[group_key][i].Update(type::Value(type::TypeId::INTEGER, 1), aggregates[i].distinct, aggregates[i].function_name);
      } else {
        groups[group_key][i].Update(child_result.GetProjectedValue(result_row, agg_col_idx[i], proj_map), aggregates[i].distinct, aggregates[i].function_name);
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
    std::string agg_name;
    if (agg.distinct) {
      agg_name = agg.function_name + "(DISTINCT " + agg.column_name + ")";
    } else {
      agg_name = agg.function_name + "(" + agg.column_name + ")";
    }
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
      const auto& func_name = aggregates[i].function_name;
      bool is_distinct = aggregates[i].distinct;
      
      if (func_name == "COUNT") {
        int32_t count_val = is_distinct 
            ? static_cast<int32_t>(state.distinct_set.size())
            : static_cast<int32_t>(state.count);
        result_row.push_back(type::Value(type::TypeId::INTEGER, count_val));
      } else if (func_name == "SUM") {
          if (state.count == 0)
            result_row.push_back(type::Value());
          else
            result_row.push_back(type::Value(type::TypeId::DECIMAL, state.sum));
      } else if (func_name == "AVG") {
        if (state.count == 0)
            result_row.push_back(type::Value());
        else
            result_row.push_back(type::Value(type::TypeId::DECIMAL, state.sum / state.count));
      } else if (func_name == "MIN") {
          if (!state.initialized)
            result_row.push_back(type::Value());
          else
            result_row.push_back(state.min_val);
      } else if (func_name == "MAX") {
        if (!state.initialized)
          result_row.push_back(type::Value());
        else
          result_row.push_back(state.max_val);
      } else {
        return ExecutionResult::Error(Status::ExecutionError(
            "Unsupported aggregate function: " + func_name));
      }
    }
    
    result_rows.push_back(std::move(result_row));
  }

  auto result = ExecutionResult::SelectSuccess(std::move(result_rows), std::move(result_column_names));
  result.snapshot_source_rows = std::move(saved_snapshot_sources);
  return result;
}

}  // namespace executor
}  // namespace sharddb
