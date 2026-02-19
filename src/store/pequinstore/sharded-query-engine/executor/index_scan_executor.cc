#include "index_scan_executor.h"
#include "seq_scan_executor.h"
#include "join_executor.h"
#include "predicate_evaluator.h"
#include "../type/value_factory.h"
#include "../planner/predicate_expression.h"
#include <iostream>

namespace sharddb {
namespace executor {

// Helper structure to store extracted key bounds
struct IndexKeyBounds {
  std::vector<type::Value> lower_bound;
  std::vector<type::Value> upper_bound;
  std::vector<type::Value> prefix;       // For partial composite key matches
  bool is_point_lookup = false;  // true if lower == upper for all keys
  bool has_bounds = false;        // true if we extracted meaningful bounds
  bool is_partial_key = false;    // true if we have a prefix match (some but not all keys)
  size_t num_exact_matches = 0;   // Number of leading columns with exact matches
};

// Extract index key bounds from predicate for the indexed columns
// Returns bounds that can be used for index range scan
IndexKeyBounds ExtractIndexKeyBounds(
    const planner::PredicateExpression* predicate,
    const std::vector<uint32_t>& indexed_columns,
    const catalog::TableSchema* schema) {
  
  IndexKeyBounds bounds;
  
  if (!predicate || indexed_columns.empty()) {
    return bounds;
  }
  
  // Initialize bounds with min/max for all indexed columns
  for (uint32_t col_idx : indexed_columns) {
    const auto& col = schema->GetColumns()[col_idx];
    bounds.lower_bound.push_back(type::ValueFactory::GetMinValueByType(col.type));
    bounds.upper_bound.push_back(type::ValueFactory::GetMaxValueByType(col.type));
  }
  
  // Track which columns have specific bounds
  std::vector<bool> has_lower(indexed_columns.size(), false);
  std::vector<bool> has_upper(indexed_columns.size(), false);
  std::vector<bool> has_exact(indexed_columns.size(), false);
  
  // Helper to extract constraints from a single comparison
  auto extract_from_comparison = [&](const planner::ComparisonExpression* comp_expr) {
    const std::string& col_name = comp_expr->GetColumnName();
    const type::Value& value = comp_expr->GetValue();
    
    // Find if this column is in the index
    for (size_t i = 0; i < indexed_columns.size(); ++i) {
      uint32_t col_idx = indexed_columns[i];
      const auto& col = schema->GetColumns()[col_idx];
      
      if (col.name == col_name) {
        // Found matching indexed column
        switch (comp_expr->GetType()) {
          case planner::PredicateExprType::COMPARE_EQUAL:
            bounds.lower_bound[i] = value.Copy();
            bounds.upper_bound[i] = value.Copy();
            has_exact[i] = true;
            has_lower[i] = true;
            has_upper[i] = true;
            break;
            
          case planner::PredicateExprType::COMPARE_GREATER_THAN:
            // col > value means lower_bound = value + epsilon
            // For simplicity, use value as lower bound (inclusive scan will filter)
            if (!has_lower[i]) {
              bounds.lower_bound[i] = value.Copy();
              has_lower[i] = true;
            } else {
              // Keep the more restrictive bound
              if (value.CompareGreaterThan(bounds.lower_bound[i]) == CmpBool::CmpTrue) {
                bounds.lower_bound[i] = value.Copy();
              }
            }
            break;
            
          case planner::PredicateExprType::COMPARE_GREATER_THAN_OR_EQUAL:
            if (!has_lower[i]) {
              bounds.lower_bound[i] = value.Copy();
              has_lower[i] = true;
            } else {
              if (value.CompareGreaterThan(bounds.lower_bound[i]) == CmpBool::CmpTrue) {
                bounds.lower_bound[i] = value.Copy();
              }
            }
            break;
            
          case planner::PredicateExprType::COMPARE_LESS_THAN:
            // col < value means upper_bound = value - epsilon
            // For simplicity, use value as upper bound (inclusive scan will filter)
            if (!has_upper[i]) {
              bounds.upper_bound[i] = value.Copy();
              has_upper[i] = true;
            } else {
              // Keep the more restrictive bound
              if (value.CompareLessThan(bounds.upper_bound[i]) == CmpBool::CmpTrue) {
                bounds.upper_bound[i] = value.Copy();
              }
            }
            break;
            
          case planner::PredicateExprType::COMPARE_LESS_THAN_OR_EQUAL:
            if (!has_upper[i]) {
              bounds.upper_bound[i] = value.Copy();
              has_upper[i] = true;
            } else {
              if (value.CompareLessThan(bounds.upper_bound[i]) == CmpBool::CmpTrue) {
                bounds.upper_bound[i] = value.Copy();
              }
            }
            break;
            
          default:
            // Other comparison types not useful for index bounds
            break;
        }
        break;  // Found the column, no need to continue
      }
    }
  };
  
  // Traverse predicate tree and extract bounds
  std::function<void(const planner::PredicateExpression*)> traverse = 
      [&](const planner::PredicateExpression* expr) {
    if (!expr) return;
    
    switch (expr->GetType()) {
      case planner::PredicateExprType::COMPARE_EQUAL:
      case planner::PredicateExprType::COMPARE_GREATER_THAN:
      case planner::PredicateExprType::COMPARE_GREATER_THAN_OR_EQUAL:
      case planner::PredicateExprType::COMPARE_LESS_THAN:
      case planner::PredicateExprType::COMPARE_LESS_THAN_OR_EQUAL: {
        const auto* comp_expr = static_cast<const planner::ComparisonExpression*>(expr);
        extract_from_comparison(comp_expr);
        break;
      }
      
      case planner::PredicateExprType::LOGICAL_AND: {
        // For AND, we can combine bounds from both sides
        const auto* logical_expr = static_cast<const planner::BinaryLogicalExpression*>(expr);
        traverse(logical_expr->GetLeft());
        traverse(logical_expr->GetRight());
        break;
      }
      
      case planner::PredicateExprType::LOGICAL_OR:
      case planner::PredicateExprType::LOGICAL_NOT:
        // For OR and NOT, we can't safely narrow bounds
        // Would need disjunctive index scans (future optimization)
        break;
        
      default:
        break;
    }
  };
  
  traverse(predicate);
  
  // Check if we have meaningful bounds
  bounds.has_bounds = false;
  for (size_t i = 0; i < indexed_columns.size(); ++i) {
    if (has_lower[i] || has_upper[i]) {
      bounds.has_bounds = true;
      break;
    }
  }
  
  // Check if this is a point lookup (all keys are exact matches)
  if (bounds.has_bounds) {
    bounds.is_point_lookup = true;
    for (size_t i = 0; i < indexed_columns.size(); ++i) {
      if (!has_exact[i]) {
        bounds.is_point_lookup = false;
        break;
      }
    }
  }
  
  // Check for partial composite key scenario - leading columns have exact matches
  // but not all columns are specified. This is perfect for prefix-based range scans.
  if (bounds.has_bounds && !bounds.is_point_lookup) {
    // Count consecutive exact matches from the beginning
    size_t consecutive_exact = 0;
    for (size_t i = 0; i < indexed_columns.size(); ++i) {
      if (has_exact[i]) {
        consecutive_exact = i + 1;
      } else {
        break;  // Stop at first non-exact column
      }
    }
    
    if (consecutive_exact > 0 && consecutive_exact < indexed_columns.size()) {
      // We have a partial key match - build prefix from exact matches
      bounds.is_partial_key = true;
      bounds.num_exact_matches = consecutive_exact;
      bounds.prefix.reserve(consecutive_exact);
      for (size_t i = 0; i < consecutive_exact; ++i) {
        bounds.prefix.push_back(bounds.lower_bound[i].Copy());
      }
    }
  }
  
  return bounds;
}

ExecutionResult IndexScanExecutor::Execute(const QueryContext& context) {
  if (!plan_ || !catalog_) {
    return ExecutionResult::Error(Status::ExecutionError("Invalid plan or catalog"));
  }

  // Check if we have child plans (e.g., from a JOIN)
  const auto& children = plan_->GetChildren();
  if (!children.empty()) {
    // Execute child plan and filter its results
    return ExecuteWithChild(context, children[0].get());
  }

  // Normal index scan path
  const std::string& table_name = plan_->GetTableName();
  const std::string& index_name = plan_->GetIndexName();
  
  // Get the table
  auto* table_entry = catalog_->GetTable(table_name);
  if (!table_entry) {
    return ExecutionResult::Error(Status::TableNotFound(table_name));
  }

  const auto* schema = table_entry->GetSchema();
  auto* table = table_entry->GetTable();
  
  // Get the index
  auto* index = table_entry->GetIndex(index_name);
  if (!index) {
    return ExecutionResult::Error(Status::ExecutionError("Index '" + index_name + "' not found"));
  }
  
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

  // Extract index key bounds from predicate
  std::vector<index::IndexEntry> index_entries;
  
  const auto* predicate = plan_->GetPredicate();
  
  // Get the indexed columns
  const auto& idx_cols = index->GetIndexedColumns();
  
  // OPTIMIZATION: Check if this is a primary key lookup
  const auto& pk_columns = table_entry->GetPrimaryKeyColumns();
  bool use_pk_lookup = false;
  const storage::Row* single_row = nullptr;
  
  if (predicate && !pk_columns.empty() && idx_cols == pk_columns) {
    // This index is on the primary key - check for direct lookup
    auto pk_values = PredicateEvaluator::ExtractPrimaryKeyEquality(
        predicate, pk_columns, schema);
    
    if (pk_values.has_value()) {
      // We have equality conditions on all PK columns - use direct lookup!
      use_pk_lookup = true;
      
      // OPTIMIZATION: Build key values in PK column order, serialize directly
      std::vector<type::Value> key_values;
      key_values.reserve(pk_columns.size());
      for (uint32_t pk_col_idx : pk_columns) {
        auto it = pk_values.value().find(pk_col_idx);
        if (it != pk_values.value().end()) {
          key_values.push_back(it->second);
        }
      }
      
  std::string key = storage::SerializeKey(key_values, schema, pk_columns);

  // Direct key lookup. Include purged versions if in purge mode
  bool include_purged = context.IsUndoDelete();
  single_row = table->LookupByKey(key, version_id, include_purged);
    }
  }
  
  if (use_pk_lookup) {
    // Primary key optimization path - process single row
    std::vector<const storage::Row*> matching_rows;
    
  if (single_row && !single_row->IsDeleted()) {
      // Still need to check remaining predicates
      bool matches = true;
      if (predicate) {
        matches = PredicateEvaluator::Evaluate(single_row, schema, predicate);
      }
      
      if (matches) {
        matching_rows.push_back(single_row);
      }
    }
    
    return ExecutionResult::SelectSuccessFromRows(std::move(matching_rows), std::move(column_names), schema);
  }
  
  // Regular index scan
  // Try to extract specific bounds from the predicate
  IndexKeyBounds bounds = ExtractIndexKeyBounds(predicate, idx_cols, schema);
  
  if (bounds.has_bounds) {
    // We extracted specific bounds - use them for a targeted range scan
    if (bounds.is_point_lookup) {
      // Point lookup optimization - exact match on all indexed columns
      // lower bound should be the key to lookup
      index_entries = index->Lookup(bounds.lower_bound, version_id);
    } else if (bounds.is_partial_key) {
      // Partial composite key scenario - use prefix-based range scan
      // Example: WHERE first_pk = X AND second_pk = Y (but third_pk is unspecified)
      // This efficiently scans only entries matching the prefix
      index_entries = index->PrefixScan(bounds.prefix, version_id);
    } else {
      // Range scan with extracted bounds
      index_entries = index->RangeScan(bounds.lower_bound, bounds.upper_bound, version_id);
    }
  } else {
    // No useful bounds extracted - fall back to full index scan
    std::vector<type::Value> lower_bound, upper_bound;
    lower_bound.reserve(idx_cols.size());  // OPTIMIZATION: Reserve capacity
    upper_bound.reserve(idx_cols.size());  // OPTIMIZATION: Reserve capacity
    for (uint32_t col_idx : idx_cols) {
      const auto& col = schema->GetColumns()[col_idx];
      lower_bound.push_back(type::ValueFactory::GetMinValueByType(col.type));
      upper_bound.push_back(type::ValueFactory::GetMaxValueByType(col.type));
    }
    index_entries = index->RangeScan(lower_bound, upper_bound, version_id);
  }

  // Fetch rows from index entries
  std::vector<const storage::Row*> matching_rows;
  
  for (const auto& entry : index_entries) {
    if (entry.deleted) continue;
    
    // Use primary key to lookup the row in the table
    // Use the query's version_id, not the entry's version_id
  // Use the query's include_purged flag when performing table lookup
  bool include_purged = context.IsUndoDelete();
  const storage::Row* row = table->LookupByKey(entry.primary_key, version_id, include_purged);
    
    // Skip deleted or purged rows - LookupByKey returns nullptr for purged rows
    if (!row || row->IsDeleted()) {
      continue;
    }
    
    // Apply remaining predicates not covered by index
    if (predicate) {
      bool matches = PredicateEvaluator::Evaluate(row, schema, predicate);
      if (!matches) continue;
    }
    
    // Zero-copy: just store the row pointer
    matching_rows.push_back(row);
  }

  return ExecutionResult::SelectSuccessFromRows(std::move(matching_rows), std::move(column_names), schema);
}

ExecutionResult IndexScanExecutor::ExecuteWithChild(const QueryContext& context, const planner::AbstractPlan* child_plan) {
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
  
  // Filter child results based on our predicate
  const auto& input_rows = child_result.GetRows();
  const auto& input_columns = child_result.GetColumnNames();
  
  std::vector<std::vector<type::Value>> result_rows;
  std::vector<std::string> result_columns = input_columns;  // Keep same columns
  
  // Apply predicate to filter rows from child
  for (const auto& row : input_rows) {
    bool matches = true;
    
    if (plan_->GetPredicate()) {
      // Need to evaluate predicate - but we don't have a Row object
      // For now, if there's a predicate, we can't filter child results
      // TODO: Implement predicate evaluation on value vectors
      matches = true;
    }
    
    if (matches) {
      std::vector<type::Value> row_copy;
      for (const auto& val : row) {
        row_copy.push_back(val.Copy());
      }
      result_rows.push_back(std::move(row_copy));
    }
  }
  
  return ExecutionResult::SelectSuccess(std::move(result_rows), std::move(result_columns));
}

}  // namespace executor
}  // namespace sharddb
