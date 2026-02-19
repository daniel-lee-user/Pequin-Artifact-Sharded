#include "join_executor.h"
#include "predicate_evaluator.h"
#include "seq_scan_executor.h"
#include "index_scan_executor.h"
#include "../type/value_factory.h"
#include <iostream>

namespace sharddb {
namespace executor {

ExecutionResult JoinExecutor::Execute(const QueryContext& context) {
  if (!plan_ || !catalog_) {
    return ExecutionResult::Error(Status::ExecutionError("Invalid plan or catalog"));
  }

  const std::string& table_name_1 = plan_->GetTable1();
  const std::string& table_name_2 = plan_->GetTable2();
  
  // Get the tables
  auto* table_entry_1 = catalog_->GetTable(table_name_1);
  if (!table_entry_1) {
    return ExecutionResult::Error(Status::TableNotFound(table_name_1));
  }
  
  auto* table_entry_2 = catalog_->GetTable(table_name_2);
  if (!table_entry_2) {
    return ExecutionResult::Error(Status::TableNotFound(table_name_2));
  }

  const auto* schema_1 = table_entry_1->GetSchema();
  const auto* schema_2 = table_entry_2->GetSchema();
  storage::Table* table_1 = table_entry_1->GetTable();
  storage::Table* table_2 = table_entry_2->GetTable();
  
  // Create join metadata
  auto join_metadata = std::make_shared<JoinMetadata>();
  join_metadata->include_purged = context.IsUndoDelete();  // Propagate purge mode
  join_metadata->AddTable(table_1, schema_1, table_name_1);
  join_metadata->AddTable(table_2, schema_2, table_name_2);
  
  const auto& version_id = context.GetVersionId();
  std::vector<JoinTuple> join_tuples;
  planner::JoinType join_type = plan_->GetJoinType();
  
  // Get the join predicate
  const planner::PredicateExpression* join_predicate = plan_->GetPredicate();
  
  // Collect all rows from both tables using ForEachRow
  // We need to materialize rows into vectors since we can't iterate multiple times
  struct RowData {
    std::string primary_key;
    const storage::Row* row_ptr;
  };
  
  std::vector<RowData> left_rows;
  std::vector<RowData> right_rows;
  
  // Collect left table rows (include purged if in purge mode)
  bool include_purged = context.IsUndoDelete();
  table_1->ForEachRow(version_id, [&](const std::string& key, const storage::Row* row) {
    left_rows.push_back({key, row});
  }, include_purged);
  
  // Collect right table rows (include purged if in purge mode)
  table_2->ForEachRow(version_id, [&](const std::string& key, const storage::Row* row) {
    right_rows.push_back({key, row});
  }, include_purged);
  
  // Perform join based on join type
  if (join_type == planner::JoinType::INNER) {
    for (const auto& left_data : left_rows) {
      for (const auto& right_data : right_rows) {
        // Evaluate the join predicate
        if (EvaluateJoinPredicate(left_data.row_ptr, right_data.row_ptr, schema_1, schema_2, 
                                  table_name_1, table_name_2, join_predicate)) {
          join_tuples.emplace_back(left_data.primary_key, right_data.primary_key);
        }
      }
    }
  } else if (join_type == planner::JoinType::LEFT) {
    for (const auto& left_data : left_rows) {
      bool matched = false;
      
      for (const auto& right_data : right_rows) {
        // Evaluate the join predicate
        if (EvaluateJoinPredicate(left_data.row_ptr, right_data.row_ptr, schema_1, schema_2,
                                  table_name_1, table_name_2, join_predicate)) {
          matched = true;
          join_tuples.emplace_back(left_data.primary_key, right_data.primary_key);
        }
      }
      
      if (!matched) {
        JoinTuple tuple;
        tuple.primary_keys.push_back(left_data.primary_key);
        tuple.primary_keys.push_back("");  // NULL for right table
        join_tuples.push_back(std::move(tuple));
      }
    }
  } else if (join_type == planner::JoinType::RIGHT) {
    std::set<std::string> matched_right_keys;
    
    for (const auto& left_data : left_rows) {
      for (const auto& right_data : right_rows) {
        // Evaluate the join predicate
        if (EvaluateJoinPredicate(left_data.row_ptr, right_data.row_ptr, schema_1, schema_2,
                                  table_name_1, table_name_2, join_predicate)) {
          matched_right_keys.insert(right_data.primary_key);
          join_tuples.emplace_back(left_data.primary_key, right_data.primary_key);
        }
      }
    }
    
    // Add unmatched right rows
    for (const auto& right_data : right_rows) {
      if (matched_right_keys.find(right_data.primary_key) == matched_right_keys.end()) {
        JoinTuple tuple;
        tuple.primary_keys.push_back("");  // NULL for left table
        tuple.primary_keys.push_back(right_data.primary_key);
        join_tuples.push_back(std::move(tuple));
      }
    }
  } else if (join_type == planner::JoinType::FULL) {
    std::set<std::string> matched_left_keys;
    std::set<std::string> matched_right_keys;
    
    for (const auto& left_data : left_rows) {
      bool found_match = false;
      
      for (const auto& right_data : right_rows) {
        // Evaluate the join predicate
        if (EvaluateJoinPredicate(left_data.row_ptr, right_data.row_ptr, schema_1, schema_2,
                                  table_name_1, table_name_2, join_predicate)) {
          found_match = true;
          matched_left_keys.insert(left_data.primary_key);
          matched_right_keys.insert(right_data.primary_key);
          join_tuples.emplace_back(left_data.primary_key, right_data.primary_key);
        }
      }
      
      if (!found_match) {
        JoinTuple tuple;
        tuple.primary_keys.push_back(left_data.primary_key);
        tuple.primary_keys.push_back("");  // NULL for right table
        join_tuples.push_back(std::move(tuple));
      }
    }
    
    // Add unmatched right rows
    for (const auto& right_data : right_rows) {
      if (matched_right_keys.find(right_data.primary_key) == matched_right_keys.end()) {
        JoinTuple tuple;
        tuple.primary_keys.push_back("");  // NULL for left table
        tuple.primary_keys.push_back(right_data.primary_key);
        join_tuples.push_back(std::move(tuple));
      }
    }
  }

  // Apply WHERE clause filtering if present
  const planner::PredicateExpression* where_predicate = plan_->GetWherePredicate();
  if (where_predicate) {
    std::vector<JoinTuple> filtered_tuples;
    for (const auto& tuple : join_tuples) {
      // Get the rows for this tuple
      const storage::Row* left_row = nullptr;
      const storage::Row* right_row = nullptr;
      
      if (tuple.primary_keys.size() >= 1 && !tuple.primary_keys[0].empty()) {
        left_row = table_1->LookupByKey(tuple.primary_keys[0], version_id, include_purged);
      }
      if (tuple.primary_keys.size() >= 2 && !tuple.primary_keys[1].empty()) {
        right_row = table_2->LookupByKey(tuple.primary_keys[1], version_id, include_purged);
      }
      
      // Evaluate WHERE predicate on the joined row
      // Note: For rows that are NULL (outer joins), we skip them or handle appropriately
      bool passes_where = false;
      if (left_row || right_row) {
        // We need to evaluate the WHERE predicate which can reference columns from either table
        passes_where = EvaluateJoinPredicate(left_row, right_row, schema_1, schema_2,
                                             table_name_1, table_name_2, where_predicate);
      }
      
      if (passes_where) {
        filtered_tuples.push_back(tuple);
      }
    }
    join_tuples = std::move(filtered_tuples);
  }

  // Build column names
  std::vector<std::string> column_names;
  const auto& cols1 = schema_1->GetColumns();
  const auto& cols2 = schema_2->GetColumns();
  column_names.reserve(cols1.size() + cols2.size());  // OPTIMIZATION: Reserve capacity
  for (const auto& col : cols1) {
    column_names.push_back(table_name_1 + "." + col.name);
  }
  for (const auto& col : cols2) {
    column_names.push_back(table_name_2 + "." + col.name);
  }
  
  // Return join tuples (zero-copy!)
  return ExecutionResult::SelectSuccessFromJoin(
      std::move(join_tuples),
      std::move(join_metadata),
      std::move(column_names),
      version_id,
      context.IsUndoDelete());
}

std::unique_ptr<AbstractExecutor> JoinExecutor::CreateChildExecutor(const planner::AbstractPlan* child_plan) {
  if (!child_plan) return nullptr;

  switch (child_plan->GetType()) {
    case planner::PlanType::SeqScan: {
      const auto* seq_scan_plan = static_cast<const planner::SeqScanPlan*>(child_plan);
      return std::make_unique<SeqScanExecutor>(seq_scan_plan, catalog_);
    }
    case planner::PlanType::IndexScan: {
      const auto* index_scan_plan = static_cast<const planner::IndexScanPlan*>(child_plan);
      return std::make_unique<IndexScanExecutor>(index_scan_plan, catalog_);
    }
    case planner::PlanType::Join: {
      const auto* join_plan = static_cast<const planner::JoinPlan*>(child_plan);
      return std::make_unique<JoinExecutor>(join_plan, catalog_);
    }
    default:
      std::cerr << "Unsupported child plan type in JOIN" << std::endl;
      return nullptr;
  }
}

bool JoinExecutor::EvaluateJoinPredicate(
    const storage::Row* left_row,
    const storage::Row* right_row,
    const catalog::TableSchema* left_schema,
    const catalog::TableSchema* right_schema,
    const std::string& left_table_name,
    const std::string& right_table_name,
    const planner::PredicateExpression* predicate) {
  
  if (!predicate) return true;  // No predicate means match all
  
  using namespace planner;
  
  // Handle ColumnComparisonExpression (cross-table comparison)
  // This is the only case we can't delegate to PredicateEvaluator since it involves two rows
  if (auto* col_comp = dynamic_cast<const ColumnComparisonExpression*>(predicate)) {
    // Determine which row corresponds to which column
    const storage::Row* left_pred_row = nullptr;
    const storage::Row* right_pred_row = nullptr;
    const catalog::TableSchema* left_pred_schema = nullptr;
    const catalog::TableSchema* right_pred_schema = nullptr;
    
    // Match predicate tables to actual tables
    if (col_comp->GetLeftTable() == left_table_name) {
      left_pred_row = left_row;
      left_pred_schema = left_schema;
    } else if (col_comp->GetLeftTable() == right_table_name) {
      left_pred_row = right_row;
      left_pred_schema = right_schema;
    }
    
    if (col_comp->GetRightTable() == left_table_name) {
      right_pred_row = left_row;
      right_pred_schema = left_schema;
    } else if (col_comp->GetRightTable() == right_table_name) {
      right_pred_row = right_row;
      right_pred_schema = right_schema;
    }
    
    if (!left_pred_row || !right_pred_row || !left_pred_schema || !right_pred_schema) {
      std::cerr << "Warning: Could not resolve table names in join predicate" << std::endl;
      return false;
    }
    
    // Get column indices
    int left_col_idx = left_pred_schema->GetColumnIndex(col_comp->GetLeftColumn());
    int right_col_idx = right_pred_schema->GetColumnIndex(col_comp->GetRightColumn());
    
    if (left_col_idx < 0 || right_col_idx < 0) {
      std::cerr << "Warning: Column not found in join predicate" << std::endl;
      return false;
    }
    
    const auto& left_val = left_pred_row->GetValue(left_col_idx);
    const auto& right_val = right_pred_row->GetValue(right_col_idx);
    
    // Evaluate comparison using the same logic as Value comparisons
    switch (predicate->GetType()) {
      case PredicateExprType::COMPARE_EQUAL:
        return left_val.CompareEquals(right_val) == CmpBool::CmpTrue;
      case PredicateExprType::COMPARE_NOT_EQUAL:
        return left_val.CompareNotEquals(right_val) == CmpBool::CmpTrue;
      case PredicateExprType::COMPARE_LESS_THAN:
        return left_val.CompareLessThan(right_val) == CmpBool::CmpTrue;
      case PredicateExprType::COMPARE_LESS_THAN_OR_EQUAL:
        return left_val.CompareLessThanEquals(right_val) == CmpBool::CmpTrue;
      case PredicateExprType::COMPARE_GREATER_THAN:
        return left_val.CompareGreaterThan(right_val) == CmpBool::CmpTrue;
      case PredicateExprType::COMPARE_GREATER_THAN_OR_EQUAL:
        return left_val.CompareGreaterThanEquals(right_val) == CmpBool::CmpTrue;
      default:
        return false;
    }
  }
  
  // Handle ComparisonExpression (single-table comparison with constant)
  // Delegate to PredicateEvaluator after determining which table it applies to
  if (auto* comp = dynamic_cast<const ComparisonExpression*>(predicate)) {
    const storage::Row* target_row = nullptr;
    const catalog::TableSchema* target_schema = nullptr;
    
    // Determine which table this predicate applies to
    const std::string& pred_table = comp->GetTableName();
    if (pred_table.empty()) {
      // No table qualifier - try to find column in either schema
      int col_idx = left_schema->GetColumnIndex(comp->GetColumnName());
      if (col_idx >= 0) {
        target_row = left_row;
        target_schema = left_schema;
      } else {
        col_idx = right_schema->GetColumnIndex(comp->GetColumnName());
        if (col_idx >= 0) {
          target_row = right_row;
          target_schema = right_schema;
        }
      }
    } else {
      // Table qualifier specified
      if (pred_table == left_table_name) {
        target_row = left_row;
        target_schema = left_schema;
      } else if (pred_table == right_table_name) {
        target_row = right_row;
        target_schema = right_schema;
      }
    }
    
    if (!target_row || !target_schema) {
      return false;
    }
    
    // Delegate to PredicateEvaluator for all single-table predicates
    return PredicateEvaluator::Evaluate(target_row, target_schema, predicate);
  }
  
  // Handle IN and BETWEEN expressions - try both tables and delegate to PredicateEvaluator
  if (dynamic_cast<const InExpression*>(predicate) || 
      dynamic_cast<const BetweenExpression*>(predicate)) {
    // These don't have table qualifiers, so we need to check which schema has the column
    const std::string* column_name = nullptr;
    if (auto* in_expr = dynamic_cast<const InExpression*>(predicate)) {
      column_name = &in_expr->GetColumnName();
    } else if (auto* between_expr = dynamic_cast<const BetweenExpression*>(predicate)) {
      column_name = &between_expr->GetColumnName();
    }
    
    if (column_name) {
      int col_idx = left_schema->GetColumnIndex(*column_name);
      if (col_idx >= 0) {
        return PredicateEvaluator::Evaluate(left_row, left_schema, predicate);
      } else {
        col_idx = right_schema->GetColumnIndex(*column_name);
        if (col_idx >= 0) {
          return PredicateEvaluator::Evaluate(right_row, right_schema, predicate);
        }
      }
    }
    return false;
  }
  
  // Handle logical operators (AND, OR, NOT) - recursively evaluate
  if (auto* binary_logical = dynamic_cast<const BinaryLogicalExpression*>(predicate)) {
    bool left_result = EvaluateJoinPredicate(left_row, right_row, left_schema, right_schema,
                                             left_table_name, right_table_name, binary_logical->GetLeft());
    
    // Short-circuit evaluation
    if (predicate->GetType() == PredicateExprType::LOGICAL_AND && !left_result) {
      return false;
    }
    if (predicate->GetType() == PredicateExprType::LOGICAL_OR && left_result) {
      return true;
    }
    
    bool right_result = EvaluateJoinPredicate(left_row, right_row, left_schema, right_schema,
                                              left_table_name, right_table_name, binary_logical->GetRight());
    
    if (predicate->GetType() == PredicateExprType::LOGICAL_AND) {
      return left_result && right_result;
    } else if (predicate->GetType() == PredicateExprType::LOGICAL_OR) {
      return left_result || right_result;
    }
  }
  
  if (auto* unary_logical = dynamic_cast<const UnaryLogicalExpression*>(predicate)) {
    bool child_result = EvaluateJoinPredicate(left_row, right_row, left_schema, right_schema,
                                              left_table_name, right_table_name, unary_logical->GetChild());
    return !child_result;  // NOT
  }
  
  return true;
}

}  // namespace executor
}  // namespace sharddb
