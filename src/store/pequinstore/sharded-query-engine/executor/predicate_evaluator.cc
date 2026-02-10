#include "predicate_evaluator.h"
#include <iostream>

namespace sharddb {
namespace executor {

bool PredicateEvaluator::Evaluate(const storage::Row* row,
                                   const catalog::TableSchema* schema,
                                   const planner::PredicateExpression* expr) {
  using namespace planner;
  
  if (!expr) return true;  // No predicate means all rows match

  switch (expr->GetType()) {
    case PredicateExprType::LOGICAL_AND:
    case PredicateExprType::LOGICAL_OR:
      return EvaluateBinaryLogical(row, schema, 
                                   static_cast<const BinaryLogicalExpression*>(expr));
    
    case PredicateExprType::LOGICAL_NOT:
      return EvaluateUnaryLogical(row, schema,
                                  static_cast<const UnaryLogicalExpression*>(expr));
    
    case PredicateExprType::COMPARE_IN:
      return EvaluateIn(row, schema, static_cast<const InExpression*>(expr));
    
    case PredicateExprType::COMPARE_BETWEEN:
      return EvaluateBetween(row, schema, static_cast<const BetweenExpression*>(expr));
    
    case PredicateExprType::COMPARE_EQUAL:
    case PredicateExprType::COMPARE_NOT_EQUAL:
    case PredicateExprType::COMPARE_LESS_THAN:
    case PredicateExprType::COMPARE_LESS_THAN_OR_EQUAL:
    case PredicateExprType::COMPARE_GREATER_THAN:
    case PredicateExprType::COMPARE_GREATER_THAN_OR_EQUAL:
    case PredicateExprType::COMPARE_IS_NULL:
    case PredicateExprType::COMPARE_IS_NOT_NULL:
      return EvaluateComparison(row, schema, static_cast<const ComparisonExpression*>(expr));
    
    default:
      std::cerr << "Warning: Unsupported predicate expression type" << std::endl;
      return false;
  }
}

bool PredicateEvaluator::EvaluateComparison(const storage::Row* row,
                                            const catalog::TableSchema* schema,
                                            const planner::ComparisonExpression* expr) {
  using namespace planner;
  
  int col_idx = schema->GetColumnIndex(expr->GetColumnName());
  if (col_idx < 0) {
    std::cerr << "Warning: Column '" << expr->GetColumnName() 
              << "' not found in predicate evaluation" << std::endl;
    return false;
  }
  
  const type::Value& col_value = row->GetValue(col_idx);
  
  // Handle IS NULL and IS NOT NULL
  if (expr->GetType() == PredicateExprType::COMPARE_IS_NULL) {
    return col_value.IsNull();
  }
  if (expr->GetType() == PredicateExprType::COMPARE_IS_NOT_NULL) {
    return !col_value.IsNull();
  }
  
  // For other comparisons, get the predicate value
  const type::Value& pred_value = expr->GetValue();
  
  switch (expr->GetType()) {
    case PredicateExprType::COMPARE_EQUAL:
      return col_value.CompareEquals(pred_value) == CmpBool::CmpTrue;
    case PredicateExprType::COMPARE_NOT_EQUAL:
      return col_value.CompareNotEquals(pred_value) == CmpBool::CmpTrue;
    case PredicateExprType::COMPARE_LESS_THAN:
      return col_value.CompareLessThan(pred_value) == CmpBool::CmpTrue;
    case PredicateExprType::COMPARE_LESS_THAN_OR_EQUAL:
      return col_value.CompareLessThanEquals(pred_value) == CmpBool::CmpTrue;
    case PredicateExprType::COMPARE_GREATER_THAN:
      return col_value.CompareGreaterThan(pred_value) == CmpBool::CmpTrue;
    case PredicateExprType::COMPARE_GREATER_THAN_OR_EQUAL:
      return col_value.CompareGreaterThanEquals(pred_value) == CmpBool::CmpTrue;
    default:
      return false;
  }
}

bool PredicateEvaluator::EvaluateIn(const storage::Row* row,
                                    const catalog::TableSchema* schema,
                                    const planner::InExpression* expr) {
  int col_idx = schema->GetColumnIndex(expr->GetColumnName());
  if (col_idx < 0) return false;
  
  const type::Value& col_value = row->GetValue(col_idx);
  const auto& values = expr->GetValues();
  
  // Check if column value matches any of the IN list values
  for (const auto& val : values) {
    if (col_value.CompareEquals(val) == CmpBool::CmpTrue) {
      return true;
    }
  }
  return false;
}

bool PredicateEvaluator::EvaluateBetween(const storage::Row* row,
                                         const catalog::TableSchema* schema,
                                         const planner::BetweenExpression* expr) {
  int col_idx = schema->GetColumnIndex(expr->GetColumnName());
  if (col_idx < 0) return false;
  
  const type::Value& col_value = row->GetValue(col_idx);
  const type::Value& lower = expr->GetLower();
  const type::Value& upper = expr->GetUpper();
  
  // Check if col_value >= lower AND col_value <= upper
  bool above_lower = col_value.CompareGreaterThanEquals(lower) == CmpBool::CmpTrue;
  bool below_upper = col_value.CompareLessThanEquals(upper) == CmpBool::CmpTrue;
  return above_lower && below_upper;
}

bool PredicateEvaluator::EvaluateBinaryLogical(const storage::Row* row,
                                                const catalog::TableSchema* schema,
                                                const planner::BinaryLogicalExpression* expr) {
  using namespace planner;
  
  if (expr->GetType() == PredicateExprType::LOGICAL_AND) {
    // Short-circuit AND: if left is false, don't evaluate right
    bool left_result = Evaluate(row, schema, expr->GetLeft());
    if (!left_result) return false;
    return Evaluate(row, schema, expr->GetRight());
  } else if (expr->GetType() == PredicateExprType::LOGICAL_OR) {
    // Short-circuit OR: if left is true, don't evaluate right
    bool left_result = Evaluate(row, schema, expr->GetLeft());
    if (left_result) return true;
    return Evaluate(row, schema, expr->GetRight());
  }
  
  return false;
}

bool PredicateEvaluator::EvaluateUnaryLogical(const storage::Row* row,
                                               const catalog::TableSchema* schema,
                                               const planner::UnaryLogicalExpression* expr) {
  // NOT: negate the child result
  return !Evaluate(row, schema, expr->GetChild());
}

std::optional<std::map<uint32_t, type::Value>> PredicateEvaluator::ExtractPrimaryKeyEquality(
    const planner::PredicateExpression* expr,
    const std::vector<uint32_t>& pk_columns,
    const catalog::TableSchema* schema) {
  using namespace planner;
  
  if (!expr || pk_columns.empty()) {
    return std::nullopt;
  }

  std::map<uint32_t, type::Value> pk_values;
  
  // Helper lambda to extract equality from a single expression
  auto extract_from_expr = [&](const PredicateExpression* e) -> bool {
    if (e->GetType() == PredicateExprType::COMPARE_EQUAL) {
      auto* cmp = static_cast<const ComparisonExpression*>(e);
      const std::string& col_name = cmp->GetColumnName();
      int col_idx = schema->GetColumnIndex(col_name);
      
      if (col_idx < 0) return false;
      
      // Check if this is a primary key column
      for (uint32_t pk_col : pk_columns) {
        if (static_cast<uint32_t>(col_idx) == pk_col) {
          pk_values[pk_col] = cmp->GetValue().Copy();
          return true;
        }
      }
    }
    return false;
  };
  
  // Recursively walk the expression tree looking for PK equalities
  std::function<void(const PredicateExpression*)> walk_tree = [&](const PredicateExpression* e) {
    if (!e) return;
    
    if (e->GetType() == PredicateExprType::LOGICAL_AND) {
      // For AND, both sides might contain PK equalities
      auto* binary = static_cast<const BinaryLogicalExpression*>(e);
      walk_tree(binary->GetLeft());
      walk_tree(binary->GetRight());
    } else if (e->GetType() == PredicateExprType::COMPARE_EQUAL) {
      extract_from_expr(e);
    }
    // For OR, NOT, etc., we can't use index optimization safely
  };
  
  walk_tree(expr);
  
  // Check if we found ALL primary key columns
  if (pk_values.size() == pk_columns.size()) {
    return pk_values;
  }
  
  return std::nullopt;
}

}  // namespace executor
}  // namespace sharddb
