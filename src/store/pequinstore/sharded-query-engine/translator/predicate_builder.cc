#include "statement_translator.h"
#include "../type/value_factory.h"
#include <iostream>
#include <map>

namespace sharddb {
namespace parser {

// Helper function to convert hsql::Expr to Value (used by ExtractKeyValues)
static type::Value ExprToValue(const hsql::Expr* expr) {
  using namespace type;
  
  if (!expr) {
    // Return a safe placeholder for NULL
    return Value(TypeId::INTEGER, 0);
  }

  switch (expr->type) {
    case hsql::kExprLiteralInt:
      return ValueFactory::GetIntegerValue(static_cast<int32_t>(expr->ival));
    
    case hsql::kExprLiteralFloat:
      return ValueFactory::GetDecimalValue(expr->fval);
    
    case hsql::kExprLiteralString:
      if (expr->name) {
        return ValueFactory::GetVarcharValue(std::string(expr->name));
      }
      return ValueFactory::GetNullValueByType(TypeId::VARCHAR);
    
    case hsql::kExprLiteralNull:
      // Return INTEGER NULL instead of INVALID
      return ValueFactory::GetNullValueByType(TypeId::INTEGER);
    
    default:
      std::cerr << "ExprToValue: Unsupported expression type " << expr->type 
                << ", treating as NULL INTEGER" << std::endl;
      // Return INTEGER NULL instead of INVALID to avoid crashes
      return ValueFactory::GetNullValueByType(TypeId::INTEGER);
  }
}

std::unique_ptr<planner::PredicateExpression> StatementTranslator::BuildPredicateExpression(const hsql::Expr* expr) {
  using namespace planner;
  
  if (!expr) return nullptr;

  // Handle logical operators
  if (expr->type == hsql::kExprOperator) {
    switch (expr->opType) {
      case hsql::kOpAnd: {
        auto left = BuildPredicateExpression(expr->expr);
        auto right = BuildPredicateExpression(expr->expr2);
        if (!left || !right) return nullptr;
        return std::make_unique<BinaryLogicalExpression>(
            PredicateExprType::LOGICAL_AND, std::move(left), std::move(right));
      }
      
      case hsql::kOpOr: {
        auto left = BuildPredicateExpression(expr->expr);
        auto right = BuildPredicateExpression(expr->expr2);
        if (!left || !right) return nullptr;
        return std::make_unique<BinaryLogicalExpression>(
            PredicateExprType::LOGICAL_OR, std::move(left), std::move(right));
      }
      
      case hsql::kOpNot: {
        auto child = BuildPredicateExpression(expr->expr);
        if (!child) return nullptr;
        return std::make_unique<UnaryLogicalExpression>(std::move(child));
      }
      
      case hsql::kOpIsNull: {
        if (expr->expr && expr->expr->type == hsql::kExprColumnRef && expr->expr->name) {
          std::string column_name = expr->expr->name;
          type::Value null_value = type::ValueFactory::GetNullValueByType(type::TypeId::INTEGER);
          return std::make_unique<ComparisonExpression>(
              PredicateExprType::COMPARE_IS_NULL, std::move(column_name), std::move(null_value));
        }
        return nullptr;
      }
      
      case hsql::kOpBetween: {
        // BETWEEN: expr BETWEEN lower AND upper
        // expr->expr is the column, expr->exprList has [lower, upper]
        if (expr->expr && expr->expr->type == hsql::kExprColumnRef && 
            expr->expr->name && expr->exprList && expr->exprList->size() == 2) {
          std::string column_name = expr->expr->name;
          type::Value lower = ExprToValue((*expr->exprList)[0]);
          type::Value upper = ExprToValue((*expr->exprList)[1]);
          return std::make_unique<BetweenExpression>(
              std::move(column_name), std::move(lower), std::move(upper));
        }
        return nullptr;
      }
      
      case hsql::kOpIn: {
        // IN: column IN (value1, value2, ...)
        if (expr->expr && expr->expr->type == hsql::kExprColumnRef && 
            expr->expr->name && expr->exprList) {
          std::string column_name = expr->expr->name;
          std::vector<type::Value> values;
          for (auto* val_expr : *expr->exprList) {
            values.push_back(ExprToValue(val_expr));
          }
          return std::make_unique<InExpression>(std::move(column_name), std::move(values));
        }
        return nullptr;
      }
      
      // Comparison operators
      case hsql::kOpEquals:
      case hsql::kOpNotEquals:
      case hsql::kOpLess:
      case hsql::kOpLessEq:
      case hsql::kOpGreater:
      case hsql::kOpGreaterEq: {
        if (expr->expr && expr->expr->type == hsql::kExprColumnRef && 
            expr->expr->name && expr->expr2) {
          
          // Check if expr2 is also a column reference (for JOINs)
          if (expr->expr2->type == hsql::kExprColumnRef && expr->expr2->name) {
            // Both sides are column references - this is a ColumnComparisonExpression (for JOINs)
            std::string left_table = "";
            std::string left_col = expr->expr->name;
            std::string right_table = "";
            std::string right_col = expr->expr2->name;
            
            // Extract table names if they exist
            if (expr->expr->table) {
              left_table = expr->expr->table;
            }
            if (expr->expr2->table) {
              right_table = expr->expr2->table;
            }
            
            PredicateExprType pred_type;
            switch (expr->opType) {
              case hsql::kOpEquals:    pred_type = PredicateExprType::COMPARE_EQUAL; break;
              case hsql::kOpNotEquals: pred_type = PredicateExprType::COMPARE_NOT_EQUAL; break;
              case hsql::kOpLess:      pred_type = PredicateExprType::COMPARE_LESS_THAN; break;
              case hsql::kOpLessEq:    pred_type = PredicateExprType::COMPARE_LESS_THAN_OR_EQUAL; break;
              case hsql::kOpGreater:   pred_type = PredicateExprType::COMPARE_GREATER_THAN; break;
              case hsql::kOpGreaterEq: pred_type = PredicateExprType::COMPARE_GREATER_THAN_OR_EQUAL; break;
              default: return nullptr;
            }
            
            return std::make_unique<ColumnComparisonExpression>(
                pred_type, left_table, left_col, right_table, right_col);
          }
          
          // expr2 is a literal value - this is a ComparisonExpression
          std::string column_name = expr->expr->name;
          type::Value value = ExprToValue(expr->expr2);
          
          PredicateExprType pred_type;
          switch (expr->opType) {
            case hsql::kOpEquals:    pred_type = PredicateExprType::COMPARE_EQUAL; break;
            case hsql::kOpNotEquals: pred_type = PredicateExprType::COMPARE_NOT_EQUAL; break;
            case hsql::kOpLess:      pred_type = PredicateExprType::COMPARE_LESS_THAN; break;
            case hsql::kOpLessEq:    pred_type = PredicateExprType::COMPARE_LESS_THAN_OR_EQUAL; break;
            case hsql::kOpGreater:   pred_type = PredicateExprType::COMPARE_GREATER_THAN; break;
            case hsql::kOpGreaterEq: pred_type = PredicateExprType::COMPARE_GREATER_THAN_OR_EQUAL; break;
            default: return nullptr;
          }
          
          return std::make_unique<ComparisonExpression>(
              pred_type, std::move(column_name), std::move(value));
        }
        return nullptr;
      }
      
      default:
        std::cerr << "Warning: Unsupported operator " << expr->opType 
                  << " in predicate expression" << std::endl;
        return nullptr;
    }
  }

  std::cerr << "Warning: Unsupported expression type in predicate" << std::endl;
  return nullptr;
}

void StatementTranslator::ExtractPredicateColumns(const planner::PredicateExpression* expr, std::vector<std::string>& columns) {
  using namespace planner;
  
  if (!expr) return;
  
  switch (expr->GetType()) {
    case PredicateExprType::LOGICAL_AND:
    case PredicateExprType::LOGICAL_OR: {
      const auto* binary_expr = dynamic_cast<const BinaryLogicalExpression*>(expr);
      if (binary_expr) {
        ExtractPredicateColumns(binary_expr->GetLeft(), columns);
        ExtractPredicateColumns(binary_expr->GetRight(), columns);
      }
      break;
    }
    
    case PredicateExprType::LOGICAL_NOT: {
      const auto* unary_expr = dynamic_cast<const UnaryLogicalExpression*>(expr);
      if (unary_expr) {
        ExtractPredicateColumns(unary_expr->GetChild(), columns);
      }
      break;
    }
    
    case PredicateExprType::COMPARE_EQUAL:
    case PredicateExprType::COMPARE_NOT_EQUAL:
    case PredicateExprType::COMPARE_LESS_THAN:
    case PredicateExprType::COMPARE_LESS_THAN_OR_EQUAL:
    case PredicateExprType::COMPARE_GREATER_THAN:
    case PredicateExprType::COMPARE_GREATER_THAN_OR_EQUAL:
    case PredicateExprType::COMPARE_IS_NULL: {
      const auto* comp_expr = dynamic_cast<const ComparisonExpression*>(expr);
      if (comp_expr) {
        columns.push_back(comp_expr->GetColumnName());
      }
      break;
    }
    
    case PredicateExprType::COMPARE_BETWEEN: {
      const auto* between_expr = dynamic_cast<const BetweenExpression*>(expr);
      if (between_expr) {
        columns.push_back(between_expr->GetColumnName());
      }
      break;
    }
    
    case PredicateExprType::COMPARE_IN: {
      const auto* in_expr = dynamic_cast<const InExpression*>(expr);
      if (in_expr) {
        columns.push_back(in_expr->GetColumnName());
      }
      break;
    }
    
    default:
      break;
  }
}

// Legacy helper functions for backward compatibility
bool StatementTranslator::ExtractPredicates(const hsql::Expr* expr, std::vector<planner::Predicate>& predicates) {
  using namespace planner;
  
  if (!expr) return false;

  // Handle AND expressions - recursively extract from both sides
  if (expr->type == hsql::kExprOperator && expr->opType == hsql::kOpAnd) {
    if (expr->expr && !ExtractPredicates(expr->expr, predicates)) {
      return false;
    }
    if (expr->expr2 && !ExtractPredicates(expr->expr2, predicates)) {
      return false;
    }
    return true;
  }

  // Handle OR expressions
  if (expr->type == hsql::kExprOperator && expr->opType == hsql::kOpOr) {
    if (expr->expr && !ExtractPredicates(expr->expr, predicates)) {
      return false;
    }
    if (expr->expr2 && !ExtractPredicates(expr->expr2, predicates)) {
      return false;
    }
    return true;
  }

  // Handle NOT expressions
  if (expr->type == hsql::kExprOperator && expr->opType == hsql::kOpNot) {
    if (expr->expr && !ExtractPredicates(expr->expr, predicates)) {
      return false;
    }
    return true;
  }

  // Handle IS NULL
  if (expr->type == hsql::kExprOperator && expr->opType == hsql::kOpIsNull) {
    if (expr->expr && expr->expr->type == hsql::kExprColumnRef) {
      std::string column_name = expr->expr->name ? expr->expr->name : "";
      if (column_name.empty()) return false;
      
      type::Value null_value = type::ValueFactory::GetNullValueByType(type::TypeId::INTEGER);
      predicates.push_back({std::move(column_name), "IS NULL", std::move(null_value)});
      return true;
    }
  }

  // Handle comparison operators
  if (expr->type == hsql::kExprOperator) {
    if (expr->expr && expr->expr->type == hsql::kExprColumnRef && expr->expr2) {
      std::string column_name = expr->expr->name ? expr->expr->name : "";
      if (column_name.empty()) return false;

      std::string op;
      switch (expr->opType) {
        case hsql::kOpEquals:        op = "="; break;
        case hsql::kOpNotEquals:     op = "!="; break;
        case hsql::kOpLess:          op = "<"; break;
        case hsql::kOpLessEq:        op = "<="; break;
        case hsql::kOpGreater:       op = ">"; break;
        case hsql::kOpGreaterEq:     op = ">="; break;
        case hsql::kOpLike:          op = "LIKE"; break;
        case hsql::kOpNotLike:       op = "NOT LIKE"; break;
        case hsql::kOpILike:         op = "ILIKE"; break;
        case hsql::kOpIn:            op = "IN"; break;
        case hsql::kOpBetween:       op = "BETWEEN"; break;
        default:
          std::cerr << "Warning: Unsupported operator " << expr->opType << " in WHERE clause" << std::endl;
          return false;
      }

      type::Value value = ExprToValue(expr->expr2);
      predicates.push_back({std::move(column_name), std::move(op), std::move(value)});
      return true;
    }
  }

  std::cerr << "Warning: Unsupported WHERE clause expression" << std::endl;
  return false;
}

bool StatementTranslator::ExtractKeyValues(const hsql::Expr* expr, std::vector<type::Value>& key_values) {
  if (!expr) return false;

  // Handle AND expressions - recursively extract from both sides
  if (expr->type == hsql::kExprOperator && expr->opType == hsql::kOpAnd) {
    if (expr->expr && !ExtractKeyValues(expr->expr, key_values)) {
      return false;
    }
    if (expr->expr2 && !ExtractKeyValues(expr->expr2, key_values)) {
      return false;
    }
    return true;
  }

  // Handle simple equality: col = value
  if (expr->type == hsql::kExprOperator && expr->opType == hsql::kOpEquals) {
    if (expr->expr && expr->expr->type == hsql::kExprColumnRef && expr->expr2) {
      key_values.push_back(ExprToValue(expr->expr2));
      return true;
    }
  }

  std::cerr << "Warning: Unsupported WHERE clause expression" << std::endl;
  return false;
}

// New function for composite primary keys - extracts column name-value pairs
bool StatementTranslator::ExtractKeyColumnValues(const hsql::Expr* expr, 
                                                  std::map<std::string, type::Value>& key_map) {
  if (!expr) return false;

  // Handle AND expressions - recursively extract from both sides
  if (expr->type == hsql::kExprOperator && expr->opType == hsql::kOpAnd) {
    if (expr->expr && !ExtractKeyColumnValues(expr->expr, key_map)) {
      return false;
    }
    if (expr->expr2 && !ExtractKeyColumnValues(expr->expr2, key_map)) {
      return false;
    }
    return true;
  }

  // Handle simple equality: col = value
  if (expr->type == hsql::kExprOperator && expr->opType == hsql::kOpEquals) {
    if (expr->expr && expr->expr->type == hsql::kExprColumnRef && expr->expr2) {
      // Extract column name
      std::string col_name = expr->expr->name ? expr->expr->name : "";
      if (col_name.empty()) {
        std::cerr << "Error: Column name is empty in WHERE clause" << std::endl;
        return false;
      }
      
      // Extract value
      type::Value value = ExprToValue(expr->expr2);
      
      // Store in map
      key_map[col_name] = value;
      return true;
    }
  }

  std::cerr << "Warning: Unsupported WHERE clause expression in ExtractKeyColumnValues" << std::endl;
  return false;
}

}  // namespace parser
}  // namespace sharddb
