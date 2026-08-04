#include "statement_translator.h"
#include "../type/value_factory.h"
#include "../catalog/table_schema.h"
#include <iostream>
#include <map>

namespace sharddb {
namespace parser {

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

// ---------------------------------------------------------------------------
// Predicate decomposition for join pushdown & hash-join key extraction
// ---------------------------------------------------------------------------

// Classify a single (non-AND) predicate node:
//   0 = left-only, 1 = right-only, 2 = cross-table equality (hash-joinable),
//   3 = cross-table other (residual), 4 = unknown / both / OR tree.
static int ClassifyPredicate(
    const planner::PredicateExpression* pred,
    const catalog::TableSchema* left_schema,
    const catalog::TableSchema* right_schema,
    const std::string& left_table,
    const std::string& right_table) {
  using namespace planner;

  // ComparisonExpression — column vs constant → belongs to exactly one table
  if (auto* comp = dynamic_cast<const ComparisonExpression*>(pred)) {
    const std::string& tbl = comp->GetTableName();
    const std::string& col = comp->GetColumnName();
    if (!tbl.empty()) {
      return (tbl == left_table) ? 0 : (tbl == right_table) ? 1 : 4;
    }
    // Unqualified — resolve by schema
    bool in_left  = left_schema->GetColumnIndex(col) >= 0;
    bool in_right = right_schema->GetColumnIndex(col) >= 0;
    if (in_left && !in_right) return 0;
    if (in_right && !in_left) return 1;
    // Ambiguous — treat as residual
    return 4;
  }

  // ColumnComparisonExpression — two columns, possibly cross-table
  if (auto* cc = dynamic_cast<const ColumnComparisonExpression*>(pred)) {
    // Determine which table each side belongs to
    auto side = [&](const std::string& tbl, const std::string& col) -> int {
      // -1=unknown, 0=left, 1=right
      if (!tbl.empty()) {
        if (tbl == left_table) return 0;
        if (tbl == right_table) return 1;
        return -1;
      }
      bool in_l = left_schema->GetColumnIndex(col) >= 0;
      bool in_r = right_schema->GetColumnIndex(col) >= 0;
      if (in_l && !in_r) return 0;
      if (in_r && !in_l) return 1;
      return -1;  // ambiguous
    };
    int ls = side(cc->GetLeftTable(), cc->GetLeftColumn());
    int rs = side(cc->GetRightTable(), cc->GetRightColumn());
    if (ls < 0 || rs < 0) return 4;
    if (ls == rs) {
      // For self-joins, same-side classification is unsafe: parser alias
      // resolution may collapse both sides to one alias. Keep as residual.
      if (left_schema == right_schema) return 3;
      // Same-table comparison — treat as single-table filter
      // (e.g. s_i_id = s_i_id tautology)
      return ls;  // 0 or 1
    }
    // Cross-table
    if (pred->GetType() == PredicateExprType::COMPARE_EQUAL) return 2;
    return 3;
  }

  // InExpression / BetweenExpression — single column
  if (auto* in_e = dynamic_cast<const InExpression*>(pred)) {
    bool in_l = left_schema->GetColumnIndex(in_e->GetColumnName()) >= 0;
    bool in_r = right_schema->GetColumnIndex(in_e->GetColumnName()) >= 0;
    if (in_l && !in_r) return 0;
    if (in_r && !in_l) return 1;
    return 4;
  }
  if (auto* bt = dynamic_cast<const BetweenExpression*>(pred)) {
    bool in_l = left_schema->GetColumnIndex(bt->GetColumnName()) >= 0;
    bool in_r = right_schema->GetColumnIndex(bt->GetColumnName()) >= 0;
    if (in_l && !in_r) return 0;
    if (in_r && !in_l) return 1;
    return 4;
  }

  // Everything else (OR, NOT, complex) → residual
  return 4;
}

void StatementTranslator::DecomposeJoinPredicate(
    const planner::PredicateExpression* predicate,
    const catalog::TableSchema* left_schema,
    const catalog::TableSchema* right_schema,
    const std::string& left_table,
    const std::string& right_table,
    std::vector<std::unique_ptr<planner::PredicateExpression>>& left_parts,
    std::vector<std::unique_ptr<planner::PredicateExpression>>& right_parts,
    std::vector<planner::JoinKeyPair>& join_keys,
    std::vector<std::unique_ptr<planner::PredicateExpression>>& residual_parts) {
  using namespace planner;

  if (!predicate) return;

  // If this is a top-level AND, recurse into both branches
  if (auto* bin = dynamic_cast<const BinaryLogicalExpression*>(predicate)) {
    if (predicate->GetType() == PredicateExprType::LOGICAL_AND) {
      DecomposeJoinPredicate(bin->GetLeft(), left_schema, right_schema,
                             left_table, right_table,
                             left_parts, right_parts, join_keys, residual_parts);
      DecomposeJoinPredicate(bin->GetRight(), left_schema, right_schema,
                             left_table, right_table,
                             left_parts, right_parts, join_keys, residual_parts);
      return;
    }
  }

  // Leaf-level predicate — classify and place in the right bucket
  int cls = ClassifyPredicate(predicate, left_schema, right_schema,
                              left_table, right_table);
  switch (cls) {
    case 0:  // left-only
      left_parts.push_back(predicate->Clone());
      break;
    case 1:  // right-only
      right_parts.push_back(predicate->Clone());
      break;
    case 2: { // cross-table equality → hash-join key
      auto* cc = dynamic_cast<const ColumnComparisonExpression*>(predicate);
      if (cc) {
        // Determine which column is left, which is right
        auto side = [&](const std::string& tbl, const std::string& col) -> int {
          if (!tbl.empty()) return (tbl == left_table) ? 0 : 1;
          return (left_schema->GetColumnIndex(col) >= 0) ? 0 : 1;
        };
        int ls = side(cc->GetLeftTable(), cc->GetLeftColumn());
        JoinKeyPair kp;
        kp.left_table = left_table;
        kp.right_table = right_table;
        if (ls == 0) {
          kp.left_column = cc->GetLeftColumn();
          kp.right_column = cc->GetRightColumn();
        } else {
          kp.left_column = cc->GetRightColumn();
          kp.right_column = cc->GetLeftColumn();
        }
        join_keys.push_back(std::move(kp));
      } else {
        residual_parts.push_back(predicate->Clone());
      }
      break;
    }
    case 3:  // cross-table non-equality
    case 4:  // unknown / OR / complex
    default:
      residual_parts.push_back(predicate->Clone());
      break;
  }
}

std::unique_ptr<planner::PredicateExpression> StatementTranslator::CombineWithAnd(
    std::vector<std::unique_ptr<planner::PredicateExpression>>& parts) {
  if (parts.empty()) return nullptr;
  auto result = std::move(parts[0]);
  for (size_t i = 1; i < parts.size(); ++i) {
    result = std::make_unique<planner::BinaryLogicalExpression>(
        planner::PredicateExprType::LOGICAL_AND,
        std::move(result), std::move(parts[i]));
  }
  return result;
}

}  // namespace parser
}  // namespace sharddb
