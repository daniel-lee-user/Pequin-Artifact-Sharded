#pragma once
#include "../planner/predicate_expression.h"
#include "../catalog/table_schema.h"
#include "../storage/table/row.h"
#include "predicate_evaluator.h"
#include <iostream>
#include <string>

namespace sharddb {
namespace executor {

/**
 * Shared utility for evaluating join predicates that span two tables.
 * Used by all three join algorithm implementations.
 */
class JoinPredicateUtil {
 public:
  /**
   * Evaluate a predicate expression against a pair of rows from two different tables.
   * Handles cross-table ColumnComparisonExpression as well as single-table
   * predicates (ComparisonExpression, InExpression, BetweenExpression) and
   * logical connectives (AND, OR, NOT).
   */
  static bool Evaluate(
      const storage::Row* left_row,
      const storage::Row* right_row,
      const catalog::TableSchema* left_schema,
      const catalog::TableSchema* right_schema,
      const std::string& left_table_name,
      const std::string& right_table_name,
      const planner::PredicateExpression* predicate) {

    if (!predicate) return true;

    using namespace planner;

    // --- ColumnComparisonExpression (cross-table) ---
    if (auto* col_comp = dynamic_cast<const ColumnComparisonExpression*>(predicate)) {
      const storage::Row* lpr = nullptr;
      const storage::Row* rpr = nullptr;
      const catalog::TableSchema* lps = nullptr;
      const catalog::TableSchema* rps = nullptr;

      auto resolve = [&](const std::string& tq, const std::string& cn,
                         bool prefer_left,
                         const storage::Row*& out_row, const catalog::TableSchema*& out_schema) {
        if (!tq.empty()) {
          bool same_schema_self_join =
              (left_schema == right_schema) &&
              (left_schema->GetColumnIndex(cn) >= 0) &&
              (right_schema->GetColumnIndex(cn) >= 0);

          if (same_schema_self_join) {
            // In self-joins, parser qualifiers can be inconsistent; keep
            // deterministic left/right binding by operand position.
            if (prefer_left) {
              out_row = left_row;
              out_schema = left_schema;
            } else {
              out_row = right_row;
              out_schema = right_schema;
            }
          } else if (tq == left_table_name) {
            out_row = left_row;
            out_schema = left_schema;
          } else if (tq == right_table_name) {
            out_row = right_row;
            out_schema = right_schema;
          } else {
            // Fallback for cases where parser-qualified names don't match
            // logical join-side names (e.g., alias normalization differences).
            int il = left_schema->GetColumnIndex(cn);
            int ir = right_schema->GetColumnIndex(cn);
            if (il >= 0 && ir < 0)      { out_row = left_row;  out_schema = left_schema; }
            else if (ir >= 0 && il < 0) { out_row = right_row; out_schema = right_schema; }
            else if (il >= 0 && ir >= 0) {
              if (prefer_left) {
                out_row = left_row;
                out_schema = left_schema;
              } else {
                out_row = right_row;
                out_schema = right_schema;
              }
            }
          }
        } else {
          int il = left_schema->GetColumnIndex(cn);
          int ir = right_schema->GetColumnIndex(cn);
          if (il >= 0 && ir < 0)      { out_row = left_row;  out_schema = left_schema; }
          else if (ir >= 0 && il < 0)  { out_row = right_row; out_schema = right_schema; }
          else if (il >= 0 && ir >= 0) {
            if (prefer_left) {
              out_row = left_row;
              out_schema = left_schema;
            } else {
              out_row = right_row;
              out_schema = right_schema;
            }
          }
        }
      };

      resolve(col_comp->GetLeftTable(),  col_comp->GetLeftColumn(),  true, lpr, lps);
      resolve(col_comp->GetRightTable(), col_comp->GetRightColumn(), false, rpr, rps);

      if (!lpr || !rpr || !lps || !rps) return false;

      int li = lps->GetColumnIndex(col_comp->GetLeftColumn());
      int ri = rps->GetColumnIndex(col_comp->GetRightColumn());
      if (li < 0 || ri < 0) return false;

      const auto& lv = lpr->GetValue(li);
      const auto& rv = rpr->GetValue(ri);

      switch (predicate->GetType()) {
        case PredicateExprType::COMPARE_EQUAL:                  return lv.CompareEquals(rv) == CmpBool::CmpTrue;
        case PredicateExprType::COMPARE_NOT_EQUAL:              return lv.CompareNotEquals(rv) == CmpBool::CmpTrue;
        case PredicateExprType::COMPARE_LESS_THAN:              return lv.CompareLessThan(rv) == CmpBool::CmpTrue;
        case PredicateExprType::COMPARE_LESS_THAN_OR_EQUAL:     return lv.CompareLessThanEquals(rv) == CmpBool::CmpTrue;
        case PredicateExprType::COMPARE_GREATER_THAN:           return lv.CompareGreaterThan(rv) == CmpBool::CmpTrue;
        case PredicateExprType::COMPARE_GREATER_THAN_OR_EQUAL:  return lv.CompareGreaterThanEquals(rv) == CmpBool::CmpTrue;
        default: return false;
      }
    }

    // --- ComparisonExpression (single-table vs constant) ---
    if (auto* comp = dynamic_cast<const ComparisonExpression*>(predicate)) {
      const storage::Row* tr = nullptr;
      const catalog::TableSchema* ts = nullptr;
      const std::string& pt = comp->GetTableName();
      if (pt.empty()) {
        if (left_schema->GetColumnIndex(comp->GetColumnName()) >= 0)
          { tr = left_row; ts = left_schema; }
        else if (right_schema->GetColumnIndex(comp->GetColumnName()) >= 0)
          { tr = right_row; ts = right_schema; }
      } else {
        if (pt == left_table_name)       { tr = left_row;  ts = left_schema; }
        else if (pt == right_table_name) { tr = right_row; ts = right_schema; }
      }
      if (!tr || !ts) return false;
      return PredicateEvaluator::Evaluate(tr, ts, predicate);
    }

    // --- IN / BETWEEN ---
    if (dynamic_cast<const InExpression*>(predicate) ||
        dynamic_cast<const BetweenExpression*>(predicate)) {
      const std::string* cn = nullptr;
      if (auto* ie = dynamic_cast<const InExpression*>(predicate))      cn = &ie->GetColumnName();
      else if (auto* be = dynamic_cast<const BetweenExpression*>(predicate)) cn = &be->GetColumnName();
      if (cn) {
        if (left_schema->GetColumnIndex(*cn) >= 0)
          return PredicateEvaluator::Evaluate(left_row, left_schema, predicate);
        if (right_schema->GetColumnIndex(*cn) >= 0)
          return PredicateEvaluator::Evaluate(right_row, right_schema, predicate);
      }
      return false;
    }

    // --- Binary logical (AND / OR) ---
    if (auto* bl = dynamic_cast<const BinaryLogicalExpression*>(predicate)) {
      bool lr = Evaluate(left_row, right_row, left_schema, right_schema,
                         left_table_name, right_table_name, bl->GetLeft());
      if (predicate->GetType() == PredicateExprType::LOGICAL_AND && !lr) return false;
      if (predicate->GetType() == PredicateExprType::LOGICAL_OR  &&  lr) return true;
      bool rr = Evaluate(left_row, right_row, left_schema, right_schema,
                         left_table_name, right_table_name, bl->GetRight());
      return (predicate->GetType() == PredicateExprType::LOGICAL_AND) ? (lr && rr) : (lr || rr);
    }

    // --- Unary logical (NOT) ---
    if (auto* ul = dynamic_cast<const UnaryLogicalExpression*>(predicate)) {
      return !Evaluate(left_row, right_row, left_schema, right_schema,
                       left_table_name, right_table_name, ul->GetChild());
    }

    return true;
  }
};

}  // namespace executor
}  // namespace sharddb
