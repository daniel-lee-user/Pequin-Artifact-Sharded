#pragma once
#include "../planner/predicate_expression.h"
#include "../catalog/table_schema.h"
#include "../storage/table/row.h"
#include "../type/value.h"
#include <map>
#include <optional>

namespace sharddb {
namespace executor {

/**
 * Shared utility class for evaluating predicate expressions on table rows.
 * Used by SeqScanExecutor, UpdateExecutor, DeleteExecutor, etc.
 */
class PredicateEvaluator {
 public:
  /**
   * Evaluate a predicate expression tree against a row.
   * 
   * @param row The row to evaluate
   * @param schema The table schema
   * @param expr The predicate expression (nullptr means always true)
   * @return true if the row satisfies the predicate, false otherwise
   */
  static bool Evaluate(const storage::Row* row,
                       const catalog::TableSchema* schema,
                       const planner::PredicateExpression* expr);

  /**
   * Extract primary key equality conditions from a predicate.
   * This enables optimization: if all PK columns have equality constraints,
   * we can use direct key lookup instead of table scan.
   * 
   * @param expr The predicate expression
   * @param pk_columns Vector of primary key column indices
   * @param schema The table schema
   * @return Map from PK column index to value if all PK columns have equality,
   *         empty optional otherwise
   */
  static std::optional<std::map<uint32_t, type::Value>> ExtractPrimaryKeyEquality(
      const planner::PredicateExpression* expr,
      const std::vector<uint32_t>& pk_columns,
      const catalog::TableSchema* schema);

 private:
  // Helper methods for different expression types
  static bool EvaluateComparison(const storage::Row* row,
                                 const catalog::TableSchema* schema,
                                 const planner::ComparisonExpression* expr);
  
  static bool EvaluateIn(const storage::Row* row,
                        const catalog::TableSchema* schema,
                        const planner::InExpression* expr);
  
  static bool EvaluateBetween(const storage::Row* row,
                             const catalog::TableSchema* schema,
                             const planner::BetweenExpression* expr);
  
  static bool EvaluateBinaryLogical(const storage::Row* row,
                                    const catalog::TableSchema* schema,
                                    const planner::BinaryLogicalExpression* expr);
  
  static bool EvaluateUnaryLogical(const storage::Row* row,
                                   const catalog::TableSchema* schema,
                                   const planner::UnaryLogicalExpression* expr);
};

}  // namespace executor
}  // namespace sharddb
