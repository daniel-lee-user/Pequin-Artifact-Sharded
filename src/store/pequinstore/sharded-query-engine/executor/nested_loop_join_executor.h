#pragma once
#include "scan_result_materializer.h"
#include "../planner/join_plan.h"
#include "../catalog/catalog.h"

namespace sharddb {
namespace executor {

/**
 * Nested-loop join executor.
 * Best for: small datasets, or when one side has a very selective index.
 * Supports all join types (INNER, LEFT, RIGHT, FULL).
 *
 * The left and right inputs are pre-collected JoinRowData vectors that have
 * already been filtered by child scan plans (predicate pushdown).
 */
class NestedLoopJoinExecutor {
 public:
  /**
   * Execute the nested-loop join.
   *
   * @param left_rows   Filtered rows from the left table
   * @param right_rows  Filtered rows from the right table
   * @param join_type   INNER / LEFT / RIGHT / FULL
   * @param left_schema Schema of the left table
   * @param right_schema Schema of the right table
   * @param left_table  Name of the left table
   * @param right_table Name of the right table
   * @param predicate   The join predicate (ON condition + residual)
   * @param join_tuples Output vector of matching tuple pairs
   */
  static void Execute(
      const std::vector<JoinRowData>& left_rows,
      const std::vector<JoinRowData>& right_rows,
      planner::JoinType join_type,
      const catalog::TableSchema* left_schema,
      const catalog::TableSchema* right_schema,
      const std::string& left_table,
      const std::string& right_table,
      const planner::PredicateExpression* predicate,
      std::vector<JoinTuple>& join_tuples);
};

}  // namespace executor
}  // namespace sharddb
