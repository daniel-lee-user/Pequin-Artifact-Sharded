#pragma once
#include "scan_result_materializer.h"
#include "../planner/join_plan.h"
#include "../catalog/table_schema.h"
#include "../storage/table/row.h"
#include <vector>
#include <string>

namespace sharddb {
namespace executor {

/**
 * Merge join executor.
 * Best for: inputs already sorted on the join key (e.g. via an index).
 * Currently supports INNER joins with single equality key only.
 *
 * Both inputs must be pre-sorted on their respective join key column.
 * The algorithm walks both sorted lists in tandem, matching equal keys.
 */
class MergeJoinExecutor {
 public:
  /**
   * Execute the merge join.
   *
   * @param left_rows     Filtered, **sorted** rows from the left table
   * @param right_rows    Filtered, **sorted** rows from the right table
   * @param left_schema   Schema of the left table
   * @param right_schema  Schema of the right table
   * @param left_table    Name of the left table
   * @param right_table   Name of the right table
   * @param join_keys     Equality key pairs (must have at least one)
   * @param residual      Non-equality cross-table predicate
   * @param join_tuples   Output vector of matching tuple pairs
   * @return true if merge join was successfully executed, false if it could not be used
   */
  static bool Execute(
      const std::vector<JoinRowData>& left_rows,
      const std::vector<JoinRowData>& right_rows,
      const catalog::TableSchema* left_schema,
      const catalog::TableSchema* right_schema,
      const std::string& left_table,
      const std::string& right_table,
      const std::vector<planner::JoinKeyPair>& join_keys,
      const planner::PredicateExpression* residual,
      std::vector<JoinTuple>& join_tuples);
};

}  // namespace executor
}  // namespace sharddb
