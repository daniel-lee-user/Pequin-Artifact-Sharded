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
 * Hash join executor.
 * Best for: large, unsorted datasets with equality join keys.
 * Currently supports INNER joins only (outer joins fall back to nested loop).
 *
 * Build phase: hash the smaller input on join key columns.
 * Probe phase: scan the larger input and probe the hash table.
 * Residual: any non-equality cross-table predicates are evaluated after hash match.
 */
class HashJoinExecutor {
 public:
  /**
   * Execute the hash join.
   *
   * @param left_rows     Filtered rows from the left table
   * @param right_rows    Filtered rows from the right table
   * @param left_schema   Schema of the left table
   * @param right_schema  Schema of the right table
   * @param left_table    Name of the left table
   * @param right_table   Name of the right table
   * @param join_keys     Equality key pairs (left_col = right_col)
   * @param residual      Non-equality cross-table predicate (evaluated after hash match)
   * @param join_tuples   Output vector of matching tuple pairs
   * @return true if hash join was successfully executed, false if it could not be used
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

 private:
  /**
   * Build a composite hash key from the specified column indices of a row.
   */
  static std::string BuildHashKey(const storage::Row* row,
                                  const std::vector<int>& col_indices);
};

}  // namespace executor
}  // namespace sharddb
