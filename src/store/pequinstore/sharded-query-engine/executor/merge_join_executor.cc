#include "merge_join_executor.h"
#include "join_predicate_util.h"
#include <algorithm>

namespace sharddb {
namespace executor {

bool MergeJoinExecutor::Execute(
    const std::vector<JoinRowData>& left_rows,
    const std::vector<JoinRowData>& right_rows,
    const catalog::TableSchema* left_schema,
    const catalog::TableSchema* right_schema,
    const std::string& left_table,
    const std::string& right_table,
    const std::vector<planner::JoinKeyPair>& join_keys,
    const planner::PredicateExpression* residual,
    std::vector<JoinTuple>& join_tuples) {
  Debug("executing merge join");
  if (join_keys.empty()) return false;

  // Resolve column indices for join keys
  std::vector<int> left_key_indices, right_key_indices;
  left_key_indices.reserve(join_keys.size());
  right_key_indices.reserve(join_keys.size());

  for (const auto& kp : join_keys) {
    int li = left_schema->GetColumnIndex(kp.left_column);
    int ri = right_schema->GetColumnIndex(kp.right_column);
    if (li < 0 || ri < 0) return false;
    left_key_indices.push_back(li);
    right_key_indices.push_back(ri);
  }

  // Helper: compare the composite join key of two rows
  // Returns <0, 0, >0 for less-than, equal, greater-than
  auto compare_keys = [&](const storage::Row* lr, const std::vector<int>& lk,
                          const storage::Row* rr, const std::vector<int>& rk) -> int {
    for (size_t k = 0; k < lk.size(); ++k) {
      const auto& lv = lr->GetValue(lk[k]);
      const auto& rv = rr->GetValue(rk[k]);
      if (lv.CompareLessThan(rv) == CmpBool::CmpTrue) return -1;
      if (lv.CompareGreaterThan(rv) == CmpBool::CmpTrue) return 1;
    }
    return 0;
  };

  // Merge-join walk: assumes both inputs are sorted on their respective keys.
  // We handle duplicates with a "mark and restart" approach.
  size_t li = 0, ri = 0;

  while (li < left_rows.size() && ri < right_rows.size()) {
    int cmp = compare_keys(left_rows[li].row_ptr, left_key_indices,
                           right_rows[ri].row_ptr, right_key_indices);
    if (cmp < 0) {
      ++li;
    } else if (cmp > 0) {
      ++ri;
    } else {
      // Keys are equal — find the range of equal keys on both sides
      size_t li_start = li;
      size_t ri_start = ri;

      // Advance li to the end of the left group
      while (li < left_rows.size() &&
             compare_keys(left_rows[li].row_ptr, left_key_indices,
                          right_rows[ri_start].row_ptr, right_key_indices) == 0) {
        ++li;
      }
      // Advance ri to the end of the right group
      while (ri < right_rows.size() &&
             compare_keys(left_rows[li_start].row_ptr, left_key_indices,
                          right_rows[ri].row_ptr, right_key_indices) == 0) {
        ++ri;
      }

      // Cross-product within the matching group
      for (size_t l = li_start; l < li; ++l) {
        for (size_t r = ri_start; r < ri; ++r) {
          // Evaluate residual predicate if any
          if (residual) {
            if (!JoinPredicateUtil::Evaluate(
                    left_rows[l].row_ptr, right_rows[r].row_ptr,
                    left_schema, right_schema,
                    left_table, right_table, residual)) {
              continue;
            }
          }
          join_tuples.emplace_back(left_rows[l].primary_key,
                                   right_rows[r].primary_key,
                                   left_rows[l].row_holder,
                                   right_rows[r].row_holder);
        }
      }
    }
  }

  return true;
}

}  // namespace executor
}  // namespace sharddb
