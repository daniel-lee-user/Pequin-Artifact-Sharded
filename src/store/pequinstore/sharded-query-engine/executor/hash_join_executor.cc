#include "hash_join_executor.h"
#include "join_predicate_util.h"
#include <unordered_map>

namespace sharddb {
namespace executor {

std::string HashJoinExecutor::BuildHashKey(const storage::Row* row,
                                           const std::vector<int>& col_indices) {
  std::string key;
  key.reserve(col_indices.size() * 12);
  for (int idx : col_indices) {
    const auto& v = row->GetValue(idx);
    std::string s = v.ToString();
    uint32_t len = static_cast<uint32_t>(s.size());
    key.append(reinterpret_cast<const char*>(&len), sizeof(len));
    key.append(s);
  }
  return key;
}

bool HashJoinExecutor::Execute(
    const std::vector<JoinRowData>& left_rows,
    const std::vector<JoinRowData>& right_rows,
    const catalog::TableSchema* left_schema,
    const catalog::TableSchema* right_schema,
    const std::string& left_table,
    const std::string& right_table,
    const std::vector<planner::JoinKeyPair>& join_keys,
    const planner::PredicateExpression* residual,
    std::vector<JoinTuple>& join_tuples) {

  if (join_keys.empty()) return false;

  // Resolve column indices for join keys
  std::vector<int> left_key_indices, right_key_indices;
  left_key_indices.reserve(join_keys.size());
  right_key_indices.reserve(join_keys.size());

  for (const auto& kp : join_keys) {
    int li = left_schema->GetColumnIndex(kp.left_column);
    int ri = right_schema->GetColumnIndex(kp.right_column);
    if (li < 0 || ri < 0) {
      return false;  // Key column not found — caller should fall back
    }
    left_key_indices.push_back(li);
    right_key_indices.push_back(ri);
  }

  // Decide build side: hash the smaller input
  bool build_on_right = right_rows.size() <= left_rows.size();
  const auto& build_rows  = build_on_right ? right_rows  : left_rows;
  const auto& probe_rows  = build_on_right ? left_rows   : right_rows;
  const auto& build_keys  = build_on_right ? right_key_indices : left_key_indices;
  const auto& probe_keys  = build_on_right ? left_key_indices  : right_key_indices;

  // Build phase
  std::unordered_multimap<std::string, size_t> hash_table;
  hash_table.reserve(build_rows.size());
  for (size_t i = 0; i < build_rows.size(); ++i) {
    std::string hk = BuildHashKey(build_rows[i].row_ptr, build_keys);
    hash_table.emplace(std::move(hk), i);
  }

  // Probe phase
  for (const auto& probe_data : probe_rows) {
    std::string hk = BuildHashKey(probe_data.row_ptr, probe_keys);
    auto [begin, end] = hash_table.equal_range(hk);
    for (auto it = begin; it != end; ++it) {
      const auto& build_data = build_rows[it->second];

      // Evaluate residual predicate if any
      if (residual) {
        Debug("Executing hash join on predicate %s", residual->ToString().c_str());
        const storage::Row* lr = build_on_right ? probe_data.row_ptr : build_data.row_ptr;
        const storage::Row* rr = build_on_right ? build_data.row_ptr : probe_data.row_ptr;
        if (!JoinPredicateUtil::Evaluate(lr, rr, left_schema, right_schema,
                                         left_table, right_table, residual)) {
          continue;
        }
      }

      if (build_on_right) {
        join_tuples.emplace_back(probe_data.primary_key, build_data.primary_key, probe_data.row_holder, build_data.row_holder);
      } else {
        join_tuples.emplace_back(build_data.primary_key, probe_data.primary_key, build_data.row_holder, probe_data.row_holder);
      }
    }
  }

  return true;
}

}  // namespace executor
}  // namespace sharddb
