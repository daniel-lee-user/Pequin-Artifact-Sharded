#include "execution_pipeline.h"
#include "../planner/create_plan.h"
#include "../planner/create_index_plan.h"
#include "../planner/insert_plan.h"
#include "../planner/update_plan.h"
#include "../planner/delete_plan.h"
#include "../planner/drop_plan.h"
#include "../planner/seq_scan_plan.h"
#include "../planner/index_scan_plan.h"
#include "../planner/limit_plan.h"
#include "../planner/order_by_plan.h"
#include "../planner/aggregate_plan.h"
#include "../planner/join_plan.h"
#include "../translator/statement_translator.h"
#include "../executor/create_executor.h"
#include "../executor/create_index_executor.h"
#include "../executor/insert_executor.h"
#include "../executor/update_executor.h"
#include "../executor/delete_executor.h"
#include "../executor/drop_executor.h"
#include "../executor/seq_scan_executor.h"
#include "../executor/index_scan_executor.h"
#include "../executor/limit_executor.h"
#include "../executor/order_by_executor.h"
#include "../executor/aggregate_executor.h"
#include "../executor/join_executor.h"
#include "../executor/abstract_executor.h"
#include "../parser/sql_parser_adapter.h"
#include "../../../common/partitioner.h"
#include <cstdint>
#include "../../../common/internal_types.h"
#include <chrono>
#include <iostream>
#include <algorithm>
#include <cctype>
#include <sstream>
#include <set>
#include <unordered_map>
#include <unordered_set>

namespace sharddb {
namespace pipeline {

namespace {

const char* PlanTypeToString(planner::PlanType type) {
  using planner::PlanType;
  switch (type) {
    case PlanType::Create: return "Create";
    case PlanType::CreateIndex: return "CreateIndex";
    case PlanType::Insert: return "Insert";
    case PlanType::Update: return "Update";
    case PlanType::Delete: return "Delete";
    case PlanType::Drop: return "Drop";
    case PlanType::SeqScan: return "SeqScan";
    case PlanType::IndexScan: return "IndexScan";
    case PlanType::Join: return "Join";
    case PlanType::Aggregate: return "Aggregate";
    case PlanType::OrderBy: return "OrderBy";
    case PlanType::Limit: return "Limit";
    default: return "Unknown";
  }
}

// std::string JoinStringsSample(const std::vector<std::string>& values, size_t max_items = 8) {
//   std::ostringstream oss;
//   oss << "[";
//   const size_t count = std::min(values.size(), max_items);
//   for (size_t i = 0; i < count; ++i) {
//     if (i > 0) {
//       oss << ", ";
//     }
//     oss << values[i];
//   }
//   if (values.size() > max_items) {
//     oss << ", ...";
//   }
//   oss << "]";
//   return oss.str();
// }

// std::string BuildResultSample(const executor::ExecutionResult& exec_result,
//                               size_t max_rows = 2,
//                               size_t max_cols = 8) {
//   std::ostringstream oss;

//   if (exec_result.IsJoinResult()) {
//     const auto materialized = exec_result.MaterializeJoinResult();
//     oss << "join_rows=" << materialized.size();
//     const size_t rows_to_print = std::min(materialized.size(), max_rows);
//     for (size_t r = 0; r < rows_to_print; ++r) {
//       oss << " row" << r << "=[";
//       const size_t cols_to_print = std::min(materialized[r].size(), max_cols);
//       for (size_t c = 0; c < cols_to_print; ++c) {
//         if (c > 0) {
//           oss << ", ";
//         }
//         oss << materialized[r][c].ToString();
//       }
//       if (materialized[r].size() > max_cols) {
//         oss << ", ...";
//       }
//       oss << "]";
//     }
//     return oss.str();
//   }

//   const size_t rows_to_print = std::min(exec_result.result_rows.size(), max_rows);
//   for (size_t r = 0; r < rows_to_print; ++r) {
//     const auto& row = exec_result.result_rows[r];
//     oss << " row" << r << "=[";
//     const size_t cols_to_print = std::min(row.Size(), max_cols);
//     for (size_t c = 0; c < cols_to_print; ++c) {
//       if (c > 0) {
//         oss << ", ";
//       }
//       oss << row.GetStringValue(c);
//     }
//     if (row.Size() > max_cols) {
//       oss << ", ...";
//     }
//     oss << "]";
//   }
//   if (rows_to_print == 0) {
//     oss << " rows=[]";
//   }
//   return oss.str();
// }

std::string NormalizeJoinColumnName(std::string name) {
  if (name.empty()) {
    return name;
  }
  size_t dot = name.rfind('.');
  if (dot != std::string::npos && dot + 1 < name.size()) {
    name = name.substr(dot + 1);
  }
  std::transform(name.begin(), name.end(), name.begin(),
                 [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
  return name;
}

void AddJoinPairIfNew(const std::string& raw_left,
                      const std::string& raw_right,
                      std::vector<std::pair<std::string, std::string>>& out,
                      std::unordered_set<std::string>& seen) {
  std::string left = NormalizeJoinColumnName(raw_left);
  std::string right = NormalizeJoinColumnName(raw_right);
  if (left.empty() || right.empty() || left == right) {
    return;
  }

  std::string key_left = left;
  std::string key_right = right;
  if (key_right < key_left) {
    std::swap(key_left, key_right);
  }
  const std::string key = key_left + "|" + key_right;
  if (!seen.insert(key).second) {
    return;
  }

  out.emplace_back(std::move(left), std::move(right));
}

void CollectJoinPairsFromPredicate(
    const planner::PredicateExpression* predicate,
    std::vector<std::pair<std::string, std::string>>& out,
    std::unordered_set<std::string>& seen) {
  if (predicate == nullptr) {
    return;
  }

  using planner::PredicateExprType;
  if (predicate->GetType() == PredicateExprType::COMPARE_EQUAL) {
    auto* col_cmp = dynamic_cast<const planner::ColumnComparisonExpression*>(predicate);
    if (col_cmp != nullptr) {
      AddJoinPairIfNew(col_cmp->GetLeftColumn(), col_cmp->GetRightColumn(), out, seen);
      return;
    }
  }

  auto* bin = dynamic_cast<const planner::BinaryLogicalExpression*>(predicate);
  if (bin != nullptr) {
    CollectJoinPairsFromPredicate(bin->GetLeft(), out, seen);
    CollectJoinPairsFromPredicate(bin->GetRight(), out, seen);
    return;
  }

  auto* unary = dynamic_cast<const planner::UnaryLogicalExpression*>(predicate);
  if (unary != nullptr) {
    CollectJoinPairsFromPredicate(unary->GetChild(), out, seen);
  }
}

void CollectJoinPairsFromPlan(const planner::AbstractPlan* plan,
                              std::vector<std::pair<std::string, std::string>>& out,
                              std::unordered_set<std::string>& seen) {
  if (plan == nullptr) {
    return;
  }

  using planner::PlanType;
  if (plan->GetType() == PlanType::Join) {
    auto* join_plan = dynamic_cast<const planner::JoinPlan*>(plan);
    if (join_plan != nullptr) {
      for (const auto& key_pair : join_plan->GetJoinKeys()) {
        AddJoinPairIfNew(key_pair.left_column, key_pair.right_column, out, seen);
      }

      if (join_plan->GetJoinKeys().empty()) {
        AddJoinPairIfNew(join_plan->GetLeftColumn(), join_plan->GetRightColumn(), out, seen);
      }

      CollectJoinPairsFromPredicate(join_plan->GetPredicate(), out, seen);
      CollectJoinPairsFromPredicate(join_plan->GetWherePredicate(), out, seen);
      CollectJoinPairsFromPredicate(join_plan->GetResidualPredicate(), out, seen);

      if (join_plan->HasLeftChildPlan()) {
        CollectJoinPairsFromPlan(join_plan->GetLeftChildPlan(), out, seen);
      }
      if (join_plan->HasRightChildPlan()) {
        CollectJoinPairsFromPlan(join_plan->GetRightChildPlan(), out, seen);
      }
    }
  }

  for (const auto& child : plan->GetChildren()) {
    CollectJoinPairsFromPlan(child.get(), out, seen);
  }
}

bool HasResidualPredicate(const planner::AbstractPlan* plan) {
  if (!plan) return false;
  if (plan->GetType() == planner::PlanType::Join) {
    if (dynamic_cast<const planner::JoinPlan*>(plan)->GetResidualPredicate() != nullptr) {
      return true;
    }
  }
  for (const auto& child : plan->GetChildren()) {
    if (HasResidualPredicate(child.get())) return true;
  }
  return false;
}

} // namespace

ExecutionPipeline::ExecutionPipeline(catalog::Catalog* catalog,
                                     uint64_t left_probe_nlj_threshold,
                                     Partitioner* server_partitioner,
                                     uint64_t num_shards,
                                     uint64_t num_groups)
    : catalog_(catalog),
      left_probe_nlj_threshold_(left_probe_nlj_threshold),
      server_partitioner_(server_partitioner),
      num_shards_(num_shards == 0 ? 1 : num_shards),
      num_groups_(num_groups == 0 ? 1 : num_groups) {}

QueryExecutionClassification ExecutionPipeline::ClassifyQueryExecution(
    const std::string& query,
    uint64_t local_group,
    const std::vector<uint64_t>& initial_target_groups,
    uint64_t coordinator_group_hint,
    bool has_coordinator_group_hint,
    Partitioner* partitioner_override,
    uint64_t num_shards_override,
    uint64_t num_groups_override) {
  QueryExecutionClassification classification;
  std::set<uint64_t> required_groups;

  Partitioner* partitioner = partitioner_override != nullptr
      ? partitioner_override
      : server_partitioner_;
  uint64_t num_shards = num_shards_override == 0 ? num_shards_ : num_shards_override;
  uint64_t num_groups = num_groups_override == 0 ? num_groups_ : num_groups_override;

  parser::SQLParserAdapter parser;
  std::unique_ptr<hsql::SQLParserResult> result;
  result = parser.Parse(query);
  if (!result || !result->isValid()) {
    classification.needs_multi_shard = false;
    classification.reason = QueryCoordinationReason::NONE;
    classification.coordinator_group = has_coordinator_group_hint
        ? coordinator_group_hint
        : local_group;
    classification.required_groups.push_back(local_group);
    return classification;
  }

  // Use the first statement version id only for plan construction.
  QueryContext ctx(0, 0, static_cast<uint32_t>(local_group), false, false, "", false);

  for (size_t i = 0; i < result->getStatements().size(); ++i) {
    const hsql::SQLStatement* stmt = result->getStatement(i);
    auto plan = BuildPlanFromStatement(stmt, ctx.GetVersionId(), local_group);
    if (!plan) {
      classification.reason = QueryCoordinationReason::COMPLEX_PLAN;
      continue;
    }
    AccumulatePlanClassification(plan.get(), classification);
    if (plan->HasRoutedGroups()) {
      const auto& groups = plan->GetRoutedGroups();
      required_groups.insert(groups.begin(), groups.end());
    }
    if (partitioner != nullptr && num_shards > 0 && num_groups > 0) {
      InferRequiredGroupsFromPlan(
          plan.get(),
          local_group,
          partitioner,
          num_shards,
          num_groups,
          required_groups);
    }
  }

  if (!initial_target_groups.empty()) {
    required_groups.insert(initial_target_groups.begin(), initial_target_groups.end());
  }

  if (required_groups.empty()) {
    required_groups.insert(local_group);
  }

  classification.required_groups.assign(required_groups.begin(), required_groups.end());
  classification.needs_multi_shard = classification.required_groups.size() > 1;
  classification.partial_executable = classification.needs_multi_shard;

  if (has_coordinator_group_hint) {
    classification.coordinator_group = coordinator_group_hint;
  } else {
    classification.coordinator_group = classification.required_groups.front();
  }

  if (classification.needs_multi_shard &&
      classification.reason == QueryCoordinationReason::NONE) {
    classification.reason = QueryCoordinationReason::COMPLEX_PLAN;
  }

  if (!classification.needs_multi_shard ||
      classification.required_groups.size() <= 1) {
    classification.reason = QueryCoordinationReason::NONE;
    classification.partial_executable = false;
  }

  return classification;
}

std::vector<ShardSubqueryFragment> ExecutionPipeline::DecomposeIntoShardSubqueries(
    const std::string& query,
    uint64_t local_group,
    bool &only_stitch,
    const std::vector<uint64_t>& initial_target_groups,
    Partitioner* partitioner_override,
    uint64_t num_shards_override,
    uint64_t num_groups_override) {
  std::vector<ShardSubqueryFragment> fragments;

  Partitioner* partitioner = partitioner_override != nullptr
      ? partitioner_override
      : server_partitioner_;
  uint64_t num_shards = num_shards_override == 0 ? num_shards_ : num_shards_override;
  uint64_t num_groups = num_groups_override == 0 ? num_groups_ : num_groups_override;

  if (partitioner == nullptr || num_shards == 0 || num_groups == 0) {
    return fragments;
  }

  parser::SQLParserAdapter parser;
  std::unique_ptr<hsql::SQLParserResult> result;
  result = parser.Parse(query);
  if (!result || !result->isValid()) {
    return fragments;
  }

  only_stitch = true;
  std::set<std::string> dedup;
  const std::vector<int> empty_txn_groups;

  for (size_t i = 0; i < result->getStatements().size(); ++i) {
    const hsql::SQLStatement* stmt = result->getStatement(i);
    auto plan = BuildPlanFromStatement(stmt, VersionId(0, 0), local_group);
    if (!plan) {
      continue;
    }

    std::vector<std::pair<std::string, std::string>> scan_inputs;
    CollectScanRoutingInputs(plan.get(), scan_inputs, false);

    if (HasResidualPredicate(plan.get())) {
      only_stitch = false;
    }


    std::vector<std::pair<std::string, std::string>> routing_inputs;
    CollectScanRoutingInputs(plan.get(), routing_inputs, true);
    std::unordered_map<std::string, std::string> routing_predicate_by_table;
    for (const auto& routing_input : routing_inputs) {
      const std::string& table_name = routing_input.first;
      const std::string& routing_predicate = routing_input.second;
      if (table_name.empty() || routing_predicate.empty()) {
        continue;
      }
      if (routing_predicate_by_table.find(table_name) == routing_predicate_by_table.end()) {
        routing_predicate_by_table.emplace(table_name, routing_predicate);
      }
    }

    std::string select_clause = "SELECT *";
    // if (!HasResidualPredicate(plan.get())) {
    //   std::string upper_query = query;
    //   std::transform(upper_query.begin(), upper_query.end(), upper_query.begin(), ::toupper);
    //   size_t sel_pos = upper_query.find("SELECT ");
    //   size_t from_pos = upper_query.find(" FROM ");
    //   if (sel_pos != std::string::npos && from_pos != std::string::npos && sel_pos < from_pos) {
    //     select_clause = query.substr(sel_pos, from_pos - sel_pos);
    //   }
    // }

    struct TableShardInfo {
      std::string fragment_sql;
      std::vector<uint64_t> target_groups;
      bool is_replicated;
    };
    std::unordered_map<std::string, TableShardInfo> table_shards;
    std::set<std::string> unique_non_replicated_tables;
    std::set<uint64_t> merged_target_groups;

    for (const auto& scan_input : scan_inputs) {
      const std::string& table_name = scan_input.first;
      const std::string& predicate_sql = scan_input.second;
      if (table_name.empty()) {
        continue;
      }

      std::string fragment_sql = select_clause + " FROM " + table_name;
      if (!predicate_sql.empty()) {
        fragment_sql += " WHERE " + predicate_sql;
      }

      std::string routing_predicate = predicate_sql;
      auto routing_it = routing_predicate_by_table.find(table_name);
      if (routing_it != routing_predicate_by_table.end()) {
        routing_predicate = routing_it->second;
      }

      std::string routing_query = select_clause + " FROM " + table_name;
      if (!routing_predicate.empty()) {
        routing_query += " WHERE " + routing_predicate;
      }

      uint64_t shard = (*partitioner)(
          table_name,
          routing_query,
          num_shards,
          static_cast<int>(local_group),
          empty_txn_groups,
          false);

      std::vector<uint64_t> target_groups;
      bool is_replicated = partitioner->is_replicated_table(table_name);
      if (is_replicated || shard == kAllShardsPartition) {
        if (!initial_target_groups.empty()) {
          target_groups = initial_target_groups;
        } else {
          for (uint64_t g = 0; g < num_groups; ++g) {
            target_groups.push_back(g);
          }
        }
      } else {
        target_groups.push_back(shard % num_groups);
        unique_non_replicated_tables.insert(table_name);
        for (auto g : target_groups) {
          merged_target_groups.insert(g);
        }
      }

      table_shards[table_name] = {fragment_sql, target_groups, is_replicated};
    }

    if (unique_non_replicated_tables.size() <= 1 && !table_shards.empty()) {
      // Query involves mostly replicated tables. Return the original query as a single fragment.
      if(unique_non_replicated_tables.size() == 0) {
        // Warning("Query with no non replicated tables is %s", query.c_str());
        return {}; // return empty vector
      }
      if (merged_target_groups.empty()) {
        // Only replicated tables exist
        if (!initial_target_groups.empty()) {
          merged_target_groups.insert(initial_target_groups.begin(), initial_target_groups.end());
        } else {
          merged_target_groups.insert(local_group);
        }
      }
      for (const auto& target_group : merged_target_groups) {
        const std::string dedup_key = std::to_string(target_group) + "|" + query;
        if (!dedup.insert(dedup_key).second) {
          continue;
        }
        fragments.push_back(ShardSubqueryFragment{target_group, "", query});
      }
    } else {
      // Multiple non-replicated tables: default decompose mode
      for (const auto& [table_name, info] : table_shards) {
        for (const auto& target_group : info.target_groups) {
          const std::string dedup_key = std::to_string(target_group) + "|" + info.fragment_sql;
          if (!dedup.insert(dedup_key).second) {
            continue;
          }
          fragments.push_back(ShardSubqueryFragment{target_group, table_name, info.fragment_sql});
        }
      }
    }
  }

  return fragments;
}

std::vector<std::pair<std::string, std::string>> ExecutionPipeline::ExtractJoinEqualityPairs(
    const std::string& query,
    uint64_t local_group) {
  std::vector<std::pair<std::string, std::string>> pairs;
  if (query.empty()) {
    return pairs;
  }

  parser::SQLParserAdapter parser;
  std::unique_ptr<hsql::SQLParserResult> result;
  result = parser.Parse(query);
  if (!result || !result->isValid()) {
    return pairs;
  }

  std::unordered_set<std::string> seen;
  for (size_t i = 0; i < result->getStatements().size(); ++i) {
    const hsql::SQLStatement* stmt = result->getStatement(i);
    auto plan = BuildPlanFromStatement(stmt, VersionId(0, 0), local_group);
    if (!plan) {
      continue;
    }
    CollectJoinPairsFromPlan(plan.get(), pairs, seen);
  }

  return pairs;
}

void ExecutionPipeline::AccumulatePlanClassification(
    const planner::AbstractPlan* plan,
    QueryExecutionClassification& out) const {
  if (plan == nullptr) return;

  using planner::PlanType;
  switch (plan->GetType()) {
    case PlanType::Join:
      if (out.reason == QueryCoordinationReason::NONE || out.reason == QueryCoordinationReason::COMPLEX_PLAN) {
        out.reason = QueryCoordinationReason::JOIN;
      }
      break;
    case PlanType::Aggregate:
      if (out.reason == QueryCoordinationReason::NONE || out.reason == QueryCoordinationReason::COMPLEX_PLAN) {
        out.reason = QueryCoordinationReason::AGGREGATE;
      }
      break;
    case PlanType::OrderBy:
      if (out.reason == QueryCoordinationReason::NONE || out.reason == QueryCoordinationReason::COMPLEX_PLAN) {
        out.reason = QueryCoordinationReason::ORDER_BY;
      }
      break;
    case PlanType::Limit:
      if (out.reason == QueryCoordinationReason::NONE || out.reason == QueryCoordinationReason::COMPLEX_PLAN) {
        out.reason = QueryCoordinationReason::LIMIT;
      }
      break;
    default:
      break;
  }

  for (const auto& child : plan->GetChildren()) {
    AccumulatePlanClassification(child.get(), out);
  }
}

void ExecutionPipeline::CollectScanRoutingInputs(
    const planner::AbstractPlan* plan,
  std::vector<std::pair<std::string, std::string>>& scan_inputs,
  bool use_join_where_fallback) const {
  if (plan == nullptr) {
    return;
  }

  using planner::PlanType;
  switch (plan->GetType()) {
    case PlanType::SeqScan: {
      const auto* seq_scan = dynamic_cast<const planner::SeqScanPlan*>(plan);
      if (seq_scan != nullptr) {
        std::string predicate;
        if (seq_scan->GetPredicateExpression() != nullptr) {
          predicate = seq_scan->GetPredicateExpression()->ToString();
        }
        scan_inputs.emplace_back(seq_scan->GetTableName(), predicate);
      }
      break;
    }
    case PlanType::IndexScan: {
      const auto* index_scan = dynamic_cast<const planner::IndexScanPlan*>(plan);
      if (index_scan != nullptr) {
        std::string predicate;
        if (index_scan->GetPredicate() != nullptr) {
          predicate = index_scan->GetPredicate()->ToString();
        }
        scan_inputs.emplace_back(index_scan->GetTableName(), predicate);
      }
      break;
    }
    case PlanType::Join: {
      const auto* join_plan = dynamic_cast<const planner::JoinPlan*>(plan);
      if (join_plan != nullptr) {
        std::string join_where_predicate;
        if (use_join_where_fallback) {
          if (join_plan->GetWherePredicate() != nullptr) {
            join_where_predicate = join_plan->GetWherePredicate()->ToString();
          } else if (join_plan->GetPredicate() != nullptr) {
            join_where_predicate = join_plan->GetPredicate()->ToString();
          }
        }

        if (join_plan->HasLeftChildPlan()) {
          CollectScanRoutingInputs(join_plan->GetLeftChildPlan(), scan_inputs, use_join_where_fallback);
        } else if (!join_plan->GetTable1().empty()) {
          std::string left_predicate;
          if (join_plan->GetLeftFilterPredicate() != nullptr) {
            left_predicate = join_plan->GetLeftFilterPredicate()->ToString();
          } else if (!join_where_predicate.empty()) {
            left_predicate = join_where_predicate;
          }
          scan_inputs.emplace_back(join_plan->GetTable1(), left_predicate);
        }

        if (join_plan->HasRightChildPlan()) {
          CollectScanRoutingInputs(join_plan->GetRightChildPlan(), scan_inputs, use_join_where_fallback);
        } else if (!join_plan->GetTable2().empty()) {
          std::string right_predicate;
          if (join_plan->GetRightFilterPredicate() != nullptr) {
            right_predicate = join_plan->GetRightFilterPredicate()->ToString();
          } else if (!join_where_predicate.empty()) {
            right_predicate = join_where_predicate;
          }
          scan_inputs.emplace_back(join_plan->GetTable2(), right_predicate);
        }
      }
      break;
    }
    default:
      break;
  }

  for (const auto& child : plan->GetChildren()) {
    CollectScanRoutingInputs(child.get(), scan_inputs, use_join_where_fallback);
  }
}

void ExecutionPipeline::InferRequiredGroupsFromPlan(
    const planner::AbstractPlan* plan,
    uint64_t local_group,
    Partitioner* partitioner,
    uint64_t num_shards,
    uint64_t num_groups,
    std::set<uint64_t>& required_groups) const {
  if (plan == nullptr || partitioner == nullptr || num_groups == 0 || num_shards == 0) {
    return;
  }

  std::vector<std::pair<std::string, std::string>> scan_inputs;
  CollectScanRoutingInputs(plan, scan_inputs, true);
  if (scan_inputs.empty()) {
    return;
  }

  const std::vector<int> empty_txn_groups;

  for (const auto& scan_input : scan_inputs) {
    const std::string& table_name = scan_input.first;
    const std::string& predicate_sql = scan_input.second;
    if (table_name.empty()) {
      continue;
    }

    std::string routing_query = "SELECT * FROM " + table_name;
    if (!predicate_sql.empty()) {
      routing_query += " WHERE " + predicate_sql;
    }

    uint64_t shard = (*partitioner)(
        table_name,
        routing_query,
        num_shards,
        static_cast<int>(local_group),
        empty_txn_groups,
        false);

    if (shard == kAllShardsPartition) {
      for (uint64_t group = 0; group < num_groups; ++group) {
        required_groups.insert(group);
      }
      continue;
    }

    required_groups.insert(shard % num_groups);
  }
}
// order is query, timestamp, timestamp_ID (client_id), committed, undo_delete, txn_digest, force_mat
executor::ExecutionResult ExecutionPipeline::ExecuteQuery(const std::string& query, uint64_t timestamp, uint32_t client_id,
                                     bool committed, bool undo_delete, const std::string &txn_digest, bool force_mat, bool print_results,
                                     pequinstore::QueryReadSetMgr *query_read_set_mgr,
                                     const std::shared_ptr<pequinstore::proto::CommittedProof> commit_proof,
                                     const pequinstore::proto::Write *write,
                                     bool collect_snapshot_sources) {
  parser::SQLParserAdapter parser = parser::SQLParserAdapter();
  std::unique_ptr<hsql::SQLParserResult> result;
  result = parser.Parse(query);
  executor::ExecutionResult exec_result;

  if (!result || !result->isValid()) {
    if(result){
      Warning("SQL Parse Error: %s", result->errorMsg());
    }
    Warning("Query is %s", query.c_str());
    throw std::runtime_error(result->errorMsg());
  }

  // Create query context with timestamp, client_id, and purge flags
  QueryContext context(timestamp, client_id, 0, committed, undo_delete, txn_digest, force_mat);
  if(commit_proof) {
    context.SetCommitProof(commit_proof);
  }
  if(query_read_set_mgr) {
    context.SetQueryReadSetMgr(query_read_set_mgr);
    assert(write == nullptr);
  }
  context.SetCollectSnapshotSources(collect_snapshot_sources);
  context.setQueryStr(query);
  if(write) {
    context.SetWrite(write);
    assert(query_read_set_mgr == nullptr);
  }
  // const bool coord_tmp_debug = false;
  for (size_t i = 0; i < result->getStatements().size(); ++i) {
    const hsql::SQLStatement* stmt = result->getStatement(i);

    auto plan = BuildPlanFromStatement(stmt, context.GetVersionId(), context.GetShardId());
    if (!plan) {
      Warning("Unsupported statement type.");
      continue;
    }

    // if (coord_tmp_debug) {
    //   Debug("[Pipeline Debug] ExecuteQuery statement=%zu/%zu root_plan=%s sql=\"%s\"",
    //           i + 1,
    //           result->getStatements().size(),
    //           PlanTypeToString(plan->GetType()),
    //           query.c_str());
    // }

    exec_result = ExecutePlan(plan.get(), context, print_results);

    // if (coord_tmp_debug) {
    //   Debug("[Pipeline Debug] ExecuteQuery result: is_error=%d is_join=%d rows=%zu cols=%zu",
    //           exec_result.IsError(),
    //           exec_result.IsJoinResult(),
    //           exec_result.result_rows.size(),
    //           exec_result.column_names.size());
    //       Debug("[Pipeline Debug] ExecuteQuery columns=%s",
    //         JoinStringsSample(exec_result.column_names).c_str());
    //       Debug("[Pipeline Debug] ExecuteQuery sample=%s",
    //         BuildResultSample(exec_result).c_str());
    // }
    
    // Check for errors
    if (exec_result.IsError()) {
      std::string error_msg = exec_result.status.Message();
      Warning("Error: %s", error_msg.c_str());
      throw std::runtime_error(error_msg);
    }
  }
  return exec_result;
}

executor::ExecutionResult ExecutionPipeline::ExecuteWrite(const std::string& statement, uint64_t timestamp, uint32_t client_id,
                                     bool committed, bool undo_delete, const std::string &txn_digest, bool force_mat,
                                     const std::shared_ptr<pequinstore::proto::CommittedProof> commit_proof) {
  return ExecuteQuery(statement, timestamp, client_id, committed, undo_delete, txn_digest, force_mat, false, nullptr, commit_proof);
}

executor::ExecutionResult ExecutionPipeline::ExecuteReadQuery(const std::string& statement, uint64_t timestamp, uint32_t client_id,
                                     pequinstore::QueryReadSetMgr *query_read_set_mgr) {
  return ExecuteQuery(statement, timestamp, client_id, false, false, "", false, false, query_read_set_mgr);
}

executor::ExecutionResult ExecutionPipeline::ExecutePointRead(const std::string& statement, uint64_t timestamp, uint32_t client_id,
                                     const pequinstore::proto::Write *write) {
  return ExecuteQuery(statement, timestamp, client_id, false, false, "", false, false, nullptr, nullptr, write);
}

executor::ExecutionResult ExecutionPipeline::ExecuteFindSnapshot(const std::string& statement, uint64_t timestamp, uint32_t client_id,
                                     pequinstore::SnapshotManager *snapshot_mgr,
                                     const pequinstore::read_prepared_pred *read_prepared_pred,
                                     size_t snapshot_prepared_k) {
  // Deferred snapshot: execute the query in normal mode (with the snapshot
  // manager set so scan executors still walk the version chain for visibility),
  // but also set CollectSnapshotSources so executors populate
  // snapshot_source_rows.  After execution, PopulateSnapshotFromResult walks
  // version chains for only the final-result rows and populates the snapshot.
  parser::SQLParserAdapter parser = parser::SQLParserAdapter();
  std::unique_ptr<hsql::SQLParserResult> result;
  result = parser.Parse(statement);
  executor::ExecutionResult exec_result;

  if (!result || !result->isValid()) {
    if(result){
      Warning("SQL Parse Error: %s", result->errorMsg());
    }
    throw std::runtime_error(result->errorMsg());
  }

  QueryContext context(timestamp, client_id, 0, false, false, "", false);
  // Still set the snapshot manager so scan executors use Mode 1 (version-chain
  // walk) for row visibility.  But the scan executors will no longer eagerly
  // add to the snapshot — the deferred pass below handles that.
  context.SetSnapshotMgr(snapshot_mgr);
  context.SetReadPreparedPred(read_prepared_pred);
  context.SetSnapshotPreparedK(snapshot_prepared_k);
  context.SetCollectSnapshotSources(true);

  for (size_t i = 0; i < result->getStatements().size(); ++i) {
    const hsql::SQLStatement* stmt = result->getStatement(i);
    auto plan = BuildPlanFromStatement(stmt, context.GetVersionId(), context.GetShardId());
    if (!plan) {
      Warning("Unsupported statement type.");
      continue;
    }
    exec_result = ExecutePlan(plan.get(), context, false);
    if (exec_result.IsError()) {
      std::string error_msg = exec_result.status.Message();
      Warning("Error: %s", error_msg.c_str());
      throw std::runtime_error(error_msg);
    }
  }

  // Post-execution snapshot pass: walk version chains only for rows that
  // survived all operators (joins, aggregates, etc.).
  PopulateSnapshotFromResult(exec_result, context,
                             snapshot_mgr, read_prepared_pred, snapshot_prepared_k);
  return exec_result;
}

executor::ExecutionResult ExecutionPipeline::ExecuteEagerExecAndSnapshot(const std::string& statement, uint64_t timestamp, uint32_t client_id,
                                     pequinstore::QueryReadSetMgr *query_read_set_mgr,
                                     pequinstore::SnapshotManager *snapshot_mgr,
                                     const pequinstore::read_prepared_pred *read_prepared_pred,
                                     size_t snapshot_prepared_k) {
  // Combined eager read + snapshot mode.  Scan executors walk the version
  // chain once (Mode 1) to determine row visibility and produce results,
  // while also populating the read set.  Snapshot population is deferred:
  // after the full query executes, PopulateSnapshotFromResult walks version
  // chains for only the final-result rows.
  parser::SQLParserAdapter parser = parser::SQLParserAdapter();
  std::unique_ptr<hsql::SQLParserResult> result;
  result = parser.Parse(statement);
  executor::ExecutionResult exec_result;

  if (!result || !result->isValid()) {
    if(result){
      Warning("SQL Parse Error: %s", result->errorMsg());
    }
    throw std::runtime_error(result->errorMsg());
  }

  QueryContext context(timestamp, client_id, 0, false, false, "", false);
  // Set read set manager (eager read part)
  if (query_read_set_mgr) {
    context.SetQueryReadSetMgr(query_read_set_mgr);
  }
  // Set snapshot fields — scan executors still use Mode 1 for visibility
  context.SetSnapshotMgr(snapshot_mgr);
  context.SetReadPreparedPred(read_prepared_pred);
  context.SetSnapshotPreparedK(snapshot_prepared_k);
  context.SetCollectSnapshotSources(true);
  context.setQueryStr(statement);

  for (size_t i = 0; i < result->getStatements().size(); ++i) {
    const hsql::SQLStatement* stmt = result->getStatement(i);
    auto plan = BuildPlanFromStatement(stmt, context.GetVersionId(), context.GetShardId());
    if (!plan) {
      Warning("Unsupported statement type.");
      continue;
    }
    exec_result = ExecutePlan(plan.get(), context, false);
    if (exec_result.IsError()) {
      std::string error_msg = exec_result.status.Message();
      Warning("Error: %s", error_msg.c_str());
      throw std::runtime_error(error_msg);
    }
  }

  // Post-execution snapshot pass
  PopulateSnapshotFromResult(exec_result, context,
                             snapshot_mgr, read_prepared_pred, snapshot_prepared_k);
  return exec_result;
}

executor::ExecutionResult ExecutionPipeline::ExecuteReadOnMaterializedSnapshot(const std::string& statement, uint64_t timestamp, uint32_t client_id,
                                     pequinstore::QueryReadSetMgr *query_read_set_mgr,
                                     const google::protobuf::Map<std::string, pequinstore::proto::ReplicaList> *snapshot_set) {
  // Read-on-materialized-snapshot mode.  Visibility is determined by the
  // snapshot set: committed versions are always visible; prepared and
  // force-materialized versions are visible only if their txn_digest appears
  // as a key in snapshot_set.
  parser::SQLParserAdapter parser = parser::SQLParserAdapter();
  std::unique_ptr<hsql::SQLParserResult> result;
  result = parser.Parse(statement);
  executor::ExecutionResult exec_result;

  if (!result || !result->isValid()) {
    if(result){
      Warning("SQL Parse Error: %s", result->errorMsg());
    }
    throw std::runtime_error(result->errorMsg());
  }

  QueryContext context(timestamp, client_id, 0, false, false, "", false);
  if (query_read_set_mgr) {
    context.SetQueryReadSetMgr(query_read_set_mgr);
  }
  context.SetSnapshotSet(snapshot_set);
  context.SetSnapshotRead(true);

  for (size_t i = 0; i < result->getStatements().size(); ++i) {
    const hsql::SQLStatement* stmt = result->getStatement(i);
    auto plan = BuildPlanFromStatement(stmt, context.GetVersionId(), context.GetShardId());
    if (!plan) {
      Warning("Unsupported statement type.");
      continue;
    }
    exec_result = ExecutePlan(plan.get(), context, false);
    if (exec_result.IsError()) {
      std::string error_msg = exec_result.status.Message();
      Warning("Error: %s", error_msg.c_str());
      throw std::runtime_error(error_msg);
    }
  }
  return exec_result;
}



std::unique_ptr<planner::AbstractPlan> ExecutionPipeline::BuildPlanFromStatement(
    const hsql::SQLStatement* stmt, const VersionId& version_id,
    uint64_t local_group) {
  parser::StatementTranslator translator(catalog_, left_probe_nlj_threshold_,
      server_partitioner_, num_shards_, num_groups_, local_group);
  return translator.Translate(stmt, version_id);
}

executor::ExecutionResult ExecutionPipeline::ExecutePlan(const planner::AbstractPlan* plan, const QueryContext& context, bool print_results) {
  using namespace planner;
  using namespace executor;

  ExecutionResult exec_result;

  switch (plan->GetType()) {
    case PlanType::Create: {
      auto* create_plan = dynamic_cast<const CreatePlan*>(plan);
      CreateExecutor executor(create_plan, catalog_);
      exec_result = executor.Execute(context);
      if (exec_result.IsSuccess() && print_results) {
        std::cout << "Table '" << create_plan->GetTableName() << "' created successfully." << std::endl;
      }
      break;
    }
    case PlanType::CreateIndex: {
      auto* create_index_plan = dynamic_cast<const CreateIndexPlan*>(plan);
      CreateIndexExecutor executor(create_index_plan, catalog_);
      exec_result = executor.Execute(context);
      break;
    }
    case PlanType::Insert: {
      auto* insert_plan = dynamic_cast<const InsertPlan*>(plan);
      InsertExecutor executor(insert_plan, catalog_);
      exec_result = executor.Execute(context);
      if (exec_result.IsSuccess() && print_results) {
        std::cout << "Inserted " << exec_result.rows_affected << " row(s) into table '" 
                  << insert_plan->GetTableName() << "' at version (" 
                  << context.GetTimestamp() << ":" << context.GetClientId() << ")." << std::endl;
      }
      break;
    }
    case PlanType::IndexScan: {
      auto* index_scan_plan = dynamic_cast<const IndexScanPlan*>(plan);
      IndexScanExecutor executor(index_scan_plan, catalog_);
      exec_result = executor.Execute(context);
      if (exec_result.IsSuccess() && print_results) {
        // Print query results
        std::cout << "Index Query returned " << exec_result.result_rows.size() << " row(s):" << std::endl;
        
        // Print column headers
        for (size_t i = 0; i < exec_result.column_names.size(); ++i) {
          std::cout << exec_result.column_names[i];
          if (i < exec_result.column_names.size() - 1) std::cout << " | ";
        }
        std::cout << std::endl;
        
        // Print separator
        for (size_t i = 0; i < exec_result.column_names.size(); ++i) {
          std::cout << std::string(exec_result.column_names[i].length(), '-');
          if (i < exec_result.column_names.size() - 1) std::cout << "-+-";
        }
        std::cout << std::endl;
        
        // Print rows
        for (const auto& result_row : exec_result.result_rows) {
          for (size_t i = 0; i < result_row.Size(); ++i) {
            std::cout << result_row.GetValue(i).ToString();
            if (i < result_row.Size() - 1) std::cout << " | ";
          }
          std::cout << std::endl;
        }
      }
      break;
    }
    case PlanType::Update: {
      auto* update_plan = dynamic_cast<const UpdatePlan*>(plan);
      UpdateExecutor executor(update_plan, catalog_);
      exec_result = executor.Execute(context);
      if (exec_result.IsSuccess() && print_results) {
        std::cout << "Updated " << exec_result.rows_affected << " row(s) in table '" 
                  << update_plan->GetTableName() << "' at version (" 
                  << context.GetTimestamp() << ":" << context.GetClientId() << ")." << std::endl;
      }
      break;
    }
    case PlanType::Delete: {
      auto* delete_plan = dynamic_cast<const DeletePlan*>(plan);
      DeleteExecutor executor(delete_plan, catalog_);
      exec_result = executor.Execute(context);
      if (exec_result.IsSuccess() && print_results) {
        std::cout << "Deleted " << exec_result.rows_affected << " row(s) from table '" 
                  << delete_plan->GetTableName() << "' at version (" 
                  << context.GetTimestamp() << ":" << context.GetClientId() << ")." << std::endl;
      }
      break;
    }
    case PlanType::Drop: {
      auto* drop_plan = dynamic_cast<const DropPlan*>(plan);
      DropExecutor executor(drop_plan, catalog_);
      exec_result = executor.Execute(context);
      if (exec_result.IsSuccess() && print_results) {
        std::cout << "Dropped table '" << drop_plan->GetTableName() << "'." << std::endl;
      }
      break;
    }
    case PlanType::Aggregate: {
      auto* aggregate_plan = dynamic_cast<const AggregatePlan*>(plan);
      AggregateExecutor executor(aggregate_plan, catalog_);
      exec_result = executor.Execute(context);
      if (exec_result.IsSuccess() && print_results) {
        // Print query results
        std::cout << "Query returned " << exec_result.result_rows.size() << " row(s):" << std::endl;
        
        // Print column headers
        for (size_t i = 0; i < exec_result.column_names.size(); ++i) {
          std::cout << exec_result.column_names[i];
          if (i < exec_result.column_names.size() - 1) std::cout << " | ";
        }
        std::cout << std::endl;
        
        // Print separator
        for (size_t i = 0; i < exec_result.column_names.size(); ++i) {
          std::cout << std::string(exec_result.column_names[i].length(), '-');
          if (i < exec_result.column_names.size() - 1) std::cout << "-+-";
        }
        std::cout << std::endl;
        
        // Print rows
        for (const auto& result_row : exec_result.result_rows) {
          for (size_t i = 0; i < result_row.Size(); ++i) {
            std::cout << result_row.GetValue(i).ToString();
            if (i < result_row.Size() - 1) std::cout << " | ";
          }
          std::cout << std::endl;
        }
      }
      break;
    }
    case PlanType::OrderBy: {
      auto* order_by_plan = dynamic_cast<const OrderByPlan*>(plan);
      OrderByExecutor executor(order_by_plan, catalog_);
      exec_result = executor.Execute(context);
      if (exec_result.IsSuccess() && print_results) {
        // Print query results (same as SeqScan)
        std::cout << "Query returned " << exec_result.result_rows.size() << " row(s):" << std::endl;
        
        // Print column headers
        for (size_t i = 0; i < exec_result.column_names.size(); ++i) {
          std::cout << exec_result.column_names[i];
          if (i < exec_result.column_names.size() - 1) std::cout << " | ";
        }
        std::cout << std::endl;
        
        // Print separator
        for (size_t i = 0; i < exec_result.column_names.size(); ++i) {
          std::cout << std::string(exec_result.column_names[i].length(), '-');
          if (i < exec_result.column_names.size() - 1) std::cout << "-+-";
        }
        std::cout << std::endl;
        
        // Print rows
        for (const auto& result_row : exec_result.result_rows) {
          for (size_t i = 0; i < result_row.Size(); ++i) {
            std::cout << result_row.GetValue(i).ToString();
            if (i < result_row.Size() - 1) std::cout << " | ";
          }
          std::cout << std::endl;
        }
      }
      break;
    }
    case PlanType::Limit: {
      auto* limit_plan = dynamic_cast<const LimitPlan*>(plan);
      LimitExecutor executor(limit_plan, catalog_);
      exec_result = executor.Execute(context);
      if (exec_result.IsSuccess() && print_results) {
        // Print query results (same as SeqScan)
        std::cout << "Query returned " << exec_result.result_rows.size() << " row(s):" << std::endl;
        
        // Print column headers
        for (size_t i = 0; i < exec_result.column_names.size(); ++i) {
          std::cout << exec_result.column_names[i];
          if (i < exec_result.column_names.size() - 1) std::cout << " | ";
        }
        std::cout << std::endl;
        
        // Print separator
        for (size_t i = 0; i < exec_result.column_names.size(); ++i) {
          std::cout << std::string(exec_result.column_names[i].length(), '-');
          if (i < exec_result.column_names.size() - 1) std::cout << "-+-";
        }
        std::cout << std::endl;
        
        // Print rows
        for (const auto& result_row : exec_result.result_rows) {
          for (size_t i = 0; i < result_row.Size(); ++i) {
            std::cout << result_row.GetValue(i).ToString();
            if (i < result_row.Size() - 1) std::cout << " | ";
          }
          std::cout << std::endl;
        }
      }
      break;
    }
    case PlanType::SeqScan: {
      auto* seq_scan_plan = dynamic_cast<const SeqScanPlan*>(plan);
      SeqScanExecutor executor(seq_scan_plan, catalog_);
      exec_result = executor.Execute(context);
      if (exec_result.IsSuccess() && print_results) {
        // Print query results
        std::cout << "Query returned " << exec_result.result_rows.size() << " row(s):" << std::endl;
        
        // Print column headers
        for (size_t i = 0; i < exec_result.column_names.size(); ++i) {
          std::cout << exec_result.column_names[i];
          if (i < exec_result.column_names.size() - 1) std::cout << " | ";
        }
        std::cout << std::endl;
        
        // Print separator
        for (size_t i = 0; i < exec_result.column_names.size(); ++i) {
          std::cout << std::string(exec_result.column_names[i].length(), '-');
          if (i < exec_result.column_names.size() - 1) std::cout << "-+-";
        }
        std::cout << std::endl;
        
        // Print rows
        for (const auto& result_row : exec_result.result_rows) {
          for (size_t i = 0; i < result_row.Size(); ++i) {
            std::cout << result_row.GetValue(i).ToString();
            if (i < result_row.Size() - 1) std::cout << " | ";
          }
          std::cout << std::endl;
        }
      }
      break;
    }
    case PlanType::Join: {
      auto* join_plan = dynamic_cast<const JoinPlan*>(plan);
      JoinExecutor executor(join_plan, catalog_);
      exec_result = executor.Execute(context);
      if (exec_result.IsSuccess() && print_results) {
        // Materialize join results for printing
        auto materialized_rows = exec_result.MaterializeJoinResult();
        std::cout << "Query returned " << materialized_rows.size() << " row(s):" << std::endl;
        
        // Print column headers
        const auto& col_names = exec_result.GetColumnNames();
        for (size_t i = 0; i < col_names.size(); ++i) {
          std::cout << col_names[i];
          if (i < col_names.size() - 1) std::cout << " | ";
        }
        std::cout << std::endl;
        
        // Print separator
        for (size_t i = 0; i < col_names.size(); ++i) {
          std::cout << std::string(col_names[i].length(), '-');
          if (i < col_names.size() - 1) std::cout << "-+-";
        }
        std::cout << std::endl;
        
        // Print rows
        for (const auto& row : materialized_rows) {
          for (size_t i = 0; i < row.size(); ++i) {
            std::cout << row[i].ToString();
            if (i < row.size() - 1) std::cout << " | ";
          }
          std::cout << std::endl;
        }
      }
      break;
    }
    default:
      exec_result = ExecutionResult::Error(
          Status::ExecutionError("Executor for this plan type not yet implemented"));
      break;
  }

  // Print error and throw exception if execution failed
  if (exec_result.IsError()) {
    std::string error_msg = exec_result.status.Message();
    Warning("Error: %s", error_msg.c_str());
    throw std::runtime_error(error_msg);
  }
  return exec_result;
}

// ---------------------------------------------------------------------------
// PopulateSnapshotFromResult — post-execution snapshot pass
// ---------------------------------------------------------------------------
// Walks the version chain for each (table, primary_key) pair in
// snapshot_source_rows and adds committed/prepared txn digests to the
// SnapshotManager.  This ensures only transactions that produced rows
// in the final query result are included in the snapshot.
// ---------------------------------------------------------------------------
void ExecutionPipeline::PopulateSnapshotFromResult(
    const executor::ExecutionResult& exec_result,
    const QueryContext& context,
    pequinstore::SnapshotManager* snapshot_mgr,
    const pequinstore::read_prepared_pred* read_prepared_pred,
    size_t snapshot_prepared_k) {

  if (!snapshot_mgr) return;
  const VersionId& version_id = context.GetVersionId();
  std::unordered_set<std::string> seen_sources;

  for (const auto& src : exec_result.snapshot_source_rows) {
    if (!src.table || src.primary_key.empty()) continue;

    std::string source_key = std::to_string(reinterpret_cast<uintptr_t>(src.table)) + "|" + src.primary_key;
    if (!seen_sources.insert(source_key).second) {
      continue;
    }

    // Fast path: if scan executor cached snapshot evidence for this row source,
    // reuse it instead of re-walking the version chain.
    std::vector<QueryContext::SnapshotEvidenceEntry> cached;
    if (context.GetSnapshotEvidence(src.table, src.primary_key, cached)) {
      size_t num_prepared_iters = 0;
      bool saw_committed = false;
      for (const auto& ev : cached) {
        if (ev.committed) {
          snapshot_mgr->AddToLocalSnapshot(
              ev.txn_digest, ev.timestamp, ev.client_id, true);
          saw_committed = true;
          break;
        }

        if (!read_prepared_pred || !(*read_prepared_pred)(ev.txn_digest)) {
          continue;
        }
        if (num_prepared_iters >= snapshot_prepared_k) {
          continue;
        }
        snapshot_mgr->AddToLocalSnapshot(
            ev.txn_digest, ev.timestamp, ev.client_id, false);
        num_prepared_iters++;
      }
      if (saw_committed || num_prepared_iters >= snapshot_prepared_k) {
        continue;
      }
      // If cache was incomplete, fall through to chain walk as safety net.
    }

    bool found_committed = false;
    size_t num_prepared_iters = 0;

    src.table->WalkKeyVersions(src.primary_key, version_id,
        [&](std::shared_ptr<const storage::Row> row_sp, bool /*is_first*/) -> bool {
      const storage::Row* row = row_sp.get();
      if (row->IsForceMaterialized()) return false;

      const Timestamp& row_time = row->GetVersionTimestamp();

      if (row->IsCommitted()) {
        found_committed = true;
        const std::string& txn_digest = row->GetTxnDigest();
        if (!txn_digest.empty()) {
          snapshot_mgr->AddToLocalSnapshot(
              txn_digest, row_time.getTimestamp(), row_time.getID(), true);
        }
        return true;  // done with this key
      }

      // Prepared version
      if (found_committed) return true;

      const std::string& txn_digest = row->GetTxnDigest();
      bool should_add = !txn_digest.empty() &&
                        num_prepared_iters < snapshot_prepared_k &&
                        read_prepared_pred && (*read_prepared_pred)(txn_digest);
      if (should_add) {
        snapshot_mgr->AddToLocalSnapshot(
            txn_digest, row_time.getTimestamp(), row_time.getID(), false);
        num_prepared_iters++;
      }
      return num_prepared_iters >= snapshot_prepared_k;
    });
  }
}

}  // namespace pipeline
}  // namespace sharddb
