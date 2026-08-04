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

// ---------------------------------------------------------------------------
// Helpers for CollectUnresolvedCrossTableJoinKeys
// ---------------------------------------------------------------------------

// Walk a predicate tree and record "lowercase_table.lowercase_col" for every
// column = <literal> equality found.
static void CollectLiteralEqualitiesFromPredicate(
    const planner::PredicateExpression* pred,
    const std::string& default_table,
    std::unordered_set<std::string>& out) {
  if (!pred) return;
  using planner::PredicateExprType;
  if (pred->GetType() == PredicateExprType::COMPARE_EQUAL) {
    auto* cmp = dynamic_cast<const planner::ComparisonExpression*>(pred);
    if (cmp) {
      std::string tbl = cmp->GetTableName().empty() ? default_table : cmp->GetTableName();
      std::string col = NormalizeJoinColumnName(cmp->GetColumnName());
      std::transform(tbl.begin(), tbl.end(), tbl.begin(),
                     [](unsigned char c){ return std::tolower(c); });
      if (!tbl.empty() && !col.empty()) out.insert(tbl + "." + col);
      return;
    }
  }
  auto* bin = dynamic_cast<const planner::BinaryLogicalExpression*>(pred);
  if (bin) {
    CollectLiteralEqualitiesFromPredicate(bin->GetLeft(),  default_table, out);
    CollectLiteralEqualitiesFromPredicate(bin->GetRight(), default_table, out);
    return;
  }
  auto* unary = dynamic_cast<const planner::UnaryLogicalExpression*>(pred);
  if (unary) CollectLiteralEqualitiesFromPredicate(unary->GetChild(), default_table, out);
}

// Visit every scan-level filter predicate in the plan tree and accumulate
// "table.col" strings for columns constrained by literal equalities.
static void CollectStaticColsFromPlan(
    const planner::AbstractPlan* plan,
    std::unordered_set<std::string>& static_cols) {
  if (!plan) return;
  using planner::PlanType;
  switch (plan->GetType()) {
    case PlanType::SeqScan: {
      auto* s = dynamic_cast<const planner::SeqScanPlan*>(plan);
      if (s) CollectLiteralEqualitiesFromPredicate(
                  s->GetPredicateExpression(), s->GetTableName(), static_cols);
      break;
    }
    case PlanType::IndexScan: {
      auto* s = dynamic_cast<const planner::IndexScanPlan*>(plan);
      if (s) CollectLiteralEqualitiesFromPredicate(
                  s->GetPredicate(), s->GetTableName(), static_cols);
      break;
    }
    case PlanType::Join: {
      auto* j = dynamic_cast<const planner::JoinPlan*>(plan);
      if (j) {
        if (j->HasLeftChildPlan())
          CollectStaticColsFromPlan(j->GetLeftChildPlan(), static_cols);
        else if (!j->GetTable1().empty() && j->GetLeftFilterPredicate())
          CollectLiteralEqualitiesFromPredicate(
              j->GetLeftFilterPredicate(), j->GetTable1(), static_cols);

        if (j->HasRightChildPlan())
          CollectStaticColsFromPlan(j->GetRightChildPlan(), static_cols);
        else if (!j->GetTable2().empty() && j->GetRightFilterPredicate())
          CollectLiteralEqualitiesFromPredicate(
              j->GetRightFilterPredicate(), j->GetTable2(), static_cols);
      }
      break;
    }
    default: break;
  }
  for (const auto& child : plan->GetChildren())
    CollectStaticColsFromPlan(child.get(), static_cols);
}

// A cross-table column-equality: left_table.left_col = right_table.right_col
struct CrossTableEq {
  std::string left_table, left_col, right_table, right_col;
};

// Walk a predicate tree collecting cross-table ColumnComparisonExpression nodes.
// ctx_left_table / ctx_right_table are fallback table names from the enclosing
// JoinPlan when the ColumnComparisonExpression itself has empty table fields.
static void CollectCrossTableEqualitiesFromPredicate(
    const planner::PredicateExpression* pred,
    const std::string& ctx_left_table,
    const std::string& ctx_right_table,
    std::vector<CrossTableEq>& out) {
  if (!pred) return;
  using planner::PredicateExprType;
  if (pred->GetType() == PredicateExprType::COMPARE_EQUAL) {
    auto* cmp = dynamic_cast<const planner::ColumnComparisonExpression*>(pred);
    if (cmp) {
      std::string lt = cmp->GetLeftTable().empty()  ? ctx_left_table  : cmp->GetLeftTable();
      std::string rt = cmp->GetRightTable().empty() ? ctx_right_table : cmp->GetRightTable();
      std::string lc = NormalizeJoinColumnName(cmp->GetLeftColumn());
      std::string rc = NormalizeJoinColumnName(cmp->GetRightColumn());
      std::transform(lt.begin(), lt.end(), lt.begin(), [](unsigned char c){ return std::tolower(c); });
      std::transform(rt.begin(), rt.end(), rt.begin(), [](unsigned char c){ return std::tolower(c); });
      if (!lt.empty() && !rt.empty() && lt != rt && !lc.empty() && !rc.empty())
        out.push_back({lt, lc, rt, rc});
      return;
    }
  }
  auto* bin = dynamic_cast<const planner::BinaryLogicalExpression*>(pred);
  if (bin) {
    CollectCrossTableEqualitiesFromPredicate(bin->GetLeft(),  ctx_left_table, ctx_right_table, out);
    CollectCrossTableEqualitiesFromPredicate(bin->GetRight(), ctx_left_table, ctx_right_table, out);
    return;
  }
  auto* unary = dynamic_cast<const planner::UnaryLogicalExpression*>(pred);
  if (unary)
    CollectCrossTableEqualitiesFromPredicate(unary->GetChild(), ctx_left_table, ctx_right_table, out);
}

// Returns the table name when the plan subtree is a single leaf scan, else "".
static std::string GetLeafTableName(const planner::AbstractPlan* plan) {
  if (!plan) return "";
  if (plan->GetType() == planner::PlanType::SeqScan)
    return dynamic_cast<const planner::SeqScanPlan*>(plan)->GetTableName();
  if (plan->GetType() == planner::PlanType::IndexScan)
    return dynamic_cast<const planner::IndexScanPlan*>(plan)->GetTableName();
  return "";
}

// Walk the plan tree collecting all cross-table column equality pairs, using
// JoinPlan table context as a fallback when expression table names are absent.
static void CollectCrossTableEqualitiesFromPlan(
    const planner::AbstractPlan* plan,
    std::vector<CrossTableEq>& out) {
  if (!plan) return;
  if (plan->GetType() == planner::PlanType::Join) {
    auto* j = dynamic_cast<const planner::JoinPlan*>(plan);
    if (j) {
      std::string lt = j->HasLeftChildPlan()
                       ? GetLeafTableName(j->GetLeftChildPlan()) : j->GetTable1();
      std::string rt = j->HasRightChildPlan()
                       ? GetLeafTableName(j->GetRightChildPlan()) : j->GetTable2();
      std::transform(lt.begin(), lt.end(), lt.begin(), [](unsigned char c){ return std::tolower(c); });
      std::transform(rt.begin(), rt.end(), rt.begin(), [](unsigned char c){ return std::tolower(c); });

      // Use per-pair table names when available (N-way joins store all keys in one node),
      // falling back to the JoinPlan's own lt/rt context for legacy 2-table plans.
      for (const auto& kp : j->GetJoinKeys()) {
        std::string lc = NormalizeJoinColumnName(kp.left_column);
        std::string rc = NormalizeJoinColumnName(kp.right_column);
        std::string kp_lt = kp.left_table.empty() ? lt : kp.left_table;
        std::string kp_rt = kp.right_table.empty() ? rt : kp.right_table;
        std::transform(kp_lt.begin(), kp_lt.end(), kp_lt.begin(), [](unsigned char c){ return std::tolower(c); });
        std::transform(kp_rt.begin(), kp_rt.end(), kp_rt.begin(), [](unsigned char c){ return std::tolower(c); });
        if (!kp_lt.empty() && !kp_rt.empty() && kp_lt != kp_rt && !lc.empty() && !rc.empty()) {
          Debug("Adding join key pair: %s.%s = %s.%s", kp_lt.c_str(), lc.c_str(), kp_rt.c_str(), rc.c_str());
          out.push_back({kp_lt, lc, kp_rt, rc});
        }
      }
      // Legacy single-pair keys (when GetJoinKeys is empty)
      if (j->GetJoinKeys().empty()) {
        std::string lc = NormalizeJoinColumnName(j->GetLeftColumn());
        std::string rc = NormalizeJoinColumnName(j->GetRightColumn());
        if (!lt.empty() && !rt.empty() && lt != rt && !lc.empty() && !rc.empty()) {
          // Warning("Adding legacy join key pair: %s.%s = %s.%s", lt.c_str(), lc.c_str(), rt.c_str(), rc.c_str());
          out.push_back({lt, lc, rt, rc});
        }
      }
      // I just care about join keys....
      // CollectCrossTableEqualitiesFromPredicate(j->GetPredicate(),         lt, rt, out);
      // CollectCrossTableEqualitiesFromPredicate(j->GetWherePredicate(),    lt, rt, out);
      // CollectCrossTableEqualitiesFromPredicate(j->GetResidualPredicate(), lt, rt, out);

      if (j->HasLeftChildPlan())  CollectCrossTableEqualitiesFromPlan(j->GetLeftChildPlan(),  out);
      if (j->HasRightChildPlan()) CollectCrossTableEqualitiesFromPlan(j->GetRightChildPlan(), out);
    }
  }
  for (const auto& child : plan->GetChildren())
    CollectCrossTableEqualitiesFromPlan(child.get(), out);
  // Warning("Out size is %lu", out.size());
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

    // ------------------------------------------------------------
    // NEW: detect cross-table join keys whose value cannot be
    // resolved statically (e.g. ib_buyer_id = u_id, where u_id's
    // table - USERACCT - is sharded on a column we don't know the
    // literal value of until ITEM_BID is read).
    // ------------------------------------------------------------
    std::vector<UnresolvedJoinDependency> unresolved_deps;
    CollectUnresolvedCrossTableJoinKeys(plan.get(), partitioner, unresolved_deps);

    // Collect cross-table equalities here so both the local fragment builder and
    // the deferred fragment builder below can share them.
    std::vector<CrossTableEq> all_cross_eqs;
    CollectCrossTableEqualitiesFromPlan(plan.get(), all_cross_eqs);

    // Tables that are the *source* side of an unresolved dependency
    // (e.g. USERACCT, whose route depends on ib_buyer_id from ITEM_BID)
    // get pulled out of normal decomposition and deferred.
    std::set<std::string> deferred_tables;
    for (const auto& dep : unresolved_deps) {
      Debug("Dep is %s", dep.dependent_table.c_str());
      deferred_tables.insert(dep.dependent_table);
    }

    std::string select_clause = "SELECT *";

    struct TableShardInfo {
      std::string fragment_sql;
      std::vector<uint64_t> target_groups;
      bool is_replicated;
    };
    std::unordered_map<std::string, TableShardInfo> table_shards;
    std::set<std::string> unique_non_replicated_tables;
    std::set<uint64_t> merged_target_groups;
    // Tables whose shard routing is statically unknown (kAllShardsPartition
    // returned but NOT because the table is replicated). These must be excluded
    // from the local multi-table JOIN fragment just like deferred_tables.
    std::set<std::string> unknown_routing_tables;

    for (const auto& scan_input : scan_inputs) {
      const std::string& table_name = scan_input.first;
      const std::string& predicate_sql = scan_input.second;
      if (table_name.empty()) {
        continue;
      }

      // Skip tables whose routing depends on a value produced by another
      // fragment - these are handled separately below as deferred fragments.
      if (deferred_tables.count(table_name)) {
        if(partitioner->is_replicated_table(table_name)) {
          unique_non_replicated_tables.insert(table_name);
        }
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
        if (!is_replicated) {
          // Shard key value is unknown at planning time; treat like deferred.
          unknown_routing_tables.insert(table_name);
        }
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

    // ------------------------------------------------------------
    // Emit phase-1 fragments (everything not deferred), tracking the
    // indices of fragments that produce values needed by deferred tables.
    // ------------------------------------------------------------
    std::unordered_map<std::string, std::vector<size_t>> table_to_fragment_indices;

    if (unique_non_replicated_tables.size() <= 1 && !table_shards.empty() && deferred_tables.empty()) {
      // Fast path: at most one non-replicated table drives routing, so forward
      // the original query to the relevant shards and let them execute it locally
      // (only when there are no deferred tables; otherwise fall through to the
      // slow path so deferred fragments are emitted correctly).
      if (unique_non_replicated_tables.size() == 0) {
        if (deferred_tables.empty()) {
          return {};  // pure replicated query, handle locally
        }
        // Only deferred non-replicated tables — no static routing key.
        // Scatter the original query to all groups; each shard returns only its rows.
        std::vector<uint64_t> scatter_groups;
        if (!initial_target_groups.empty()) {
          scatter_groups = initial_target_groups;
        } else {
          for (uint64_t g = 0; g < num_groups; ++g) scatter_groups.push_back(g);
        }
        for (auto g : scatter_groups) {
          const std::string dedup_key = std::to_string(g) + "|" + query;
          if (dedup.insert(dedup_key).second) {
            fragments.push_back(ShardSubqueryFragment{g, "", query, {}, {}});
          }
        }
        continue;  // full query forwarded; skip deferred-fragment loop
      }
      if (merged_target_groups.empty()) {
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
        fragments.push_back(ShardSubqueryFragment{target_group, "", query, {}, {}});
      }
      continue;  // full query forwarded; skip deferred-fragment loop
    } else {
      // When all non-deferred non-replicated tables share a single target group,
      // collapse them into one multi-table JOIN fragment instead of per-table
      // point queries so the shard can execute the join natively.
      if (merged_target_groups.size() == 1) {
        // Tables excluded from the local fragment: deferred (routing depends on
        // another fragment's result) + unknown routing (kAllShardsPartition,
        // non-replicated — shard key value not statically known).
        std::set<std::string> all_excluded_tables = deferred_tables;
        all_excluded_tables.insert(unknown_routing_tables.begin(), unknown_routing_tables.end());

        // FROM: all non-excluded tables in scan order, deduplicated.
        std::vector<std::string> from_tables;
        std::unordered_set<std::string> from_seen;
        for (const auto& scan_input : scan_inputs) {
          const std::string& tn = scan_input.first;
          if (tn.empty() || all_excluded_tables.count(tn)) continue;
          if (from_seen.insert(tn).second) from_tables.push_back(tn);
        }
        const std::unordered_set<std::string> from_tables_set(from_tables.begin(), from_tables.end());

        // WHERE: per-table predicates (one entry per table, deduplicated).
        std::vector<std::string> where_clauses;
        std::unordered_set<std::string> table_pred_seen;
        for (const auto& scan_input : scan_inputs) {
          const std::string& tn = scan_input.first;
          const std::string& pred = scan_input.second;
          if (tn.empty() || all_excluded_tables.count(tn) || pred.empty()) continue;
          if (table_pred_seen.insert(tn).second) {
            Debug("Pred is %s", pred.c_str());
            where_clauses.push_back(pred);
          }
        }

        // Append cross-table join conditions using a positive filter: only add
        // a condition when BOTH table names are explicitly known and local.
        // This safely excludes conditions like "ib_buyer_id = u_id" even when
        // the CrossTableEq has empty table names due to nested-join attribution.
        std::unordered_set<std::string> cross_seen;
        for (const auto& eq : all_cross_eqs) {
          if (eq.left_table.empty() || eq.right_table.empty()) continue;
          if (!from_tables_set.count(eq.left_table) || !from_tables_set.count(eq.right_table)) {
            continue;
          }
          const std::string cond = eq.left_col + " = " + eq.right_col;
          if (cross_seen.insert(cond).second) {
            Debug("where clause is %s", cond.c_str());
            where_clauses.push_back(cond);
          }
        }

        if (!from_tables.empty()) {
          std::string from_str;
          for (size_t k = 0; k < from_tables.size(); ++k) {
            if (k > 0) from_str += ", ";
            from_str += from_tables[k];
          }
          std::string multi_sql = select_clause + " FROM " + from_str;
          if (!where_clauses.empty()) {
            multi_sql += " WHERE ";
            for (size_t k = 0; k < where_clauses.size(); ++k) {
              if (k > 0) multi_sql += " AND ";
              multi_sql += where_clauses[k];
            }
          }

          const uint64_t tg = *merged_target_groups.begin();
          const std::string dk = std::to_string(tg) + "|" + multi_sql;
          if (dedup.insert(dk).second) {
            const size_t frag_idx = fragments.size();
            ShardSubqueryFragment frag;
            frag.target_group = tg;
            frag.table_name = from_tables[0];
            frag.sql = multi_sql;
            fragments.push_back(std::move(frag));
            // Register all covered tables so deferred fragments can find their source.
            for (const auto& tn : from_tables) {
              table_to_fragment_indices[tn].push_back(frag_idx);
            }
          }
        }
      } else {
        // Non-deferred tables span multiple groups: emit per-table fragments.
        for (const auto& [table_name, info] : table_shards) {
          for (const auto& target_group : info.target_groups) {
            const std::string dedup_key = std::to_string(target_group) + "|" + info.fragment_sql;
            if (!dedup.insert(dedup_key).second) {
              continue;
            }
            fragments.push_back(ShardSubqueryFragment{target_group, table_name, info.fragment_sql, {}, {}});
            table_to_fragment_indices[table_name].push_back(fragments.size() - 1);
          }
        }
      }
    }

    // ------------------------------------------------------------
    // Emit deferred (phase-2) fragments.
    // Group all unresolved deps by dependent_table and also pull in any
    // additional cross-table join conditions from all_cross_eqs so that
    // the fragment predicate covers ALL join columns, not just the shard key.
    // ------------------------------------------------------------
    struct DeferredBuildInfo {
      std::vector<size_t> depends_on;          // source fragment indices (deduped)
      std::vector<std::string> dep_cols;        // destination columns in deferred table
      std::vector<std::string> src_cols;        // source columns to extract values from
      std::vector<std::string> src_tables;      // source table for each src_col
      std::string primary_dep_col;              // shard-key col (routing fallback)
      bool has_src = false;
    };
    std::unordered_map<std::string, DeferredBuildInfo> deferred_build;

    // Seed from unresolved_deps (the shard-key conditions that triggered deferral).
    for (const auto& udep : unresolved_deps) {
      auto& binfo = deferred_build[udep.dependent_table];
      if (binfo.primary_dep_col.empty()) {
        binfo.primary_dep_col = udep.dependent_predicate_column;
      }
      auto src_it = table_to_fragment_indices.find(udep.source_table);
      if (src_it != table_to_fragment_indices.end() && !src_it->second.empty()) {
        binfo.has_src = true;
        for (size_t idx : src_it->second) {
          if (std::find(binfo.depends_on.begin(), binfo.depends_on.end(), idx) == binfo.depends_on.end())
            binfo.depends_on.push_back(idx);
        }
      }
      // Add condition if the destination column isn't already recorded.
      bool already = false;
      for (const auto& dc : binfo.dep_cols) {
        if (dc == udep.dependent_predicate_column) { already = true; break; }
      }
      if (!already) {
        binfo.dep_cols.push_back(udep.dependent_predicate_column);
        binfo.src_cols.push_back(udep.source_column);
        binfo.src_tables.push_back(udep.source_table);
      }
    }

    // Augment each deferred table with any additional join conditions from all_cross_eqs
    // (e.g. i_id = ui_i_id when i_id is not the shard key but is still a join predicate).
    for (const auto& eq : all_cross_eqs) {
      if (eq.left_table.empty() || eq.right_table.empty()) continue;
      std::string dep_table, dep_col, src_table, src_col;
      if (deferred_tables.count(eq.left_table) && !deferred_tables.count(eq.right_table)) {
        dep_table = eq.left_table; dep_col = eq.left_col;
        src_table = eq.right_table; src_col = eq.right_col;
      } else if (deferred_tables.count(eq.right_table) && !deferred_tables.count(eq.left_table)) {
        dep_table = eq.right_table; dep_col = eq.right_col;
        src_table = eq.left_table; src_col = eq.left_col;
      } else {
        continue;
      }
      auto binfo_it = deferred_build.find(dep_table);
      if (binfo_it == deferred_build.end()) continue;
      auto src_it = table_to_fragment_indices.find(src_table);
      if (src_it == table_to_fragment_indices.end() || src_it->second.empty()) continue;
      auto& binfo = binfo_it->second;
      bool already = false;
      for (const auto& dc : binfo.dep_cols) {
        if (dc == dep_col) { already = true; break; }
      }
      if (already) continue;
      binfo.dep_cols.push_back(dep_col);
      binfo.src_cols.push_back(src_col);
      binfo.src_tables.push_back(src_table);
      for (size_t idx : src_it->second) {
        if (std::find(binfo.depends_on.begin(), binfo.depends_on.end(), idx) == binfo.depends_on.end())
          binfo.depends_on.push_back(idx);
      }
    }

    // Emit one fragment per deferred table.
    for (auto& [dep_table, binfo] : deferred_build) {
      if (!binfo.has_src) {
        // No source fragment: fall back to scatter-to-all-groups.
        std::vector<uint64_t> all_groups;
        if (!initial_target_groups.empty()) {
          all_groups = initial_target_groups;
        } else {
          for (uint64_t g = 0; g < num_groups; ++g) all_groups.push_back(g);
        }
        for (auto g : all_groups) {
          std::string fragment_sql = select_clause + " FROM " + dep_table;
          fragments.push_back(ShardSubqueryFragment{g, dep_table, fragment_sql, {}, {}});
        }
        continue;
      }

      // Build template SQL with ALL join conditions as placeholders.
      std::string template_sql = select_clause + " FROM " + dep_table + " WHERE ";
      for (size_t k = 0; k < binfo.dep_cols.size(); ++k) {
        if (k > 0) template_sql += " AND ";
        template_sql += binfo.dep_cols[k] + " = '{}'";
      }

      ShardSubqueryFragment frag;
      frag.target_group = local_group;  // placeholder; resolved post-substitution
      frag.table_name = dep_table;
      frag.sql = template_sql;
      frag.depends_on = binfo.depends_on;
      frag.dependency_columns = binfo.src_cols;
      frag.dependency_source_tables = binfo.src_tables;
      frag.dependent_predicate_column = binfo.primary_dep_col;
      frag.dependent_predicate_columns = binfo.dep_cols;
      fragments.push_back(std::move(frag));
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

    // Replicated tables are available on every shard; don't force all groups.
    if (partitioner->is_replicated_table(table_name)) continue;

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

void ExecutionPipeline::CollectUnresolvedCrossTableJoinKeys(
    const planner::AbstractPlan* plan,
    Partitioner* partitioner,
    std::vector<UnresolvedJoinDependency>& out) {
  if (!plan || !partitioner) return;

  // Step 1: collect columns that have static literal equality constraints.
  std::unordered_set<std::string> static_cols;  // "lowercase_table.lowercase_col"
  CollectStaticColsFromPlan(plan, static_cols);

  // Step 2: collect cross-table column-equality pairs from join predicates.
  std::vector<CrossTableEq> equalities;
  CollectCrossTableEqualitiesFromPlan(plan, equalities);

  std::unordered_set<std::string> emitted;
  Debug("starting join dependency scan equality size is %lu", equalities.size());
  for (const auto& eq : equalities) {
    // Try both orientations: each side may be the "dependent" (shard-key) side.
    Debug("Equality for %s.%s = %s.%s", eq.left_table.c_str(), eq.left_col.c_str(), eq.right_table.c_str(), eq.right_col.c_str());
    for (int dep_side = 0; dep_side < 2; ++dep_side) {
      const std::string& dep_table = (dep_side == 0) ? eq.left_table  : eq.right_table;
      const std::string& dep_col   = (dep_side == 0) ? eq.left_col    : eq.right_col;
      const std::string& src_table = (dep_side == 0) ? eq.right_table : eq.left_table;
      const std::string& src_col   = (dep_side == 0) ? eq.right_col   : eq.left_col;
      Debug("Source col is %s, dep col is %s conds are %d %d %d", src_col.c_str(), dep_col.c_str(), static_cols.count(src_table + "." + src_col), partitioner->is_replicated_table(dep_table), !partitioner->IsShardKeyColumn(dep_table, dep_col));
      if (partitioner->is_replicated_table(dep_table)) continue;
      // If the source table is replicated it is available on every shard,
      // so the dependent table's routing is not blocked on it.
      if (partitioner->is_replicated_table(src_table)) continue;

      // Only emit a dependency when dep_col is actually the shard key for
      // dep_table. Without this guard every join equality generates deps in
      // both directions, causing all tables to land in deferred_tables.
      if (!partitioner->IsShardKeyColumn(dep_table, dep_col)) continue;

      // Is the source column already known from a literal predicate on its table?
      if (static_cols.count(src_table + "." + src_col)) continue;
      Debug("Found dep: %s.%s -> %s.%s", src_table.c_str(), src_col.c_str(), dep_table.c_str(), dep_col.c_str());
      std::string dep_key = src_table + "." + src_col + "->" + dep_table + "." + dep_col;
      if (!emitted.insert(dep_key).second) continue;

      out.push_back(UnresolvedJoinDependency{src_table, src_col, dep_table, dep_col});
    }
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
