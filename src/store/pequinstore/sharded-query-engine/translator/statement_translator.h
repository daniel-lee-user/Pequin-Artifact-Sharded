#pragma once
#include <memory>
#include <vector>
#include <set>
#include "../planner/abstract_plan.h"
#include "../planner/seq_scan_plan.h"
#include "../planner/predicate_expression.h"
#include "../planner/join_plan.h"
#include "SQLParser.h"
#include "../planner/type_translator.h"
#include "../common/internal_types.h"
#include "../type/value.h"

class Partitioner;

namespace sharddb {

namespace catalog {
  class Catalog;      // Forward declaration
  class TableSchema;  // Forward declaration
}

namespace parser {

class StatementTranslator {
 public:
    StatementTranslator(catalog::Catalog* catalog = nullptr,
                                                uint64_t left_probe_nlj_threshold = 512,
                                ::Partitioner* server_partitioner = nullptr,
                                                uint64_t num_shards = 1,
                                                uint64_t num_groups = 1,
                                                uint64_t local_group = 0)
                        : catalog_(catalog), left_probe_nlj_threshold_(left_probe_nlj_threshold),
                            server_partitioner_(server_partitioner),
                            num_shards_(num_shards == 0 ? 1 : num_shards),
                            num_groups_(num_groups == 0 ? 1 : num_groups),
                            local_group_(local_group) {}

  // Main entry point — converts parsed SQLStatement into an AbstractPlan
  // version_id: The version identifier for INSERT operations (default: {1, 0})
  std::unique_ptr<planner::AbstractPlan> Translate(
      const hsql::SQLStatement* stmt, 
      const VersionId& version_id = VersionId{1, 0});

 private:
  VersionId current_version_id_{1, 0};  // Store the version ID for use in translation
  catalog::Catalog* catalog_;  // Catalog for index lookup
    uint64_t left_probe_nlj_threshold_ = 512;
    ::Partitioner* server_partitioner_ = nullptr;
    uint64_t num_shards_ = 1;
    uint64_t num_groups_ = 1;
    uint64_t local_group_ = 0;

  // SELECT statement translation
  std::unique_ptr<planner::AbstractPlan> TranslateSelect(const hsql::SelectStatement* stmt);
  
  // DML statement translations
  std::unique_ptr<planner::AbstractPlan> TranslateInsert(const hsql::InsertStatement* stmt);
  std::unique_ptr<planner::AbstractPlan> TranslateUpdate(const hsql::UpdateStatement* stmt);
  std::unique_ptr<planner::AbstractPlan> TranslateDelete(const hsql::DeleteStatement* stmt);
  
  // DDL statement translations
  std::unique_ptr<planner::AbstractPlan> TranslateCreate(const hsql::CreateStatement* stmt);
  std::unique_ptr<planner::AbstractPlan> TranslateDrop(const hsql::DropStatement* stmt);
  std::unique_ptr<planner::AbstractPlan> TranslateAlter(const hsql::AlterStatement* stmt);
  
  // Utility statement translations
  std::unique_ptr<planner::AbstractPlan> TranslatePrepare(const hsql::PrepareStatement* stmt);
  std::unique_ptr<planner::AbstractPlan> TranslateExecute(const hsql::ExecuteStatement* stmt);
  std::unique_ptr<planner::AbstractPlan> TranslateImport(const hsql::ImportStatement* stmt);
  std::unique_ptr<planner::AbstractPlan> TranslateExport(const hsql::ExportStatement* stmt);
  std::unique_ptr<planner::AbstractPlan> TranslateShow(const hsql::ShowStatement* stmt);
  std::unique_ptr<planner::AbstractPlan> TranslateTransaction(const hsql::TransactionStatement* stmt);

  // Predicate expression builder
  std::unique_ptr<planner::PredicateExpression> BuildPredicateExpression(const hsql::Expr* expr);
  
  // Helper to extract column names from predicate expression
  void ExtractPredicateColumns(const planner::PredicateExpression* expr, std::vector<std::string>& columns);
  
  // Helper to wrap scan plan with GROUP BY if present in SELECT statement
  std::unique_ptr<planner::AbstractPlan> WrapWithGroupByIfNeeded(
      std::unique_ptr<planner::AbstractPlan> plan,
      const hsql::SelectStatement* stmt);
  
  // Helper to wrap scan plan with ORDER BY if present in SELECT statement
  std::unique_ptr<planner::AbstractPlan> WrapWithOrderByIfNeeded(
      std::unique_ptr<planner::AbstractPlan> plan, 
      const hsql::SelectStatement* stmt);
  
  // Helper to wrap scan plan with LIMIT/OFFSET if present in SELECT statement
  std::unique_ptr<planner::AbstractPlan> WrapWithLimitIfNeeded(
      std::unique_ptr<planner::AbstractPlan> plan, 
      const hsql::SelectStatement* stmt);

  // Helper to wrap scan plan with LIMIT/OFFSET if present in SELECT statement
  std::unique_ptr<planner::AbstractPlan> PlanJoinIfNeeded(
      std::unique_ptr<planner::AbstractPlan> plan, 
      const hsql::SelectStatement* stmt,
      std::unique_ptr<planner::PredicateExpression> where_predicate = nullptr);

    // Extracts join key pairs from a predicate across all combinations of the
    // given table list. Iterates every (i, j) pair so non-adjacent cross-table
    // equalities (e.g. ib_buyer_id = u_id) are captured regardless of table order.
  std::vector<planner::JoinKeyPair> ExtractNWayJoinKeys(
    const planner::PredicateExpression* predicate,
    const std::vector<std::string>& table_names,
    catalog::Catalog* catalog);

  // Decompose a WHERE predicate for a two-table join into:
  //  - left_filter:  single-table predicates for left table only
  //  - right_filter: single-table predicates for right table only
  //  - join_keys:    equality col-to-col comparisons (for hash join)
  //  - residual:     everything else (non-equality cross-table, OR trees, etc.)
  // Only works on top-level AND conjuncts — does not split inside OR branches.
  void DecomposeJoinPredicate(
      const planner::PredicateExpression* predicate,
      const catalog::TableSchema* left_schema,
      const catalog::TableSchema* right_schema,
      const std::string& left_table,
      const std::string& right_table,
      std::vector<std::unique_ptr<planner::PredicateExpression>>& left_parts,
      std::vector<std::unique_ptr<planner::PredicateExpression>>& right_parts,
      std::vector<planner::JoinKeyPair>& join_keys,
      std::vector<std::unique_ptr<planner::PredicateExpression>>& residual_parts);

  // Helper: combine a vector of predicates into a single AND-tree (or nullptr if empty)
  static std::unique_ptr<planner::PredicateExpression> CombineWithAnd(
      std::vector<std::unique_ptr<planner::PredicateExpression>>& parts);

  // Convert an hsql::Expr literal (int, float, string, null, unary-minus)
  // into a type::Value.  Shared by DML translator and predicate builder.
  static type::Value ExprToValue(const hsql::Expr* expr);

    void AnnotatePlanShardRouting(planner::AbstractPlan* plan) const;
    void AddRoutedGroupsForScan(const std::string& table_name,
                                                            const planner::PredicateExpression* predicate,
                                                            std::set<uint64_t>& out_groups) const;
};

}  // namespace parser
}  // namespace sharddb
