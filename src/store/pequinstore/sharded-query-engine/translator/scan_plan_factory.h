#pragma once

#include <memory>
#include <set>
#include <string>
#include <unordered_map>
#include <vector>
#include "../planner/abstract_plan.h"
#include "../planner/predicate_expression.h"
#include "../catalog/catalog.h"
#include "../type/value.h"

namespace sharddb {
namespace parser {

/**
 * Factory for creating optimal scan plans (IndexScan or SeqScan) based on predicates.
 *
 * Index selection rules:
 *  - Every index (PK and secondary) is scored uniformly by consecutive
 *    leading columns matched: equality matches first, then range (bounded).
 *  - The PK index is preferred as a tiebreaker because it enables direct
 *    row access (hash lookup for full PK equality, prefix scan for partial).
 *  - If only middle/trailing PK columns match (no leading prefix), the PK
 *    index scores 0 — a secondary index on those columns will win.
 *  - Blurry predicates (!=, IS NULL, IS NOT NULL, NOT) never contribute to
 *    index scoring; if only blurry predicates exist → SeqScan.
 *  - OR: columns usable for scoring are those in *every* OR branch
 *    (intersection).
 */
class ScanPlanFactory {
 public:
  static std::unique_ptr<planner::AbstractPlan> CreateScanPlan(
      catalog::Catalog* catalog,
      std::string table_name,
      std::unique_ptr<planner::PredicateExpression> predicate_expr,
      std::vector<std::string> projection_columns = {},
      std::vector<std::unique_ptr<planner::AbstractPlan>> children = {},
      const planner::PredicateExpression* transitive_context = nullptr,
      uint64_t left_probe_nlj_threshold = 512,
      const std::unordered_map<std::string, type::Value>* runtime_bound_values = nullptr);

 private:
  /**
   * Walks the predicate tree and collects two column sets:
   *   - equality_columns: columns with = comparisons (index point lookups)
   *   - bounded_columns:  columns with =, <, <=, >, >= comparisons (range)
   *
   * AND:  union of both children's sets.
   * OR:   intersection — only columns appearing in ALL branches are useful.
   * NOT, !=, IS [NOT] NULL: ignored (blurry — not useful for narrowing).
   */
  static void ExtractUsableColumns(
      const planner::PredicateExpression* predicate,
      std::set<std::string>& equality_columns,
      std::set<std::string>& bounded_columns);

  /**
   * Finds the best index for the given predicate.
   */
  static std::string FindSuitableIndex(
      catalog::TableEntry* table_entry,
      const planner::PredicateExpression* predicate);
};

}  // namespace parser
}  // namespace sharddb
