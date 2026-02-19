#pragma once

#include <memory>
#include <string>
#include <vector>
#include "../planner/abstract_plan.h"
#include "../planner/predicate_expression.h"
#include "../catalog/catalog.h"

namespace sharddb {
namespace parser {

/**
 * Factory for creating optimal scan plans (IndexScan or SeqScan) based on predicates.
 * This encapsulates the logic for determining whether an index can be used.
 */
class ScanPlanFactory {
 public:
  /**
   * Creates an optimal scan plan for the given table and predicate.
   * 
   * @param catalog The catalog containing table and index metadata
   * @param table_name The name of the table to scan
   * @param predicate_expr The predicate to filter rows (can be nullptr for full table scan)
   * @param projection_columns The columns to project (empty vector means all columns)
   * @param children Child plans (typically empty for base scans)
   * @return An IndexScanPlan if an appropriate index exists, otherwise a SeqScanPlan
   */
  static std::unique_ptr<planner::AbstractPlan> CreateScanPlan(
      catalog::Catalog* catalog,
      std::string table_name,
      std::unique_ptr<planner::PredicateExpression> predicate_expr,
      std::vector<std::string> projection_columns = {},
      std::vector<std::unique_ptr<planner::AbstractPlan>> children = {});

 private:
  /**
   * Extracts column names referenced in the predicate expression.
   * 
   * @param predicate The predicate expression to analyze
   * @param columns Output vector to store the column names
   */
  static void ExtractPredicateColumns(
      const planner::PredicateExpression* predicate,
      std::vector<std::string>& columns);

  /**
   * Finds an index that can be used for the given predicate columns.
   * 
   * @param table_entry The table metadata
   * @param predicate_columns The columns referenced in the predicate
   * @return The name of a suitable index, or empty string if none found
   */
  static std::string FindSuitableIndex(
      catalog::TableEntry* table_entry,
      const std::vector<std::string>& predicate_columns);
};

}  // namespace parser
}  // namespace sharddb
