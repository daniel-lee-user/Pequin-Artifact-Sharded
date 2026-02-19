#include "scan_plan_factory.h"
#include "../planner/seq_scan_plan.h"
#include "../planner/index_scan_plan.h"
#include "../planner/predicate_expression.h"
#include <iostream>

namespace sharddb {
namespace parser {

std::unique_ptr<planner::AbstractPlan> ScanPlanFactory::CreateScanPlan(
    catalog::Catalog* catalog,
    std::string table_name,
    std::unique_ptr<planner::PredicateExpression> predicate_expr,
    std::vector<std::string> projection_columns,
    std::vector<std::unique_ptr<planner::AbstractPlan>> children) {
  
  // If no catalog or no predicate, we must use sequential scan
  if (!catalog || !predicate_expr) {
    return std::make_unique<planner::SeqScanPlan>(
        std::move(table_name),
        std::move(predicate_expr),
        std::move(projection_columns),
        std::move(children));
  }

  // Get table metadata
  auto* table_entry = catalog->GetTable(table_name);
  if (!table_entry) {
    std::cerr << "Warning: Table '" << table_name << "' not found in catalog, using SeqScan" << std::endl;
    return std::make_unique<planner::SeqScanPlan>(
        std::move(table_name),
        std::move(predicate_expr),
        std::move(projection_columns),
        std::move(children));
  }

  // Extract column names from predicate
  std::vector<std::string> predicate_columns;
  ExtractPredicateColumns(predicate_expr.get(), predicate_columns);

  // Find a suitable index
  std::string index_name = FindSuitableIndex(table_entry, predicate_columns);

  if (!index_name.empty()) {
    // Found an index! Use IndexScanPlan
    // Set select_all=true if projection_columns is empty
    bool select_all = projection_columns.empty();
    return std::make_unique<planner::IndexScanPlan>(
        std::move(table_name),
        std::move(index_name),
        std::move(projection_columns),
        std::move(predicate_expr),
        std::move(children),
        select_all);  // Explicitly set select_all flag
  }

  // No suitable index found, use sequential scan
  return std::make_unique<planner::SeqScanPlan>(
      std::move(table_name),
      std::move(predicate_expr),
      std::move(projection_columns),
      std::move(children));
}

void ScanPlanFactory::ExtractPredicateColumns(
    const planner::PredicateExpression* predicate,
    std::vector<std::string>& columns) {
  
  if (!predicate) {
    return;
  }

  // If this is a column comparison or column-value comparison, extract the column
  if (auto* col_comp = dynamic_cast<const planner::ColumnComparisonExpression*>(predicate)) {
    const auto& left_col = col_comp->GetLeftColumn();
    const auto& right_col = col_comp->GetRightColumn();
    if (!left_col.empty()) {
      columns.push_back(left_col);
    }
    if (!right_col.empty()) {
      columns.push_back(right_col);
    }
  } else if (auto* comp = dynamic_cast<const planner::ComparisonExpression*>(predicate)) {
    const auto& col = comp->GetColumnName();
    if (!col.empty()) {
      columns.push_back(col);
    }
  } else if (auto* logical = dynamic_cast<const planner::BinaryLogicalExpression*>(predicate)) {
    // Recursively extract from left and right subexpressions
    ExtractPredicateColumns(logical->GetLeft(), columns);
    ExtractPredicateColumns(logical->GetRight(), columns);
  }
  // For other expression types, we don't extract columns
}

std::string ScanPlanFactory::FindSuitableIndex(
    catalog::TableEntry* table_entry,
    const std::vector<std::string>& predicate_columns) {
  
  if (!table_entry || predicate_columns.empty()) {
    return "";
  }

  const auto* schema = table_entry->GetSchema();
  if (!schema) {
    return "";
  }

  const auto& columns = schema->GetColumns();

  // For each column in the predicate, check if there's an index
  for (const auto& col_name : predicate_columns) {
    // Get the column index
    uint32_t col_idx = 0;
    bool found_column = false;
    for (size_t i = 0; i < columns.size(); ++i) {
      if (columns[i].name == col_name) {
        col_idx = static_cast<uint32_t>(i);
        found_column = true;
        break;
      }
    }

    if (!found_column) {
      continue;  // Column not found in schema, skip
    }

    // Check if there's an index that starts with this column
    const auto& all_indexes = table_entry->GetAllIndexes();
    for (const auto& [index_name, index] : all_indexes) {
      const auto& indexed_cols = index->GetIndexedColumns();
      if (!indexed_cols.empty() && indexed_cols[0] == col_idx) {
        // Found a suitable index!
        return index_name;
      }
    }
  }

  // No suitable index found
  return "";
}

}  // namespace parser
}  // namespace sharddb
