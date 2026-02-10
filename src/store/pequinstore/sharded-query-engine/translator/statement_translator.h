#pragma once
#include <memory>
#include <vector>
#include "../planner/abstract_plan.h"
#include "../planner/seq_scan_plan.h"
#include "../planner/predicate_expression.h"
#include "SQLParser.h"
#include "../planner/type_translator.h"
#include "../common/internal_types.h"
#include "../type/value.h"

namespace sharddb {

namespace catalog {
  class Catalog;  // Forward declaration
}

namespace parser {

class StatementTranslator {
 public:
  StatementTranslator(catalog::Catalog* catalog = nullptr) : catalog_(catalog) {}

  // Main entry point — converts parsed SQLStatement into an AbstractPlan
  // version_id: The version identifier for INSERT operations (default: {1, 0})
  std::unique_ptr<planner::AbstractPlan> Translate(
      const hsql::SQLStatement* stmt, 
      const VersionId& version_id = VersionId{1, 0});

 private:
  VersionId current_version_id_{1, 0};  // Store the version ID for use in translation
  catalog::Catalog* catalog_;  // Catalog for index lookup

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
  
  // Legacy helper functions (for backward compatibility)
  bool ExtractPredicates(const hsql::Expr* expr, std::vector<planner::Predicate>& predicates);
  bool ExtractKeyValues(const hsql::Expr* expr, std::vector<type::Value>& key_values);
  
  // New helper for composite primary keys - extracts column name-value pairs
  bool ExtractKeyColumnValues(const hsql::Expr* expr, 
                              std::map<std::string, type::Value>& key_map);
};

}  // namespace parser
}  // namespace sharddb
