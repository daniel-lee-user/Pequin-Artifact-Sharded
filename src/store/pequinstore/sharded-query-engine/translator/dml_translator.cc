#include "statement_translator.h"
#include "../planner/insert_plan.h"
#include "../planner/update_plan.h"
#include "../planner/delete_plan.h"
#include "../type/value_factory.h"
#include <iostream>

namespace sharddb {
namespace parser {

// Helper function to convert hsql::Expr to Value
static type::Value ExprToValue(const hsql::Expr* expr) {
  using namespace type;
  
  if (!expr) {
    // Return safe placeholder for NULL
    return Value(TypeId::INTEGER, 0);
  }

  switch (expr->type) {
    case hsql::kExprLiteralInt:
      return ValueFactory::GetIntegerValue(static_cast<int32_t>(expr->ival));
    
    case hsql::kExprLiteralFloat:
      return ValueFactory::GetDecimalValue(expr->fval);
    
    case hsql::kExprLiteralString:
      if (expr->name) {
        return ValueFactory::GetVarcharValue(std::string(expr->name));
      }
      return ValueFactory::GetNullValueByType(TypeId::VARCHAR);
    
    case hsql::kExprLiteralNull:
      // Return INTEGER NULL instead of INVALID
      return ValueFactory::GetNullValueByType(TypeId::INTEGER);
    
    default:
      // For unsupported expression types, return INTEGER null instead of crashing
      std::cerr << "Warning: Unsupported expression type in INSERT, treating as NULL INTEGER" << std::endl;
      return ValueFactory::GetNullValueByType(TypeId::INTEGER);
  }
}

std::unique_ptr<planner::AbstractPlan> StatementTranslator::TranslateInsert(const hsql::InsertStatement* stmt) {
  if (!stmt) return nullptr;

  // Get table name
  std::string table_name = stmt->tableName ? stmt->tableName : "";
  if (table_name.empty()) {
    std::cerr << "Error: INSERT statement has no table name" << std::endl;
    return nullptr;
  }

  // Get column names if specified
  std::vector<std::string> column_names;
  if (stmt->columns) {
    column_names.reserve(stmt->columns->size());  // OPTIMIZATION: Reserve capacity
    for (const auto* col : *stmt->columns) {
      if (col) {
        column_names.push_back(col);
      }
    }
  }

  // Parse values
  std::vector<std::vector<type::Value>> all_values;
  
  if (stmt->type == hsql::kInsertValues && stmt->values) {
    // INSERT INTO table VALUES (...)
    // stmt->values is a flat list of all values
    std::vector<type::Value> row_values;
    row_values.reserve(stmt->values->size());  // OPTIMIZATION: Reserve capacity
    for (const auto* expr : *stmt->values) {
      row_values.push_back(ExprToValue(expr));
    }
    all_values.push_back(std::move(row_values));
  } else if (stmt->type == hsql::kInsertSelect) {
    std::cerr << "Error: INSERT ... SELECT not yet supported" << std::endl;
    return nullptr;
  }

  // Use the version ID provided through the interface
  return std::make_unique<planner::InsertPlan>(
      std::move(table_name),
      std::move(column_names),
      std::move(all_values),
      current_version_id_);
}

std::unique_ptr<planner::AbstractPlan> StatementTranslator::TranslateUpdate(const hsql::UpdateStatement* stmt) {
  if (!stmt) return nullptr;

  // Get table name
  std::string table_name = stmt->table->name ? stmt->table->name : "";
  if (table_name.empty()) {
    std::cerr << "Error: UPDATE statement has no table name" << std::endl;
    return nullptr;
  }

  // Get update columns and values
  std::vector<std::string> update_columns;
  std::vector<type::Value> update_values;
  
  if (stmt->updates) {
    update_columns.reserve(stmt->updates->size());  // OPTIMIZATION: Reserve capacity
    update_values.reserve(stmt->updates->size());  // OPTIMIZATION: Reserve capacity
    for (const auto* update : *stmt->updates) {
      if (!update || !update->column) continue;
      
      update_columns.push_back(update->column);
      update_values.push_back(ExprToValue(update->value));
    }
  }

  if (update_columns.empty()) {
    std::cerr << "Error: UPDATE has no columns to update" << std::endl;
    return nullptr;
  }

  // Parse WHERE clause into predicate expression tree
  std::unique_ptr<planner::PredicateExpression> predicate_expr;
  if (stmt->where) {
    predicate_expr = BuildPredicateExpression(stmt->where);
    if (!predicate_expr) {
      std::cerr << "Error: Failed to build predicate expression from WHERE clause" << std::endl;
      return nullptr;
    }
  }

  return std::make_unique<planner::UpdatePlan>(
      std::move(table_name),
      std::move(update_columns),
      std::move(update_values),
      std::move(predicate_expr),
      current_version_id_);
}

std::unique_ptr<planner::AbstractPlan> StatementTranslator::TranslateDelete(const hsql::DeleteStatement* stmt) {
  if (!stmt) return nullptr;

  // Get table name
  std::string table_name = stmt->tableName ? stmt->tableName : "";
  if (table_name.empty()) {
    std::cerr << "Error: DELETE statement has no table name" << std::endl;
    return nullptr;
  }

  // Parse WHERE clause to extract primary key column-value pairs
  // This supports composite keys in any order in the WHERE clause
  if (!stmt->expr) {
    std::cerr << "Error: DELETE requires a WHERE clause with primary key" << std::endl;
    return nullptr;
  }

  // Extract key column-value pairs from WHERE clause
  std::map<std::string, type::Value> key_map;
  if (!ExtractKeyColumnValues(stmt->expr, key_map)) {
    std::cerr << "Error: Failed to extract primary key values from WHERE clause" << std::endl;
    return nullptr;
  }

  return std::make_unique<planner::DeletePlan>(
      std::move(table_name),
      std::move(key_map),
      current_version_id_);
}

}  // namespace parser
}  // namespace sharddb
