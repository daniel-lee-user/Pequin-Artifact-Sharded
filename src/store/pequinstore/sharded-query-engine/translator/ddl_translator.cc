#include "statement_translator.h"
#include "../planner/create_plan.h"
#include "../planner/create_index_plan.h"
#include "../planner/drop_plan.h"
#include "../catalog/table_schema.h"
#include <iostream>

namespace sharddb {
namespace parser {

std::unique_ptr<planner::AbstractPlan> StatementTranslator::TranslateCreate(const hsql::CreateStatement* stmt) {
  using namespace sharddb::catalog;

  // Handle CREATE INDEX
  if (stmt->type == hsql::kCreateIndex) {
    std::string index_name = stmt->indexName ? stmt->indexName : "(unnamed_index)";
    std::string table_name = stmt->tableName ? stmt->tableName : "(unnamed)";
    
    std::vector<std::string> column_names;
    if (stmt->indexColumns) {
      for (const auto* col_name : *stmt->indexColumns) {
        if (col_name) {
          column_names.push_back(col_name);
        }
      }
    }
    
    return std::make_unique<planner::CreateIndexPlan>(
        std::move(index_name),
        std::move(table_name),
        std::move(column_names));
  }

  if (stmt->type != hsql::kCreateTable) {
    // For now, ignore other create types like CREATE VIEW, etc.
    return nullptr;
  }

  // Table name
  std::string table_name = stmt->tableName ? stmt->tableName : "(unnamed)";

  // Build column definitions
  std::vector<Column> columns;
  if (stmt->columns) {
    columns.reserve(stmt->columns->size());  // OPTIMIZATION: Reserve capacity
    for (const auto* col : *stmt->columns) {
      if (!col || !col->name) continue;

      type::TypeId col_type = ConvertDataType(col->type.data_type);

      bool nullable = true;
      bool primary_key = false;
      if (col->column_constraints) {
        for (auto constraint : *col->column_constraints) {
          if (constraint == hsql::ConstraintType::NotNull ||
              constraint == hsql::ConstraintType::PrimaryKey)
            nullable = false;
          if(constraint == hsql::ConstraintType::PrimaryKey) primary_key = true;
        }
      }

      columns.push_back(Column{col->name, col_type, nullable, primary_key});
    }
  }

  // Handle table-level PRIMARY KEY constraint
  std::vector<std::string> primary_key_column_names;
  if (stmt->tableConstraints) {
    for (const auto* constraint : *stmt->tableConstraints) {
      if (constraint && constraint->type == hsql::ConstraintType::PrimaryKey) {
        // Found PRIMARY KEY constraint
        if (constraint->columnNames) {
          primary_key_column_names.reserve(constraint->columnNames->size());  // OPTIMIZATION: Reserve capacity
          for (const auto* col_name : *constraint->columnNames) {
            if (col_name) {
              primary_key_column_names.push_back(col_name);
            }
          }
        }
      }
    }
  }

  // Mark columns as primary keys if they appear in table-level PRIMARY KEY constraint
  if (!primary_key_column_names.empty()) {
    for (auto& col : columns) {
      for (const auto& pk_name : primary_key_column_names) {
        if (col.name == pk_name) {
          col.is_primary_key = true;
          col.nullable = false;
          break;
        }
      }
    }
  }

  // Construct a TableSchema
  TableSchema schema(stmt->tableName, std::move(columns));

  // Return a CreatePlan
  return std::make_unique<planner::CreatePlan>(
      std::move(table_name),
      std::move(schema),
      stmt->ifNotExists);
}

std::unique_ptr<planner::AbstractPlan> StatementTranslator::TranslateDrop(const hsql::DropStatement* stmt) {
  if(!stmt) return nullptr;

  // Only support DROP TABLE for now
  if (stmt->type != hsql::kDropTable) {
    std::cerr << "Error: Only DROP TABLE is supported" << std::endl;
    return nullptr;
  }

  // Get table name
  std::string table_name = stmt->name ? stmt->name : "";
  if (table_name.empty()) {
    std::cerr << "Error: DROP statement has no table name" << std::endl;
    return nullptr;
  }

  // Create and return DropPlan
  return std::make_unique<planner::DropPlan>(
      std::move(table_name),
      stmt->ifExists);  // Whether to ignore error if table doesn't exist
}

std::unique_ptr<planner::AbstractPlan> StatementTranslator::TranslateAlter(const hsql::AlterStatement* stmt) {
  // Not yet implemented
  return nullptr;
}

}  // namespace parser
}  // namespace sharddb
