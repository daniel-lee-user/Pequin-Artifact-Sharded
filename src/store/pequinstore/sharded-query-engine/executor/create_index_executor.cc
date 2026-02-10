#include "create_index_executor.h"
#include <iostream>

namespace sharddb {
namespace executor {

ExecutionResult CreateIndexExecutor::Execute(const QueryContext& context) {
  const std::string& index_name = plan_->GetIndexName();
  const std::string& table_name = plan_->GetTableName();
  const auto& column_names = plan_->GetColumnNames();

  // Get the table
  auto* table_entry = catalog_->GetTable(table_name);
  if (!table_entry) {
    return ExecutionResult::Error(Status::TableNotFound(table_name));
  }

  // Convert column names to column indices
  std::vector<uint32_t> column_indices;
  const auto* schema = table_entry->GetSchema();
  
  for (const auto& col_name : column_names) {
    int col_idx = schema->GetColumnIndex(col_name);
    if (col_idx < 0) {
      return ExecutionResult::Error(
          Status::SchemaMismatch("Column '" + col_name + "' does not exist in table '" + table_name + "'"));
    }
    column_indices.push_back(static_cast<uint32_t>(col_idx));
  }

  // Create the index and populate it with existing data at the current timestamp
  const VersionId& current_version = context.GetVersionId();
  bool success = table_entry->CreateIndex(index_name, column_indices, current_version);
  if (!success) {
    return ExecutionResult::Error(
        Status::ExecutionError("Index '" + index_name + "' already exists or creation failed"));
  }

  std::cout << "Index '" << index_name << "' created successfully on table '" << table_name << "'." << std::endl;
  return ExecutionResult::Success(0);
}

}  // namespace executor
}  // namespace sharddb
