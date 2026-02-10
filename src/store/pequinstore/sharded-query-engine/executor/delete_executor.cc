#include "delete_executor.h"
#include "../storage/table/row_key_utils.h"
#include "../type/value_factory.h"
#include <iostream>

namespace sharddb {
namespace executor {

ExecutionResult DeleteExecutor::Execute(const QueryContext& context) {
  const std::string& table_name = plan_->GetTableName();
  
  // Use version from context
  const VersionId& version_id = context.GetVersionId();
  const bool is_committed = context.IsCommitted();

  // Get the table from catalog
  auto* table_entry = catalog_->GetTable(table_name);
  if (!table_entry) {
    return ExecutionResult::Error(Status::TableNotFound(table_name));
  }

  auto* table = table_entry->GetTable();
  auto schema = table_entry->GetSchema();
  const auto& pk_cols = table_entry->GetPrimaryKeyColumns();
  
  if (pk_cols.empty()) {
    return ExecutionResult::Error(
        Status::InvalidOperation("Table '" + table_name + "' has no primary key defined"));
  }

  // Build key values in PRIMARY KEY column order
  std::vector<type::Value> key_values;
  
  if (plan_->HasKeyMap()) {
    // New path: Use column-value map and reorder by PRIMARY KEY
    const auto& key_map = plan_->GetKeyMap();
    
    // Build key values in PRIMARY KEY order
    for (uint32_t pk_col_idx : pk_cols) {
      const std::string& col_name = schema->GetColumns()[pk_col_idx].name;
      
      auto it = key_map.find(col_name);
      if (it == key_map.end()) {
        return ExecutionResult::Error(
            Status::SchemaMismatch("Primary key column '" + col_name + 
                                  "' not found in WHERE clause"));
      }
      
      key_values.push_back(it->second.Copy());
    }
  } else {
    // Legacy path: Use ordered key_values (for backward compatibility)
    const auto& legacy_key_values = plan_->GetKeyValues();
    
    if (legacy_key_values.size() != pk_cols.size()) {
      return ExecutionResult::Error(
          Status::SchemaMismatch("Key value count (" + std::to_string(legacy_key_values.size()) + 
                                ") does not match primary key column count (" + 
                                std::to_string(pk_cols.size()) + ")"));
    }
    
    key_values = legacy_key_values;
  }

  // OPTIMIZATION: Serialize key directly from key_values (no temporary row needed!)
  // Build a minimal values vector with only PK columns in correct order
  std::string key = storage::SerializeKey(key_values, schema, pk_cols);

  // Check if the row exists at this version
  const storage::Row* existing_row = table->LookupByKey(key, version_id);
  if (!existing_row) {
    return ExecutionResult::Error(Status::RowNotFound());
  }

  if (existing_row->IsDeleted()) {
    return ExecutionResult::Error(
        Status::InvalidOperation("Row is already deleted"));
  }

  // Create a new version with the deleted flag set (tombstone)
  // Copy all values from existing row directly into the vector we'll move
  std::vector<type::Value> deleted_row_values;
  deleted_row_values.reserve(schema->GetColumnCount());
  for (size_t i = 0; i < schema->GetColumnCount(); ++i) {
    deleted_row_values.push_back(existing_row->GetValue(i).Copy());
  }

  // Insert the deleted version (pass is_deleted=true flag)
  try {
    auto* result_row = table_entry->InsertRow(std::move(deleted_row_values), version_id, is_committed, false, true);
    return ExecutionResult::Success(1);
  } catch (const std::exception& e) {
    return ExecutionResult::Error(Status::ExecutionError(e.what()));
  }
}

}  // namespace executor
}  // namespace sharddb
