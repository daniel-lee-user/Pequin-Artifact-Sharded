#include "insert_executor.h"
#include "../type/value_factory.h"
#include <iostream>

namespace sharddb {
namespace executor {

ExecutionResult InsertExecutor::Execute(const QueryContext& context) {
  const std::string& table_name = plan_->GetTableName();
  
  // Get the table from catalog
  auto* table_entry = catalog_->GetTable(table_name);
  if (!table_entry) {
    return ExecutionResult::Error(Status::TableNotFound(table_name));
  }

  const auto* schema = table_entry->GetSchema();
  const auto& column_names = plan_->GetColumnNames();
  const auto& values_list = plan_->GetValues();
  
  // Use version from context instead of plan
  const auto& version_id = context.GetVersionId();
  
  // Check if this is a purge operation (undo_delete)
  const bool is_purge = context.IsUndoDelete();
  const bool is_committed = context.IsCommitted();

  // Track successful inserts
  size_t insert_count = 0;

  // Process each row of values
  for (size_t row_idx = 0; row_idx < values_list.size(); ++row_idx) {
    const auto& row_values = values_list[row_idx];
    
    // Build the full row with proper column ordering
    std::vector<type::Value> full_row;
    
    // If column names are specified, map them to the schema
    if (!column_names.empty()) {
      // Initialize all columns - start with schema count
      for (size_t i = 0; i < schema->GetColumnCount(); ++i) {
        type::TypeId col_type = schema->GetColumns()[i].type;
        full_row.push_back(type::ValueFactory::GetNullValueByType(col_type));
      }
      
      // Map provided values to their columns
      for (size_t i = 0; i < column_names.size(); ++i) {
        int col_idx = schema->GetColumnIndex(column_names[i]);
        if (col_idx < 0) {
          return ExecutionResult::Error(
              Status::SchemaMismatch("Column '" + column_names[i] + 
                                    "' does not exist in table '" + table_name + "'"));
        }
        if (i < row_values.size()) {
          full_row[col_idx] = row_values[i].Copy();
        }
      }
    } else {
      // No column names specified - values must match schema order
      if (row_values.size() > schema->GetColumnCount()) {
        return ExecutionResult::Error(
            Status::SchemaMismatch("Value count (" + std::to_string(row_values.size()) + 
                                  ") does not match column count (" + 
                                  std::to_string(schema->GetColumnCount()) + 
                                  ") for table '" + table_name + "'"));
      }
      // Copy each value
      for (const auto& val : row_values) {
        full_row.push_back(val.Copy());
      }
      // if there are extra values not specified in insert, add them as nulls
      for (size_t i = row_values.size(); i < schema->GetColumnCount(); ++i) {
        full_row.push_back(type::ValueFactory::GetNullValueByType(schema->GetColumns()[i].type));
      }
    }

    // Insert the row at the specified version with transaction metadata
    try {
      // Pass is_purge flag to InsertRow to handle purge operations
      // InsertRow will compute the key and call Insert()
      auto* inserted_row = table_entry->InsertRow(
          std::move(full_row), version_id, is_committed, is_purge, false,
          context.GetTxnDigest(), context.IsForceMaterialized(),
          context.GetCommitProof());
      if (inserted_row) {
        insert_count++;
        if(is_purge) {
          // Warning("For query %s failed to insert at timestamp [%lu:%lu], purge is %d", context.getQueryStr(), version_id.getID(), version_id.getTimestamp(), is_purge);
          UW_ASSERT(inserted_row->IsPurged());
        }
      } else {
        Warning("For query %s failed to insert at timestamp [%lu:%lu], purge is %d", context.getQueryStr().c_str(), version_id.getID(), version_id.getTimestamp(), is_purge);
        return ExecutionResult::Error(Status::ExecutionError(
            is_purge ? "Failed to purge/restore row" : "Failed to insert row"));
      }
    } catch (const std::exception& e) {
      Warning("For query %s failed to insert at timestamp [%lu:%lu], purge is %d", context.getQueryStr().c_str(), version_id.getID(), version_id.getTimestamp(), is_purge);
      Panic("error: %s", e.what());
      return ExecutionResult::Error(Status::ExecutionError(e.what()));
    }
  }

  return ExecutionResult::Success(insert_count);
}

}  // namespace executor
}  // namespace sharddb
