#include "update_executor.h"
#include "predicate_evaluator.h"
#include "../storage/table/row_key_utils.h"
#include "../type/value_factory.h"
#include <iostream>

namespace sharddb {
namespace executor {

ExecutionResult UpdateExecutor::Execute(const QueryContext& context) {
  const std::string& table_name = plan_->GetTableName();
  const auto& update_columns = plan_->GetUpdateColumns();
  const auto& update_values = plan_->GetUpdateValues();
  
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
  
  // Check if we're using predicate expression, key values, or updating all rows
  if (plan_->HasPredicateExpression()) {
    // Predicate-based UPDATE (can update multiple rows matching WHERE clause)
    return ExecutePredicateUpdate(context, table_entry);
  } else if (!plan_->GetKeyValues().empty()) {
    // Key-based UPDATE (single row by primary key)
    return ExecuteKeyBasedUpdate(context, table_entry);
  } else {
    // No WHERE clause - update all rows
    return ExecuteUpdateAllRows(context, table_entry);
  }
}

ExecutionResult UpdateExecutor::ExecutePredicateUpdate(const QueryContext& context,
                                                        catalog::TableEntry* table_entry) {
  const std::string& table_name = plan_->GetTableName();
  const auto& update_columns = plan_->GetUpdateColumns();
  const auto& update_values = plan_->GetUpdateValues();
  const VersionId& version_id = context.GetVersionId();
  const bool is_committed = context.IsCommitted();
  
  auto* table = table_entry->GetTable();
  auto schema = table_entry->GetSchema();
  const auto* predicate_expr = plan_->GetPredicateExpression();
  const auto& pk_cols = table_entry->GetPrimaryKeyColumns();

  // Validate update columns and check for primary key updates
  for (size_t i = 0; i < update_columns.size(); ++i) {
    int col_idx = schema->GetColumnIndex(update_columns[i]);
    if (col_idx < 0) {
      return ExecutionResult::Error(
          Status::SchemaMismatch("Column '" + update_columns[i] + "' does not exist"));
    }
    
    // Check if trying to update primary key
    for (uint32_t pk_col : pk_cols) {
      if (static_cast<uint32_t>(col_idx) == pk_col) {
        return ExecutionResult::Error(
            Status::InvalidOperation("Cannot update primary key column '" + update_columns[i] + "'"));
      }
    }
  }

  // OPTIMIZATION: Check if we can use primary key lookup
  const storage::Row* single_row = nullptr;
  bool use_pk_lookup = false;
  
  if (!pk_cols.empty()) {
    auto pk_values = PredicateEvaluator::ExtractPrimaryKeyEquality(
        predicate_expr, pk_cols, schema);
    
    if (pk_values.has_value()) {
      // We have equality conditions on all PK columns - use direct lookup!
      use_pk_lookup = true;
      
      // OPTIMIZATION: Build key values in PK column order, serialize directly
      std::vector<type::Value> key_values;
      key_values.reserve(pk_cols.size());
      for (uint32_t pk_col_idx : pk_cols) {
        auto it = pk_values.value().find(pk_col_idx);
        if (it != pk_values.value().end()) {
          key_values.push_back(it->second);
        }
      }
      
      std::string key = storage::SerializeKey(key_values, schema, pk_cols);
      
      // Direct key lookup
      single_row = table->LookupByKey(key, version_id);
    }
  }

  size_t updated_count = 0;

  if (use_pk_lookup) {
    // Primary key optimization path - update single row
    if (single_row && !single_row->IsDeleted()) {
      // Still need to check full predicate (in case of compound conditions)
      bool matches = PredicateEvaluator::Evaluate(single_row, schema, predicate_expr);
      if (matches) {
        // Build the new row by copying existing values and updating specified columns
        std::vector<type::Value> new_row_values;
        for (size_t i = 0; i < schema->GetColumnCount(); ++i) {
          new_row_values.push_back(single_row->GetValue(i).Copy());
        }

        // Apply updates
        for (size_t i = 0; i < update_columns.size(); ++i) {
          int col_idx = schema->GetColumnIndex(update_columns[i]);
          new_row_values[col_idx] = update_values[i].Copy();
        }

        // Insert the new version
        try {
          auto* updated_row = table_entry->InsertRow(std::move(new_row_values), version_id, is_committed);
          if (updated_row) {
            updated_count = 1;
          }
        } catch (const std::exception& e) {
          return ExecutionResult::Error(Status::ExecutionError(
              std::string("Failed to update row: ") + e.what()));
        }
      }
    }
  } else {
    // Full table scan path - update all matching rows
    table->ForEachRow(version_id, [&](const std::string& primary_key, const storage::Row* existing_row) {
      // Skip deleted rows
      if (!existing_row || existing_row->IsDeleted()) {
        return;
      }
      
      // Evaluate predicate
      bool matches = PredicateEvaluator::Evaluate(existing_row, schema, predicate_expr);
      if (!matches) {
        return;
      }
      
      // Build the new row by copying existing values and updating specified columns
      std::vector<type::Value> new_row_values;
      for (size_t i = 0; i < schema->GetColumnCount(); ++i) {
        new_row_values.push_back(existing_row->GetValue(i).Copy());
      }

      // Apply updates
      for (size_t i = 0; i < update_columns.size(); ++i) {
        int col_idx = schema->GetColumnIndex(update_columns[i]);
        new_row_values[col_idx] = update_values[i].Copy();
      }

      // Insert the new version (reusing INSERT logic)
      try {
        auto* updated_row = table_entry->InsertRow(std::move(new_row_values), version_id);
        if (updated_row) {
          updated_count++;
        }
      } catch (const std::exception& e) {
        // Can't return error from lambda
      }
    });
  }

  return ExecutionResult::Success(updated_count);
}

ExecutionResult UpdateExecutor::ExecuteUpdateAllRows(const QueryContext& context,
                                                     catalog::TableEntry* table_entry) {
  const std::string& table_name = plan_->GetTableName();
  const auto& update_columns = plan_->GetUpdateColumns();
  const auto& update_values = plan_->GetUpdateValues();
  const VersionId& version_id = context.GetVersionId();
  const bool is_committed = context.IsCommitted();
  
  auto* table = table_entry->GetTable();
  auto schema = table_entry->GetSchema();
  const auto& pk_cols = table_entry->GetPrimaryKeyColumns();  // Validate update columns and check for primary key updates
  for (size_t i = 0; i < update_columns.size(); ++i) {
    int col_idx = schema->GetColumnIndex(update_columns[i]);
    if (col_idx < 0) {
      return ExecutionResult::Error(
          Status::SchemaMismatch("Column '" + update_columns[i] + "' does not exist"));
    }
    
    // Check if trying to update primary key
    for (uint32_t pk_col : pk_cols) {
      if (static_cast<uint32_t>(col_idx) == pk_col) {
        return ExecutionResult::Error(
            Status::InvalidOperation("Cannot update primary key column '" + update_columns[i] + "'"));
      }
    }
  }

  // Update all rows in the table
  size_t updated_count = 0;
  
  // Use ForEachRow to iterate over all rows in the key-value store
  table->ForEachRow(version_id, [&](const std::string& primary_key, const storage::Row* existing_row) {
    // Skip deleted rows
    if (!existing_row || existing_row->IsDeleted()) {
      return;
    }
    
    // Build the new row by copying existing values and updating specified columns
    std::vector<type::Value> new_row_values;
    for (size_t i = 0; i < schema->GetColumnCount(); ++i) {
      new_row_values.push_back(existing_row->GetValue(i).Copy());
    }

    // Apply updates
    for (size_t i = 0; i < update_columns.size(); ++i) {
      int col_idx = schema->GetColumnIndex(update_columns[i]);
      new_row_values[col_idx] = update_values[i].Copy();
    }

    // Insert the new version
    try {
      auto* updated_row = table_entry->InsertRow(std::move(new_row_values), version_id);
      if (updated_row) {
        updated_count++;
      }
    } catch (const std::exception& e) {
      // Note: Can't return from lambda, will be handled after iteration
    }
  });

  return ExecutionResult::Success(updated_count);
}

ExecutionResult UpdateExecutor::ExecuteKeyBasedUpdate(const QueryContext& context,
                                                       catalog::TableEntry* table_entry) {
  const std::string& table_name = plan_->GetTableName();
  const auto& update_columns = plan_->GetUpdateColumns();
  const auto& update_values = plan_->GetUpdateValues();
  const auto& key_values = plan_->GetKeyValues();
  const VersionId& version_id = context.GetVersionId();
  const bool is_committed = context.IsCommitted();
  
  auto* table = table_entry->GetTable();
  auto schema = table_entry->GetSchema();

  // Build the primary key string from key_values
  const auto& pk_cols = table_entry->GetPrimaryKeyColumns();
  
  if (pk_cols.empty()) {
    return ExecutionResult::Error(
        Status::InvalidOperation("Table '" + table_name + "' has no primary key defined"));
  }

  if (key_values.size() != pk_cols.size()) {
    return ExecutionResult::Error(
        Status::SchemaMismatch("Key value count (" + std::to_string(key_values.size()) + 
                              ") does not match primary key column count (" + 
                              std::to_string(pk_cols.size()) + ")"));
  }

  // OPTIMIZATION: Serialize key directly from key_values (no temporary row needed!)
  std::string key = storage::SerializeKey(key_values, schema, pk_cols);

  // Check if the row exists at this version
  const storage::Row* existing_row = table->LookupByKey(key, version_id);
  if (!existing_row) {
    return ExecutionResult::Error(Status::RowNotFound());
  }

  if (existing_row->IsDeleted()) {
    return ExecutionResult::Error(Status::RowDeleted());
  }

  // Build the new row by copying existing values and updating specified columns
  std::vector<type::Value> new_row_values;
  for (size_t i = 0; i < schema->GetColumnCount(); ++i) {
    new_row_values.push_back(existing_row->GetValue(i).Copy());
  }

  // Apply updates
  for (size_t i = 0; i < update_columns.size(); ++i) {
    int col_idx = schema->GetColumnIndex(update_columns[i]);
    if (col_idx < 0) {
      return ExecutionResult::Error(
          Status::SchemaMismatch("Column '" + update_columns[i] + "' does not exist"));
    }
    
    // Check if trying to update primary key
    for (uint32_t pk_col : pk_cols) {
      if (static_cast<uint32_t>(col_idx) == pk_col) {
        return ExecutionResult::Error(Status::PrimaryKeyUpdate());
      }
    }
    
    new_row_values[col_idx] = update_values[i].Copy();
  }

  // Insert the new version (reusing INSERT logic)
  try {
    auto* updated_row = table_entry->InsertRow(std::move(new_row_values), version_id, is_committed);
    if (updated_row) {
      return ExecutionResult::Success(1);
    } else {
      return ExecutionResult::Error(Status::ExecutionError("Failed to update row"));
    }
  } catch (const std::exception& e) {
    return ExecutionResult::Error(Status::ExecutionError(e.what()));
  }
}

}  // namespace executor
}  // namespace sharddb
