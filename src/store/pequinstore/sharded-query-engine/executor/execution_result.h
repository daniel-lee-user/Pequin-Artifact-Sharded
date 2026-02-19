#pragma once
#include <vector>
#include <string>
#include <memory>
#include <unordered_map>
#include "../type/value.h"
#include "../type/value_factory.h"
#include "../common/status.h"
#include "../storage/table/table.h"
#include "../catalog/table_schema.h"

namespace sharddb {

namespace executor {

// Represents a tuple from a JOIN - primary keys instead of row indices
struct JoinTuple {
  std::vector<std::string> primary_keys;  // One primary key per joined table (empty string for NULL)
  
  JoinTuple() = default;
  explicit JoinTuple(std::vector<std::string> keys) : primary_keys(std::move(keys)) {}
  
  // For 2-way join
  JoinTuple(std::string left_key, std::string right_key) {
    primary_keys.push_back(std::move(left_key));
    primary_keys.push_back(std::move(right_key));
  }
  
  // Legacy row_indices accessor for backwards compatibility (deprecated)
  std::vector<size_t> row_indices;  // Kept for compatibility with old code
};

// Metadata about which tables are involved in the join
struct JoinMetadata {
  std::vector<storage::Table*> tables;                 // Tables in join order
  std::vector<const catalog::TableSchema*> schemas;     // Schemas in join order
  std::vector<std::string> table_names;                 // Table names for column qualification
  bool include_purged = false;  // Whether to include purged versions when looking up rows
  
  // Column name to (table_index, column_index) mapping
  std::unordered_map<std::string, std::pair<size_t, size_t>> column_map;
  
  void AddTable(storage::Table* table, 
                const catalog::TableSchema* schema,
                const std::string& table_name) {
    size_t table_idx = tables.size();
    tables.push_back(table);
    schemas.push_back(schema);
    table_names.push_back(table_name);
    
    // Build column map
    const auto& columns = schema->GetColumns();
    for (size_t col_idx = 0; col_idx < columns.size(); ++col_idx) {
      // Qualified name: table.column
      std::string qual_name = table_name + "." + columns[col_idx].name;
      column_map[qual_name] = {table_idx, col_idx};
      
      // Unqualified name (only if not ambiguous)
      if (column_map.find(columns[col_idx].name) == column_map.end()) {
        column_map[columns[col_idx].name] = {table_idx, col_idx};
      }
    }
  }
  
  // Get value from a join tuple
  type::Value GetValue(const JoinTuple& tuple, 
                       size_t table_idx, 
                       size_t col_idx,
                       const VersionId& version_id) const {
    if (table_idx >= tables.size() || table_idx >= tuple.primary_keys.size()) {
      return type::ValueFactory::GetNullValueByType(type::TypeId::INTEGER);
    }
    
    // Check for NULL (empty key from outer join)
    if (tuple.primary_keys[table_idx].empty()) {
      return type::ValueFactory::GetNullValueByType(type::TypeId::INTEGER);
    }
    
    const storage::Row* row = tables[table_idx]->LookupByKey(
        tuple.primary_keys[table_idx], version_id, include_purged);
    
    if (!row || row->IsDeleted()) {
      return type::ValueFactory::GetNullValueByType(type::TypeId::INTEGER);
    }
    
    return row->GetValue(col_idx);
  }
};

// Result row can be either a pointer to an existing Row (zero-copy)
// or a vector of Values (for JOIN results)
struct ResultRow {
  const storage::Row* row_ptr = nullptr;  // For zero-copy scan results
  std::vector<type::Value> values;         // For JOIN/aggregate results
  
  bool IsRowPointer() const { return row_ptr != nullptr; }
  
  // Get value by index
  const type::Value& GetValue(size_t idx) const {
    if (row_ptr) {
      return row_ptr->GetValue(idx);
    } else {
      return values[idx];
    }
  }
  
  size_t Size() const {
    return row_ptr ? row_ptr->GetSchema()->GetColumnCount() : values.size();
  }
  
  // Factory methods
  static ResultRow FromRowPointer(const storage::Row* row) {
    ResultRow result;
    result.row_ptr = row;
    return result;
  }
  
  static ResultRow FromValues(std::vector<type::Value> vals) {
    ResultRow result;
    result.values = std::move(vals);
    return result;
  }
};

struct ExecutionResult {
  Status status;
  size_t rows_affected = 0;
  
  // For SELECT queries - can be either row pointers or value vectors
  std::vector<ResultRow> result_rows;
  std::vector<std::string> column_names;
  
  // Schema information (optional, for row pointer results)
  const catalog::TableSchema* schema = nullptr;
  
  // Version ID for join result materialization
  VersionId version_id = VersionId(UINT64_MAX, 0);
  
  // Whether to include purged versions when looking up rows
  bool include_purged = false;
  
  // New: For join results (zero-copy with row ID mappings)
  bool is_join_result = false;
  std::vector<JoinTuple> join_tuples;
  std::shared_ptr<JoinMetadata> join_metadata;
  
  // For backward compatibility - materialize all rows to value vectors
  std::vector<std::vector<type::Value>> GetRows() const {
    // If this is a join result, we need to materialize from row IDs
    if (is_join_result && join_metadata) {
      return MaterializeJoinResult();
    }
    
    // Otherwise, materialize from ResultRow objects
    // For row-pointer based results, we need to project only the requested columns
    std::vector<std::vector<type::Value>> rows;
    for (const auto& result_row : result_rows) {
      std::vector<type::Value> row;
      
      // If this is a row pointer result with a schema, we need to project columns
      if (result_row.row_ptr && schema) {
        // Project only the columns in column_names
        for (const auto& col_name : column_names) {
          int col_idx = schema->GetColumnIndex(col_name);
          if (col_idx >= 0) {
            row.push_back(result_row.row_ptr->GetValue(col_idx).Copy());
          }
        }
      } else {
        // Value-based result - just copy all values
        for (size_t i = 0; i < result_row.Size(); ++i) {
          row.push_back(result_row.GetValue(i).Copy());
        }
      }
      rows.push_back(std::move(row));
    }
    return rows;
  }
  
  // Materialize join results when needed (e.g., for printing or aggregation)
  std::vector<std::vector<type::Value>> MaterializeJoinResult() const {
    std::vector<std::vector<type::Value>> materialized;
    
    if (!is_join_result || !join_metadata) {
      return materialized;
    }
    
    for (const auto& tuple : join_tuples) {
      std::vector<type::Value> row;
      
      // For each table in the join
      for (size_t table_idx = 0; table_idx < join_metadata->tables.size(); ++table_idx) {
        if (table_idx >= tuple.primary_keys.size() || tuple.primary_keys[table_idx].empty()) {
          // LEFT/RIGHT/FULL JOIN - this table has no match, add NULLs
          const auto& schema = join_metadata->schemas[table_idx];
          for (const auto& col : schema->GetColumns()) {
            // Skip columns with INVALID type
            if (col.type == type::TypeId::INVALID) {
              row.push_back(type::Value(type::TypeId::INTEGER, 0)); // Use placeholder
            } else {
              row.push_back(type::ValueFactory::GetNullValueByType(col.type));
            }
          }
          continue;
        }
        
        // Get the row from this table using primary key
        storage::Table* table = join_metadata->tables[table_idx];
        const storage::Row* row_ptr = table->LookupByKey(
            tuple.primary_keys[table_idx], version_id, this->include_purged);
        
        if (!row_ptr || row_ptr->IsDeleted()) {
          // Row not found or deleted - add NULLs
          const auto& schema = join_metadata->schemas[table_idx];
          for (const auto& col : schema->GetColumns()) {
            // Skip columns with INVALID type
            if (col.type == type::TypeId::INVALID) {
              row.push_back(type::Value(type::TypeId::INTEGER, 0)); // Use placeholder
            } else {
              row.push_back(type::ValueFactory::GetNullValueByType(col.type));
            }
          }
        } else {
          // Add all columns from this row
          const auto& schema = join_metadata->schemas[table_idx];
          for (size_t col_idx = 0; col_idx < schema->GetColumns().size(); ++col_idx) {
            row.push_back(row_ptr->GetValue(col_idx).Copy());
          }
        }
      }
      
      materialized.push_back(std::move(row));
    }
    
    return materialized;
  }
  
  const std::vector<std::string>& GetColumnNames() const {
    return column_names;
  }
  
  bool IsJoinResult() const { return is_join_result; }
  
  const std::vector<JoinTuple>& GetJoinTuples() const { return join_tuples; }
  
  const JoinMetadata* GetJoinMetadata() const { return join_metadata.get(); }
  
  // Factory methods
  static ExecutionResult Success(size_t rows_affected = 0) {
    ExecutionResult result;
    result.status = Status::OK();
    result.rows_affected = rows_affected;
    return result;
  }
  
  static ExecutionResult Error(Status status) {
    ExecutionResult result;
    result.status = std::move(status);
    result.rows_affected = 0;
    return result;
  }
  
  // For value-based results (JOINs, aggregates)
  static ExecutionResult SelectSuccess(
      std::vector<std::vector<type::Value>> rows,
      std::vector<std::string> columns) {
    ExecutionResult result;
    result.status = Status::OK();
    result.column_names = std::move(columns);
    result.rows_affected = rows.size();
    
    // Convert to ResultRow format
    for (auto& row : rows) {
      result.result_rows.push_back(ResultRow::FromValues(std::move(row)));
    }
    return result;
  }
  
  // For row-pointer based results (zero-copy scans)
  static ExecutionResult SelectSuccessFromRows(
      std::vector<const storage::Row*> rows,
      std::vector<std::string> columns,
      const catalog::TableSchema* schema) {
    ExecutionResult result;
    result.status = Status::OK();
    result.column_names = std::move(columns);
    result.schema = schema;
    result.rows_affected = rows.size();
    
    // Convert to ResultRow format
    for (const auto* row : rows) {
      result.result_rows.push_back(ResultRow::FromRowPointer(row));
    }
    return result;
  }
  
  // For join results with row ID mappings (zero-copy joins)
  static ExecutionResult SelectSuccessFromJoin(
      std::vector<JoinTuple> join_tuples,
      std::shared_ptr<JoinMetadata> join_metadata,
      std::vector<std::string> column_names,
      const VersionId& version_id,
      bool include_purged = false) {
    
    ExecutionResult result;
    result.status = Status::OK();
    result.join_tuples = std::move(join_tuples);
    result.join_metadata = std::move(join_metadata);
    result.column_names = std::move(column_names);
    result.version_id = version_id;
    result.include_purged = include_purged;
    result.is_join_result = true;
    result.rows_affected = result.join_tuples.size();
    return result;
  }
  
  bool IsSuccess() const { return status.IsOK(); }
  bool IsError() const { return status.IsError(); }
};

}  // namespace executor
}  // namespace sharddb
