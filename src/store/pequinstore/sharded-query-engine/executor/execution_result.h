#pragma once
#include <algorithm>
#include <cctype>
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
  std::vector<std::shared_ptr<const storage::Row>> rows; // Materialized rows to avoid race conditions
  
  JoinTuple() = default;
  explicit JoinTuple(std::vector<std::string> keys) : primary_keys(std::move(keys)), rows(keys.size(), nullptr) {}
  
  explicit JoinTuple(std::vector<std::string> keys, std::vector<std::shared_ptr<const storage::Row>> rs) 
    : primary_keys(std::move(keys)), rows(std::move(rs)) {}

  // For 2-way join
  JoinTuple(std::string left_key, std::string right_key) {
    primary_keys.push_back(std::move(left_key));
    primary_keys.push_back(std::move(right_key));
    rows.push_back(nullptr);
    rows.push_back(nullptr);
  }
  
  // For 2-way join with materialized rows
  JoinTuple(std::string left_key, std::string right_key, 
            std::shared_ptr<const storage::Row> left_row, 
            std::shared_ptr<const storage::Row> right_row) {
    primary_keys.push_back(std::move(left_key));
    primary_keys.push_back(std::move(right_key));
    rows.push_back(std::move(left_row));
    rows.push_back(std::move(right_row));
  }
  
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
    
    // First, try extracting directly from materialized tuple rows 
    if (table_idx < tuple.rows.size() && tuple.rows[table_idx]) {
        if (!tuple.rows[table_idx]->IsDeleted()) {
            return tuple.rows[table_idx]->GetValue(col_idx);
        } else {
            return type::ValueFactory::GetNullValueByType(type::TypeId::INTEGER);
        }
    }
    
    // Fallback to table lookup for lazy materialization
    Panic("Falling back to table lookup");
    auto row = tables[table_idx]->LookupByKey(
        tuple.primary_keys[table_idx], version_id, include_purged);
    
    if (!row || row->IsDeleted()) {
      return type::ValueFactory::GetNullValueByType(type::TypeId::INTEGER);
    }
    
    return row->GetValue(col_idx);
  }
};

// Result row can be either a pointer to an existing Row (zero-copy)
// or a vector of Values (for JOIN results).
// For row-pointer results the shared_ptr keeps the underlying Row alive
// even if another thread concurrently erases the version-store entry.
struct ResultRow {
  std::shared_ptr<const storage::Row> row_holder;  // Ownership (keeps Row alive)
  const storage::Row* row_ptr = nullptr;            // Fast raw access (always == row_holder.get() when set)
  std::vector<type::Value> values;                   // For JOIN/aggregate results
  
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
    return row_ptr ? row_ptr->GetColumnCount() : values.size();
  }

  // Get string representation of value by index
  std::string GetStringValue(size_t idx) const {
    if (row_ptr) {
      return row_ptr->GetStringValue(idx);
    } else {
      if (idx >= values.size()) return "out of bounds";
      return values[idx].ToString();
    }
  }

  // Factory methods
  static ResultRow FromRowPointer(std::shared_ptr<const storage::Row> row) {
    ResultRow result;
    result.row_ptr = row.get();
    result.row_holder = std::move(row);
    return result;
  }

  // Legacy factory from raw pointer — should only be used when lifetime is
  // otherwise guaranteed (e.g., within a version-chain walk callback where
  // the RowValue's shared_ptr is still alive on the stack).
  static ResultRow FromRawPointer(const storage::Row* row) {
    ResultRow result;
    result.row_ptr = row;
    return result;
  }
  
  static ResultRow FromValues(std::vector<type::Value> vals) {
    ResultRow result;
    result.values = std::move(vals);
    return result;
  }

  // Materialize this ResultRow into a vector<Value> (deep copy).
  // For write executors (UPDATE/DELETE) that need owned values.
  std::vector<type::Value> MaterializeValues() const {
    std::vector<type::Value> row;
    size_t n = Size();
    row.reserve(n);
    for (size_t i = 0; i < n; ++i) {
      row.push_back(GetValue(i).Copy());
    }
    return row;
  }

  // Materialize with column projection (only columns in column_names, using schema).
  std::vector<type::Value> MaterializeValues(
      const std::vector<std::string>& column_names,
      const catalog::TableSchema* schema) const {
    std::vector<type::Value> row;
    row.reserve(column_names.size());
    if (row_ptr && schema) {
      for (const auto& col_name : column_names) {
        int col_idx = schema->GetColumnIndex(col_name);
        if (col_idx >= 0) {
          row.push_back(row_ptr->GetValue(col_idx).Copy());
        }
      }
    } else {
      for (size_t i = 0; i < Size(); ++i) {
        row.push_back(GetValue(i).Copy());
      }
    }
    return row;
  }
};

// Tracks (table, primary_key) pairs for rows that contributed to the final
// result.  Used by the snapshot post-pass so that only transactions that
// produced rows actually in the query result are added to the snapshot.
struct SnapshotSourceRow {
  storage::Table* table;
  std::string primary_key;  // serialised PK as used by Table::WalkKeyVersions
};

struct ExecutionResult {
  Status status;
  size_t rows_affected = 0;
  
  // For SELECT queries - can be either row pointers or value vectors
  std::vector<ResultRow> result_rows;
  std::vector<std::string> column_names;
  std::vector<std::string> unqual_column_names; // Without table. prefix

  // Source rows that contributed to this result (for deferred snapshot).
  // Populated by scan/join executors; propagated through aggregate/orderby/limit.
  std::vector<SnapshotSourceRow> snapshot_source_rows;
  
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
  
  // Build mapping from projected column index → physical column index.
  // For value-based ResultRows, projected == physical.
  // For row_ptr ResultRows with a schema, we need to resolve via column_names.
  std::vector<int> BuildProjectionMap() const {
    std::vector<int> map;
    map.reserve(column_names.size());

    auto to_lower = [](const std::string &in) {
      std::string out = in;
      std::transform(out.begin(), out.end(), out.begin(),
                     [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
      return out;
    };
    auto strip_qualifier = [](const std::string &in) {
      size_t dot = in.rfind('.');
      if (dot != std::string::npos && dot + 1 < in.size()) {
        return in.substr(dot + 1);
      }
      return in;
    };

    if (schema) {
      const auto &schema_cols = schema->GetColumns();
      for (size_t i = 0; i < column_names.size(); ++i) {
        const std::string &col_name = column_names[i];

        int phys = schema->GetColumnIndex(col_name);

        if (phys < 0 && i < unqual_column_names.size()) {
          phys = schema->GetColumnIndex(unqual_column_names[i]);
        }

        if (phys < 0) {
          const std::string stripped = strip_qualifier(col_name);
          if (stripped != col_name) {
            phys = schema->GetColumnIndex(stripped);
          }
        }

        if (phys < 0) {
          const std::string target_lc = to_lower(strip_qualifier(
              (i < unqual_column_names.size()) ? unqual_column_names[i] : col_name));
          for (size_t c = 0; c < schema_cols.size(); ++c) {
            if (to_lower(schema_cols[c].name) == target_lc) {
              phys = static_cast<int>(c);
              break;
            }
          }
        }

        map.push_back(phys);
      }
    } else {
      for (size_t i = 0; i < column_names.size(); ++i) {
        map.push_back(static_cast<int>(i));
      }
    }
    return map;
  }

  // Get projected value from a ResultRow.
  // projected_idx is relative to column_names; for row_ptr results with a
  // schema the physical column may differ.
  const type::Value& GetProjectedValue(const ResultRow& row, size_t projected_idx) const {
    if (row.row_ptr && schema) {
      int phys = schema->GetColumnIndex(column_names[projected_idx]);
      if (phys < 0) {
        static const type::Value kNullVarchar =
            type::ValueFactory::GetNullValueByType(type::TypeId::VARCHAR);
        return kNullVarchar;
      }
      return row.row_ptr->GetValue(phys);
    }
    return row.GetValue(projected_idx);
  }

  // Same, but using a pre-built projection map (avoids repeated name lookups).
  const type::Value& GetProjectedValue(const ResultRow& row, size_t projected_idx,
                                       const std::vector<int>& proj_map) const {
    if (row.row_ptr && schema) {
      if (projected_idx >= proj_map.size() || proj_map[projected_idx] < 0) {
        static const type::Value kNullVarchar =
            type::ValueFactory::GetNullValueByType(type::TypeId::VARCHAR);
        return kNullVarchar;
      }
      return row.row_ptr->GetValue(proj_map[projected_idx]);
    }
    return row.GetValue(projected_idx);
  }
  
  // For backward compatibility - materialize all rows to value vectors.
  // Prefer iterating result_rows directly with GetValue() for read-only access.
  std::vector<std::vector<type::Value>> GetRows() const {
    // If this is a join result, we need to materialize from row IDs
    if (is_join_result && join_metadata) {
      return MaterializeJoinResult();
    }
    
    // Materialize from ResultRow objects using the per-row helper
    std::vector<std::vector<type::Value>> rows;
    rows.reserve(result_rows.size());
    for (const auto& result_row : result_rows) {
      rows.push_back(result_row.MaterializeValues(column_names, schema));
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

      std::vector<std::shared_ptr<const storage::Row>> tuple_rows(join_metadata->tables.size());
      for (size_t table_idx = 0; table_idx < join_metadata->tables.size(); ++table_idx) {
        if (table_idx >= tuple.primary_keys.size() || tuple.primary_keys[table_idx].empty()) {
          continue;
        }
        
        if (table_idx < tuple.rows.size() && tuple.rows[table_idx] != nullptr) {
            tuple_rows[table_idx] = tuple.rows[table_idx];
            continue;
        }
        
        storage::Table* table = join_metadata->tables[table_idx];
        Panic("Table lookup in materialize join result");
        tuple_rows[table_idx] = table->LookupByKey(
            tuple.primary_keys[table_idx], version_id, this->include_purged);
      }

      row.reserve(column_names.size());
      for (size_t i = 0; i < column_names.size(); ++i) {
        auto map_it = join_metadata->column_map.find(column_names[i]);
        if (map_it == join_metadata->column_map.end() && i < unqual_column_names.size()) {
          map_it = join_metadata->column_map.find(unqual_column_names[i]);
        }

        if (map_it == join_metadata->column_map.end()) {
          row.push_back(type::ValueFactory::GetNullValueByType(type::TypeId::INTEGER));
          continue;
        }

        const size_t table_idx = map_it->second.first;
        const size_t col_idx = map_it->second.second;
        const auto& schema = join_metadata->schemas[table_idx];
        const auto& cols = schema->GetColumns();
        type::TypeId col_type = type::TypeId::INTEGER;
        if (col_idx < cols.size() && cols[col_idx].type != type::TypeId::INVALID) {
          col_type = cols[col_idx].type;
        }

        const storage::Row* row_ptr = tuple_rows[table_idx].get();
        if (!row_ptr || row_ptr->IsDeleted()) {
          row.push_back(type::ValueFactory::GetNullValueByType(col_type));
        } else {
          row.push_back(row_ptr->GetValue(col_idx).Copy());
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
    result.unqual_column_names = result.column_names; // Copy for unqual names as default
    result.rows_affected = rows.size();
    
    // Convert to ResultRow format
    for (auto& row : rows) {
      result.result_rows.push_back(ResultRow::FromValues(std::move(row)));
    }
    return result;
  }
  
  // For row-pointer based results (zero-copy scans).
  // Takes shared_ptr to keep rows alive across concurrent version-store mutations.
  static ExecutionResult SelectSuccessFromRows(
      std::vector<std::shared_ptr<const storage::Row>> rows,
      std::vector<std::string> columns,
      const catalog::TableSchema* schema) {
    ExecutionResult result;
    result.status = Status::OK();
    result.column_names = std::move(columns);
    result.unqual_column_names = result.column_names; // Copy for unqual names as default
    result.schema = schema;
    result.rows_affected = rows.size();
    
    // Convert to ResultRow format
    for (auto& row : rows) {
      result.result_rows.push_back(ResultRow::FromRowPointer(std::move(row)));
    }
    return result;
  }
  
  // For join results with row ID mappings (zero-copy joins)
  static ExecutionResult SelectSuccessFromJoin(
      std::vector<JoinTuple> join_tuples,
      std::shared_ptr<JoinMetadata> join_metadata,
      std::vector<std::string> column_names,
      std::vector<std::string> unqual_column_names,
      const VersionId& version_id,
      bool include_purged = false) {
    
    ExecutionResult result;
    result.status = Status::OK();
    result.join_tuples = std::move(join_tuples);
    result.join_metadata = std::move(join_metadata);
    result.column_names = std::move(column_names);
    result.unqual_column_names = std::move(unqual_column_names);
    result.version_id = version_id;
    result.include_purged = include_purged;
    result.is_join_result = true;
    result.rows_affected = result.join_tuples.size();
    return result;
  }
  
  // Backwards compatible definition for old caller
  static ExecutionResult SelectSuccessFromJoin(
      std::vector<JoinTuple> join_tuples,
      std::shared_ptr<JoinMetadata> join_metadata,
      std::vector<std::string> column_names,
      const VersionId& version_id,
      bool include_purged = false) {
      std::vector<std::string> unqual(column_names);
      return SelectSuccessFromJoin(std::move(join_tuples), std::move(join_metadata), std::move(column_names), std::move(unqual), version_id, include_purged);
  }

  bool IsSuccess() const { return status.IsOK(); }
  bool IsError() const { return status.IsError(); }
};

}  // namespace executor
}  // namespace sharddb
