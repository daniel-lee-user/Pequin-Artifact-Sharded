#pragma once
#include <memory>
#include <string>
#include <map>
#include "../storage/table/table.h"
#include "../common/internal_types.h"
#include "../index/ordered_map_index.h"
#include "tbb/concurrent_map.h"
#include "table_schema.h"

namespace sharddb {
namespace catalog {

class TableEntry {
 public:
  TableEntry(std::string name, std::shared_ptr<TableSchema> schema, std::unique_ptr<storage::Table> table)
      : name_(std::move(name)),
        schema_(std::move(schema)),
        table_(std::move(table)) {
    // Extract primary key columns from schema
    const auto& columns = schema_->GetColumns();
    for (size_t i = 0; i < columns.size(); ++i) {
      if (columns[i].is_primary_key) {
        primary_key_cols_.push_back(static_cast<uint32_t>(i));
      }
    }
  }

  // --- Accessors ---
  const std::string& GetName() const { return name_; }
  const TableSchema* GetSchema() const { return schema_.get(); }
  storage::Table* GetTable() const { return table_.get(); }
  const std::vector<uint32_t>& GetPrimaryKeyColumns() const { return primary_key_cols_; }

  // --- Index operations ---
  bool CreateIndex(const std::string& index_name, const std::vector<uint32_t>& columns, const VersionId& current_version);
  bool DropIndex(const std::string& index_name);
  index::OrderedMapIndex* GetIndex(const std::string& index_name);
  const std::map<std::string, std::unique_ptr<index::OrderedMapIndex>>& GetAllIndexes() const {
    return indexes_;
  }
  
  // Find best index for a given predicate
  index::OrderedMapIndex* SelectBestIndex(const std::vector<uint32_t>& filter_columns);

  // --- DML operations (forwarded to Table) ---
  // Takes values by rvalue reference to avoid unnecessary copies
  storage::Row* InsertRow(std::vector<type::Value>&& values, const VersionId& vid, 
                          bool committed = true, bool is_purge = false, bool is_deleted = false,
                          const std::string& txn_digest = "", bool force_materialized = false,
                          std::shared_ptr<const pequinstore::proto::CommittedProof> commit_proof = nullptr);
  
  // REMOVED: GetRowVersion() - dead code from row-index-based storage
  // Use LookupByKey() on the table directly instead

  std::string ToString() const;

 private:
  std::string name_;
  std::shared_ptr<TableSchema> schema_;
  std::unique_ptr<storage::Table> table_;
  std::vector<uint32_t> primary_key_cols_;
  
  // Secondary indexes: map from index name to a concurrent map
  // The concurrent map uses composite key: "secondary_key|primary_key" -> VersionedValue pointer
  std::map<std::string, std::unique_ptr<index::OrderedMapIndex>> indexes_;
};

}  // namespace catalog
}  // namespace sharddb
