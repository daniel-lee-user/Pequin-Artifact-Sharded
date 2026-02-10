#pragma once
#include <string>
#include <memory>
#include <tbb/concurrent_hash_map.h>
#include "table_entry.h"
#include "../catalog/table_schema.h"

namespace sharddb {
namespace catalog {

class Catalog {
 public:
  Catalog() = default;

  TableEntry* GetTable(const std::string& name) {
    typename TableMap::const_accessor acc;
    if (tables_.find(acc, name)) {
      return acc->second.get();
    }
    return nullptr;
  }

  TableEntry* CreateTable(const std::string& name, const TableSchema& schema) {
    // Ensure table doesn't already exist
    typename TableMap::accessor acc;
    if (tables_.insert(acc, name)) {
      auto schema_ptr = std::make_shared<TableSchema>(schema);
      
      // Extract primary key columns from schema
      std::vector<uint32_t> primary_key_cols;
      const auto& columns = schema.GetColumns();
      for (size_t i = 0; i < columns.size(); ++i) {
        if (columns[i].is_primary_key) {
          primary_key_cols.push_back(static_cast<uint32_t>(i));
        }
      }
      
      auto table = std::make_unique<storage::Table>(
          name, schema_ptr, primary_key_cols);
      auto entry = std::make_unique<TableEntry>(name, schema_ptr, std::move(table));
      acc->second = std::move(entry);
      return acc->second.get();
    }
    // Already exists
    return nullptr;
  }

  bool DropTable(const std::string& name) {
    return tables_.erase(name);
  }

  size_t TableCount() const { return tables_.size(); }

 private:
  using TableMap = tbb::concurrent_hash_map<std::string, std::unique_ptr<TableEntry>>;
  TableMap tables_;
  std::atomic<uint64_t> next_table_id_{1};
};

}  // namespace catalog
}  // namespace sharddb
