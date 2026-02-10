#pragma once
#include <string>
#include <memory>
#include <unordered_map>
#include "tbb/concurrent_hash_map.h"
#include "tbb/concurrent_set.h"
#include "tbb/concurrent_vector.h"
#include "../../catalog/table_schema.h"
#include "row.h"
#include "row_key_utils.h"
#include "../../../../common/backend/versionstore_safe_ordered.h"

namespace sharddb {
namespace storage {

// Wrapper for Row to make it copyable for VersionedKVStore
struct RowValue {
  std::shared_ptr<Row> row_ptr;
  
  RowValue() = default;
  RowValue(std::shared_ptr<Row> ptr) : row_ptr(std::move(ptr)) {}
  
  // Copy constructor
  RowValue(const RowValue& other) : row_ptr(other.row_ptr) {}
  
  // Copy assignment
  RowValue& operator=(const RowValue& other) {
    if (this != &other) {
      row_ptr = other.row_ptr;
    }
    return *this;
  }
  
  // Move constructor
  RowValue(RowValue&& other) noexcept : row_ptr(std::move(other.row_ptr)) {}
  
  // Move assignment
  RowValue& operator=(RowValue&& other) noexcept {
    if (this != &other) {
      row_ptr = std::move(other.row_ptr);
    }
    return *this;
  }
};

class Table {
 public:
  Table(std::string name,
        std::shared_ptr<catalog::TableSchema> schema,
        std::vector<uint32_t> primary_key_cols)
      : name_(std::move(name)),
        schema_(std::move(schema)),
        primary_key_cols_(std::move(primary_key_cols)),
        version_store_(std::make_unique<VersionedKVStore<Timestamp, RowValue>>()) {}

  // Insert method takes rvalue reference to avoid copying values
  Row* Insert(std::vector<type::Value>&& values, VersionId vid, bool committed = true, bool is_purge = false, bool is_deleted = false) {
    auto row_ptr = std::make_shared<Row>(schema_.get(), std::move(values), committed, is_deleted);
    std::string key = SerializeKey(*row_ptr, schema_.get(), primary_key_cols_);

    // Check if key exists
    std::pair<Timestamp, RowValue> existing;
    if (version_store_->get(key, vid, existing)) {
      // Key exists - check if it's deleted
      if (existing.second.row_ptr && existing.second.row_ptr->IsDeleted()) {
        if (is_purge) {
          // Only allow purging if the deleted row was not committed
          if (existing.second.row_ptr->IsCommitted()) {
            throw std::runtime_error("Cannot purge committed delete");
          }
          // Allow the purge by adding the new version
        } else {
          throw std::runtime_error("Cannot update deleted row");
        }
      }
    } else if (is_purge) {
      // Cannot purge a non-existent row
      throw std::runtime_error("Cannot purge non-existent row");
    }

    // Add key to index for iteration
    key_index_.insert(key);
    
    // Insert the new version
    RowValue row_val(row_ptr);
    version_store_->put(key, row_val, vid);
        
    return row_ptr.get();
  }

  // Alias for compatibility - also takes rvalue reference
  Row* InsertRow(std::vector<type::Value>&& values, VersionId vid, bool committed = true, bool is_purge = false, bool is_deleted = false) {
    return Insert(std::move(values), vid, committed, is_purge, is_deleted);
  }

  // REMOVED: FindRowVersion() - dead code from row-index-based storage
  // The key-value store uses LookupByKey() instead
  
  const Row* LookupByKey(const std::string& key, const VersionId& vid) const {
    std::pair<Timestamp, RowValue> result;
    if (version_store_->get(key, vid, result)) {
      return result.second.row_ptr.get();
    }
    return nullptr;
  }

  void DeleteByKey(const std::string& key, VersionId vid) {
    auto row = std::make_shared<Row>(schema_.get(), true);
    RowValue row_val(row);
    version_store_->put(key, row_val, vid);
  }

  // Access to the version store for sequential scans
  VersionedKVStore<Timestamp, RowValue>* GetVersionStore() const { 
    return version_store_.get(); 
  }
  
  size_t GetRowCount() const { 
    return version_store_->KVStore_size(); 
  }
  
  // Iterate over all keys and fetch visible versions
  template <typename Fn>
  void ForEachRow(const VersionId& vid, Fn&& fn) const {
    // Iterate over all keys in the key_index_
    for (const auto& key : key_index_) {
      std::pair<Timestamp, RowValue> result;
      // Try to get the version visible at this timestamp
      if (version_store_->get(key, vid, result)) {
        const Row* row = result.second.row_ptr.get();
        // Only include non-deleted rows
        if (row && !row->IsDeleted()) {
          fn(key, row);
        }
      }
    }
  }

 private:
  std::string name_;
  std::shared_ptr<catalog::TableSchema> schema_;
  std::vector<uint32_t> primary_key_cols_;
  std::unique_ptr<VersionedKVStore<Timestamp, RowValue>> version_store_;
  
  // Track all keys for iteration (since VersionedKVStore doesn't expose iterators)
  tbb::concurrent_set<std::string> key_index_;
};

}  // namespace storage
}  // namespace sharddb
