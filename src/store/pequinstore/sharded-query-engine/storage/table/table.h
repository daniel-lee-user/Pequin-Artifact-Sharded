#pragma once
#include <string>
#include <memory>
#include <unordered_map>
#include <shared_mutex>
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

  // Insert method takes the serialized key directly to avoid redundant key computation
  // 
  // Thread-Safety Strategy:
  // - Normal inserts/updates: NO LOCK (version store handles concurrency via TBB + set semantics)
  // - Purge operations: EXCLUSIVE lock (must atomically mark + insert)
  // - Read operations: SHARED lock (prevents reading during purge)
  //
  // Why no lock for normal inserts:
  // 1. TBB concurrent_map provides thread-safe access to version sets
  // 2. std::set::insert() is idempotent - duplicate inserts are ignored
  // 3. No deadlock risk - inserts don't wait for each other
  // 4. Much better performance - inserts can proceed in parallel
  //
  // Duplicate version handling:
  // If two threads insert the same (key, timestamp), the version store will only
  // keep one. Both threads get valid row pointers for their callers.
  Row* Insert(const std::string& key, std::vector<type::Value>&& values, VersionId vid, 
              bool committed = true, bool is_purge = false, bool is_deleted = false) {
    // PURGE OPERATION: Mark existing row as purged (NO new row creation)
    if (is_purge) {
      // Get or create the read-write lock for this key
      typename tbb::concurrent_hash_map<std::string, std::shared_mutex>::accessor acc;
      rw_locks_.insert(acc, key);
      
      // Acquire EXCLUSIVE (write) lock - blocks all readers and writers
      std::unique_lock<std::shared_mutex> write_lock(acc->second);
      
      // Find the EXISTING version to purge at this exact timestamp
      std::pair<Timestamp, RowValue> existing;
      if (!version_store_->get(key, vid, existing)) {
        throw std::runtime_error("Cannot purge non-existent row");
      }
      
      // Check if it's already purged
      if (existing.second.row_ptr->IsPurged()) {
        throw std::runtime_error("Cannot purge already-purged version");
      }
      
      // Only allow purging uncommitted (prepared) versions
      if (existing.second.row_ptr->IsCommitted()) {
        throw std::runtime_error("Cannot purge committed version");
      }

      // SAFETY: Verify we're purging the EXACT version intended
      if (vid != existing.first) {
        throw std::runtime_error("Cannot purge: version mismatch (must purge exact version)");
      }
      
      // CRITICAL: Mark the EXISTING row as purged (modify in place)
      // This ensures ALL references to this row (including those held by other threads)
      // will see it as purged. We don't create a new row - we mark the existing one.
      existing.second.row_ptr->MarkPurged();
      
      // Re-insert the SAME RowValue (with the now-purged row) at the same timestamp
      // put() will replace the old entry with this updated one atomically
      // This ensures the version store entry is refreshed (important for concurrency)
      key_index_.insert(key);
      version_store_->put(key, existing.second, vid);
      
      // Return pointer to the existing (now purged) row
      // Lock is released automatically when write_lock goes out of scope
      return existing.second.row_ptr.get();
    }
    
    // NORMAL INSERT: Create new row
    auto row_ptr = std::make_shared<Row>(schema_.get(), std::move(values), committed, is_deleted, is_purge);

    // NORMAL INSERT/UPDATE: No lock needed for most cases
    // The version store (TBB concurrent structures + std::set) handles concurrent inserts:
    //   - put() now replaces old values at the same timestamp
    //   - TBB concurrent_map provides thread-safe access to the version sets
    //   - If two threads try to insert same (key, timestamp), the last one wins
    //
    // This behavior is correct for:
    //   - Abort operations: Overwrite uncommitted version with new state
    //   - Purge operations: Replace old row with purged marker
    //   - Normal retries: Update with latest data
    
    key_index_.insert(key);
    RowValue row_val(row_ptr);
    version_store_->put(key, row_val, vid);
    
    // The put succeeded. Return our row pointer.
    return row_ptr.get();
  }


  // REMOVED: FindRowVersion() - dead code from row-index-based storage
  // The key-value store uses LookupByKey() instead
  
  // LookupByKey with read lock protection
  // Acquires SHARED lock to prevent reading during purge operations
  // Skips purged versions, walking backwards until finding a valid version
  // IMPORTANT: 
  // - Non-purged DELETED versions = "row doesn't exist" (return nullptr immediately)
  // - Purged DELETED versions = "delete was undone" (skip to previous version)
  const Row* LookupByKey(const std::string& key, const VersionId& vid, bool include_purged = false) const {
    // Get or create the read-write lock for this key (mutable allows modification in const method)
    typename tbb::concurrent_hash_map<std::string, std::shared_mutex>::accessor acc;
    rw_locks_.insert(acc, key);
    
    // Acquire SHARED (read) lock - allows multiple readers
    std::shared_lock<std::shared_mutex> read_lock(acc->second);
    
    std::pair<Timestamp, RowValue> result;
    if (!version_store_->get(key, vid, result)) {
      return nullptr;  // No version found
    }
    
  // Walk backwards through PURGED versions until we find a non-purged one
    Timestamp current_ts = result.first;
    while (true) {
      const Row* row = result.second.row_ptr.get();
      
      if (!row) {
        return nullptr;  // Null row pointer
      }
      
      // Check if this version is purged
      if (row->IsPurged()) {
        // If caller requested purged versions, return this purged version
        if (include_purged) {
          return row;
        }

        // Otherwise skip to previous version
        std::pair<Timestamp, RowValue> prev_result;
        if (!version_store_->getPreceedingCommit(key, current_ts, prev_result)) {
          return nullptr;  // No more previous versions
        }

        // Move to the previous version and continue checking
        result = prev_result;
        current_ts = prev_result.first;
        continue;
      }
      
      // This version is NOT purged
      // If it's a delete and we're in purge mode, return it so we can attempt to purge it
      if (row->IsDeleted() && !include_purged) {
        return nullptr;  // Non-purged delete means "row doesn't exist"
      }
      
      // Found a valid, non-purged, non-deleted version
      return row;
    }
  }
  size_t GetRowCount() const { 
    return version_store_->KVStore_size(); 
  }
  
  // Iterate over all keys and fetch visible versions
  // Reuses LookupByKey logic to handle purged/deleted versions correctly
  template <typename Fn>
  void ForEachRow(const VersionId& vid, Fn&& fn, bool include_purged = false) const {
    // Iterate over all keys in the key_index_
    for (const auto& key : key_index_) {
      // Reuse LookupByKey which already handles walking back through purged/deleted versions
      const Row* row = LookupByKey(key, vid, include_purged);
      if (row) {
        fn(key, row);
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
  
  // Per-key read-write locks for thread-safe purge operations
  // - Reads acquire SHARED lock (multiple readers allowed)
  // - Purges acquire EXCLUSIVE lock (blocks all readers/writers)
  // - Regular MVCC inserts/updates don't need locks
  mutable tbb::concurrent_hash_map<std::string, std::shared_mutex> rw_locks_;
};

}  // namespace storage
}  // namespace sharddb
