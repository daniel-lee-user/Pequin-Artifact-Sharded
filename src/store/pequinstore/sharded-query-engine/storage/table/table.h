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

  // Insert method takes the serialized key directly to avoid redundant key computation
  // 
  // Thread-Safety Strategy (LOCK-FREE):
  // - All operations rely on the version store's TBB concurrent_hash_map for per-bucket locking
  // - Row::purged_ is std::atomic<bool> (acquire/release) for safe concurrent reads
  // - Purge is a monotonic false→true flag flip; stale reads are semantically correct
  //   (reader arrived before the purge logically took effect)
  // - No explicit per-key locks needed for any path (insert, read, purge)
  Row* Insert(const std::string& key, std::vector<type::Value>&& values, VersionId vid, 
              bool committed = true, bool is_purge = false, bool is_deleted = false,
              const std::string& txn_digest = "", bool force_materialized = false,
              std::shared_ptr<const pequinstore::proto::CommittedProof> commit_proof = nullptr) {
    // PURGE OPERATION: Mark existing row as purged (NO new row creation)
    if (is_purge) {
      // Find the EXISTING version to purge at this exact timestamp
      // std::pair<Timestamp, RowValue> existing;
      // if (!version_store_->get(key, vid, existing)) {
      //   throw std::runtime_error("Cannot purge non-existent row");
      // }
      
      // Check if it's already purged (atomic load)
      // if (existing.second.row_ptr->IsPurged()) {
      //   throw std::runtime_error("Cannot purge already-purged version");
      // }      

      // SAFETY: Verify we're purging the EXACT version intended
      // if (vid != existing.first) {
      //   throw std::runtime_error("Cannot purge: version mismatch (must purge exact version)");
      // }

      // Only allow purging uncommitted (prepared) versions
      // if (existing.second.row_ptr->IsCommitted()) {
      //   throw std::runtime_error("Cannot purge committed version");
      // }
      
      // // CRITICAL: Mark the EXISTING row as purged (atomic store).
      // // This is a monotonic false→true flip. All concurrent readers that
      // // hold a pointer to this row will see purged_==true after this point
      // // (acquire/release ordering on std::atomic<bool>).
      // // No lock needed: the version store's TBB accessor already serializes
      // // the get+put, and the atomic flag ensures visibility.
      // existing.second.row_ptr->MarkPurged();
      
      // // Re-insert the SAME RowValue (with the now-purged row) at the same timestamp
      // // put() will replace the old entry with this updated one atomically
      // key_index_.insert(key);
      // version_store_->put(key, existing.second, vid); // set replace to true 
      
      // // Return pointer to the existing (now purged) row
      // return existing.second.row_ptr.get();
    }
    
    // NORMAL INSERT: Create new row with transaction metadata
    auto row_ptr = std::make_shared<Row>(std::move(values), vid, committed, 
                                         is_deleted, is_purge, txn_digest, force_materialized);
    // row_ptr->SetVersionTimestamp(vid);  // Record the actual write timestamp
    if (commit_proof) {
      row_ptr->SetCommitProof(std::move(commit_proof));
    }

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
  
  // LookupByKey: find the latest visible (non-purged) version at or before vid.
  // Thread-safe without explicit locking because:
  //   - The version store uses TBB concurrent_hash_map (internally locked per-bucket)
  //   - purged_ is std::atomic<bool> with acquire/release ordering
  //   - RowValue holds shared_ptr<Row>, so row lifetime is safe
  //   - Purge is a monotonic false→true flip; seeing stale false is harmless
  //     (reader arrived before the purge logically took effect)
  //
  // Returns a shared_ptr to keep the Row alive even if another thread erases
  // the version-store entry concurrently.  Callers MUST hold onto the
  // shared_ptr for as long as they access the Row.
  //
  // Skips purged versions, walking backwards until finding a valid version.
  // Non-purged DELETED versions = "row doesn't exist" (return nullptr immediately)
  // Purged DELETED versions = "delete was undone" (skip to previous version)
  std::shared_ptr<const Row> LookupByKey(const std::string& key, const VersionId& vid, bool include_purged = false) const {
    UW_ASSERT(!include_purged);
    std::pair<Timestamp, RowValue> result;
    if (!version_store_->get(key, vid, result)) {
      return nullptr;  // No version found
    }
    
  // Walk backwards through PURGED versions until we find a non-purged one
    Timestamp current_ts = result.first;
    while (true) {
      if (!result.second.row_ptr) {
        return nullptr;  // Null row pointer
      }
      
      // Check if this version is purged
      if (result.second.row_ptr->IsPurged()) {
        // If caller requested purged versions, return this purged version
        if (include_purged) {
          return result.second.row_ptr;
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
      if (result.second.row_ptr->IsDeleted() && !include_purged) {
        return nullptr;  // Non-purged delete means "row doesn't exist"
      }
      
      // Found a valid, non-purged, non-deleted version
      UW_ASSERT(current_ts == result.second.row_ptr->GetVersionTimestamp());
      return result.second.row_ptr;
    }
  }
  size_t GetRowCount() const { 
    return version_store_->KVStore_size(); 
  }

  // PointReadByKey: for proto::Write point reads.
  // Returns up to 2 non-purged versions for a key (committed + prepared).
  // Walks backwards from the latest version ≤ vid, skipping purged versions,
  // and collects one committed and/or one prepared version.
  // Unlike LookupByKey, this does NOT skip deleted rows — deleted versions
  // are returned so the caller can produce "empty" protobuf values.
  // Returns the number of rows added to `out` (0, 1, or 2).
  // Convention (matching Peloton): if 2 rows, out[0] = prepared, out[1] = committed.
  // Returns shared_ptr to keep rows alive across concurrent version-store mutations.
  int PointReadByKey(const std::string& key, const VersionId& vid,
                     std::vector<std::shared_ptr<const Row>>& out) const {
    std::pair<Timestamp, RowValue> result;
    if (!version_store_->get(key, vid, result)) {
      return 0;  // No version at all
    }

    std::shared_ptr<const Row> committed_row;
    std::shared_ptr<const Row> prepared_row;
    Timestamp current_ts = result.first;

    // Walk backwards through versions to find committed + prepared
    while (true) {
      if (!result.second.row_ptr) break;

      if (result.second.row_ptr->IsPurged()) {
        // Skip purged versions — walk backwards
        std::pair<Timestamp, RowValue> prev;
        if (!version_store_->getPreceedingCommit(key, current_ts, prev)) break;
        result = prev;
        current_ts = prev.first;
        continue;
      }

      // Non-purged version found
      if (result.second.row_ptr->IsCommitted()) {
        if (!committed_row) {
          committed_row = result.second.row_ptr;
        }
        // Once we find the committed version we're done — anything older is
        // superseded.
        break;
      } else {
        // Prepared version
        if (!prepared_row) {
          prepared_row = result.second.row_ptr;
        }
        // Keep walking to find the committed version behind it
        std::pair<Timestamp, RowValue> prev;
        if (!version_store_->getPreceedingCommit(key, current_ts, prev)) break;
        result = prev;
        current_ts = prev.first;
        continue;
      }
    }

    // Pack into out: if both exist, prepared first then committed (Peloton convention)
    if (prepared_row && committed_row) {
      out.push_back(std::move(prepared_row));
      out.push_back(std::move(committed_row));
      return 2;
    } else if (committed_row) {
      out.push_back(std::move(committed_row));
      return 1;
    } else if (prepared_row) {
      out.push_back(std::move(prepared_row));
      return 1;
    }
    return 0;
  }
  
  // Iterate over all keys and fetch visible versions
  // Passes shared_ptr to callback to keep rows alive across concurrent mutations.
  // fn signature: void fn(const string& key, std::shared_ptr<const Row> row)
  template <typename Fn>
  void ForEachRow(const VersionId& vid, Fn&& fn, bool include_purged = false) const {
    // Iterate over all keys in the key_index_
    for (const auto& key : key_index_) {
      // Reuse LookupByKey which already handles walking back through purged/deleted versions
      auto row = LookupByKey(key, vid, include_purged);
      if (row) {
        fn(key, row);
      }
    }
  }

  // Walk the version chain for each key, calling fn for each non-purged,
  // non-force-materialized version until fn returns true (done) or the chain
  // is exhausted.  This is used by FindSnapshot to discover committed and
  // prepared versions without a full read.
  //
  // fn signature: bool fn(const std::string& key, std::shared_ptr<const Row> row, bool is_first)
  //   Returns true when the caller is done with this key.
  template <typename Fn>
  void ForEachKeyVersions(const VersionId& vid, Fn&& fn) const {
    for (const auto& key : key_index_) {
      std::pair<Timestamp, RowValue> result;
      if (!version_store_->get(key, vid, result)) {
        continue;  // No version at or before vid
      }

      Timestamp current_ts = result.first;
      bool is_first = true;

      while (true) {
        if (!result.second.row_ptr) break;

        // Skip purged versions
        if (result.second.row_ptr->IsPurged()) {
          std::pair<Timestamp, RowValue> prev;
          if (!version_store_->getPreceedingCommit(key, current_ts, prev)) break;
          result = prev;
          current_ts = prev.first;
          continue;
        }

        // Call the visitor; if it returns true, we're done with this key
        bool done = fn(key, result.second.row_ptr, is_first);
        is_first = false;

        if (done) break;

        // Move to previous version
        std::pair<Timestamp, RowValue> prev;
        if (!version_store_->getPreceedingCommit(key, current_ts, prev)) break;
        result = prev;
        current_ts = prev.first;
      }
      UW_ASSERT(current_ts == result.second.row_ptr->GetVersionTimestamp());
    }
  }

  // Walk the version chain for a single key, calling fn for each non-purged
  // version until fn returns true (done) or the chain is exhausted.
  // Used by index scan's FindSnapshot to walk versions for specific keys.
  //
  // fn signature: bool fn(std::shared_ptr<const Row> row, bool is_first)
  //   Returns true when the caller is done with this key.
  template <typename Fn>
  void WalkKeyVersions(const std::string& key, const VersionId& vid, Fn&& fn) const {
    std::pair<Timestamp, RowValue> result;
    if (!version_store_->get(key, vid, result)) {
      return;  // No version at or before vid
    }

    Timestamp current_ts = result.first;
    bool is_first = true;

    while (true) {
      if (!result.second.row_ptr) break;

      if (result.second.row_ptr->IsPurged()) {
        std::pair<Timestamp, RowValue> prev;
        if (!version_store_->getPreceedingCommit(key, current_ts, prev)) break;
        result = prev;
        current_ts = prev.first;
        continue;
      }

      bool done = fn(result.second.row_ptr, is_first);
      is_first = false;
      if (done) break;

      std::pair<Timestamp, RowValue> prev;
      if (!version_store_->getPreceedingCommit(key, current_ts, prev)) break;
      result = prev;
      current_ts = prev.first;
    }
    UW_ASSERT(current_ts == result.second.row_ptr->GetVersionTimestamp());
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
