#pragma once

#include "tbb/concurrent_map.h"
#include <vector>
#include <memory>
#include <set>
#include "../common/internal_types.h"
#include "../type/value.h"
#include "../catalog/table_schema.h"

namespace sharddb {
namespace index {

// Index entry pointing to a specific row by primary key
struct IndexEntry {
  std::string primary_key;  // Primary key of the row
  VersionId version_id;     // Version of this entry
  bool deleted;             // Tombstone for deleted entries
  
  IndexEntry(std::string pk = "", VersionId vid = VersionId(), bool del = false)
    : primary_key(std::move(pk)), version_id(vid), deleted(del) {}
};

// Versioned value for index (stores multiple versions per index key)
struct IndexVersionedValue {
  VersionId write_version;
  std::string primary_key;
  bool deleted;
  
  IndexVersionedValue(const VersionId& vid, std::string pk, bool del = false)
    : write_version(vid), primary_key(std::move(pk)), deleted(del) {}
  
  bool operator<(const IndexVersionedValue& other) const {
    // First compare by write_version, then by primary_key
    if (write_version < other.write_version) return true;
    if (other.write_version < write_version) return false;
    return primary_key < other.primary_key;
  }
};

// Thread-safe secondary index using TBB concurrent_map (ordered map structure)
// This provides an ordered index over secondary key columns, supporting:
// - Point lookups: exact key match
// - Range scans: keys within [lower, upper] bounds
// - Prefix scans: keys matching a prefix pattern
// - Multi-versioning: maintains version history per indexed key
class OrderedMapIndex {
 public:
  using KeyType = std::vector<type::Value>;
  
  // Custom comparator for concurrent_map
  struct KeyComparator {
    bool operator()(const KeyType& a, const KeyType& b) const;
  };
  
  // TBB concurrent_map that maps index key to a set of versioned values
  struct VersionSet {
    mutable std::shared_mutex mutex;
    std::set<IndexVersionedValue> set;
} ;
  using IndexMap = tbb::concurrent_map<KeyType, VersionSet, KeyComparator>;
  
  OrderedMapIndex(std::string index_name,
                  std::string table_name,
                  std::vector<uint32_t> indexed_columns,
                  const catalog::TableSchema* schema);
  
  ~OrderedMapIndex() = default;
  
  // Index operations - take by const ref or rvalue ref to avoid unnecessary copies
  void Insert(KeyType&& key, const std::string& primary_key, const VersionId& vid);
  void Insert(const KeyType& key, const std::string& primary_key, const VersionId& vid);
  void Delete(const KeyType& key, const std::string& primary_key, const VersionId& vid);
  
  // Lookup operations
  std::vector<IndexEntry> Lookup(const KeyType& key, const VersionId& query_vid);
  std::vector<IndexEntry> RangeScan(const KeyType& lower,
                                     const KeyType& upper,
                                     const VersionId& query_vid);
  std::vector<IndexEntry> PrefixScan(const KeyType& prefix,
                                      const VersionId& query_vid);
  
  // Getters
  const std::string& GetIndexName() const { return index_name_; }
  const std::string& GetTableName() const { return table_name_; }
  const std::vector<uint32_t>& GetIndexedColumns() const { return indexed_columns_; }
  
  // Helper function for key comparison (public so KeyComparator can use it)
  static int CompareKeys(const KeyType& k1, const KeyType& k2);

 private:
  std::string index_name_;
  std::string table_name_;
  std::vector<uint32_t> indexed_columns_;
  const catalog::TableSchema* schema_;
  
  IndexMap index_map_;  // The thread-safe index map
  
  // Helper functions
  bool IsVisible(const IndexVersionedValue& entry, const VersionId& query_vid) const;
};

}  // namespace index
}  // namespace sharddb
