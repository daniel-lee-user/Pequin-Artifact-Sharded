#include "bplustree_index.h"
#include <algorithm>

namespace sharddb {
namespace index {

// Implement the comparator
bool BPlusTreeIndex::KeyComparator::operator()(const KeyType& a, const KeyType& b) const {
  return BPlusTreeIndex::CompareKeys(a, b) < 0;
}

BPlusTreeIndex::BPlusTreeIndex(std::string index_name,
                               std::string table_name,
                               std::vector<uint32_t> indexed_columns,
                               const catalog::TableSchema* schema)
    : index_name_(std::move(index_name)),
      table_name_(std::move(table_name)),
      indexed_columns_(std::move(indexed_columns)),
      schema_(schema) {
}

// OPTIMIZATION: Rvalue reference overload - avoids copying the key vector
void BPlusTreeIndex::Insert(KeyType&& key, const std::string& primary_key, const VersionId& vid) {
  // Get or create the version set for this key (key is moved into the map)
  auto& version_set = index_map_[std::move(key)];
  version_set.insert(IndexVersionedValue(vid, primary_key, false));
}

// Const reference overload for cases where caller needs to keep the key
void BPlusTreeIndex::Insert(const KeyType& key, const std::string& primary_key, const VersionId& vid) {
  // Get or create the version set for this key
  auto& version_set = index_map_[key];
  version_set.insert(IndexVersionedValue(vid, primary_key, false));
}

void BPlusTreeIndex::Delete(const KeyType& key, const std::string& primary_key, const VersionId& vid) {
  // For MVCC, insert a tombstone entry
  auto& version_set = index_map_[key];
  version_set.insert(IndexVersionedValue(vid, primary_key, true));
}

std::vector<IndexEntry> BPlusTreeIndex::Lookup(const KeyType& key, const VersionId& query_vid) {
  std::vector<IndexEntry> result;
  
  auto map_it = index_map_.find(key);
  if (map_it == index_map_.end()) {
    return result;
  }
  
  // Find ALL versions visible at query_vid
  const auto& version_set = map_it->second;
  
  // Each IndexVersionedValue represents a different row (with different primary key)
  // Return all that are visible and not deleted
  for (const auto& versioned_val : version_set) {
    if (IsVisible(versioned_val, query_vid) && !versioned_val.deleted) {
      // OPTIMIZATION: Use emplace_back to construct in-place
      result.emplace_back(versioned_val.primary_key, versioned_val.write_version, versioned_val.deleted);
    }
  }
  
  return result;
}

std::vector<IndexEntry> BPlusTreeIndex::RangeScan(const KeyType& lower,
                                                   const KeyType& upper,
                                                   const VersionId& query_vid) {
  std::vector<IndexEntry> result;
  
  // Iterate over all keys in range [lower, upper]
  auto it = index_map_.lower_bound(lower);
  auto end = index_map_.upper_bound(upper);
  
  for (; it != end; ++it) {
    const auto& version_set = it->second;
    
    // Find the version visible at query_vid
    IndexVersionedValue search_val(query_vid, "", false);
    auto ver_it = version_set.upper_bound(search_val);
    
    if (ver_it == version_set.begin()) {
      continue;  // No version visible at this timestamp
    }
    
    --ver_it;  // Get the last version <= query_vid
    
    if (IsVisible(*ver_it, query_vid) && !ver_it->deleted) {
      // OPTIMIZATION: Use emplace_back to construct in-place
      result.emplace_back(ver_it->primary_key, ver_it->write_version, ver_it->deleted);
    }
  }
  
  return result;
}

std::vector<IndexEntry> BPlusTreeIndex::PrefixScan(const KeyType& prefix,
                                                     const VersionId& query_vid) {
  std::vector<IndexEntry> result;
  
  // Start from the first key >= prefix
  auto it = index_map_.lower_bound(prefix);
  
  // Iterate until we find a key that doesn't match the prefix
  for (; it != index_map_.end(); ++it) {
    const KeyType& key = it->first;
    
    // Check if key starts with prefix
    if (key.size() < prefix.size()) {
      break;  // Key is too short to match prefix
    }
    
    bool matches = true;
    for (size_t i = 0; i < prefix.size(); ++i) {
      if (CompareKeys({key[i]}, {prefix[i]}) != 0) {
        matches = false;
        break;
      }
    }
    
    if (!matches) {
      break;  // Key doesn't match prefix anymore
    }
    
    // Key matches prefix, find visible version
    const auto& version_set = it->second;
    IndexVersionedValue search_val(query_vid, "", false);
    auto ver_it = version_set.upper_bound(search_val);
    
    if (ver_it == version_set.begin()) {
      continue;  // No version visible at this timestamp
    }
    
    --ver_it;  // Get the last version <= query_vid
    
    if (IsVisible(*ver_it, query_vid) && !ver_it->deleted) {
      // OPTIMIZATION: Use emplace_back to construct in-place
      result.emplace_back(ver_it->primary_key, ver_it->write_version, ver_it->deleted);
    }
  }
  
  return result;
}

bool BPlusTreeIndex::IsVisible(const IndexVersionedValue& entry, const VersionId& query_vid) const {
  // Entry is visible if its version timestamp is <= query timestamp
  // For multi-shard MVCC, we use timestamp-based visibility
  return entry.write_version <= query_vid;
}

int BPlusTreeIndex::CompareKeys(const KeyType& k1, const KeyType& k2) {
  size_t min_size = std::min(k1.size(), k2.size());
  
  // Compare element by element
  for (size_t i = 0; i < min_size; ++i) {
    if (k1[i].CompareLessThan(k2[i]) == CmpBool::CmpTrue) {
      return -1;
    }
    if (k1[i].CompareGreaterThan(k2[i]) == CmpBool::CmpTrue) {
      return 1;
    }
    // If equal, continue to next element
  }
  
  // All compared elements are equal, check size
  if (k1.size() < k2.size()) return -1;
  if (k1.size() > k2.size()) return 1;
  return 0;  // Keys are equal
}

}  // namespace index
}  // namespace sharddb
