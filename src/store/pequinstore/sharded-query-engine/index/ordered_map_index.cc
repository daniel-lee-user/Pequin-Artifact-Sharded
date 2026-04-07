#include "ordered_map_index.h"
#include <algorithm>
#include <unordered_map>

namespace sharddb {
namespace index {

// Implement the comparator
bool OrderedMapIndex::KeyComparator::operator()(const KeyType& a, const KeyType& b) const {
  return OrderedMapIndex::CompareKeys(a, b) < 0;
}

OrderedMapIndex::OrderedMapIndex(std::string index_name,
                                 std::string table_name,
                                 std::vector<uint32_t> indexed_columns,
                                 const catalog::TableSchema* schema)
    : index_name_(std::move(index_name)),
      table_name_(std::move(table_name)),
      indexed_columns_(std::move(indexed_columns)),
      schema_(schema) {
}

// OPTIMIZATION: Rvalue reference overload - avoids copying the key vector
void OrderedMapIndex::Insert(KeyType&& key, const std::string& primary_key, const VersionId& vid) {
  // Get or create the version set for this key (key is moved into the map)
  auto& wrapper = index_map_[std::move(key)];

  std::unique_lock lock(wrapper.mutex);
  wrapper.set.insert(IndexVersionedValue(vid, primary_key, false));
}

// Const reference overload for cases where caller needs to keep the key
void OrderedMapIndex::Insert(const KeyType& key, const std::string& primary_key, const VersionId& vid) {
  // Get or create the version set for this key
  auto& wrapper = index_map_[key];

  std::unique_lock lock(wrapper.mutex);
  wrapper.set.insert(IndexVersionedValue(vid, primary_key, false));
}

void OrderedMapIndex::Delete(const KeyType& key, const std::string& primary_key, const VersionId& vid) {
  // For MVCC, insert a tombstone entry
  auto& wrapper = index_map_[key];

  std::unique_lock lock(wrapper.mutex);
  wrapper.set.insert(IndexVersionedValue(vid, primary_key, true));
}

std::vector<IndexEntry> OrderedMapIndex::Lookup(const KeyType& key, const VersionId& query_vid) {
  std::vector<IndexEntry> result;
  
  auto map_it = index_map_.find(key);
  if (map_it == index_map_.end()) {
    return result;
  }
  
  const auto& wrapper = map_it->second;
  std::shared_lock lock(wrapper.mutex);
  const auto& version_set = wrapper.set;
  // Track the latest version for each unique primary key
  // Since version_set is ordered by (timestamp, primary_key), we process in order
  // and keep the latest visible version for each primary key
  std::unordered_map<std::string, const IndexVersionedValue*> latest_per_pk;
  
  for (const auto& versioned_val : version_set) {
    // OPTIMIZATION: Since set is ordered by timestamp, break when we exceed query_vid
    if (versioned_val.write_version > query_vid) {
      break;  // All remaining versions are also > query_vid
    }
    
    // Update to latest version for this primary key (or first occurrence)
    latest_per_pk[versioned_val.primary_key] = &versioned_val;
  }
  
  // Add the latest non-deleted version of each primary key to results
  for (const auto& [pk, ver] : latest_per_pk) {
    if (!ver->deleted) {
      result.emplace_back(ver->primary_key, ver->write_version, ver->deleted);
    }
  }
  
  return result;
}

std::vector<IndexEntry> OrderedMapIndex::RangeScan(const KeyType& lower,
                                                   const KeyType& upper,
                                                   const VersionId& query_vid) {
  // Track the latest version for each unique primary key across all index keys
  std::unordered_map<std::string, const IndexVersionedValue*> latest_per_pk;
  
  // Iterate over all index keys in range [lower, upper]
  auto it = index_map_.lower_bound(lower);
  auto end = index_map_.upper_bound(upper);
  
  for (; it != end; ++it) {
    const auto& wrapper = it->second;
    std::shared_lock lock(wrapper.mutex);
    const auto& version_set = wrapper.set;
    
    // For each version in this index key's version set
    for (const auto& versioned_val : version_set) {
      // OPTIMIZATION: Since set is ordered by timestamp, break when we exceed query_vid
      if (versioned_val.write_version > query_vid) {
        break;  // All remaining versions are also > query_vid
      }
      
      // Update to latest version for this primary key
      latest_per_pk[versioned_val.primary_key] = &versioned_val;
    }
  }
  
  // Build result from latest non-deleted versions
  std::vector<IndexEntry> result;
  for (const auto& [pk, ver] : latest_per_pk) {
    if (!ver->deleted) {
      result.emplace_back(ver->primary_key, ver->write_version, ver->deleted);
    }
  }
  
  return result;
}

std::vector<IndexEntry> OrderedMapIndex::PrefixScan(const KeyType& prefix,
                                                     const VersionId& query_vid) {
  // Track the latest version for each unique primary key
  std::unordered_map<std::string, const IndexVersionedValue*> latest_per_pk;
  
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
    
    // Key matches prefix - process all versions for this index key
    const auto& wrapper = it->second;
    std::shared_lock lock(wrapper.mutex);
    const auto& version_set = wrapper.set;
      
    for (const auto& versioned_val : version_set) {
      // OPTIMIZATION: Since set is ordered by timestamp, break when we exceed query_vid
      if (versioned_val.write_version > query_vid) {
        break;  // All remaining versions are also > query_vid
      }
      
      // Update to latest version for this primary key
      latest_per_pk[versioned_val.primary_key] = &versioned_val;
    }
  }
  
  // Build result from latest non-deleted versions
  std::vector<IndexEntry> result;
  for (const auto& [pk, ver] : latest_per_pk) {
    if (!ver->deleted) {
      result.emplace_back(ver->primary_key, ver->write_version, ver->deleted);
    }
  }
  
  return result;
}


bool OrderedMapIndex::IsVisible(const IndexVersionedValue& entry, const VersionId& query_vid) const {
  // Entry is visible if its version timestamp is <= query timestamp
  // For multi-shard MVCC, we use timestamp-based visibility
  return entry.write_version <= query_vid;
}

int OrderedMapIndex::CompareKeys(const KeyType& k1, const KeyType& k2) {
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
