#include "table_entry.h"
#include <sstream>

namespace sharddb {
namespace catalog {

bool TableEntry::CreateIndex(const std::string& index_name, const std::vector<uint32_t>& columns, const VersionId& current_version) {
  // Check if index already exists
  if (indexes_.find(index_name) != indexes_.end()) {
    return false;
  }
  
  // Validate columns
  for (uint32_t col_idx : columns) {
    if (col_idx >= schema_->GetColumnCount()) {
      return false;
    }
  }
  
  // Create new index
  auto index = std::make_unique<index::OrderedMapIndex>(
      index_name, name_, columns, schema_.get());
  
  // Populate index with existing data from all rows
  // Use the current version timestamp to see all rows visible at index creation time
  int row_count = 0;
  table_->ForEachRow(current_version, [&](const std::string& primary_key, std::shared_ptr<const storage::Row> row) {
    row_count++;
    if (row && !row->IsDeleted()) {
      // Build index key from the indexed columns
      std::vector<type::Value> index_key;
      for (uint32_t col_idx : columns) {
        index_key.push_back(row->GetValue(col_idx).Copy());
      }
      
      // Insert into index with the current timestamp as the write version
      // This makes all existing rows visible to queries at or after this timestamp
      index->Insert(index_key, primary_key, current_version);
    }
  });
  
  indexes_[index_name] = std::move(index);
  return true;
}

bool TableEntry::DropIndex(const std::string& index_name) {
  auto it = indexes_.find(index_name);
  if (it == indexes_.end()) {
    return false;
  }
  indexes_.erase(it);
  return true;
}

index::OrderedMapIndex* TableEntry::GetIndex(const std::string& index_name) {
  auto it = indexes_.find(index_name);
  if (it != indexes_.end()) {
    return it->second.get();
  }
  return nullptr;
}

index::OrderedMapIndex* TableEntry::SelectBestIndex(const std::vector<uint32_t>& filter_columns) {
  // Simple heuristic: find an index that covers the most filter columns
  index::OrderedMapIndex* best_index = nullptr;
  size_t best_match_count = 0;
  
  for (const auto& [name, index] : indexes_) {
    const auto& idx_cols = index->GetIndexedColumns();
    
    // Count how many filter columns are covered by this index
    size_t match_count = 0;
    for (uint32_t filter_col : filter_columns) {
      for (uint32_t idx_col : idx_cols) {
        if (filter_col == idx_col) {
          match_count++;
          break;
        }
      }
    }
    
    if (match_count > best_match_count) {
      best_match_count = match_count;
      best_index = index.get();
    }
  }
  
  return best_index;
}

storage::Row* TableEntry::InsertRow(std::vector<type::Value>&& values, const VersionId& vid, 
                                    bool committed, bool is_purge, bool is_deleted,
                                    const std::string& txn_digest, bool force_materialized,
                                    std::shared_ptr<const pequinstore::proto::CommittedProof> commit_proof) {
  // First, update all secondary indexes with the values (before moving them)
  // IMPORTANT: Skip index updates for purged rows and delete tombstones.
  // Tombstone visibility is enforced by table-version reads; inserting extra
  // index entries for deleted rows only creates false positives.
  std::string primary_key = storage::SerializeKey(values, schema_.get(), primary_key_cols_);
  if (!indexes_.empty() && !is_purge && !is_deleted) {
    // OPTIMIZATION: Serialize key directly from values vector (no temporary Row needed!)
    // This eliminates a full row copy when indexes exist
    
    for (auto& [name, index] : indexes_) {
      const auto& idx_cols = index->GetIndexedColumns();
      
      // Build index key from the indexed columns
      std::vector<type::Value> index_key;
      index_key.reserve(idx_cols.size());
      for (uint32_t col_idx : idx_cols) {
        index_key.push_back(values[col_idx].Copy());
      }
      
      // Insert into index with primary key
      index->Insert(std::move(index_key), primary_key, vid);
    }
  }
  
  // Insert into table (this moves the values) with transaction metadata
  auto* row = table_->Insert(primary_key, std::move(values), vid, committed, is_purge, is_deleted,
                              txn_digest, force_materialized, std::move(commit_proof));
  
  return row;
}

std::string TableEntry::ToString() const {
  std::ostringstream oss;
  oss << "Table: " << name_ << "\n";
  
  // Print schema information manually
  oss << "Schema:\n";
  const auto& columns = schema_->GetColumns();
  for (const auto& col : columns) {
    oss << "  " << col.name << " " << TypeIdToString(col.type);
    if (col.is_primary_key) {
      oss << " PRIMARY KEY";
    }
    oss << "\n";
  }
  
  if (!indexes_.empty()) {
    oss << "\nIndexes:\n";
    for (const auto& [name, index] : indexes_) {
      oss << "  - " << name << " on columns: ";
      const auto& cols = index->GetIndexedColumns();
      for (size_t i = 0; i < cols.size(); ++i) {
        if (i > 0) oss << ", ";
        oss << schema_->GetColumns()[cols[i]].name;
      }
      oss << "\n";
    }
  }
  
  return oss.str();
}

}  // namespace catalog
}  // namespace sharddb
