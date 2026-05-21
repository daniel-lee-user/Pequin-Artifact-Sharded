#pragma once
#include <atomic>
#include <memory>
#include <string>
#include <vector>
#include "../../type/value.h"
#include "../../store/pequinstore/common.h"
#include "../../store/pequinstore/sql_interpreter.h"

namespace sharddb {
namespace storage {

class Row {
 public:
  Row() = default;

  explicit Row(size_t num_cols, bool deleted = false, bool committed = true, 
               bool is_purged = false, const std::string& txn_digest = "", bool force_mat = false)
      : num_cols_(num_cols),
        deleted_(deleted),
        committed_(committed),
        purged_(is_purged),
        txn_digest_(txn_digest),
        force_materialized_(force_mat),
        values_(std::make_unique<type::Value[]>(num_cols_)) {}

  Row(std::vector<type::Value> values, const Timestamp& ts, bool committed = true, 
      bool deleted = false, bool is_purged = false, const std::string& txn_digest = "", bool force_mat = false)
      : num_cols_(values.size()),
        version_ts_(ts),
        deleted_(deleted),
        committed_(committed),
        purged_(is_purged),
        txn_digest_(txn_digest),
        force_materialized_(force_mat),
        values_(std::make_unique<type::Value[]>(num_cols_)) {
    for (size_t i = 0; i < num_cols_; i++) values_[i] = std::move(values[i]);
  }

  // Accessors
  inline const type::Value& GetValue(uint32_t col_idx) const { return values_[col_idx]; }
  inline size_t GetColumnCount() const { return num_cols_; }

  inline std::string GetStringValue(uint32_t col_idx) const { 
    if (col_idx >= num_cols_) {
      return "out of bounds";
    }
    return values_[col_idx].ToString();
  }

  inline std::string RowStringValue() const {
    std::string rowString = "";
    for(int i = 0; i < num_cols_; i ++) {
      rowString += "col" + std::to_string(i) + ": " + this->GetStringValue(i) + " ";
    }
    return rowString;
  }

  inline void DeleteRow() { deleted_ = true; }
  inline bool IsDeleted() const { return deleted_; }
  inline bool IsCommitted() const { return committed_; }
  inline bool IsPurged() const { return purged_.load(std::memory_order_acquire); }
  inline void MarkPurged() { purged_.store(true, std::memory_order_release); }
  
  // Transaction metadata accessors
  inline const std::string& GetTxnDigest() const { return txn_digest_; }
  inline void SetTxnDigest(const std::string& digest) { txn_digest_ = digest; }
  inline bool IsForceMaterialized() const { return force_materialized_; }
  inline void SetForceMaterialized(bool force_mat) { force_materialized_ = force_mat; }
  inline void SetCommitProof(std::shared_ptr<const pequinstore::proto::CommittedProof> commit_proof) {
    commit_proof_ = std::move(commit_proof);
  }

  inline const std::shared_ptr<const pequinstore::proto::CommittedProof>& GetCommitProof() const { return commit_proof_; }

  // Version timestamp: the actual VersionId/Timestamp at which this row was
  // written into the versioned KV store.  Set by Table::Insert (and by
  // LookupByKey when it walks back through purged versions).
  inline const Timestamp& GetVersionTimestamp() const { return version_ts_; }
  inline void SetVersionTimestamp(const Timestamp& ts) { version_ts_ = ts; }

  std::string ToString() const;

 private:
  size_t num_cols_;
  bool deleted_ = false;
  bool committed_ = true;  // Default: committed (not prepared)
  std::atomic<bool> purged_{false};     // Atomic: concurrently read by lookups, written by purge
  std::string txn_digest_;  // Transaction digest that created this version
  bool force_materialized_ = false;  // True if force-materialized for sync
  std::unique_ptr<type::Value[]> values_;
  std::shared_ptr<const pequinstore::proto::CommittedProof> commit_proof_ = nullptr;
  Timestamp version_ts_{0, 0};  // Actual write timestamp in the versioned KV store
};


}  // namespace storage
}  // namespace sharddb
