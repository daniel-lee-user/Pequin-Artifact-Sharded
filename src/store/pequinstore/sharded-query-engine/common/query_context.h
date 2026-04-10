#pragma once
#include <string>
#include <cstdint>
#include <unordered_map>
#include <vector>
#include "internal_types.h"
#include "../../store/pequinstore/common.h"
#include "../../store/pequinstore/sql_interpreter.h"

namespace sharddb {

// Encapsulates all context needed for a query execution
class QueryContext {
 public:
  struct SnapshotEvidenceEntry {
    std::string txn_digest;
    uint64_t timestamp = 0;
    uint32_t client_id = 0;
    bool committed = false;
  };

  QueryContext(uint64_t timestamp, uint32_t client_id, uint32_t shard_id = 0,
               bool committed = true, bool undo_delete = false,
               const std::string& txn_digest = "", bool force_materialized = false)
      : version_id_{timestamp, client_id},
        shard_id_(shard_id),
        committed_(committed),
        undo_delete_(undo_delete),
        txn_digest_(txn_digest),
        force_materialized_(force_materialized)
         {}

  const VersionId& GetVersionId() const { return version_id_; }
  uint64_t GetTimestamp() const { return version_id_.getTimestamp(); }
  uint32_t GetClientId() const { return version_id_.getID(); }
  uint32_t GetShardId() const { return shard_id_; }
  
  // Purge/commit control
  bool IsCommitted() const { return committed_; }
  bool IsUndoDelete() const { return undo_delete_; }
  
  // Transaction metadata
  const std::string& GetTxnDigest() const { return txn_digest_; }
  void SetTxnDigest(const std::string& digest) { txn_digest_ = digest; }
  bool IsForceMaterialized() const { return force_materialized_; }
  void SetForceMaterialized(bool force_mat) { force_materialized_ = force_mat; }
  void SetQueryReadSetMgr(pequinstore::QueryReadSetMgr *mgr) {
    query_read_set_mgr_ = mgr;
  }
  void SetCommitProof(const std::shared_ptr<pequinstore::proto::CommittedProof> commit_proof) {
    commit_proof_ = commit_proof;
  }
  void SetWrite(const pequinstore::proto::Write* write) {
    write_ = write;
  }
  // Mutable accessor for executors that need to mutate the read set (e.g., AddToReadSet)
  pequinstore::QueryReadSetMgr* GetMutableQueryReadSetMgr() const {
    return query_read_set_mgr_;
  }
  const std::shared_ptr<pequinstore::proto::CommittedProof> GetCommitProof() const {
    return commit_proof_;
  }
  const pequinstore::proto::Write* GetWrite() const {
    return write_;
  }

  // Snapshot support
  void SetSnapshotMgr(pequinstore::SnapshotManager* mgr) {
    snapshot_mgr_ = mgr;
  }
  pequinstore::SnapshotManager* GetSnapshotMgr() const {
    return snapshot_mgr_;
  }
  bool HasSnapshotMgr() const {
    return snapshot_mgr_ != nullptr;
  }

  void SetReadPreparedPred(const pequinstore::read_prepared_pred* pred) {
    read_prepared_pred_ = pred;
  }
  const pequinstore::read_prepared_pred* GetReadPreparedPred() const {
    return read_prepared_pred_;
  }

  void SetSnapshotPreparedK(size_t k) {
    snapshot_prepared_k_ = k;
  }
  size_t GetSnapshotPreparedK() const {
    return snapshot_prepared_k_;
  }

  // Materialized-snapshot read support (readMaterialized mode)
  // The snapshot set maps txn_digest -> ReplicaList; a version is visible if
  // its txn_digest appears as a key in this map.
  void SetSnapshotSet(const google::protobuf::Map<std::string, pequinstore::proto::ReplicaList>* ss) {
    snapshot_set_ = ss;
  }
  const google::protobuf::Map<std::string, pequinstore::proto::ReplicaList>* GetSnapshotSet() const {
    return snapshot_set_;
  }
  void SetSnapshotRead(bool v) { snapshot_read_ = v; }
  bool IsSnapshotRead() const { return snapshot_read_; }

  // Deferred snapshot collection: when true, scan/join executors populate
  // snapshot_source_rows on ExecutionResult instead of eagerly adding to
  // the SnapshotManager.  The pipeline does a post-execution snapshot pass
  // using only the rows that survived all operators (joins, aggregates, etc.).
  void SetCollectSnapshotSources(bool v) { collect_snapshot_sources_ = v; }
  bool CollectSnapshotSources() const { return collect_snapshot_sources_; }

  // Cache snapshot evidence discovered during scan-time version-chain walks.
  // The pipeline can reuse this for post-execution snapshot population, avoiding
  // a second WalkKeyVersions() for final result rows.
  void AddSnapshotEvidence(const void* table_ptr,
                           const std::string& primary_key,
                           const std::string& txn_digest,
                           const Timestamp& ts,
                           bool committed) const {
    if (!table_ptr || primary_key.empty() || txn_digest.empty()) return;
    const std::string key = MakeSnapshotEvidenceKey(table_ptr, primary_key);
    snapshot_evidence_[key].push_back(
        SnapshotEvidenceEntry{txn_digest, ts.getTimestamp(), ts.getID(), committed});
  }

  bool GetSnapshotEvidence(const void* table_ptr,
                           const std::string& primary_key,
                           std::vector<SnapshotEvidenceEntry>& out) const {
    if (!table_ptr || primary_key.empty()) return false;
    const std::string key = MakeSnapshotEvidenceKey(table_ptr, primary_key);
    auto it = snapshot_evidence_.find(key);
    if (it == snapshot_evidence_.end()) return false;
    out = it->second;
    return true;
  }

  const std::string& getQueryStr() const {
    return query_debug_str;
  }

  void setQueryStr(const std::string &str) {
    query_debug_str = str;
  }

 private:
  static std::string MakeSnapshotEvidenceKey(const void* table_ptr,
                                             const std::string& primary_key) {
    return std::to_string(reinterpret_cast<uintptr_t>(table_ptr)) + "|" + primary_key;
  }

  VersionId version_id_;
  uint32_t shard_id_;
  bool committed_;          // Default true: writes are committed; false: writes are prepared
  bool undo_delete_;        // Default false: normal execution; true: purge mode (undo deletes)
  std::string txn_digest_;  // Transaction digest for this query
  bool force_materialized_; // True if force-materialized for sync
  pequinstore::QueryReadSetMgr *query_read_set_mgr_ = nullptr;  // Optional pointer to manage read set for this query
  std::shared_ptr<pequinstore::proto::CommittedProof> commit_proof_ = nullptr; //TODO: might be better to use raw pointer?
  const pequinstore::proto::Write *write_ = nullptr;

  // Snapshot support
  pequinstore::SnapshotManager* snapshot_mgr_ = nullptr;        // Optional: snapshot manager for FindSnapshot
  const pequinstore::read_prepared_pred* read_prepared_pred_ = nullptr;  // Optional: predicate to decide if prepared row is readable
  size_t snapshot_prepared_k_ = 1;                               // Max number of prepared versions to include per key

  // Materialized-snapshot read support
  const google::protobuf::Map<std::string, pequinstore::proto::ReplicaList>* snapshot_set_ = nullptr;
  bool snapshot_read_ = false;                                   // True when reading on a materialized snapshot
  bool collect_snapshot_sources_ = false;                        // True when deferred snapshot collection is enabled
  mutable std::unordered_map<std::string, std::vector<SnapshotEvidenceEntry>> snapshot_evidence_;
  std::string query_debug_str;
};

}  // namespace sharddb
