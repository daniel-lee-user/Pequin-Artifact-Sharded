#pragma once
#include <string>
#include <memory>
#include <atomic>
#include "../third_party/sql-parser/src/SQLParser.h"
#include "../planner/abstract_plan.h"
#include "../catalog/catalog.h"
#include "../common/internal_types.h"
#include "../common/query_context.h"
#include "../executor/execution_result.h"

namespace sharddb {
namespace pipeline {

class ExecutionPipeline {
 public:
    explicit ExecutionPipeline(catalog::Catalog* catalog,
                                                         uint64_t left_probe_nlj_threshold = 512);

  // Executes a raw SQL query string end-to-end
  // timestamp: The timestamp for versioning (default: 1)
  // client_id: The client identifier for versioning (default: 0)
  // committed: Whether writes are committed (true) or prepared (false) (default: true)
  // undo_delete: Whether to treat INSERT as purge/undo delete operation (default: false)
  // print_results: Whether to print results to stdout (default: true for backwards compatibility)
  executor::ExecutionResult ExecuteQuery(const std::string& query, uint64_t timestamp = 1, uint32_t client_id = 0,
                    bool committed = true, bool undo_delete = false, const std::string &txn_digest = "", bool force_mat = false,
                    bool print_results = true, pequinstore::QueryReadSetMgr *query_read_set_mgr = nullptr,
                    const std::shared_ptr<pequinstore::proto::CommittedProof> commit_proof = nullptr,
                    const pequinstore::proto::Write *write = nullptr);
  executor::ExecutionResult ExecuteWrite(const std::string& statement, uint64_t timestamp, uint32_t client_id,
                                     bool committed, bool undo_delete, const std::string &txn_digest, bool force_mat,
                                     const std::shared_ptr<pequinstore::proto::CommittedProof> commit_proof = nullptr);
  executor::ExecutionResult ExecuteReadQuery(const std::string& statement, uint64_t timestamp, uint32_t client_id,
                                     pequinstore::QueryReadSetMgr *query_read_set_mgr);
  executor::ExecutionResult ExecutePointRead(const std::string& statement, uint64_t timestamp, uint32_t client_id,
                                     const pequinstore::proto::Write *write);
  executor::ExecutionResult ExecuteFindSnapshot(const std::string& statement, uint64_t timestamp, uint32_t client_id,
                                     pequinstore::SnapshotManager *snapshot_mgr,
                                     const pequinstore::read_prepared_pred *read_prepared_pred,
                                     size_t snapshot_prepared_k);
  // Combined eager read + snapshot: executes the read query producing results
  // and a read set, while also walking version chains to populate the
  // SnapshotManager — all in a single scan pass.
  executor::ExecutionResult ExecuteEagerExecAndSnapshot(const std::string& statement, uint64_t timestamp, uint32_t client_id,
                                     pequinstore::QueryReadSetMgr *query_read_set_mgr,
                                     pequinstore::SnapshotManager *snapshot_mgr,
                                     const pequinstore::read_prepared_pred *read_prepared_pred,
                                     size_t snapshot_prepared_k);
  // Read on a materialized snapshot: executes a read query where visibility is
  // determined by the snapshot set — committed versions are always visible,
  // prepared or force-materialized versions are visible only if their txn_digest
  // appears in the snapshot set.
  executor::ExecutionResult ExecuteReadOnMaterializedSnapshot(const std::string& statement, uint64_t timestamp, uint32_t client_id,
                                     pequinstore::QueryReadSetMgr *query_read_set_mgr,
                                     const google::protobuf::Map<std::string, pequinstore::proto::ReplicaList> *snapshot_set);

 private:
  catalog::Catalog* catalog_;
    uint64_t left_probe_nlj_threshold_ = 512;

  // Profiling accumulators (thread-safe) — print mean every 1000 queries
  std::atomic<uint64_t> prof_parse_us_{0};
  std::atomic<uint64_t> prof_plan_us_{0};
  std::atomic<uint64_t> prof_exec_us_{0};
  std::atomic<uint64_t> prof_count_{0};

  // Helpers
  std::unique_ptr<planner::AbstractPlan> BuildPlanFromStatement(
      const hsql::SQLStatement* stmt, const VersionId& version_id);
  executor::ExecutionResult ExecutePlan(const planner::AbstractPlan* plan, const QueryContext& context, bool print_results);

  // Post-execution snapshot pass: walk version chains for only the rows
  // in the final result and populate the SnapshotManager.
  void PopulateSnapshotFromResult(
      const executor::ExecutionResult& exec_result,
      const QueryContext& context,
      pequinstore::SnapshotManager* snapshot_mgr,
      const pequinstore::read_prepared_pred* read_prepared_pred,
      size_t snapshot_prepared_k);
};

}  // namespace pipeline
}  // namespace sharddb
