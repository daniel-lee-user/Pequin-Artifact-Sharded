#pragma once
#include <string>
#include <memory>
#include <atomic>
#include <set>
#include <utility>
#include "../third_party/sql-parser/src/SQLParser.h"
#include "../planner/abstract_plan.h"
#include "../catalog/catalog.h"
#include "../common/internal_types.h"
#include "../common/query_context.h"
#include "../executor/execution_result.h"

class Partitioner;

namespace sharddb {
namespace pipeline {

enum class QueryCoordinationReason : uint8_t {
  NONE = 0,
  JOIN = 1,
  AGGREGATE = 2,
  ORDER_BY = 3,
  LIMIT = 4,
  COMPLEX_PLAN = 5,
};

struct QueryExecutionClassification {
  bool needs_multi_shard = false;
  uint64_t coordinator_group = 0;
  std::vector<uint64_t> required_groups;
  bool partial_executable = false;
  QueryCoordinationReason reason = QueryCoordinationReason::NONE;
};

struct ShardSubqueryFragment {
  uint64_t target_group = 0;
  std::string table_name;
  std::string sql;
  // NEW: if non-empty, this fragment cannot be routed/executed until the
  // listed dependency fragments (by index into the returned vector) complete.
  // 'sql' for a dependent fragment is a template containing "{value}"
  // placeholders to be substituted with values from dependency results.
  std::vector<size_t> depends_on;
  // Column name(s) from the dependency fragment's result needed to fill
  // the template, in order.
  std::vector<std::string> dependency_columns;
  // Source table(s) for each entry in dependency_columns (parallel vector).
  // Used to build "table.col" qualified candidates when searching the payload,
  // because multi-table join results store qualified column names.
  std::vector<std::string> dependency_source_tables;
  // Primary shard-key column in the dependent table (routing, single-column compat).
  std::string dependent_predicate_column;
  // All destination columns in the dependent table that have join conditions,
  // parallel to dependency_columns / dependency_source_tables.
  // When non-empty, DispatchDeferredQueries builds WHERE col_i IN (...) for each entry.
  std::vector<std::string> dependent_predicate_columns;
};

struct UnresolvedJoinDependency {
  std::string source_table;             // e.g. "item_bid"
  std::string source_column;            // e.g. "ib_buyer_id"
  std::string dependent_table;          // e.g. "useracct"
  std::string dependent_predicate_column; // e.g. "u_id"
};


class ExecutionPipeline {
 public:
    explicit ExecutionPipeline(catalog::Catalog* catalog,
                     uint64_t left_probe_nlj_threshold = 512,
                     Partitioner* server_partitioner = nullptr,
                     uint64_t num_shards = 1,
                     uint64_t num_groups = 1);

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
                    const pequinstore::proto::Write *write = nullptr,
                    bool collect_snapshot_sources = false);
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

  // Deterministically classify whether query execution is local-only or needs
  // multi-shard coordination. This function does not execute the query.
  //
  // local_group: group index of the current server replica.
  // initial_target_groups: optional caller-supplied candidate groups (e.g.,
  //   client hint). If absent, required_groups defaults to local_group.
  // coordinator_group_hint: optional preferred coordinator group from caller.
  QueryExecutionClassification ClassifyQueryExecution(
      const std::string& query,
      uint64_t local_group,
      const std::vector<uint64_t>& initial_target_groups = {},
      uint64_t coordinator_group_hint = 0,
      bool has_coordinator_group_hint = false,
      Partitioner* partitioner_override = nullptr,
      uint64_t num_shards_override = 0,
      uint64_t num_groups_override = 0);

    // Build per-shard SQL fragments for scan-heavy parts of a query plan.
    // Each returned fragment can be executed independently on target_group.
    std::vector<ShardSubqueryFragment> DecomposeIntoShardSubqueries(
      const std::string& query,
      uint64_t local_group,
      bool &only_stitch,
      const std::vector<uint64_t>& initial_target_groups = {},
      Partitioner* partitioner_override = nullptr,
      uint64_t num_shards_override = 0,
      uint64_t num_groups_override = 0);

    // Extract equality join column pairs using the DBMS parser+translator
    // (no regex). Returned names are lower-cased and unqualified.
    std::vector<std::pair<std::string, std::string>> ExtractJoinEqualityPairs(
      const std::string& query,
      uint64_t local_group = 0);

  // Walks the plan's join predicates looking for column-comparison expressions
  // where: (a) both sides reference different tables, (b) the dependent table's
  // shard key is the predicate column, and (c) the source column's value isn't
  // statically known (i.e., not a literal-equality on that table elsewhere).
  void CollectUnresolvedCrossTableJoinKeys(
      const planner::AbstractPlan* plan,
      Partitioner* partitioner,
      std::vector<UnresolvedJoinDependency>& out);

 private:
  catalog::Catalog* catalog_;
    uint64_t left_probe_nlj_threshold_ = 512;
  Partitioner* server_partitioner_ = nullptr;
  uint64_t num_shards_ = 1;
  uint64_t num_groups_ = 1;

  // Profiling accumulators (thread-safe) — print mean every 1000 queries
  std::atomic<uint64_t> prof_parse_us_{0};
  std::atomic<uint64_t> prof_plan_us_{0};
  std::atomic<uint64_t> prof_exec_us_{0};
  std::atomic<uint64_t> prof_count_{0};

  // Helpers
  std::unique_ptr<planner::AbstractPlan> BuildPlanFromStatement(
      const hsql::SQLStatement* stmt, const VersionId& version_id,
      uint64_t local_group = 0);
  executor::ExecutionResult ExecutePlan(const planner::AbstractPlan* plan, const QueryContext& context, bool print_results);

  // Post-execution snapshot pass: walk version chains for only the rows
  // in the final result and populate the SnapshotManager.
  void PopulateSnapshotFromResult(
      const executor::ExecutionResult& exec_result,
      const QueryContext& context,
      pequinstore::SnapshotManager* snapshot_mgr,
      const pequinstore::read_prepared_pred* read_prepared_pred,
      size_t snapshot_prepared_k);

  void AccumulatePlanClassification(const planner::AbstractPlan* plan,
                                    QueryExecutionClassification& out) const;

    void CollectScanRoutingInputs(
      const planner::AbstractPlan* plan,
      std::vector<std::pair<std::string, std::string>>& scan_inputs,
      bool use_join_where_fallback = false) const;

    void InferRequiredGroupsFromPlan(
      const planner::AbstractPlan* plan,
      uint64_t local_group,
      Partitioner* partitioner,
      uint64_t num_shards,
      uint64_t num_groups,
      std::set<uint64_t>& required_groups) const;
};

}  // namespace pipeline
}  // namespace sharddb
