/***********************************************************************
 *
 * store/pequinstore/table_store_interface_sharded.h: 
 *      Implementation of a execution shim to sharded query engine backend.
 *
 **********************************************************************/

#ifndef _SHARDED_TABLESTORE_H_
#define _SHARDED_TABLESTORE_H_

#include "store/pequinstore/table_store_interface.h"
#include "lib/latency.h"
#include "lib/message.h"
#include <string>
#include <tuple>
#include <memory>
#include <atomic>
#include <cstdint>
#include <vector>
#include <utility>

class Partitioner;

// Forward declarations to avoid pulling in sharded engine headers
// (which have include-guard collisions with the Peloton query engine).
namespace sharddb {
namespace catalog { class Catalog; }
namespace pipeline { class ExecutionPipeline; struct ShardSubqueryFragment; }
namespace executor { class ExecutionResult; }
namespace type { enum class TypeId; }
}

namespace pequinstore {

struct PequinShardSubqueryFragment {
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

class ShardedTableStore : public TableStore {
 public:
    struct MergedRowSnapshotDigest {
        std::string txn_digest;
        uint64_t timestamp = 0;
        uint64_t client_id = 0;
        bool committed = true;
    };

  ShardedTableStore();
  ShardedTableStore(const QueryParameters *query_params, std::string &table_registry_path,
                    find_table_version &&find_table_version,
                    read_prepared_pred &&read_prepared_pred);
  ~ShardedTableStore() override;

        void ExecRaw(const std::string &sql_statement, bool skip_cache = true) override;

        void LoadTable(const std::string &load_statement, const std::string &txn_digest, const Timestamp &ts, const proto::CommittedProof *committedProof) override;

        //Execute a read query statement on the Table backend and return a query_result/proto (in serialized form) as well as a read set (managed by readSetMgr)
        std::string ExecReadQuery(const std::string &query_statement, const Timestamp &ts, QueryReadSetMgr &readSetMgr) override;

        // calls ExecReadQuery, for backwards compatibility with Pesto
        void ExecPointRead(const std::string &query_statement, std::string &enc_primary_key, const Timestamp &ts, proto::Write *write, const proto::CommittedProof* &committedProof) override;  
                            
        //Execute a point read on the Table backend and return a query_result/proto (in serialized form) as well as a commitProof (note, the read set is implicit)
        // void ExecPointRead(const std::string &query_statement, std::string &enc_primary_key, const Timestamp &ts, proto::Write *write, const proto::CommittedProof* &committedProof) override;  
                //Note: Could execute PointRead via ExecReadQuery (Eagerly) as well.
                // ExecPointRead should translate enc_primary_key into a query_statement to be exec by ExecReadQuery. (Alternatively: Could already send a Sql command from the client)

        //Apply a set of Table Writes (versioned row creations) to the Table backend
        bool ApplyTableWrite(const std::string &table_name, const TableWrite &table_write, const Timestamp &ts,
                const std::string &txn_digest, const proto::CommittedProof *commit_proof = nullptr, bool commit_or_prepare = true, bool forceMaterialize = false) override;

            ///https://www.postgresqltutorial.com/postgresql-tutorial/postgresql-upsert/ 
        void PurgeTableWrite(const std::string &table_name, const TableWrite &table_write, const Timestamp &ts, const std::string &txn_digest) override; 

        

        //Partially execute a read query statement (reconnaissance execution) and return the snapshot state (managed by ssMgr)
        void FindSnapshot(const std::string &query_statement, const Timestamp &ts, SnapshotManager &ssMgr, size_t snapshot_prepared_k = 1) override;

        std::string EagerExecAndSnapshot(const std::string &query_statement, const Timestamp &ts, SnapshotManager &ssMgr, QueryReadSetMgr &readSetMgr, size_t snapshot_prepared_k = 1) override;

        std::string ExecReadQueryOnMaterializedSnapshot(const std::string &query_statement, const Timestamp &ts, QueryReadSetMgr &readSetMgr,
            const google::protobuf::Map<std::string, proto::ReplicaList> &ss_txns) override;

        void SetRoutingContext(Partitioner *partitioner, uint64_t num_shards, uint64_t num_groups);

        std::vector<PequinShardSubqueryFragment> DecomposeIntoShardSubqueries(
            const std::string &query_statement,
            uint64_t local_group,
            bool &only_stitch,
            const std::vector<uint64_t> &initial_target_groups = {});

        // Extract lower-cased, unqualified equality join column pairs using
        // the DBMS parser+translator path (no regex).
        std::vector<std::pair<std::string, std::string>> ExtractJoinEqualityPairs(
            const std::string &query_statement,
            uint64_t local_group);

        // Positional (per-row) join alignment produced by the point-query dispatch path.
        // When supplied to MergeJoinPayloads, each driving row is joined against the
        // result of the point query issued for that exact row, avoiding a nested-loop join.
        struct PointQueryJoinAlignment {
            bool valid = false;
            std::string driving_table;                                   // table whose rows drove the point queries
            std::string deferred_table;                                  // probed (point-queried) table
            std::string driving_payload;                                 // single payload, one row per driving result row
            std::vector<std::vector<std::string>> deferred_payloads_by_row; // index = driving row -> point-query result payload(s)
        };

        bool MergeJoinPayloads(const std::string &original_query,
            const std::unordered_map<std::string, std::vector<std::string>> &table_payloads,
            std::string &merged_result, uint64_t local_group,
            const PointQueryJoinAlignment *aligned = nullptr);

        bool MergeShardResultsAndReExecute(
            const std::string &original_query,
            const std::unordered_map<std::string, std::vector<std::string>> &table_payloads,
            const Timestamp &query_ts,
            std::string &merged_result,
            std::shared_ptr<sharddb::pipeline::ExecutionPipeline> pipeline = nullptr);

        std::pair<std::shared_ptr<sharddb::catalog::Catalog>, std::shared_ptr<sharddb::pipeline::ExecutionPipeline>>
            CreateTempPipelineWithTables(const std::unordered_set<std::string> &table_names);

        // Returns PK and single-column secondary-index columns suitable for
        // point/probe lookup generation.
        bool GetProbeableLookupColumns(const std::string &table_name,
                                       std::vector<std::string> &columns_out);
        //TODO: in this read; only read if txn-id of tuple in snapshot. Allow to read "materialized" visibility

        //DEPRECATED:

        // //Materialize a snapshot on the Table backend and execute on said snapshot.
        // void MaterializeSnapshot(const std::string &query_id, const proto::MergedSnapshot &merged_ss, const std::set<proto::Transaction*> &ss_txns) override; 
        //         //Note: Not sure whether we should materialize full snapshot on demand, or continuously as we sync on Tx
        // std::string ExecReadOnSnapshot(const std::string &query_id, std::string &query_statement, const Timestamp &ts, QueryReadSetMgr &readSetMgr, bool abort_early = false) override;

    
    private:

        std::vector<Latency_t> readLats;
        std::vector<Latency_t> writeLats;
        std::vector<Latency_t> snapshotLats;

        // std::string unnamed_statement;
        // bool unnamed_variable;

        //Peloton DB singleton "table_backend"
		    // peloton::tcop::TrafficCop traffic_cop_;
		    // std::atomic_int counter_;
        // bool is_recycled_version_;

        //std::vector<peloton::tcop::TrafficCop*> traffic_cops;
        // moodycamel::ConcurrentQueue<std::pair<peloton::tcop::TrafficCop*, std::atomic_int*>> traffic_cops; //https://github.com/cameron314/concurrentqueue

        // std::pair<peloton::tcop::TrafficCop*, std::atomic_int*> GetUnusedTrafficCop();
        // void ReleaseTrafficCop(std::pair<peloton::tcop::TrafficCop*, std::atomic_int*> cop_pair);

        // int num_threads;
        // std::vector<std::pair<peloton::tcop::TrafficCop *, std::atomic_int *>> traffic_cops_;
        // std::pair<peloton::tcop::TrafficCop *, std::atomic_int *> GetCop();

        // std::shared_ptr<peloton::Statement> ParseAndPrepare(const std::string &query_statement, peloton::tcop::TrafficCop *tcop, bool skip_cache = false);

        //std::string TransformResult(std::vector<peloton::FieldInfo> &tuple_descriptor, std::vector<peloton::ResultValue> &result);
        // std::string TransformResult(peloton::ResultType &status, std::shared_ptr<peloton::Statement> statement, std::vector<peloton::ResultValue> &result);
        // void TransformPointResult(proto::Write *write, Timestamp &committed_timestamp, Timestamp &prepared_timestamp, std::shared_ptr<std::string> txn_dig, 
        //                             peloton::ResultType &status, std::vector<peloton::FieldInfo> &tuple_descriptor, std::vector<peloton::ResultValue> &result);
//  private:
        std::unique_ptr<sharddb::catalog::Catalog> catalog_;
        std::unique_ptr<sharddb::pipeline::ExecutionPipeline> pipeline_;
        
        // Helper to convert ExecutionResult to protobuf format
        std::string TransformResult(const sharddb::executor::ExecutionResult& exec_result);

        // Helper to convert a point read ExecutionResult into proto::Write fields
        // Analogous to Peloton's TransformPointResult.
        // The ExecutionResult should contain at most 2 rows:
        //   - The LAST row is the committed version (if present)
        //   - The FIRST row is the prepared version (if 2 rows present, otherwise same as committed)
        // Row metadata (IsCommitted, GetTxnDigest, GetCommitProof) is used to determine
        // which versions are committed vs prepared, and to set timestamps and proofs.
        void TransformPointResult(proto::Write *write,
                                  Timestamp &committed_timestamp,
                                  Timestamp &prepared_timestamp,
                                  std::shared_ptr<std::string> txn_dig,
                                  const sharddb::executor::ExecutionResult& exec_result);

        void RecordQueryProfile(const char *op_name, const std::string &query_text, uint64_t elapsed_us);

        // Profiling window accumulators.
        std::atomic<uint64_t> profiling_window_count_{0};
        std::atomic<uint64_t> profiling_window_total_us_{0};
        std::atomic<uint64_t> profiling_window_max_us_{0};
};

}  // namespace pequinstore

#endif  // _SHARDED_TABLESTORE_H_
