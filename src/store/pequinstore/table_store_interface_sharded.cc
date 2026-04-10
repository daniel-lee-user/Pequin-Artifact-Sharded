/***********************************************************************
 *
 * store/pequinstore/table_store_interface_sharded.cc: 
 *      Implementation of a execution shim to sharded query engine backend.
 *
 **********************************************************************/

#include "store/pequinstore/table_store_interface_sharded.h"
#include "store/pequinstore/sharded-query-engine/pipeline/execution_pipeline.h"
#include "store/pequinstore/sharded-query-engine/catalog/catalog.h"
#include "store/common/query_result/query_result_proto_builder.h"
#include "lib/assert.h"
#include <chrono>
#include <iostream>
#include <thread>

namespace pequinstore {

namespace {

std::string TruncateQueryForLog(const std::string &query, size_t max_len = 800) {
  if (query.size() <= max_len) {
    return query;
  }
  return query.substr(0, max_len) + " ...";
}

}

void ShardedTableStore::RecordQueryProfile(const char *op_name,
                                           const std::string &query_text,
                                           uint64_t elapsed_us) {
  if (!IsProfilingEnabled()) {
    return;
  }

  profiling_window_total_us_.fetch_add(elapsed_us, std::memory_order_relaxed);

  uint64_t cur_max = profiling_window_max_us_.load(std::memory_order_relaxed);
  while (elapsed_us > cur_max &&
         !profiling_window_max_us_.compare_exchange_weak(
             cur_max, elapsed_us, std::memory_order_relaxed, std::memory_order_relaxed)) {
  }

  uint64_t count = profiling_window_count_.fetch_add(1, std::memory_order_relaxed) + 1;

  const uint64_t slow_threshold_us = GetProfilingSlowQueryThresholdUs();
  if (slow_threshold_us > 0 && elapsed_us >= slow_threshold_us) {
    Warning("[Sharded Profiling] slow query op=%s latency=%.3f ms sql=\"%s\"",
            op_name,
            static_cast<double>(elapsed_us) / 1000.0,
            TruncateQueryForLog(query_text).c_str());
  }

  const uint64_t report_every = GetProfilingReportEvery() == 0 ? 1000 : GetProfilingReportEvery();
  if (count % report_every == 0) {
    uint64_t window_total_us = profiling_window_total_us_.exchange(0, std::memory_order_relaxed);
    uint64_t window_max_us = profiling_window_max_us_.exchange(0, std::memory_order_relaxed);
    uint64_t window_count = profiling_window_count_.exchange(0, std::memory_order_relaxed);
    if (window_count == 0) {
      window_count = report_every;
    }
    const double avg_ms = static_cast<double>(window_total_us) / static_cast<double>(window_count) / 1000.0;
    const double max_ms = static_cast<double>(window_max_us) / 1000.0;
    Warning("[Sharded Profiling] last %lu queries: avg=%.3f ms max=%.3f ms",
            window_count, avg_ms, max_ms);
  }
}

ShardedTableStore::ShardedTableStore() {
  // Initialize the catalog and execution pipeline
  catalog_ = std::make_unique<sharddb::catalog::Catalog>();
  pipeline_ = std::make_unique<sharddb::pipeline::ExecutionPipeline>(catalog_.get());

  // Initialize per-core latency arrays
  int num_cores = std::thread::hardware_concurrency();
  if (num_cores <= 0) num_cores = 1;
  for (int i = 0; i < num_cores; ++i) {
    Latency_t readLat, writeLat, snapshotLat;
    readLats.push_back(readLat);
    writeLats.push_back(writeLat);
    snapshotLats.push_back(snapshotLat);
    _Latency_Init(&readLats.back(), "read");
    _Latency_Init(&writeLats.back(), "write");
    _Latency_Init(&snapshotLats.back(), "snapshotting");
  }
  
  Notice("Instantiated Sharded Query Engine Table Store (default)");
}

ShardedTableStore::ShardedTableStore(const QueryParameters *query_params, std::string &table_registry_path,
                                     find_table_version &&find_table_version,
                                     read_prepared_pred &&read_prepared_pred)
    : TableStore(query_params, table_registry_path, std::move(find_table_version), std::move(read_prepared_pred)) {
  // Initialize the catalog and execution pipeline
  catalog_ = std::make_unique<sharddb::catalog::Catalog>();
  pipeline_ = std::make_unique<sharddb::pipeline::ExecutionPipeline>(catalog_.get(), query_params->leftProbeThreshold);
  
  // Initialize per-core latency arrays
  int num_cores = std::thread::hardware_concurrency();
  if (num_cores <= 0) num_cores = 1;
  for (int i = 0; i < num_cores; ++i) {
    Latency_t readLat, writeLat, snapshotLat;
    readLats.push_back(readLat);
    writeLats.push_back(writeLat);
    snapshotLats.push_back(snapshotLat);
    _Latency_Init(&readLats.back(), "read");
    _Latency_Init(&writeLats.back(), "write");
    _Latency_Init(&snapshotLats.back(), "snapshotting");
  }

  Notice("Instantiated Sharded Query Engine Table Store");
}

ShardedTableStore::~ShardedTableStore() {
  // Dump accumulated latency stats (matching Peloton's destructor)
  Latency_t sum_read;
  _Latency_Init(&sum_read, "total_read");
  for (unsigned int i = 0; i < readLats.size(); i++) {
    Latency_Sum(&sum_read, &readLats[i]);
  }
  Latency_t sum_write;
  _Latency_Init(&sum_write, "total_write");
  for (unsigned int i = 0; i < writeLats.size(); i++) {
    Latency_Sum(&sum_write, &writeLats[i]);
  }
  Latency_t sum_snapshot;
  _Latency_Init(&sum_snapshot, "total_snapshot");
  for (unsigned int i = 0; i < snapshotLats.size(); i++) {
    Latency_Sum(&sum_snapshot, &snapshotLats[i]);
  }
  //Note: If using eagerPlusSnapshot mode: total_readLat - total_snapshotLat = materializedReadLat

  Latency_Dump(&sum_read);
  Latency_Dump(&sum_write);
  Latency_Dump(&sum_snapshot);
}

void ShardedTableStore::ExecRaw(const std::string &sql_statement, bool skip_cache) {
  Debug("ExecRaw: %s", sql_statement.c_str());
  auto profile_start = std::chrono::steady_clock::now();
  
  try {
    // Execute with default timestamp and client_id, no force mat, don't print results
    pipeline_->ExecuteQuery(sql_statement, 1, 0, true, false, "", false, false);
    Debug("ExecRaw success");
  } catch (const std::exception& e) {
    Panic("ExecRaw failure: %s", e.what());
  }

  auto elapsed_us = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
      std::chrono::steady_clock::now() - profile_start).count());
  RecordQueryProfile("ExecRaw", sql_statement, elapsed_us);
}

std::string ShardedTableStore::ExecReadQuery(const std::string &query_statement, 
                                             const Timestamp &ts, 
                                             QueryReadSetMgr &readSetMgr) {
  Debug("ExecReadQuery: %s. TS: [%lu:%lu]", query_statement.c_str(), 
        ts.getTimestamp(), ts.getID());
  auto profile_start = std::chrono::steady_clock::now();
  
  try {
    // Execute query and get result object (no printing)
    auto exec_result = pipeline_->ExecuteReadQuery(
        query_statement, ts.getTimestamp(), ts.getID(), &readSetMgr);
    
    if (exec_result.IsError()) {
      Panic("Query execution failed: %s", exec_result.status.Message().c_str());
    }
    
    // Transform result to protobuf format
    Debug("read query exec result size: %lu", exec_result.result_rows.size());
    std::string result = TransformResult(exec_result);
    
    Debug("ExecReadQuery completed successfully");
    auto elapsed_us = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
      std::chrono::steady_clock::now() - profile_start).count());
    RecordQueryProfile("ExecReadQuery", query_statement, elapsed_us);
    return result;
    
  } catch (const std::exception& e) {
    Panic("ExecReadQuery failure: %s", e.what());
  }
  
  return "";  // Should never reach here
}

void ShardedTableStore::ExecPointRead(const std::string &query_statement, std::string &enc_primary_key, const Timestamp &ts, proto::Write *write, const proto::CommittedProof* &committedProof) {

  bool is_customer_read = query_statement.find("customer") != std::string::npos;
  
  // Client sends query statement, and expects a Query Result for the given key, a timestamp, and a proof (if it was a committed value it read).
  // Sending a query statement (even though it is a point request) allows us to handle complex Select operators (like Count, Max, or just some subset of
  // rows, etc) without additional parsing. Since the CC-store holds no data, the server would have to generate a statement anyways --> so it's easiest to
  // just send it from the client as is (rather than assembling it from the encoded key).

  // Note: Don't read TableVersion for PointReads -- they do not care about what other rows exist

  Debug("ExecPointRead for query statement: %s with Timestamp[%lu:%lu]", query_statement.c_str(), ts.getTimestamp(), ts.getID());
  auto profile_start = std::chrono::steady_clock::now();

  int core = sched_getcpu();
  Debug("Begin readLat on core: %d", core);
  Latency_Start(&readLats[core]);
  
  Timestamp committed_timestamp;
  Timestamp prepared_timestamp;
  std::shared_ptr<std::string> txn_dig(nullptr); // prepared dependency

  // committedProof is output-only: we retrieve it from the Row metadata after
  // execution, rather than feeding it into the pipeline.  Clear any incoming
  // value so callers cannot accidentally rely on stale data.
  committedProof = nullptr;

  try {
    // Execute point read query on the sharded engine.
    // Note: committedProof is NOT passed into the pipeline — it is extracted
    // from the Row's stored metadata (set at ApplyTableWrite/LoadTable time).
    auto exec_result = pipeline_->ExecutePointRead(
        query_statement, ts.getTimestamp(), ts.getID(), write);
    
    if (exec_result.IsError()) {
      Panic("PointRead query execution failed: %s", exec_result.status.Message().c_str());
    }
    Debug("exec result size for %s: %lu", query_statement.c_str(), exec_result.result_rows.size());

    // Extract timestamps from Row metadata if available
    // Walk through result rows and extract committed/prepared timestamps from the version store
    for (const auto& result_row : exec_result.result_rows) {
      if (result_row.IsRowPointer() && result_row.row_ptr) {
        if (result_row.row_ptr->IsCommitted()) {
          // Use the actual version timestamp stored on the row at insertion time
          committed_timestamp = result_row.row_ptr->GetVersionTimestamp();
          if (result_row.row_ptr->GetCommitProof()) {
            committedProof = result_row.row_ptr->GetCommitProof().get();
          }
        } else {
          // Prepared version - use actual version timestamp
          prepared_timestamp = result_row.row_ptr->GetVersionTimestamp();
          if (!result_row.row_ptr->GetTxnDigest().empty()) {
            txn_dig = std::make_shared<std::string>(result_row.row_ptr->GetTxnDigest());
          }
        }
      }
    }

    if (committedProof == nullptr) {
      Debug("The commit proof after executing point read is null");
    } else {
      Debug("ExecPointRead[%lu:%lu] committed ts is %lu, %lu", ts.getTimestamp(), ts.getID(),
            committed_timestamp.getTimestamp(), committed_timestamp.getID());
    }

    // Transform the execution result into proto::Write fields
    TransformPointResult(write, committed_timestamp, prepared_timestamp, txn_dig, exec_result);

    if (is_customer_read) {
      if (!write->has_committed_value()) {
        Panic("Point read to customer has no committed value. Has prep?: %d: %s", write->has_prepared_value(), query_statement.c_str());
      }
    }

  } catch (const std::exception& e) {
    Panic("ExecPointRead failure for statement %s: %s", query_statement.c_str(), e.what());
  }

  Debug("End readLat on core: %d", core);
  Latency_End(&readLats[core]);

  Debug("Finish ExecPointRead for query statement: %s with Timestamp[%lu:%lu]", query_statement.c_str(), ts.getTimestamp(), ts.getID());

  auto elapsed_us = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
      std::chrono::steady_clock::now() - profile_start).count());
  RecordQueryProfile("ExecPointRead", query_statement, elapsed_us);
}

bool ShardedTableStore::ApplyTableWrite(const std::string &table_name, 
                                        const TableWrite &table_write, 
                                        const Timestamp &ts, 
                                        const std::string &txn_digest,
                                        const proto::CommittedProof *commit_proof, 
                                        bool commit_or_prepare, 
                                        bool forceMaterialize) {
  Debug("ApplyTableWrite for table %s. TS: [%lu:%lu]. Commit: %d", 
        table_name.c_str(), ts.getTimestamp(), ts.getID(), commit_or_prepare);
  
  bool this_shard_has_writes = false;

  //return; //FIXME: REMOVE. Currently testing how much isolated impact this has.
                                        
  // Note: These are "no questions asked writes", i.e. they should always succeed/be applied, because they don't care about any semantics
  //  TODO: can add boolean to allow a use of this function that DOES respect Insert/Update/Delete semantics -- however those can just go through ExecRaw (and wait for the result)

  //if(forceMaterialize) Panic("shouldn't try to force mat in testing");

  // Ensure that ApplyTableWrite is synchronous -- i.e. only returns after all writes are applied. => currently this is achieved by waiting for the Write Result 
  // If we don't want to wait for the Write Result, then must call SetTableVersion as callback from within Peloton once it is done to set the TableVersion 
  //(Currently, it is being set right after ApplyTableWrite() returns)
  int core = sched_getcpu();
  Debug("Begin writeLat on core: %d", core);
  Latency_Start(&writeLats[core]);

  if (commit_or_prepare) { //TODO: Disable this check if validate proofs/sign messages is off.
    UW_ASSERT(commit_proof);
    Debug("Before timestamp asserts for apply table write");
    UW_ASSERT(ts == Timestamp(commit_proof->txn().timestamp()));
  }

  // UW_ASSERT(ts.getTimestamp() >= 0 && ts.getID() >= 0);
  Debug("Apply TableWrite[%s] for txn %s. TS [%lu:%lu]. Commit? %d. ForceMat? %d", table_name.c_str(), BytesToHex(txn_digest, 16).c_str(), ts.getTimestamp(), ts.getID(), commit_or_prepare, forceMaterialize);

  if (table_write.rows().empty()) return false;

  // Turn txn_digest into a shared_ptr, write everywhere it is needed.
  std::shared_ptr<std::string> txn_dig(std::make_shared<std::string>(txn_digest));

  std::vector<std::string> write_statements;
  //UW_ASSERT(write_statement.empty());
  //  std::string delete_statement; //empty if no deletes
  std::vector<std::string> delete_statements;

  sql_interpreter.GenerateTableWriteStatementsSingleRow(write_statements, delete_statements, table_name, table_write);

  // Debug("Delete statements: %s", fmt::join(delete_statements, "|"));


  // Execute Write Statement
  for (auto &write_statement : write_statements) { // TODO: Find a way to parallelize these statement calls (they don't conflict)
    this_shard_has_writes = true;
    auto statement_profile_start = std::chrono::steady_clock::now();

    //Notice("Write statement: %s", write_statement.substr(0, 1000).c_str());
    Debug("Write statement: %s", write_statement.substr(0, 1000).c_str());
    Debug("Txn %s is trying to %s with TS[%lu:%lu]", BytesToHex(txn_digest, 16).c_str(), commit_or_prepare? "commit" : "prepare" , ts.getTimestamp(), ts.getID());
    // counter_.store(1); // SetTrafficCopCounter();
    /*auto status = traffic_cop_.ExecuteWriteStatement(statement, param_values, unnamed, result_format, result, ts, txn_dig,commit_proof, commit_or_prepare, t_id);*/


    try {
      // Execute query and get result object (no printing)
      // Wrap raw pointer in non-owning shared_ptr (null deleter) for API compatibility
      std::shared_ptr<pequinstore::proto::CommittedProof> proof_ptr(
          const_cast<pequinstore::proto::CommittedProof*>(commit_proof), [](pequinstore::proto::CommittedProof*){});
      auto execution_result = pipeline_->ExecuteWrite(write_statement, ts.getTimestamp(), ts.getID(), commit_or_prepare, false, txn_digest, forceMaterialize, proof_ptr);

      if (execution_result.IsError()) {
        Panic("Query execution failed: %s", execution_result.status.Message().c_str());
      }

      Debug("ExecWrite completed successfully");

      auto elapsed_us = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
          std::chrono::steady_clock::now() - statement_profile_start).count());
      RecordQueryProfile("ApplyTableWrite[write]", write_statement, elapsed_us);
        
      } catch (const std::exception& e) {
        Panic("ExecWrite failure: %s", e.what());
      }
      // clock_gettime(CLOCK_MONOTONIC, &ts_start);
      // uint64_t microseconds_end = ts_start.tv_sec * 1000 * 1000 + ts_start.tv_nsec / 1000;
    
      // //Should not take more than 1 ms (already generous) to parse and prepare.
      // auto duration = microseconds_end - microseconds_start;
      // if(ts.getID() % 5 == 0){ //Print for every 6th client
      // //if(duration > 1000){
      //   Warning("ApplyTableWrite exceeded 1000us: %d", duration); 
      // }
  }
  // if (!delete_statement.empty()) {
  for (auto &delete_statement : delete_statements) { // TODO: Find a way to parallelize these statement calls (they don't conflict)
    this_shard_has_writes = true;
    auto statement_profile_start = std::chrono::steady_clock::now();

    //Notice("Delete statement: %s", delete_statement.c_str());
    Debug("Delete statement: %s. Commit/Prepare: %d", delete_statement.c_str(), commit_or_prepare);
    if(commit_or_prepare) UW_ASSERT(commit_proof);
    
    // counter_.store(1); // SetTrafficCopCounter();
    /*auto status = traffic_cop_.ExecuteWriteStatement( statement, param_values, unnamed, result_format, result, ts, txn_dig, commit_proof, commit_or_prepare);*/
    try {
      // Execute query and get result object (no printing)
      std::shared_ptr<pequinstore::proto::CommittedProof> proof_ptr(
          const_cast<pequinstore::proto::CommittedProof*>(commit_proof), [](pequinstore::proto::CommittedProof*){});
      auto execution_result = pipeline_->ExecuteWrite(delete_statement, ts.getTimestamp(), ts.getID(), commit_or_prepare, false, txn_digest, forceMaterialize, proof_ptr);

      if (execution_result.IsError()) {
        Panic("Query execution failed: %s", execution_result.status.Message().c_str());
      }

      Debug("ExecWrite completed successfully");

        auto elapsed_us = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
          std::chrono::steady_clock::now() - statement_profile_start).count());
        RecordQueryProfile("ApplyTableWrite[delete]", delete_statement, elapsed_us);
      
    } catch (const std::exception& e) {
        Panic("ExecWrite failure: %s", e.what());
    }
  }

  Debug("End writeLat on core: %d", core);
  // Debug("getCPU says on core: %d", sched_getcpu());
  // UW_ASSERT(core == sched_getcpu());
  Latency_End(&writeLats[core]);

  return this_shard_has_writes;
}

std::string ShardedTableStore::TransformResult(
    const sharddb::executor::ExecutionResult& exec_result) {

  Debug("Exec result size is %lu", exec_result.result_rows.size());
  
  // Build protobuf directly to avoid get_result()'s wasteful replacement alloc.
  SQLResultProto proto;
  
  // Add column names
  for (const auto& col_name : exec_result.column_names) {
    proto.add_column_names(col_name);
  }
  
  // Build projection map for correct column access on row_ptr results
  auto proj_map = exec_result.BuildProjectionMap();
  const size_t num_projected_cols = exec_result.column_names.size();

  // Join executor stores output as join tuples + metadata (zero-copy),
  // not in result_rows. Materialize here for client serialization.
  if (exec_result.IsJoinResult()) {
    auto materialized_rows = exec_result.MaterializeJoinResult();
    for (const auto& row_vals : materialized_rows) {
      RowProto* row = proto.add_rows();
      size_t cols_to_emit = std::min(num_projected_cols, row_vals.size());
      for (size_t i = 0; i < cols_to_emit; ++i) {
        FieldProto* field = row->add_fields();
        field->set_data(row_vals[i].ToString());
      }
    }
    return proto.SerializeAsString();
  }
  
  // Single-pass: serialize rows into protobuf
  for (const auto& result_row : exec_result.result_rows) {
    RowProto* row = proto.add_rows();
    for (size_t i = 0; i < num_projected_cols; ++i) {
      std::string value_str = exec_result.GetProjectedValue(result_row, i, proj_map).ToString();
      FieldProto* field = row->add_fields();
      field->set_data(std::move(value_str));
    }
  }
  
  // Return serialized protobuf (already sorted if ORDER BY was used)
  return proto.SerializeAsString();
}

/***
 * TransformPointResult
 * 
 * Analogous to Peloton's TransformPointResult.
 * Converts an ExecutionResult from a point read into proto::Write fields.
 *
 * In the sharded engine, the ExecutionResult contains row pointers (zero-copy)
 * from the versioned KV store. Each Row carries metadata:
 *   - IsCommitted(): whether this version is committed or prepared
 *   - GetTxnDigest(): the transaction digest that created this version
 *   - GetCommitProof(): the committed proof (for committed versions)
 *   - IsDeleted(): whether this version is a delete marker
 *
 * Convention (matching Peloton):
 *   - At most 2 result rows: one committed and one prepared.
 *   - If 2 rows: the FIRST is prepared, the LAST is committed.
 *   - If 1 row: it can be either committed or prepared (check metadata).
 *
 * The method serializes each version's column values into a QueryResultProto
 * protobuf string and sets the appropriate fields on the proto::Write:
 *   - committed_value, committed_timestamp  (+ proof is already set externally)
 *   - prepared_value, prepared_timestamp, prepared_txn_digest
 *
 * If a version is a delete (row exists but is deleted), the protobuf is still
 * serialized but empty (no rows added), matching Peloton's "d" marker behavior.
 ***/

// Helper: serialize one ResultRow into a QueryResultProto string.
// Deleted rows produce an empty protobuf (no data rows, matching Peloton "d" marker).
// Uses GetProjectedValue to correctly map projected column names to physical
// column indices, so this works for both SELECT * and partial projections.
//
// Takes a pre-built proto and proj_map to avoid repeated heap allocations.
// The caller must add column names and call SerializeAsString() only once.
static std::string SerializeResultRow(const sharddb::executor::ResultRow& result_row,
                                      const sharddb::executor::ExecutionResult& exec_result,
                                      const std::vector<int>& proj_map) {
  const auto& column_names = exec_result.column_names;
  const size_t num_cols = column_names.size();

  // Build the protobuf directly — avoid get_result()'s wasteful replacement alloc.
  SQLResultProto proto;
  for (const auto& col_name : column_names) {
    proto.add_column_names(col_name);
  }

  bool is_deleted = result_row.IsRowPointer() && result_row.row_ptr &&
                    result_row.row_ptr->IsDeleted();
  if (!is_deleted) {
    RowProto* row = proto.add_rows();
    for (size_t i = 0; i < num_cols; ++i) {
      std::string val = exec_result.GetProjectedValue(result_row, i, proj_map).ToString();
      UW_ASSERT(!val.empty());
      FieldProto* field = row->add_fields();
      field->set_data(std::move(val));
    }
  }
  Debug("SerializeResultRow: %zu cols, deleted=%d", num_cols, is_deleted);
  return proto.SerializeAsString();
}

void ShardedTableStore::TransformPointResult(proto::Write *write,
                                             Timestamp &committed_timestamp,
                                             Timestamp &prepared_timestamp,
                                             std::shared_ptr<std::string> txn_dig,
                                             const sharddb::executor::ExecutionResult& exec_result) {

  size_t num_rows = exec_result.result_rows.size();
  UW_ASSERT(num_rows <= 2);

  if (num_rows == 0) {
    Debug("No results from point read");
    write->clear_committed_value();
    write->clear_prepared_value();
    return;
  }

  // Convention: if 2 rows → [0]=prepared, [1]=committed.
  //             if 1 row  → check IsCommitted() on the Row metadata.
  //
  // committed_idx / prepared_idx are -1 when the corresponding version is absent.
  int committed_idx = -1;
  int prepared_idx  = -1;

  if (num_rows == 2) {
    prepared_idx  = 0;
    committed_idx = 1;
  } else {
    auto& row = exec_result.result_rows[0];
    if (row.IsRowPointer() && row.row_ptr && !row.row_ptr->IsCommitted()) {
      prepared_idx = 0;
    } else {
      committed_idx = 0;
    }
  }

  // Build projection map once for correct column mapping in serialization.
  auto proj_map = exec_result.BuildProjectionMap();

  // ---- Committed version ----
  if (committed_idx >= 0) {
    write->set_committed_value(
        SerializeResultRow(exec_result.result_rows[committed_idx], exec_result, proj_map));
    UW_ASSERT(write->has_committed_value());
    committed_timestamp.serialize(write->mutable_committed_timestamp());
  } else {
    write->clear_committed_value();
  }

  // ---- Prepared version ----
  if (prepared_idx >= 0) {
    auto& prep = exec_result.result_rows[prepared_idx];
    write->set_prepared_value(
        SerializeResultRow(prep, exec_result, proj_map));
    UW_ASSERT(write->has_prepared_value());
    prepared_timestamp.serialize(write->mutable_prepared_timestamp());

    // Set the prepared transaction digest
    if (prep.IsRowPointer() && prep.row_ptr &&
        !prep.row_ptr->GetTxnDigest().empty()) {
      write->set_prepared_txn_digest(prep.row_ptr->GetTxnDigest());
    } else if (txn_dig && !txn_dig->empty()) {
      write->set_prepared_txn_digest(*txn_dig);
    }
    UW_ASSERT(!write->prepared_txn_digest().empty());
  } else {
    write->clear_prepared_value();
  }

  Debug("Read Committed? %d. read Prepared? %d", write->has_committed_value(), write->has_prepared_value());
}

void ShardedTableStore::LoadTable(const std::string &load_statement, const std::string &txn_digest, const Timestamp &ts, const proto::CommittedProof *committedProof) {
  //TODO: Use txn digest shared ptr or just store as raw string?
  auto profile_start = std::chrono::steady_clock::now();
  int core = sched_getcpu();
  Debug("Begin writeLat on core: %d", core); //TODO: Change to Load Latency
  Latency_Start(&writeLats[core]);

  UW_ASSERT(ts == Timestamp(committedProof->txn().timestamp()));
  UW_ASSERT(ts.getTimestamp() == 0 && ts.getID() == 0); //loading genesis TS

  Debug("Load Table with genesis txn %s and statement %s. TS [%lu:%lu]", BytesToHex(txn_digest, 16).c_str(), load_statement.c_str(), ts.getTimestamp(), ts.getID());
  try {
    // Execute query and get result object (no printing)
    std::shared_ptr<pequinstore::proto::CommittedProof> proof_ptr(
        const_cast<pequinstore::proto::CommittedProof*>(committedProof), [](pequinstore::proto::CommittedProof*){});
    auto execution_result = pipeline_->ExecuteWrite(load_statement, ts.getTimestamp(), ts.getID(), true, false, txn_digest, false, proof_ptr);

    if (execution_result.IsError()) {
      Panic("Query execution failed: %s", execution_result.status.Message().c_str());
    }

    Debug("LoadTable completed successfully");
      
  } catch (const std::exception& e) {
    Panic("LoadTable failure: %s", e.what());
  }

  Debug("End writeLat on core: %d", core);
  // Debug("getCPU says on core: %d", sched_getcpu());
  // UW_ASSERT(core == sched_getcpu());
  Latency_End(&writeLats[core]);

  auto elapsed_us = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
      std::chrono::steady_clock::now() - profile_start).count());
  RecordQueryProfile("LoadTable", load_statement, elapsed_us);
}

void ShardedTableStore::PurgeTableWrite(const std::string &table_name, const TableWrite &table_write, const Timestamp &ts, const std::string &txn_digest) {
  Debug("Purge Txn[%s]", BytesToHex(txn_digest, 16).c_str());
  if (table_write.rows().empty())
    return;

  int core = sched_getcpu();
  Debug("Begin writeLat on core: %d", core);
  Latency_Start(&writeLats[core]);

  // Purge statement is a "special" INSERT statement executed with undo_delete=true.
  // The sharded query engine's InsertExecutor, when undo_delete=true, calls
  // Table::InsertRow with is_purge=true, which:
  //   1. Finds the EXISTING prepared version at the exact timestamp
  //   2. Verifies it is uncommitted (prepared) — refuses to purge committed versions
  //   3. Marks it as purged via MarkPurged() (in-place modification)
  //
  // This effectively "aborts" all previously prepared table writes for this txn.
  //
  // Note: Purging prepared inserts will not clean up index entries, i.e. the
  // aborted transaction may leave behind false positive index entries. This only
  // affects efficiency (wasted lookups) and not correctness.

  std::vector<std::string> purge_statements; // empty if no writes/deletes (i.e. nothing to abort)
  sql_interpreter.GenerateTablePurgeStatementsSingleRow(purge_statements, table_name, table_write);

  if (purge_statements.size() == 0) {
    Debug("No purge statement generated (no rows for this shard)");
    Latency_End(&writeLats[core]);
    return; // Nothing to undo.
  }
  for(auto &purge_statement : purge_statements) {
    auto statement_profile_start = std::chrono::steady_clock::now();

    Debug("Purge statement: %s", purge_statement.c_str());

    try {
      // Execute the INSERT statement with undo_delete=true (purge mode).
      // committed=false because we are purging prepared (uncommitted) versions.
      // No commit_proof needed for purge operations.
      auto execution_result = pipeline_->ExecuteWrite(
          purge_statement, ts.getTimestamp(), ts.getID(),
          /*committed=*/false, /*undo_delete=*/true, txn_digest, /*force_mat=*/false,
          /*commit_proof=*/nullptr);

      if (execution_result.IsError()) {
        Debug("Purge failure: %s", execution_result.status.Message().c_str());
      } else {
        Debug("Purge successful: %zu row(s) purged", execution_result.rows_affected);
      }

      auto elapsed_us = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
          std::chrono::steady_clock::now() - statement_profile_start).count());
      RecordQueryProfile("PurgeTableWrite", purge_statement, elapsed_us);

    } catch (const std::exception& e) {
      // Purge failures are non-fatal — the version may have already been purged
      // or committed by the time we try. Log and continue.
      Debug("Purge exception (non-fatal): %s", e.what());
    }
  }

  Debug("End writeLat on core: %d", core);
  Latency_End(&writeLats[core]);
}

//Partially execute a read query statement (reconnaissance execution) and return the snapshot state (managed by ssMgr)
void ShardedTableStore::FindSnapshot(const std::string &query_statement, const Timestamp &ts, SnapshotManager &ssMgr, size_t snapshot_prepared_k) {
  Debug("Execute FindSnapshot: %s. TS: [%lu:%lu]", query_statement.c_str(), ts.getTimestamp(), ts.getID());
  auto profile_start = std::chrono::steady_clock::now();

  int core = sched_getcpu();
  Debug("Begin snapshotLat on core: %d", core);
  Latency_Start(&snapshotLats[core]);

  // Execute the query through the sharded pipeline in FindSnapshot mode.
  // The executors (seq_scan, index_scan) will walk version chains and
  // populate the SnapshotManager with committed/prepared txn digests.
  try {
    auto result = pipeline_->ExecuteFindSnapshot(
        query_statement,
        ts.getTimestamp(),
        ts.getID(),
        &ssMgr,
        &this->can_read_prepared,
        snapshot_prepared_k);
    if (!result.IsSuccess()) {
      Debug("FindSnapshot execution failed for: %s", query_statement.c_str());
    }
  } catch (const std::exception& e) {
    Panic("LoadTable failure: %s", e.what());
  }
  

  // Note: Don't need to return a result — the snapshot state is captured in ssMgr.

  Debug("End snapshotLat on core: %d", core);
  Latency_End(&snapshotLats[core]);

  auto elapsed_us = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
      std::chrono::steady_clock::now() - profile_start).count());
  RecordQueryProfile("FindSnapshot", query_statement, elapsed_us);
}

std::string ShardedTableStore::EagerExecAndSnapshot(const std::string &query_statement, const Timestamp &ts, SnapshotManager &ssMgr, QueryReadSetMgr &readSetMgr, size_t snapshot_prepared_k) {
  // Perform EagerRead + FindSnapshot in one go.
  // The scan executors walk the version chain once, simultaneously:
  //   1. Collecting txn digests into the SnapshotManager
  //   2. Producing query result rows
  //   3. Populating the read set via QueryReadSetMgr
  Debug("Execute EagerExecAndSnapshot: %s. TS: [%lu:%lu]", query_statement.c_str(), ts.getTimestamp(), ts.getID());
  auto profile_start = std::chrono::steady_clock::now();

  int core = sched_getcpu();
  Debug("Begin readLat and snapshotLat on core: %d", core);
  Latency_Start(&readLats[core]);
  Latency_Start(&snapshotLats[core]);

  std::string result;

  try {
    auto exec_result = pipeline_->ExecuteEagerExecAndSnapshot(
        query_statement,
        ts.getTimestamp(),
        ts.getID(),
        &readSetMgr,
        &ssMgr,
        &this->can_read_prepared,
        snapshot_prepared_k);
    if (exec_result.IsError()) {
      Panic("EagerExecAndSnapshot execution failed: %s", exec_result.status.Message().c_str());
    }

    // Transform result to protobuf format
    result = TransformResult(exec_result);

    Debug("EagerExecAndSnapshot completed successfully");

  } catch (const std::exception& e) {
    Panic("EagerExecAndSnapshot failure: %s", e.what());
  }

  Debug("End readLat and snapshotLat on core: %d", core);
  Latency_End(&readLats[core]);
  Latency_End(&snapshotLats[core]);

  Debug("Finish Execute EagerExecAndSnapshot: %s. TS: [%lu:%lu]", query_statement.c_str(), ts.getTimestamp(), ts.getID());
  auto elapsed_us = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
      std::chrono::steady_clock::now() - profile_start).count());
  RecordQueryProfile("EagerExecAndSnapshot", query_statement, elapsed_us);
  return result;
}

std::string ShardedTableStore::ExecReadQueryOnMaterializedSnapshot(const std::string &query_statement, const Timestamp &ts, QueryReadSetMgr &readSetMgr,
    const google::protobuf::Map<std::string, proto::ReplicaList> &ss_txns) {
  // Perform a read on a materialized snapshot.
  // Visibility is determined by the snapshot set (ss_txns):
  //   - Committed versions are always visible
  //   - Prepared / force-materialized versions are visible only if their
  //     txn_digest appears as a key in ss_txns
  Debug("Execute ExecReadQueryOnMaterializedSnapshot: %s. TS: [%lu:%lu]", query_statement.c_str(), ts.getTimestamp(), ts.getID());
  auto profile_start = std::chrono::steady_clock::now();

  int core = sched_getcpu();
  Debug("Begin readLat on core: %d", core);
  Latency_Start(&readLats[core]);

  std::string result;

  try {
    auto exec_result = pipeline_->ExecuteReadOnMaterializedSnapshot(
        query_statement,
        ts.getTimestamp(),
        ts.getID(),
        &readSetMgr,
        &ss_txns);

    if (exec_result.IsError()) {
      Panic("ExecReadQueryOnMaterializedSnapshot execution failed: %s", exec_result.status.Message().c_str());
    }

    // Transform result to protobuf format
    result = TransformResult(exec_result);

    Debug("ExecReadQueryOnMaterializedSnapshot completed successfully");

  } catch (const std::exception& e) {
    Panic("ExecReadQueryOnMaterializedSnapshot failure: %s", e.what());
  }

  Debug("End readLat on core: %d", core);
  Latency_End(&readLats[core]);

  auto elapsed_us = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
      std::chrono::steady_clock::now() - profile_start).count());
  RecordQueryProfile("ExecReadQueryOnMaterializedSnapshot", query_statement, elapsed_us);

  return result;
}


}  // namespace pequinstore
