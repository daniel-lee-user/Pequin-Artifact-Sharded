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
#include "store/pequinstore/sharded-query-engine/parser/sql_parser_adapter.h"
#include <algorithm>
#include <cctype>
#include <chrono>
#include <iostream>
#include <numeric>
#include <thread>
#include <unordered_map>
#include <set>
#include <sstream>

namespace pequinstore {

namespace {

std::string TruncateQueryForLog(const std::string &query, size_t max_len = 800) {
  if (query.size() <= max_len) {
    return query;
  }
  return query.substr(0, max_len) + " ...";
}

uint64_t NowMonotonicMicrosInterface() {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return static_cast<uint64_t>(ts.tv_sec) * 1000 * 1000 +
           static_cast<uint64_t>(ts.tv_nsec / 1000);
}


// std::string TruncateValueForLog(const std::string &value, size_t max_len = 64) {
//   if (value.size() <= max_len) {
//     return value;
//   }
//   return value.substr(0, max_len) + "...";
// }

// std::string SummarizeSerializedSqlResultForLog(const std::string &payload,
//                                                size_t max_rows = 2,
//                                                size_t max_cols = 6) {
//   SQLResult parsed;
//   if (!parsed.ParseFromString(payload)) {
//     return "parse=failed";
//   }

//   std::ostringstream ss;
//   ss << "parse=ok rows=" << parsed.rows_size() << " cols=" << parsed.column_names_size();
//   const size_t row_limit = std::min(max_rows, static_cast<size_t>(parsed.rows_size()));
//   for (size_t r = 0; r < row_limit; ++r) {
//     const auto &row = parsed.rows(static_cast<int>(r));
//     ss << " sample_row" << r << "={";
//     const size_t col_limit = std::min(max_cols, static_cast<size_t>(row.fields_size()));
//     for (size_t c = 0; c < col_limit; ++c) {
//       if (c > 0) ss << ",";
//       const std::string col_name = (c < static_cast<size_t>(parsed.column_names_size()))
//           ? parsed.column_names(static_cast<int>(c))
//           : ("col" + std::to_string(c));
//       ss << col_name << "=" << TruncateValueForLog(row.fields(static_cast<int>(c)).data());
//     }
//     if (static_cast<size_t>(row.fields_size()) > col_limit) {
//       ss << ",...";
//     }
//     ss << "}";
//   }
//   return ss.str();
// }

// std::string SummarizeExecutionResultForLog(const sharddb::executor::ExecutionResult &exec_result,
//                                            size_t max_rows = 2,
//                                            size_t max_cols = 8) {
//   std::ostringstream ss;
//   ss << "rows=" << exec_result.result_rows.size()
//      << " cols=" << exec_result.column_names.size()
//      << " is_join=" << (exec_result.IsJoinResult() ? 1 : 0);

//   if (exec_result.IsJoinResult()) {
//     const auto materialized_rows = exec_result.MaterializeJoinResult();
//     ss << " join_rows=" << materialized_rows.size();
//     const size_t row_limit = std::min(max_rows, materialized_rows.size());
//     for (size_t r = 0; r < row_limit; ++r) {
//       ss << " sample_row" << r << "={";
//       const size_t col_limit = std::min(max_cols, materialized_rows[r].size());
//       for (size_t c = 0; c < col_limit; ++c) {
//         if (c > 0) ss << ",";
//         const std::string col_name = (c < exec_result.column_names.size())
//             ? exec_result.column_names[c]
//             : ("col" + std::to_string(c));
//         ss << col_name << "=" << TruncateValueForLog(materialized_rows[r][c].ToString());
//       }
//       if (materialized_rows[r].size() > col_limit) {
//         ss << ",...";
//       }
//       ss << "}";
//     }
//     return ss.str();
//   }

//   const auto proj_map = exec_result.BuildProjectionMap();
//   const size_t row_limit = std::min(max_rows, exec_result.result_rows.size());
//   const size_t col_limit = std::min(max_cols, exec_result.column_names.size());
//   for (size_t r = 0; r < row_limit; ++r) {
//     ss << " sample_row" << r << "={";
//     for (size_t c = 0; c < col_limit; ++c) {
//       if (c > 0) ss << ",";
//       ss << exec_result.column_names[c] << "="
//          << TruncateValueForLog(exec_result.GetProjectedValue(exec_result.result_rows[r], c, proj_map).ToString());
//     }
//     if (exec_result.column_names.size() > col_limit) {
//       ss << ",...";
//     }
//     ss << "}";
//   }
//   return ss.str();
// }

std::string ToLowerCopy(const std::string &s) {
  std::string out = s;
  std::transform(out.begin(), out.end(), out.begin(), [](unsigned char c) {
    return static_cast<char>(std::tolower(c));
  });
  return out;
}

bool ContainsCaseInsensitive(const std::string &haystack, const std::string &needle) {
  if (needle.empty()) return true;
  return ToLowerCopy(haystack).find(ToLowerCopy(needle)) != std::string::npos;
}

std::string EscapeSqlString(const std::string &in) {
  std::string out;
  out.reserve(in.size() + 8);
  for (char c : in) {
    if (c == '\'') out += "''";
    else out.push_back(c);
  }
  return out;
}

// std::string EncodeBytesAsHex(const std::string &bytes) {
//   return BytesToHex(bytes, bytes.size());
// }

// bool IsIdentChar(char c) {
//   return std::isalnum(static_cast<unsigned char>(c)) || c == '_';
// }

// std::string ReplaceIdentifierToken(const std::string &sql,
//                                    const std::string &ident,
//                                    const std::string &replacement) {
//   if (ident.empty()) return sql;
//   std::string out;
//   out.reserve(sql.size() + 32);
//   size_t i = 0;
//   while (i < sql.size()) {
//     if (i + ident.size() <= sql.size() &&
//         sql.compare(i, ident.size(), ident) == 0) {
//       char prev = (i == 0) ? '\0' : sql[i - 1];
//       char next = (i + ident.size() < sql.size()) ? sql[i + ident.size()] : '\0';
//       if (!IsIdentChar(prev) && !IsIdentChar(next)) {
//         out += replacement;
//         i += ident.size();
//         continue;
//       }
//     }
//     out.push_back(sql[i]);
//     ++i;
//   }
//   return out;
// }

// std::string RewriteQueryWithTempTables(
//     const std::string &query,
//     const std::unordered_map<std::string, std::string> &table_to_temp) {
//   std::string rewritten = query;
//   for (const auto &entry : table_to_temp) {
//     rewritten = ReplaceIdentifierToken(rewritten, entry.first, entry.second);
//   }
//   return rewritten;
// }

// bool ReadSetContainsTimestamp(const proto::ReadSet *query_read_set,
//                               const Timestamp &version_ts) {
//   if (query_read_set == nullptr) {
//     return false;
//   }

//   for (const auto &read_msg : query_read_set->read_set()) {
//     if (!read_msg.has_readtime()) {
//       continue;
//     }
//     if (read_msg.readtime().timestamp() == version_ts.getTimestamp() &&
//         read_msg.readtime().id() == version_ts.getID()) {
//       return true;
//     }
//   }
//   return false;
// }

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

void ShardedTableStore::SetRoutingContext(Partitioner *partitioner,
                                          uint64_t num_shards,
                                          uint64_t num_groups) {
  pipeline_ = std::make_unique<sharddb::pipeline::ExecutionPipeline>(
      catalog_.get(),
      query_params ? query_params->leftProbeThreshold : 512,
      partitioner,
      num_shards,
      num_groups);
}

std::vector<PequinShardSubqueryFragment> ShardedTableStore::DecomposeIntoShardSubqueries(
    const std::string &query_statement,
    uint64_t local_group,
    bool &only_stitch,
    const std::vector<uint64_t> &initial_target_groups) {
  std::vector<PequinShardSubqueryFragment> out;
  if (!pipeline_) {
    return out;
  }
  // const bool has_in_predicate = ContainsCaseInsensitive(query_statement, " in (");
  // if (has_in_predicate) {
  //   Debug("[Sharded Parse Debug] DecomposeIntoShardSubqueries called with IN predicate. local_group=%lu sql=\"%s\"",
  //           local_group,
  //           TruncateQueryForLog(query_statement).c_str());
  // }
  auto fragments = pipeline_->DecomposeIntoShardSubqueries(
      query_statement, local_group, only_stitch, initial_target_groups);
  out.reserve(fragments.size());
  // Debug("Fragments size is %lu", fragments.size());
  for (const auto &fragment : fragments) {
    // Debug("Query %s added to shard subquery fragment for group %lu", fragment.sql.c_str(), fragment.target_group);
    Debug("[Sharded Parse Debug] Decomposed fragment for group %lu sql=\"%s\"",
            fragment.target_group,
            TruncateQueryForLog(fragment.sql).c_str());
    PequinShardSubqueryFragment f;
    f.target_group = fragment.target_group;
    f.table_name = fragment.table_name;
    f.sql = fragment.sql;
    f.dependency_source_tables = fragment.dependency_source_tables;
    f.depends_on = fragment.depends_on;
    f.dependency_columns = fragment.dependency_columns;
    f.dependent_predicate_column = fragment.dependent_predicate_column;
    f.dependent_predicate_columns = fragment.dependent_predicate_columns;
    out.emplace_back(f);
  }
  // if (has_in_predicate) {
  //   Debug("[Sharded Parse Debug] IN predicate decompose produced %zu fragment(s)", out.size());
  //   for (size_t i = 0; i < out.size() && i < 6; ++i) {
  //     Debug("[Sharded Parse Debug] fragment[%zu]: target_group=%lu table=%s sql=\"%s\"",
  //             i,
  //             std::get<0>(out[i]),
  //             std::get<1>(out[i]).c_str(),
  //             TruncateQueryForLog(std::get<2>(out[i])).c_str());
  //   }
  // }
  return out;
}

std::vector<std::pair<std::string, std::string>> ShardedTableStore::ExtractJoinEqualityPairs(
    const std::string &query_statement,
    uint64_t local_group) {
  if (!pipeline_) {
    return {};
  }
  return pipeline_->ExtractJoinEqualityPairs(query_statement, local_group);
}

bool ShardedTableStore::MergeShardResultsAndReExecute(
    const std::string &original_query,
    const std::unordered_map<std::string, std::vector<std::string>> &table_payloads,
    const Timestamp &query_ts,
    std::string &merged_result, 
    std::shared_ptr<sharddb::pipeline::ExecutionPipeline> pipeline) {
  if (table_payloads.empty()) {
    Warning("table payloads is empty");
    return false;
  }

  std::shared_ptr<sharddb::pipeline::ExecutionPipeline> active_pipeline = nullptr;
  std::shared_ptr<sharddb::catalog::Catalog> active_catalog = nullptr;

  if (!pipeline) {
      std::unordered_set<std::string> tables;

      for (const auto &entry : table_payloads) {
          tables.insert(entry.first);
      }
      
      auto pipelineInfo = CreateTempPipelineWithTables(tables);

      active_catalog = pipelineInfo.first;
      active_pipeline = pipelineInfo.second;
  } else {
      active_pipeline = pipeline;
  }

  // auto tmp_catalog = std::make_unique<sharddb::catalog::Catalog>();
  const uint64_t start_merge = NowMonotonicMicrosInterface();

  Debug("[Sharded Merge Debug] Starting merge+reexec. original_sql=\"%s\" input_payloads=%zu",
          TruncateQueryForLog(original_query).c_str(),
          table_payloads.size());

  for (const auto &entry : table_payloads) {
    const std::string &table_name = entry.first;
    for (const std::string &payload : entry.second) {
      if (table_name.empty() || payload.empty()) {
        Warning("[Sharded Merge Debug] Invalid table payload entry. table=\"%s\" payload_empty=%d",
                table_name.c_str(),
                payload.empty() ? 1 : 0);
        return false;
      }

      // Debug("[Sharded Merge Debug] Input payload for table=%s %s",
      //         table_name.c_str(),
      //         SummarizeSerializedSqlResultForLog(payload).c_str());

      SQLResult parsed;

      if (!parsed.ParseFromString(payload)) {
        Warning("[Sharded Merge Debug] Failed to parse serialized payload for table=%s",
                table_name.c_str());
        return false;
      }

      if (parsed.column_names_size() == 0) {
        Debug("[Sharded Merge Debug] Skipping table=%s due to empty column list", table_name.c_str());
        continue;
      }

      // size_t inserted_rows = 0;
      // size_t duplicate_pk_rows = 0;
      if(parsed.rows().size() > 100) {
        Warning("parsed rows size is %lu for table %s", parsed.rows().size(), table_name.c_str());
      }

      for (const auto &row : parsed.rows()) {
        std::string dml = "INSERT INTO " + table_name + " VALUES (";
        for (int i = 0; i < row.fields_size(); ++i) {
          if (i > 0) dml += ", ";
          dml += "'" + EscapeSqlString(row.fields(i).data()) + "'";
        }
        dml += ");";

        // if(!row.has_source_txn_timestamp() || !row.has_source_txn_id() || (!row.has_source_txn_digest() && !row.has_source_txn_committed())) {
        //   Warning("has source ts %i has source id %i has source digest %i",
        //     row.has_source_txn_timestamp(), row.has_source_txn_id(), (row.has_source_txn_digest() || row.has_source_txn_committed()));
        //   Warning("Query is %s", original_query.c_str());
        // }
        try {
        // Preserve source txn metadata in row-version fields so merged
        // snapshot extraction can reuse standard row metadata.
          active_pipeline->ExecuteQuery(dml,
            query_ts.getTimestamp(), query_ts.getID(), true, false, "", false, false);
          // inserted_rows++;
        } catch (const std::exception &e) {
          const std::string msg = e.what();
          const bool duplicate_pk =
              ContainsCaseInsensitive(msg, "duplicate") ||
              ContainsCaseInsensitive(msg, "primary key") ||
              ContainsCaseInsensitive(msg, "unique");
          if (!duplicate_pk) {
            Warning("[Sharded Merge Debug] Temp table insert failed: table=%s sql=\"%s\" err=\"%s\"",
                    table_name.c_str(),
                    TruncateQueryForLog(dml).c_str(),
                    TruncateQueryForLog(msg).c_str());
            return false;
          }
        }
      }
    }
  }

  // if (tables_created.empty()) {
  //   Warning("no tables created in merge");
  //   return false;
  // }
  const int64_t finish_prep = NowMonotonicMicrosInterface();
  auto duration1 = finish_prep - start_merge;
  if(duration1 > 1000) {
    Warning("[Sharded Merge Debug] Starting merge+reexec. original_sql=\"%s\" input_payloads=%zu",
          TruncateQueryForLog(original_query).c_str(),
          table_payloads.size());
    Warning("Duration for create table and merge is %lu", duration1);
  }

  // const std::string rewritten = RewriteQueryWithTempTables(original_query, table_to_temp);
    Debug("[Sharded Merge Debug] Merge SQL=\"%s\"",
      TruncateQueryForLog(original_query).c_str());
  auto final_result = active_pipeline->ExecuteQuery(
      original_query,
      query_ts.getTimestamp(),
      static_cast<uint32_t>(query_ts.getID()), true, false, "", false, false);
  if (final_result.IsError()) {
      Warning("[Sharded Merge Debug] Re-exec failed. status=%s",
        final_result.status.Message().c_str());
    return false;
  }

    // Debug("[Sharded Merge Debug] Re-exec result summary: %s",
    //   SummarizeExecutionResultForLog(final_result).c_str());
  const int64_t transform_start = NowMonotonicMicrosInterface();
  auto duration2 = transform_start - finish_prep;
  if(duration2 > 1000) {
    Warning("merge execute result took %lu time for query %s", duration2, original_query.c_str());
  }
  merged_result = TransformResult(final_result);
  auto duration3 = NowMonotonicMicrosInterface() - transform_start;
  if(duration3 > 1000) {
    Warning("Transform result took %lu time", duration3);
  }
  // if (merged_row_digests != nullptr) {
  //   merged_row_digests->clear();
  //   std::unordered_set<std::string> seen;

  //   //TODO: For the snapshot rows, I should indicate which results come from the replica itself and which come from other shards, then handle it respectively in snapshot_mgr.cc at the client side.
  //   // Currently all txn digests are coming from the coordinator shard, which runs into issues when running sync and the replica doesn't have the txns (on the optimistic path)
  //   // Would have to materialize txns in snapshot from other shards.
  //   for (const auto &src : final_result.snapshot_source_rows) {
  //     if (src.table == nullptr || src.primary_key.empty()) {
  //       continue;
  //     }

  //     auto temp_row = src.table->LookupByKey(
  //         src.primary_key,
  //         sharddb::VersionId(query_ts.getTimestamp(), query_ts.getID()),
  //         true);
  //     if (!temp_row) {
  //       continue;
  //     }

  //     const std::string txn_digest = temp_row->GetTxnDigest();
  //     if (txn_digest.empty()) {
  //       continue;
  //     }

  //     const Timestamp &row_ts = temp_row->GetVersionTimestamp();
  //     const uint64_t txn_ts = row_ts.getTimestamp();
  //     const uint64_t txn_id = row_ts.getID();
  //     const bool committed = temp_row->IsCommitted();
  //     const std::string txn_digest_hex = EncodeBytesAsHex(txn_digest);

  //     const std::string dedup_key = txn_digest_hex + "|" + std::to_string(txn_ts) + "|" +
  //         std::to_string(txn_id) + "|" + (committed ? "1" : "0");
  //     if (!seen.insert(dedup_key).second) {
  //       continue;
  //     }

  //     merged_row_digests->push_back(MergedRowSnapshotDigest{txn_digest, txn_ts, txn_id, committed});
  //     if (snapshot_mgr != nullptr) {
  //       snapshot_mgr->AddToLocalSnapshot(txn_digest, txn_ts, txn_id, committed);
  //     }
  //   }

  //   Debug("[Sharded Merge Debug] Collected merged-row snapshot digests: count=%zu",
  //           merged_row_digests->size());
  // }

    // Debug("[Sharded Merge Debug] Serialized merged result summary: %s",
    //   SummarizeSerializedSqlResultForLog(merged_result).c_str());
  return true;
}

std::pair<std::shared_ptr<sharddb::catalog::Catalog>, std::shared_ptr<sharddb::pipeline::ExecutionPipeline>>
   ShardedTableStore::CreateTempPipelineWithTables(const std::unordered_set<std::string> &table_names) {
  auto tmp_catalog = std::make_shared<sharddb::catalog::Catalog>();
  auto tmp_pipeline = std::make_shared<sharddb::pipeline::ExecutionPipeline>(
      tmp_catalog.get(),
      query_params ? query_params->leftProbeThreshold : 512);

  if (!catalog_) {
    return {std::move(tmp_catalog), std::move(tmp_pipeline)};
  }

  for (const std::string &table_name : table_names) {
    auto *source_entry = catalog_->GetTable(table_name);
    if (!source_entry || !source_entry->GetSchema()) {
      continue;
    }

    const auto *source_schema = source_entry->GetSchema();
    const auto &columns = source_schema->GetColumns();
    const auto &pk_cols = source_entry->GetPrimaryKeyColumns();

    std::string ddl = "CREATE TABLE " + table_name + "(";
    for (size_t i = 0; i < columns.size(); ++i) {
      if (i > 0) ddl += ", ";
      ddl += columns[i].name + " TEXT";
    }

    std::vector<std::string> valid_pk_cols;
    for (uint32_t pk_idx : pk_cols) {
      if (pk_idx < columns.size()) {
        valid_pk_cols.push_back(columns[pk_idx].name);
      }
    }

    if (!valid_pk_cols.empty()) {
      ddl += ", PRIMARY KEY (";
      for (size_t i = 0; i < valid_pk_cols.size(); ++i) {
        if (i > 0) ddl += ", ";
        ddl += valid_pk_cols[i];
      }
      ddl += ")";
    }
    ddl += ");";

    tmp_pipeline->ExecuteQuery(ddl, 1, 0, true, false, "", false, false);
    Debug("[Sharded Merge Debug] Created temp table: source_table=%s ddl=\"%s\"",
            table_name.c_str(), ddl.c_str());
  }

  return std::make_pair(std::move(tmp_catalog), std::move(tmp_pipeline));
}

bool ShardedTableStore::GetProbeableLookupColumns(const std::string &table_name,
                                                  std::vector<std::string> &columns_out) {
  columns_out.clear();
  if (!catalog_) {
    return false;
  }

  auto *entry = catalog_->GetTable(table_name);
  if (!entry || !entry->GetSchema()) {
    return false;
  }

  std::set<std::string> cols;
  const auto *schema = entry->GetSchema();
  for (uint32_t pk_col : entry->GetPrimaryKeyColumns()) {
    if (pk_col < schema->GetColumnCount()) {
      cols.insert(schema->GetColumnName(static_cast<int>(pk_col)));
    }
  }

  for (const auto &idx_entry : entry->GetAllIndexes()) {
    const auto &idx_cols = idx_entry.second->GetIndexedColumns();
    if (idx_cols.size() != 1) {
      continue;
    }
    uint32_t c = idx_cols.front();
    if (c < schema->GetColumnCount()) {
      cols.insert(schema->GetColumnName(static_cast<int>(c)));
    }
  }

  columns_out.assign(cols.begin(), cols.end());
  return !columns_out.empty();
}

std::string ShardedTableStore::ExecReadQuery(const std::string &query_statement, 
                                             const Timestamp &ts, 
                                             QueryReadSetMgr &readSetMgr) {
  Debug("ExecReadQuery: %s. TS: [%lu:%lu]", query_statement.c_str(), 
        ts.getTimestamp(), ts.getID());
  // const bool has_in_predicate = ContainsCaseInsensitive(query_statement, " in (");
  // if (has_in_predicate) {
  //   Debug("[Sharded Parse Debug] ExecReadQuery received IN predicate SQL. ts=[%lu:%lu] sql=\"%s\"",
  //           ts.getTimestamp(),
  //           ts.getID(),
  //           TruncateQueryForLog(query_statement).c_str());
  // }
  auto profile_start = std::chrono::steady_clock::now();
  
  try {
    // Execute query and get result object (no printing)
    auto exec_result = pipeline_->ExecuteReadQuery(
        query_statement, ts.getTimestamp(), ts.getID(), &readSetMgr);
    
    if (exec_result.IsError()) {
      Panic("Query execution failed: %s", exec_result.status.Message().c_str());
    }

    // if (has_in_predicate) {
    //   Debug("[Sharded Parse Debug] ExecReadQuery IN predicate execution succeeded. rows=%zu",
    //           exec_result.result_rows.size());
    // }
    
    // Transform result to protobuf format
    Debug("read query exec result size: %lu", exec_result.result_rows.size());
    if((exec_result.result_rows.size() == 0 && !exec_result.IsJoinResult()) || 
      (exec_result.IsJoinResult() && exec_result.join_tuples.size() == 0)) {
      //clear read set for empty result to avoid stale read set issue at client side
      readSetMgr.read_set->Clear();
    }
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
  const uint64_t begin_write = NowMonotonicMicrosInterface();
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
    // Warning("Write statement: %s", write_statement.substr(0, 1000).c_str());
    Debug("Txn %s is trying to %s with TS[%lu:%lu] for query %s", BytesToHex(txn_digest, 16).c_str(), commit_or_prepare? "commit" : "prepare" , ts.getTimestamp(), ts.getID(), write_statement.substr(0, 1000).c_str());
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
  auto duration = NowMonotonicMicrosInterface() - begin_write;
  if(duration > profiling_slow_query_threshold_us_) {
    Warning("write or delete statements took %lu time", duration);
    for (auto &write_statement : write_statements) {
      Warning("Write statement is %s", write_statement.c_str());
    }
    for (auto &delete_statement : delete_statements) {
      Warning("Delete statement is %s", delete_statement.c_str());
    }

  }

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
        if(row_vals[i].GetTypeId() == sharddb::type::TypeId::INVALID) {
          Warning("type for exec result column %s is invalid in join result!", exec_result.column_names[i].c_str());
          field->set_data("");
        } else {
          field->set_data(row_vals[i].ToString());
        }
      }
    }
    return proto.SerializeAsString();
  }
  
  // Single-pass: serialize rows into protobuf
  for (const auto& result_row : exec_result.result_rows) {
    RowProto* row = proto.add_rows();
    for (size_t i = 0; i < num_projected_cols; ++i) {
      std::string value_str = "";
      if(exec_result.GetProjectedValue(result_row, i, proj_map).GetTypeId()
          != sharddb::type::TypeId::INVALID) {
        value_str = exec_result.GetProjectedValue(result_row, i, proj_map).ToString();
      } else {
        Warning("type for exec result column %s is invalid", exec_result.column_names[i].c_str());
      }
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
      std::string val = "";
      if(exec_result.GetProjectedValue(result_row, i, proj_map).GetTypeId() == sharddb::type::TypeId::INVALID) {
        Warning("type for exec result column %s is invalid in deleted row!", exec_result.column_names[i].c_str());
      } else {
        val = exec_result.GetProjectedValue(result_row, i, proj_map).ToString();
      }
      // UW_ASSERT(!val.empty()); // could have empty value...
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
  const uint64_t begin_purge = NowMonotonicMicrosInterface();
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

    Debug("Txn %s is trying to purge with TS[%lu:%lu] for query %s", BytesToHex(txn_digest, 16).c_str(), ts.getTimestamp(), ts.getID(), purge_statement.substr(0, 1000).c_str());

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
      Warning("Purge exception (non-fatal): %s", e.what());
    }
  }

  Debug("End writeLat on core: %d", core);
  Latency_End(&writeLats[core]);
  auto duration = NowMonotonicMicrosInterface() - begin_purge;
  if(duration > profiling_slow_query_threshold_us_) {
    Warning("Purge queries took %lu time", duration);
    for(auto &purge_statement : purge_statements) {
      Warning("slow purge statement %s", purge_statement.c_str());
    }
  }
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
    if((exec_result.result_rows.size() == 0 && !exec_result.IsJoinResult()) || 
      (exec_result.IsJoinResult() && exec_result.join_tuples.size() == 0)) {
      //clear read set for empty result to avoid stale read set issue at client side
      readSetMgr.read_set->Clear();
    }
    result = TransformResult(exec_result);

    Debug("EagerExecAndSnapshot completed successfully");

  } catch (const std::exception& e) {
    Panic("EagerExecAndSnapshot failure: %s for query %s", e.what(), query_statement.c_str());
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
    if((exec_result.result_rows.size() == 0 && !exec_result.IsJoinResult()) || 
      (exec_result.IsJoinResult() && exec_result.join_tuples.size() == 0)) {
      //clear read set for empty result to avoid stale read set issue at client side
      readSetMgr.read_set->Clear();
    }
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

bool ShardedTableStore::MergeJoinPayloads(
    const std::string &original_query,
    const std::unordered_map<std::string, std::vector<std::string>> &table_payloads,
    std::string &merged_result,
    uint64_t local_group,
    const PointQueryJoinAlignment *aligned) {

  // Parse the query for SELECT list and join conditions.
  sharddb::parser::SQLParserAdapter parser;
  auto parsed_query = parser.Parse(original_query);
  if (!parsed_query || !parsed_query->isValid() || parsed_query->getStatements().empty()) {
      return false;
  }
  const hsql::SQLStatement* stmt = parsed_query->getStatement(0);
  if (stmt->type() != hsql::kStmtSelect) {
      return false;
  }
  const hsql::SelectStatement* select_stmt = static_cast<const hsql::SelectStatement*>(stmt);
  std::vector<std::string> requested_cols;
  bool is_star = false;
  for (hsql::Expr* expr : *select_stmt->selectList) {
      if (expr->type == hsql::kExprStar) {
          is_star = true;
          break;
      } else if (expr->type == hsql::kExprColumnRef) {
          requested_cols.push_back(expr->name);
      }
  }

  // Join equality pairs from the query (unqualified lowercase), e.g. ("ui_i_id","i_id").
  const auto join_pairs = ExtractJoinEqualityPairs(original_query, local_group);

  // combined_rows[i] = list of (payload_idx, row_idx) pairs forming one output row.
  // Shared by the positional (aligned) path and the nested-loop (slow) path.
  using CombinedRow = std::vector<std::pair<int, int>>;
  std::vector<CombinedRow> combined_rows;
  bool combined_ready = false;

  std::vector<SQLResult> parsed_payloads;

  if (aligned != nullptr && aligned->valid) {
      // Positional join: payload 0 holds the driving rows; payload 1 holds the
      // concatenation of the per-row point-query results.  Each driving row r is
      // paired only with the deferred rows produced by *its* point query, so the
      // join is O(result size) rather than a nested-loop cross product.
      SQLResult driving;
      if (!driving.ParseFromString(aligned->driving_payload)) {
          return false;  // unparseable driving payload → fall back to re-execute
      }
      parsed_payloads.push_back(driving);      // index 0: driving table
      parsed_payloads.emplace_back();          // index 1: concatenated deferred results

      SQLResult deferred_concat;
      bool deferred_schema_set = false;
      const size_t nrows = std::min<size_t>(
          static_cast<size_t>(driving.rows_size()), aligned->deferred_payloads_by_row.size());
      for (size_t r = 0; r < nrows; ++r) {
          for (const std::string &dp : aligned->deferred_payloads_by_row[r]) {
              if (dp.empty()) continue;
              SQLResult parsed;
              if (!parsed.ParseFromString(dp)) continue;
              if (!deferred_schema_set) {
                  for (int c = 0; c < parsed.column_names_size(); ++c)
                      deferred_concat.add_column_names(parsed.column_names(c));
                  deferred_schema_set = true;
              }
              for (int dr = 0; dr < parsed.rows_size(); ++dr) {
                  const int concat_idx = deferred_concat.rows_size();
                  *deferred_concat.add_rows() = parsed.rows(dr);
                  combined_rows.push_back({{0, static_cast<int>(r)}, {1, concat_idx}});
              }
          }
      }
      parsed_payloads[1] = std::move(deferred_concat);
      combined_ready = true;
      Debug("MergeJoinPayloads positional join: driving_rows=%d deferred_rows=%d output_rows=%zu",
             parsed_payloads[0].rows_size(), parsed_payloads[1].rows_size(), combined_rows.size());
  }

  if (!combined_ready) {
      // Parse all non-empty payloads.
      for (const auto& payload_pair : table_payloads) {
          for (const std::string &payload : payload_pair.second) {
              if (payload.empty()) continue;
              SQLResult parsed;
              if (parsed.ParseFromString(payload)) {
                  parsed_payloads.push_back(parsed);
              }
          }
      }
  }
  if (parsed_payloads.empty()) return false;

  // Debug: print each payload before merging.
  if(false) {
    Notice("MergeJoinPayloads: %zu table(s), %zu parsed payload(s)", table_payloads.size(), parsed_payloads.size());
    {
      size_t pidx = 0;
      for (const auto& payload_pair : table_payloads) {
          for (const std::string &payload : payload_pair.second) {
              if (payload.empty()) continue;
              SQLResult dbg;
              if (!dbg.ParseFromString(payload)) { ++pidx; continue; }
              std::string cols;
              for (int c = 0; c < dbg.column_names_size(); ++c) {
                  if (c > 0) cols += ", ";
                  cols += dbg.column_names(c);
              }
              Notice("  payload[%zu] table='%s' cols=[%s] rows=%d",
                    pidx, payload_pair.first.c_str(), cols.c_str(), dbg.rows_size());
              for (int r = 0; r < dbg.rows_size(); ++r) {
                  std::string row_str;
                  for (int c = 0; c < dbg.rows(r).fields_size(); ++c) {
                      if (c > 0) row_str += ", ";
                      if (c < dbg.column_names_size()) { row_str += dbg.column_names(c); row_str += "="; }
                      row_str += dbg.rows(r).fields(c).data();
                  }
                  Notice("    row[%d]: {%s}", r, row_str.c_str());
              }
              ++pidx;
          }
      }
    }
  }


  // Helper: find column index in a payload by unqualified lowercase name.
  auto find_col_idx = [](const SQLResult& payload, const std::string& unqual_lower) -> int {
      for (int i = 0; i < payload.column_names_size(); ++i) {
          std::string cn = payload.column_names(i);
          std::transform(cn.begin(), cn.end(), cn.begin(), [](unsigned char c){ return std::tolower(c); });
          size_t dot = cn.rfind('.');
          if (dot != std::string::npos) cn = cn.substr(dot + 1);
          if (cn == unqual_lower) return i;
      }
      return -1;
  };

  // Determine whether sizes are compatible with row-position alignment:
  // every payload must have exactly 1, max_rows, or 0 rows.
  size_t max_rows = 0;
  for (const auto& p : parsed_payloads)
      if (static_cast<size_t>(p.rows_size()) > max_rows) max_rows = p.rows_size();

  bool sizes_compatible = true;
  for (const auto& p : parsed_payloads) {
      size_t r = static_cast<size_t>(p.rows_size());
      if (!(r == 0 || r == 1 || r == max_rows)) { sizes_compatible = false; break; }
  }

  // Build the output column schema (shared by both paths).
  SQLResult final_result;
  std::vector<std::pair<int, int>> projected_indices;  // (payload_idx, col_idx)

  if (is_star) {
      for (size_t p = 0; p < parsed_payloads.size(); ++p) {
          for (int c = 0; c < parsed_payloads[p].column_names_size(); ++c) {
              projected_indices.push_back({static_cast<int>(p), c});
              final_result.add_column_names(parsed_payloads[p].column_names(c));
          }
      }
  } else {
      for (const auto& req : requested_cols) {
          bool found = false;
          for (size_t p = 0; p < parsed_payloads.size() && !found; ++p) {
              for (int c = 0; c < parsed_payloads[p].column_names_size(); ++c) {
                  std::string col_name = parsed_payloads[p].column_names(c);
                  std::string base_name = col_name;
                  size_t dot_pos = base_name.find('.');
                  if (dot_pos != std::string::npos) base_name = base_name.substr(dot_pos + 1);
                  if (req == base_name || req == col_name) {
                      projected_indices.push_back({static_cast<int>(p), c});
                      final_result.add_column_names(col_name);
                      found = true;
                      break;
                  }
              }
          }
      }
  }

  if (!combined_ready && sizes_compatible) {
      // Fast path: row-position alignment (all payloads have 1 or max_rows rows).
      for (size_t r = 0; r < max_rows; ++r) {
          Row* new_row = final_result.add_rows();
          for (const auto& loc : projected_indices) {
              const auto& p = parsed_payloads[loc.first];
              size_t row_idx = (static_cast<size_t>(p.rows_size()) == 1) ? 0 : r;
              new_row->add_fields()->set_data(p.rows(static_cast<int>(row_idx)).fields(loc.second).data());
          }
      }
  } else {
      // combined_rows may already be populated by the positional (aligned) path.
      // Otherwise, build them with a nested-loop join driven by the cross-table
      // equality conditions extracted from the original query.
      //
      // Strategy: maintain a running set of "combined rows", each represented as
      // a vector of (payload_idx, row_idx) pairs.  Start from payload 0 and
      // incrementally join in each subsequent payload.

      // join_conds[p] = list of conditions that link some earlier payload to payload p.
      struct JoinCond {
          int src_payload;  // earlier payload index
          int src_col;      // column index within that payload
          int dst_col;      // column index within the current payload p
      };

    if (!combined_ready) {
      // Seed from payload 0.
      for (int r = 0; r < parsed_payloads[0].rows_size(); ++r) {
          combined_rows.push_back({{0, r}});
      }

      for (size_t p = 1; p < parsed_payloads.size(); ++p) {
          // Find conditions that connect any payload 0..p-1 to payload p.
          std::vector<JoinCond> conds;
          for (const auto& jp : join_pairs) {
              const std::string lc = jp.first;
              const std::string rc = jp.second;
              int dst_rc = find_col_idx(parsed_payloads[p], rc);
              int dst_lc = find_col_idx(parsed_payloads[p], lc);
              for (int pp = 0; pp < static_cast<int>(p); ++pp) {
                  if (dst_rc >= 0) {
                      int src = find_col_idx(parsed_payloads[pp], lc);
                      if (src >= 0) { conds.push_back({pp, src, dst_rc}); break; }
                  }
                  if (dst_lc >= 0) {
                      int src = find_col_idx(parsed_payloads[pp], rc);
                      if (src >= 0) { conds.push_back({pp, src, dst_lc}); break; }
                  }
              }
          }

          std::vector<CombinedRow> expanded;
          for (const auto& cr : combined_rows) {
              for (int r = 0; r < parsed_payloads[p].rows_size(); ++r) {
                  bool match = true;
                  for (const auto& cond : conds) {
                      // Locate the source row index for cond.src_payload within cr.
                      int src_row = -1;
                      for (const auto& part : cr) {
                          if (part.first == cond.src_payload) { src_row = part.second; break; }
                      }
                      if (src_row < 0) { match = false; break; }
                      const std::string& sv = parsed_payloads[cond.src_payload].rows(src_row).fields(cond.src_col).data();
                      const std::string& dv = parsed_payloads[p].rows(r).fields(cond.dst_col).data();
                      if (sv != dv) { match = false; break; }
                  }
                  if (match) {
                      CombinedRow new_cr = cr;
                      new_cr.push_back({static_cast<int>(p), r});
                      expanded.push_back(std::move(new_cr));
                  }
              }
          }
          combined_rows = std::move(expanded);
      }

      Notice("MergeJoinPayloads NL-join produced %zu result rows", combined_rows.size());
    }

      // Emit one output row per combined row (shared by aligned + nested paths).
      for (const auto& cr : combined_rows) {
          Row* new_row = final_result.add_rows();
          for (const auto& loc : projected_indices) {
              // Find the row index for this payload within the combined row.
              int row_idx = -1;
              for (const auto& part : cr) {
                  if (part.first == loc.first) { row_idx = part.second; break; }
              }
              if (row_idx >= 0) {
                  new_row->add_fields()->set_data(
                      parsed_payloads[loc.first].rows(row_idx).fields(loc.second).data());
              } else {
                  new_row->add_fields()->set_data("");
              }
          }
      }
  }

  // Apply ORDER BY from the original query.
  if (select_stmt->order && !select_stmt->order->empty()) {
      struct SortKey { int col_idx; bool asc; };
      std::vector<SortKey> sort_keys;

      for (const hsql::OrderDescription* od : *select_stmt->order) {
          if (!od->expr || od->expr->type != hsql::kExprColumnRef || !od->expr->name) continue;
          const std::string req_col = od->expr->name;
          int col_idx = -1;
          for (int c = 0; c < final_result.column_names_size(); ++c) {
              std::string cn = final_result.column_names(c);
              size_t dot = cn.rfind('.');
              if (dot != std::string::npos) cn = cn.substr(dot + 1);
              if (cn == req_col) { col_idx = c; break; }
          }
          if (col_idx >= 0) sort_keys.push_back({col_idx, od->type == hsql::kOrderAsc});
      }

      if (!sort_keys.empty()) {
          const int nrows = final_result.rows_size();
          std::vector<int> order(nrows);
          std::iota(order.begin(), order.end(), 0);

          // Compare two field values: numeric if both parse as doubles, else lexicographic.
          auto cmp_field = [](const std::string& a, const std::string& b) -> int {
              char* ea; char* eb;
              double da = std::strtod(a.c_str(), &ea);
              double db = std::strtod(b.c_str(), &eb);
              if (*ea == '\0' && *eb == '\0') {
                  if (da < db) return -1;
                  if (da > db) return  1;
                  return 0;
              }
              return a.compare(b);
          };

          std::stable_sort(order.begin(), order.end(), [&](int a, int b) {
              for (const auto& sk : sort_keys) {
                  const std::string& va = final_result.rows(a).fields(sk.col_idx).data();
                  const std::string& vb = final_result.rows(b).fields(sk.col_idx).data();
                  int cmp = cmp_field(va, vb);
                  if (cmp != 0) return sk.asc ? (cmp < 0) : (cmp > 0);
              }
              return false;
          });

          // Rebuild rows in sorted order.
          SQLResult sorted;
          for (int c = 0; c < final_result.column_names_size(); ++c)
              sorted.add_column_names(final_result.column_names(c));
          for (int i : order) *sorted.add_rows() = final_result.rows(i);
          final_result = std::move(sorted);
      }
  }

  // Apply LIMIT from the original query.
  if (select_stmt->limit && select_stmt->limit->limit &&
      select_stmt->limit->limit->type == hsql::kExprLiteralInt) {
      const int64_t lim = select_stmt->limit->limit->ival;
      if (lim >= 0 && final_result.rows_size() > static_cast<int>(lim)) {
          while (final_result.rows_size() > static_cast<int>(lim))
              final_result.mutable_rows()->RemoveLast();
      }
  }

  merged_result = final_result.SerializeAsString();
  return true;
}

}  // namespace pequinstore
