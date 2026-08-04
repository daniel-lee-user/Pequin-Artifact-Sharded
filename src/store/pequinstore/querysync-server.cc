/***********************************************************************
 *
 * store/pequinstore/querysync-server.cc: 
 *      Implementation of server-side query orchestration in Pesto
 *
 * Copyright 2023 Florian Suri-Payer <fsp@cs.cornell.edu>
 *            
 * Permission is hereby granted, free of charge, to any person obtaining a copy of this software and associated documentation files (the "Software"), 
 * to deal in the Software without restriction, including without limitation the rights to use, copy, modify, merge, publish, distribute, sublicense, 
 * and/or sell copies of the Software, and to permit persons to whom the Software is furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF
 * MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. 
 * IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, 
 * TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
 *
 **********************************************************************/


#include <cryptopp/sha.h>
#include <cryptopp/blake2.h>


#include "store/pequinstore/server.h"

#include <bitset>
#include <queue>
#include <ctime>
#include <chrono>
#include <algorithm>
#include <cctype>
#include <unordered_map>
#include <unordered_set>
#include <set>
#include <sys/time.h>
#include <sstream>
#include <list>
#include <utility>

#include "lib/assert.h"
#include "lib/tcptransport.h"
#include "store/common/timestamp.h"
#include "store/common/transaction.h"
#include "store/pequinstore/common.h"
#include "store/pequinstore/phase1validator.h"
#include "store/pequinstore/localbatchsigner.h"
#include "store/pequinstore/sharedbatchsigner.h"
#include "store/pequinstore/basicverifier.h"
#include "store/pequinstore/localbatchverifier.h"
#include "store/pequinstore/sharedbatchverifier.h"
#include "store/pequinstore/table_store_interface_sharded.h"
#include "store/pequinstore/querysync-utils.h"
#include "querysync-utils.h"
#include "lib/batched_sigs.h"
#include <valgrind/memcheck.h>

#include "store/common/query_result/query_result_proto_builder.h"
#include "store/common/query_result/query-result-proto.pb.h"

namespace pequinstore {

bool Server::BuildDeferredIndexedProbePayload(
                                      QueryMetaData *query_md,
                                      uint64_t fragment_id,
                                      const std::string &query_text,
                                      const std::string &deferred_table_name,
                                      const std::string &deferred_fragment_sql,
                                      const std::map<uint64_t, std::string> &local_fragment_payloads,
                                      const std::unordered_map<uint64_t, std::string> &local_fragment_table_names,
                                      const std::map<uint64_t, std::string> &remote_fragment_payloads,
                                      const std::unordered_map<uint64_t, std::string> &fanout_fragment_table_names,
                                      const Timestamp &query_ts,
                                      bool use_optimistic_txid,
                                      TableStore *table_store,
                                      QueryReadSetMgr *merged_query_read_set_mgr,
                                      SnapshotManager *merged_snapshot_mgr,
                                      size_t snapshot_prepared_k,
                                      uint64_t group_idx,
                                      uint64_t query_seq_num,
                                      uint64_t client_id,
                                      uint64_t retry_version,
                                      std::string *payload_out) {
    //TODO: only works if deferred index is local, fix for remote deferred queries later.
    if (table_store == nullptr || payload_out == nullptr || deferred_table_name.empty()) {
        return false;
    }
    // Reuse existing metadata if already computed.
    DeferredStruct* def = nullptr;

    auto it_def = query_md->deferred_probe_meta.find(fragment_id);

    if (it_def == query_md->deferred_probe_meta.end()) {
        BuildDeferredJoinTemplate(query_md, fragment_id, query_text,
            deferred_table_name, deferred_fragment_sql, group_idx);
    }
    def = &query_md->deferred_probe_meta[fragment_id];
    UW_ASSERT(def);

    for (const auto &probe_col_raw : def->probe_cols) {
        // if (!local_table_name.empty() && local_table_name != deferred_table_name) {
        //     CollectColumnValuesFromPayload(local_payload, producer_candidates, &values);
        // }
        std::set<std::string> values;
        for (const auto &entry : local_fragment_payloads) {
            auto it_frag = local_fragment_table_names.find(entry.first);
            UW_ASSERT(it_frag != local_fragment_table_names.end());
            if (it_frag->second == deferred_table_name) {
                continue;
            }
            CollectColumnValuesFromPayload(entry.second, def->producer_candidates, &values);
        }

        for (const auto &entry : remote_fragment_payloads) {
            auto it_frag = fanout_fragment_table_names.find(entry.first);
            if (it_frag != fanout_fragment_table_names.end() &&
                it_frag->second == deferred_table_name) {
                continue;
            }
            CollectColumnValuesFromPayload(entry.second, def->producer_candidates, &values);
        }

        if (values.empty()) {
            continue;
        }

        std::ostringstream probe_sql;
        bool first = true;
        // probe_sql << "SELECT * FROM " << deferred_table_name
        //           << " WHERE " << probe_col_raw << " = ";
        // for (const auto &v : values) {
        //     if (!first) probe_sql << " OR " << probe_col_raw << " = ";
        //     if (IsNumericLiteral(v)) probe_sql << v;
        //     else probe_sql << "'" << EscapeSqlLiteral(v) << "'";
        //     first = false;
        // }
        probe_sql << "SELECT * FROM " << deferred_table_name
                  << " WHERE " << probe_col_raw << " IN (";
        for (const auto &v : values) {
            if (!first) probe_sql << ",";
            if (IsNumericLiteral(v)) probe_sql << v;
            else probe_sql << "'" << EscapeSqlLiteral(v) << "'";
            first = false;
        }
        probe_sql << ")";

        // const auto probe_decomp = sharded_store->DecomposeIntoShardSubqueries(
        //     probe_sql.str(),
        //     group_idx,
        //     {group_idx});
        // Debug("Coordinator deferred probe parse/decompose debug for Query[%lu:%lu:%lu]. table=%s sql=%s fragments=%zu",
        //     query_seq_num,
        //     client_id,
        //     retry_version,
        //     deferred_table_name.c_str(),
        //     TruncateSqlForWarning(probe_sql.str()).c_str(),
        //     probe_decomp.size());
        // for (size_t i = 0; i < probe_decomp.size() && i < 4; ++i) {
        //     const auto &frag = probe_decomp[i];
        //     Debug("  deferred probe fragment[%zu]: target_group=%lu table=%s sql=%s",
        //         i,
        //         std::get<0>(frag),
        //         std::get<1>(frag).c_str(),
        //         TruncateSqlForWarning(std::get<2>(frag)).c_str());
        // }

        const uint64_t deferred_execute_start = NowMonotonicMicros();

        UW_ASSERT(merged_snapshot_mgr && merged_query_read_set_mgr);
        //TODO: Replace with general function that checks if table is replicated ... from partitioner!!!
        // need to import partitioner into function
        if(part->is_replicated_table(deferred_table_name)) {
            *payload_out = table_store->ExecReadQuery(probe_sql.str(), query_ts, *merged_query_read_set_mgr);
        } else {
            *payload_out = table_store->EagerExecAndSnapshot(probe_sql.str(), query_ts, *merged_snapshot_mgr, *merged_query_read_set_mgr);
        }
        Debug("Coordinator deferred local fragment rewritten to generic probe for Query[%lu:%lu:%lu]. table=%s key_col=%s sql=%s",
                query_seq_num,
                client_id,
                retry_version,
                deferred_table_name.c_str(),
                probe_col_raw.c_str(),
                TruncateSqlForWarning(probe_sql.str()).c_str());
        Debug("Coordinator deferred probe result debug for Query[%lu:%lu:%lu]. table=%s key_col=%s candidate_values=%zu %s",
            query_seq_num,
            client_id,
            retry_version,
            deferred_table_name.c_str(),
            probe_col_raw.c_str(),
            values.size(),
            SummarizePayloadForWarning(*payload_out, 2, 4).c_str());
        deferred_query_executor_tracker.add(NowMonotonicMicros() - deferred_execute_start);
        return true;
    }

    return false;
}


void Server::LogShardedReadSetDebug(const char *stage,
                            const Server::QueryMetaData *query_md,
                            const proto::ReadSet &read_set,
                            const std::string &read_set_hash,
                            bool is_intermediate) {
    if (query_md == nullptr) {
        return;
    }

    Warning("Sharded read-set debug for replica IDX: %lu stage=%s Query[%lu:%lu:%lu] intermediate=%d mode=%s reads=%d deps=%d preds=%d hash=%s",
            idx,
            stage,
            query_md->query_seq_num,
            query_md->client_id,
            query_md->retry_version,
            is_intermediate,
            query_md->fanout_is_decomposed ? "decomposed" : "whole",
            read_set.read_set_size(),
            read_set.deps_size(),
            read_set.read_predicates_size(),
            BytesToHex(read_set_hash, 16).c_str());

    const int kMaxReadEntriesToLog = 32;
    for (int i = 0; i < read_set.read_set_size() && i < kMaxReadEntriesToLog; ++i) {
        const auto &r = read_set.read_set(i);
        Warning("  RS[%d] key=%s ts=[%lu:%lu] tbl_col_ver=%d",
                i,
                r.key().c_str(),
                r.readtime().timestamp(),
                r.readtime().id(),
                r.has_is_table_col_version() ? r.is_table_col_version() : 0);
    }
    if (read_set.read_set_size() > kMaxReadEntriesToLog) {
        Warning("  RS[...] truncated %d additional entries",
                read_set.read_set_size() - kMaxReadEntriesToLog);
    }
}

void Server::MergeFragmentReadSetsIntoResult(QueryMetaData *query_md) {
    if (query_md == nullptr || query_md->queryResultReply == nullptr || !query_md->queryResultReply->has_result()) {
        Debug("query md does not have result %lu", query_md->queryResultReply->has_result());
        return;
    }

    if(!query_md->queryResultReply->mutable_result()->has_query_read_set()) {
        Warning("No query read set for query md");
    }

    proto::ReadSet *final_read_set = query_md->queryResultReply->mutable_result()->mutable_query_read_set();
    if (final_read_set == nullptr) {
        Warning("read set is nullptr");
        return;
    }
    // Warning("read set size is %lu", final_read_set->read_set().size());

    if (query_md->fanout_is_decomposed) {
        for (const auto &entry : query_md->remote_fragment_read_sets) {
            AppendReadSet(final_read_set, entry.second);
        }
    // } else {
        // for (const auto &entry : query_md->remote_result_read_sets) {
        //     AppendReadSet(final_read_set, entry.second);
        // }
    }

    // CanonicalizeReadSet(final_read_set);
}

void Server::MergeFragmentSnapshotsIntoSnapshotManager(QueryMetaData *query_md) {
    if (query_md == nullptr || query_md->merged_ss_msg == nullptr) {
        return;
    }

    auto merge_local_snapshot = [query_md](const proto::LocalSnapshot &local_ss) {
        if (!local_ss.has_replica_id()) {
            return;
        }

        if (!query_md->useOptimisticTxId) {
            for (const auto &txn_dig : local_ss.local_txns_committed()) {
                proto::ReplicaList &replica_list = (*query_md->merged_ss_msg->mutable_merged_txns())[txn_dig];
                if (!ReplicaListContainsReplica(replica_list, local_ss.replica_id())) {
                    replica_list.add_replicas(local_ss.replica_id());
                    replica_list.set_commit_count(replica_list.commit_count() + 1);
                }
            }
            for (const auto &txn_dig : local_ss.local_txns_prepared()) {
                proto::ReplicaList &replica_list = (*query_md->merged_ss_msg->mutable_merged_txns())[txn_dig];
                if (!ReplicaListContainsReplica(replica_list, local_ss.replica_id())) {
                    replica_list.add_replicas(local_ss.replica_id());
                }
            }
            return;
        }

        proto::LocalSnapshot opened_ss(local_ss);
        query_md->snapshot_mgr.OpenLocalSnapshot(&opened_ss);

        for (const auto ts_id : opened_ss.local_txns_committed_ts()) {
            proto::ReplicaList &replica_list = (*query_md->merged_ss_msg->mutable_merged_ts())[ts_id];
            if (!ReplicaListContainsReplica(replica_list, opened_ss.replica_id())) {
                replica_list.add_replicas(opened_ss.replica_id());
                replica_list.set_commit_count(replica_list.commit_count() + 1);
            }
        }
        for (const auto ts_id : opened_ss.local_txns_prepared_ts()) {
            proto::ReplicaList &replica_list = (*query_md->merged_ss_msg->mutable_merged_ts())[ts_id];
            if (!ReplicaListContainsReplica(replica_list, opened_ss.replica_id())) {
                replica_list.add_replicas(opened_ss.replica_id());
            }
        }
    };

    // if (query_md->fanout_is_decomposed) {
    //     for (const auto &entry : query_md->remote_fragment_snapshots) {
    //         merge_local_snapshot(entry.second);
    //     }
    // } else {
    //     for (const auto &entry : query_md->remote_result_snapshots) {
    //         merge_local_snapshot(entry.second);
    //     }
    // }
}


   
//Receive Query Request: Parse and Validate Signatures & Retry Version. Execute query if applicable -> generate and store local snapshot
void Server::HandleQuery(const TransportAddress &remote, proto::QueryRequest &msg, bool from_replica){

    // 1) Parse Message
    const uint64_t handlequery_start = NowMonotonicMicros();
    proto::Query *query;
  
    if(params.query_params.signClientQueries){
        query = new proto::Query();
        query->ParseFromString(msg.signed_query().data());
    }
    else{
        query = msg.release_query(); //mutable_query()
    }

    if (params.rtsMode > 0){
        //Ignore Query requests that are too far in the future. Such requests can produce a lot of RTS
        Timestamp ts(query->timestamp()); 
        if (CheckHighWatermark(ts)) {
            // ignore request if beyond high watermark
             Debug("IGNORE Query[%lu:%lu:%d] Timestamp above Watermark", query->query_seq_num(), query->client_id(), query->retry_version());
            delete query;
            if(params.mainThreadDispatching && (!params.dispatchMessageReceive || params.query_params.parallel_queries)) FreeQueryRequestMessage(&msg);
            return;
        }
    }
    const bool is_internal_relay_fragment =
        !msg.designated_for_reply() &&
        query->has_relay_query_id() &&
        query->has_relay_fragment_id();

    //Only process if above watermark. I.e. ignore old queries from the same client.
    //Coordinator-issued relayed fragments intentionally reuse the client query sequence,
    //so they must bypass this filter to avoid dropping same-group local fragments.
    clientQueryWatermarkMap::const_accessor qw;
    if(!is_internal_relay_fragment &&
       clientQueryWatermark.find(qw, query->client_id()) &&
       qw->second >= query->query_seq_num()){
    //if(clientQueryWatermark[query->client_id()] >= query->query_seq_num()){
        Debug("IGNORE Query[%lu:%lu:%d] (client:q-seq:retry-ver). Below WM: %d", query->query_seq_num(), query->client_id(), query->retry_version(), qw->second);
        delete query;
        if(params.mainThreadDispatching && (!params.dispatchMessageReceive || params.query_params.parallel_queries)) FreeQueryRequestMessage(&msg);
        return;
    }
    qw.release();

     // 2) Compute unique hash ID 
    bool hash_query_id = params.query_params.signClientQueries && params.query_params.cacheReadSet && params.hashDigest;
    std::string queryId = QueryDigest(*query, hash_query_id); 
     Debug("Received Query Request Query[%lu:%lu:%d], Req-id: %d", 
            query->query_seq_num(), query->client_id(), query->retry_version(), msg.req_id());
    
    uint64_t primary_coordinator_group = query->has_primary_coordinator_group()
        ? query->primary_coordinator_group()
        : query->query_manager();

    // if(false) { // is_internal_relay_fragment && !params.direct_send_to_replica &&
    //     Debug("from_replica %lu && is_internal_relay_fragment %lu for query [%lu:%lu:%lu]",
    //             from_replica, is_internal_relay_fragment,
    //             query->query_seq_num(), query->client_id(), query->retry_version());
    //     // check if result has already been computed, if it has then return it otherwise compute readset & send it
    //     fragmentQueryResultMap::accessor resultMap;
    //     proto::QueryResult frag_query_res;
    //     if (fragmentQueryResult.find(resultMap, queryId)) {
    //         frag_query_res = resultMap->second;
    //     } else {
    //         resultMap.release();

    //         proto::QueryResult new_result;

    //         QueryReadSetMgr readsetmgr(
    //             new_result.mutable_query_read_set(),
    //             groupIdx,
    //             msg.optimistic_txid());

    //         new_result.set_query_result(
    //             table_store->ExecReadQuery(
    //                 query->query_cmd(),
    //                 query->timestamp(),
    //                 readsetmgr));

    //         // Re-insert after computation
    //         if (fragmentQueryResult.insert(resultMap, queryId)) {
    //             resultMap->second = new_result;
    //         }

    //         frag_query_res = resultMap->second;
    //     }
    //     resultMap.release();
    //     proto::ShardedQueryResultData relay;
    //     relay.set_req_id(msg.req_id());
    //     relay.set_replica_id(id);
    //     relay.set_source_group(groupIdx);
    //     relay.set_target_group(primary_coordinator_group);
    //     UW_ASSERT(query->has_relay_query_id());
    //     relay.set_query_id(query->relay_query_id());
    //     UW_ASSERT(queryId != query->relay_query_id()); // shouldn't be the same
    //     relay.set_fragment_query_id(queryId); // fragment query id
    //     relay.set_result_payload(frag_query_res.query_result());
    //     UW_ASSERT(frag_query_res.has_query_read_set());
    //     relay.mutable_query_read_set()->CopyFrom(frag_query_res.query_read_set());
    //     if(params.use_client_shard_data) {
    //         relay.set_from_client(false); // from replica
    //     }
    //     relay.set_result_hash(generateReadSetSingleHash(frag_query_res.query_read_set()));
    //     UW_ASSERT(query->has_relay_fragment_id());
    //     relay.set_fragment_id(query->relay_fragment_id());
    //     this->transport->SendMessage(this, remote, relay);
    //     process_fragment_query_tracker.add(NowMonotonicMicros() - handlequery_start);
    //     return;
    // }
    // std::string queryId;
    // if(params.query_params.signClientQueries && params.query_params.cacheReadSet){ //TODO: when to use hash id? always?
    //     queryId = QueryDigest(*query, params.hashDigest); 
    // }
    // else{
    //     queryId =  "[" + std::to_string(query->query_seq_num()) + ":" + std::to_string(query->client_id()) + "]";
    // }
     Debug("\n Received Query Request Query[%lu:%lu:%d], queryId: %s (bytes). Req-id: %d", 
            query->query_seq_num(), query->client_id(), query->retry_version(), BytesToHex(queryId, 16).c_str(), msg.req_id());
    Debug("Query[%lu:%lu:%d] primary coordinator group: %lu this group %lu is internal %lu", query->query_seq_num(),
            query->client_id(), query->retry_version(), primary_coordinator_group, groupIdx, is_internal_relay_fragment);

    // [RELAY-FWD] Target shard received a relayed sub-query fragment. If the client FORWARDED
    // the re-dispatch, this fires here; if a coordinator replica is stuck WAITING on a remote
    // fragment but this never fires on the target group, the fragment died at the client relay
    // (never reached f+1). The sync-path re-dispatch carries bit 15 set in req_id (sync_phase).
    if(is_internal_relay_fragment && (msg.req_id() & 0x8000)){
        Debug("[RELAY-FWD] target group %d RX relayed SYNC fragment for Query[%lu:%lu:%lu] relay_frag=%lu req-id=%lu from_replica=%d coord_group=%lu sql=%s",
                groupIdx, query->query_seq_num(), query->client_id(), query->retry_version(),
                query->relay_fragment_id(), msg.req_id(),
                (int)from_replica, primary_coordinator_group, query->query_cmd().c_str());
    }

    //TODO: Ideally check whether already have result or retry version is outdated Before VerifyClientQuery.

    //3) Check whether retry version still relevant.
    queryMetaDataMap::accessor q;
    bool hasQuery = queryMetaData.find(q, queryId);
    if(hasQuery){
        QueryMetaData *query_md = q->second;
        bool valid = true;
        Debug("from_replica %lu && is_internal_relay_fragment %lu for query [%lu:%lu:%lu]",
            from_replica, is_internal_relay_fragment,
            query->query_seq_num(), query->client_id(), query->retry_version());
        if(params.direct_send_to_replica && !params.ignore_subquery_confirmation && !from_replica && is_internal_relay_fragment) {
            UW_ASSERT(query->has_relay_fragment_id());
            Debug("Found request from server to query[%lu:%lu:%d]", query->query_seq_num(), query->client_id(), query->retry_version());
            query_md->client_query_verification.insert(query->relay_fragment_id());
            // correct remote to the actual client
            query_md->original_client = remote.clone();
            if(query_md->relay_data.find(query->relay_fragment_id()) != query_md->relay_data.end()) {
                UW_ASSERT(queryId == query_md->query_id);
                Debug("In hasquery, sending Query[%lu:%lu:%lu] data and hash to client and server for query ID %s",
                                query_md->query_seq_num,
                                query_md->client_id,
                                query_md->retry_version,
                                BytesToHex(query_md->query_id, 24).c_str());
                // send relay fragment data to replica
                UW_ASSERT(query_md->primary_coordinator_group != groupIdx);
                if(query_md->start_query > 0) {
                    process_fragment_query_tracker.add(NowMonotonicMicros() - query_md->start_query);
                }
                this->transport->SendMessageToReplica(this, query_md->primary_coordinator_group, idx,
                    query_md->relay_data[query->relay_fragment_id()].second);
                // send to client
                this->transport->SendMessage(this, *query_md->original_client,
                    query_md->relay_data[query->relay_fragment_id()].first);
                return;
            } else {
                Debug("Did not find corresponding request from server to query[%lu:%lu:%d]", query->query_seq_num(), query->client_id(), query->retry_version());
            }
        }
        if(query->retry_version() == 0 && !query_md->has_query){
            //This is the first query mention. This will lead to an execution.
            Debug("Received Query cmd. Query Request[%lu:%lu:%d]", query->query_seq_num(), query->client_id(), query->retry_version(), query_md->retry_version);
        }
        else if(query->retry_version() < query_md->retry_version){
            Debug("Retry version for Query Request Query[%lu:%lu:%d]is outdated. Currently %d", query->query_seq_num(), query->client_id(), query->retry_version(), query_md->retry_version);
            valid = false;
        }
        else if(query->retry_version() == query_md->retry_version){ //TODO: if have result, return result
            //Two cases for which proposed retry version could be == stored retry_version:
                //a) have already received query for this retry version 
                //b) have already received a sync for this retry version (and the sync is not waiting for query)
            ////Return if already received query or sync for the retry version, and sync is not waiting for query. (I.e. no need to process Query) (implies result will be sent.)
            if(query_md->executed_query || query_md->started_sync && !query_md->waiting_sync){ 
                Debug("Already received Sync or Query for Query[%lu:%lu:%d]. Skipping Query", query->query_seq_num(), query->client_id(), query->retry_version(), query_md->retry_version);
                valid = false;
            }
        }
        if(!valid){
            Debug("[SYNC-STALL] HandleQuery DROP INVALID Query[%lu:%lu:%d] (queryId=%s) is_internal_relay=%d relay_frag=%lu stored_retry_ver=%d executed_query=%d started_sync=%d waiting_sync=%d. (No progress: incoming (deferred?) query dropped -> no reply back to coordinator)",
                    query->query_seq_num(), query->client_id(), query->retry_version(),
                    BytesToHex(queryId, 16).c_str(), is_internal_relay_fragment,
                    query->has_relay_fragment_id() ? query->relay_fragment_id() : 0UL,
                    query_md->retry_version, query_md->executed_query, query_md->started_sync, query_md->waiting_sync);
            Debug("INVALID Query[%lu:%lu:%d].", query->query_seq_num(), query->client_id(), query->retry_version());
            delete query;
            if(params.mainThreadDispatching && (!params.dispatchMessageReceive || params.query_params.parallel_queries)) FreeQueryRequestMessage(&msg);
            return;
        }
    }

    //4) Authenticate Query Signature if applicable. If invalid, return.
    if(params.query_params.signClientQueries){  //TODO: Not sure if sigs necessary: authenticated channels (for access control) and hash ids (for uniqueness/non-equivocation) should suffice. NOTE: non-equiv only necessary if caching read set.
        if(!VerifyClientQuery(msg, query, queryId)){ // Does not really need to be parallelized, since query handling is probably already on a worker thread.
            Debug("Invalid query[%lu:%lu:%lu]", query->query_seq_num(), query->client_id(), query->retry_version());
            delete query;
            if(params.mainThreadDispatching && (!params.dispatchMessageReceive || params.query_params.parallel_queries)) FreeQueryRequestMessage(&msg);
            return;
        }
    }

    //If PointQuery: 
    if(msg.is_point() && !msg.eager_exec()){ 
        q.release(); //Release if hold
        //Note: If Point uses Eager Exec --> Just use normal protocol path in order to possibly cache read set etc. //FIXME: Make sure is_designated_For_reply
        ProcessPointQuery(msg.req_id(), query, remote);
        if(params.mainThreadDispatching && (!params.dispatchMessageReceive || params.query_params.parallel_queries)) FreeQueryRequestMessage(&msg);
        return;
    }

    //5) Buffer Query conent and timestamp (only buffer the first time)

    bool re_check = false;
            //Note: tbb find and insert are not atomic: Find does not take a lock if noQuery; before insert can claim lock another thread might add query. 
            //==> Must check whether query is the first -- and if not, must re-check (technically it's the first check since hasQuery must have been false) retry version and sync status
    if(!hasQuery){
        bool new_insert = queryMetaData.insert(q, queryId); //If not first insert -> must re-check.  //NOTE: this will unlock and re-lock q
        if(new_insert){
            //UW_ASSERT(query->retry_version() == 0); // We might get them out of order with multi-threading          Warning("Created new QueryMD[%lu:%lu:%lu] here", query_seq_num, client_id, retry_version);
            Debug("Created new QueryMD[%lu:%lu:%lu] here for query ID %s", query->query_seq_num(), query->client_id(), query->retry_version(), BytesToHex(queryId, 16).c_str());
            q->second = new QueryMetaData(query->query_cmd(), query->timestamp(), remote, msg.req_id(), query->query_seq_num(), query->client_id(), &params.query_params, query->retry_version(),
                            primary_coordinator_group);
            if(is_internal_relay_fragment && from_replica && params.direct_send_to_replica) {
                Debug("setting original client to nullptr");
                q->second->original_client = nullptr;
            }
            // Debug("\n Insert QueryMd Query[%lu:%lu:%d] (client:q-seq:retry-ver), queryId: %s (bytes). Req-id: %d", 
            //             query->client_id(), query->query_seq_num(), query->retry_version(), BytesToHex(queryId, 16).c_str(), msg.req_id());

        }
        re_check = !new_insert;
    }
    
    QueryMetaData *query_md = q->second;

    if(!query->query_cmd().empty()){ //If queryMetaData was inserted by Sync first, or we received retry first (i.e. query has not been processed yet), set query.
        //UW_ASSERT(query->has_query_cmd()); 
        //We avoid re-sending query_cmd in retry messages (but might have to wait for first query attempt in case multithreading violates FIFO)
        // Debug("Setting QueryMD [%lu:%lu:%d] (client:q-seq:retry-ver), queryId: %s (bytes). Req-id: %d", query->client_id(), query->query_seq_num(), query->retry_version(), BytesToHex(queryId, 16).c_str(), msg.req_id());
        query_md->SetQuery(query->query_cmd(), query->timestamp(), remote, msg.req_id());  //Keep current req_id if it's greater (i.e. belongs to retry that is waiting for original query)
    }

    // //3 Buffer Query content and timestamp (only buffer the first time)
    // queryMetaDataMap::accessor q;
    // bool newQuery = queryMetaData.insert(q, queryId);
    // if(newQuery){ 
    //     q->second = new QueryMetaData(query->query_cmd(), query->timestamp(), remote, msg.req_id(), query->query_seq_num(), query->client_id(), &params.query_params);
    //     //Note: Retry will not contain query_cmd again.
    // }
    // QueryMetaData *query_md = q->second;
    // if(!query_md->has_query){ //If metaData.insert did not return newQuery=true, but query has not been processed yet (e.g. Sync set md first), set query.
    //     newQuery = true;
    //     query_md->SetQuery(query->query_cmd(), query->timestamp(), remote, msg.req_id());  //TODO: Could avoid re-sending query_cmd if implemented FIFO (then only first version == 0 needs to have it.)
    // }

    if(re_check){ //must re-check retry-version because tbb lookup and insert are not atomic...
        //Ignore if retry version old, or we already started sync for this retry version.
        bool valid = true;
        if(params.direct_send_to_replica && !params.ignore_subquery_confirmation && !from_replica && is_internal_relay_fragment) {
            UW_ASSERT(query->has_relay_fragment_id());
            Debug("Found request from server to query[%lu:%lu:%d]", query->query_seq_num(), query->client_id(), query->retry_version());
            query_md->client_query_verification.insert(query->relay_fragment_id());
            // correct remote to the actual client
            query_md->original_client = remote.clone();
            if(query_md->relay_data.find(query->relay_fragment_id()) != query_md->relay_data.end()) {
                UW_ASSERT(queryId == query_md->query_id);
                Debug("In recheck, sending Query[%lu:%lu:%lu] data and hash to client and server for query ID %s",
                                query_md->query_seq_num,
                                query_md->client_id,
                                query_md->retry_version,
                                BytesToHex(query_md->query_id, 24).c_str());
                // send relay fragment data to replica
                UW_ASSERT(query_md->primary_coordinator_group != groupIdx);
                if(query_md->start_query > 0) {
                    process_fragment_query_tracker.add(NowMonotonicMicros() - query_md->start_query);
                }
                this->transport->SendMessageToReplica(this, query_md->primary_coordinator_group, idx,
                    query_md->relay_data[query->relay_fragment_id()].second);
                // send to client
                this->transport->SendMessage(this, *query_md->original_client,
                    query_md->relay_data[query->relay_fragment_id()].first);
                return;
            } else {
                Debug("Did not find corresponding request from server to query[%lu:%lu:%d]", query->query_seq_num(), query->client_id(), query->retry_version());
            }
        }
        if(query->retry_version() == 0 && !query_md->has_query){
            //This is the first query mention. This will lead to an execution.
            Debug("Received Query cmd. Query Request[%lu:%lu:%d] (client:q-seq:retry-ver)", query->query_seq_num(), query->client_id(), query->retry_version(), query_md->retry_version);
        }
        else if(query->retry_version() < query_md->retry_version){
            Debug("Retry version for Query Request Query[%lu:%lu:%d] (client:q-seq:retry-ver) is outdated. Currently %d", query->query_seq_num(), query->client_id(), query->retry_version(), query_md->retry_version);
            valid = false;
        }
        else if(query->retry_version() == query_md->retry_version){  //TODO: if have result, return result
            ////Return if already received query or sync for the retry version, and sync is not waiting for query. (I.e. no need to process Query) (implies result will be sent.)
            if(query_md->executed_query || query_md->started_sync && !query_md->waiting_sync){ 
                Debug("Already received Sync or Query for Query[%lu:%lu:%d] (client:q-seq:retry-ver). Skipping Query", query->query_seq_num(), query->client_id(), query->retry_version(), query_md->retry_version);
                valid = false;
            }
        }
        if(!valid){
            delete query;
            if(params.mainThreadDispatching && (!params.dispatchMessageReceive || params.query_params.parallel_queries)) FreeQueryRequestMessage(&msg);
            return;
        }
    }

    //6) Update retry version and reset MetaData if new; skip if old/existing retry version.
    if(query->retry_version() > query_md->retry_version){     
        Debug("Retrying Query [%lu:%lu] %s. Retry version: %d. Last version: %d. New req_id: %d", query->query_seq_num(), query->client_id(), query_md->query_cmd.c_str(), query->retry_version(), query_md->retry_version, msg.req_id());
        if(query->retry_version()>1) Warning("Investigate what is causing retry for query [%lu:%lu:%d] %s", query->query_seq_num(), query->client_id(), query->retry_version(), query_md->query_cmd.c_str());
        query_md->ClearMetaData(queryId); //start new sync round
        query_md->req_id = msg.req_id();
         //Delete current missingTxns.   -- NOTE: Currently NOT necessary for correctness, because UpdateWaitingQueries checks whether retry version is still current. But good for garbage collection.
        queryMissingTxns.erase(QueryRetryId(queryId, query_md->retry_version, (params.query_params.signClientQueries && params.query_params.cacheReadSet && params.hashDigest)));
        query_md->retry_version = query->retry_version();
    }
    // else if(query->retry_version() == query_md->retry_version){
    //     // //Return if already received sync for the retry version, and sync is not waiting for query. (I.e. no need to process Query)
    //     // if(query_md->started_sync && !query_md->waiting_sync){
    //     //     delete query;
    //     //     if(params.mainThreadDispatching && (!params.dispatchMessageReceive || params.query_params.parallel_queries)) FreeQueryRequestMessage(&msg);
    //     //     return;
    //     // }
    //     //ignore if already processed query once (i.e. don't exec twice per version) 
    //     if(!newQuery){ 
    //         if(query_md->has_result){
                
    //             Panic("Duplicate query Request for current retry version"); //TODO: FIXME: Reply directly with result for current version. (or do nothing)
    //             delete query;
    //             if(params.mainThreadDispatching && (!params.dispatchMessageReceive || params.query_params.parallel_queries)) FreeQueryRequestMessage(&msg);
    //             return;
    //         }
    //         else{
    //             Panic("Duplicate query Request for current retry version, but no result"); //FIXME: Do Nothing.
    //             delete query;
    //             if(params.mainThreadDispatching && (!params.dispatchMessageReceive || params.query_params.parallel_queries)) FreeQueryRequestMessage(&msg);
    //             return;
    //         }
    //     } 
    // }
    // else{
    //     Panic("Requesting Query with outdating retry version");
    //     return;
    // }


     if(!query_md->has_query){ //Wait for command. E.g. when retry version arrives before original version
    //Note: Have updated retry versions and req_id's, but have not started execution
        //q automatically released
        if(params.mainThreadDispatching && (!params.dispatchMessageReceive || params.query_params.parallel_queries)) FreeQueryRequestMessage(&msg);
        return;
    }

    //EXECUTE:

    //7) Record whether current retry version uses optimistic tx-ids or not
    if(msg.has_optimistic_txid()) query_md->useOptimisticTxId = msg.optimistic_txid(); 
    Debug("Query using Optimistic Txid? %d", msg.optimistic_txid());

    //8) Process Query only if designated for reply; and if there is no Sync already waiting for this retry version
    query_md->designated_for_reply = msg.designated_for_reply();
    query_md->query_id = queryId;
    query_md->relay_query_id = query->has_relay_query_id() ? query->relay_query_id() : std::string();
    if(query->has_relay_query_id()) {
        // map relay query ID to actual query ID
        queryIdToFragmentMap::accessor acc;
        queryIdToFragmentQueryID.insert(acc, query->relay_query_id());

        acc->second.push_back(query_md->query_id);
    }
    query_md->has_relay_fragment_id = query->has_relay_fragment_id();
    query_md->relay_fragment_id = query->has_relay_fragment_id() ? query->relay_fragment_id() : 0;
    if(params.direct_send_to_replica && !params.ignore_subquery_confirmation && !from_replica) {
         //&& is_internal_relay_fragment
        // received client query instruction first before replica
        query_md->client_query_verification.insert(query_md->relay_fragment_id);
        q->second->original_client = remote.clone();
    }
    if (query_md->fanout_root_query_cmd.empty()) {
        query_md->fanout_root_query_cmd = query->query_cmd();
    }
    // query_md->primary_coordinator_group = primary_coordinator_group;
    query_md->initial_target_groups.clear();
    for (const auto &g : query->initial_target_groups()) {
        query_md->initial_target_groups.insert(g);
    }
    if (query_md->initial_target_groups.empty()) {
        query_md->initial_target_groups.insert(primary_coordinator_group);
    }

    // if (params.use_sharded_db && query_md->initial_target_groups.size() <= 1 && !query_md->query_cmd.empty()) {
    //     auto *sharded_store = dynamic_cast<ShardedTableStore *>(table_store);
    //     if (sharded_store != nullptr) {
    //         std::vector<uint64_t> seed_groups(query_md->initial_target_groups.begin(), query_md->initial_target_groups.end());
    //         auto inferred_fragments = sharded_store->DecomposeIntoShardSubqueries(
    //             query_md->query_cmd,
    //             static_cast<uint64_t>(groupIdx),
    //             seed_groups);

    //         std::set<uint64_t> inferred_groups;
    //         for (const auto &fragment : inferred_fragments) {
    //             inferred_groups.insert(std::get<0>(fragment));
    //         }

    //         if (!inferred_groups.empty() && inferred_groups.size() > query_md->initial_target_groups.size()) {
    //             query_md->initial_target_groups = std::move(inferred_groups);
    //             Warning("Server expanded initial target groups for Query[%lu:%lu:%lu] to %zu groups based on per-table shard decomposition",
    //                     query_md->query_seq_num,
    //                     query_md->client_id,
    //                     query_md->retry_version,
    //                     query_md->initial_target_groups.size());
    //         }
    //     }
    // }
    // clear readset here first before multi shard query is planned
    query_md->queryResultReply->mutable_result()->mutable_query_read_set()->Clear();
    if (!query_md->fanout_started && query_md->designated_for_reply &&
        groupIdx == static_cast<int>(query_md->primary_coordinator_group) &&
        query_md->initial_target_groups.size() > 1) {
        PlanMultiShardQuery(query_md, queryId, remote, msg, query);
    }
    query_md->start_query = handlequery_start;
    bool execute_for_coordinator_fanout =
        !query_md->designated_for_reply &&
        query_md->initial_target_groups.find(static_cast<uint64_t>(groupIdx)) != query_md->initial_target_groups.end() &&
        (!query_md->relay_query_id.empty() ||
         query_md->primary_coordinator_group != static_cast<uint64_t>(groupIdx));

    if (execute_for_coordinator_fanout && !query_md->waiting_sync) {
        Debug("Replica executing cross-shard fragment for coordinator Query[%lu:%lu:%lu]. local_group=%d coordinator_group=%lu relay_query_id_present=%d relay_fragment_id_present=%d",
                query_md->query_seq_num,
                query_md->client_id,
                query_md->retry_version,
                groupIdx,
                query_md->primary_coordinator_group,
                !query_md->relay_query_id.empty(),
                query_md->has_relay_fragment_id);
        if (query_md->primary_coordinator_group != static_cast<uint64_t>(groupIdx)) {
            Debug("Non-coordinator shard executing client-forwarded query fragment. Query[%lu:%lu:%lu] local_group=%d coordinator_group=%lu req_id=%lu relay_query_id=%s",
                    query_md->query_seq_num,
                    query_md->client_id,
                    query_md->retry_version,
                    groupIdx,
                    query_md->primary_coordinator_group,
                    query_md->req_id,
                    BytesToHex(query_md->relay_query_id, 16).c_str());
        }

        // Fanout fragments must return relayable result payloads via SendQueryReply.
        // ExecQueryEagerly already populates queryResultReply and invokes SendQueryReply.
        Debug("Exec fanout fragment through eager result path for QueryId[%s]. designated_for_reply=%d",
              BytesToHex(queryId, 16).c_str(),
              msg.designated_for_reply());
        ExecQueryEagerly(q, query_md, queryId);

        if(params.mainThreadDispatching && (!params.dispatchMessageReceive || params.query_params.parallel_queries)) FreeQueryRequestMessage(&msg);
        return;
    }

    //If Eager Exec --> Skip sync and just execute on local state --> Call EagerExec function: Calls same exec as HandleSyncCallback (but without materializing snapshot) + SendQueryResult.
    if((query_md->designated_for_reply || params.query_params.cacheReadSet) && msg.has_eager_exec() && msg.eager_exec() && !query_md->waiting_sync){  //If waiting_sync => ProcessSync. (must be on eagerPlusSnapshot)
        //Note: If eager exec on && caching read set --> all must execute.
        Debug("ExecQueryEagerly. QueryId[%s]. Designated for reply? %d", BytesToHex(queryId, 16).c_str(), msg.designated_for_reply());
        ExecQueryEagerly(q, query_md, queryId);

        Debug("Finish ExecQueryEagerly. QueryId[%s]. Designated for reply? %d", BytesToHex(queryId, 16).c_str(), msg.designated_for_reply());
        if(params.mainThreadDispatching && (!params.dispatchMessageReceive || params.query_params.parallel_queries)) FreeQueryRequestMessage(&msg);

        return;
    }

    // should not trigger for execute for coordinator fanout
    if(query_md->designated_for_reply && !query_md->waiting_sync){
        ProcessQuery(q, remote, query, query_md);
    }
    else{  //If not designated for reply, or sync is already waiting -> no need to process query. //TODO: In this case ideally shouldn't send Query separately at all -> Send it together with Sync and add to q_md then.
        delete query;
        if(query_md->waiting_sync){ //Wake waiting Sync
            UW_ASSERT(query_md->merged_ss_msg != nullptr);
            ProcessSync(q, *query_md->original_client, query_md->merged_ss_msg, &queryId, query_md);
        }
    }
    //q automatically released
    if(params.mainThreadDispatching && (!params.dispatchMessageReceive || params.query_params.parallel_queries)) FreeQueryRequestMessage(&msg);
   
}


void Server::ProcessPointQuery(const uint64_t &reqId, proto::Query *query, const TransportAddress &remote){

    Timestamp ts(query->timestamp()); 

    Debug("PointQuery[%lu:%lu] (client_id, query_seq) %s.", query->client_id(), query->query_seq_num(), query->query_cmd().c_str());

    proto::PointQueryResultReply *pointQueryReply = GetUnusedPointQueryResultReply(); 
    pointQueryReply->set_req_id(reqId);
    pointQueryReply->set_replica_id(id);

    //1) Execute
    proto::Write *write = pointQueryReply->mutable_write();
    const proto::CommittedProof *committedProof = nullptr;
    std::string enc_primary_key;  //TODO: Replace with query->primary_enc_key()

   
    //If MVTSO: Read prepared, Set RTS
    if (occType == MVTSO) {
        //Sets RTS timestamp. Favors readers commit chances.
        Debug("Set up RTS for PointQuery[%lu:%lu]", query->client_id(), query->query_seq_num());
        SetRTS(ts, query->primary_enc_key());
    }

    // struct timespec ts_end2;
    // clock_gettime(CLOCK_MONOTONIC, &ts_end2);
    // uint64_t microseconds_end2 = ts_end2.tv_sec * 1000 * 1000 + ts_end2.tv_nsec / 1000;
    // auto duration2 = microseconds_end2 - microseconds_start;
    // Warning("PointQuery exec PRE duration: %d us. Q[%s] [%lu:%lu]", duration2, query->query_cmd().c_str(), query->client_id(), query->query_seq_num());
    
    if(simulate_point_kv){ //WARNING: FIXME: This is only Test/Profile logic -> TODO: Implement KV-store version directly. 
        //Read committed value.
         std::pair<Timestamp, Server::Value> tsVal;
        //find committed write value to read from
        Debug("Simulate point kv for key: %s", query->primary_enc_key().c_str());
        bool committed_exists = store.get(query->primary_enc_key(), ts, tsVal);
        UW_ASSERT(committed_exists);

        //Create dummy result.
        sql::QueryResultProtoBuilder queryResultBuilder;
        RowProto *row = queryResultBuilder.new_row();
            
        queryResultBuilder.add_column("key");
        queryResultBuilder.add_column("value");
                
        std::string key = query->primary_enc_key();
        queryResultBuilder.AddToRow(row, key); 

        //std::string value = "101"; //TODO: Make a value of the right size...
        std::string value = tsVal.second.val;
        queryResultBuilder.AddToRow(row, value); 
            
        write->set_committed_value(queryResultBuilder.get_result()->SerializeAsString()); // Note: This "clears" the builder

        tsVal.first.serialize(write->mutable_committed_timestamp());

        *pointQueryReply->mutable_proof() = *tsVal.second.proof;
        
    }
    

    if(!simulate_point_kv){
        table_store->ExecPointRead(query->query_cmd(), enc_primary_key, ts, write, committedProof);
    
   
        if(write->has_committed_value()){ 
            UW_ASSERT(committedProof); //proof must exist
            *pointQueryReply->mutable_proof() = *committedProof; //FIXME: Debug Seg here
        } 
    }

    // Notice("Query[%lu:%lu] read set. committed[%lu:%lu], prepared[%lu][%lu]", ts.getTimestamp(), ts.getID(), 
    //             write->committed_timestamp().timestamp(), write->committed_timestamp().id(),
    //             write->prepared_timestamp().timestamp(), write->prepared_timestamp().timestamp());
    
    if(TEST_QUERY) TEST_QUERY_f(write, pointQueryReply);

    delete query;
    

    //2) Sign & Send Reply
    TransportAddress *remoteCopy = remote.clone();

    //auto sendCB = [this, remoteCopy, readReply, c_id = msg.timestamp().id(), req_id=msg.req_id()]() {
    //Debug("Sent ReadReply[%lu:%lu]", c_id, req_id);  
    // stats.Increment("query_exec");
    auto sendCB = [this, remoteCopy, pointQueryReply]() {
        this->transport->SendMessage(this, *remoteCopy, *pointQueryReply);
        delete remoteCopy;
        //Panic("stop here");
        FreePointQueryResultReply(pointQueryReply);
    }; 

     //TODO: This code does not sign a message if there is no value at all (or if verifyDeps == false and there is only a prepared, i.e. no committed, value) -- change it so it always signs. 
    if (params.validateProofs && params.signedMessages && (write->has_committed_value() || (params.verifyDeps && write->has_prepared_value()))) { 
        write = pointQueryReply->release_write();
         
        SignSendReadReply(write, pointQueryReply->mutable_signed_write(), sendCB);
    }
    else{
       
        sendCB();
    }
}

void Server::ProcessQuery(queryMetaDataMap::accessor &q, const TransportAddress &remote, proto::Query *query, QueryMetaData *query_md){

    query_md->executed_query = true;

    //Reply object.
     proto::SyncReply *syncReply = new proto::SyncReply(); //TODO: change to GetUnused
    syncReply->set_req_id(query_md->req_id);
    
    // 1) Find Snapshot
    proto::LocalSnapshot *local_ss = syncReply->mutable_local_ss();
   
    //Set LocalSnapshot
    syncReply->set_optimistic_tx_id(query_md->useOptimisticTxId);
    query_md->snapshot_mgr.InitLocalSnapshot(local_ss, query->query_seq_num(), query->client_id(), id, query_md->useOptimisticTxId);
    Debug("Use optimistic TxId for snapshot: %d", query_md->useOptimisticTxId);
    //TODO: perform exec and snapshot together if flag query_params.eagerPlusSnapshot is set.
    FindSnapshot(query_md, query);

    query_md->snapshot_mgr.SealLocalSnapshot(); //Remove duplicate ids and compress if applicable.
    q.release();
  

    // 3) Send Snapshot in SyncReply

    //sign & send reply.
    if (params.validateProofs && params.signedMessages) {
        Debug("Sign Query Sync Reply for Query[%lu:%lu:%d]", query->query_seq_num(), query->client_id(), query->retry_version());

     if(false) { //params.queryReplyBatch){
         TransportAddress *remoteCopy = remote.clone();
         auto sendCB = [this, remoteCopy, syncReply]() {
            this->transport->SendMessage(this, *remoteCopy, *syncReply); 
            delete remoteCopy;
            delete syncReply;
        };
         proto::LocalSnapshot *ls = syncReply->release_local_ss();
         MessageToSign(ls, syncReply->mutable_signed_local_ss(), [sendCB, ls]() {
            sendCB();
             Debug("Sent Signed Query Sync Snapshot for Query[%lu:%lu]", ls->query_seq_num(), ls->client_id());
            delete ls;
        });
     }
     else{ //realistically don't ever need to batch query sigs --> batching helps with amortized sig generation, but not with verificiation since client don't forward proofs.
        proto::LocalSnapshot *ls = syncReply->release_local_ss();
        if(params.signatureBatchSize == 1){
            SignMessage(ls, keyManager->GetPrivateKey(id), id, syncReply->mutable_signed_local_ss());
        }
        else{
            std::vector<::google::protobuf::Message *> msgs;
            msgs.push_back(ls);
            std::vector<proto::SignedMessage *> smsgs;
            smsgs.push_back(syncReply->mutable_signed_local_ss());
            SignMessages(msgs, keyManager->GetPrivateKey(id), id, smsgs, params.merkleBranchFactor);
        }
        this->transport->SendMessage(this, remote, *syncReply);
        Debug("Sent Signed Query Sync Snapshot for Query[%lu:%lu:%d]", ls->query_seq_num(), ls->client_id(), query->retry_version());
        delete syncReply;
        delete ls;
     }
    }
    else{
        this->transport->SendMessage(this, remote, *syncReply);
    }
   
    delete query;
}



////////////////////Handle Sync

 
void Server::HandleSync(const TransportAddress &remote, proto::SyncClientProposal &msg){
    // 1) Parse Message
     proto::MergedSnapshot *merged_ss;
     const std::string *queryId;
     std::string query_id;

    // 2) Compute query Digest 
     // needed locate the query state cached (e.g. local snapshot, intermediate read sets, etc.)
    if(params.query_params.signClientQueries && params.query_params.cacheReadSet){
        merged_ss = new proto::MergedSnapshot(); //TODO: replace with GetUnused
        merged_ss->ParseFromString(msg.signed_merged_ss().data());
        queryId = &merged_ss->query_digest();
    }
    else{
         //For now, can also index via (client id, query seq_num) pair. Just define an ordering function for query id pair. (In this case, unique string combination)
        merged_ss = msg.release_merged_ss();
        //query_id =  "[" + std::to_string(merged_ss->query_seq_num()) + ":" + std::to_string(merged_ss->client_id()) + "]";
        //queryId = &query_id;
        queryId = &merged_ss->query_digest();
    }
    Debug("Received Query Sync Proposal for Query[%lu:%lu:%d]", merged_ss->query_seq_num(), merged_ss->client_id(), merged_ss->retry_version());

    // if(merged_ss->retry_version() > 0){
    //     for(auto &[ts, replica_list] : merged_ss->merged_ts()){
    //         Notice("MergedSS contains TS_id: %lu", ts);
    //         for(auto &replica: replica_list.replicas()){
    //             Notice("   Replica list has replica: %d", replica);
    //         }
    //     }
    //     for(auto &[tx, replica_list] : merged_ss->merged_txns()){
    //         Notice("MergedSS contains TX_id: %s", BytesToHex(tx, 256).c_str());
    //         for(auto &replica: replica_list.replicas()){
    //             Notice("   Replica list has replica: %d", replica);
    //         }
    //     }
    // }

     //Only process if below watermark.
    clientQueryWatermarkMap::const_accessor qw;
    if(clientQueryWatermark.find(qw, merged_ss->client_id()) && qw->second >= merged_ss->query_seq_num()){
    //if(clientQueryWatermark[merged_ss->client_id()] >= merged_ss->query_seq_num()){
        Debug("IGNORE Sync Proposal for Query[%lu:%lu:%d]. Below WM: %d", merged_ss->query_seq_num(), merged_ss->client_id(), merged_ss->retry_version(), qw->second);
        delete merged_ss; 
        if(params.mainThreadDispatching && (!params.dispatchMessageReceive || params.query_params.parallel_queries)) FreeSyncClientProposalMessage(&msg);
        return;
    }
    qw.release();


    // 3) Check whether retry version is still relevant
    queryMetaDataMap::accessor q;
    bool hasQuery = queryMetaData.find(q, *queryId);
    if(hasQuery){
        QueryMetaData *query_md = q->second;
        if(merged_ss->retry_version() < query_md->retry_version || (merged_ss->retry_version() == query_md->retry_version && query_md->started_sync)){
            Debug("[SYNC-STALL] DROP Sync Query[%lu:%lu:%d]: proposed ver < stored ver %d (%d) OR started_sync=%d. has_result=%d. (No progress: sync dropped)",
                    merged_ss->query_seq_num(), merged_ss->client_id(), merged_ss->retry_version(),
                    query_md->retry_version, merged_ss->retry_version() < query_md->retry_version,
                    query_md->started_sync, query_md->has_result);
            Debug("Retry version for Sync Request Query[%lu:%lu:%d] is outdated (currently %d) OR started sync.", merged_ss->query_seq_num(), merged_ss->client_id(), merged_ss->retry_version(), query_md->retry_version);
             //TODO: if have result, return result
            //if(query_md->has_result){}    // Note: if already received sync for the retry version then result will be sent...
            delete merged_ss;
            if(params.mainThreadDispatching && (!params.dispatchMessageReceive || params.query_params.parallel_queries)) FreeSyncClientProposalMessage(&msg);
            return;
        }
        Debug("Have received Query[%lu:%lu:%d] with Id: %s", merged_ss->client_id(), merged_ss->query_seq_num(), merged_ss->retry_version(), BytesToHex(*queryId, 16).c_str());
    }
    else{
        Debug("Have not received Query[%lu:%lu:%d] with Id: %s", merged_ss->client_id(), merged_ss->query_seq_num(), merged_ss->retry_version(), BytesToHex(*queryId, 16).c_str());
    }

     //4) Authenticate Client Proposal if applicable     
            //TODO: need it to be signed not only for read set equiv, but so that only original client can send this request. Authenticated channels may suffice.
    if(params.query_params.signClientQueries && params.query_params.cacheReadSet){ 
        if(!VerifyClientSyncProposal(msg, *queryId)){ // Does not really need to be parallelized, since query handling is probably already on a worker thread.
            delete merged_ss;
            if(params.mainThreadDispatching && (!params.dispatchMessageReceive || params.query_params.parallel_queries)) FreeSyncClientProposalMessage(&msg);
            Panic("Invalid client signature"); //Report/blacklist client.
            return;
        }
    }

    //5) Update meta data if new retry version
    //queryMetaDataMap::accessor q;
    //if(queryMetaData.insert(q, *queryId)){

    bool re_check = false;
            //Note: tbb find and insert are not atomic: Find does not take a lock if noQuery; before insert can claim lock another thread might add query. 
            //==> Must check whether query is the first -- and if not, must re-check (technically it's the first check since hasQuery must have been false) retry version and sync status
    if(!hasQuery){
        re_check = !queryMetaData.insert(q, *queryId);  
        if(!re_check){
            uint64_t coord_group = msg.has_primary_coord_group() ? msg.primary_coord_group() : -1;
            Debug("Created new QueryMD[%lu:%lu:%lu] at sync for query ID %s at coord group %lu", merged_ss->query_seq_num(), merged_ss->client_id(), merged_ss->retry_version(), BytesToHex(*queryId, 16).c_str(), coord_group);
            q->second = new QueryMetaData(merged_ss->query_seq_num(), merged_ss->client_id(), &params.query_params, msg.has_primary_coord_group() ? msg.primary_coord_group() : -1);
        }
    }
    QueryMetaData *query_md = q->second;    

    if(re_check){ //must re-check retry-version because tbb lookup and insert are not atomic...
        //Ignore if retry version old, or we already started sync for this retry version.
        if(merged_ss->retry_version() < query_md->retry_version || (merged_ss->retry_version() == query_md->retry_version && query_md->started_sync)){
            Debug("[SYNC-STALL] DROP Sync (re_check) Query[%lu:%lu:%d]: proposed ver < stored ver %d OR started_sync=%d. (No progress: sync dropped)",
                    merged_ss->query_seq_num(), merged_ss->client_id(), merged_ss->retry_version(),
                    query_md->retry_version, query_md->started_sync);
            Debug("Retry version for Sync Request Query[%lu:%lu:%d]is outdated (currently %d) OR started sync.", merged_ss->query_seq_num(), merged_ss->client_id(), merged_ss->retry_version(), query_md->retry_version);
            delete merged_ss;
            if(params.mainThreadDispatching && (!params.dispatchMessageReceive || params.query_params.parallel_queries)) FreeSyncClientProposalMessage(&msg);
            return;
        }
    }

    if(merged_ss->retry_version() > query_md->retry_version){ 
        query_md->ClearMetaData(*queryId);
        Debug("Sync Request Query[%lu:%lu:%d]update retry version. Clear Meta Data", merged_ss->query_seq_num(), merged_ss->client_id(), merged_ss->retry_version());
        query_md->req_id = msg.req_id();
          //Delete current missingTxns.   -- NOTE: Currently NOT necessary for correctness, because UpdateWaitingQueries checks whether retry version is still current. But good for garbage collection.
        queryMissingTxns.erase(QueryRetryId(*queryId, query_md->retry_version, (params.query_params.signClientQueries && params.query_params.cacheReadSet && params.hashDigest)));
        query_md->retry_version = merged_ss->retry_version();
    }
    // if(query_md->fanout_is_decomposed) {
    //     // is sharded query, so clear local metadata
    //     query_md->ClearMetaData(*queryId);
    // }
    query_md->sent_reply = false; // set to false unconditionally for handlesync.
    query_md->started_sync = true;
    query_md->designated_for_reply = msg.designated_for_reply();

    Debug("Process Sync Proposal for Query[%lu:%lu:%d] or register waiting for Query: %lu", merged_ss->query_seq_num(), merged_ss->client_id(), merged_ss->retry_version(), query_md->has_query);
    stats.Increment("handle_sync");
    if(query_md->has_query){
        Debug("[SYNC-STALL] Sync Query[%lu:%lu:%d] has_query=1 -> ProcessSync. retry_ver=%d deferred_queries=%lu fanout_decomposed=%d",
                merged_ss->query_seq_num(), merged_ss->client_id(), merged_ss->retry_version(),
                query_md->retry_version, query_md->deferred_queries.size(), query_md->fanout_is_decomposed);
        ProcessSync(q, remote, merged_ss, queryId, query_md);
    }
    else{ //Wait for Query to arrive first. (With FIFO channels Query should arrive first; but with multithreading, sync might be processed first.)
        Debug("[SYNC-STALL] Sync Query[%lu:%lu:%d] has_query=0 -> RegisterWaitingSync (waiting for Query cmd to arrive). (No progress until Query arrives)",
                merged_ss->query_seq_num(), merged_ss->client_id(), merged_ss->retry_version());
        query_md->RegisterWaitingSync(merged_ss, remote); //query_md -> waiting_sync = true
    }
   
    if(params.mainThreadDispatching && (!params.dispatchMessageReceive || params.query_params.parallel_queries)) FreeSyncClientProposalMessage(&msg);

}


void Server::ProcessSync(queryMetaDataMap::accessor &q, const TransportAddress &remote, proto::MergedSnapshot *merged_ss, const std::string *queryId, QueryMetaData *query_md) { 

    query_md->merged_ss_msg = merged_ss; 

    bool fullyMaterialized = true;

    //1) Determine all missing transactions 
    std::map<uint64_t, proto::RequestMissingTxns> replica_requests = {};

    std::string query_retry_id = QueryRetryId(*queryId, query_md->retry_version, (params.query_params.signClientQueries && params.query_params.cacheReadSet && params.hashDigest)); 
    Debug("Query id: %s. Query retry id: %s", BytesToHex(*queryId, 16).c_str(), BytesToHex(query_retry_id, 24).c_str());
    
    queryMissingTxnsMap::accessor qm;
    bool first_qm = queryMissingTxns.insert(qm, query_retry_id); //Note: ClearMetaData: Deletes previous retry_version.
    UW_ASSERT(first_qm); //ProcessSync should never be called twice for one retry version.

    // In SetWaiting -> add missing to qm->second. (pass qm->second as arg.)
    std::unordered_map<std::string, uint64_t> &missing_txns = qm->second.missing_txns; //query_md->missing_txns;  //Set of TX waiting to be materialized
    std::unordered_map<uint64_t, uint64_t> &missing_ts = qm->second.missing_ts; //querHandleReqy_md->missing_ts;
    // If missing empty after checking snapshot -> erase again
    
     //Note: SetWaiting needs to pass query_retry_id, not queryId.
    query_md->is_waiting = true; //Note: Tentatively needs to set first before registering waiters. If not actually waiting, correct after!
    //TODO: is _waiting_ still necessary now that Update orchestration is on a per retry basis?

    //Using normal tx-id
    if(!query_md->useOptimisticTxId){
         //txn_replicas_pair
        for(auto const &[tx_id, replica_list] : merged_ss->merged_txns()){
            Debug("Snapshot for Query Sync Proposal[%lu:%lu:%d] contains tx_id [%s]", merged_ss->query_seq_num(), merged_ss->client_id(), merged_ss->retry_version(), BytesToHex(tx_id, 16).c_str());
            //query_md->merged_ss.insert(tx_id); //store snapshot locally. //DEPRECATED -->  now just storing the merged_ss_msg directly
            
            //Check whether replica has the txn & whether it is already materialized
            fullyMaterialized &= CheckPresence(tx_id, query_retry_id, query_md, replica_requests, replica_list, missing_txns); 
        }

        //if using UTF8_safe_mode then read the tx_ids from merged_txns_utf, but move them into the map so the remainingcode works as intended
        for(auto &tx_data : merged_ss->merged_txns_utf()){
            //move over into map
            (*merged_ss->mutable_merged_txns())[tx_data.txn()];

             Debug("Snapshot for Query Sync Proposal[%lu:%lu:%d] contains tx_id [%s]", merged_ss->query_seq_num(), merged_ss->client_id(), merged_ss->retry_version(), BytesToHex(tx_data.txn(), 16).c_str());    
            //Check whether replica has the txn & whether it is already materialized
            fullyMaterialized &= CheckPresence(tx_data.txn(), query_retry_id, query_md, replica_requests, tx_data.replica_list(), missing_txns); 
        }
        merged_ss->clear_merged_txns_utf();
    }
    //else: Using optimistic tx-id (i.e. TS)
    if(query_md->useOptimisticTxId){
        query_md->snapshot_mgr.OpenMergedSnapshot(merged_ss); //Decompresses if applicable 
        for(auto const &[ts_id, replica_list] : merged_ss->merged_ts()){
            Debug("Snapshot for Query Sync Proposal[%lu:%lu:%d] contains ts_id [%lu]", merged_ss->query_seq_num(), merged_ss->client_id(), merged_ss->retry_version(), ts_id);
            
            //Check whether replica has the txn & whether it is already materialized
            fullyMaterialized &= CheckPresence(ts_id, query_retry_id, query_md, replica_requests, replica_list, missing_txns, missing_ts);
        }
    }
    
    //Update queryMissingTxns meta data.
    if(!missing_txns.empty() || !missing_ts.empty()){
        qm->second.query_id = *queryId;  //Needed to lookup QueryMetaData upon waking.
        qm->second.retry_version = query_md->retry_version;
    } 
    else{ //missing_txns.empty() && missing_ts.empty()
        Debug("No missing txns for Query Retry id %s", BytesToHex(query_retry_id, 16).c_str());
        queryMissingTxns.erase(qm); //No missing transactions -> no need to wait.
    }
    qm.release();

    //2)  //Request any missing transactions (via txid) & add to state

    //NOTE: May want to avoid redundant sync of same Tx-id.
    //TODO: Check waitingQueries map: If it already has an entry for a tx-id, then we DONT need to request it again.. Already in flight. ==> Just update the waitingList
    //Currently processing/verifying duplicate supply messages.
    //HOWEVER: Correlating sync request messages can cause byz independence issues. Different clients could include different f+1 replicas to fetch from (cannot tell which are honest/byz)
            //Can solve this by recording in WaitingQueries from which replicas we requested  //Or for simplicity we can send to all.
  
    //If no missing_txn ==> already fully synced. Exec callback direclty
    if(!replica_requests.empty()){
    //if there are missng txn, i.e. replica_requests not empty ==> send out sync requests.
        //query_md->is_waiting = true; //Note: If query is waiting, but (byz) client supplied wrong/insufficient replicas to sync from ==> query loses liveness.
        Debug("Sync State incomplete for Query[%lu:%lu:%d]", merged_ss->query_seq_num(), merged_ss->client_id(), merged_ss->retry_version()); 
        for(auto const &[replica_idx, replica_req] : replica_requests){
            if(replica_idx == idx) Panic("Should never request from self");
            transport->SendMessageToReplica(this, groupIdx, replica_idx, replica_req);
            Debug("Replica %d Request Data Sync from replica %d", replica_req.replica_idx(), replica_idx); 
            // for(auto const& txn : replica_req.missing_txn()){ std::cerr << "Requesting txn : " << (BytesToHex(txn, 16)) << std::endl;}
        }
        stats.Increment("RequestMissing");
    }

    Debug("Query[%s][ver:%d] has been fullyMat? %d", BytesToHex(*queryId, 16).c_str(), query_md->retry_version, fullyMaterialized);
    
    //else: if no missing Txns & all already materialized
    //Note: fullyMaterialized == missing_txns.empty() && missing_ts.empty()
    if(fullyMaterialized){
        Debug("[SYNC-STALL] ProcessSync Query[%lu:%lu:%d] fullyMaterialized -> HandleSyncCallback. missing_txns=%lu missing_ts=%lu",
                merged_ss->query_seq_num(), merged_ss->client_id(), merged_ss->retry_version(),
                missing_txns.size(), missing_ts.size());
        query_md->is_waiting = false;
        return HandleSyncCallback(q, query_md, *queryId);
    }


    //Note: If query is waiting, but (byz) client supplied wrong/insufficient replicas to sync from ==> query loses liveness.
    Debug("[SYNC-STALL] ProcessSync Query[%lu:%lu:%d] WAITING on materialization: missing_txns=%lu missing_ts=%lu replica_requests=%lu. (No progress until missing txns materialize)",
            merged_ss->query_seq_num(), merged_ss->client_id(), merged_ss->retry_version(),
            missing_txns.size(), missing_ts.size(), replica_requests.size());
    Debug("Query[%lu:%lu][%s][ver:%d] is waiting!", query_md->query_seq_num, query_md->client_id, BytesToHex(*queryId, 16).c_str(), query_md->retry_version);

    q.release();

    if(TEST_MATERIALIZE) TEST_MATERIALIZE_f();
       
    //delete merged_ss; // ==> Deleting only upon ClearMetaData or delete query_md 
    return;
}

//Note: WARNING: must be called while holding a lock on query_md. 
void Server::HandleSyncCallback(queryMetaDataMap::accessor &q, QueryMetaData *query_md, const std::string &queryId){

    Debug("Sync complete for Query[%lu:%lu:%lu]. Starting Execution", query_md->query_seq_num, query_md->client_id, query_md->retry_version);
    query_md->is_waiting = false;
    
    // 1) Materialize Snapshot -- do nothing! already done.
        //Invariant: HandleSyncCallback is only called if snapshot is fully materialized. I.e. all txns in snapshot must be either applied to table_store or aborted

    if(TEST_READ_FROM_SS) TEST_READ_FROM_SS_f();

    // 2) Execute Query & Construct Read Set
    //Execute Query -- Go through store, and check if latest tx in store is present in syncList. If it is missing one (committed) --> reply EarlyAbort (tx cannot succeed). 
    //If prepared is missing, ignore, skip to next
    // Build Read Set while executing; Add dependencies on demand as we observe uncommitted txn touched. read set = map from key-> versions  //Note: Convert Timestamp to TimestampMessage
 
    QueryReadSetMgr queryReadSetMgr(query_md->queryResultReply->mutable_result()->mutable_query_read_set(), groupIdx, query_md->useOptimisticTxId);

    //std::string result(ExecQuery(queryReadSetMgr, query_md, true)); //TODO: Call the Read from Snapshot interface.
    if(query_md->local_non_deferred_fragments.size() >= 1) {
        // this is a multi shard query
        // make sure fragments sql queries are equal
        UW_ASSERT(query_md->query_cmd == query_md->local_non_deferred_fragments[0].second); // should be first cmd
        // UW_ASSERT(query_md->this_local_fragment == 1); // should be first frag ID
        // might need to defer until verified
        // UW_ASSERT(query_md->pending_remote_fragment_ids.empty());
        // UW_ASSERT(query_md->verified_remote_fragment_ids.empty()); // should have received all payloads
        // UW_ASSERT(!query_md->remote_fragment_payloads.empty()); // remote payload should still exist
        Debug("Executing multi-shard Query[%lu:%lu:%lu] sync local %s vs merged %s",
                query_md->query_seq_num,
                query_md->client_id,
                query_md->retry_version,
                query_md->query_cmd.c_str(),
                query_md->fanout_root_query_cmd.c_str());

        // Re-point the SnapshotManager's local snapshot at the persistent, query_md-owned
        // buffer before any sync-path deferred fragment runs EagerExecAndSnapshot (below or
        // in DispatchDeferredQueries). During the snapshot-discovery phase local_ss was set to
        // a transient buffer (e.g. the SyncReply's local_ss in ProcessQuery) that has since
        // been freed; without this re-init, EagerExecAndSnapshot -> PopulateSnapshotFromResult
        // -> AddToLocalSnapshot would write through a dangling pointer (heap-use-after-free).
        // The snapshot produced here is discarded (cleared below before sending), but it needs
        // a live target. Mirrors the eager-path setup in ExecQuery (querysync-servertools.cc).
        query_md->snapshot_mgr.InitLocalSnapshot(
            query_md->queryResultReply->mutable_result()->mutable_local_ss(),
            query_md->query_seq_num, query_md->client_id, id, query_md->useOptimisticTxId);

        query_md->local_fragment_payloads[query_md->this_local_fragment] = ExecQuery(queryReadSetMgr, query_md, true); // should resave local result in query MD?
        query_md->local_fragment_table_names[query_md->this_local_fragment] = query_md->local_non_deferred_fragments[0].first;

        bool resolved_locally_after_dispatch = false;
        if (!query_md->deferred_queries.empty()) {
            // Now that the non-deferred (driving) fragment has been re-executed against
            // the materialized snapshot, re-dispatch the deferred fragments exactly like
            // the eager path -- local ones run against the snapshot, remote ones are
            // dispatched to their owning shards.
            //
            // This must happen on EVERY sync-path execution, not just retries. The
            // deferred SQL is built by binding join-predicate values taken from the
            // driving fragment's result; on the eager path those values come from an
            // unsynchronized local read, so replicas that are at different points in
            // applying concurrent writes bind *different* values (e.g. a different
            // ib_buyer_id when a bid lands concurrently). Replaying the eager-captured
            // sync_local_deferred_fragments SQL here would carry that divergence straight
            // through the snapshot phase: each replica would probe the dependent table
            // with its own stale value, produce a different result and read set, and the
            // client would never assemble a result quorum -- which is exactly the point
            // of running the sync path. Rebuilding from the snapshot-consistent driving
            // result makes all replicas bind the same values and route identically.
            //
            // Rebuilding (rather than replaying) also re-runs partitioning, so a fragment
            // whose owning shard changed is routed correctly.
            Debug("Sync-path deferred dispatch for Query[%lu:%lu:%lu]: re-dispatching %lu deferred fragment(s) after re-executing non-deferred query",
                    query_md->query_seq_num, query_md->client_id, query_md->retry_version,
                    query_md->deferred_queries.size());
            Debug("[SYNC-STALL] HandleSyncCallback Query[%lu:%lu:%lu] retry sync-path deferred dispatch: %lu deferred_queries, fanout_decomposed=%d, pending_remote=%lu pending_local=%lu",
                    query_md->query_seq_num, query_md->client_id, query_md->retry_version,
                    query_md->deferred_queries.size(), query_md->fanout_is_decomposed,
                    query_md->pending_remote_fragment_ids.size(), query_md->pending_local_fragment_ids.size());
            const bool was_decomposed = query_md->fanout_is_decomposed;
            DispatchDeferredQueries(query_md, queryId, /*sync_phase=*/true);
            // DispatchDeferredQueries may short-circuit an empty join and clear the
            // fanout/decomposition metadata; in that case the final result already
            // sits in local_fragment_payloads[this_local_fragment] and there is nothing
            // left to merge.
            if (was_decomposed && !query_md->fanout_is_decomposed) {
                resolved_locally_after_dispatch = true;
                auto it = query_md->local_fragment_payloads.find(query_md->this_local_fragment);
                if (it != query_md->local_fragment_payloads.end()) {
                    query_md->queryResultReply->mutable_result()->set_query_result(it->second);
                }
                query_md->has_result = true;
                Debug("[SYNC-STALL] HandleSyncCallback Query[%lu:%lu:%lu] deferred dispatch RESOLVED LOCALLY (short-circuit empty join). Progress OK.",
                        query_md->query_seq_num, query_md->client_id, query_md->retry_version);
                Debug("Sync-path deferred dispatch for Query[%lu:%lu:%lu] resolved locally (short-circuit); skipping cross-shard merge",
                        query_md->query_seq_num, query_md->client_id, query_md->retry_version);
            } else if (!query_md->pending_remote_fragment_ids.empty()) {
                // Remote deferred fragments are in-flight; their results arrive
                // asynchronously via HandleShardedQueryResultData, which must finalize
                // this query with a sync reply (see sync_deferred_dispatch).
                query_md->sync_deferred_dispatch = true;
                Debug("[SYNC-STALL] HandleSyncCallback Query[%lu:%lu:%lu] set sync_deferred_dispatch=1, WAITING on %lu remote deferred fragment(s): {%s}. (No progress until HandleShardedQueryResultData receives them)",
                        query_md->query_seq_num, query_md->client_id, query_md->retry_version,
                        query_md->pending_remote_fragment_ids.size(),
                        FormatUint64Set(query_md->pending_remote_fragment_ids).c_str());
                Debug("Sync-path deferred dispatch for Query[%lu:%lu:%lu]: waiting on %lu remote deferred fragment(s)",
                        query_md->query_seq_num, query_md->client_id, query_md->retry_version,
                        query_md->pending_remote_fragment_ids.size());
            } else {
                Debug("[SYNC-STALL] HandleSyncCallback Query[%lu:%lu:%lu] deferred dispatch: all deferred fragments executed LOCALLY (no remote pending). Progress OK.",
                        query_md->query_seq_num, query_md->client_id, query_md->retry_version);
                Debug("Sync-path deferred dispatch for Query[%lu:%lu:%lu]: all deferred fragments executed locally",
                        query_md->query_seq_num, query_md->client_id, query_md->retry_version);
            }
        } else {
            // Defensive no-op safety net: reached only when deferred_queries is empty, in
            // which case sync_local_deferred_fragments is empty too (both are populated and
            // cleared together by DispatchDeferredQueries / ClearMultiShardFanoutMetadata).
            //
            // Do NOT restore this as the sync-path handler for queries that DO have deferred
            // fragments. Replaying frag.sql replays the *eager-captured* bindings, which are
            // derived from an unsynchronized read and therefore differ across replicas; that
            // divergence then survives the snapshot phase and prevents a result quorum. See
            // the comment on the branch above.
            //
            // Kept (rather than deleted) so that any future path which clears deferred_queries
            // without clearing sync_local_deferred_fragments still re-appends those local
            // deferred reads to the authoritative read set, which the QueryReadSetMgr above
            // cleared. Runs synchronously before RunRemainingLocalFragments so it completes
            // before any async fragment completion can trigger SendQueryReply.
            for (const auto &frag : query_md->sync_local_deferred_fragments) {
                proto::ReadSet deferred_read_set;
                QueryReadSetMgr deferred_rsm(&deferred_read_set, groupIdx, query_md->useOptimisticTxId);
                std::string deferred_payload = table_store->EagerExecAndSnapshot(
                    frag.sql, query_md->ts, query_md->snapshot_mgr, deferred_rsm,
                    params.query_params.snapshotPrepared_k);
                if(params.use_sharded_db){
                    // LogShardedReadSetDebug("deferred-local-fragment[SYNC]",
                    //         query_md,
                    //         deferred_read_set,
                    //         "",
                    //         false);
                    // Warning("Sync-path deferred local fragment result for Query[%lu:%lu:%lu] fragment=%lu table=%s. result = \n %s",
                    //         query_md->query_seq_num,
                    //         query_md->client_id,
                    //         query_md->retry_version,
                    //         frag.fragment_id,
                    //         frag.table_name.c_str(),
                    //         SummarizePayloadForWarning(deferred_payload, 5, 12).c_str());
                }
                AppendReadSet(query_md->queryResultReply->mutable_result()->mutable_query_read_set(), deferred_read_set);
                query_md->local_fragment_payloads[frag.fragment_id] = std::move(deferred_payload);
                query_md->local_fragment_table_names[frag.fragment_id] = frag.table_name;
            }
        }

        if(!resolved_locally_after_dispatch) {
            RunRemainingLocalFragments(query_md, queryId, query_md->ts);


            if(!query_md->pending_local_fragment_ids.empty() || !query_md->pending_remote_fragment_ids.empty() || (!query_md->verified_remote_fragment_ids.empty() && params.direct_send_to_replica)) {
                Debug("[SYNC-STALL] HandleSyncCallback Query[%lu:%lu:%lu] WAITING for remaining fragments: pending_local=%lu pending_remote={%s} verified_remote={%s} sync_deferred_dispatch=%d. (No progress until fragments arrive)",
                    query_md->query_seq_num, query_md->client_id, query_md->retry_version,
                    query_md->pending_local_fragment_ids.size(),
                    FormatUint64Set(query_md->pending_remote_fragment_ids).c_str(),
                    FormatUint64Set(query_md->verified_remote_fragment_ids).c_str(),
                    query_md->sync_deferred_dispatch);
                Debug("Waiting for remaining local/remote fragments %lu %lu %lu for Query[%lu:%lu:%lu]",
                    query_md->pending_local_fragment_ids.size(),
                    query_md->pending_remote_fragment_ids.size(),
                    query_md->verified_remote_fragment_ids.size(),
                    query_md->query_seq_num,
                    query_md->client_id,
                    query_md->retry_version);
                q.release();
                return;
            }
            query_md->queryResultReply->mutable_result()->set_query_result(ExecMultiShardQuery(query_md, query_md->queryResultReply->mutable_result(), true));
            query_md->has_result = true;
            UW_ASSERT(query_md->queryResultReply->mutable_result()->has_query_result());
        }
    } else {
        query_md->queryResultReply->mutable_result()->set_query_result(ExecQuery(queryReadSetMgr, query_md, true));
        query_md->has_result = true; 
    }

    Debug("Finished Execution for Query[%lu:%lu].", query_md->query_seq_num, query_md->client_id);
   
    //Note: Blackbox might do multi-replica coordination to compute result and full read-set (though read set can actually be reported directly by each shard...)
    //Client waits to receive SyncReply from all shards ==> with read set, or read set hash. ==> in Tx_manager (marked by query) reply also include the result
        //Always callback from shardclient to client, but only call-up from client to app if a) result has been received, b) all shards replied with read-set (or read-set hash)
        //-- want to do this so that Exec can be a better blackbox: This way data exchange might just be a small intermediary data, yet client learns full read set. 
            //In this case, read set hash from a shard is not enough to prove integrity to another shard (since less data than full read set might be exchanged)

    //Clear set snapshot. Could've been set by EagerPlusSnapshot path.
    query_md->queryResultReply->mutable_result()->clear_local_ss();

   
    if(TEST_FAIL_QUERY && query_md->retry_version == 0){ //Test to simulate a retry once.
        FailQuery(query_md);
        TEST_FAIL_QUERY = false;
    }
    else{
        query_md->failure = false;
    
        Debug("Send Query Reply. Query[%lu:%lu]", query_md->query_seq_num, query_md->client_id);
        SendQueryReply(query_md, true);
            //query_md->queryResultReply->mutable_result()->set_query_result(result);
        //TODO: If not query_manager => don't need to send the result. Only need read set
    }
   

    uint64_t retry_version = query_md->retry_version;
    q.release();

     //After executing and caching read set -> Try to wake possibly subscribed transaction that has started to prepare, but was blocked waiting on it's cached read set.
    if(params.query_params.cacheReadSet) wakeSubscribedTx(queryId, retry_version); //TODO: Instead of passing it along, just store the queryId...
}



bool Server::SendingIntermediateQueryResult(QueryMetaData *query_md, proto::QueryResult *result) {
    // return true if intermediate result in query or waiting for intermediate result, false otherwise (with the actual msg to send).
    //1) In coordinator fanout mode, non-designated shards relay local result
    // to coordinator through the client and do not directly reply.
    if(!query_md->designated_for_reply) {
        const uint64_t sending_start = NowMonotonicMicros(); 
        Debug("not designated for reply for Query[%lu:%lu:%lu]", 
                    query_md->query_seq_num,
                    query_md->client_id,
                    query_md->retry_version);
        bool relay_to_coordinator =
            !query_md->query_id.empty() &&
            (!query_md->relay_query_id.empty() ||
             (query_md->primary_coordinator_group != static_cast<uint64_t>(groupIdx) &&
              query_md->initial_target_groups.find(static_cast<uint64_t>(groupIdx)) != query_md->initial_target_groups.end()));
        if (relay_to_coordinator) {
            proto::ShardedQueryResultData relay;
            relay.set_req_id(query_md->req_id);
            relay.set_replica_id(id);
            relay.set_source_group(groupIdx);
            relay.set_target_group(query_md->primary_coordinator_group);
            UW_ASSERT(!query_md->relay_query_id.empty());
            relay.set_query_id(query_md->relay_query_id.empty() ? query_md->query_id : query_md->relay_query_id);
            UW_ASSERT(query_md->query_id != query_md->relay_query_id); // shouldn't be the same
            relay.set_fragment_query_id(query_md->query_id); // fragment query id
            relay.set_result_payload(result->query_result());
            UW_ASSERT(result->has_query_read_set());
            if (result->has_query_read_set()) {
                relay.mutable_query_read_set()->CopyFrom(result->query_read_set());
            }
            if(params.use_client_shard_data) {
                relay.set_from_client(false); // from replica
            }
            // if (result->has_local_ss()) {
            //     relay.mutable_local_ss()->CopyFrom(result->local_ss());
            // }
            const std::string relay_read_set_hash = result->has_query_result_hash()
                ? result->query_result_hash() : 
                generateReadSetSingleHash(result->query_read_set());
            relay.set_result_hash(relay_read_set_hash);
            if (params.use_sharded_db && result->has_query_read_set()) {
                // LogShardedReadSetDebug("intermediate-relay",
                //                        query_md,
                //                        result->query_read_set(),
                //                        relay_read_set_hash,
                //                        true);
                // Warning("Sending payload for Query[%lu:%lu:%lu]. results = \n %s",
                //         query_md->query_seq_num,
                //         query_md->client_id,
                //         query_md->retry_version,
                //         SummarizePayloadForWarning(result->query_result(), 5, 12).c_str());
            }
            UW_ASSERT(query_md->has_relay_fragment_id);
            if (query_md->has_relay_fragment_id) {
                relay.set_fragment_id(query_md->relay_fragment_id);
            }
            Debug("Relaying cross-shard result to coordinator for Query[%lu:%lu:%lu]. source_group=%d target_group=%lu fragment_id=%lu query ID %s frag query ID %s",
                    query_md->query_seq_num,
                    query_md->client_id,
                    query_md->retry_version,
                    groupIdx,
                    query_md->primary_coordinator_group,
                    query_md->has_relay_fragment_id ? query_md->relay_fragment_id : 0UL,
                    BytesToHex(relay.query_id(), 16).c_str(), BytesToHex(relay.fragment_query_id(), 16).c_str());
                Debug("Remote fragment execution rows for Query[%lu:%lu:%lu]. source_group=%d target_group=%lu fragment_id=%lu rows=%ld",
                    query_md->query_seq_num,
                    query_md->client_id,
                    query_md->retry_version,
                    groupIdx,
                    query_md->primary_coordinator_group,
                    query_md->has_relay_fragment_id ? query_md->relay_fragment_id : 0UL,
                    static_cast<long>(GetPayloadRowCount(result->query_result())));
            if (query_md->primary_coordinator_group == static_cast<uint64_t>(groupIdx)) {
                Debug("Delivering coordinator-local decomposed fragment directly for Query[%lu:%lu:%lu]. fragment_id=%lu",
                        query_md->query_seq_num,
                        query_md->client_id,
                        query_md->retry_version,
                        query_md->has_relay_fragment_id ? query_md->relay_fragment_id : 0UL);
                Panic("This should never happen, because query is not designated for reply");
                local_query_tracker.add(NowMonotonicMicros()-sending_start);
                HandleShardedQueryResultData(*query_md->original_client, relay);
            } else {
                if(params.direct_send_to_replica && !params.use_client_shard_data) {
                    // send to corresponding replica in coordinator shard
                    proto::ShardedHashedResult relay_hash;
                    relay_hash.set_req_id(query_md->req_id);
                    relay_hash.set_replica_id(id);
                    relay_hash.set_source_group(groupIdx);
                    relay_hash.set_target_group(query_md->primary_coordinator_group);
                    UW_ASSERT(!query_md->relay_query_id.empty());
                    relay_hash.set_query_id(query_md->relay_query_id.empty() ? query_md->query_id : query_md->relay_query_id);
                    UW_ASSERT(query_md->query_id != query_md->relay_query_id); // shouldn't be the same
                    relay_hash.set_fragment_query_id(query_md->query_id); // fragment query id
                    relay_hash.set_result_hash(relay_read_set_hash);
                    if (query_md->has_relay_fragment_id) {
                        // Warning("Fragment ID is %lu", query_md->relay_fragment_id);
                        relay_hash.set_fragment_id(query_md->relay_fragment_id);
                    } else {
                        Panic("has no relay fragment ID for query %s", relay_hash.query_id().c_str());
                    }
                    if(!params.ignore_subquery_confirmation && query_md->client_query_verification.find(query_md->relay_fragment_id) == query_md->client_query_verification.end()) {
                        Debug("Waiting for Query[%lu:%lu:%lu] verification to send data and hash to client and server for fragment ID %lu query ID %s",
                                query_md->query_seq_num,
                                query_md->client_id,
                                query_md->retry_version,
                                query_md->has_relay_fragment_id ? query_md->relay_fragment_id : 0UL,
                                BytesToHex(query_md->query_id, 24).c_str());
                        query_md->relay_data[query_md->relay_fragment_id] = std::make_pair(relay_hash, relay);
                    } else {
                        Debug("Sending Query[%lu:%lu:%lu] data and hash to client and server for query ID %s",
                                query_md->query_seq_num,
                                query_md->client_id,
                                query_md->retry_version,
                                BytesToHex(query_md->query_id, 24).c_str());
                        UW_ASSERT(query_md->primary_coordinator_group != groupIdx);
                        process_fragment_query_tracker.add(NowMonotonicMicros() - query_md->start_query);
                        this->transport->SendMessageToReplica(this, query_md->primary_coordinator_group, idx, relay);
                        this->transport->SendMessage(this, *query_md->original_client, relay_hash);
                    }
                } else if(params.direct_send_to_replica && params.use_client_shard_data) {
                    Debug("Sending Query[%lu:%lu:%lu] data to client and server",
                            query_md->query_seq_num,
                            query_md->client_id,
                            query_md->retry_version);
                    UW_ASSERT(query_md->primary_coordinator_group != groupIdx);
                    this->transport->SendMessageToReplica(this, query_md->primary_coordinator_group, idx, relay);
                    this->transport->SendMessage(this, *query_md->original_client, relay);
                } else {
                    process_fragment_query_tracker.add(NowMonotonicMicros() - query_md->start_query);
                    this->transport->SendMessage(this, *query_md->original_client, relay);
                }
                send_to_shard_tracker.add(NowMonotonicMicros()-sending_start);
            }
        }
        return true;
    }

    bool coordinator_fanout =
        query_md->primary_coordinator_group == static_cast<uint64_t>(groupIdx) &&
        query_md->fanout_started;
    if(coordinator_fanout) {
        UW_ASSERT(query_md->fanout_is_decomposed);
    }
    bool waiting_for_remote = !query_md->pending_remote_fragment_ids.empty();
    if (coordinator_fanout && waiting_for_remote) {
        if (query_md->fanout_is_decomposed && !query_md->local_fragment_table_names.empty()) {
            Debug("Coordinator local fragment execution rows for Query[%lu:%lu:%lu]. table=%s rows=%ld",
                query_md->query_seq_num,
                query_md->client_id,
                query_md->retry_version,
                query_md->local_fragment_table_names[query_md->this_local_fragment].c_str(),
                static_cast<long>(GetPayloadRowCount(query_md->local_fragment_payloads[query_md->this_local_fragment])));
        }
        if (query_md->fanout_is_decomposed) {
            Debug("Coordinator fragment state for Query[%lu:%lu:%lu]. received_fragments=%s pending_fragments=%s",
                    query_md->query_seq_num,
                    query_md->client_id,
                    query_md->retry_version,
                    FormatUint64MapKeys(query_md->remote_fragment_payloads).c_str(),
                    FormatUint64Set(query_md->pending_remote_fragment_ids).c_str());
        }
        Debug("Coordinator waiting on cross-shard results for Query[%lu:%lu:%lu]. mode=%s pending_fragments=%zu",
            query_md->query_seq_num,
            query_md->client_id,
            query_md->retry_version,
            query_md->fanout_is_decomposed ? "decomposed" : "whole",
            query_md->pending_remote_fragment_ids.size());
        // const std::string waiting_read_set_hash = result->has_query_result_hash()
        //     ? result->query_result_hash()
        //     : generateReadSetSingleHash(result->query_read_set());
        // LogShardedReadSetDebug("waiting-coord",
        //                        query_md,
        //                        result->query_read_set(),
        //                        waiting_read_set_hash,
        //                        false);
        // Warning("Waiting coord for Query[%lu:%lu:%lu]. result = \n %s",
        //                 query_md->query_seq_num,
        //                 query_md->client_id,
        //                 query_md->retry_version,
        //                 SummarizePayloadForWarning(result->query_result(), 5, 50).c_str());
        return true;
    }

    if (coordinator_fanout && query_md->pending_local_fragment_ids.empty()
            && query_md->pending_remote_fragment_ids.empty()
            && query_md->local_fragment_payloads.size() >= 1) {
        // recreate if using direct send?
        // TODO: don't need to recreate sometimes when using direct send to replica
        std::string merged_result = ExecMultiShardQuery(query_md, result, params.direct_send_to_replica);
        UW_ASSERT(!merged_result.empty());
        result->set_query_result(merged_result);
    }
    return false;
}
void Server::SendQueryReply(QueryMetaData *query_md, bool sync_reply){ 


    Debug("SendQuery Reply for Query[%lu:%lu:%lu]. ", query_md->query_seq_num, query_md->client_id, query_md->retry_version);
    if(query_md->sent_reply && !sync_reply) {
        Debug("[SYNC-STALL] SendQueryReply Query[%lu:%lu:%lu] NO-SEND: sent_reply=1 && !sync_reply. (Reply suppressed as duplicate)",
                query_md->query_seq_num, query_md->client_id, query_md->retry_version);
        Debug("Already sent reply for Query[%lu:%lu:%lu]. ", query_md->query_seq_num, query_md->client_id, query_md->retry_version);
        return;
    }
    Debug("[SYNC-STALL] SendQueryReply ENTER Query[%lu:%lu:%lu] sync_reply=%d designated_for_reply=%d fanout_started=%d fanout_decomposed=%d has_result=%d has_tentative=%d verified_remote=%lu pending_remote=%lu relay_query_id_empty=%d original_client=%p",
            query_md->query_seq_num, query_md->client_id, query_md->retry_version,
            sync_reply, query_md->designated_for_reply, query_md->fanout_started,
            query_md->fanout_is_decomposed, query_md->has_result, query_md->has_tentative_result,
            query_md->verified_remote_fragment_ids.size(), query_md->pending_remote_fragment_ids.size(),
            query_md->relay_query_id.empty(), static_cast<void *>(query_md->original_client));

    proto::QueryResultReply *queryResultReply = query_md->queryResultReply;
    proto::QueryResult *result = queryResultReply->mutable_result();
    proto::ReadSet *query_read_set = nullptr;
    bool coordinator_fanout =
        query_md->primary_coordinator_group == static_cast<uint64_t>(groupIdx) &&
        query_md->fanout_started && query_md->designated_for_reply;


    //proto::LocalDeps *query_local_deps; //Deprecated --> made deps part of read set
    Debug("QueryResult[%lu:%lu:%lu]: %s", query_md->query_seq_num, query_md->client_id, query_md->retry_version, BytesToHex(result->query_result(), 16).c_str());
    Debug("Cache-write candidate for Query[%lu:%lu:%lu]. query_id=%s QueryMetaData=%p QueryResultReply=%p QueryResult=%p designated_for_reply=%d fanout_started=%d fanout_is_decomposed=%d local_result_ready=%d",
        query_md->query_seq_num,
        query_md->client_id,
        query_md->retry_version,
        BytesToHex(query_md->query_id, 16).c_str(),
        static_cast<void *>(query_md),
        static_cast<void *>(queryResultReply),
        static_cast<void *>(result),
        query_md->designated_for_reply,
        query_md->fanout_started,
        query_md->fanout_is_decomposed,
        query_md->pending_local_fragment_ids.empty());
    // no relay ID
    if(!query_md->designated_for_reply) {
        Debug("Should be sending to other shard %d", query_md->has_tentative_result);
    }

    if (query_md->relay_query_id.empty()) {
        QueryIDBuffer::accessor acc;

        if (queryID_to_result.find(acc, query_md->query_id)) {
            auto& inner_map = acc->second;

            UW_ASSERT(query_md->original_client);

            Debug("[SYNC-STALL] SendQueryReply Query[%lu:%lu:%lu] DRAINING %lu buffered fragment result(s) from queryID_to_result (query_id=%s)",
                    query_md->query_seq_num, query_md->client_id, query_md->retry_version,
                    inner_map.size(), BytesToHex(query_md->query_id, 16).c_str());
            for (auto& [fragment_id, result_data] : inner_map) {
                Debug("rehandling result data from shard with fragment id %lu for query [%lu:%lu:%d]", fragment_id,
                    query_md->query_seq_num, query_md->client_id, query_md->retry_version);
                ManageDispatchShardedQueryResultData(*query_md->original_client, result_data);
            }

            // erase safely using accessor
            queryID_to_result.erase(acc);
            return;
        }
        if(params.direct_send_to_replica && !params.use_client_shard_data) {
            QueryIDBuffer::accessor acc2;
            if (queryID_to_hash.find(acc2, query_md->query_id)) {
                auto& inner_map = acc2->second;

                UW_ASSERT(query_md->original_client);

                for (auto& [fragment_id, result_data] : inner_map) {
                    Debug("rehandling result hash from shard with fragment id %lu for query [%lu:%lu:%d]", fragment_id,
                         query_md->query_seq_num, query_md->client_id, query_md->retry_version);
                    ManageDispatchShardedHashedResult(*query_md->original_client, result_data);
                }

                // erase safely using accessor
                Debug("[SYNC-STALL] SendQueryReply Query[%lu:%lu:%lu] NO-SEND: drained buffered HASH results and returned early. (Query reply never sent to client)",
                        query_md->query_seq_num, query_md->client_id, query_md->retry_version);
                queryID_to_hash.erase(acc2);
                return;
            }
        }
    }


    if((!params.direct_send_to_replica || !query_md->has_tentative_result) && params.use_sharded_db && !sync_reply) {
        if(SendingIntermediateQueryResult(query_md, result)) {
            // intermediate result either sent or waiting on intermediate result
            Debug("Send Query Reply wait for Query[%lu:%lu:%lu]. ", query_md->query_seq_num, query_md->client_id, query_md->retry_version);
            return;
        }
    } else {
        Debug("tentative result %lu sync reply %lu for Query[%lu:%lu:%lu].",
            query_md->has_tentative_result, sync_reply,
            query_md->query_seq_num, query_md->client_id, query_md->retry_version);
    }

    // if result is not yet verified (verified remote fragments is not empty)
    if(params.direct_send_to_replica && params.use_sharded_db &&
        query_md->designated_for_reply && query_md->fanout_is_decomposed && !query_md->verified_remote_fragment_ids.empty()) {
        query_md->has_tentative_result = true;
        Debug("[SYNC-STALL] SendQueryReply Query[%lu:%lu:%lu] NO-SEND: result tentative, %lu unverified remote fragment(s) {%s} still awaiting hash quorum. sync_reply=%d. (No reply to client until fragments verify)",
                query_md->query_seq_num, query_md->client_id, query_md->retry_version,
                query_md->verified_remote_fragment_ids.size(),
                FormatUint64Set(query_md->verified_remote_fragment_ids).c_str(),
                sync_reply);
        Debug("Tentative result computed, not sending yet, size is %lu for Query[%lu:%lu:%lu] and sync reply %lu",
                query_md->verified_remote_fragment_ids.size(),
                query_md->query_seq_num,
                query_md->client_id,
                query_md->retry_version,
                sync_reply);
        //TODO: need to save result???
        return;
    }

    // Merge the remote fragments' read sets into the reply. Deliberately placed *after* the
    // tentative early-return: with direct_send_to_replica the payload reaches the coordinator
    // one hop ahead of the certifying hash, so SendQueryReply runs once for the tentative pass
    // and again once the hash clears verification. Merging before the return meant both passes
    // appended, and AppendReadSet does not de-duplicate -- every remote read, dep and predicate
    // ended up in the reply twice. The client's std::unique only covers read_set, so duplicated
    // read_predicates also fed generateReadSetSingleHash and could split the result quorum
    // across replicas that saw a different payload/hash arrival order.
    // merged_fragment_read_sets additionally covers a sync reply following a regular reply.
    if(params.use_sharded_db && query_md->fanout_is_decomposed && !query_md->merged_fragment_read_sets) {
        const uint64_t begin_merge_readset = NowMonotonicMicros();
        MergeFragmentReadSetsIntoResult(query_md);
        query_md->merged_fragment_read_sets = true;
        merge_readset_tracker.add(NowMonotonicMicros()-begin_merge_readset);
    }

    // 3) Cache read set
    bool testing_hash = false; //note, if this is on, the client will crash since it expects a read set but does not get one.
    const bool should_cache_read_set = testing_hash || (params.query_params.cacheReadSet && query_md->designated_for_reply);
    if (should_cache_read_set) {
        // if (query_md->profile_cache_start_us == 0) {
        //     query_md->profile_cache_start_us = NowMonotonicMicros();
        // }
        CacheReadSet(query_md, result, query_read_set);
        // query_md->profile_cache_end_us = NowMonotonicMicros();
    } else if (params.query_params.cacheReadSet && !query_md->designated_for_reply) {
        Debug("Skipping read-set cache for non-designated query execution. Query[%lu:%lu:%lu] query_id=%s QueryMetaData=%p",
                query_md->query_seq_num,
                query_md->client_id,
                query_md->retry_version,
                BytesToHex(query_md->query_id, 16).c_str(),
                static_cast<void *>(query_md));
    }    
    if (params.use_sharded_db && result->has_query_read_set() && coordinator_fanout) {
        {
            // Note: the read-set hash the commented-out LogShardedReadSetDebug below wants is
            // deliberately not computed here -- it is a full blake3 pass over the read set on
            // every reply and nothing live consumes it. Recompute it inside the call if the
            // logging is ever re-enabled.
            // LogShardedReadSetDebug(sync_reply ? "final-reply[SYNC]" : "final-reply[REGULAR]",
            //                     query_md,
            //                     result->query_read_set(),
            //                     generateReadSetSingleHash(result->query_read_set()),
            //                     false);
            Debug("Sending final reply for Query[%lu:%lu:%lu] (sync_reply=%d). result = \n %s",
                            query_md->query_seq_num,
                            query_md->client_id,
                            query_md->retry_version,
                            sync_reply,
                            SummarizePayloadForWarning(result->query_result(), 5, 12).c_str());
        }
        Debug("Sending reply for query[%lu:%lu:%lu] with sql %s",
                    query_md->query_seq_num,
                    query_md->client_id,
                    query_md->retry_version,
                    query_md->fanout_root_query_cmd.empty() ? query_md->query_cmd.c_str() : query_md->fanout_root_query_cmd.c_str());
        query_md->sent_reply = true;
    }
    if(query_md->started_sync && !query_md->waiting_sync && !query_md->is_waiting && !sync_reply && coordinator_fanout) {
        // clear local snapshot?
        // unsure if needs coordinator fanout...
        result->clear_local_ss();
    }



    //FIXME: set these directly when instantiating.
    result->set_query_seq_num(query_md->query_seq_num); 
    result->set_client_id(query_md->client_id); 
    result->set_replica_id(id);
    
    queryResultReply->set_req_id(query_md->req_id); //this implicitly captures retry-version

    //5) (Sign and) send reply 
    // if(!sync_reply) {
    //     stats.Increment("query_exec");
    // }

     if (params.validateProofs && params.signedMessages) {
        //Debug("Sign Query Result Reply for Query[%lu:%lu]", query_reply->query_seq_num(), query_reply->client_id());
        Debug("Sign Query Result Reply for Query[%lu:%lu]", result->query_seq_num(), result->client_id());

        result = queryResultReply->release_result();   //Temporarily release result in order to sign.

        //TODO: FIXME: If want to be able to dispatch it again, need to somehow keep lock longer...  This current version is not safe.
        if(false) { //params.queryReplyBatch){
            TransportAddress *remoteCopy = query_md->original_client->clone();
            auto sendCB = [this, remoteCopy, queryResultReply]() {
                this->transport->SendMessage(this, *remoteCopy, *queryResultReply); 
                delete remoteCopy;
                //delete queryResultReply;
            };
          
             //TODO: if this is already called from a worker, no point in dispatching it again. Add a Flag to MessageToSign that specifies "already worker"
            MessageToSign(result, queryResultReply->mutable_signed_result(), [this, sendCB, result, queryResultReply, query_read_set]() mutable { //query_local_deps
                sendCB();
                 Debug("Sent Signed Query Result for Query[%lu:%lu]", result->query_seq_num(), result->client_id());

                if(params.query_params.cacheReadSet && query_read_set != nullptr){ //Restore read set and deps to be cached
                    result->set_allocated_query_read_set(query_read_set);
                    //result->set_allocated_query_local_deps(query_local_deps);
                } 
                queryResultReply->set_allocated_result(result);  //NOTE: This returns the unsigned result, including the readset. If we want to cache the signature, would have to change this code.
               
                //delete res;
            });

        }
        else{ //realistically don't ever need to batch query sigs --> batching helps with amortized sig generation, but not with verificiation since client don't forward proofs.


            // query_md->profile_sign_start_us = NowMonotonicMicros();
            UW_ASSERT(result->has_query_result());
            if(params.signatureBatchSize == 1){
                SignMessage(result, keyManager->GetPrivateKey(id), id, queryResultReply->mutable_signed_result());
            }
            else{
                std::vector<::google::protobuf::Message *> msgs;
                msgs.push_back(result);
                std::vector<proto::SignedMessage *> smsgs;
                smsgs.push_back(queryResultReply->mutable_signed_result());
                SignMessages(msgs, keyManager->GetPrivateKey(id), id, smsgs, params.merkleBranchFactor);
            }
            // query_md->profile_sign_end_us = NowMonotonicMicros();

            // query_md->profile_send_start_us = NowMonotonicMicros();
            this->transport->SendMessage(this, *query_md->original_client, *queryResultReply);
            // query_md->profile_send_end_us = NowMonotonicMicros();
            Debug("[SYNC-STALL] SendQueryReply Query[%lu:%lu:%lu] SENT (signed) to original_client=%p. sync_reply=%d req_id=%lu",
                    query_md->query_seq_num, query_md->client_id, query_md->retry_version,
                    static_cast<void *>(query_md->original_client), sync_reply, query_md->req_id);
            Debug("Sent Signed Query Result for Query[%lu:%lu]", result->query_seq_num(), result->client_id());
            //delete queryResultReply;
            
            if(params.query_params.cacheReadSet && query_read_set != nullptr){ //Restore read set and deps to be cached
                result->set_allocated_query_read_set(query_read_set);
                //result->set_allocated_query_local_deps(query_local_deps);
            } 
            queryResultReply->set_allocated_result(result);  //NOTE: This returns the unsigned result, including the readset. If we want to cache the signature, would have to change this code.
            //delete res;
        }
    }
    else{
        // query_md->profile_send_start_us = NowMonotonicMicros();
        this->transport->SendMessage(this, *query_md->original_client, *queryResultReply);
        // query_md->profile_send_end_us = NowMonotonicMicros();
        Debug("[SYNC-STALL] SendQueryReply Query[%lu:%lu:%lu] SENT (unsigned) to original_client=%p. sync_reply=%d req_id=%lu",
                query_md->query_seq_num, query_md->client_id, query_md->retry_version,
                static_cast<void *>(query_md->original_client), sync_reply, query_md->req_id);
        Debug("Sent Query Result (no sigs) for Query[%lu:%lu]", result->query_seq_num(), result->client_id());
        //Note: In this branch result is still part of queryResultReply; thus it suffices to only allocate back to result.
        if(params.query_params.cacheReadSet && query_read_set != nullptr){ //Restore read set and deps to be cached
            result->set_allocated_query_read_set(query_read_set);
            //result->set_allocated_query_local_deps(query_local_deps);
        } 

    }

    if(TEST_READ_SET) TEST_READ_SET_f(result);
   
    return;

}

void Server::HandleShardedQueryRequest(const TransportAddress &remote, proto::ShardedQueryRequest &msg) {
    Debug("[group %i] RX ShardedQueryRequest: req_id=%lu sender_replica=%lu sender_group=%i target_group=%lu",
        groupIdx,
        msg.req_id(),
        msg.replica_id(),
        msg.sent_group(),
        msg.target_group());

    if (msg.target_group() != static_cast<uint64_t>(groupIdx)) {
        return;
    }

    // Direct relay path sends from replica idx -> replica idx across groups.
    // replica_id is a global id, so compare local index via modulo n.
    if (msg.has_sent_group()) {
        if (!IsReplicaInGroup(msg.replica_id(), msg.sent_group(), &config)) {
            return;
        }
        if ((msg.replica_id() % config.n) != static_cast<uint64_t>(idx)) {
            return;
        }
    }
    // Warning("Sharded query request %s", msg.query_request().query().query_cmd().c_str());
    auto *req = msg.release_query_request();
    //TODO: Need to make remote == client that sent original query
    //Add verification for sending sharded query request
    HandleQuery(remote, *req, true); //handle query
}

void Server::HandleShardedQueryResultData(const TransportAddress &remote, proto::ShardedQueryResultData &msg) {
    (void)remote;
    if (msg.target_group() != static_cast<uint64_t>(groupIdx)) {
        Panic("target group mismatch");
        return;
    }

    if (!IsReplicaInGroup(msg.replica_id(), msg.source_group(), &config)) {
        Panic("replica not in group");
        return;
    }

    queryMetaDataMap::accessor q;
    if (!queryMetaData.find(q, msg.query_id())) {
        Debug("[SYNC-STALL] HandleShardedQueryResultData: query_md NOT FOUND for query_id=%s fragment=%lu source_group=%lu -> BUFFERED into queryID_to_result. (Result may never be drained if query_md is never created under this id -> coordinator hangs)",
                BytesToHex(msg.query_id(), 16).c_str(), msg.fragment_id(), msg.source_group());
        Debug("Cannot find query ID %s in handle sharded query result data",
                BytesToHex(msg.query_id(), 16).c_str());
        QueryIDBuffer::accessor acc;

        queryID_to_result.insert(acc, msg.query_id());

        // insert into inner map (assuming fragment id exists)
        UW_ASSERT(msg.has_fragment_id());
        auto& inner_map = acc->second;
        inner_map[msg.fragment_id()] = std::move(msg.SerializeAsString());
        return;
    }

    QueryMetaData *query_md = q->second;
    if (query_md == nullptr) {
        Panic("bruh query md nullptr");
        q.release();
        return;
    }

    if (query_md->primary_coordinator_group != static_cast<uint64_t>(groupIdx)) {
        Panic("primary coord group %lu is not equal to this group %lu for query[%lu:%lu:%lu]",
            query_md->primary_coordinator_group, groupIdx,
            query_md->query_seq_num, query_md->client_id, query_md->retry_version);
        q.release();
        return;
    }

    if(query_md->pending_remote_fragment_ids.find(msg.fragment_id()) == query_md->pending_remote_fragment_ids.end() &&
        query_md->remote_fragment_payloads.find(msg.fragment_id()) != query_md->remote_fragment_payloads.end()
        && ((msg.has_from_client() && !msg.from_client()) || !msg.has_from_client())) {
        // already received msg from client
        Debug("[SYNC-STALL] HandleShardedQueryResultData Query[%lu:%lu:%lu] fragment=%lu DEDUP-DROP (not pending & payload already stored). sync_deferred_dispatch=%d pending_remote=%lu. (Dropped result -> if this fragment was needed, coordinator may hang)",
                query_md->query_seq_num, query_md->client_id, query_md->retry_version,
                msg.fragment_id(), query_md->sync_deferred_dispatch, query_md->pending_remote_fragment_ids.size());
        q.release();
        return;
    }

    if (query_md->fanout_is_decomposed && msg.has_fragment_id()) {
        const uint64_t fragment_id = msg.fragment_id();
        if (query_md->pending_remote_fragment_ids.find(fragment_id) == query_md->pending_remote_fragment_ids.end()) {
            Debug("remote fragment IDs missing (possible dup msg...?)");
            // just add it to the remote payloads anyway?
        }
        if(params.use_client_shard_data) {
            // from client
            if(msg.has_from_client() && msg.from_client()) {
                // remote fragment already exists
                // check if it's the same, then re-execute if not?
                if(query_md->remote_fragment_payloads.find(fragment_id) != query_md->remote_fragment_payloads.end()) {
                    UW_ASSERT(query_md->remote_fragment_data_hashes.find(fragment_id) != query_md->remote_fragment_data_hashes.end());
                    UW_ASSERT(msg.has_result_hash());
                    if(query_md->remote_fragment_data_hashes[fragment_id] != msg.result_hash()) {
                        // need to re-execute
                        query_md->has_tentative_result = false;
                    } else {
                        UW_ASSERT(msg.result_payload() == query_md->remote_fragment_payloads[fragment_id]);
                    }
                }
                // remove from verified frag ids
                query_md->verified_remote_fragment_ids.erase(fragment_id);
            }
        }
        query_md->remote_fragment_payloads[fragment_id] = msg.result_payload();
        UW_ASSERT(msg.has_query_read_set());
        query_md->remote_fragment_read_sets[fragment_id] = msg.query_read_set();
        query_md->pending_remote_fragment_ids.erase(fragment_id);
    } else {
        Warning("fragment ID: %lu fragment decomposed %lu for Query[%lu:%lu:%lu]", msg.has_fragment_id(), query_md->fanout_is_decomposed,
            query_md->query_seq_num, query_md->client_id, query_md->retry_version);
        // just ignore it?
        return;
        // Panic("fanout is not decomposed");
    }
    if(params.direct_send_to_replica) {
        Debug("Coordinator received sharded query result data for Query[%lu:%lu:%lu] fragment=%lu source_group=%lu",
            query_md->query_seq_num,
            query_md->client_id,
            query_md->retry_version,
            msg.fragment_id(),
            msg.source_group());

        UW_ASSERT(msg.has_result_hash() && msg.has_fragment_id());
        uint64_t fragment_id = msg.fragment_id();
        query_md->remote_fragment_data_hashes[fragment_id] = msg.result_hash();
        // check if sharded hashed result arrived, if it did then compare with the normal data hash...
        if(!params.use_client_shard_data && 
            query_md->remote_fragment_hashes.find(fragment_id) != query_md->remote_fragment_hashes.end()) {
            std::string &client_result_hash = query_md->remote_fragment_hashes[fragment_id];
            Debug("Client result hash arrived %s vs %s for Query[%lu:%lu:%lu] fragment=%lu source_group=%lu",
                BytesToHex(client_result_hash, 16).c_str(),
                BytesToHex(msg.result_hash(), 16).c_str(),
                query_md->query_seq_num,
                query_md->client_id,
                query_md->retry_version,
                msg.fragment_id(),
                msg.source_group());
            UW_ASSERT(query_md->remote_fragment_matching_replicas.find(fragment_id)
                != query_md->remote_fragment_matching_replicas.end());
            std::set<uint64_t> matching_replicas = query_md->remote_fragment_matching_replicas[fragment_id];
            if(!CheckShardedHashedResult(query_md, fragment_id, client_result_hash, matching_replicas)) {
                // msg query id is actually the query ID not fragment query ID...
                // need to hash fragment with query ID
                SendShardedQueryFetchRequest(query_md, msg.source_group(), msg.query_id(), msg.fragment_query_id(),
                    fragment_id, client_result_hash, matching_replicas);
                q.release();
                return;
            }
        }
    }

    UW_ASSERT(query_md->fanout_is_decomposed);
    bool ready = query_md->pending_local_fragment_ids.empty() && query_md->pending_remote_fragment_ids.empty() && query_md->local_fragment_payloads.size() >= 1;

    Debug("[SYNC-STALL] HandleShardedQueryResultData Query[%lu:%lu:%lu] recv fragment=%lu ready=%d pending_local=%lu pending_remote={%s} local_payloads=%lu sync_deferred_dispatch=%d",
            query_md->query_seq_num, query_md->client_id, query_md->retry_version,
            msg.fragment_id(), ready, query_md->pending_local_fragment_ids.size(),
            FormatUint64Set(query_md->pending_remote_fragment_ids).c_str(),
            query_md->local_fragment_payloads.size(), query_md->sync_deferred_dispatch);

    if (ready) {
        Debug("Coordinator has all required cross-shard inputs for Query[%lu:%lu:%lu]; sending merged reply",
                query_md->query_seq_num,
                query_md->client_id,
                query_md->retry_version);
        // LogShardedReadSetDebug("all-remote-received",
        //         query_md,
        //         query_md->queryResultReply->mutable_result()->query_read_set(),
        //         "",
        //         false);
        // Warning("Received all remote query result data for Query[%lu:%lu:%lu]. result = \n %s",
        //                 query_md->query_seq_num,
        //                 query_md->client_id,
        //                 query_md->retry_version,
        //                 SummarizePayloadForWarning(query_md->queryResultReply->mutable_result()->query_result(), 5, 20).c_str());

        if(query_md->profile_split_dispatch_us != 0) {
            wait_for_sharded_tracker.add(NowMonotonicMicros() - query_md->profile_split_dispatch_us);
        } 
        if(query_md->start_dispatch_deferred_us != 0) {
            wait_for_sharded_tracker.add(NowMonotonicMicros() - query_md->start_dispatch_deferred_us);
        }
        if (query_md->sync_deferred_dispatch) {
            // Sync-path deferred dispatch: the remote deferred fragments routed by
            // HandleSyncCallback have all arrived. Merge across shards and finalize
            // with a sync reply (mirrors the synchronous merge in HandleSyncCallback).
            Debug("Sync-path deferred dispatch for Query[%lu:%lu:%lu]: all remote deferred fragments received; merging and sending sync reply",
                    query_md->query_seq_num, query_md->client_id, query_md->retry_version);
            query_md->queryResultReply->mutable_result()->set_query_result(
                ExecMultiShardQuery(query_md, query_md->queryResultReply->mutable_result(), true));
            query_md->has_result = true;
            UW_ASSERT(query_md->queryResultReply->mutable_result()->has_query_result());
            SendQueryReply(query_md, true);
        } else {
            SendQueryReply(query_md);
        }
    } else {
        Debug("Coordinator waiting in result data for Query[%lu:%lu:%lu] sharded result data waiting for %lu fragments %lu local",
                query_md->query_seq_num,
                query_md->client_id,
                query_md->retry_version,
                query_md->pending_remote_fragment_ids.size(), query_md->pending_local_fragment_ids.size());
        for(const auto &pend_fragment_id : query_md->pending_remote_fragment_ids) {
            Debug("waiting for fragment id %lu", pend_fragment_id);
        }
    }
    q.release();
}


void Server::HandleShardedHashedResult(const TransportAddress &remote, proto::ShardedHashedResult &msg) {
    Debug("Handling sharded hashed result");
    if (msg.target_group() != static_cast<uint64_t>(groupIdx)) {
        Panic("mismatch %lu %lu", msg.target_group(), groupIdx);
        return;
    }

    if (!IsReplicaInGroup(msg.replica_id(), msg.source_group(), &config)) {
        Panic("not in group");
        return;
    }

    if (!msg.has_fragment_id()) {
        Panic("no fragment ID for query %s", msg.query_id().c_str());
        return;
    }

    queryMetaDataMap::accessor q;
    if (!queryMetaData.find(q, msg.query_id())) {
        Debug("query md not found for query %s", BytesToHex(msg.query_id(),24).c_str());
        QueryIDBuffer::accessor acc;

        queryID_to_hash.insert(acc, msg.query_id());

        // insert into inner map (assuming fragment id exists)
        UW_ASSERT(msg.has_fragment_id());
        auto& inner_map = acc->second;
        inner_map[msg.fragment_id()] = std::move(msg.SerializeAsString());
        return;
    }

    QueryMetaData *query_md = q->second;
    if (query_md == nullptr) {
        Panic("nullptr query md");
        q.release();
        return;
    }

    if (query_md->primary_coordinator_group != static_cast<uint64_t>(groupIdx) || !query_md->fanout_is_decomposed) {
        Panic("not coordinator or not decomposed");
        q.release();
        return;
    }

    const uint64_t fragment_id = msg.fragment_id();
    if (query_md->fanout_fragment_table_names.find(fragment_id) == query_md->fanout_fragment_table_names.end()) {
        Debug("fanout not found in sharded hashed result"); // possible that this triggers before, if sync comes then -> sharded hashed result?
        // just store msg result hash
        // q.release();
        // return;
    }

    query_md->remote_fragment_hashes[fragment_id] = msg.result_hash();
    query_md->remote_fragment_source_groups[fragment_id] = msg.source_group();

    std::set<uint64_t> &matching_replicas = query_md->remote_fragment_matching_replicas[fragment_id];
    matching_replicas.clear();
    for (const auto replica_id : msg.matching_replicas()) {
        if (IsReplicaInGroup(replica_id, msg.source_group(), &config)) {
            matching_replicas.insert(replica_id);
        }
    }
    if (matching_replicas.empty()) {
        Panic("matching replicas for query %s is empty", query_md->query_id.c_str());
        matching_replicas.insert(msg.replica_id());
    }

    Debug("Coordinator stored validated hash for Query[%lu:%lu:%lu] fragment=%lu source_group=%lu matching_replicas=%s",
          query_md->query_seq_num,
          query_md->client_id,
          query_md->retry_version,
          fragment_id,
          msg.source_group(),
          FormatUint64Set(matching_replicas).c_str());
    if(!CheckShardedHashedResult(query_md, fragment_id, msg.result_hash(), matching_replicas)) {
        // Warning("Sending sharded fetch request here for query %s", BytesToHex(msg.fragment_query_id(), 24).c_str());
        SendShardedQueryFetchRequest(query_md,msg.source_group(), msg.query_id(), msg.fragment_query_id(),
        fragment_id, msg.result_hash(), matching_replicas);
    }
    UW_ASSERT(query_md->fanout_is_decomposed);
    bool ready = query_md->pending_local_fragment_ids.empty() && query_md->verified_remote_fragment_ids.empty() &&
        query_md->pending_remote_fragment_ids.empty() && query_md->local_fragment_payloads.size() >= 1;

    if (ready) {
        Debug("Coordinator has all required cross-shard inputs for Query[%lu:%lu:%lu]; sending merged reply",
              query_md->query_seq_num,
              query_md->client_id,
              query_md->retry_version);
        SendQueryReply(query_md);
    } else {
        Debug("Coordinator waiting in handle sharded hashed result for Query[%lu:%lu:%lu] sharded result data waiting for %lu fragments %lu local",
            query_md->query_seq_num,
            query_md->client_id,
            query_md->retry_version,
            query_md->pending_remote_fragment_ids.size(), query_md->pending_local_fragment_ids.size());
    }
    q.release();
}

bool Server::CheckShardedHashedResult(QueryMetaData *query_md, uint64_t fragment_id,
    const std::string& result_hash, std::set<uint64_t> &matching_replicas) {
    UW_ASSERT(!params.use_client_shard_data);
    const auto pending_it = query_md->pending_remote_fragment_ids.find(fragment_id);
    const auto verified_it = query_md->verified_remote_fragment_ids.find(fragment_id);
    const auto payload_it = query_md->remote_fragment_payloads.find(fragment_id);
    const auto data_hash_it = query_md->remote_fragment_data_hashes.find(fragment_id);
    if ((pending_it != query_md->pending_remote_fragment_ids.end() ||
        verified_it != query_md->verified_remote_fragment_ids.end()) &&
        payload_it != query_md->remote_fragment_payloads.end() &&
        data_hash_it != query_md->remote_fragment_data_hashes.end()) {
        if (data_hash_it->second == result_hash) {
            // data exists and hash matches up
            query_md->pending_remote_fragment_ids.erase(fragment_id); // erase just in case ... should already be erased tbh
            query_md->verified_remote_fragment_ids.erase(fragment_id);
            query_md->remote_fragment_fetch_inflight.erase(fragment_id);
            query_md->remote_fragment_fetch_responses.erase(fragment_id);
            Debug("Coordinator validated already-received remote fragment for Query[%lu:%lu:%lu] fragment=%lu. remaining=%zu",
                  query_md->query_seq_num,
                  query_md->client_id,
                  query_md->retry_version,
                  fragment_id,
                  query_md->verified_remote_fragment_ids.size());
            return true;
        } else {
            uint64_t source_replica_id = 0;
            bool has_source_replica = false;
            const auto source_replica_it = query_md->remote_fragment_source_replicas.find(fragment_id);
            if (source_replica_it != query_md->remote_fragment_source_replicas.end()) {
                source_replica_id = source_replica_it->second;
                has_source_replica = true;
            }
            Debug("Need to request from other replicas for Query[%lu:%lu:%lu] fragment=%lu",
                    query_md->query_seq_num,
                    query_md->client_id,
                    query_md->retry_version,
                    fragment_id);
            if (has_source_replica && matching_replicas.find(source_replica_id) != matching_replicas.end()) {
                Panic("Coordinator detected equivocation for Query[%lu:%lu:%lu] fragment=%lu from replica=%lu: replica is in matching hash quorum but sent mismatching payload hash",
                      query_md->query_seq_num,
                      query_md->client_id,
                      query_md->retry_version,
                      fragment_id,
                      source_replica_id);
            }
            return false;
        }
    }
    
    Debug("Checking all conditions %d %d %d for Query[%lu:%lu:%lu]", (pending_it != query_md->pending_remote_fragment_ids.end() ||
        verified_it != query_md->verified_remote_fragment_ids.end()),
        payload_it != query_md->remote_fragment_payloads.end(),
        data_hash_it != query_md->remote_fragment_data_hashes.end(),
            query_md->query_seq_num,
            query_md->client_id,
            query_md->retry_version);
    // return true if don't need to fetch sharded hash results
    return true;
}

void Server::SendShardedQueryFetchRequest(QueryMetaData *query_md, uint64_t sent_group,
    const std::string &query_id, const std::string &fragment_query_id,
    uint64_t fragment_id, const std::string &result_hash, std::set<uint64_t> &matching_replicas) {
    UW_ASSERT(!params.use_client_shard_data);
    if(query_md->remote_fragment_fetch_inflight.find(fragment_id) == query_md->remote_fragment_fetch_inflight.end()) {
        Debug("Sending sharded fetch request here for query [%lu:%lu:%lu] %s", query_md->fanout_root_query_cmd.c_str(),
            query_md->query_seq_num,
            query_md->client_id,
            query_md->retry_version);
        stats.Increment("sharded_query_fetch_req");
        proto::ShardedQueryResultFetchRequest fetch_req;
        fetch_req.set_req_id(query_md->req_id);
        fetch_req.set_requester_replica_id(static_cast<uint64_t>(id));
        fetch_req.set_requester_group(static_cast<uint64_t>(groupIdx));
        fetch_req.set_source_group(sent_group); 
        // TODO: Retrieve from the own shard's group or the sending shard?
        fetch_req.set_target_group(sent_group);
        fetch_req.set_query_id(query_id);
        fetch_req.set_fragment_id(fragment_id);
        fetch_req.set_expected_result_hash(result_hash);
        fetch_req.set_fragment_query_id(fragment_query_id);

        size_t fanout_count = 0;
        for (const auto replica_id : matching_replicas) {
            if (!IsReplicaInGroup(replica_id, sent_group, &config)) {
                continue;
            }
            transport->SendMessageToReplica(this,
                                            static_cast<int>(sent_group),
                                            replica_id % config.n,
                                            fetch_req);
            ++fanout_count;
        }

        if (fanout_count == 0) {
            Panic("Coordinator cannot recover fragment=%lu for Query[%lu:%lu:%lu]: no matching replicas available",
                    fragment_id,
                    query_md->query_seq_num,
                    query_md->client_id,
                    query_md->retry_version);
        }

        query_md->remote_fragment_fetch_inflight.insert(fragment_id);
        query_md->remote_fragment_fetch_responses[fragment_id].clear();
        query_md->has_tentative_result = false; // remove tentative result;

        Debug("Coordinator requested fragment recovery for Query[%lu:%lu:%lu] ID: %s fragment ID %s fragment=%lu from %zu matching replicas",
                query_md->query_seq_num,
                query_md->client_id,
                query_md->retry_version,
                BytesToHex(query_md->query_id, 24).c_str(),
                BytesToHex(fragment_query_id, 24).c_str(),
                fragment_id,
                fanout_count);
    }

}


void Server::HandleShardedQueryResultFetchRequest(const TransportAddress &remote, proto::ShardedQueryResultFetchRequest &msg) {
    if (msg.target_group() != static_cast<uint64_t>(groupIdx) ||
        msg.source_group() != static_cast<uint64_t>(groupIdx)) {
        return;
    }

    if (!IsReplicaInGroup(msg.requester_replica_id(), msg.requester_group(), &config)) {
        return;
    }

    queryMetaDataMap::accessor q;
    if (!queryMetaData.find(q, msg.fragment_query_id())) {
        // shouldn't trigger usually, maybe if msg is outdated?
        Debug("Cannot find query metadata for query %s", BytesToHex(msg.fragment_query_id(), 24).c_str());
        // Panic("Query id is %s", BytesToHex(msg.query_id(), 24).c_str());
        return;
    }

    QueryMetaData *query_md = q->second;
    if (query_md == nullptr || !query_md->has_result || query_md->queryResultReply == nullptr ||
        !query_md->queryResultReply->has_result()) {
        Panic("query md is nullptr or does not have result");
        q.release();
        return;
    }

    if (query_md->has_relay_fragment_id && query_md->relay_fragment_id != msg.fragment_id()) {
        Panic("Query MD relay fragment ID not equal to msg fragment ID");
        q.release();
        return;
    }
    Debug("Handle fetch request for Query[%lu][%lu][%lu] for fragment ID %lu query ID %s",
                query_md->query_seq_num,
                query_md->client_id,
                query_md->retry_version,
                msg.fragment_id(),
                BytesToHex(query_md->query_id, 24).c_str());
    const proto::QueryResult &local_result = query_md->queryResultReply->result();
    proto::ShardedQueryResultFetchResponse response;
    response.set_req_id(msg.req_id());
    response.set_replica_id(static_cast<uint64_t>(id));
    response.set_source_group(static_cast<uint64_t>(groupIdx));
    response.set_target_group(msg.requester_group());
    response.set_query_id(msg.query_id());
    response.set_fragment_id(msg.fragment_id());
    response.set_fragment_query_id(msg.fragment_query_id());
    response.set_result_payload(local_result.query_result());
    UW_ASSERT(local_result.has_query_read_set());
    const std::string relay_read_set_hash = local_result.has_query_result_hash()
        ? local_result.query_result_hash() : 
        generateReadSetSingleHash(local_result.query_read_set());
    response.set_result_hash(relay_read_set_hash);
    Debug("local result hash set is %s", BytesToHex(relay_read_set_hash, 16).c_str());
    if (local_result.has_query_read_set()) {
        response.mutable_query_read_set()->CopyFrom(local_result.query_read_set());
    }
    // if (local_result.has_local_ss()) {
    //     response.mutable_local_ss()->CopyFrom(local_result.local_ss());
    // }

    transport->SendMessageToReplica(this,
                                    static_cast<int>(msg.requester_group()),
                                    msg.requester_replica_id() % config.n,
                                    response);

    q.release();
}

void Server::HandleShardedQueryResultFetchResponse(const TransportAddress &remote, proto::ShardedQueryResultFetchResponse &msg) {
    // Warning("handle fetch response");
    if (msg.target_group() != static_cast<uint64_t>(groupIdx)) {
        Panic("Target group mismatch %lu vs %lu", msg.target_group(), groupIdx);
        return;
    }

    if (!IsReplicaInGroup(msg.replica_id(), msg.source_group(), &config)) {
        Panic("Replica %lu not in source group %lu", msg.replica_id(), msg.source_group());
        return;
    }

    queryMetaDataMap::accessor q;
    if (!queryMetaData.find(q, msg.query_id()) && !queryMetaData.find(q, msg.fragment_query_id())) {
        Warning("Cannot find query ID %s or %s in fetch response",
            BytesToHex(msg.query_id(), 16).c_str(), BytesToHex(msg.fragment_query_id(), 16).c_str());
        // possible if clean metadata happens earlier?
        return;
    }

    QueryMetaData *query_md = q->second;
    if (query_md == nullptr || query_md->primary_coordinator_group != static_cast<uint64_t>(groupIdx)) {
        Panic("query md is nullptr coord group not equal to groupIdx");
        q.release();
        return;
    }

    const uint64_t fragment_id = msg.fragment_id();
    if (query_md->verified_remote_fragment_ids.find(fragment_id) == query_md->verified_remote_fragment_ids.end()) {
        // can trigger from request from other replica (you contact f+1)
        Debug("verified remote fragemnts does not exist for fragment %lu query[%lu:%lu:%lu]", fragment_id,
            query_md->query_seq_num,
            query_md->client_id,
            query_md->retry_version);
        q.release();
        return;
    }

    const auto expected_hash_it = query_md->remote_fragment_hashes.find(fragment_id);
    if (expected_hash_it == query_md->remote_fragment_hashes.end()) {
        Panic("expected hash was not found for fragment ID %lu query[%lu:%lu:%lu]", fragment_id,
            query_md->query_seq_num,
            query_md->client_id,
            query_md->retry_version);
        q.release();
        return;
    }

    const auto matching_it = query_md->remote_fragment_matching_replicas.find(fragment_id);
    if (matching_it == query_md->remote_fragment_matching_replicas.end() ||
        matching_it->second.find(msg.replica_id()) == matching_it->second.end()) {
        Panic("remote fragment %lu matching replica %lu not found in matching iterator query[%lu:%lu:%lu]",
                fragment_id, msg.replica_id(),query_md->query_seq_num,
                query_md->client_id,
                query_md->retry_version);
        q.release();
        return;
    }

    if (msg.result_hash() == expected_hash_it->second) {
        query_md->remote_fragment_payloads[fragment_id] = msg.result_payload();
        query_md->remote_fragment_data_hashes[fragment_id] = msg.result_hash();
        query_md->remote_fragment_source_groups[fragment_id] = msg.source_group();
        query_md->remote_fragment_source_replicas[fragment_id] = msg.replica_id();
        if (msg.has_query_read_set()) {
            query_md->remote_fragment_read_sets[fragment_id] = msg.query_read_set();
        }
        // if (msg.has_local_ss()) {
        //     query_md->remote_fragment_snapshots[fragment_id] = msg.local_ss();
        // }
        query_md->verified_remote_fragment_ids.erase(fragment_id);
        query_md->pending_remote_fragment_ids.erase(fragment_id);
        query_md->remote_fragment_fetch_inflight.erase(fragment_id);
        query_md->remote_fragment_fetch_responses.erase(fragment_id);

        Debug("Coordinator accepted recovered fragment for Query[%lu:%lu:%lu] fragment=%lu from replica=%lu. remaining=%zu",
              query_md->query_seq_num,
              query_md->client_id,
              query_md->retry_version,
              fragment_id,
              msg.replica_id(),
              query_md->verified_remote_fragment_ids.size());
    } else {
        Warning("mismatch in hash response: msg hash %s vs expected %s for Query[%lu:%lu:%lu]", BytesToHex(msg.result_hash(),16).c_str(), BytesToHex(expected_hash_it->second, 16).c_str(),
              query_md->query_seq_num,
              query_md->client_id,
              query_md->retry_version);
        std::set<uint64_t> &responded = query_md->remote_fragment_fetch_responses[fragment_id];
        responded.insert(msg.replica_id());
        if (responded.size() >= matching_it->second.size()) {
            Panic("Coordinator failed to recover Query[%lu:%lu:%lu] fragment=%lu: all matching replicas replied with mismatching hash",
                  query_md->query_seq_num,
                  query_md->client_id,
                  query_md->retry_version,
                  fragment_id);
        }
    }
    UW_ASSERT(query_md->fanout_is_decomposed);
    bool ready = query_md->pending_local_fragment_ids.empty() && query_md->verified_remote_fragment_ids.empty()
                && query_md->pending_remote_fragment_ids.empty() && query_md->local_fragment_payloads.size() >= 1;

    if (ready) {
        Debug("Coordinator has all required cross-shard inputs for Query[%lu:%lu:%lu] query %s; sending merged reply",
              query_md->query_seq_num,
              query_md->client_id,
              query_md->retry_version,
              query_md->query_cmd.c_str());
        SendQueryReply(query_md);
    }

    q.release();
}


void Server::CacheReadSet(QueryMetaData *query_md, proto::QueryResult *&result, proto::ReadSet *&query_read_set){
    //Generate unique hash over Read Set (hash-chain or Merkle Tree), (optionally can also make it be over result, query id)
    //4) If Caching Read Set: Buffer Read Set (map: query_digest -> <result_hash, read set>) ==> implicitly done by storing read set + result hash in query_md 

    Panic("Cache read set for Query[%lu:%lu:%lu]. ", query_md->query_seq_num, query_md->client_id, query_md->retry_version);
    try {
        std::sort(result->mutable_query_read_set()->mutable_read_set()->begin(), result->mutable_query_read_set()->mutable_read_set()->end(), sortReadSetByKey); 
    }
    catch(...) {
        Panic("Trying to send QueryReply with two different reads for the same key");
    }

    Debug("Query[%lu:%lu:%lu] has %d read preds: ", query_md->query_seq_num, query_md->client_id, query_md->retry_version, result->query_read_set().read_predicates_size());
        Debug("Caching read-set for Query[%lu:%lu:%lu]. query_id=%s QueryMetaData=%p QueryResult=%p read_set_size=%d dep_size=%d pred_size=%d",
            query_md->query_seq_num,
            query_md->client_id,
            query_md->retry_version,
            BytesToHex(query_md->query_id, 16).c_str(),
            static_cast<void *>(query_md),
            static_cast<void *>(result),
            result->query_read_set().read_set_size(),
            result->query_read_set().deps_size(),
            result->query_read_set().read_predicates_size());
    
    //Note: Sorts by key to ensure all replicas create the same hash. (Note: Not necessary if using ordered map)
    result->set_query_result_hash(generateReadSetSingleHash(result->query_read_set()));
        Debug("Cached read-set hash for Query[%lu:%lu:%lu] is %s",
            query_md->query_seq_num,
            query_md->client_id,
            query_md->retry_version,
            BytesToHex(result->query_result_hash(), 16).c_str());
    //Temporarily release read-set and deps: This way we don't send it. Afterwards, re-allocate it. This trick avoid copying.
    if(query_md->designated_for_reply)  query_read_set = result->release_query_read_set();
    //query_local_deps = result->release_query_local_deps();
    Debug("Read-set hash: %s", BytesToHex(result->query_result_hash(), 16).c_str());
    
    //query_md->result_hash = std::move(generateReadSetSingleHash(query_md->read_set));  
    //query_md->result_hash = std::move(generateReadSetMerkleRoot(query_md->read_set, params.merkleBranchFactor)); //by default: merkleBranchFactor = 2 ==> might want to use flatter tree to minimize hashes.
                                                                                                    //TODO: Can avoid hashing leaves by making them unique strings? "[key:version]" should do the trick?
    //Debug("Read-set hash: %s", BytesToHex(query_md->result_hash, 16).c_str());
}

////////////////////////// Replica To Replica Sync exchange ////////////////////////////////

void Server::HandleRequestTx(const TransportAddress &remote, proto::RequestMissingTxns &req_txn){

     Debug("   Received RequestMissingTxn from replica %d. MissingTxs: %d, MissingTS: %d", req_txn.replica_idx(), req_txn.missing_txn_size(), req_txn.missing_txn_ts_size()); 

    //1) Parse Message
    proto::SupplyMissingTxns supplyMissingTxn; // = new proto::SupplyMissingTxns();
    proto::SupplyMissingTxnsMessage supply_txn; // = supplyMissingTxn->mutable_supply_txn(); //TODO: change to unused operation.
    supply_txn.set_replica_idx(idx);
    //*supplyMissingTxn.mutable_supply_txn() = supply_txn;
    
     if(idx == req_txn.replica_idx()) Panic("Received HandleMissingTx from self");
    
   
    //2) Check if requested tx present local (might not be if a byz sent request; or a byz client falsely told an honest replica which replicas have tx)
            // TODO: If using optimistic TX-id: map from optimistic ID to real txid to find Txn. (if present)  --> with optimistic ones we cant distinguish whether the sync client was byz and falsely suggested replica has tx
    
     //3) If present, reply to replica with it; If not, reply that it is not present (reply explicitly to catch byz clients). --> Note: byz replica could always report this; 
            // to avoid false reports would need to include signed replica snapshot vote
            // (if we want to avoid byz replicas falsely requesting, then clients would also need to include signed snapshot vote. and we would have to forward it here to...)
            //can log requests, so a byz can request at most once (which is legal anyways)

    //Check requested Tx-ids
    for(auto const &txn_id : req_txn.missing_txn()){
        Debug("Replica %d is requesting txn_id [%s]", req_txn.replica_idx(), BytesToHex(txn_id, 16).c_str());
        // proto::TxnInfo &txn_info = (*supply_txn.mutable_txns())[txn_id];
        // CheckLocalAvailability(txn_id, txn_info);
        // //CheckLocalAvailability(txn_id, supply_txn);

        //Re-factor to use repeated.
        proto::TxnInfo *txn_info = supply_txn.add_txns();
        txn_info->set_txn_id(txn_id);
        CheckLocalAvailability(txn_id, *txn_info);
    }

    //Check requested optimistic Tx-ids (TS)
    for(auto const &ts_id : req_txn.missing_txn_ts()){
        Debug("Replica %d is requesting ts_id [%lu]", req_txn.replica_idx(), ts_id);
        //Translate to tx-id if available -- else, reply stop and reply invalid
         ts_to_txMap::const_accessor t;
        bool hasTx = ts_to_tx.find(t, ts_id);//.. find in map. If yes, add tx_id to merged_txns. If no, try to sync on TS.
        if(!hasTx){
            Panic("Replica does not have txn-id for requested timestamp %lu. Shouldn't happen in testing", ts_id);
            if(params.mainThreadDispatching && (!params.dispatchMessageReceive || params.query_params.parallel_queries)) FreeRequestTxMessage(&req_txn);
            return;
        }
        const std::string &txn_id = t->second;

        proto::TxnInfo &txn_info = (*supply_txn.mutable_txns_ts())[ts_id];
        txn_info.set_txn_id(txn_id);
        CheckLocalAvailability(txn_id, txn_info);
        //CheckLocalAvailability(txn_id, supply_txn, true);
       
    }

    //4) Use MAC to authenticate own reply
    if(params.query_params.signReplicaToReplicaSync){
        const std::string &msgData = supply_txn.SerializeAsString();
        proto::SignedMessage *signedMessage = supplyMissingTxn.mutable_signed_supply_txn();
        signedMessage->set_data(msgData);
        signedMessage->set_process_id(idx);
        signedMessage->set_signature(crypto::HMAC(msgData, sessionKeys[req_txn.replica_idx()]));
    }
    else{
        *supplyMissingTxn.mutable_supply_txn() = std::move(supply_txn);
    }
   
    //5) Send reply.

    Debug("Trying to Send SupplyTx to replica %d", req_txn.replica_idx()); 
    transport->SendMessageToReplica(this, groupIdx, req_txn.replica_idx(), supplyMissingTxn);

    if(params.mainThreadDispatching && (!params.dispatchMessageReceive || params.query_params.parallel_queries)) FreeRequestTxMessage(&req_txn);
    return;
}

void Server::CheckLocalAvailability(const std::string &txn_id, proto::TxnInfo &txn_info){
//void Server::CheckLocalAvailability(const std::string &txn_id, proto::SupplyMissingTxnsMessage &supply_txn, bool sync_on_ts){

        //proto::TxnInfo &tx_info = (*supply_txn.mutable_txns())[txn_id];

        //1) If committed attatch certificate
        auto itr = committed.find(txn_id);
        if(!TEST_PREPARE_SYNC && itr != committed.end()){
            //copy committed Proof from committed list to map of tx replies -- note: committed proof contains txn.
            proto::CommittedProof *commit_proof = itr->second;
            //proto::TxnInfo &tx_info = (*supply_txn.mutable_txns())[txn_id];
            //*tx_info.mutable_commit_proof() = *commit_proof;

           *txn_info.mutable_commit_proof() = *commit_proof;
            //*(*supply_txn.mutable_txns())[txn_id].mutable_commit_proof() = *commit_proof;
            Debug("Supplying committed txn_id %s", BytesToHex(txn_id, 16).c_str());
            return; //continue;
        }

        //2) if abort --> mark query for abort and reply. 
        auto itr2 = aborted.find(txn_id);
        if(itr2 != aborted.end()){
            //proto::TxnInfo &txn_info = (*supply_txn.mutable_txns())[txn_id];
            txn_info.set_abort(true);
            *txn_info.mutable_abort_proof() = writebackMessages[txn_id];
            return;
        }
        //Corner case: If replica voted prepare, but is now abort, what should happen? Should query ReportFail? 
        //Or should query just go through without this tx ==> The latter. After all, it is correct to ignore.

        //3) if Prepared //TODO: check for prepared first, to avoid sending unecessary certs?

        //Note: Should we be checking for ongoing (irrespective of prepared or not)? ==> and include signature if necessary. 
        //==> No: A correct replica (instructed by a correct client) will only request the transaction from replicas that DO have it prepared. So checking prepared is enough -- don't need to check ongoing

        preparedMap::const_accessor a;
        bool hasPrepared = prepared.find(a, txn_id);
        if(hasPrepared){
            //copy txn from prepared list to map of tx replies.
            proto::Phase1 *p1 = txn_info.mutable_p1();
            //proto::Phase1 *p1 = (*supply_txn.mutable_txns())[txn_id].mutable_p1();
            const proto::Transaction *txn = (a->second.second);

            if(params.signClientProposals){
                 p1MetaDataMap::const_accessor c;
                bool hasP1Meta = p1MetaData.find(c, txn_id);
                if(!hasP1Meta) Panic("Tx %s is prepared but has no p1MetaData entry (should be created during ProcessProposal-VerifyClientProposal)", BytesToHex(txn_id, 16).c_str());  
                if(!c->second.hasSignedP1) Panic("No Signed Txn cached for txn %s", BytesToHex(txn_id, 16).c_str());
                //NOTE: P1 hasP1 (result) might not be set yet, but signed_txn has been buffered.
                //Note: signature in p1MetaData is only removed AFTER prepared is removed. Thus signed message must be present when we access p1Meta while holding prepared lock.
               //if(c->second.signed_txn == nullptr) Panic("Signed txn is nullptr");
                *p1->mutable_signed_txn() = *(c->second.signed_txn); 
                // *p1->mutable_signed_txn()->mutable_data() = c->second.signed_txn->data();
                // *p1->mutable_signed_txn()->mutable_signature() = c->second.signed_txn->signature();
                // p1->mutable_signed_txn()->set_process_id(c->second.signed_txn->process_id());
                c.release();
            }
            else{
                *p1->mutable_txn() = *txn;
            }
            p1->set_req_id(0);
            p1->set_crash_failure(false);
            p1->set_replica_gossip(true);  //ensures that no RelayP1 is sent, and no original client is registered for reply upon completion.
            a.release();

             Debug("Supplying prepared txn_id [%s]", BytesToHex(txn_id, 16).c_str());
            return; //continue;
        }
        a.release();

        //4) if neither --> Mark invalid return, and report byz client
        txn_info.set_invalid(true);
        //(*supply_txn.mutable_txns())[txn_id].set_invalid(true);
        Debug("Falsely requesting tx-id [%s] which replica %lu does not have committed or prepared locally", BytesToHex(txn_id, 16).c_str(), id);
        Panic("Testing Sync: Replica does not have tx.");
        return; //break; //return;  //For debug purposes sending invalid reply.
}


void Server::HandleSupplyTx(const TransportAddress &remote, proto::SupplyMissingTxns &msg){

    //Note: this will be called on a worker thread -- directly call Query handler callback.
    //Note: SupplyTx can wake up multiple concurrent queries that are waiting on the same tx  
    //TODO: Currently just waiting indefinitely. --> how to GC? => Switch to wait for at most f+1 replies? 


    // 1) Parse Message & Check 
    proto::SupplyMissingTxnsMessage *supply_txn;
    // 2) Check MAC authenticator
    if(params.query_params.signReplicaToReplicaSync){
        if(!crypto::verifyHMAC(msg.signed_supply_txn().data(), msg.signed_supply_txn().signature(), sessionKeys[msg.signed_supply_txn().process_id() % config.n])){
            Debug("Authentication failed for SupplyTxn received from replica %lu.", msg.signed_supply_txn().process_id());
            return;
        }
        supply_txn = new proto::SupplyMissingTxnsMessage();
        supply_txn->ParseFromString(msg.signed_supply_txn().data());
    }
    else{
        supply_txn = msg.mutable_supply_txn();
    }

    Debug("\n Received Supply Txns from Replica %d with %d transactions", supply_txn->replica_idx(), supply_txn->txns().size());

    //TODO: To support TS sync: Loop over ts, tx map. Re-factor loop contents into separate function. -- for sync on Tx-id, also add timestamp (happens in ongoing -- ideally report client that equived)
     //TODO: (Request sends TS, Supply replies with map from TS to TX)
                    //TODO: Turn supply map into repeated TxnInfo; move tx-id into txninfo; add map from Ts to txinfo
                    // OR: Easier: Add optional tx-id field to tx-info. add map.
    bool stop = false;
    // for(auto &[txn_id, txn_info] : *supply_txn->mutable_txns()){
    //     Debug("Trying to locally apply tx-id: [%s]", BytesToHex(txn_id, 16).c_str());
    //     ProcessSuppliedTxn(txn_id, txn_info, stop);   
    //     if(stop) break;
    // }
    //Re-factor from map to repeated field
    for(auto &txn_info : *supply_txn->mutable_txns()){
        UW_ASSERT(txn_info.has_txn_id());
        const std::string &txn_id = txn_info.txn_id();
        Debug("Trying to locally apply tx-id: [%s]", BytesToHex(txn_id, 16).c_str());
        ProcessSuppliedTxn(txn_id, txn_info, stop);   
        if(stop) break;
    }

    for(auto &[txn_ts, txn_info] : *supply_txn->mutable_txns_ts()){
        UW_ASSERT(txn_info.has_txn_id());
        const std::string &txn_id = txn_info.txn_id();
        Debug("Trying to locally apply tx-id: [%s] from ts-id [%lu]", BytesToHex(txn_id, 16).c_str(), txn_ts);
        ProcessSuppliedTxn(txn_id, txn_info, stop);   
        if(stop) break;
    }
    

    if(params.query_params.signReplicaToReplicaSync) delete supply_txn;
    if(params.mainThreadDispatching && !params.dispatchMessageReceive) FreeSupplyTxMessage(&msg);
    return;

}

//Consider moving this to servertools?
//NOTE: All calls to UpdateWaiting must wake waitingQueriesTS too!
void Server::ProcessSuppliedTxn(const std::string &txn_id, proto::TxnInfo &txn_info, bool &stop){
     //check if locally committed; if not, check cert and apply

    Debug("Received supply for txn[%s]", BytesToHex(txn_id, 16).c_str());

    // bool first_supply = false;
    // if(simulate_inconsistency){
    //     auto [_, first] = supplied_sync.insert(txn_id);
    //     first_supply = first;
    // }
    auto [_, first] = supplied_sync.insert(txn_id);
    if(!first){
        Debug("Already processed supply for txn[%s]", BytesToHex(txn_id, 16).c_str());
        return;
    }
        
    auto itr = committed.find(txn_id);
    if(!TEST_SYNC && itr != committed.end()){
        Debug("Already have committed tx-id: [%s]", BytesToHex(txn_id, 16).c_str());
        //UpdateWaitingQueries(txn_id);   //Note: Already called in Commit function --> Guarantees that queries wake up as soon as Commit happens, not once Supply happens
        //(RESOLVED) Cornercase: But: Couldve been added to commit only after checking for presence but before being added to WaitingTxn --> thus must wake again. 
        return;
    }
    //check if locally aborted; if so, no point in syncing on txn: --> could mark this and reply to client with query fail (include tx that has abort vote + proof 
    //--> client can confirm that this is part of snapshot).. query is doomed to fail.
    //BETTER: Just ignore the txn for materialization. After all, not reading from an aborted tx is the serializable decision. 
        //Note: As a result of ignoring, some replicas may read it, and some won't ==> this might fail sync, but that's ok: Just retry.

    auto itr2 = aborted.find(txn_id);
    if(itr2 != aborted.end()){
            Debug("Already have aborted tx-id: %s", BytesToHex(txn_id, 16).c_str());
        //Don't need to wait on this txn (Abort call UpdatedWaitingQueries)
        //UpdateWaitingQueries(txn_id); 
                // Alternatively: Could Mark all waiting queries as doomed. FailWaitingQueries(txn_id);
        return;
    }


    //Check if other replica had aborted (If so, exclude this tx from snapshot; Alternatively could fail sync eagerly, but that seems unecessary)
    if(txn_info.abort()){ 
        stats.Increment("Supply_abort", 1);
        Debug("Replica indicates that previously prepared Tx is now aborted. tx-id: %s", BytesToHex(txn_id, 16).c_str());
        UW_ASSERT(txn_info.has_abort_proof());
        // Only trust the abort vote if there is a proof attached, or if there is f+1 supply messages that say the same...

        auto f = [this, msg= txn_info.release_abort_proof()](){
            const TCPTransportAddress dummy_remote = TCPTransportAddress(sockaddr_in());
            HandleWriteback(dummy_remote, *msg);
            if(!params.multiThreading && (!params.mainThreadDispatching || params.dispatchMessageReceive)) FreeWBmessage(msg); //I.e. if ReceiveMsg would not be allocating (See ManageDispatchWriteback)
            return (void*) true;
        };

        if(!params.query_params.parallel_queries || !params.mainThreadDispatching){  //TODO: Realistically: Always running with multiThreading now. Just configure parallel_queries?
            //If !parallel_queries.  ==> both Query and Writeback follow the same dispatch rules (either both on network or both on main)
            //if parallel_queries && !mainThreadDispatching  => parallel_queries has no effect. Thus both Query and Writeback follow same dispatch rules (depends on dispatchMessageReceive)
            f();
        }
        else{ //params.mainThreadDispatching = true && parallel_queries == true ==> Query is on worker; writeback is on main
                transport->DispatchTP_main(std::move(f));
        }
        //Dispatch HandleWriteback  //(RESOLVED -- made atomic) Cornercase: Tx was already written back (but only after checking for presence); but didn't wake Waiting (because it wasn't set yet).
        // Calling Writeback again here will short-circuit and not wait. ==> Can fix this by switching order of aborted check...
        
        //UpdateWaitingQueries(txn_id); //Don't need to wait on this txn. 
        return;
    }

      ///Note (FIXME:?): A Replica that has a prepare but receives an abort proof might want to remove the tx from the snapshot. TODO: For this reason, may want to move prepare check after abort proof check.



    //Check if other replica supplied commit
    if(txn_info.has_commit_proof()){   
         stats.Increment("Supply_commit", 1);
         //TODO: it's possible for the txn to be in process of committing while entering this branch; that's fine safety wise, but can cause redundant verification. Might want to hold a lock to avoid (if it happens)
        Debug("Trying to commit tx-id: [%s]", BytesToHex(txn_id, 16).c_str());
        proto::CommittedProof *proof = txn_info.release_commit_proof();

        bool valid;
        if (proof->txn().client_id() == 0UL && proof->txn().client_seq_num() == 0UL) {
            // Genesis tx are valid by default. TODO: this is unsafe, but a hack so that we can bootstrap a benchmark without needing to write all existing data with transactions
            // Note: Genesis Tx will NEVER by exchanged by sync since by definition EVERY replica has them (and thus will never request them) -- this branch is only used for testing.
            valid = true;
            Debug("Accepted Genesis tx-id: [%s]", BytesToHex(txn_id, 16).c_str());
            UpdateWaitingQueries(txn_id); //Does not seem necessary for Genesis, but shouldn't hurt
            UpdateWaitingQueriesTS(MergeTimestampId(proof->txn().timestamp().timestamp(), proof->txn().timestamp().id()), txn_id);
        }
        else{
            //Confirm that replica supplied correct transaction.     //TODO: Note: Since one should do this anyways, there is no point in storing txn_id as part of supply message.
                if(txn_id != TransactionDigest(proof->txn(), params.hashDigest)){
                    Debug("Tx-id: [%s], TxDigest: [%s]", txn_id, TransactionDigest(proof->txn(), params.hashDigest));
                    Panic("Supplied Wrong Txn for given tx-id");
                    delete proof;
                    stop = true;
                    return; //break; //Can ignore supply msg from this replica (must be byz)
                }
                //Confirm that proof of transaction commit is valid.

                //Synchronous code: 
                    // valid = ValidateCommittedProof(*proof, &txn_id, keyManager, &config, verifier); 
                    // if(!valid){
                    //     delete proof;
                    //     Panic("Commit Proof not valid");
                    //     return;
                    // }
                    // Debug("Validated Commit Proof for tx-id: [%s]", BytesToHex(txn_id, 16).c_str());
                    // CommitWithProof(txn_id, proof);
            Debug("Verifying commit proof for tx-id: [%s]", BytesToHex(txn_id, 16).c_str());
            //Asynchronous code: 
            auto mcb = [this, txn_id, proof](void* valid) mutable { 
                if(!valid){
                    delete proof;
                    Panic("Commit Proof not valid");
                    return (void*) false;
                }
                //Note: Mcb will be called on network thread --> dispatch to worker again.
                auto f = [this, txn_id, proof]() mutable{
                    Debug("Via supply: Committing proof for tx-id: [%s]", BytesToHex(txn_id, 16).c_str());
                    // if(committed.find(txn_id) != committed.end()) return (void*) true; //duplicate, do nothing. TODO: Forward to all interested clients and empty it?
                    CommitWithProof(txn_id, proof);
                    return (void*) true;
                };
                transport->DispatchTP_noCB(std::move(f));  //Technically Commit Callback should go onto mainthread, but its probably fine either way.
                return (void*) true;
            };
            asyncValidateCommittedProof(*proof, &txn_id, keyManager, &config, verifier, std::move(mcb), transport, params.multiThreading, params.batchVerification);
        }
        return;
    } 

    //SIMULATION CODE: If we previously dropped a commit, and are now syncing on prepare. Make sure the dropped commit is getting applied still. Otherwise it will never happen. 
    //Effectively, we just "delay" the commit to force a sync!
    if(simulate_inconsistency){
        droppedMap::accessor d;
        bool previously_dropped_c = dropped_c.find(d, txn_id);
        if(previously_dropped_c){
            proto::Writeback *wb = d->second;
            d->second = nullptr;
            d.release();
            if(wb){
                sockaddr_in addr;
                TCPTransportAddress dummy(addr); //TODO: Cache the remote addres also...
                Debug("Invoke the previously delayed Writeback for txn: [%s]", BytesToHex(txn_id, 16).c_str());
                HandleWriteback(dummy, *wb);
                //If we previously allocated the wb -> delete it here.
                if(!(params.multiThreading || (params.mainThreadDispatching && !params.dispatchMessageReceive))){
                    delete wb;
                }
                //return; //Could return here, but it might be faster to just let sync apply.
            }
        }
    }

    Debug("Sync for Tx[%s] must have prepare.", BytesToHex(txn_id, 16).c_str());
    stats.Increment("Supply_prepare", 1);

    //If not committed/aborted ==> Check if locally present.
    //Just check if ongoing. (Ongoing is added before prepare is finished) -- Since onging might be a temporary ongoing that gets removed again due to invalidity -> check P1MetaData
    p1MetaDataMap::const_accessor c;
    if(!TEST_SYNC && p1MetaData.find(c, txn_id)){
        // c.release();
        
        bool previously_simulated_drop;
        if(simulate_inconsistency){
            previously_simulated_drop = dropped_p.find(txn_id) != dropped_p.end();
        }
        //
        if(previously_simulated_drop){ //If we previously had done Prepare but simulated drop: Now finish the job. To distinguish for CC result, just apply writes. Note: only do this once (on "first supply")
            Debug("Previously simulated drop of prepare for Tx-id [%s]. Now trying to apply. Has P1 res? %d. AlreadyFmat? %d", BytesToHex(txn_id, 16).c_str(), c->second.hasP1, c->second.alreadyForceMaterialized);
            UW_Assert(txn_info.has_p1());
            if(c->second.hasP1){//} && !c->second.alreadyForceMaterialized){  //alreadyForceMat will have been set during an earlier "register" but it won't actually happen
            
                auto result = c->second.result;
                c.release();

                UW_ASSERT(result != proto::ConcurrencyControl::ABORT); //if it was Abort, then we would've already materialized it. Sync shouldn't happen. Or we already applied abort.
                bool force_mat = result == proto::ConcurrencyControl::ABSTAIN;

                Debug("Trying to apply writes of Tx-id [%s]. Result:%d", BytesToHex(txn_id, 16).c_str(), result);
        
                const std::string &txnDigest = txn_id;

                ongoingMap::const_accessor o;
                auto ongoingItr = ongoing.find(o, txnDigest);
                if(!ongoingItr){
                //if(ongoingItr == ongoing.end()){
                    Debug("Already concurrently Committed/Aborted txn[%s]", BytesToHex(txnDigest, 16).c_str());
                    return;
                }
                proto::Transaction *ongoingTxn = o->second.txn; //const
                o.release();

                Timestamp ts = Timestamp(ongoingTxn->timestamp());
                

                preparedMap::accessor a;
                bool first_prepare = prepared.insert(a, std::make_pair(txnDigest, std::make_pair(ts, ongoingTxn)));  //TODO: Might not want to do this in forceMat case?

                if(!first_prepare) return;
                a.release();

                Debug("Have not prepared Tx-id [%s] successfully before. Writing now!", BytesToHex(txn_id, 16).c_str());
    
                // auto &tx = txn_info.p1().txn();
                // Timestamp ts(tx.timestamp());
                auto f = [this, force_mat, ongoingTxn, ts, txnDigest](){   //not very safe: Need to rely on fact that ongoingTxn won't be deleted => maybe make a copy?
                    UW_ASSERT(ongoingTxn);
                    
                    std::vector<std::string> locally_relevant_table_changes = ApplyTableWrites(*ongoingTxn, ts, txnDigest, nullptr, false, force_mat);
                    
                    std::pair<Timestamp, const proto::Transaction *> pWrite = std::make_pair(ts, ongoingTxn);
                    //Apply TableVersion 
                    for(auto table: locally_relevant_table_changes){   //TODO: Ideally also only update Writes in RecordReadPredicatesAndWrites for the relevant table changes
                        Debug("Preparing TableVersion or TableColVersion: %s with TS: [%lu:%lu]", table.c_str(), ts.getTimestamp(), ts.getID());
                        std::pair<std::shared_mutex,std::map<Timestamp, const proto::Transaction *>> &x = preparedWrites[std::move(table)];
                        std::unique_lock lock(x.first);
                        x.second.insert(pWrite);
                    }
                    return (void*) true;
                };
                transport->DispatchTP_noCB(std::move(f));

                return;

            }
            c.release();
            // 
              //If we simulated drop, then we can't rely on P1 finishing. We must do the work.
              //TODO: Ideally ProcesSPrepare should do it..
              //But if it doesn't work, then do the following:
              //If p1MetaData = commit/wait => Call Prepare (this is not forceMat)
              //If p1MetaData = abstain => ForceMat
              //If p1Meta = abort => should aleady be materialized..
              Debug("Tx-id is in skip case. [%s]. It must explicitly be prepared!!", BytesToHex(txn_id, 16).c_str());
            // }
        }
        else{
            c.release();
            Debug("Via sync. Already started P1 handling for tx-id: [%s]. Just Register ForceMat", BytesToHex(txn_id, 16).c_str());
            if(txn_info.has_p1()){

               //new: distinguish signed and unsigned
                if (params.signClientProposals) {
                    //select the locally stored txn object. TODO: could/should (for liveness---so Byz cant send us wrong object) do in unsigned case
                    ongoingMap::const_accessor o;
                    if (!ongoing.find(o, txn_id)){
                        Panic("Sync: Txn %s is in p1MetaData but not ongoing. Should not happen", BytesToHex(txn_id, 16).c_str());
                    }                
                    RegisterForceMaterialization(txn_id, o->second.txn);
                    o.release();
                    }
                else {
                    RegisterForceMaterialization(txn_id, &txn_info.p1().txn()); //technically, should use our locally stored txn. (ongoingTxn?)
                }

                //old: only unsigned
                // RegisterForceMaterialization(txn_id, &txn_info.p1().txn());
                return; //Tx already in process of preparing: Will call UpdateWaitingQueries.
            }
        }
        // if(c->second.hasP1){
        //     // Panic("This line shouldn't be necessary anymore: RegisterForceMaterialization should take care of it?");
        //     //if(txn_info.has_p1()) ForceMaterialization(c->second.result, txn_id, &txn_info.p1().txn()); //Try and materialize Transaction; the ongoing prepare may or may not materialize it itself.
        //     // // if(c->second.result == proto::ConcurrencyControl::ABORT){
        //     // //      //Mark all waiting queries as failed.  ==> Better: Just remove from snapshot.   NOTE: Nothing needs to be done to support this -- it simply won't be materialized and read.
        //     // // //FailWaitingQueries(txn_id);
        //     // // }
        // }
        // return; //Tx already in process of preparing: Will call UpdateWaitingQueries.
    } 
    //c.release();

    Debug("About to check if Sync for Tx[%s] has prepare.", BytesToHex(txn_id, 16).c_str());

    //2) Check whether other replica supplies P1 -- If so, try to validate and prepare ourselves     
    //Otherwise: Validate ourselves.
    if(txn_info.has_p1()){
        // Handle incoming p1 as a normal P1 and Update Waiting Queries. ==> If update waiting queries is done as part of Prepare (whether visible or invisible) nothing else is necessary)
           
         Debug("Received Phase1 message");
        Debug("Via sync: Trying to prepare tx-id: [%s]", BytesToHex(txn_id, 16).c_str());
    
        proto::Phase1 *p1 = txn_info.release_p1();

        proto::Transaction *txn;
        if(params.signClientProposals){
            txn = new proto::Transaction(); //Note: txn deletion is covered by ProcessProposal. 
            txn->ParseFromString(p1->signed_txn().data());
        }
        else{
            txn = p1->mutable_txn();
        }

        if (TEST_PREPARE_SYNC && txn->client_id() == 0UL && txn->client_seq_num() == 0UL) {
            // Genesis tx are valid by default. TODO: this is unsafe, but a hack so that we can bootstrap a benchmark without needing to write all existing data with transactions
            // Note: Genesis Tx will NEVER by exchanged by sync since by definition EVERY replica has them (and thus will never request them) -- this branch is only used for testing.
            Debug("Accepted Genesis Prepared tx-id: [%s]", BytesToHex(txn_id, 16).c_str());
            UpdateWaitingQueries(txn_id); //Does not seem necessary for Genesis, but shouldn't hurt
            UpdateWaitingQueriesTS(MergeTimestampId(txn->timestamp().timestamp(),txn->timestamp().id()), txn_id);
            if(params.signClientProposals) delete txn;
            delete p1;
            return;
        }

        //Check whether txn matches requested tx-id
        if(txn_id != TransactionDigest(*txn, params.hashDigest)){
            Debug("Tx-id: [%s], TxDigest: [%s]", BytesToHex(txn_id, 16).c_str(), BytesToHex(TransactionDigest(*txn, params.hashDigest), 16).c_str());
            Panic("Supplied Wrong Txn for given tx-id");
            if(params.signClientProposals) delete txn;
            delete p1;
            stop = true;
            return;
        }

         //==> Call ProcessProposal. 

            //TODO: If using optimistic Ids'
            // If optimistic ID maps to 2 txn-ids --> report issuing client (do this when you receive the tx already); vice versa, if we notice 2 optimistic ID's map to same tx --> report! 
            // (Can early abort query to not waste exec since sync might fail- or optimistically execute and hope for best) --> won't happen in simulation (unless testing failures)
    
        auto f = [this, p1, txn, txn_dig = txn_id]() mutable {
            //if(params.signClientProposals) *txn->mutable_txndigest() = txn_dig; //Hack to have access to txnDigest inside TXN later (used for abstain conflict)
            *txn->mutable_txndigest() = txn_dig; //Hack to have access to txnDigest inside TXN later (used for abstain conflict, and for FindTableVersion)

            Debug("[CPU:%d] ProcessProposal via Sync. Txn: %s", sched_getcpu(), BytesToHex(txn_dig, 16).c_str());
            const TCPTransportAddress *dummy_remote = new TCPTransportAddress(sockaddr_in()); //must allocate because ProcessProposal binds ref...
            ProcessProposal(*p1, *dummy_remote, txn, txn_dig, true, true); //Set gossip to true ==> No reply; set forceMaterialize to true   (Shouldn't be necessary anymore with the RegisterForce logic)                    
            if((!params.mainThreadDispatching || (params.dispatchMessageReceive && !params.parallel_CCC)) && (!params.multiThreading || !params.signClientProposals)){
                delete p1; //I.e. if receiveMessage would not be allocating (See ManageDispatchP1)
                delete dummy_remote;
                //Note: txn deletion is covered by ProcessProposal.
            } 
            return (void*) true;
        };

        if(!params.query_params.parallel_queries || !params.mainThreadDispatching){  //TODO: Realistically: Always running with multiThreading now. Just configure parallel_queries?
            //If !parallel_queries.  ==> both Query and P1 follow the same dispatch rules (either both on network or both on main)
            //if parallel_queries && !mainThreadDispatching  => parallel_queries has no effect. Thus both Query and P1 follow same dispatch rules (depends on dispatchMessageReceive)
            f();
        }
        else{ //params.mainThreadDispatching = true && parallel_queries == true ==> Query is on worker; but P1 should be on main
                transport->DispatchTP_main(std::move(f));
        }
        return;    
    }

    //Check whether supplier reports tx as invalid (wrong Request)
    else if (txn_info.has_invalid()){
        Panic("Invalid Supply Txn: Replica didn't have requested txn"); //Panicing for debug purposes only. Just return normally.
        return;
            //TODO: Let correct replica report the fact that it did not have tx committed/prepared/aborted --> implies that Client formed an invalid sync proposal  
            //Note: currently waitingQueries doesn't distinguish individual queries: some may have had honest clients, others not. ==> Could add req_id that invoked Req/Supply
        //Note: We currently receive SupplyTxn for each query separately (even though UpdateWaiting wakes multiple)
    }

    else{
        Panic("Ill-formed supply TxnProof");
    }
}
   


//////////////////////////// Short-circuit Queries


//TODO: DONT USE THIS. It aborts queries whenever a snapshot contains an aborted tx. But maybe this aborted tx is not part of frontier, so it does not matter.
void Server::FailWaitingQueries(const std::string &txnDigest){

     Debug("All queries waiting on txn_id %s are invalid, because %s is abort.", BytesToHex(txnDigest, 16).c_str());

     //1) find queries that were waiting on this txn-id
    waitingQueryMap::accessor w;
    bool hasWaiting = waitingQueries.find(w, txnDigest);
    if(hasWaiting){
        for(const std::string &waiting_query : w->second){

            //2) update their missing data structures
            queryMetaDataMap::accessor q;
            bool queryActive = queryMetaData.find(q, waiting_query);
            if(queryActive){
                QueryMetaData *query_md = q->second;
                FailQuery(query_md);
            }
            q.release();
            //w->second.erase(waiting_query); //FIXME: Delete safely while iterating... ==> Just erase all after
        }
        //4) remove key from waiting data structure since no more queries are waiting on it 
        waitingQueries.erase(w);
    }
    w.release();
}


void Server::FailQuery(QueryMetaData *query_md){

    query_md->failure = true;
    query_md->has_result = false;
    
    proto::FailQuery failQuery;
    failQuery.set_req_id(query_md->req_id);
    failQuery.mutable_fail()->set_replica_id(id);

    if (params.validateProofs && params.signedMessages) {
        Debug("Sign Query Fail Reply for Query[%lu:%lu:%lu]", query_md->query_seq_num, query_md->client_id, query_md->retry_version);
        proto::FailQueryMsg *failQueryMsg = failQuery.release_fail();

        if(params.signatureBatchSize == 1){
            SignMessage(failQueryMsg, keyManager->GetPrivateKey(id), id, failQuery.mutable_signed_fail());
        }
        else{
            std::vector<::google::protobuf::Message *> msgs;
            msgs.push_back(failQueryMsg);
            std::vector<proto::SignedMessage *> smsgs;
            smsgs.push_back(failQuery.mutable_signed_fail());
            SignMessages(msgs, keyManager->GetPrivateKey(id), id, smsgs, params.merkleBranchFactor);
        }
    }


    transport->SendMessage(this, *query_md->original_client, failQuery);

    return;

}

//////////////////////////////// CLEAN UP / GARBAGE COLLECTION ///////////////////////////////////////////////


//TODO: Clean Query as part of HandleAbort
// -> handle abort should specify list of query_ids to just be deleted. (erase fully)

void Server::CleanQueries(const proto::Transaction *txn, bool is_commit){
  //Move read sets into txn + Remove QueryMd completely. Store a map: <client-id, timestamp> disallowing clients to issue requests to the past (this way old/late queries won't be accepted anymore.)
    
  if(!txn->has_last_query_seq()) return;
  Debug("Clean all Query Md associated with txn: %s", BytesToHex(TransactionDigest(*txn, params.hashDigest), 16).c_str());

  clientQueryWatermarkMap::accessor qw;
  clientQueryWatermark.insert(qw, txn->client_id());
  if(txn->last_query_seq() > qw->second) qw->second = txn->last_query_seq();
  qw.release();
  //clientQueryWatermark[txn->client_id()] = txn->last_query_seq(); //only update timestamp for commit if greater than last one... //To do this atomically need hashmap lock.

  //For every query in txn: 
  for(const proto::QueryResultMetaData &tx_query_md : txn->query_set()){
    queryMetaDataMap::accessor q;
    bool hasQuery = queryMetaData.find(q, tx_query_md.query_id());
    if(hasQuery){
        Debug("Deleting all QueryMD[%lu:%lu:%lu] for queryId: %s (bytes)", q->second->query_seq_num, q->second->client_id, q->second->retry_version, BytesToHex(tx_query_md.query_id(), 16).c_str());
        QueryMetaData *local_query_md = q->second; //Local query_md

        //THIS IS JUST TEST/DEBUG CODE
        auto [_, first_deletion] = alreadyDeleted.insert(tx_query_md.query_id());
        if(!first_deletion) Panic("duplicate delete");

    
        // //Try to clear RTS TODO: For commit: Could optimize RTS GC to remove all RTS >= committed TS (see CommitToStore) 
        if(params.query_params.cacheReadSet){ //Try to clear RTS in case it was cached 
            ClearRTS(local_query_md->queryResultReply->result().query_read_set().read_set(), local_query_md->ts); 

            if(is_commit){ //Move read set if caching. Note: Don't need to move read_set_hash -> tx already stores it. 
                //FIXME: Moving the read set is unsafe because it changes the Tx digest. Possible fix: with caching ON we should not be changing digest
                // auto itr = tx_query_md.group_meta().find(groupIdx);
                // if(false && itr != tx_query_md.group_meta().end()){  //only do this if shard was involved in the query.
                //     proto::QueryGroupMeta &query_group_meta = itr->second;
                //     //Note: only move if read_set hash matches. It might not. But at least 2f+1 correct replicas do have it matching.
                //     if(query_group_meta.read_set_hash() == local_query_md->queryResultReply->result().query_result_hash()){
                //         proto::ReadSet *read_set = local_query_md->queryResultReply->mutable_result()->release_query_read_set();
                //         query_group_meta.set_allocated_query_read_set(read_set);
                //     }
                // }
            }
        }   
        else{  //Try to clear RTS in case tx had it all along: 
            auto itr = tx_query_md.group_meta().find(groupIdx);
            if(itr != tx_query_md.group_meta().end()){  //only do this if shard was involved in the query.
                const proto::QueryGroupMeta &query_group_meta = itr->second;
                ClearRTS(query_group_meta.query_read_set().read_set(), local_query_md->ts);
            }
        }
                                                                                            
        //erase current retry version from missing (Note: all previous ones must have been deleted via ClearMetaData)
        queryMissingTxns.erase(QueryRetryId(tx_query_md.query_id(), q->second->retry_version, (params.query_params.signClientQueries && params.query_params.cacheReadSet && params.hashDigest)));

    
        if(local_query_md != nullptr) delete local_query_md;
        //local_query_md = nullptr;
        queryMetaData.erase(q); 
    }
    //Don't erase Md entry --> Keeping it disallows future queries. ==> Improve by adding the client TS map forcing monotonic queries. (Map size O(clients) instead of O(queries))
    //queryMetaData.erase(tx_query_md.query_id())
    q.release();
    queryIdToFragmentMap::accessor fragAcc;
    if (queryIdToFragmentQueryID.find(fragAcc, tx_query_md.query_id())) {
      for (const auto &fragment_query_id : fragAcc->second) {
          queryMetaDataMap::accessor q2;
          if (queryMetaData.find(q2, fragment_query_id)) {
              queryMissingTxns.erase(
                  QueryRetryId(
                      fragment_query_id,
                      q2->second->retry_version,
                      (params.query_params.signClientQueries &&
                      params.query_params.cacheReadSet &&
                      params.hashDigest)
                  )
              );

              QueryMetaData *query_md = q2->second;

              ClearRTS(
                  query_md->queryResultReply->result()
                      .query_read_set().read_set(),
                  query_md->ts
              );

              delete query_md;

              queryMetaData.erase(q2);
          }
      }
      queryIdToFragmentQueryID.erase(fragAcc);
    }

    //Delete any possibly subscribed queries.
    subscribedQuery.erase(tx_query_md.query_id());
  }
       
  //TODO: Fallback;:
   // Ideally: Use mergedReadSet.. However, can't prove the validity of it to other replicas.
    //      Note: Don't want to send mergedReadSet //Note: If you send Txn that includes queries while Cache query params is on => will ignore the sent ones.
    //      Notably: queries are not part of txnDigest. //If one receives a forwarded Txn ==> check that supplied read sets match hashes. Then either cache read-sets ourselves. Or process directly (more efficient)
    //  I.e. even if caching is enabled and thus replicas don't expect tx to contain read set ==> if it is forwarded, DO look for it's read set.
}


} // namespace pequinstore
