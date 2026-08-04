/***********************************************************************
 *
 * store/pequinstore/querysync-servertools.cc: 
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

namespace {
    
std::string VectorToString(const std::vector<std::string>& vec) {
  std::string result = "[";
  for (size_t i = 0; i < vec.size(); ++i) {
    result += vec[i];
    if (i + 1 < vec.size()) result += ", ";
  }
  result += "]";
  return result;
}

}


namespace pequinstore {

/////////////////////////// EXECUTION ////////////////////////////

std::string Server::ExecQuery(QueryReadSetMgr &queryReadSetMgr, QueryMetaData *query_md, bool read_materialized, bool eager){
    //TODO: Must take as input some Materialization info... (whether to use a materialized snapshot (details are in query_md), or whether to just use current state)
    //TODO: Must be able to report exec failure (e.g. materialized snapshot inconsistent) -- note that if eagerly executiong (no materialization) there is no concept of failure.

     if(TEST_READ_MATERIALIZED) TEST_READ_MATERIALIZED_f();

        /////////////////////////////////////////////////////////////
    //                                                         //
    //                                                         //
    //                                                         //
    //
    //              EXEC BLACKBOX 

    std::string serialized_result;
    // bool relay_to_coord = !query_md->query_id.empty() &&
    //     (!query_md->relay_query_id.empty() ||
    //     (query_md->primary_coordinator_group != static_cast<uint64_t>(groupIdx) &&
    //     query_md->initial_target_groups.find(static_cast<uint64_t>(groupIdx)) != query_md->initial_target_groups.end()));


    if(!read_materialized){
        if(eager && params.query_params.eagerPlusSnapshot){ //If eager exec Plus Snapshot => find snapshot as part of ExecRead

            proto::LocalSnapshot *local_ss = query_md->queryResultReply->mutable_result()->mutable_local_ss();
            query_md->snapshot_mgr.InitLocalSnapshot(local_ss, query_md->query_seq_num, query_md->client_id, id, query_md->useOptimisticTxId);
        
            Debug("Use optimistic TxId for snapshot: %d", query_md->useOptimisticTxId);
            serialized_result = table_store->EagerExecAndSnapshot(query_md->query_cmd, query_md->ts, query_md->snapshot_mgr, queryReadSetMgr, params.query_params.snapshotPrepared_k);
            query_md->snapshot_mgr.SealLocalSnapshot(); 

            Debug("Number of Txn in snapshot (post seal): [com:%d; prep:%d]. Number of TS in snapshot: [com:%d; prep:%d]", local_ss->local_txns_committed_size(), local_ss->local_txns_prepared_size(), local_ss->local_txns_committed_ts_size(), local_ss->local_txns_prepared_ts_size());
            
            if(PRINT_SNAPSHOT){
                for(auto &ts: local_ss->local_txns_committed_ts()){
                    Debug("Snapshot Txn TS (commit): %lu", ts);
                    if(!ts_to_tx.count(ts)){
                        Panic("Snapshot Txn TS (commit) no translation: %lu", ts);
                    }
                }
                for(auto &ts: local_ss->local_txns_prepared_ts()){
                    
                    Debug("Snapshot Txn TS (prep): %lu", ts);
                      if(!ts_to_tx.count(ts)){
                        Panic("Snapshot Txn TS (prepared) no translation: %lu", ts);
                    }
                }
            }
        } 
        else{
            serialized_result = table_store->ExecReadQuery(query_md->query_cmd, query_md->ts, queryReadSetMgr);
        }
    } 
    if(read_materialized){
        //Warning("READ FROM MATERIALIZED SNAPSHOT NOT YET STABLE TESTED");
        bool TESTING_MAT=false;
        if(TESTING_MAT) {// || query_md->retry_version > 0){
            for(auto const &[tx, _]: query_md->merged_ss_msg->merged_txns()){
                materializedMap::const_accessor mat;
                bool found = materialized.find(mat, tx);
                mat.release();
                if(!found) Panic("Tx[%s] has not been successfully materialized before starting exec", BytesToHex(tx, 16).c_str());
            }
        }
        Debug("Exec on Materialized Snapshot. Query[%lu:%lu]. Ts[%lu:%lu]. Query cmd: %s", query_md->query_seq_num, query_md->client_id, query_md->ts.getTimestamp(), query_md->ts.getID(), query_md->query_cmd.c_str());
        // shouldn't usually relay to coord?
        serialized_result = table_store->ExecReadQueryOnMaterializedSnapshot(query_md->query_cmd, query_md->ts, queryReadSetMgr, query_md->merged_ss_msg->merged_txns());
        Debug("Finish exec on Materialized Snapshot. Query[%lu:%lu]. Ts[%lu:%lu].", query_md->query_seq_num, query_md->client_id, query_md->ts.getTimestamp(), query_md->ts.getID());
    } 

    //                                                         //
    //                                                         //
    //                                                         //
    //                                                         //
    /////////////////////////////////////////////////////////////
    //TODO: Result should be of protobuf result type: --> can either return serialized value, or result object (probably easiest) -- but need serialized value anyways to check for equality.
   
    Debug("SERIALIZED RESULT: %lu", std::hash<std::string>{}(serialized_result));

     //If MVTSO: Read prepared (handled by predicate in table_store), Set RTS
    if(occType == MVTSO && params.rtsMode > 0){
        Debug("Set up all RTS for Query[%lu:%lu]", query_md->client_id, query_md->query_seq_num);
        for(auto &read: queryReadSetMgr.read_set->read_set()){
            SetRTS(query_md->ts, read.key());
        }
        //TODO: On Abort, Clear RTS.
    }

    /////////////////// THE FOLLOWING IS JUST DEBUG CODE

            if(TEST_READ_SET){

                for(auto const&[tx_id, proof] : committed){
                    if(tx_id == "toy_txn") continue;
                    const proto::Transaction *txn = &proof->txn();
                    for(auto &write: txn->write_set()){
                        queryReadSetMgr.AddToReadSet(write.key(), txn->timestamp());
                        Debug("Added read key %s and ts to read set", write.key().c_str());
                    }
                    //queryReadSetMgr.AddToDepSet(tx_id, query_md->useOptimisticTxId, txn->timestamp());
                }
                
                //Creating Dummy keys for testing 
                for(int i=5;i > 0; --i){
                    TimestampMessage ts;
                    ts.set_id(query_md->ts.getID());
                    ts.set_timestamp(query_md->ts.getTimestamp());
                    std::string dummy_key = groupIdx == 0 ? "dummy_key_g1_" + std::to_string(i) : "dummy_key_g2_" + std::to_string(i);

                    queryReadSetMgr.AddToReadSet(dummy_key, ts);
                    //query_md->read_set[dummy_key] = ts; //query_md->ts;
                    //replaced with repeated field -> directly in result object.
                
                    // ReadMessage *read = query_md->queryResultReply->mutable_result()->mutable_query_read_set()->add_read_set();
                    // //ReadMessage *read = query_md->queryResult->mutable_query_read_set()->add_read_set();
                    // read->set_key(dummy_key);
                    // *read->mutable_readtime() = ts;
                }
                //Creating Dummy deps for testing 
            
                    //Write to Query Result; Release/Re-allocate temporarily if not sending;
                    //For caching:
                        // Cache the deps --> During CC: look through the data structure.
                    //For non-caching:
                        // Add the deps to SyncReply --> Let client choose whether to include them (only if proposed them in merge; marked as prep) --> During CC: Look through the included deps.

                //During execution only read prepared if depth allowed.
                //  i.e. if (params.maxDepDepth == -1 || DependencyDepth(txn) <= params.maxDepDepth)  (maxdepth = -1 means no limit)
                if (params.query_params.readPrepared && params.maxDepDepth > -2) {

                    //JUST FOR TESTING.
                    for(preparedMap::const_iterator i=prepared.begin(); i!=prepared.end(); ++i ) {
                        const std::string &tx_id = i->first;
                        const proto::Transaction *txn = i->second.second;

                        queryReadSetMgr.AddToDepSet(tx_id, txn->timestamp());

                        // proto::Dependency *add_dep = query_md->queryResultReply->mutable_result()->mutable_query_read_set()->add_deps();
                        // add_dep->set_involved_group(groupIdx);
                        // add_dep->mutable_write()->set_prepared_txn_digest(tx_id);
                        // Debug("Adding Dep: %s", BytesToHex(add_dep->write().prepared_txn_digest(), 16).c_str());
                        // //Note: Send merged TS.
                        // if(query_md->useOptimisticTxId){
                        //     //MergeTimestampId(txn->timestamp().timestamp(), txn->timestamp().id()
                        //     add_dep->mutable_write()->mutable_prepared_timestamp()->set_timestamp(txn->timestamp().timestamp());
                        //     add_dep->mutable_write()->mutable_prepared_timestamp()->set_id(txn->timestamp().id());
                        // }
                    }
                }
            }

            if(PRINT_READ_SET){
                Notice("Query[%lu:%lu] read set.", query_md->ts.getTimestamp(), query_md->ts.getID());
                for(auto &read : queryReadSetMgr.read_set->read_set()){
                   Notice("Read key %s with version [%lu:%lu]", read.key().c_str(), read.readtime().timestamp(), read.readtime().id());
                }
                for(auto &dep : queryReadSetMgr.read_set->deps()){
                    Notice("Dependency on Txn: %s", BytesToHex(dep.write().prepared_txn_digest(), 16).c_str());
                }
            }

            //Just for testing: Creating Dummy result 
            if(TEST_QUERY) return TEST_QUERY_f(query_md->query_seq_num);

            if(PRINT_RESULT_ROWS){
                query_result::QueryResult *q_result = new sql::QueryResultProtoWrapper(serialized_result);
                Debug("Result size: %d. Result rows affected: %d", q_result->size(), q_result->rows_affected());

                for(int i = 0; i < q_result->size(); ++i){
                    std::unique_ptr<query_result::Row> row = (*q_result)[i]; 
                    Debug("Checking row at index: %d", i);
                    // For col in col_updates update the columns specified by update_cols. Set value to update_values
                    for(int j=0; j<row->num_columns(); ++j){
                        const std::string &col = row->name(j);
                        std::unique_ptr<query_result::Field> field = (*row)[j];
                        const std::string &field_val = field->get();
                        Debug("  %s:  %s", col.c_str(), field_val.c_str());
                    }
                }
            }


    // FIXME: REMOVE//TEST DUMMY RESULT
    // sql::QueryResultProtoBuilder queryResultBuilder;
    // queryResultBuilder.add_column("key");
    // queryResultBuilder.add_column("value");

    // for(int i = 0; i < 2; ++i){          //What happens if I write less?      Next: Check cost of each scan..
    //     RowProto *row = queryResultBuilder.new_row();
    //     std::string dummy = std::to_string(i);
    //     queryResultBuilder.AddToRow(row, dummy); 
    //     queryResultBuilder.AddToRow(row, dummy);

    //     //TODO: Must write to "right" versions.
    //     //FIXME: If we add ReadSet, then must make keys random or else everything conflicts...
    //     //Note: No Read, Pred or Table Version
    //     //queryReadSetMgr. 
    //     //Having a result means that we write. But we are not incurring Peloton cost (finding right version, finding snapshot)
    // }
    // return queryResultBuilder.get_result()->SerializeAsString();

    // if(params.use_sharded_db){
        // Per-shard local execution point. Hit by BOTH the regular/eager path and the
        // retry/sync path (read_materialized=true). Logs the local read set + result.
        // LogShardedReadSetDebug(read_materialized ? "exec-query-local[SYNC]" : "exec-query-local[EAGER]",
        //         query_md,
        //         *queryReadSetMgr.read_set,
        //         "",
        //         false);
        // Warning("Local exec result for Query[%lu:%lu:%lu] (%s). result = \n %s",
        //         query_md->query_seq_num,
        //         query_md->client_id,
        //         query_md->retry_version,
        //         read_materialized ? "SYNC" : "EAGER",
        //         SummarizePayloadForWarning(serialized_result, 5, 12).c_str());
    // }

    return serialized_result;
}

//TODO: Measure Exec time. Measure Send time.
void Server::ExecQueryEagerly(queryMetaDataMap::accessor &q, QueryMetaData *query_md, const std::string &queryId){

    query_md->executed_query = true;
    if(!query_md->designated_for_reply) {
        Debug("Eagerly Execute Query[%lu:%lu:%lu].", query_md->client_id, query_md->query_seq_num, query_md->retry_version);
    }
    // just add the readset instead of clearing it...
    proto::ReadSet local_read_set;
    QueryReadSetMgr queryReadSetMgr(&local_read_set, groupIdx, query_md->useOptimisticTxId); 

    std::string result(ExecQuery(queryReadSetMgr, query_md, false, true)); //eager = true
    if(!query_md->designated_for_reply) {
        Debug("Got result for Query[%lu:%lu:%lu].", query_md->client_id, query_md->query_seq_num, query_md->retry_version);
    }

    if(TEST_QUERY) TEST_QUERY_f(result);
   

    query_md->has_result = true; 
    bool coordinator_fanout =
        query_md->primary_coordinator_group == static_cast<uint64_t>(groupIdx) &&
        query_md->fanout_started;
    if(coordinator_fanout && query_md->designated_for_reply) {
        // if this is coordinator and fanout is true, save local result?
        // should only run for picked local query...
        query_md->local_fragment_payloads[query_md->this_local_fragment] = result;
        query_md->pending_local_fragment_ids.erase(query_md->this_local_fragment); // could reuse has_result?
        // Dispatch new-style deferred fragments now that the local fragment result is available.
        if (!query_md->deferred_queries.empty()) {
            DispatchDeferredQueries(query_md, queryId);
        }
    }

    // If DispatchDeferredQueries resolved the query locally (empty join or all-local exec),
    // it clears fanout_started. In that case, the final result is already stored in
    // local_fragment_payloads[this_local_fragment]; use it rather than the partial fragment result.
    const bool fanout_resolved_locally = coordinator_fanout && !query_md->fanout_started;
    if (fanout_resolved_locally) {
        auto it = query_md->local_fragment_payloads.find(query_md->this_local_fragment);
        if (it != query_md->local_fragment_payloads.end()) {
            query_md->queryResultReply->mutable_result()->set_query_result(it->second);
        }
    } else {
        // add to readset only if fanout was not resolved locally in local dispatch
        query_md->queryResultReply->mutable_result()->set_query_result(result);
        AppendReadSet(query_md->queryResultReply->mutable_result()->mutable_query_read_set(), local_read_set);
    }

    SendQueryReply(query_md);

    uint64_t retry_version = query_md->retry_version;
    q.release();

      //After executing and caching read set -> Try to wake possibly subscribed transaction that has started to prepare, but was blocked waiting on it's cached read set.
    if(params.query_params.cacheReadSet) wakeSubscribedTx(queryId, retry_version); //TODO: Instead of passing it along, just store the queryId...
}


////////////////////////// SNAPSHOTTING /////////////////////////

void Server::FindSnapshot(QueryMetaData *query_md, proto::Query *query){

    // 1) Parse & Execute Query
    // SQL glue. How to execute from query plan object.
    /////////////////////////////////////////////////////////////
    //                                                         //
    //                                                         //
    //                                                         //
    //
    //              EXEC BLACKBOX -- TBD
    table_store->FindSnapshot(query_md->query_cmd, query_md->ts, query_md->snapshot_mgr, params.query_params.snapshotPrepared_k);
    //                                                         //
    //                                                         //
    //                                                         //
    //                                                         //
    /////////////////////////////////////////////////////////////

    // 2) Execute all Scans in query --> find txnSet (for each key, last few tx)  --   //TODO: Make sure you don't just report the latest tx for a given key, but a couple latest versions (sync merge might lose the latest)
    
    // Generate Snapshot:Create list of all txn-ids necessary for state
            // if txn exists locally as committed and prepared, only include as committed
            // Use optimistic Tx-ids (= timestamp) if param set

      //How to find txnSet efficiently for key WITH RESPECT to Timestamp. Is scanning the only option?
    //Could already store a whole tx map for each key: map<key, deque<TxnIds>> --? replace tx_ids evertime a newer one comes along (pop front, push_back). 
    // Problem: May come in any TS order. AND: Query with TS only cares about TxId < TS


    //FindSnapshot(local_ss, query_cmd); //TODO: Function that calls blackbox exec and sets snapshot.

    //FIXME: TOY TX PROOF IN COMMITTED
    if(TEST_SNAPSHOT) TEST_SNAPSHOT_f(query, query_md);
}

//const std::string *queryId, 
bool Server::CheckPresence(const std::string &tx_id, const std::string &query_retry_id, QueryMetaData *query_md, 
        std::map<uint64_t, proto::RequestMissingTxns> &replica_requests, const pequinstore::proto::ReplicaList &replica_list, 
        std::unordered_map<std::string, uint64_t> &missing_txns)
{
   
    const proto::Transaction *txn = nullptr;

     //i) Check whether replica has the txn.: If not ongoing, and not commit/abort --> then we have not received it yet. (Follows from commit/aborted being updated before erasing from ongoing)
    //CheckPresence(tx_id, merged_ss, queryId);
    ongoingMap::const_accessor o;
    //bool has_txn_locally = ongoing.find(o, tx_id)? true : (committed.find(tx_id) != committed.end() || aborted.find(tx_id) != aborted.end());


    bool is_ongoing = ongoing.find(o, tx_id);
    bool is_final = false;
   
    if (committed.find(tx_id) != committed.end()) is_final = true;
    else if (aborted.find(tx_id) != aborted.end()){  //If Query not ongoing/committed --> Fail Query early if aborted. 
        is_final = true;
        //Remove from snapshot.
        query_md->merged_ss_msg->mutable_merged_txns()->erase(tx_id); //Note: Don't need to erase in new model -> simply won't be materialized! 
        //However, it is still useful: A Tx could've been prepared (hence materialized), but also aborted (but not yet purged). Removing from snapshot allows us to ignore.

        // Note: CURRENTLY NOT USING FAILQuery here: An aborted tx in the snapshot might not be on the execution frontier... -> Fail only during exec. Just proceed here (mark tx as "has_locally")
        // FailQuery(query_md);   // PLUS: May actually WANT to not read from the aborted tx.
        // delete merged_ss;
        // return;
    }

    bool has_txn_locally = is_ongoing || is_final;

    bool preparing = is_ongoing && !is_final;   //Note: If ~has_txn_locally => preparing is false.
    if(preparing) txn = o->second.txn;
    o.release();

    Debug("Checked presence for txn[%s]. Present? %d. Is final? %d. Is ongoing? %d. Is preparing? %d", BytesToHex(tx_id, 16).c_str(), has_txn_locally, is_final, is_ongoing, preparing);
    // bool has_txn_locally = ongoing.find(o, tx_id);
    // ///o.release();
    // if(!has_txn_locally){
    //     if (committed.find(tx_id) != committed.end()) has_txn_locally = true;
    //     else if (aborted.find(tx_id) != aborted.end()){  //If Query not ongoing/committed --> Fail Query early if aborted. 
    //         has_txn_locally = true;
    //         //Remove from snapshot.
    //         merged_ss->mutable_merged_txns()->erase(tx_id); //TODO: Don't need to erase in new model -> simply won't be materialized! 

    //         // Note: CURRENTLY NOT USING FAILQuery here: An aborted tx in the snapshot might not be on the execution frontier... -> Fail only during exec. Just proceed here (mark tx as "has_locally")
    //         // FailQuery(query_md);   // PLUS: May actually WANT to not read from the aborted tx.
    //         // delete merged_ss;
    //         // return;
    //     }
    // }
    // o.release(); 

    //BEGIN SIMULATE INCONSISTENCY
   //If we simulate inconsistency: If it is a txn that "should be dropped" then request sync up to once. Note: It can happen that we already prepared Tx. If so, this is an unecessary sync.
   //However: If it is prepared even though it was a drop candidate, then sync mustve already happened once! (or fallback)
   //Why don't we simply remove/not put in ongoing? => Then it wouldn't be present for p2 or wb
    if(simulate_inconsistency){
        if(has_txn_locally && preparing){

            //Check if this replica is target for simulated drop. If so, force_simulated sync once.!
            uint64_t target_replica = txn->client_id() % config.n; //find "lead replica"
            bool drop_at_this_replica = false;
            for(int i = 0; i < 2; ++i){ //Drop at 2 replicas.
                if((target_replica + i) % config.n == idx) drop_at_this_replica = true;
            }
            Debug("Txn[%s]. Target replica: %d. Drop on this replica[%d]? %d", BytesToHex(tx_id, 16).c_str(), target_replica, idx, drop_at_this_replica);

            if(drop_at_this_replica){
                auto [_, first] = force_simul_sync.insert(tx_id);
                if(first){ //only drop initial. Allow via sync or fallback
                    preparedMap::const_accessor a;
                    bool is_prepared = prepared.find(a, tx_id);
                    a.release();
                    if(!is_prepared){ //If Txn is Prepared (i.e. it must've already been synced on since it was a drop candidate. )
                        Debug("Force simul sync of Txn[%s]", BytesToHex(tx_id, 16).c_str());
                        has_txn_locally = false;
                    }
                    else{
                        Debug("Txn[%s] is already prepared. Won't sync.", BytesToHex(tx_id, 16).c_str());
                    }
                }
            }
        }
    }
    //END





     //1) If we have never seen the Txn, we must request it
     if(TEST_SYNC || !has_txn_locally){                                      //TODO: TEST_SYNC will trigger message sync, but won't cause Query to wait for it. 
        Debug("Query: [%lu:%lu:%lu] requests Tx_id %s", query_md->query_seq_num, query_md->client_id, query_md->retry_version, BytesToHex(tx_id, 16).c_str());
        RequestMissing(replica_list, replica_requests, tx_id);
    }

    //2) regardless of whether we've seen the Txn: wait for it to be applied (if it is not already applied or aborted)
         
         //TODO: if we don't sync on a TX that has already TryPrepared (or is in the process of doing so): need to make so that it force materializes too
         // only check for the Txns that are ongoing, but not committed/aborted
         //  If BufferP1 result exists => call ForceMaterialize
         // If it doesn't => register in BufferP1 to call ForceMaterialize       ~~~TODO: Move ForceMaterialize into HandlePhase1CB (currently in TryPrepare)~~~

    bool ready = WaitForMaterialization(tx_id, query_retry_id, missing_txns);

    Debug("Check materialization of txn: %s. Is mat? %d", BytesToHex(tx_id, 16).c_str(), ready);
    if(!ready && (preparing || TEST_MATERIALIZE_FORCE)){
        //if Tx not yet materialized (ready) but it is in process of preparing => Register Force Materialization (i.e. force apply TableWrite in case Prepare turns out to be Abstain)

        if(TEST_MATERIALIZE_FORCE) TEST_MATERIALIZE_FORCE_f(txn, tx_id);
     
       Debug("Txn part of snapshot is locally present, but not materialized (might be abstain, or still in process of preparing). Register force mat[%s]!", BytesToHex(tx_id, 16).c_str());
        RegisterForceMaterialization(tx_id, txn); 
    }

   
    return ready;
}

bool Server::CheckPresence(const uint64_t &ts_id, const std::string &query_retry_id, QueryMetaData *query_md, 
        std::map<uint64_t, proto::RequestMissingTxns> &replica_requests, const pequinstore::proto::ReplicaList &replica_list, 
        std::unordered_map<std::string, uint64_t> &missing_txns, std::unordered_map<uint64_t, uint64_t> &missing_ts)
{

    //TODO: Update ts_to_tx at more places. Whenever we see the TX for the first time.
    //Eg. in HandlePhase2, and HandleWriteback. (Also in FB)

    //transform ts_id to txnDigest if using optimistc ids.. // Check local mapping from Timestamp to TxnDigest 
    ts_to_txMap::const_accessor t;
    bool has_txn_locally = ts_to_tx.find(t, ts_id);//.. find in map. If yes, add tx_id to merged_txns. If no, try to sync on TS.
    if(has_txn_locally){
        //Add Txn to snapshot if present (and not aborted)
        const std::string &tx_id = t->second;
        if(aborted.find(tx_id) == aborted.end()) (*query_md->merged_ss_msg->mutable_merged_txns())[tx_id]; //(Just add with default constructor --> empty ReplicaList)
        //query_md->merged_ss.insert(t->second); //store snapshot locally.  
        t.release();

        Debug("TX translation exists: TS[%lu] -> TX[%s]", ts_id, BytesToHex(tx_id, 16).c_str());
        return CheckPresence(tx_id, query_retry_id, query_md, replica_requests, replica_list, missing_txns);
    }

    else{
        Debug("TX translation does not exist: TS[%lu] WAITING for TX", ts_id);
        UW_ASSERT(query_md);
        Debug("Query: [%lu:%lu:%lu] requests Ts_id %lu", query_md->query_seq_num, query_md->client_id, query_md->retry_version, ts_id);
        RequestMissing( replica_list, replica_requests, ts_id);
        
        WaitForTX(ts_id,  query_retry_id, missing_ts);

        return false;

         //TS based Sync/Materialize procedure: 
        // 0) If TS to TX translation exists locally => Use TX based materialization orchestration (CheckPresence)
        // => Otherwise: 
        // 1) Request Synchronization & Add to TX to WaitingTS 
        // 2) Upon registering TX (TryPrepare, Commit, Abort) => Call CheckWaitingQueriesTS    
                        //Note: For prepare: called after TX is added to ongoing (i.e. we won't sync again) -- Notably, this is before TableWrites may or may not be applied. (Could also do it inside AddOngoing)
                        //For commit/abort: called after TableWrites and materialized maps have been written
                                                                        
        // 3) For all queries waiting on the TS:
                // add Tx to snapshot if it is prep/commit; don't add/erase if it is abort
                // Call TX-based materialization: Check Presence  (Note: locality checks will pass (no re-sync); but we will check WaitingForMaterialization, which might be triggered if the Tx prepares abstain)
                    //Note: Realistically, if Tx translation does not exist => we learn of TX via sync. But if we receive it in parallel we'd need a way to register the TS to forceMaterialize.
                    //Unfortunately, we cannot use the RegisterForceMaterialization interface for TS (it would require to add yet another BufferP1 like structure indexed by TS. 
                        //The TS to TX based wakeup translation resolves this issue, and allows us to omit any additional maps indexed by TS (e.g. materializedTS is not necessary)
                // If all TS/TX are done (all materialized) => Call SyncCallback directly.
    }
}

void Server::RequestMissing(const proto::ReplicaList &replica_list, std::map<uint64_t, proto::RequestMissingTxns> &replica_requests, const std::string &tx_id){
   
     Debug("Request missing TX[%s]", BytesToHex(tx_id, 16).c_str());
    uint64_t count = 0;
    for(auto const &replica_id: replica_list.replicas()){ 
        Debug("    Request missing Txn[%s] from replica id[%d]", BytesToHex(tx_id, 16).c_str(), replica_id);
        if(count > config.f +1) return; //only send to f+1 --> an honest client will never include more than f+1 replicas to request from. --> can ignore byz request.
        
        
        uint64_t replica_idx = replica_id % config.n;  //since  id = local-groupIdx * config.n + idx
        if(replica_idx != idx){
            proto::RequestMissingTxns &req_txn = replica_requests[replica_idx];

            req_txn.add_missing_txn(tx_id);
            req_txn.set_replica_idx(idx);
            // std::string *next_txn = replica_requests[replica_idx].add_missing_txn();
            // *next_txn = tx_id;
            // replica_requests[replica_idx].set_replica_idx(idx);
        }
        else {
            Panic("Should not be trying to request missing from a TX whose snapshot claims Replica was part. This is a byz behavior that should not trigger in tests. Replica id: %d is missing Tx: %s", 
                    idx, BytesToHex(tx_id, 16).c_str());
        }
        count++;
    }
}

void Server::RequestMissing(const proto::ReplicaList &replica_list, std::map<uint64_t, proto::RequestMissingTxns> &replica_requests, const uint64_t &ts_id) {

    Debug("Request missing TS[%lu]", ts_id);
    uint64_t count = 0;
    for(auto const &replica_id: replica_list.replicas()){ 
        Debug("    Request missing TS[%lu] from replica %d", ts_id, replica_id);
        if(count > config.f +1){
            Panic("Replica requesting missing from more than f+1");
            return; //only send to f+1 --> an honest client will never include more than f+1 replicas to request from. --> can ignore byz request.
        } 
        
        uint64_t replica_idx = replica_id % config.n;  //since  id = local-groupIdx * config.n + idx
        if(replica_idx != idx){
            proto::RequestMissingTxns &req_txn = replica_requests[replica_idx];
            req_txn.add_missing_txn_ts(ts_id);
            req_txn.set_replica_idx(idx);
        }
        else if(!TEST_MATERIALIZE_TS) {
            Panic("Should not be trying to request missing from a TS_ID whose snapshot claims Replica was part. This is a byz behavior that should not trigger in tests.Replica id: %d is missing Ts: %lu", 
                    idx, ts_id);
            //Unless we maybe aborted in the meantime?
        }
        count++;
    }
}

///////////////// SNAPSHOT MATERIALIZATION

//TODO: is it possible, through some weird interleaving to forceMaterialize after it was already WAIT, but turned into ABSTAIN?
      //Yes, if we call RegisterForceMat after it woke. : TODO: Could add a flag: wasMaterialized (which is true if it was WAIT at SOME point)

      //NO:~  Wouldn't call RegisterMaterialize to begin with!!!! Since already materialized in map.  TODO: Think through interleaving carefully, probably fine either way.
      //  bool hasMaterialized; //already Mat once, don't need to re-force. E.g. if it was WAIT at some point, but then turned into abstain.
      //    c->second.hasMaterialized = true; //TODO: Do not need this. Wouldn't call RegisterMaterialize to begin with!!!!
bool Server::RegisterForceMaterialization(const std::string &txnDigest, const proto::Transaction *txn){
 //Note: This is called if a Tx is ongoing but not committed/aborted & it is not yet materialized. (ongoing indicates that it has or will TryPrepare)

  Debug("Register ForceMaterialize Txn[%s]!", BytesToHex(txnDigest, 16).c_str());

  p1MetaDataMap::accessor c;
  p1MetaData.insert(c, txnDigest); 
  if(c->second.hasP1 && !c->second.alreadyForceMaterialized){  //if already has a p1 result => ForceMat
    c->second.alreadyForceMaterialized = true; //avoid forceMat twice.
    Debug("Txn[%s] hasP1 result. Attempting force materialization.", BytesToHex(txnDigest, 16).c_str());
    ForceMaterialization(c->second.result, txnDigest, txn); //Note: This only force materializes if the result is abstain (i.e. if it's not materialized yet)
    return false;
  }
  else{  //if not ==> register.
    Debug("Txn[%s] does not have P1 result. Registering force materialization.", BytesToHex(txnDigest, 16).c_str());
    c->second.forceMaterialize = true;
    return true;
  }
  c.release();
 
}


void Server::ForceMaterialization(const proto::ConcurrencyControl::Result &result, const std::string &txnDigest, const proto::Transaction *txn){
    // this is called when "normal" preparing votes to Abstain

    //Only Materialize if not already. 
    if(result == proto::ConcurrencyControl::COMMIT || result == proto::ConcurrencyControl::WAIT){
        Debug("Txn[%s] is already applied via Prepare (Commit/Wait. Res: %d). No need to forcefully materialize", BytesToHex(txnDigest, 16).c_str(), result);
        //Note: In this case, Tx did Prepare, and thus add to materialize
        return; 
    }

    if(result == proto::ConcurrencyControl::ABORT || result == proto::ConcurrencyControl::IGNORE){
        Debug("Txn[%s] is Aborted/Ignored (%d). No point in force materializing", BytesToHex(txnDigest, 16).c_str(), result);
         //Note: In this case, Tx did call Abort, and thus add to materialize   (IGNORE is an exception -- this is an illegal cornercase)
        return; 
    }

    //Materialize only if result is ABSTAIN:
    Debug("Result is Abstain. Forcefully Materialize Txn[%s]!", BytesToHex(txnDigest, 16).c_str());
  
    ApplyTableWrites(*txn, Timestamp(txn->timestamp()), txnDigest, nullptr, false, true); //forceMaterialize = true
    
}


//Note: for Multi-shard TXs only want to write the rows that are relevant to the shard managed by this replica. The ownership logic happens inside the sql_interpreter GenerateWriteSatement logic.
std::vector<std::string> Server::ApplyTableWrites(const proto::Transaction &txn, const Timestamp &ts,
                const std::string &txn_digest, const proto::CommittedProof *commit_proof, bool commit_or_prepare, bool forceMaterialize){

    RegisterTxTS(txn_digest, &txn); //Guarantee that translation exists

    Debug("Apply all TableWrites for Txn[%s]. TS[%lu:%lu]. ForceMat? %d", BytesToHex(txn_digest, 16).c_str(), ts.getTimestamp(), ts.getID(), forceMaterialize);

    std::vector<std::string> locally_relevant_tables; //contains the set of tables for which the TXN contained updates that were relevant to the local shard. 
                                                      //E.g. if this shard only holds warehouse w_id=1, but the write was to w_id=2, then we won't record an updated TableVersion.

    //TODO: Parallelize application of each table's writes. Note: This requires multi-threading + callback to ensure synchronous join
        //Not urgent: Realistically most transactions do not touch that many tables...
    for (const auto &[table_name, table_write] : txn.table_writes()){
        bool this_shard_has_writes = table_store->ApplyTableWrite(table_name, table_write, ts, txn_digest, commit_proof, commit_or_prepare, forceMaterialize); 
        if(this_shard_has_writes) locally_relevant_tables.push_back(EncodeTable(table_name));
    }

    materializedMap::accessor mat;
    materialized.insert(mat, txn_digest);
    mat.release();

    Debug("Materialized Txn[%s]. TS[%lu:%lu]. CheckWaitingQueries", BytesToHex(txn_digest, 16).c_str(), ts.getTimestamp(), ts.getID());

    //Wake any queries waiting for materialization of Txn:
    CheckWaitingQueries(txn_digest, ts.getTimestamp(), ts.getID());  

    return locally_relevant_tables;
}

//DEPRECATED:
// void Server::ApplyTableWrites(const std::string &table_name, const TableWrite &table_write, const Timestamp &ts,
//                 const std::string &txn_digest, const proto::CommittedProof *commit_proof, bool commit_or_prepare, bool forceMaterialize){

//     materializedMap::accessor mat;
//     //materializedTSMap::accessor apt;

//     materialized.insert(mat, txn_digest);
//     //materialized.insert(apt, MergeTimestampId(ts.getTimestamp(), ts.getID()));  //TODO FIXME: Reduce redundancy of computing optimistic TXid..  (It is re-computed inside CheckWaitingQueries)
    
//     //Note: Must allow duplicate application in order to upgrade from mat to prepared, or from mat/prep to commit
//             //Why was it there to begin with? To avoid 
//     // if(!materialized.insert(ap, txn_digest)) return; //Already applied  
//     // if(!materialized.insert(apt, MergeTimestampId(ts.getTimestamp(), ts.getID()))) return; //Already applied  
   

//     table_store->ApplyTableWrite(table_name, table_write, ts, txn_digest, commit_proof, commit_or_prepare, forceMaterialize); //FIXME: Loop here!!!! not outside.

//     //Wake any queries waiting for full materialization:
//     CheckWaitingQueries(txn_digest, ts.getTimestamp(), ts.getID());   //TODO: Inside or outside mat lock?

//     //apt.release();
//     mat.release();
// }


bool Server::WaitForMaterialization(const std::string &tx_id, const std::string &query_retry_id, std::unordered_map<std::string, uint64_t> &missing_txns){
      //Note: Sync was requested on all TXs that aren't locally ongoing (i.e. haven't been received yet). But just because they are ongoing, doesn't mean they already were materialized (applied/aborted)

    //TODO: if locally abstained, force materialize now.

    materializedMap::accessor mat;
    bool not_yet_materialized = materialized.insert(mat, tx_id);
    if(not_yet_materialized){
    //if(!materialized.find(ap, tx_id)){  //FIXME: If it doesnt exist, this does not take a lock. Is this threadsafe w.r.t to concurrent Write?
                                            //Tsafe yes, since no read is happening; but not atomic, since we want to do more. ==> FIXME: replace with insert + erase combination.

        Debug("Txn[%s] is not yet materialized. Add query_retry_version[%s] to Queries waiting for Txn", BytesToHex(tx_id, 16).c_str(), BytesToHex(query_retry_id, 16).c_str());
        waitingQueryMap::accessor w;
        waitingQueries.insert(w, tx_id);
        bool already_requested = !w->second.empty(); //TODO: if there is already a waiting query, don't need to request the txn again. Problem: Could have been requested by a byz client that gave wrong replica_ids...
        //w->second.insert(*queryId);
        w->second.insert(query_retry_id); //i.e. add to missing txns.
        w.release();

        missing_txns[tx_id];

        materialized.erase(mat); //just undo the insert (semantically it was meant to be a read)

        return false;
    }

    mat.release();

    Debug("Txn[%s] is already materialized.", BytesToHex(tx_id, 16).c_str());
    return true; //return true if Ready (i.e. not waiting)
}

//DEPRECATED
bool Server::WaitForMaterialization(const uint64_t &ts_id, const std::string &query_retry_id, std::unordered_map<uint64_t, uint64_t> &missing_ts){

    materializedTSMap::accessor apt;
    bool not_yet_materialized = materializedTS.insert(apt, ts_id);  //FIXME: PROBLEM, Cannot look up by Tx_id...
    if(not_yet_materialized){
    //if(!materialized.find(ap, tx_id)){  //FIXME: If it doesnt exist, this does not take a lock. Is this threadsafe w.r.t to concurrent Write?
                                            //Tsafe yes, since no read is happening; but not atomic, since we want to do more. ==> FIXME: replace with insert + erase combination.
        waitingQueryTSMap::accessor w;
        waitingQueriesTS.insert(w, ts_id);
        bool already_requested = !w->second.empty(); //TODO: if there is already a waiting query, don't need to request the txn again. Problem: Could have been requested by a byz client that gave wrong replica_ids...
        //w->second.insert(*queryId);
        w->second.insert(query_retry_id);
        w.release();

        missing_ts[ts_id];

        materializedTS.erase(apt); //just undo the insert (semantically it was meant to be a read)

        return false;
    }

    apt.release();

    return true; //return true if Ready (i.e. not waiting)
}



void Server::WaitForTX(const uint64_t &ts_id, const std::string &query_retry_id, std::unordered_map<uint64_t, uint64_t> &missing_ts){
    //wait for Tx to arrive. Upon Tx arriving (TryPrepare, Commit, Abort) wake up and CheckPresence

    Debug("TS[%lu] not local. Add query_retry_version[%s] to Queries waiting for TS", ts_id, BytesToHex(query_retry_id, 16).c_str());
    waitingQueryTSMap::accessor w;
    waitingQueriesTS.insert(w, ts_id);
    bool already_requested = !w->second.empty(); //TODO: if there is already a waiting query, don't need to request the txn again. Problem: Could have been requested by a byz client that gave wrong replica_ids...
    //w->second.insert(*queryId);
    w->second.insert(query_retry_id);
    w.release();

    missing_ts[ts_id];

}


//Note: Call this only from Network or from MainThread (can do so before calling DoOCC)
void Server::CheckWaitingQueries(const std::string &txnDigest, const uint64_t &ts, const uint64_t ts_id, bool is_abort, bool non_blocking, int tx_ts_mode){ 
    //Non_blocking makes it so that the request is schedules asynchronously, i.e. does not block calling function
    //tx_ts_mode: 0 = wake both TX and TS (called from ), 1 = wake only TS, 2 = wake only TX. 

  Debug("Check whether any queries are waiting on txn %s", BytesToHex(txnDigest, 16).c_str());
  if(params.query_params.optimisticTxID && tx_ts_mode < 2){ //Wake both Queries that use normal tx-ids (e.g. retries) and queries that use optimistic Id's
    uint64_t txnTS(MergeTimestampId(ts, ts_id));
    //Wake waiting queries.
    if(params.mainThreadDispatching && (params.query_params.parallel_queries || non_blocking)){   //if mainThreadDispatching = true then dispatchMessageReceive = false
        //Dispatch job to worker thread (since it may wake and excute sync)
        auto f = [this, txnTS, txnDigest, is_abort, tx_ts_mode]() mutable {
            Debug("Dispatch UpdateWaitingQueries(%s) to a worker thread.", BytesToHex(txnDigest, 16).c_str());
            if(tx_ts_mode != 1) UpdateWaitingQueries(txnDigest, is_abort);
            if(tx_ts_mode != 2) UpdateWaitingQueriesTS(txnTS, txnDigest, is_abort);
            return (void*) true;
        };
        if(params.query_params.parallel_queries) transport->DispatchTP_noCB(std::move(f));
        else if(non_blocking) transport->DispatchTP_main(std::move(f));
    }
    else{
        Debug("Calling UpdateWaitingQueries(%s) on same thread.", BytesToHex(txnDigest, 16).c_str());
        if(tx_ts_mode != 1) UpdateWaitingQueries(txnDigest, is_abort);
        if(tx_ts_mode != 2) UpdateWaitingQueriesTS(txnTS, txnDigest, is_abort);
    }
  }
  else{ //Running only with real TX-ids
    //Wake waiting queries.
    if(params.mainThreadDispatching && (params.query_params.parallel_queries || non_blocking)){   //if mainThreadDispatching = true then dispatchMessageReceive = false
        //Dispatch job to worker thread (since it may wake and excute sync)
        auto f = [this, txnDigest, is_abort]() mutable {
            Debug("Dispatch UpdateWaitingQueries(%s) to a worker thread.", BytesToHex(txnDigest, 16).c_str());
            UpdateWaitingQueries(txnDigest, is_abort);
            return (void*) true;
        };
        if(params.query_params.parallel_queries) transport->DispatchTP_noCB(std::move(f));
        else if(non_blocking) transport->DispatchTP_main(std::move(f));
    }
    else{
        UpdateWaitingQueries(txnDigest, is_abort);
    }
  }
  

    //TODO: Alternatively: Could call this in DoOCCCheck -- but then need to account for the fact that it might be called from a worker thread (only on normal case, not fallback)

  // if(!params.mainThreadDispatching || (params.parallel_CCC && params.query_params.parallel_queries)){  //IF already on worker, stay
  //     UpdateWaitingQueries(txnDigest);
  // }
  // else if(!params.parallel_CCC && params.query_params.parallel_queries){
  //   //Dispatch job to worker thread (since it may wake and excute sync)
  //     auto f = [this, txnDigest]() mutable {
  //       Debug("Dispatch UpdateWaitingQueries(%s) to a worker thread.", BytesToHex(txnDigest, 16).c_str());
  //       UpdateWaitingQueries(txnDigest);
  //       return (void*) true;
  //     };
  //     transport->DispatchTP_noCB(std::move(f));
  // }
  // else if(params.parallel_CCC && !params.query_params.parallel_queries){
  //     auto f = [this, txnDigest]() mutable {
  //       Debug("Dispatch UpdateWaitingQueries(%s) to a worker thread.", BytesToHex(txnDigest, 16).c_str());
  //       UpdateWaitingQueries(txnDigest);
  //       return (void*) true;
  //     };
  //     transport->DispatchTP_main(std::move(f));
  // }
}
            //TODO: Add ABORT/Delete option.

// void Server::UpdateWaitingQueries(const std::string &txnDigest, bool is_abort){
//     //when receiving a requested sync msg, use it to update waiting data structures for all potentially ongoing queries.
//     //waiting queries are registered in map from txn-id to query id:

//      Debug("Checking whether can wake all queries waiting on txn_id %s", BytesToHex(txnDigest, 16).c_str());
//      //Notes on Concurrency liveness:
//         //HandleSync will first lock q (queryMetaData) and then try to lock w (waitingQueries) in an effort to register a waitingQuery
//         //UpdateWaitingQueries will first lock w (waitingQueries) and then try to lock q (queryMetaData) to wake waitingQueries
//         //This does not cause a lock order inversion, because UpdateWaitingQueries only attempts to lock q if waitingQueries contains a registered transaction; which is only possible if HandleSync released both q and w
//         //Note that it is guaranteed for a waitingQuery to wake up, because whenever HandleSync registers a waitingQuery, it also sends out a new RequestTx message. Upon receiving a reply, UpdateWaitingQueries will be called.
//             //This is because a waiting query is registered and RequestTX is sent out even if the tx is locally committed after checking for missing, but before registering.
//        //Cornercase: If HandleSync is called twice, and tries to lock w for a tx that already waits on q, then it can deadlock. 
//             //However, this should never happen, as consecutive Sync's Clear the meta data inside missing_txns

//         //Example: Same Query syncs twice. First SS contains tx A, second snapshot also contains A.
//         // Handle Sync locks q, then w to add A->query
//         // UpdateWaiting locks w, then tries to lock query.
//         // Concurrently, second Sync locks q, then tries to re-set w ==> deadlock.
//         //Solutions: a) Separate syncs need to have different q...  => want meta data to still be in the same q. Store <query_verion, missing_txn> in separate map. Hold q while adding to this map (and remove)
//                                                                                                                                                                     //This ensures only one entry per query exists.
//                                                                                                                                                                 // key = hash(query_id, retry_version)
//                                                                                                                                                                 //Then take lock qw which is unique.
//         //           b) If sync fails, remove from waiting -> same deadlock problem. Must remove while not holding q, 
//         //           c) for second sync, remember the previously waiting; don't add again. Requires storing all previous versions
   

//      //1) find queries that were waiting on this txn-id
//     waitingQueryMap::accessor w;
//     bool hasWaiting = waitingQueries.find(w, txnDigest);
//     if(hasWaiting){
//         for(const std::string &waiting_query : w->second){

//             //2) update their missing data structures
//             queryMetaDataMap::accessor q;
//             bool queryActive = queryMetaData.find(q, waiting_query);
//             if(queryActive){
//                 QueryMetaData *query_md = q->second;
//                 bool was_present = query_md->missing_txn.erase(txnDigest);
//                  //Cornercase: What if we clear missing queries (ro Retry Sync) and then UpdateWaiting triggers. ==> was_present should be false => won't call Update

//                  Debug("Query[%lu:%lu] is still waiting on (%d) transactions", query_md->query_seq_num, query_md->client_id, query_md->missing_txn.size());

//                 //3) if missing data structure is empty for any query: Start Callback.
//                 if(was_present && query_md->is_waiting && query_md->missing_txn.empty()){ 
//                     //Note: was_present -> only call this the first time missing_txn goes empty: present captures the fact that map was non-empty before erase.
//                     //Note: is_waiting -> make sure query is waiting. E.g. missing_txn could be empty because we re-tried the query and now are not missing any. In this case is_waiting will be set to false. -> no need to call callback
//                     HandleSyncCallback(query_md, waiting_query); //TODO: Should this be dispatched again? So that multiple waiting queries don't execute sequentially?
//                 }
//             }
//             q.release();
//             //w->second.erase(waiting_query); //FIXME: Delete safely while iterating... ==> Just erase all after
//         }
//         //4) remove key from waiting data structure if no more queries waiting on it to avoid key set growing infinitely...
//         waitingQueries.erase(w);
//     }
//     w.release();
// }


void Server::UpdateWaitingQueries(const std::string &txnDigest, bool is_abort){
    //when receiving a requested sync msg, use it to update waiting data structures for all potentially ongoing queries.
    //waiting queries are registered in map from txn-id to query id:

     Debug("Checking whether can wake all queries waiting on txn_id %s", BytesToHex(txnDigest, 16).c_str());
  //Notes on Concurrency liveness:
    //ProcessSync will first lock q (queryMetaData), then qm (queryMissingTxns) and then try to lock w (waitingQueries) in an effort to register a waitingQuery
    //UpdateWaitingQueries will first lock w (waitingQueries) and then try to lock qm (queryMissingTxns) to wake waitingQueries. It wakes queries by locking q (queryMetaData) only after releasing both.
    //This does not cause a lock order inversion, because UpdateWaitingQueries only attempts to lock qm if waitingQueries contains a registered transaction; 
                                                                                                //which is only possible if ProcessSync released both qm and w
    //Note that it is guaranteed for a waitingQuery to wake up, because whenever ProcessSync registers a waitingQuery, it also sends out a new RequestTx message. 
        //Upon receiving a reply, UpdateWaitingQueries will be called.
        //This is because a waiting query is registered and RequestTX is sent out even if the tx is locally committed after checking for missing, but before registering.
    //Cornercase: If HandleSync is called twice, and tries to lock w for a tx that already waits on qm, then it can deadlock. 
        //However, this should never happen, as Process Sync should only be called exactly once per retry_version.

     //Note also, that consecutive Sync's Clear the meta data of previous retry_versions, thus deleting queryMissingTxns ==> this avoids waking queries on old retry versions. 
     //Note: Not strictly necessary -> Could remove ClearMetaData ==> the version to wake will not be valid, and thus no wake happens.

     
    std::map<std::string, uint64_t> queries_to_wake;
    std::map<std::string, uint64_t> queries_to_rm_txn; //All queries (besides the ones we wake anyways) from whose snapshot we want to remove the txn. Note: This is just an optimization to not loop twice

     //1) find queries that were waiting on this txn-id
    waitingQueryMap::accessor w;
    bool hasWaiting = waitingQueries.find(w, txnDigest);
    if(hasWaiting){
         Debug("%d Queries are waiting on txn_id %s", w->second.size(), BytesToHex(txnDigest, 16).c_str());
        for(const std::string &waiting_query : w->second){

             //2) update their missing data structures
            // Lookup queryMissingTxns ... => mark map of "waking query + retry_version" ==> after releasing w try to lock them all.
            queryMissingTxnsMap::accessor qm;
            if(!queryMissingTxns.find(qm, waiting_query)) continue; //releases qm implicitly (or rather: qm is not actually held)

            MissingTxns &missingTxns = qm->second;

            bool was_present = missingTxns.missing_txns.erase(txnDigest); 
            //Cornercase: What if we clear missing queries (ro Retry Sync) and then UpdateWaiting triggers. ==> was_present should be false => won't call Update
           
            Debug("QueryId[%s] is still waiting on (%d) transactions and (%d) TS", BytesToHex(missingTxns.query_id, 16).c_str(), missingTxns.missing_txns.size(), missingTxns.missing_ts.size());
            if(was_present && missingTxns.missing_txns.empty() && missingTxns.missing_ts.empty()){  //don't wake up unless there is NO missing TX OR TS
                   //Note: was_present -> only call this the first time missing_txn goes empty: present captures the fact that map was non-empty before erase.
                Debug("Ready to wake QueryId[%s]!",  BytesToHex(missingTxns.query_id, 16).c_str());
                queries_to_wake[missingTxns.query_id] = missingTxns.retry_version;
            }
            else if(is_abort) queries_to_rm_txn[missingTxns.query_id] = missingTxns.retry_version;
            qm.release();
        }
        //3) remove key from waiting data structure if no more queries waiting on it to avoid key set growing infinitely...
        waitingQueries.erase(w);
    }
    else{
        Debug("No Queries are waiting on txn_id %s ", BytesToHex(txnDigest, 16).c_str());
        return;
    }
    w.release();

   

    //6 For all other queries that are still waiting, but not ready to wake: Erase txn from snapshot if abort
    for(auto &[queryId, retry_version]: queries_to_rm_txn){
        queryMetaDataMap::accessor q;
        bool queryActive = queryMetaData.find(q, queryId);
        if(queryActive){
            QueryMetaData *query_md = q->second;

            if(query_md->is_waiting && query_md->retry_version == retry_version){ 
                //6) Erase txn from snapshot if abort.
                Debug("Remove TX[%s] from merged_ss of Query[%lu:%lu:%lu]", BytesToHex(txnDigest, 16).c_str(), query_md->client_id, query_md->query_seq_num, query_md->retry_version);
                query_md->merged_ss_msg->mutable_merged_txns()->erase(txnDigest); 
            }
        }
        q.release();
    }

     //4) Try to wake all ready queries.
    for(auto &[queryId, retry_version]: queries_to_wake){
        queryMetaDataMap::accessor q;
        bool queryActive = queryMetaData.find(q, queryId);
        if(queryActive){
                QueryMetaData *query_md = q->second;
               
                //5) if query is waiting and retry_version is still current: Start Callback.
                Debug("Stored Query: %s has retry version %lu, and is %s waiting", BytesToHex(queryId, 16).c_str(), query_md->retry_version, query_md->is_waiting ? "" : "not");
                if(query_md->is_waiting && query_md->retry_version == retry_version){ 

                    //6) Erase txn from snapshot if abort.
                    if(is_abort) query_md->merged_ss_msg->mutable_merged_txns()->erase(txnDigest); 

                     //Note: is_waiting -> make sure query is waiting. E.g. missing_txn could be empty because we re-tried the query and now are not missing any. In this case is_waiting will be set to false. -> no need to call callback
                     // (Note: This is handled by retry_version check now. Can remove is_waiting.)
                     Debug("Waking Query[%lu:%lu:%lu]", query_md->client_id, query_md->query_seq_num, query_md->retry_version);
                    //Note: is_waiting -> make sure query is waiting. E.g. missing_txn could be empty because we re-tried the query and now are not missing any. In this case is_waiting will be set to false. -> no need to call callback
                    HandleSyncCallback(q, query_md, queryId); //TODO: Should this be dispatched again? So that multiple waiting queries don't execute sequentially?
                }
        }
        q.release();
    }
}

//DEPRECATED
// //Note: For waitingTS: call updateWaitingQueries with Ts:  --> Then: Set snapshot for all Ts --> When snapshot ready: All txn_ids are available. 
// //(Alternatively: Could transform later to save lookups to query_md inside UpdateWaitingQueries. But it's less clean if later layers need to be aware of TS sync still.)
//     //In this case: During sync callback: For every Ts in merged_ts ==> lookup tx and add to mergedTS.
// void Server::UpdateWaitingQueriesTS(const uint64_t &txnTS, const std::string &txnDigest, bool is_abort){

//      Debug("Checking whether can wake all queries waiting on txn_id %s with ts_id %lu", BytesToHex(txnDigest, 16).c_str(), txnTS);

//     std::map<std::string, uint64_t> queries_to_wake;
//     std::map<std::string, uint64_t> queries_to_update_txn; //All queries (besides the ones we wake anyways) from whose snapshot we want to add/remove the txn. Note: This is just an optimization to not loop twice

//      //1) find queries that were waiting on this txn-id
//     waitingQueryTSMap::accessor w;
//     bool hasWaiting = waitingQueriesTS.find(w, txnTS);
//     if(hasWaiting){
//         Debug("Some Queries are waiting on txn_id %s with ts_id %lu", BytesToHex(txnDigest, 16).c_str(), txnTS);
//         for(const std::string &waiting_query : w->second){
//             Debug("Query_retry_version %s waiting on txn_id %s with ts_id %lu", BytesToHex(waiting_query, 16).c_str(), BytesToHex(txnDigest, 16).c_str(), txnTS);
//              //2) update their missing data structures
//             // Lookup queryMissingTxns ... => mark map of "waking query + retry_version" ==> after releasing w try to lock them all.
//             queryMissingTxnsMap::accessor qm;
//             if(!queryMissingTxns.find(qm, waiting_query)) continue; //releases qm implicitly (or rather: qm is not actually held)

//             MissingTxns &missingTxns = qm->second;

//             bool was_present = missingTxns.missing_ts.erase(txnTS); 
//             //Cornercase: What if we clear missing queries (ro Retry Sync) and then UpdateWaiting triggers. ==> was_present should be false => won't call Update
           
//             Debug("QueryId[%s] is still waiting on (%d) transactions (TS)", BytesToHex(missingTxns.query_id, 16).c_str(), missingTxns.missing_ts.size());
//             if(was_present && missingTxns.missing_ts.empty()){ 
//                    //Note: was_present -> only call this the first time missing_txn goes empty: present captures the fact that map was non-empty before erase.
//                 queries_to_wake[missingTxns.query_id] = missingTxns.retry_version;
//             }
//             else{
//                 queries_to_update_txn[missingTxns.query_id] = missingTxns.retry_version;
//             }
//             qm.release();
//         }
//         //3) remove key from waiting data structure if no more queries waiting on it to avoid key set growing infinitely...
//         waitingQueriesTS.erase(w);
//     }
//     w.release();

//     //4) Try to wake all ready queries.
//     for(auto &[queryId, retry_version]: queries_to_wake){
//         Debug("Trying to wake Query: %s with retry version %lu", BytesToHex(queryId, 16).c_str(), retry_version);
//         queryMetaDataMap::accessor q;
//         bool queryActive = queryMetaData.find(q, queryId);
//         if(queryActive){
//                 QueryMetaData *query_md = q->second;

//                 Debug("Stored Query: %s has retry version %lu, and is %s waiting", BytesToHex(queryId, 16).c_str(), query_md->retry_version, query_md->is_waiting ? "" : "not");
//                 //5) if query is waiting and retry_version is still current: Start Callback.
//                 if(query_md->is_waiting && query_md->retry_version == retry_version){ 
//                      Debug("Waking Query[%lu:%lu:%lu]", query_md->query_seq_num, query_md->client_id, query_md->retry_version);

//                     //6) Add txn to snapshot, or erase txn from snapshot if abort
//                     if(is_abort) query_md->merged_ss_msg->mutable_merged_txns()->erase(txnDigest);  //Note: Might have been added to snapshot because TS/Tx was ongoing/prepared. But now remove since it is aborted.
//                                                                                                 //However: We would never have added the txn to waiting.
//                     else{
//                     (*query_md->merged_ss_msg->mutable_merged_txns())[txnDigest]; //(Just add with default constructor --> empty ReplicaList)
//                     }

//                      query_md->merged_ss_msg->clear_merged_ts(); //These are no longer needed.
//                     //Note: is_waiting -> make sure query is waiting. E.g. missing_txn could be empty because we re-tried the query and now are not missing any. In this case is_waiting will be set to false. -> no need to call callback
//                     HandleSyncCallback(q, query_md, queryId); //TODO: Should this be dispatched again? So that multiple waiting queries don't execute sequentially?
//                 }
//         }
//         q.release();
//     }

//     //6 For all other queries that are still waiting, but not ready to wake: Erase txn from snapshot if abort
//     for(auto &[queryId, retry_version]: queries_to_update_txn){
//         queryMetaDataMap::accessor q;
//         bool queryActive = queryMetaData.find(q, queryId);
//         if(queryActive){
//             QueryMetaData *query_md = q->second;

//             if(query_md->is_waiting && query_md->retry_version == retry_version){ 
//                 //6) Erase txn from snapshot if abort.
//                 if(is_abort) query_md->merged_ss_msg->mutable_merged_txns()->erase(txnDigest);  //Note: Might have been added to snapshot because TS/Tx was ongoing/prepared. But now remove since it is aborted.
//                                                                                             //However: We would never have added the txn to waiting.
//                 else{
//                  (*query_md->merged_ss_msg->mutable_merged_txns())[txnDigest]; //(Just add with default constructor --> empty ReplicaList)
//                 }
//             }
//         }
//         q.release();
//     }
//     Debug("Completed all possible wake-ups for queries waiting on txn_id %s with ts_id %lu", BytesToHex(txnDigest, 16).c_str(), txnTS);
// }


void Server::UpdateWaitingQueriesTS(const uint64_t &txnTS, const std::string &txnDigest, bool is_abort){
    //Process Sync locks: q (queryId) -> qm (query_id_version) -> w (txnTS)
    //UpdateWQTS locks: w -> qm; q -> qm
    //No lock order inversion between w and qm (see above in detail): lock of qm in UpdateWQTS only happens if lock to w was released in ProcessSync.

     Debug("Checking whether can wake all queries waiting on txn_id %s with ts_id %lu", BytesToHex(txnDigest, 16).c_str(), txnTS);

    std::map<std::pair<std::string, std::string>, uint64_t> queries_to_update_txn; //All queries (besides the ones we wake anyways) from whose snapshot we want to add/remove the txn. Note: This is just an optimization to not loop twice

     //1) find queries that were waiting on this txn-id
    waitingQueryTSMap::accessor w;
    bool hasWaiting = waitingQueriesTS.find(w, txnTS);
    if(hasWaiting){
        Debug("%d Queries are waiting on txn_id %s with ts_id %lu", w->second.size(), BytesToHex(txnDigest, 16).c_str(), txnTS);
        for(const std::string &waiting_query : w->second){ //= query_retry_version_id
            Debug("Query_retry_version %s waiting on txn_id %s with ts_id %lu", BytesToHex(waiting_query, 16).c_str(), BytesToHex(txnDigest, 16).c_str(), txnTS);
             //2) update their missing data structures
            // Lookup queryMissingTxns ... => mark map of "waking query + retry_version" ==> after releasing w try to lock them all.
            queryMissingTxnsMap::accessor qm;
            if(!queryMissingTxns.find(qm, waiting_query)) continue; //releases qm implicitly (or rather: qm is not actually held)

            MissingTxns &missingTxns = qm->second;

            bool was_present = missingTxns.missing_ts.erase(txnTS); 

           
            //Cornercase: What if we clear missing queries (ro Retry Sync) and then UpdateWaiting triggers. ==> was_present should be false => won't call Update
           
            Debug("QueryId[%s] is still waiting on (%d) transactions and (%d) TS", BytesToHex(missingTxns.query_id, 16).c_str(), missingTxns.missing_txns.size(), missingTxns.missing_ts.size());
            if(was_present){ 
                   //Note: was_present -> only call this the first time missing_txn goes empty: present captures the fact that map was non-empty before erase.
                queries_to_update_txn[std::make_pair(missingTxns.query_id, waiting_query)] = missingTxns.retry_version;
            }
            qm.release();
        }
        //3) remove key from waiting data structure if no more queries waiting on it to avoid key set growing infinitely...
        waitingQueriesTS.erase(w);
    }
    else{
        Debug("No Queries are waiting on txn_id %s with ts_id %lu", BytesToHex(txnDigest, 16).c_str(), txnTS);
        return;
    }
    w.release();


    //6 For all waiting queries, check whether Tx is ready for materialization: Erase txn from snapshot if abort
    for(const auto &[id_pair, retry_version]: queries_to_update_txn){   //TODO: if this doesn't work with tuple, make pair of pair
        const std::string &queryId = id_pair.first;
        const std::string &query_id_version = id_pair.second; //TODO: remove useless queryId
      
         
        queryMetaDataMap::accessor q;
        bool queryActive = queryMetaData.find(q, queryId);
        if(queryActive){
            QueryMetaData *query_md = q->second;

            if(query_md->is_waiting && query_md->retry_version == retry_version){ 
                Debug("Trying to wake Query: %s with retry version %lu; waiting on TS[%lu]. ", BytesToHex(queryId, 16).c_str(), retry_version, txnTS);
                //Note: is_waiting -> make sure query is waiting. E.g. missing_txn could be empty because we re-tried the query and now are not missing any. 
                //In this case is_waiting will be set to false. -> no need to call callback
                
                //6) Erase txn from snapshot if abort.
                if(is_abort) query_md->merged_ss_msg->mutable_merged_txns()->erase(txnDigest);  //Note: Might have been added to snapshot because TS/Tx was ongoing/prepared. But now remove since it is aborted.
                                                                                            //However: We would never have added the txn to waiting.
                else (*query_md->merged_ss_msg->mutable_merged_txns())[txnDigest]; //(Just add with default constructor --> empty ReplicaList)

                //7) Check whether TX is materialized or not; orchestrate waiting.
                queryMissingTxnsMap::accessor qm;
                if(!queryMissingTxns.find(qm, query_id_version)) continue; //releases qm implicitly (or rather: qm is not actually held)

                MissingTxns &missingTxns = qm->second;

                std::map<uint64_t, proto::RequestMissingTxns> replica_requests; //dummy arg
                const pequinstore::proto::ReplicaList replica_list;             //dummy arg

                Debug("CheckPresence of tx_id: %s via UpdateWaitingQueriesTS", BytesToHex(txnDigest, 16).c_str());
                bool isFinished = CheckPresence(txnDigest, query_id_version, query_md, replica_requests, replica_list, missingTxns.missing_txns);
                UW_ASSERT(replica_requests.empty()); //no sync requests should be made! otherwise we shouldn't have woken up...
              
                 bool ready = missingTxns.missing_ts.empty() && missingTxns.missing_txns.empty(); 
                // I.e. all missing TS have been resolved, and all of their translations into TX have been materialized
                Debug("Is Query[%s] with retry version %lu ready? isTXFinished? %d, isQueryReady? %d ", BytesToHex(queryId, 16).c_str(), retry_version, isFinished, ready);

                qm.release();

                //If CheckPresence = yes && missing_txns.empty => HandleSyncCallback()
                if(ready && isFinished) HandleSyncCallback(q, query_md, queryId);
                
            }
        }
        q.release();
    }
    Debug("Completed all possible wake-ups for queries waiting on txn_id %s with ts_id %lu", BytesToHex(txnDigest, 16).c_str(), txnTS);
}
 


////////////////////////// VERIFICATION //////////////////////////////////////

bool Server::VerifyClientQuery(proto::QueryRequest &msg, const proto::Query *query, std::string &queryId)
{
    Debug("Verifying Client Query: %s", BytesToHex(queryId, 16).c_str());

    //1. check Query.TS.id = client_id (only signing client should claim this id in timestamp
    if(query->timestamp().id() != msg.signed_query().process_id()){
        Warning("Client id[%d] does not match Timestamp with id[%d] for txn %s", msg.signed_query().process_id(), query->timestamp().id(), BytesToHex(queryId, 16).c_str());
        return false;
    }

    //2. check signature matches txn signed by client (use GetClientID)
    if (!client_verifier->Verify(keyManager->GetPublicKey(keyManager->GetClientKeyId(msg.signed_query().process_id())), msg.signed_query().data(), msg.signed_query().signature())) {
        Warning("Client signatures invalid for query %s", BytesToHex(queryId, 16).c_str());
        return false;
    }

    Debug("Client verification successful for query %s", BytesToHex(queryId, 16).c_str());
    return true; 
}

bool Server::VerifyClientSyncProposal(proto::SyncClientProposal &msg, const std::string &queryId)
{
    Debug("Verifying Client Sync Proposal: %s", BytesToHex(queryId, 16).c_str());

    if (!client_verifier->Verify(keyManager->GetPublicKey(keyManager->GetClientKeyId(msg.signed_merged_ss().process_id())), msg.signed_merged_ss().data(), msg.signed_merged_ss().signature())) {
        Debug("Client signatures invalid for sync proposal %s", BytesToHex(queryId, 16).c_str());
    return false;
    }

    Debug("Client verification successful for query sync proposal %s", BytesToHex(queryId, 16).c_str());
    return true;
}

std::string Server::ExecMultiShardQuery(QueryMetaData *query_md, proto::QueryResult *result, bool recreate_table) {
    Debug("Coordinator executing merged cross-shard results for Query[%lu:%lu:%lu]. mode=%s remote_fragment_payloads=%zu",
        query_md->query_seq_num,
        query_md->client_id,
        query_md->retry_version,
        query_md->fanout_is_decomposed ? "decomposed" : "whole",
        query_md->remote_fragment_payloads.size());
    // const uint64_t merge_assemble_start_us = NowMonotonicMicros();
    // std::vector<std::string> payloads;
    // payloads.push_back(query_md->local_result_payload);
    // for (const auto &entry : query_md->remote_result_payloads) {
    //     payloads.push_back(entry.second);
    // }
    // query_md->profile_merge_payload_assemble_us += (NowMonotonicMicros() - merge_assemble_start_us);
    std::string merged_payload = "";
    bool merged = false;
    if (query_md->fanout_is_decomposed && params.use_sharded_db) {
        const uint64_t begin_premerge = NowMonotonicMicros();
        auto *sharded_store = dynamic_cast<ShardedTableStore *>(table_store);
        if (sharded_store != nullptr && !query_md->local_fragment_table_names.empty() && !query_md->forwarded_og_query) {
            // const uint64_t table_payload_assemble_start_us = NowMonotonicMicros();
            std::unordered_map<std::string, std::vector<std::string>> table_payloads;
            std::map<std::string, std::pair<int64_t, int64_t>> table_row_accounting;
            // Debug("Coordinator merge input payload debug for Query[%lu:%lu:%lu]. local_table=%s %s",
            //         query_md->query_seq_num,
            //         query_md->client_id,
            //         query_md->retry_version,
            //         query_md->local_fragment_table_names[query_md->this_local_fragment].c_str(),
            //         SummarizePayloadForWarning(query_md->local_fragment_payloads[query_md->this_local_fragment], 2, 4).c_str());
            for (const auto &entry : query_md->local_fragment_payloads) {
                auto it = query_md->local_fragment_table_names.find(entry.first);
                if (it == query_md->local_fragment_table_names.end()) {
                    continue;
                }
                // Debug("Coordinator merge input payload debug for Query[%lu:%lu:%lu]. remote_fragment_id=%lu table=%s %s",
                //         query_md->query_seq_num,
                //         query_md->client_id,
                //         query_md->retry_version,
                //         entry.first,
                //         it->second.c_str(),
                //         SummarizePayloadForWarning(entry.second, 2, 40).c_str());
                table_payloads[it->second].push_back(entry.second);
                table_row_accounting[it->second].second += GetPayloadRowCount(entry.second);
            }
            // table_payloads.push_back({query_md->fanout_local_table_name, query_md->local_result_payload});
            // table_row_accounting[query_md->fanout_local_table_name].first += GetPayloadRowCount(query_md->local_result_payload);
            for (const auto &entry : query_md->remote_fragment_payloads) {
                auto it = query_md->fanout_fragment_table_names.find(entry.first);
                if (it == query_md->fanout_fragment_table_names.end()) {
                    continue;
                }
                // Debug("Coordinator merge input payload debug for Query[%lu:%lu:%lu]. remote_fragment_id=%lu table=%s %s",
                //         query_md->query_seq_num,
                //         query_md->client_id,
                //         query_md->retry_version,
                //         entry.first,
                //         it->second.c_str(),
                //         SummarizePayloadForWarning(entry.second, 2, 40).c_str());
                table_payloads[it->second].push_back(entry.second);
                table_row_accounting[it->second].second += GetPayloadRowCount(entry.second);
            }
            bool has_empty_join_input = false;
            std::string empty_join_table;
            int64_t empty_join_local_rows = 0;
            int64_t empty_join_remote_rows = 0;
            for (const auto &entry : table_row_accounting) {
                const int64_t local_rows = entry.second.first;
                const int64_t remote_rows = entry.second.second;
                const int64_t total_rows = local_rows + remote_rows;
                if (total_rows == 0) {
                    has_empty_join_input = true;
                    empty_join_table = entry.first;
                    empty_join_local_rows = local_rows;
                    empty_join_remote_rows = remote_rows;
                    break;
                }
            }

            const bool join_query = IsLikelyJoinSql(query_md->fanout_root_query_cmd);
            const char *merge_path = "none";
            if (join_query && has_empty_join_input) {
                merge_path = "short_circuit_empty_join";
                const uint64_t build_empty_join = NowMonotonicMicros();
                Debug("Coordinator short-circuits decomposed merge for Query[%lu:%lu:%lu]: join input table %s has 0 rows (local_rows=%ld remote_rows=%ld). Skipping deferred scans and temp-table materialization.",
                        query_md->query_seq_num,
                        query_md->client_id,
                        query_md->retry_version,
                        empty_join_table.c_str(),
                        static_cast<long>(empty_join_local_rows),
                        static_cast<long>(empty_join_remote_rows));
                merged_payload = BuildShortCircuitJoinPayload(query_md->fanout_root_query_cmd);
                merged = true;
                empty_join_tracker.add(NowMonotonicMicros()-build_empty_join);
                Debug("MergePathDebug Query[%lu:%lu:%lu] replica=%lu PATH=%s merged_rows=%ld empty_table=%s (local=%ld remote=%ld) cmd=%s",
                        query_md->query_seq_num, query_md->client_id, query_md->retry_version,
                        idx, merge_path, static_cast<long>(GetPayloadRowCount(merged_payload)),
                        empty_join_table.c_str(), static_cast<long>(empty_join_local_rows),
                        static_cast<long>(empty_join_remote_rows),
                        TruncateSqlForWarning(query_md->fanout_root_query_cmd).c_str());
            } else {
                proto::ReadSet deferred_read_set;
                QueryReadSetMgr deferred_rsm(&deferred_read_set, groupIdx, query_md->useOptimisticTxId);
                uint64_t count = 0;
                for (const auto &deferred : query_md->deferred_local_fragments) {
                    const uint64_t deferred_begin = NowMonotonicMicros();
                    std::string deferred_payload;
                    const std::string query_text = query_md->fanout_root_query_cmd.empty()
                        ? query_md->query_cmd
                        : query_md->fanout_root_query_cmd;
                    const bool rewritten = BuildDeferredIndexedProbePayload(
                        query_md,
                        count,
                        query_text,
                        deferred.first,
                        deferred.second,
                        query_md->local_fragment_payloads,
                        query_md->local_fragment_table_names,
                        query_md->remote_fragment_payloads,
                        query_md->fanout_fragment_table_names,
                        query_md->ts,
                        query_md->useOptimisticTxId,
                        table_store,
                        &deferred_rsm,
                        &query_md->snapshot_mgr,
                        params.query_params.snapshotPrepared_k,
                        static_cast<uint64_t>(groupIdx),
                        query_md->query_seq_num,
                        query_md->client_id,
                        query_md->retry_version,
                        &deferred_payload);
                    if (!rewritten) {
                        Panic("Rewritten defer fail");
                    }
                    // Debug("Coordinator deferred fragment payload debug for Query[%lu:%lu:%lu]. table=%s %s",
                    //     query_md->query_seq_num,
                    //     query_md->client_id,
                    //     query_md->retry_version,
                    //     deferred.first.c_str(),
                    //     SummarizePayloadForWarning(deferred_payload, 2, 4).c_str());
                    Debug("Coordinator deferred local fragment execution rows for Query[%lu:%lu:%lu]. table=%s rows=%ld",
                        query_md->query_seq_num,
                        query_md->client_id,
                        query_md->retry_version,
                        deferred.first.c_str(),
                        static_cast<long>(GetPayloadRowCount(deferred_payload)));
                    table_payloads[deferred.first].push_back(deferred_payload);
                    table_row_accounting[deferred.first].first += GetPayloadRowCount(deferred_payload);
                    deferred_query_tracker.add(NowMonotonicMicros() - deferred_begin);
                    count++;
                }
                const uint64_t merge_start = NowMonotonicMicros();
                premerge_tracker.add(merge_start - begin_premerge);
                if(query_md->deferred_local_fragments.size() > 0) {
                    AppendReadSet(result->mutable_query_read_set(), deferred_read_set);
                }
                Debug("Coordinator merges Query[%lu:%lu:%lu] with cmd %s ",
                    query_md->query_seq_num,
                    query_md->client_id,
                    query_md->retry_version,
                    query_md->fanout_root_query_cmd.c_str());
                if (query_md->point_query_aligned) {
                    // Positional join: align each driving row with the result of the
                    // point query issued for that exact row (see DispatchDeferredQueries).
                    ShardedTableStore::PointQueryJoinAlignment aligned;
                    aligned.driving_table = query_md->point_query_driving_table;
                    aligned.deferred_table = query_md->point_query_deferred_table;
                    auto it_drv = query_md->local_fragment_payloads.find(query_md->point_query_driving_fragment_id);
                    uint64_t missing_fragment_payloads = 0;
                    if (it_drv != query_md->local_fragment_payloads.end()) {
                        aligned.driving_payload = it_drv->second;
                        aligned.deferred_payloads_by_row.resize(query_md->point_query_num_rows);

                        // The positional merge indexes deferred payloads by driving-row
                        // position, so it is sound only when every driving row's point
                        // query actually came back. A payload that never arrived (as
                        // opposed to one that arrived empty) silently contributes no
                        // output row for that driving row, while the corresponding inner
                        // read still counts toward the union read set -- two replicas
                        // then publish the same read hash for different results.
                        bool wellformed =
                            GetPayloadRowCount(aligned.driving_payload) ==
                                static_cast<int64_t>(query_md->point_query_num_rows);

                        for (const auto &rf : query_md->point_query_row_to_fragments) {
                            const uint64_t row = rf.first;
                            if (row >= aligned.deferred_payloads_by_row.size()) {
                                wellformed = false;
                                continue;
                            }
                            for (const uint64_t fid : rf.second) {
                                auto itr = query_md->remote_fragment_payloads.find(fid);
                                if (itr != query_md->remote_fragment_payloads.end()) {
                                    aligned.deferred_payloads_by_row[row].push_back(itr->second);
                                    continue;
                                }
                                auto itl = query_md->local_fragment_payloads.find(fid);
                                if (itl != query_md->local_fragment_payloads.end()) {
                                    aligned.deferred_payloads_by_row[row].push_back(itl->second);
                                    continue;
                                }
                                missing_fragment_payloads++;
                                wellformed = false;
                            }
                        }
                        aligned.valid = wellformed;
                    }
                    // Only take the positional path when the alignment is well-formed;
                    // otherwise leave merged=false so we fall back to the correct
                    // (union-aware) re-execution path below rather than a nested join
                    // over the per-row point-query payloads.
                    // Per-driving-row payload accounting: a driving row whose deferred
                    // slot is empty produces no output row even though its inner read
                    // is still in the (union) read set — the read-set vs result skew.
                    if (aligned.valid) {
                        uint64_t empty_slots = 0;
                        for (size_t r = 0; r < aligned.deferred_payloads_by_row.size(); ++r) {
                            uint64_t deferred_rows = 0;
                            for (const auto &dp : aligned.deferred_payloads_by_row[r]) {
                                deferred_rows += static_cast<uint64_t>(GetPayloadRowCount(dp));
                            }
                            if (aligned.deferred_payloads_by_row[r].empty() || deferred_rows == 0) empty_slots++;
                            Debug("MergePathDebug Query[%lu:%lu:%lu] replica=%lu path=positional driving_row=%zu fragments=%zu deferred_rows=%lu",
                                    query_md->query_seq_num, query_md->client_id, query_md->retry_version,
                                    idx, r, aligned.deferred_payloads_by_row[r].size(), deferred_rows);
                        }
                        Debug("MergePathDebug Query[%lu:%lu:%lu] replica=%lu path=positional driving_rows=%lu empty_slots=%lu",
                                query_md->query_seq_num, query_md->client_id, query_md->retry_version,
                                idx, query_md->point_query_num_rows, empty_slots);
                        merged = sharded_store->MergeJoinPayloads(
                            query_md->fanout_root_query_cmd,
                            table_payloads,
                            merged_payload,
                            groupIdx,
                            &aligned);
                        if (merged) merge_path = "positional";
                    } else {
                        Debug("MergePathDebug Query[%lu:%lu:%lu] replica=%lu path=positional_invalid (driving_fragment=%lu found=%d driving_rows=%ld expected=%lu missing_fragment_payloads=%lu) -> falling back",
                                query_md->query_seq_num, query_md->client_id, query_md->retry_version,
                                idx, query_md->point_query_driving_fragment_id,
                                it_drv != query_md->local_fragment_payloads.end(),
                                static_cast<long>(it_drv != query_md->local_fragment_payloads.end()
                                    ? GetPayloadRowCount(it_drv->second) : -1),
                                query_md->point_query_num_rows,
                                missing_fragment_payloads);
                    }
                } else if(query_md->only_stitch) {
                    merged = sharded_store->MergeJoinPayloads(
                        query_md->fanout_root_query_cmd,
                        table_payloads,
                        merged_payload,
                        groupIdx);
                    if (merged) merge_path = "only_stitch";
                }
                if(!merged) {
                    merged = sharded_store->MergeShardResultsAndReExecute(
                        query_md->fanout_root_query_cmd,
                        table_payloads,
                        query_md->ts,
                        merged_payload,
                        recreate_table ? query_md->pipeline : nullptr);
                    if (merged) merge_path = "reexecute";
                }
                merge_and_execute_tracker.add(NowMonotonicMicros()-merge_start);

                // Consolidated merge-path summary: compare across replicas to spot
                // path divergence (same read hash, different result row count).
                std::string per_table_counts;
                for (const auto &tp : table_payloads) {
                    int64_t rows = 0;
                    for (const std::string &p : tp.second) rows += GetPayloadRowCount(p);
                    if (!per_table_counts.empty()) per_table_counts += ", ";
                    per_table_counts += tp.first + "=" + std::to_string(rows) +
                                        "(" + std::to_string(tp.second.size()) + "p)";
                }
                Debug("MergePathDebug Query[%lu:%lu:%lu] replica=%lu PATH=%s merged_rows=%ld input_tables=[%s] cmd=%s",
                        query_md->query_seq_num, query_md->client_id, query_md->retry_version,
                        idx, merge_path, static_cast<long>(GetPayloadRowCount(merged_payload)),
                        per_table_counts.c_str(),
                        TruncateSqlForWarning(query_md->fanout_root_query_cmd).c_str());
            }
        } else if(query_md->forwarded_og_query) {
            Debug("executing forwarded og query");
            merged = true;
            // const uint64_t merge_start = NowMonotonicMicros();
            merged_payload = MergeLocalAndRemotePayloads(query_md->local_fragment_payloads, query_md->remote_fragment_payloads);
            // merge_and_execute_tracker.add(NowMonotonicMicros()-merge_start);
        }
    }
    if (!merged && query_md->fanout_is_decomposed) {
        Panic("Decomposed fanout merge failed in sharded store for Query[%lu:%lu:%lu]",
                query_md->query_seq_num,
                query_md->client_id,
                query_md->retry_version);
    }
    if (merged) {
        Debug("Coordinator merged result debug for Query[%lu:%lu:%lu]. mode=%s",
                query_md->query_seq_num,
                query_md->client_id,
                query_md->retry_version,
                query_md->fanout_is_decomposed ? "decomposed" : "whole");
                // SummarizePayloadForWarning(merged_payload, 2, 4).c_str());
    }
    // A merge path can legitimately report success (merged=true) while producing a
    // result that has neither column metadata nor rows (e.g. a re-execution whose
    // SQLResult carries no columns). Protobuf serializes such a message to an empty
    // string, which would deserialize on the client as a malformed (not just empty)
    // payload and trips the assert below. Synthesize a header-only payload from the
    // query's projection so the client sees a well-formed zero-row result instead.
    if (merged && merged_payload.empty()) {
        const std::string &header_query = query_md->fanout_root_query_cmd.empty()
            ? query_md->query_cmd
            : query_md->fanout_root_query_cmd;
        merged_payload = BuildShortCircuitJoinPayload(header_query);
        Debug("Coordinator merged Query[%lu:%lu:%lu] produced an empty payload despite merged=true; "
                "synthesizing header-only result from projection. cmd=%s",
                query_md->query_seq_num, query_md->client_id, query_md->retry_version,
                TruncateSqlForWarning(header_query).c_str());
    } else if(!merged && merged_payload.empty()) {
        Warning("Coordinator merged Query[%lu:%lu:%lu] produced an empty payload despite merged=false; "
                "this is unexpected and may indicate a bug. cmd=%s",
                query_md->query_seq_num, query_md->client_id, query_md->retry_version,
                TruncateSqlForWarning(query_md->fanout_root_query_cmd).c_str());
    }
    if(merged) {
        UW_ASSERT(!merged_payload.empty());
    }
    return merged_payload;
}



void Server::PlanMultiShardQuery(QueryMetaData *query_md, const std::string &queryId, const TransportAddress &remote,
    const proto::QueryRequest &msg, const proto::Query *query) {
    const uint64_t coord_planning_start = NowMonotonicMicros();
    // query_md->pending_remote_groups.clear();
    bool use_decomposed_path = false;

    if (!params.query_params.signClientQueries && params.use_sharded_db) {
        auto *sharded_store = dynamic_cast<ShardedTableStore *>(table_store);
        if (sharded_store != nullptr) {
            std::vector<uint64_t> target_groups_vec(query_md->initial_target_groups.begin(), query_md->initial_target_groups.end());
            auto fragments = sharded_store->DecomposeIntoShardSubqueries(
                query_md->query_cmd,
                static_cast<uint64_t>(groupIdx),
                query_md->only_stitch,
                target_groups_vec);

            std::map<uint64_t, std::vector<std::pair<std::string, std::string>>> fragments_by_group;
            for (size_t frag_idx = 0; frag_idx < fragments.size(); ++frag_idx) {
                const auto &fragment = fragments[frag_idx];
                const uint64_t target_group = fragment.target_group;
                const std::string &table_name = fragment.table_name;
                const std::string &sql = fragment.sql;
                if (sql.empty()) {
                    Debug("Sharded DB generated invalid fragment for Query[%lu:%lu:%lu]. target_group=%lu table=%s sql=%s",
                            query_md->query_seq_num,
                            query_md->client_id,
                            query_md->retry_version,
                            target_group,
                            table_name.c_str(),
                            TruncateSqlForWarning(sql).c_str());
                    continue;
                }
                if(table_name.empty()) {
                    // this means it's the original query forwarded to multiple shards
                    query_md->forwarded_og_query = true;
                }
                Debug("Sharded DB fragment generated for Query[%lu:%lu:%lu]. target_group=%lu table=%s sql=%s",
                        query_md->query_seq_num,
                        query_md->client_id,
                        query_md->retry_version,
                        target_group,
                        table_name.c_str(),
                        TruncateSqlForWarning(sql).c_str());
                if(fragment.depends_on.size() > 0) {
                    query_md->deferred_queries.push_back(fragment);
                } else {
                    fragments_by_group[target_group].push_back({table_name, sql});
                }
            }
            // Assert that every deferred query depends only on local-group fragments.
            for (const auto &dq : query_md->deferred_queries) {
                for (size_t dep_idx : dq.depends_on) {
                    UW_ASSERT(dep_idx < fragments.size());
                    UW_ASSERT(fragments[dep_idx].target_group == static_cast<uint64_t>(groupIdx));
                }
            }
            plan_tracker.add(NowMonotonicMicros()-coord_planning_start);

            if (!fragments_by_group.empty()) {
                const bool all_fragments_local =
                    fragments_by_group.size() == 1 &&
                    fragments_by_group.find(static_cast<uint64_t>(groupIdx)) != fragments_by_group.end()
                    && query_md->deferred_queries.size() == 0;
                const bool has_remote_fragments = !all_fragments_local;

                if (all_fragments_local) {
                    use_decomposed_path = true;
                    ClearMultiShardFanoutMetadata(query_md);
                    query_md->query_cmd = query_md->fanout_root_query_cmd.empty()
                        ? query_md->query_cmd
                        : query_md->fanout_root_query_cmd;
                    query_md->initial_target_groups.clear();
                    query_md->initial_target_groups.insert(static_cast<uint64_t>(groupIdx));
                    Debug("Coordinator short-circuits cross-shard fanout for Query[%lu:%lu:%lu] %s: all generated fragments are local to group %d; executing full original query locally (no fragment execution/merge)",
                            query_md->query_seq_num,
                            query_md->client_id,
                            query_md->retry_version,
                            query->query_cmd().c_str(),
                            groupIdx);
                } else {
                    use_decomposed_path = true;
                    query_md->fanout_started = true;
                    query_md->fanout_is_decomposed = true;
                    // stats.Increment("multi_shard_query");
                    Debug("Coordinator dispatched decomposed cross-shard fanout for Query[%lu:%lu:%lu] %s",
                                query_md->query_seq_num,
                                query_md->client_id,
                                query_md->retry_version, query_md->query_cmd.c_str());
                    size_t total_fragments = 0;
                    for (const auto &entry : fragments_by_group) {
                        total_fragments += entry.second.size();
                    }
                    Debug("Coordinator selected decomposed cross-shard execution for Query[%lu:%lu:%lu]. groups=%zu fragments=%zu",
                            query_md->query_seq_num,
                            query_md->client_id,
                            query_md->retry_version,
                            fragments_by_group.size(),
                            total_fragments);

                    bool picked_local = false;
                    uint64_t fragment_id = 1;
                    Timestamp fragment_exec_ts(query->timestamp());
                    std::unordered_set<std::string> tables;
                    for (const auto &entry : fragments_by_group) {
                        const uint64_t target_group = entry.first;
                        for (const auto &fragment : entry.second) {
                            uint64_t start_fragment = NowMonotonicMicros();
                            const std::string &subquery_table = fragment.first;
                            const std::string &subquery_sql = fragment.second;
                            if (subquery_sql.empty()) {
                                continue;
                            }
                            if(subquery_table.empty()) {
                                // should just forward original query
                                UW_ASSERT(subquery_sql == query_md->fanout_root_query_cmd);
                            } else {
                                tables.insert(subquery_table);
                            }

                            if (target_group == static_cast<uint64_t>(groupIdx)) {
                                if (has_remote_fragments &&
                                    IsLikelyFullTableScanFragment(subquery_sql)) {
                                    query_md->deferred_local_fragments.push_back({subquery_table, subquery_sql});
                                    Debug("Coordinator defers local fragment until remote shard results are available for Query[%lu:%lu:%lu]. table=%s sql=%s",
                                            query_md->query_seq_num,
                                            query_md->client_id,
                                            query_md->retry_version,
                                            subquery_table.c_str(),
                                            TruncateSqlForWarning(subquery_sql).c_str());
                                    continue;
                                }

                                const uint64_t this_fragment_id = fragment_id++;
                                // Execute local fragment through the primary query path.
                                if (!picked_local) {
                                    query_md->query_cmd = subquery_sql;
                                    Debug("Coordinator executing local decomposed fragment for Query[%lu:%lu:%lu]. table=%s group=%lu",
                                            query_md->query_seq_num,
                                            query_md->client_id,
                                            query_md->retry_version,
                                            subquery_table.c_str(),
                                            target_group);
                                    Debug("Coordinator local fragment SQL for Query[%lu:%lu:%lu]. target_group=%lu sql=%s",
                                        query_md->query_seq_num,
                                        query_md->client_id,
                                        query_md->retry_version,
                                        target_group,
                                        TruncateSqlForWarning(subquery_sql).c_str());
                                    picked_local = true;
                                    query_md->this_local_fragment = this_fragment_id;
                                    // Debug("Local fragment is %lu", query_md->this_local_fragment);
                                    query_md->local_fragment_table_names[this_fragment_id] = subquery_table;
                                    query_md->local_non_deferred_fragments.push_back({subquery_table, subquery_sql});
                                    continue;
                                }
                                // Panic("Multiple local fragments");
                                query_md->pending_local_fragment_ids.insert(this_fragment_id);
                                query_md->local_fragment_table_names[this_fragment_id] = subquery_table;
                                query_md->local_non_deferred_fragments.push_back({subquery_table, subquery_sql});

                                bool use_opt_txid = query_md->useOptimisticTxId;
                                uint64_t snap_prep_k = params.query_params.snapshotPrepared_k;
                                uint64_t q_seq = query_md->query_seq_num;
                                uint64_t cl_id = query_md->client_id;
                                uint64_t ret_ver = query_md->retry_version;

                                transport->DispatchTP_noCB([this, queryId, this_fragment_id, subquery_sql, subquery_table, target_group, fragment_exec_ts, use_opt_txid, snap_prep_k, q_seq, cl_id, ret_ver, start_fragment]() {
                                    proto::ReadSet local_fragment_read_set;
                                    QueryReadSetMgr local_fragment_rsm(&local_fragment_read_set, groupIdx, use_opt_txid);
                                    
                                    proto::LocalSnapshot lambda_local_ss;
                                    SnapshotManager lambda_snapshot_mgr(&params.query_params);
                                    lambda_snapshot_mgr.InitLocalSnapshot(&lambda_local_ss, q_seq, cl_id, id, use_opt_txid);

                                    std::string local_fragment_payload = table_store->EagerExecAndSnapshot(
                                        subquery_sql,
                                        fragment_exec_ts,
                                        lambda_snapshot_mgr,
                                        local_fragment_rsm,
                                        snap_prep_k);

                                    const int64_t local_fragment_rows = GetPayloadRowCount(local_fragment_payload);
                                    Debug("Coordinator executed additional local decomposed fragment asynchronously for Query[%lu:%lu:%lu]. fragment_id=%lu target_group=%lu table=%s sql=%s rows=%ld",
                                            q_seq, cl_id, ret_ver, this_fragment_id, target_group, subquery_table.c_str(),
                                            TruncateSqlForWarning(subquery_sql).c_str(), static_cast<long>(local_fragment_rows));

                                    local_fragments_tracker.add(NowMonotonicMicros() - start_fragment);

                                    queryMetaDataMap::accessor q_acc;
                                    if (queryMetaData.find(q_acc, queryId)) {
                                        QueryMetaData *q_md = q_acc->second;
                                        
                                        proto::ReadSet *main_read_set = q_md->queryResultReply->mutable_result()->mutable_query_read_set();
                                        AppendReadSet(main_read_set, local_fragment_read_set);
                                        
                                        proto::LocalSnapshot *main_local_ss = q_md->queryResultReply->mutable_result()->mutable_local_ss();
                                        if (!main_local_ss->has_replica_id()) {
                                            q_md->snapshot_mgr.InitLocalSnapshot(main_local_ss, q_md->query_seq_num, q_md->client_id, id, q_md->useOptimisticTxId);
                                        }
                                        main_local_ss->MergeFrom(lambda_local_ss);

                                        q_md->local_fragment_payloads[this_fragment_id] = std::move(local_fragment_payload);
                                        q_md->pending_local_fragment_ids.erase(this_fragment_id);
                                        UW_ASSERT(q_md->fanout_is_decomposed);
                                        bool ready = q_md->pending_local_fragment_ids.empty() && q_md->pending_remote_fragment_ids.empty();

                                        if (ready) {
                                            Debug("Coordinator has all required cross-shard inputs for Query[%lu:%lu:%lu]; sending merged reply from asynchronously executed local fragment",
                                                    q_md->query_seq_num, q_md->client_id, q_md->retry_version);
                                            if (q_md->profile_split_dispatch_us != 0) {
                                                wait_for_sharded_tracker.add(NowMonotonicMicros() - q_md->profile_split_dispatch_us);
                                            }
                                            SendQueryReply(q_md);
                                        }
                                    }
                                    return nullptr;
                                });

                                continue;
                            }

                            const uint64_t this_fragment_id = fragment_id++;
                            const uint64_t fragment_req_id = (query_md->req_id << 16) ^ this_fragment_id;
                            // const uint64_t fragment_req_id = query_md->req_id; // should be same req id???
                            proto::Query subquery = *query;
                            subquery.set_query_cmd(subquery_sql);
                            subquery.set_query_manager(target_group);
                            subquery.set_primary_coordinator_group(query_md->primary_coordinator_group);
                            subquery.clear_initial_target_groups();
                            subquery.add_initial_target_groups(target_group);
                            Debug("Setting subquery relay ID to %s", BytesToHex(queryId, 16).c_str());
                            subquery.set_relay_query_id(queryId);
                            subquery.set_relay_fragment_id(this_fragment_id);

                            proto::QueryRequest subquery_req;
                            subquery_req.set_req_id(fragment_req_id);
                            if (msg.has_optimistic_txid()) subquery_req.set_optimistic_txid(msg.optimistic_txid());
                            subquery_req.set_designated_for_reply(false);
                            if (msg.has_eager_exec()) subquery_req.set_eager_exec(msg.eager_exec());
                            if (msg.has_is_point()) subquery_req.set_is_point(false);
                            *subquery_req.mutable_query() = subquery;

                            proto::ShardedQueryRequest fanout_msg;
                            fanout_msg.set_req_id(fragment_req_id);
                            fanout_msg.set_replica_id(id);
                            fanout_msg.set_target_group(target_group);
                            *fanout_msg.mutable_query_request() = subquery_req;
                            Debug("Dispatching decomposed fragment for Query[%lu:%lu:%lu]. fragment_id=%lu req_id=%lu target_group=%lu table=%s sql=%s",
                                    query_md->query_seq_num,
                                    query_md->client_id,
                                    query_md->retry_version,
                                    this_fragment_id,
                                    fragment_req_id,
                                    target_group,
                                    subquery_table.c_str(),
                                    TruncateSqlForWarning(subquery_sql).c_str());
                            // const uint64_t dispatch_start_us = NowMonotonicMicros();
                            if(query_md->remote_fragment_payloads.find(this_fragment_id) == query_md->remote_fragment_payloads.end()) {
                                query_md->pending_remote_fragment_ids.insert(this_fragment_id);
                            }
                            if(params.direct_send_to_replica && query_md->remote_fragment_payloads.find(this_fragment_id) == query_md->remote_fragment_payloads.end()) {
                                query_md->verified_remote_fragment_ids.insert(this_fragment_id);
                            }
                            query_md->fanout_fragment_table_names[this_fragment_id] = subquery_table;

                            if(params.direct_send_to_replica) {
                                // send to corresponding replica in other group
                                fanout_msg.set_sent_group(groupIdx);
                                transport->SendMessageToReplica(this, target_group, idx, fanout_msg);
                                if(!params.ignore_subquery_confirmation) {
                                    transport->SendMessage(this, remote, fanout_msg);
                                }
                            } else {
                                transport->SendMessage(this, remote, fanout_msg);
                            }
                            // query_md->profile_split_dispatch_us += (NowMonotonicMicros() - dispatch_start_us);

                            // query_md->pending_remote_groups.insert(target_group);
                            send_fragments_tracker.add(NowMonotonicMicros() - start_fragment);
                        }
                    }

                    if (!query_md->pending_remote_fragment_ids.empty()) {
                        // !query_md->pending_remote_groups.empty() || 
                        Debug("Coordinator dispatched decomposed cross-shard fanout for Query[%lu:%lu:%lu]. pending_remote_fragments=%zu",
                                query_md->query_seq_num,
                                query_md->client_id,
                                query_md->retry_version,
                                query_md->pending_remote_fragment_ids.size());
                        query_md->profile_split_dispatch_us = NowMonotonicMicros();
                        // if(!query_md->forwarded_og_query && !params.direct_send_to_replica) {
                        //     // construct sharded tablestore early?
                        //     // only if you are not directly sending to replica
                        //     // otherwise you would have to recreate sometimes if query is re-executed (not in sync)
                        //     uint64_t create_temp = NowMonotonicMicros();
                        //     auto pipelineInfo = sharded_store->CreateTempPipelineWithTables(tables);
                        //     query_md->catalog = std::move(pipelineInfo.first);
                        //     query_md->pipeline = std::move(pipelineInfo.second);
                        //     create_temp_tracker.add(NowMonotonicMicros() - create_temp);
                        // }
                    }
                    // Record the next available fragment ID so DispatchDeferredQueries can
                    // assign non-overlapping IDs to new-style deferred fragments.
                    query_md->deferred_fragment_id_base = fragment_id;

                    if(query_md->deferred_local_fragments.size() > 0) {
                        // build deferred local fragments
                        uint64_t count = 0;
                        for(const auto deferred : query_md->deferred_local_fragments) {
                            BuildDeferredJoinTemplate(query_md, count, query_md->fanout_root_query_cmd,
                                deferred.first, deferred.second, static_cast<uint64_t>(groupIdx));
                            count++;
                        }
                    }
                    if(!picked_local) {
                        // picked local is false, which means we don't run any query locally ... should never trigger
                        Panic("picked local is false for query [%lu:%lu:%lu]",
                                query_md->query_seq_num,
                                query_md->client_id,
                                query_md->retry_version);
                        return;
                    }
                }
            }
        }
    }
}

void Server::RunRemainingLocalFragments(QueryMetaData *query_md, const std::string &queryId, const Timestamp &fragment_exec_ts) {
    for(int i = 1; i < query_md->local_non_deferred_fragments.size(); i++) {
        // Panic("Running extra local fragments?");
        // this is for snapshot
        uint64_t this_fragment_id = i;
        query_md->pending_local_fragment_ids.insert(i);
        std::string subquery_sql = query_md->local_non_deferred_fragments[i].second;
        std::string subquery_table = query_md->local_non_deferred_fragments[i].first;
        bool use_opt_txid = query_md->useOptimisticTxId;
        transport->DispatchTP_noCB([this, queryId, this_fragment_id, subquery_sql, subquery_table, fragment_exec_ts, use_opt_txid]() {
            proto::ReadSet local_fragment_read_set;
            QueryReadSetMgr local_fragment_rsm(&local_fragment_read_set, groupIdx, use_opt_txid);

            queryMetaDataMap::accessor q_acc;
            if (queryMetaData.find(q_acc, queryId)) {
                QueryMetaData *q_md = q_acc->second;
                std::string local_fragment_payload = ExecQuery(local_fragment_rsm, q_md, true);

                
                proto::ReadSet *main_read_set = q_md->queryResultReply->mutable_result()->mutable_query_read_set();
                // can't feed main read set direclty because it rsm clears readset
                AppendReadSet(main_read_set, local_fragment_read_set);
                // don't think below is necessary
                // proto::LocalSnapshot *main_local_ss = q_md->queryResultReply->mutable_result()->mutable_local_ss();
                // if (!main_local_ss->has_replica_id()) {
                //     q_md->snapshot_mgr.InitLocalSnapshot(main_local_ss, q_md->query_seq_num, q_md->client_id, id, q_md->useOptimisticTxId);
                // }
                // main_local_ss->MergeFrom(lambda_local_ss); 

                q_md->local_fragment_payloads[this_fragment_id] = std::move(local_fragment_payload);
                q_md->pending_local_fragment_ids.erase(this_fragment_id);
                UW_ASSERT(q_md->fanout_is_decomposed);
                bool ready = q_md->pending_local_fragment_ids.empty() && q_md->pending_remote_fragment_ids.empty();

                if (ready) {
                    Debug("Coordinator has all required cross-shard inputs for Query[%lu:%lu:%lu]; sending merged reply from asynchronously executed local fragment",
                            q_md->query_seq_num, q_md->client_id, q_md->retry_version);
                    if (q_md->profile_split_dispatch_us != 0) {
                        wait_for_sharded_tracker.add(NowMonotonicMicros() - q_md->profile_split_dispatch_us);
                    }
                    if (q_md->sync_deferred_dispatch) {
                        // Sync-path deferred dispatch finished while we were waiting on a
                        // remaining local non-deferred fragment; finalize with a sync reply.
                        Debug("Sync-path deferred dispatch for Query[%lu:%lu:%lu]: last local fragment completed; merging and sending sync reply",
                                q_md->query_seq_num, q_md->client_id, q_md->retry_version);
                        q_md->queryResultReply->mutable_result()->set_query_result(
                            ExecMultiShardQuery(q_md, q_md->queryResultReply->mutable_result(), true));
                        q_md->has_result = true;
                        SendQueryReply(q_md, true);
                    } else {
                        SendQueryReply(q_md);
                    }
                }
            }
            return nullptr;
        });
    }
}

void Server::BuildDeferredJoinTemplate(QueryMetaData *query_md, uint64_t fragment_id,
                                      const std::string &query_text,
                                      const std::string &deferred_table_name,
                                      const std::string &deferred_fragment_sql,
                                      uint64_t group_idx) { 
    if(deferred_table_name.empty()) {
        return;
    }
    if (!IsLikelyFullTableScanFragment(deferred_fragment_sql)) {
        return;
    }
    auto *sharded_store = dynamic_cast<ShardedTableStore *>(table_store);
    if (sharded_store == nullptr) {
        return;
    }
    DeferredStruct* def = &query_md->deferred_probe_meta[fragment_id];

    if (!sharded_store->GetProbeableLookupColumns(deferred_table_name, def->probe_cols)) {
        return;
    }

    const auto join_pairs = sharded_store->ExtractJoinEqualityPairs(query_text, group_idx);
    if (join_pairs.empty()) {
        return;
    }
    // Clear old values if this fragment may already exist
    def->deferred_to_producer_cols.clear();
    def->producer_candidates.clear();

    for (const auto& p : join_pairs) {
        for (const auto& probe_col_raw : def->probe_cols) {
            const std::string probe_col = ToLowerCopy(probe_col_raw);

            if (p.first == probe_col && p.second != probe_col) {
                def->deferred_to_producer_cols[probe_col].insert(p.second);
            } else if (p.second == probe_col && p.first != probe_col) {
                def->deferred_to_producer_cols[probe_col].insert(p.first);
            }
        }
    }
    for (const auto& probe_col_raw : def->probe_cols) {
        const std::string probe_col = ToLowerCopy(probe_col_raw);

        auto it_prod =
            def->deferred_to_producer_cols.find(probe_col);

        if (it_prod == def->deferred_to_producer_cols.end() ||
            it_prod->second.empty()) {
            continue;
        }

        def->producer_candidates.reserve(
            def->producer_candidates.size() + it_prod->second.size() * 2);

        for (const auto& c : it_prod->second) {
            def->producer_candidates.push_back(c);
            def->producer_candidates.push_back(StripQualifier(c));
        }
    }
}

void Server::ClearMultiShardFanoutMetadata(QueryMetaData *query_md) {
    query_md->fanout_started = false;
    query_md->fanout_is_decomposed = false;
    query_md->pending_remote_fragment_ids.clear();
    query_md->verified_remote_fragment_ids.clear();
    query_md->remote_fragment_payloads.clear();
    query_md->remote_fragment_sql.clear();
    query_md->fanout_fragment_table_names.clear();
    query_md->deferred_local_fragments.clear();
    query_md->local_fragment_table_names.clear();
    query_md->pending_local_fragment_ids.clear();
    query_md->deferred_queries.clear();
    query_md->sync_local_deferred_fragments.clear();
    query_md->sync_deferred_dispatch = false;
}

void Server::DispatchDeferredQueries(QueryMetaData *query_md, const std::string &queryId,
                                     bool sync_phase) {
    const uint64_t dispatch_deferred_start = NowMonotonicMicros();
    if (query_md->deferred_queries.empty()) return;

    // Reset per-row alignment metadata (query_md may be reused across retries).
    query_md->point_query_aligned = false;
    query_md->point_query_driving_table.clear();
    query_md->point_query_deferred_table.clear();
    query_md->point_query_driving_fragment_id = 0;
    query_md->point_query_num_rows = 0;
    query_md->point_query_row_to_fragments.clear();
    query_md->sync_local_deferred_fragments.clear();

    const std::vector<int> empty_txn_groups;
    uint64_t frag_id = query_md->deferred_fragment_id_base;

    // Dispatch a single already-routed deferred fragment (local or remote).
    // Returns the fragment id assigned to this dispatch.
    auto dispatch_one = [&](uint64_t target_group, const std::string &sql,
                             const std::string &table_name) -> uint64_t {
        const uint64_t this_fragment_id = frag_id++;

        Debug("[SYNC-STALL] DispatchDeferredQueries Query[%lu:%lu:%lu] dispatch fragment_id=%lu table=%s target_group=%lu (this_group=%d -> %s) retry_ver=%lu sql=%s",
                query_md->query_seq_num, query_md->client_id, query_md->retry_version,
                this_fragment_id, table_name.c_str(), target_group, groupIdx,
                target_group == static_cast<uint64_t>(groupIdx) ? "LOCAL" : "REMOTE",
                query_md->retry_version,
                TruncateSqlForWarning(sql).c_str());
        Debug("Deferred query for table %s in Query[%lu:%lu:%lu]: fragment_id=%lu target_group=%lu sql=%s",
                table_name.c_str(),
                query_md->query_seq_num, query_md->client_id, query_md->retry_version,
                this_fragment_id, target_group,
                TruncateSqlForWarning(sql).c_str());

        if (target_group == static_cast<uint64_t>(groupIdx)) {
            proto::ReadSet deferred_read_set;
            QueryReadSetMgr deferred_rsm(&deferred_read_set, groupIdx, query_md->useOptimisticTxId);

            std::string local_payload = table_store->EagerExecAndSnapshot(
                sql,
                query_md->ts,
                query_md->snapshot_mgr,
                deferred_rsm,
                params.query_params.snapshotPrepared_k);
            // LogShardedReadSetDebug("deferred-local-fragment[EAGER]",
            //         query_md,
            //         deferred_read_set,
            //         "",
            //         false);
            // Warning("Deferred local fragment result for Query[%lu:%lu:%lu] fragment=%lu table=%s. result = \n %s",
            //         query_md->query_seq_num,
            //         query_md->client_id,
            //         query_md->retry_version,
            //         this_fragment_id,
            //         table_name.c_str(),
            //         SummarizePayloadForWarning(local_payload, 5, 12).c_str());
            AppendReadSet(
                query_md->queryResultReply->mutable_result()->mutable_query_read_set(),
                deferred_read_set);

            query_md->local_fragment_payloads[this_fragment_id] = std::move(local_payload);
            query_md->local_fragment_table_names[this_fragment_id] = table_name;

            // Record so the sync (snapshot) path can re-execute this local deferred
            // fragment and re-append its reads (see HandleSyncCallback). The eager reads
            // appended just above are wiped when the sync path rebuilds the read set.
            query_md->sync_local_deferred_fragments.push_back({this_fragment_id, table_name, sql});

        } else {
            // Bit 15 tags the snapshot-path dispatch. The eager and sync rounds share a
            // req_id (it only changes when retry_version does) and reuse the same fragment
            // ids, so without this tag both rounds produce an identical fragment_req_id.
            // The client relays fanout by req_id and drops anything it has already
            // forwarded (forwardedShardedQueryRequestReqIds / pending.forwarded), so the
            // sync re-dispatch would be silently swallowed and never reach the target
            // shard, leaving every coordinator replica blocked on pending_remote forever.
            //
            // Only the low 16 bits are touched: the client recovers the root request via
            // req_id >> 16 (ResolveRootRelayReqId), and fragment ids stay untouched in the
            // messages themselves, so response matching (which keys on fragment_id) is
            // unaffected. Safe while fragment ids stay below 0x8000.
            UW_ASSERT(this_fragment_id < 0x8000);
            const uint64_t fragment_req_id =
                (query_md->req_id << 16) ^ this_fragment_id ^ (sync_phase ? 0x8000ULL : 0ULL);

            proto::Query subquery;
            subquery.set_query_cmd(sql);
            subquery.set_query_manager(target_group);
            subquery.set_primary_coordinator_group(query_md->primary_coordinator_group);
            subquery.add_initial_target_groups(target_group);
            subquery.mutable_timestamp()->set_timestamp(query_md->ts.getTimestamp());
            subquery.mutable_timestamp()->set_id(query_md->ts.getID());
            subquery.set_relay_query_id(queryId);
            subquery.set_relay_fragment_id(this_fragment_id);
            subquery.set_query_seq_num(query_md->query_seq_num);
            subquery.set_client_id(query_md->client_id);
            subquery.set_retry_version(query_md->retry_version);

            // If a payload for this fragment id is already cached AND the SQL we are about
            // to dispatch is byte-identical to what produced it, reuse the cached result
            // instead of re-dispatching. This is not just an optimization: the deferred
            // subquery carries retry_version 0, so its queryId is a pure function of the
            // SQL. If the SQL is unchanged the target shard has already executed this exact
            // queryId (executed_query=1) and will DROP a re-dispatch as a duplicate
            // (HandleQuery "Already received Sync or Query ... Skipping Query"), so no reply
            // would ever come back. This is the common sync-path case: the eager round
            // fetched a quorum-certified deferred result, but the *driving* fragment
            // diverged across replicas and failed the client quorum; after the snapshot
            // re-execution the driving result converges to the same value, so the re-bound
            // deferred SQL is identical and the cached payload is exactly what we need.
            const auto cached_payload_it = query_md->remote_fragment_payloads.find(this_fragment_id);
            const auto cached_sql_it = query_md->remote_fragment_sql.find(this_fragment_id);
            if (cached_payload_it != query_md->remote_fragment_payloads.end() &&
                cached_sql_it != query_md->remote_fragment_sql.end() &&
                cached_sql_it->second == sql) {
                Debug("[SYNC-STALL] DispatchDeferredQueries Query[%lu:%lu:%lu] fragment_id=%lu REUSING cached remote payload (SQL unchanged); not re-dispatching to target_group=%lu",
                        query_md->query_seq_num, query_md->client_id, query_md->retry_version,
                        this_fragment_id, target_group);
                query_md->fanout_fragment_table_names[this_fragment_id] = table_name;
                // Leave the fragment out of pending_remote_fragment_ids: its result is
                // already present, so the readiness check must treat it as satisfied.
                return this_fragment_id;
            }

            proto::QueryRequest subquery_req;
            subquery_req.set_req_id(fragment_req_id);
            subquery_req.set_designated_for_reply(false);
            subquery_req.set_eager_exec(true);
            *subquery_req.mutable_query() = subquery;

            proto::ShardedQueryRequest fanout_msg;
            fanout_msg.set_req_id(fragment_req_id);
            fanout_msg.set_replica_id(id);
            fanout_msg.set_target_group(target_group);
            *fanout_msg.mutable_query_request() = subquery_req;

            // Re-dispatch with a *different* SQL: drop all state left over from the earlier
            // dispatch of this fragment id (eager round or a previous retry). The cached
            // payload answers the old predicate and must not be reused or counted.
            //
            // Clearing it also matters for verification -- verified_remote_fragment_ids is
            // only populated when no payload is cached, so leaving the old entry in place
            // would silently skip the direct-send hash quorum for the new query and let the
            // coordinator accept the first payload it receives unchecked.
            query_md->remote_fragment_payloads.erase(this_fragment_id);
            query_md->remote_fragment_read_sets.erase(this_fragment_id);
            query_md->remote_fragment_data_hashes.erase(this_fragment_id);
            query_md->remote_fragment_hashes.erase(this_fragment_id);
            query_md->remote_fragment_source_groups.erase(this_fragment_id);
            query_md->remote_fragment_source_replicas.erase(this_fragment_id);
            query_md->remote_fragment_matching_replicas.erase(this_fragment_id);
            query_md->remote_fragment_fetch_inflight.erase(this_fragment_id);
            query_md->remote_fragment_fetch_responses.erase(this_fragment_id);

            query_md->remote_fragment_sql[this_fragment_id] = sql;
            query_md->pending_remote_fragment_ids.insert(this_fragment_id);
            query_md->fanout_fragment_table_names[this_fragment_id] = table_name;
            if (params.direct_send_to_replica) {
                query_md->verified_remote_fragment_ids.insert(this_fragment_id);
            }

            if (params.direct_send_to_replica) {
                fanout_msg.set_sent_group(groupIdx);
                transport->SendMessageToReplica(this, target_group, idx, fanout_msg);
                if (!params.ignore_subquery_confirmation) {
                    transport->SendMessage(this, *query_md->original_client, fanout_msg);
                }
            } else {
                transport->SendMessage(this, *query_md->original_client, fanout_msg);
            }
        }
        return this_fragment_id;
    };

    // Pre-pass: build the full dispatch list before sending anything.
    // This lets us detect the all-local case and fall back to executing the
    // original query directly instead of decomposing + merging.
    // driving_row >= 0 marks a per-row point query (used for positional merge);
    // driving_row == -1 marks a legacy value-set-grouped fragment.
    struct DispatchEntry { uint64_t target_group; std::string sql; std::string table_name; int64_t driving_row; };
    std::vector<DispatchEntry> dispatch_list;
    bool all_local = true;
    bool short_circuit_empty_join = false;
    std::string short_circuit_payload;

    // Per-row point-query alignment is only sound when there is a single deferred
    // table, so the merge can align one deferred table against one driving table.
    const bool single_deferred = (query_md->deferred_queries.size() == 1);
    bool aligned_built = false;
    std::string aligned_driving_table;
    std::string aligned_deferred_table;
    uint64_t aligned_driving_fid = 0;
    uint64_t aligned_num_rows = 0;

    for (const auto &dq : query_md->deferred_queries) {

        if (dq.dependent_predicate_column.empty() || dq.dependency_columns.empty() || dq.table_name.empty()) {
            Debug("Deferred query for Query[%lu:%lu:%lu] is missing predicate or dependency column; skipping",
                    query_md->query_seq_num, query_md->client_id, query_md->retry_version);
            continue;
        }

        // Destination (dependent-table) columns carrying the join predicate.
        const std::vector<std::string>* dest_cols_ptr = nullptr;
        std::vector<std::string> single_dest_col_vec;
        if (!dq.dependent_predicate_columns.empty()) {
            dest_cols_ptr = &dq.dependent_predicate_columns;
        } else {
            single_dest_col_vec = {dq.dependent_predicate_column};
            dest_cols_ptr = &single_dest_col_vec;
        }
        const std::vector<std::string>& dest_cols = *dest_cols_ptr;

        const size_t num_cols = std::min(dq.dependency_columns.size(), dest_cols.size());

        // Find the shard-key column index in dest_cols (matches dependent_predicate_column).
        int shard_key_col_idx = 0;
        for (size_t ci = 0; ci < dest_cols.size(); ++ci) {
            if (dest_cols[ci] == dq.dependent_predicate_column) {
                shard_key_col_idx = static_cast<int>(ci);
                break;
            }
        }

        // Per-column candidate names used to locate the dependency columns in payloads.
        std::vector<std::vector<std::string>> per_col_candidates(num_cols);
        for (size_t ci = 0; ci < num_cols; ++ci) {
            const std::string bare = StripQualifier(dq.dependency_columns[ci]);
            per_col_candidates[ci].push_back(bare);
            if (ci < dq.dependency_source_tables.size() && !dq.dependency_source_tables[ci].empty()) {
                per_col_candidates[ci].push_back(dq.dependency_source_tables[ci] + "." + bare);
            }
        }

        // ---- Preferred path: one point query per driving-result row. ----
        // For each row of the local driving payload, build a fully-bound point query
        // (every join column = that row's value) and route it to the owning shard.
        // The i-th driving row therefore lines up with the i-th point-query result,
        // which lets MergeJoinPayloads do a positional join instead of a nested one.
        bool used_point_query = false;
        if (single_deferred) {
            // Locate a local fragment payload that contains all dependency columns,
            // preferring the primary driving fragment (this_local_fragment).
            uint64_t driving_fid = 0;
            bool found_driving = false;
            std::vector<std::vector<std::string>> row_values;
            auto try_extract = [&](uint64_t fid, const std::string &payload) -> bool {
                std::vector<std::vector<std::string>> rv;
                if (ExtractPerRowColumnValues(payload, per_col_candidates, &rv)) {
                    driving_fid = fid;
                    row_values = std::move(rv);
                    found_driving = true;
                    return true;
                }
                return false;
            };
            auto it_primary = query_md->local_fragment_payloads.find(query_md->this_local_fragment);
            if (it_primary != query_md->local_fragment_payloads.end()) {
                try_extract(it_primary->first, it_primary->second);
            }
            if (!found_driving) {
                for (const auto &entry : query_md->local_fragment_payloads) {
                    if (try_extract(entry.first, entry.second)) break;
                }
            }

            if (found_driving) {
                used_point_query = true;
                aligned_built = true;
                aligned_driving_fid = driving_fid;
                auto it_name = query_md->local_fragment_table_names.find(driving_fid);
                aligned_driving_table =
                    (it_name != query_md->local_fragment_table_names.end()) ? it_name->second : std::string();
                aligned_deferred_table = dq.table_name;
                aligned_num_rows = row_values.size();

                // Build a fully-bound point query for one driving row.
                auto build_point_sql = [&](const std::vector<std::string>& vals) -> std::string {
                    std::ostringstream ss;
                    ss << "SELECT * FROM " << dq.table_name << " WHERE ";
                    for (size_t ci = 0; ci < num_cols; ++ci) {
                        if (ci > 0) ss << " AND ";
                        const std::string& v = vals[ci];
                        ss << dest_cols[ci] << " = ";
                        if (IsNumericLiteral(v)) ss << v;
                        else ss << "'" << EscapeSqlLiteral(v) << "'";
                    }
                    return ss.str();
                };

                size_t built_count = 0;
                for (size_t r = 0; r < row_values.size(); ++r) {
                    const auto& vals = row_values[r];
                    // A row with a NULL/empty join key cannot match in an inner join — skip it.
                    bool any_missing = false;
                    for (size_t ci = 0; ci < num_cols; ++ci) {
                        if (vals[ci].empty()) { any_missing = true; break; }
                    }
                    if (any_missing) continue;

                    const std::string point_sql = build_point_sql(vals);
                    const uint64_t shard = static_cast<uint64_t>((*part)(
                        dq.table_name, point_sql,
                        static_cast<uint64_t>(numShards), groupIdx, empty_txn_groups, false));
                    const uint64_t tgt = (shard == kAllShardsPartition)
                        ? static_cast<uint64_t>(groupIdx)
                        : shard % static_cast<uint64_t>(numGroups);
                    dispatch_list.push_back({tgt, point_sql, dq.table_name, static_cast<int64_t>(r)});
                    if (tgt != static_cast<uint64_t>(groupIdx)) all_local = false;
                    ++built_count;
                    Debug("Point query created: %s for shard %lu", point_sql.c_str(), tgt);
                }

                if (built_count == 0) {
                    // No point queries could be created from the driving rows → empty inner join.
                    Debug("Deferred query for table %s in Query[%lu:%lu:%lu] produced no point queries "
                            "(driving side empty / all join keys NULL); short-circuiting with empty result",
                            dq.table_name.c_str(),
                            query_md->query_seq_num, query_md->client_id, query_md->retry_version);
                    const std::string& root_query = query_md->fanout_root_query_cmd.empty()
                        ? query_md->query_cmd : query_md->fanout_root_query_cmd;
                    short_circuit_payload = BuildShortCircuitJoinPayload(root_query);
                    short_circuit_empty_join = true;
                    query_md->queryResultReply->mutable_result()->mutable_query_read_set()->Clear();
                    break;
                }
            }
        }

        if (used_point_query) continue;

        // ---- Fallback path: legacy value-set grouping (one query per shard). ----
        // 1. Collect per-column value sets from local fragment payloads.
        std::vector<std::set<std::string>> per_col_values(num_cols);
        for (size_t ci = 0; ci < num_cols; ++ci) {
            for (const auto &entry : query_md->local_fragment_payloads) {
                Debug("Collecting values for deferred query column '%s' from local fragment %lu with candidates %s",
                        dq.dependency_columns[ci].c_str(), entry.first, VectorToString(per_col_candidates[ci]).c_str());
                CollectColumnValuesFromPayload(entry.second, per_col_candidates[ci], &per_col_values[ci]);
            }
        }

        bool any_col_empty = false;
        for (const auto &vs : per_col_values) {
            if (vs.empty()) { any_col_empty = true; break; }
        }
        if (any_col_empty) {
            Debug("Deferred query for table %s in Query[%lu:%lu:%lu] has no dependency values — "
                    "join input is empty; short-circuiting with empty result",
                    dq.table_name.c_str(),
                    query_md->query_seq_num, query_md->client_id, query_md->retry_version);
            const std::string& root_query = query_md->fanout_root_query_cmd.empty()
                ? query_md->query_cmd : query_md->fanout_root_query_cmd;
            short_circuit_payload = BuildShortCircuitJoinPayload(root_query);
            short_circuit_empty_join = true;
            query_md->queryResultReply->mutable_result()->mutable_query_read_set()->Clear();
            break;
        }

        const std::vector<std::string> shard_key_vals_vec(
            per_col_values[shard_key_col_idx].begin(),
            per_col_values[shard_key_col_idx].end());

        // 2. Group shard-key values by target group via the partitioner.
        std::map<uint64_t, std::vector<std::string>> groups_to_shard_vals;
        part->GroupValuesByShard(dq.table_name, shard_key_vals_vec,
                                  static_cast<uint64_t>(numShards),
                                  static_cast<uint64_t>(numGroups),
                                  groups_to_shard_vals);

        // 3. Build SQL for a given shard-key subset; non-shard-key cols use the full set.
        auto build_sql = [&](const std::vector<std::string>& sk_vals) -> std::string {
            std::ostringstream ss;
            ss << "SELECT * FROM " << dq.table_name << " WHERE ";
            for (size_t ci = 0; ci < num_cols; ++ci) {
                if (ci > 0) ss << " AND ";
                const std::vector<std::string>* vp;
                std::vector<std::string> tmp;
                if (static_cast<int>(ci) == shard_key_col_idx) {
                    vp = &sk_vals;
                } else {
                    tmp.assign(per_col_values[ci].begin(), per_col_values[ci].end());
                    vp = &tmp;
                }
                if (vp->size() == 1) {
                    const auto& v = (*vp)[0];
                    ss << dest_cols[ci] << " = ";
                    if (IsNumericLiteral(v)) ss << v;
                    else ss << "'" << EscapeSqlLiteral(v) << "'";
                } else {
                    ss << "(";
                    bool first = true;
                    for (const auto& v : *vp) {
                        if (!first) ss << " OR ";
                        ss << dest_cols[ci] << " = ";
                        if (IsNumericLiteral(v)) ss << v;
                        else ss << "'" << EscapeSqlLiteral(v) << "'";
                        first = false;
                    }
                    ss << ")";
                }
            }
            Debug("Building sql fallback for query %s", ss.str().c_str());
            return ss.str();
        };

        // 4. Resolve target groups; accumulate into dispatch_list.
        const bool only_broadcast = (groups_to_shard_vals.size() == 1 &&
                                     groups_to_shard_vals.count(kAllShardsPartition));
        if (only_broadcast) {
            const std::string full_sql = build_sql(shard_key_vals_vec);
            const uint64_t shard = static_cast<uint64_t>((*part)(
                dq.table_name, full_sql,
                static_cast<uint64_t>(numShards), groupIdx, empty_txn_groups, false));
            const uint64_t tgt = (shard == kAllShardsPartition)
                ? static_cast<uint64_t>(groupIdx)
                : shard % static_cast<uint64_t>(numGroups);
            dispatch_list.push_back({tgt, full_sql, dq.table_name, -1});
            if (tgt != static_cast<uint64_t>(groupIdx)) all_local = false;
        } else {
            // Expand any residual kAllShardsPartition values to every group.
            if (groups_to_shard_vals.count(kAllShardsPartition)) {
                auto bcast = std::move(groups_to_shard_vals[kAllShardsPartition]);
                groups_to_shard_vals.erase(kAllShardsPartition);
                for (uint64_t g = 0; g < static_cast<uint64_t>(numGroups); ++g) {
                    for (const auto& v : bcast) groups_to_shard_vals[g].push_back(v);
                }
            }
            for (const auto& [tgt, sk_vals] : groups_to_shard_vals) {
                if (sk_vals.empty()) continue;
                dispatch_list.push_back({tgt, build_sql(sk_vals), dq.table_name, -1});
                if (tgt != static_cast<uint64_t>(groupIdx)) all_local = false;
            }
        }
    }

    // Empty-join short-circuit: one join side returned 0 rows → entire result is empty.
    if (short_circuit_empty_join) {
        query_md->local_fragment_payloads.clear();
        query_md->local_fragment_payloads[query_md->this_local_fragment] = std::move(short_circuit_payload);
        //TODO: Should we clear multi shard metadata? What if replica is inconsistent and we need to sync retry the query?        
        ClearMultiShardFanoutMetadata(query_md);
        query_md->forwarded_og_query = true;
        deferred_query_tracker.add(NowMonotonicMicros() - dispatch_deferred_start);
        return;
    }

    // All deferred queries resolve to the local shard: execute the original query
    // directly instead of decomposing + merging.  This avoids an unnecessary
    // split/merge round-trip when all relevant data is co-located on this shard.
    // TODO: For some queries, when they are first executed they are local
    // but on the sync path some fragments of the query may be remote.
    // Need to handle this on the sync path, but for now assume that the query
    // is fully local if it was fully local on the first execution.
    // if (all_local && !dispatch_list.empty()) {
    //     const std::string& root_query = query_md->fanout_root_query_cmd.empty()
    //         ? query_md->query_cmd : query_md->fanout_root_query_cmd;
    //     Debug("DispatchDeferredQueries: all deferred fragments local for "
    //             "Query[%lu:%lu:%lu] — executing original query directly %s",
    //             query_md->query_seq_num, query_md->client_id, query_md->retry_version,
    //             TruncateSqlForWarning(root_query).c_str());

    //     proto::ReadSet full_read_set;
    //     QueryReadSetMgr full_rsm(&full_read_set, groupIdx, query_md->useOptimisticTxId);

    //     std::string full_result = table_store->EagerExecAndSnapshot(
    //         root_query,
    //         query_md->ts,
    //         query_md->snapshot_mgr,
    //         full_rsm,
    //         params.query_params.snapshotPrepared_k);
    //     query_md->queryResultReply->mutable_result()->mutable_query_read_set()->Clear();
    //     AppendReadSet(
    //         query_md->queryResultReply->mutable_result()->mutable_query_read_set(),
    //         full_read_set);

    //     query_md->local_fragment_payloads.clear();
    //     query_md->local_fragment_payloads[query_md->this_local_fragment] = std::move(full_result);
    //     ClearMultiShardFanoutMetadata(query_md);
    //     query_md->forwarded_og_query = true;
    //     return;
    // }

    // Normal multi-shard dispatch: send each pre-built entry, recording the
    // driving-row -> fragment-id mapping for the positional merge.
    for (const auto& entry : dispatch_list) {
        //TODO: Optimize dispatch path by dispatching the dispatch_one function in threadpool?
        const uint64_t fid = dispatch_one(entry.target_group, entry.sql, entry.table_name);
        if (entry.driving_row >= 0) {
            query_md->point_query_row_to_fragments[static_cast<uint64_t>(entry.driving_row)].push_back(fid);
        }
    }
    query_md->start_dispatch_deferred_us = NowMonotonicMicros();

    // Commit per-row alignment metadata so the merge can join positionally.
    if (aligned_built && !query_md->point_query_row_to_fragments.empty()) {
        query_md->point_query_aligned = true;
        query_md->point_query_driving_table = aligned_driving_table;
        query_md->point_query_deferred_table = aligned_deferred_table;
        query_md->point_query_driving_fragment_id = aligned_driving_fid;
        query_md->point_query_num_rows = aligned_num_rows;
    }

    deferred_query_merge_tracker.add(NowMonotonicMicros() - dispatch_deferred_start);
}

} // namespace pequinstore

