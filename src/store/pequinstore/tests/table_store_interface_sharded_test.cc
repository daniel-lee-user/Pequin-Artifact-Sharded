#include <cstddef>
#include <iostream>
#include <ostream>
#include <string>
#include <thread>
#include <vector>

#include "lib/assert.h"
#include "store/common/timestamp.h"
#include "store/pequinstore/common.h"

#include "store/common/query_result/query_result.h"
#include "store/common/query_result/query_result_proto_builder.h"
#include "store/common/query_result/query_result_proto_wrapper.h"
#include "store/pequinstore/table_store_interface.h"
#include "store/pequinstore/table_store_interface_sharded.h"

#include "store/benchmark/async/json_table_writer.h"
#include "store/pequinstore/sql_interpreter.h"
#include "store/common/partitioner.h"

using namespace pequinstore;

// Helper: Register a default (single-shard) partitioner on the table store.
// Required for sql_interpreter.GenerateTableWriteStatement() which asserts a
// non-null partitioner.
static DefaultSQLPartitioner default_sql_partitioner;
void RegisterDefaultPartitioner(TableStore *store) {
  store->sql_interpreter.RegisterPartitioner(&default_sql_partitioner,
                                             /*num_shards=*/1,
                                             /*num_groups=*/1,
                                             /*groupIdx=*/0);
}

void test_read_query() {
  //
  Timestamp one(1, 1);
  Timestamp pesto_timestamp(4, 6);
  Timestamp five(5, 8);
  pequinstore::proto::ReadSet read_set_one;
  pequinstore::QueryReadSetMgr query_read_set_mgr_one(&read_set_one, 1, false);

  // Table Write 1: Write row
  Timestamp toy_ts_c(10, 12);
  pequinstore::proto::CommittedProof *real_proof =
      new pequinstore::proto::CommittedProof();
  real_proof->mutable_txn()->set_client_id(one.getID());
  real_proof->mutable_txn()->set_client_seq_num(one.getTimestamp());
  one.serialize(real_proof->mutable_txn()->mutable_timestamp());
  TableWrite &table_write =
      (*real_proof->mutable_txn()->mutable_table_writes())["test"];

  RowUpdates *row1 = table_write.add_rows();
  row1->add_column_values("24");
  row1->add_column_values("63");

  // Table Write 2:
  pequinstore::proto::CommittedProof *real_proof2 =
      new pequinstore::proto::CommittedProof();
  real_proof2->mutable_txn()->set_client_id(five.getID());
  real_proof2->mutable_txn()->set_client_seq_num(five.getTimestamp());
  five.serialize(real_proof2->mutable_txn()->mutable_timestamp());

  TableWrite &table_write2 =
      (*real_proof2->mutable_txn()->mutable_table_writes())["test"];

  RowUpdates *row2 = table_write2.add_rows();
  row2->add_column_values("24");
  row2->add_column_values("225");

  // Table Write 3:
  pequinstore::proto::CommittedProof *real_proof3 =
      new pequinstore::proto::CommittedProof();
  real_proof3->mutable_txn()->set_client_id(toy_ts_c.getID());
  real_proof3->mutable_txn()->set_client_seq_num(toy_ts_c.getTimestamp());
  toy_ts_c.serialize(real_proof3->mutable_txn()->mutable_timestamp());

  TableWrite &table_write3 =
      (*real_proof3->mutable_txn()->mutable_table_writes())["test"];

  RowUpdates *row3 = table_write3.add_rows();
  row3->add_column_values("24");
  row3->add_column_values("375");

  // Table Write 4: Deletion of 2
  pequinstore::proto::CommittedProof *real_proof4 =
      new pequinstore::proto::CommittedProof();
  real_proof4->mutable_txn()->set_client_id(pesto_timestamp.getID());
  real_proof4->mutable_txn()->set_client_seq_num(pesto_timestamp.getTimestamp());
  pesto_timestamp.serialize(real_proof4->mutable_txn()->mutable_timestamp());

  TableWrite &table_write4 =
      (*real_proof4->mutable_txn()->mutable_table_writes())["test"];

  RowUpdates *row4 = table_write4.add_rows();
  row4->add_column_values("24");
  row4->add_column_values("225");
  row4->set_deletion(true);

  // setup
  static std::string file_name = "sharded_test";
  // Create desired registry via table writer.
  std::string table_name = "test";
  std::vector<std::pair<std::string, std::string>> column_names_and_types;
  std::vector<uint32_t> primary_key_col_idx;

  TableWriter table_writer(file_name);

  // Table1:
  table_name = "test";
  column_names_and_types.push_back(std::make_pair("a", "INT"));
  column_names_and_types.push_back(std::make_pair("b", "INT"));
  primary_key_col_idx.push_back(0);
  table_writer.add_table(table_name, column_names_and_types,
                         primary_key_col_idx);
  // Write Tables to JSON
  table_writer.flush();

  pequinstore::TableStore *table_store = new pequinstore::ShardedTableStore();
  RegisterDefaultPartitioner(table_store);
  pequinstore::proto::Write write;
  pequinstore::proto::CommittedProof committed_proof;
  std::string table_registry = file_name + "-tables-schema.json";
  table_store->RegisterTableSchema(table_registry);
  table_store->ExecRaw("CREATE TABLE test(a INT, b INT, PRIMARY KEY(a));");

  table_store->ApplyTableWrite("test", table_write, one, "random", real_proof,
                               true);

  table_store->ApplyTableWrite("test", table_write4, pesto_timestamp, "random",
                               real_proof4, true);

  table_store->ApplyTableWrite("test", table_write3, toy_ts_c, "random",
                               real_proof3, true);

  table_store->ApplyTableWrite("test", table_write2, five, "random",
                               real_proof2, true);

  std::string enc_primary_key = "test//24";

  std::string result = table_store->ExecReadQuery("SELECT * FROM test;", five,
                                                  query_read_set_mgr_one);

  sql::QueryResultProtoWrapper *p_queryResult =
      new sql::QueryResultProtoWrapper(result);
  std::cerr << "Got res" << std::endl;
  std::cerr << "IS empty?: " << (p_queryResult->empty()) << std::endl;
  std::cerr << "num cols:" << (p_queryResult->num_columns()) << std::endl;
  std::cerr << "num rows written:" << (p_queryResult->rows_affected())
            << std::endl;
  std::cerr << "num rows read:" << (p_queryResult->size()) << std::endl;

  if (!p_queryResult->empty()) {
    for (int j = 0; j < p_queryResult->size(); ++j) {
      std::cerr << "Read row " << j << " : ";
      for (int i = 0; i < p_queryResult->num_columns(); ++i) {
        std::string val = p_queryResult->get(j, i);
        std::cerr << "Col " << i << ": " << val << "; ";
      }
      std::cerr << std::endl;
    }
  }

  delete p_queryResult;
  delete table_store;
  delete real_proof;
  delete real_proof2;
  delete real_proof3;
  delete real_proof4;
}

void ReadFromStore(TableStore *table_store) {

  Timestamp toy_ts_c(10, 12);

  pequinstore::proto::ReadSet read_set_one;
  pequinstore::QueryReadSetMgr query_read_set_mgr_one(&read_set_one, 1, false);

  std::string result =
      table_store->ExecReadQuery("SELECT * FROM test WHERE a >= 8 OR a <= 0;",
                                 toy_ts_c, query_read_set_mgr_one);

  sql::QueryResultProtoBuilder queryResultBuilder;
  queryResultBuilder.add_column("a");
  queryResultBuilder.add_column("b");

  // Expected rows at timestamp (10,12) matching WHERE a >= 8 OR a <= 0:
  //   (0, 0) written at ts2, and (8, 9) written at ts3/4/6.
  //   (9, 0) was written at ts14 which is > 10, so it's invisible.
  // Rows are sorted by primary key (a) ascending.
  {
    RowProto *row = queryResultBuilder.new_row();
    std::string v0 = "0", v1 = "0";
    queryResultBuilder.AddToRow(row, v0);
    queryResultBuilder.AddToRow(row, v1);
  }
  {
    RowProto *row = queryResultBuilder.new_row();
    std::string v0 = "8", v1 = "9";
    queryResultBuilder.AddToRow(row, v0);
    queryResultBuilder.AddToRow(row, v1);
  }

  std::string expected = queryResultBuilder.get_result(false)->SerializeAsString();

  // Print out result
  sql::QueryResultProtoWrapper *p_queryResult =
      new sql::QueryResultProtoWrapper(result);
  std::cerr << "Got res" << std::endl;
  std::cerr << "IS empty?: " << (p_queryResult->empty()) << std::endl;
  std::cerr << "num cols:" << (p_queryResult->num_columns()) << std::endl;
  std::cerr << "num rows written:" << (p_queryResult->rows_affected())
            << std::endl;
  std::cerr << "num rows read:" << (p_queryResult->size()) << std::endl;

  if (!p_queryResult->empty()) {
    for (int j = 0; j < p_queryResult->size(); ++j) {
      std::cerr << "Read row " << j << " : ";
      for (int i = 0; i < p_queryResult->num_columns(); ++i) {
        std::string val = p_queryResult->get(j, i);
        std::cerr << " Col " << i << ": " << val << ";";
      }
      std::cerr << std::endl;
    }
  }

  delete p_queryResult;

  UW_ASSERT_EQ(expected, result);
}

void WriteToTable(TableStore *table_store, Timestamp toy_ts_c_1, int i, int j) {
  pequinstore::proto::CommittedProof *real_proof =
      new pequinstore::proto::CommittedProof();
  real_proof->mutable_txn()->set_client_id(toy_ts_c_1.getID());
  real_proof->mutable_txn()->set_client_seq_num(toy_ts_c_1.getTimestamp());
  toy_ts_c_1.serialize(real_proof->mutable_txn()->mutable_timestamp());
  TableWrite &table_write =
      (*real_proof->mutable_txn()->mutable_table_writes())["test"];

  RowUpdates *row1 = table_write.add_rows();
  row1->add_column_values(std::to_string(i));
  row1->add_column_values(std::to_string(j));

  table_store->ApplyTableWrite("test", table_write, toy_ts_c_1, "random",
                               real_proof, true);

  delete real_proof;
}

void test_committed_table_write() {

  Timestamp pesto_timestamp(4, 6);

  static std::string file_name = "sharded_sql_interpreter_test_registry";
  // Create desired registry via table writer.
  std::string table_name = "test";
  std::vector<std::pair<std::string, std::string>> column_names_and_types;
  std::vector<uint32_t> primary_key_col_idx;

  TableWriter table_writer(file_name);

  // Table1:
  table_name = "test";
  column_names_and_types.push_back(std::make_pair("a", "INT"));
  column_names_and_types.push_back(std::make_pair("b", "INT"));
  primary_key_col_idx.push_back(0);
  table_writer.add_table(table_name, column_names_and_types,
                         primary_key_col_idx);
  // Write Tables to JSON
  table_writer.flush();

  pequinstore::proto::Write write;
  pequinstore::proto::CommittedProof committed_proof;
  std::string table_registry = file_name + "-tables-schema.json";
  std::cerr << "Pre register" << std::endl;
  std::cerr << "Post register" << std::endl;

  // Write a 100 writes
  Timestamp toy_ts_c(10, 12);
  Timestamp toy_ts_c_1(20, 20);
  size_t num_writes = 1;
  size_t num_overwrites = 1;

  std::cerr << "num cores is " << std::thread::hardware_concurrency()
            << std::endl;

  pequinstore::TableStore *table_store1 =
      new pequinstore::ShardedTableStore();
  RegisterDefaultPartitioner(table_store1);
  table_store1->RegisterTableSchema(table_registry);
  table_store1->ExecRaw("CREATE TABLE test(a INT, b INT, PRIMARY KEY(a));");

  std::vector<std::thread> threads;

  for (size_t i = 0; i < num_overwrites; i++) {
    // Could add threaded writes here if desired
  }

  for (auto &th : threads) {
    th.join();
  }

  pequinstore::proto::CommittedProof *real_proof =
      new pequinstore::proto::CommittedProof();
  real_proof->mutable_txn()->set_client_id(toy_ts_c_1.getID());
  real_proof->mutable_txn()->set_client_seq_num(toy_ts_c_1.getTimestamp());
  toy_ts_c_1.serialize(real_proof->mutable_txn()->mutable_timestamp());
  TableWrite &table_write =
      (*real_proof->mutable_txn()->mutable_table_writes())["test"];

  RowUpdates *row1 = table_write.add_rows();
  row1->add_column_values(std::to_string(10));
  row1->add_column_values(std::to_string(100));

  ReadFromStore(table_store1);

  delete real_proof;
  delete table_store1;
}

void test_read_predicate() {

  Timestamp pesto_timestamp(4, 6);
  pequinstore::proto::ReadSet read_set_one;
  pequinstore::QueryReadSetMgr query_read_set_mgr_one(&read_set_one, 1, false);

  Timestamp toy_ts_c(10, 12);

  static std::string file_name = "sharded_sql_interpreter_test_registry";
  // Create desired registry via table writer.
  std::string table_name = "test";
  std::vector<std::pair<std::string, std::string>> column_names_and_types;
  std::vector<uint32_t> primary_key_col_idx;

  TableWriter table_writer(file_name);

  // Table1:
  table_name = "test";
  column_names_and_types.push_back(std::make_pair("a", "INT"));
  column_names_and_types.push_back(std::make_pair("b", "INT"));
  primary_key_col_idx.push_back(0);
  table_writer.add_table(table_name, column_names_and_types,
                         primary_key_col_idx);
  // Write Tables to JSON
  table_writer.flush();

  pequinstore::TableStore *table_store = new pequinstore::ShardedTableStore();
  RegisterDefaultPartitioner(table_store);
  pequinstore::proto::Write write;
  pequinstore::proto::CommittedProof committed_proof;
  std::string table_registry = file_name + "-tables-schema.json";
  table_store->RegisterTableSchema(table_registry);
  table_store->ExecRaw("CREATE TABLE test(a INT, b INT, PRIMARY KEY(a));");

  size_t num_writes = 2;
  size_t num_overwrites = 1;

  for (size_t i = 0; i < num_writes; i++) {
    pequinstore::proto::CommittedProof *real_proof =
        new pequinstore::proto::CommittedProof();
    real_proof->mutable_txn()->set_client_id(pesto_timestamp.getID());
    real_proof->mutable_txn()->set_client_seq_num(
        pesto_timestamp.getTimestamp());
    pesto_timestamp.serialize(real_proof->mutable_txn()->mutable_timestamp());
    TableWrite &table_write =
        (*real_proof->mutable_txn()->mutable_table_writes())["test"];

    RowUpdates *row1 = table_write.add_rows();
    row1->add_column_values(std::to_string(i));
    row1->add_column_values(std::to_string(i));

    table_store->ApplyTableWrite("test", table_write, pesto_timestamp, "random",
                                 real_proof, true);
    delete real_proof;
  }

  for (size_t i = 0; i < num_overwrites; i++) {
    pequinstore::proto::CommittedProof *real_proof =
        new pequinstore::proto::CommittedProof();
    real_proof->mutable_txn()->set_client_id(toy_ts_c.getID());
    real_proof->mutable_txn()->set_client_seq_num(toy_ts_c.getTimestamp());
    toy_ts_c.serialize(real_proof->mutable_txn()->mutable_timestamp());
    TableWrite &table_write =
        (*real_proof->mutable_txn()->mutable_table_writes())["test"];

    RowUpdates *row1 = table_write.add_rows();
    row1->add_column_values(std::to_string(i));
    row1->add_column_values(std::to_string(i + 34));

    table_store->ApplyTableWrite("test", table_write, toy_ts_c, "random",
                                 real_proof, false);
    delete real_proof;
  }

  std::string enc_primary_key = "test//24";
  std::cerr << "End of queryexec test" << std::endl;

  std::string result = table_store->ExecReadQuery(
      "SELECT * FROM test WHERE a=0;", pesto_timestamp, query_read_set_mgr_one);

  // Print out result
  sql::QueryResultProtoWrapper *p_queryResult =
      new sql::QueryResultProtoWrapper(result);
  std::cerr << "Got res" << std::endl;
  std::cerr << "IS empty?: " << (p_queryResult->empty()) << std::endl;
  std::cerr << "num cols:" << (p_queryResult->num_columns()) << std::endl;
  std::cerr << "num rows written:" << (p_queryResult->rows_affected())
            << std::endl;
  std::cerr << "num rows read:" << (p_queryResult->size()) << std::endl;

  if (!p_queryResult->empty()) {
    for (int j = 0; j < p_queryResult->size(); ++j) {
      std::cerr << "Read row " << j << " : ";
      for (int i = 0; i < p_queryResult->num_columns(); ++i) {
        std::string val = p_queryResult->get(j, i);
        std::cerr << "Col " << i << ": " << val << "; ";
      }
      std::cerr << std::endl;
    }
  }

  delete p_queryResult;
  delete table_store;
}

void test_rw_sql() {

  Timestamp pesto_timestamp(4, 6);

  static std::string file_name = "sharded_sql_interpreter_test_registry";
  // Create desired registry via table writer.
  std::string table_name = "test";
  std::vector<std::pair<std::string, std::string>> column_names_and_types;
  std::vector<uint32_t> primary_key_col_idx;

  TableWriter table_writer(file_name);

  // Table1:
  table_name = "test";
  column_names_and_types.push_back(std::make_pair("a", "INT"));
  column_names_and_types.push_back(std::make_pair("b", "INT"));
  primary_key_col_idx.push_back(0);
  table_writer.add_table(table_name, column_names_and_types,
                         primary_key_col_idx);
  // Write Tables to JSON
  table_writer.flush();

  pequinstore::proto::Write write;
  pequinstore::proto::CommittedProof committed_proof;
  std::string table_registry = file_name + "-tables-schema.json";
  std::cerr << "Pre register" << std::endl;
  std::cerr << "Post register" << std::endl;

  // Write a 100 writes
  Timestamp toy_ts_c(10, 12);
  Timestamp toy_ts_c_1(20, 20);
  size_t num_writes = 1;
  size_t num_overwrites = 1;

  std::cerr << "num cores is " << std::thread::hardware_concurrency()
            << std::endl;

  pequinstore::TableStore *table_store1 =
      new pequinstore::ShardedTableStore();
  RegisterDefaultPartitioner(table_store1);
  table_store1->RegisterTableSchema(table_registry);
  table_store1->ExecRaw("CREATE TABLE test(a INT, b INT, PRIMARY KEY(a));");

  Timestamp timestamp1(1, 0);
  Timestamp timestamp2(2, 0);
  Timestamp timestamp3(3, 0);
  Timestamp timestamp4(4, 0);
  Timestamp timestamp5(5, 0);
  Timestamp timestamp6(6, 0);
  Timestamp timestamp7(7, 0);
  Timestamp timestamp8(8, 0);
  Timestamp timestamp9(9, 0);
  Timestamp timestamp10(10, 0);
  Timestamp timestamp11(11, 0);
  Timestamp timestamp12(12, 0);
  Timestamp timestamp13(13, 0);
  Timestamp timestamp14(14, 0);

  WriteToTable(table_store1, timestamp1, 6, 7);

  WriteToTable(table_store1, timestamp2, 0, 0);

  WriteToTable(table_store1, timestamp3, 8, 9);

  WriteToTable(table_store1, timestamp4, 8, 9);

  WriteToTable(table_store1, timestamp5, 3, 5);

  WriteToTable(table_store1, timestamp6, 8, 9);

  WriteToTable(table_store1, timestamp7, 5, 7);

  WriteToTable(table_store1, timestamp8, 5, 6);

  WriteToTable(table_store1, timestamp9, 1, 2);

  WriteToTable(table_store1, timestamp10, 7, 7);

  WriteToTable(table_store1, timestamp11, 3, 3);

  WriteToTable(table_store1, timestamp12, 3, 5);

  WriteToTable(table_store1, timestamp13, 6, 8);

  WriteToTable(table_store1, timestamp14, 9, 0);

  ReadFromStore(table_store1);

  delete table_store1;
}

int main() {
  test_read_query();
  // test_committed_table_write(); // Incomplete test (no writes applied before read)
  test_read_predicate();
  test_rw_sql();
  return 0;
}
