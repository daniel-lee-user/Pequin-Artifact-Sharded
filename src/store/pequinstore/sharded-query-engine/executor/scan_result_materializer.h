#pragma once
#include "execution_result.h"
#include "../catalog/catalog.h"
#include "../storage/table/row.h"
#include "../storage/table/row_key_utils.h"
#include "predicate_evaluator.h"
#include <vector>
#include <string>

namespace sharddb {
namespace executor {

/// Shared row representation used by all join algorithm implementations.
/// Pairs a primary key (for the join result) with a pointer to the row data.
struct JoinRowData {
  std::string primary_key;
  const storage::Row* row_ptr;
  std::shared_ptr<const storage::Row> row_holder;  // keeps Row alive across concurrent writes
};

/**
 * Converts scan ExecutionResults into JoinRowData vectors that join
 * algorithms can operate on directly.
 *
 * Two materialisation paths:
 *   1. From a child executor's ExecutionResult (row pointers, needs PK computation)
 *   2. From a direct table walk with an inline predicate filter (legacy fallback)
 */
class ScanResultMaterializer {
 public:
  /**
   * Execute a child scan plan and materialise its results into JoinRowData.
   *
   * The child executor (SeqScan / IndexScan) returns row pointers in
   * ExecutionResult::result_rows.  This method recomputes the primary key
   * for each row using the table's PK column spec + SerializeKey, so the
   * join executor can build JoinTuples keyed by PK.
   *
   * @param result      The ExecutionResult from the child executor
   * @param table_entry The catalog entry for the scanned table (provides PK cols + schema)
   * @param out         Output vector of JoinRowData
   */
  static void Materialize(
      const ExecutionResult& result,
      catalog::TableEntry* table_entry,
      std::vector<JoinRowData>& out) {

    const auto* schema = table_entry->GetSchema();
    const auto& pk_cols = table_entry->GetPrimaryKeyColumns();

    out.reserve(out.size() + result.result_rows.size());
    for (const auto& rr : result.result_rows) {
      if (!rr.row_ptr) {Panic("row is not row_ptr"); continue;}  // skip value-based rows (shouldn't happen from scans)
      std::string pk = storage::SerializeKey(*rr.row_ptr, schema, pk_cols);
      out.push_back({std::move(pk), rr.row_ptr, rr.row_holder});
    }
  }

  /**
   * Walk the table directly with an optional predicate filter and collect
   * JoinRowData.  This is the legacy fallback path used when no child plan
   * is available (e.g. explicit JOIN syntax without predicate decomposition).
   *
   * @param table          The storage table to scan
   * @param schema         Schema of the table
   * @param version_id     Version for MVCC visibility
   * @param include_purged Whether to include purged row versions
   * @param filter         Optional single-table predicate (nullptr = no filter)
   * @param out            Output vector of JoinRowData
   */
  static void MaterializeFromTable(
      storage::Table* table,
      const catalog::TableSchema* schema,
      const VersionId& version_id,
      bool include_purged,
      const planner::PredicateExpression* filter,
      std::vector<JoinRowData>& out) {

    table->ForEachRow(version_id, [&](const std::string& key, std::shared_ptr<const storage::Row> row) {
      if (!filter || PredicateEvaluator::Evaluate(row.get(), schema, filter)) {
        out.push_back({key, row.get(), row});
      }
    }, include_purged);
  }
};

}  // namespace executor
}  // namespace sharddb
