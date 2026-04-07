#pragma once
#include "abstract_executor.h"
#include "../planner/index_scan_plan.h"
#include "../planner/seq_scan_plan.h"
#include "../planner/join_plan.h"
#include "../catalog/catalog.h"

namespace sharddb {

namespace executor {

// Forward declarations for circular dependency
class SeqScanExecutor;
class JoinExecutor;

class IndexScanExecutor : public AbstractExecutor {
 public:
  IndexScanExecutor(const planner::IndexScanPlan* plan, catalog::Catalog* catalog)
      : AbstractExecutor(plan), plan_(plan), catalog_(catalog) {}

  ExecutionResult Execute(const QueryContext& context) override;

 private:
  const planner::IndexScanPlan* plan_;
  catalog::Catalog* catalog_;
  
  // Helper to execute with a child plan (e.g., filtering JOIN results)
  ExecutionResult ExecuteWithChild(const QueryContext& context, const planner::AbstractPlan* child_plan);

  // ---------- Shared helpers for all scan modes ----------

  // Encode a row's primary-key columns into a string for the read set.
  static std::string EncodeRowPK(const storage::Row* row,
                                 const std::string& table_name,
                                 const std::vector<uint32_t>& pk_columns);

  // Walk version chains for a set of primary keys, handling the three context
  // modes (FindSnapshot, MaterializedSnapshot, Normal) in a single code path.
  // `primary_keys` may contain a single key (PK lookup) or many (index scan).
  // Returns the collected matching rows.
  void CollectRows(
      const QueryContext& context,
      storage::Table* table,
      const catalog::TableSchema* schema,
      const planner::PredicateExpression* predicate,
      const std::string& table_name,
      const std::vector<uint32_t>& pk_columns,
      const std::vector<std::string>& primary_keys,
      const VersionId& version_id,
      std::vector<std::shared_ptr<const storage::Row>>& out_rows);
};

}  // namespace executor
}  // namespace sharddb
