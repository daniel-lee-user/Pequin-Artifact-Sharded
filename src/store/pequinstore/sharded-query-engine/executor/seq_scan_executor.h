#pragma once
#include "abstract_executor.h"
#include "../planner/seq_scan_plan.h"
#include "../planner/index_scan_plan.h"
#include "../planner/join_plan.h"
#include "../catalog/catalog.h"
#include <vector>

namespace sharddb {

namespace executor {

// Forward declarations for circular dependency
class IndexScanExecutor;
class JoinExecutor;

class SeqScanExecutor : public AbstractExecutor {
 public:
  SeqScanExecutor(const planner::SeqScanPlan* plan, catalog::Catalog* catalog)
      : AbstractExecutor(plan), plan_(plan), catalog_(catalog) {}

  ExecutionResult Execute(const QueryContext& context) override;

 private:
  const planner::SeqScanPlan* plan_;
  catalog::Catalog* catalog_;
  
  // Helper to execute with a child plan (e.g., filtering JOIN results)
  ExecutionResult ExecuteWithChild(const QueryContext& context, const planner::AbstractPlan* child_plan);

  // ---------- Shared helpers for deduplication ----------

  // Evaluate the plan's predicate against a row. Returns true if the row
  // matches (or if there is no predicate).
  bool EvaluatePredicate(const storage::Row* row,
                         const catalog::TableSchema* schema) const;

  // Encode a row's primary-key columns into a string for the read set.
  static std::string EncodeRowPK(const storage::Row* row,
                                 const std::string& table_name,
                                 const std::vector<uint32_t>& pk_columns);

  // If a matching row passes the predicate, push it to out_rows and manage
  // the read set + dependency set.  Returns true if the row was added.
  bool AddMatchingRow(const std::shared_ptr<const storage::Row>& row,
                      const catalog::TableSchema* schema,
                      const std::string& table_name,
                      const std::vector<uint32_t>& pk_columns,
                      pequinstore::QueryReadSetMgr* read_set_mgr,
                      std::vector<std::shared_ptr<const storage::Row>>& out_rows) const;
};

}  // namespace executor
}  // namespace sharddb
