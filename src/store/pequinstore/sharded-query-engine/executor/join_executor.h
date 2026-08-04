#pragma once
#include "abstract_executor.h"
#include "scan_result_materializer.h"
#include "../planner/join_plan.h"
#include "../catalog/catalog.h"
#include <set>

namespace sharddb {
namespace executor {

/**
 * Join executor — an index nested-loop join over N tables.
 *
 * Tables are joined in plan order (table1, table2, then the extra children).
 * The first table is scanned once; every subsequent table is scanned per
 * candidate tuple, with the join keys of the already-chosen rows pushed into
 * its scan predicate.  When those bound columns are covered by an index the
 * scan becomes a point/prefix probe; otherwise the table is scanned once and
 * the materialised rows are looped over instead.
 *
 * Outer joins (LEFT/RIGHT/FULL) are always two-table and need null-extension,
 * so they run a plain nested loop over both materialised sides.
 */
class JoinExecutor : public AbstractExecutor {
 public:
  JoinExecutor(const planner::JoinPlan* plan, catalog::Catalog* catalog)
      : AbstractExecutor(plan), plan_(plan), catalog_(catalog) {}

  ExecutionResult Execute(const QueryContext& context) override;

 private:
  const planner::JoinPlan* plan_;
  catalog::Catalog* catalog_;
};

}  // namespace executor
}  // namespace sharddb
