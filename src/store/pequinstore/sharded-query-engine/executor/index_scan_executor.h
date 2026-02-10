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
};

}  // namespace executor
}  // namespace sharddb
