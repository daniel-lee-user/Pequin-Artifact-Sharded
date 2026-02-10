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
};

}  // namespace executor
}  // namespace sharddb
