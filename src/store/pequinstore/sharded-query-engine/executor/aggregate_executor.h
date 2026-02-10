#pragma once

#include "abstract_executor.h"
#include "../planner/aggregate_plan.h"
#include "../catalog/catalog.h"

namespace sharddb {
namespace executor {

class AggregateExecutor : public AbstractExecutor {
 public:
  AggregateExecutor(const planner::AggregatePlan* plan, catalog::Catalog* catalog)
      : AbstractExecutor(plan), plan_(plan), catalog_(catalog) {}

  ExecutionResult Execute(const QueryContext& context) override;

 private:
  const planner::AggregatePlan* plan_;
  catalog::Catalog* catalog_;
};

}  // namespace executor
}  // namespace sharddb
