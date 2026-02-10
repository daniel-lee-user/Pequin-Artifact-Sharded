#pragma once
#include "abstract_executor.h"
#include "../planner/limit_plan.h"
#include "../catalog/catalog.h"

namespace sharddb {
namespace executor {

class LimitExecutor : public AbstractExecutor {
 public:
  LimitExecutor(const planner::LimitPlan* plan, catalog::Catalog* catalog)
      : AbstractExecutor(plan), plan_(plan), catalog_(catalog) {}

  ExecutionResult Execute(const QueryContext& context) override;

 private:
  const planner::LimitPlan* plan_;
  catalog::Catalog* catalog_;
};

}  // namespace executor
}  // namespace sharddb
