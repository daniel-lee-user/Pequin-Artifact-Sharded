#pragma once
#include "abstract_executor.h"
#include "../planner/drop_plan.h"
#include "../catalog/catalog.h"

namespace sharddb {
namespace executor {

class DropExecutor : public AbstractExecutor {
 public:
  DropExecutor(const planner::DropPlan* plan, catalog::Catalog* catalog)
      : AbstractExecutor(plan), plan_(plan), catalog_(catalog) {}

  ExecutionResult Execute(const QueryContext& context) override;

 private:
  const planner::DropPlan* plan_;
  catalog::Catalog* catalog_;
};

}  // namespace executor
}  // namespace sharddb
