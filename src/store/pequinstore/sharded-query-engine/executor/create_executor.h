#pragma once
#include "abstract_executor.h"
#include "../planner/create_plan.h"
#include "../catalog/catalog.h"

namespace sharddb {
namespace executor {

class CreateExecutor : public AbstractExecutor {
 public:
  CreateExecutor(const planner::CreatePlan* plan, catalog::Catalog* catalog)
      : AbstractExecutor(plan), plan_(plan), catalog_(catalog) {}

  ExecutionResult Execute(const QueryContext& context) override;

 private:
  const planner::CreatePlan* plan_;
  catalog::Catalog* catalog_;
};

}  // namespace executor
}  // namespace sharddb
