#pragma once
#include "abstract_executor.h"
#include "../planner/delete_plan.h"
#include "../catalog/catalog.h"

namespace sharddb {
namespace executor {

class DeleteExecutor : public AbstractExecutor {
 public:
  DeleteExecutor(const planner::DeletePlan* plan, catalog::Catalog* catalog)
      : AbstractExecutor(plan), plan_(plan), catalog_(catalog) {}

  ExecutionResult Execute(const QueryContext& context) override;

 private:
  const planner::DeletePlan* plan_;
  catalog::Catalog* catalog_;
};

}  // namespace executor
}  // namespace sharddb
