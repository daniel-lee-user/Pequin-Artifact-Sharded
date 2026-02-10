#pragma once
#include "abstract_executor.h"
#include "../planner/insert_plan.h"
#include "../catalog/catalog.h"

namespace sharddb {
namespace executor {

class InsertExecutor : public AbstractExecutor {
 public:
  InsertExecutor(const planner::InsertPlan* plan, catalog::Catalog* catalog)
      : AbstractExecutor(plan), plan_(plan), catalog_(catalog) {}

  ExecutionResult Execute(const QueryContext& context) override;

 private:
  const planner::InsertPlan* plan_;
  catalog::Catalog* catalog_;
};

}  // namespace executor
}  // namespace sharddb
