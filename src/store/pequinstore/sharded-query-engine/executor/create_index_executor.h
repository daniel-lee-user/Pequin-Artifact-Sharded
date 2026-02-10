#pragma once
#include "abstract_executor.h"
#include "../planner/create_index_plan.h"
#include "../catalog/catalog.h"

namespace sharddb {
namespace executor {

class CreateIndexExecutor : public AbstractExecutor {
 public:
  CreateIndexExecutor(const planner::CreateIndexPlan* plan, catalog::Catalog* catalog)
      : AbstractExecutor(plan), plan_(plan), catalog_(catalog) {}

  ExecutionResult Execute(const QueryContext& context) override;

 private:
  const planner::CreateIndexPlan* plan_;
  catalog::Catalog* catalog_;
};

}  // namespace executor
}  // namespace sharddb
