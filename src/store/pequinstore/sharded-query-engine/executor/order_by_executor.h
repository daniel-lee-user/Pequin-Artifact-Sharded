#pragma once
#include "abstract_executor.h"
#include "../planner/order_by_plan.h"
#include "../catalog/catalog.h"

namespace sharddb {
namespace executor {

class OrderByExecutor : public AbstractExecutor {
 public:
  OrderByExecutor(const planner::OrderByPlan* plan, catalog::Catalog* catalog)
      : AbstractExecutor(plan), plan_(plan), catalog_(catalog) {}

  ExecutionResult Execute(const QueryContext& context) override;

 private:
  const planner::OrderByPlan* plan_;
  catalog::Catalog* catalog_;
};

}  // namespace executor
}  // namespace sharddb
