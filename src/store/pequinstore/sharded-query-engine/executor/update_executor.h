#pragma once
#include "abstract_executor.h"
#include "../planner/update_plan.h"
#include "../catalog/catalog.h"

namespace sharddb {
namespace executor {

class UpdateExecutor : public AbstractExecutor {
 public:
  UpdateExecutor(const planner::UpdatePlan* plan, catalog::Catalog* catalog)
      : AbstractExecutor(plan), plan_(plan), catalog_(catalog) {}

  ExecutionResult Execute(const QueryContext& context) override;

 private:
  const planner::UpdatePlan* plan_;
  catalog::Catalog* catalog_;
  
  // Helper methods for different update modes
  ExecutionResult ExecutePredicateUpdate(const QueryContext& context,
                                         catalog::TableEntry* table_entry);
  ExecutionResult ExecuteKeyBasedUpdate(const QueryContext& context,
                                         catalog::TableEntry* table_entry);
  ExecutionResult ExecuteUpdateAllRows(const QueryContext& context,
                                        catalog::TableEntry* table_entry);
};

}  // namespace executor
}  // namespace sharddb
