#pragma once
#include "abstract_executor.h"
#include "../planner/join_plan.h"
#include "../catalog/catalog.h"
#include <set>

namespace sharddb {
namespace executor {

class JoinExecutor : public AbstractExecutor {
 public:
  JoinExecutor(const planner::JoinPlan* plan, catalog::Catalog* catalog)
      : AbstractExecutor(plan), plan_(plan), catalog_(catalog) {}

  ExecutionResult Execute(const QueryContext& context) override;

 private:
  const planner::JoinPlan* plan_;
  catalog::Catalog* catalog_;
  
  // Helper method to create child executors (for filtered scans)
  std::unique_ptr<AbstractExecutor> CreateChildExecutor(const planner::AbstractPlan* child_plan);
  
  // Helper method to evaluate join predicate on two rows from different tables
  bool EvaluateJoinPredicate(
      const storage::Row* left_row,
      const storage::Row* right_row,
      const catalog::TableSchema* left_schema,
      const catalog::TableSchema* right_schema,
      const std::string& left_table_name,
      const std::string& right_table_name,
      const planner::PredicateExpression* predicate);
};

}  // namespace executor
}  // namespace sharddb
