#pragma once
#include <memory>
#include "../planner/abstract_plan.h"
#include "../common/query_context.h"
#include "execution_result.h"

namespace sharddb {
namespace executor {

class AbstractExecutor {
 public:
  explicit AbstractExecutor(const planner::AbstractPlan* plan) : plan_(plan) {}
  virtual ~AbstractExecutor() = default;

  // Main entry point - now returns ExecutionResult
  virtual ExecutionResult Execute(const QueryContext& context) = 0;

 protected:
  const planner::AbstractPlan* plan_;
};

}  // namespace executor
}  // namespace sharddb
