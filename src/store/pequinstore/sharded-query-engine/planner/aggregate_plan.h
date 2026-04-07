#pragma once
#include "abstract_plan.h"
#include <string>
#include <vector>

namespace sharddb {
namespace planner {

struct AggregateTerm {
  std::string function_name;  // e.g., "SUM", "COUNT"
  std::string column_name;
  bool distinct = false;       // e.g., COUNT(DISTINCT col)
};

class AggregatePlan : public AbstractPlan {
 public:
  AggregatePlan(std::vector<AggregateTerm> aggregates, std::vector<std::string> group_by,
                std::vector<std::unique_ptr<AbstractPlan>> children = {})
      : AbstractPlan(PlanType::Aggregate, std::move(children)), 
        aggregates_(std::move(aggregates)), group_by_(std::move(group_by)) {}

  const std::vector<AggregateTerm>& GetAggregates() const { return aggregates_; }
  const std::vector<std::string>& GetGroupByColumns() const { return group_by_; }

 private:
  std::vector<AggregateTerm> aggregates_;
  std::vector<std::string> group_by_;
};

}  // namespace planner
}  // namespace sharddb
