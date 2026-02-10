#pragma once
#include "abstract_plan.h"

namespace sharddb {
namespace planner {

class LimitPlan : public AbstractPlan {
 public:
  LimitPlan(uint64_t limit,
           uint64_t offset,
           std::vector<std::unique_ptr<AbstractPlan>> children)
      : AbstractPlan(PlanType::Limit, std::move(children)),
        limit_(limit),
        offset_(offset) {}

  uint64_t GetLimitAmount() const { return limit_; }
  uint64_t GetOffsetAmount() const { return offset_; }

 private:
  uint64_t limit_;
  uint64_t offset_;
};

}  // namespace planner
}  // namespace sharddb

