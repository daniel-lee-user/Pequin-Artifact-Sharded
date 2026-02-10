#pragma once
#include <memory>
#include <vector>
#include "plan_type.h"

namespace sharddb {
namespace planner {

class AbstractPlan {
 public:
  explicit AbstractPlan(PlanType type, std::vector<std::unique_ptr<AbstractPlan>> children = {})
      : type_(type), children_(std::move(children)) {}

  virtual ~AbstractPlan() = default;

  PlanType GetType() const { return type_; }

  const std::vector<std::unique_ptr<AbstractPlan>>& GetChildren() const { return children_; }

 protected:
  PlanType type_;
  std::vector<std::unique_ptr<AbstractPlan>> children_;
};

}  // namespace planner
}  // namespace sharddb
