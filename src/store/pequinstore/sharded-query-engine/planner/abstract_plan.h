#pragma once
#include <memory>
#include <vector>
#include <set>
#include <cstdint>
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

  void SetRoutedGroups(std::set<uint64_t> groups) {
    routed_groups_ = std::move(groups);
    has_routed_groups_ = !routed_groups_.empty();
  }

  const std::set<uint64_t>& GetRoutedGroups() const { return routed_groups_; }

  bool HasRoutedGroups() const { return has_routed_groups_; }

 protected:
  PlanType type_;
  std::vector<std::unique_ptr<AbstractPlan>> children_;
  std::set<uint64_t> routed_groups_;
  bool has_routed_groups_ = false;
};

}  // namespace planner
}  // namespace sharddb
