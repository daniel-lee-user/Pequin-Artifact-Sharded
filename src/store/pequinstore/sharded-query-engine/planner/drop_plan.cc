#include "drop_plan.h"

namespace sharddb {
namespace planner {

DropPlan::DropPlan(std::string table_name,
                       bool if_not_exists)
    : AbstractPlan(PlanType::Drop),
      table_name_(std::move(table_name))
      {}

const std::string& DropPlan::GetTableName() const {
  return table_name_;
}

bool DropPlan::IfNotExists() const {
  return if_not_exists_;
}

}  // namespace planner
}  // namespace sharddb
