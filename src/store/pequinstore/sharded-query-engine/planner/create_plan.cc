#include "create_plan.h"

namespace sharddb {
namespace planner {

CreatePlan::CreatePlan(std::string table_name,
                       catalog::TableSchema schema,
                       bool if_not_exists)
    : AbstractPlan(PlanType::Create),
      table_name_(std::move(table_name)),
      schema_(std::move(schema)),
      if_not_exists_(if_not_exists) {}

const std::string& CreatePlan::GetTableName() const {
  return table_name_;
}

const catalog::TableSchema& CreatePlan::GetSchema() const {
  return schema_;
}

bool CreatePlan::IfNotExists() const {
  return if_not_exists_;
}

}  // namespace planner
}  // namespace sharddb
