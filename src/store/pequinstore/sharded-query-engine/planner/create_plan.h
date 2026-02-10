#pragma once

#include <string>
#include <vector>
#include "../catalog/table_schema.h"
#include "abstract_plan.h"

namespace sharddb {
namespace planner {

class CreatePlan : public AbstractPlan {
 public:
  CreatePlan(std::string table_name,
             catalog::TableSchema schema,
             bool if_not_exists = false);

  const std::string& GetTableName() const;
  const catalog::TableSchema& GetSchema() const;
  bool IfNotExists() const;

 private:
  std::string table_name_;
  catalog::TableSchema schema_;
  bool if_not_exists_;
};

}  // namespace planner
}  // namespace sharddb
