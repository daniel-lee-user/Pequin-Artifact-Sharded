#pragma once

#include <string>
#include <vector>
#include "../catalog/table_schema.h"
#include "abstract_plan.h"

namespace sharddb {
namespace planner {

class DropPlan : public AbstractPlan {
 public:
  DropPlan(std::string table_name, bool if_not_exists = false);

  const std::string& GetTableName() const;
  bool IfNotExists() const;

 private:
  std::string table_name_;
  bool if_not_exists_;
};

}  // namespace planner
}  // namespace sharddb
