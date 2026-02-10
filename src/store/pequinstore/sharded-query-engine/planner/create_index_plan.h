#pragma once
#include "abstract_plan.h"
#include <string>
#include <vector>

namespace sharddb {
namespace planner {

class CreateIndexPlan : public AbstractPlan {
 public:
  CreateIndexPlan(std::string index_name,
                  std::string table_name,
                  std::vector<std::string> column_names)
      : AbstractPlan(PlanType::CreateIndex),
        index_name_(std::move(index_name)),
        table_name_(std::move(table_name)),
        column_names_(std::move(column_names)) {}

  const std::string& GetIndexName() const { return index_name_; }
  const std::string& GetTableName() const { return table_name_; }
  const std::vector<std::string>& GetColumnNames() const { return column_names_; }

 private:
  std::string index_name_;
  std::string table_name_;
  std::vector<std::string> column_names_;
};

}  // namespace planner
}  // namespace sharddb
