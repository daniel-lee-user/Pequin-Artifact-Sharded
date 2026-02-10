#pragma once
#include "abstract_plan.h"
#include "../type/value.h"
#include "../common/internal_types.h"
#include <string>
#include <vector>

namespace sharddb {
namespace planner {

class InsertPlan : public AbstractPlan {
 public:
  InsertPlan(std::string table_name,
             std::vector<std::string> column_names,
             std::vector<std::vector<type::Value>> values,
             VersionId version_id)
      : AbstractPlan(PlanType::Insert),
        table_name_(std::move(table_name)),
        column_names_(std::move(column_names)),
        values_(std::move(values)),
        version_id_(version_id) {}

  const std::string& GetTableName() const { return table_name_; }
  const std::vector<std::string>& GetColumnNames() const { return column_names_; }
  const std::vector<std::vector<type::Value>>& GetValues() const { return values_; }
  const VersionId& GetVersionId() const { return version_id_; }

 private:
  std::string table_name_;
  std::vector<std::string> column_names_;
  std::vector<std::vector<type::Value>> values_;
  VersionId version_id_;
};

}  // namespace planner
}  // namespace sharddb
