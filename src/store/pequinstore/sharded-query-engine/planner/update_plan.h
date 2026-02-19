#pragma once
#include <string>
#include <vector>
#include <memory>
#include "abstract_plan.h"
#include "predicate_expression.h"
#include "../type/value.h"
#include "../common/internal_types.h"

namespace sharddb {
namespace planner {

// Forward declarations
class SeqScanPlan;
class IndexScanPlan;

// UPDATE plan: represents UPDATE table SET col1=val1, col2=val2 WHERE conditions
// Uses an embedded SELECT plan to find rows to update
class UpdatePlan : public AbstractPlan {
 public:
  // Constructor: uses SELECT plan to find rows
  UpdatePlan(std::string table_name,
             std::vector<std::string> update_columns,
             std::vector<type::Value> update_values,
             std::unique_ptr<AbstractPlan> select_plan,
             VersionId version_id)
      : AbstractPlan(PlanType::Update),
        table_name_(std::move(table_name)),
        update_columns_(std::move(update_columns)),
        update_values_(std::move(update_values)),
        select_plan_(std::move(select_plan)),
        version_id_(version_id) {}

  const std::string& GetTableName() const { return table_name_; }
  const std::vector<std::string>& GetUpdateColumns() const { return update_columns_; }
  const std::vector<type::Value>& GetUpdateValues() const { return update_values_; }
  const AbstractPlan* GetSelectPlan() const { return select_plan_.get(); }
  const VersionId& GetVersionId() const { return version_id_; }

 private:
  std::string table_name_;
  std::vector<std::string> update_columns_;  // Columns to update
  std::vector<type::Value> update_values_;   // New values for those columns
  std::unique_ptr<AbstractPlan> select_plan_;  // Embedded SELECT plan to find rows
  VersionId version_id_;
};

}  // namespace planner
}  // namespace sharddb
