#pragma once
#include <string>
#include <vector>
#include <map>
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

// DELETE plan: represents DELETE FROM table WHERE conditions
// Uses an embedded SELECT plan to find rows to delete
class DeletePlan : public AbstractPlan {
 public:
  // Constructor: uses SELECT plan to find rows
  DeletePlan(std::string table_name,
             std::unique_ptr<AbstractPlan> select_plan,
             VersionId version_id)
      : AbstractPlan(PlanType::Delete),
        table_name_(std::move(table_name)),
        select_plan_(std::move(select_plan)),
        version_id_(version_id) {}

  const std::string& GetTableName() const { return table_name_; }
  const AbstractPlan* GetSelectPlan() const { return select_plan_.get(); }
  const VersionId& GetVersionId() const { return version_id_; }

 private:
  std::string table_name_;
  std::unique_ptr<AbstractPlan> select_plan_;  // Embedded SELECT plan to find rows
  VersionId version_id_;
};

}  // namespace planner
}  // namespace sharddb
