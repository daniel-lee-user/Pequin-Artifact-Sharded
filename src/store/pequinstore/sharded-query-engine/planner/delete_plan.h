#pragma once
#include <string>
#include <vector>
#include <map>
#include "abstract_plan.h"
#include "../type/value.h"
#include "../common/internal_types.h"

namespace sharddb {
namespace planner {

// DELETE plan: represents DELETE FROM table WHERE conditions
class DeletePlan : public AbstractPlan {
 public:
  DeletePlan(std::string table_name,
             std::vector<type::Value> key_values,
             VersionId version_id)
      : AbstractPlan(PlanType::Delete),
        table_name_(std::move(table_name)),
        key_values_(std::move(key_values)),
        version_id_(version_id) {}
  
  // New constructor for composite keys with column-value map
  DeletePlan(std::string table_name,
             std::map<std::string, type::Value> key_map,
             VersionId version_id)
      : AbstractPlan(PlanType::Delete),
        table_name_(std::move(table_name)),
        key_map_(std::move(key_map)),
        version_id_(version_id) {}

  const std::string& GetTableName() const { return table_name_; }
  const std::vector<type::Value>& GetKeyValues() const { return key_values_; }
  const std::map<std::string, type::Value>& GetKeyMap() const { return key_map_; }
  bool HasKeyMap() const { return !key_map_.empty(); }
  const VersionId& GetVersionId() const { return version_id_; }

 private:
  std::string table_name_;
  std::vector<type::Value> key_values_;  // Legacy: Primary key values (order-dependent)
  std::map<std::string, type::Value> key_map_;  // New: Column name -> value mapping
  VersionId version_id_;
};

}  // namespace planner
}  // namespace sharddb
