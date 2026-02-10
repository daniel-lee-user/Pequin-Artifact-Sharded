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

// UPDATE plan: represents UPDATE table SET col1=val1, col2=val2 WHERE conditions
class UpdatePlan : public AbstractPlan {
 public:
  // New constructor with predicate expression tree
  UpdatePlan(std::string table_name,
             std::vector<std::string> update_columns,
             std::vector<type::Value> update_values,
             std::unique_ptr<PredicateExpression> predicate_expr,
             VersionId version_id)
      : AbstractPlan(PlanType::Update),
        table_name_(std::move(table_name)),
        update_columns_(std::move(update_columns)),
        update_values_(std::move(update_values)),
        predicate_expr_(std::move(predicate_expr)),
        version_id_(version_id) {}
  
  // Legacy constructor with key values (for backward compatibility)
  UpdatePlan(std::string table_name,
             std::vector<std::string> update_columns,
             std::vector<type::Value> update_values,
             std::vector<type::Value> key_values,
             VersionId version_id)
      : AbstractPlan(PlanType::Update),
        table_name_(std::move(table_name)),
        update_columns_(std::move(update_columns)),
        update_values_(std::move(update_values)),
        key_values_(std::move(key_values)),
        version_id_(version_id) {}

  const std::string& GetTableName() const { return table_name_; }
  const std::vector<std::string>& GetUpdateColumns() const { return update_columns_; }
  const std::vector<type::Value>& GetUpdateValues() const { return update_values_; }
  
  // New API
  const PredicateExpression* GetPredicateExpression() const { return predicate_expr_.get(); }
  bool HasPredicateExpression() const { return predicate_expr_ != nullptr; }
  
  // Legacy API (for backward compatibility)
  const std::vector<type::Value>& GetKeyValues() const { return key_values_; }
  
  const VersionId& GetVersionId() const { return version_id_; }

 private:
  std::string table_name_;
  std::vector<std::string> update_columns_;  // Columns to update
  std::vector<type::Value> update_values_;   // New values for those columns
  
  // New predicate expression tree (preferred)
  std::unique_ptr<PredicateExpression> predicate_expr_;
  
  // Legacy key values (for backward compatibility)
  std::vector<type::Value> key_values_;      // Primary key values to identify row
  
  VersionId version_id_;
};

}  // namespace planner
}  // namespace sharddb
