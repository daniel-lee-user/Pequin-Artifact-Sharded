#pragma once
#include "abstract_plan.h"
#include "predicate_expression.h"
#include "../type/value.h"
#include <string>
#include <vector>
#include <optional>
#include <memory>

namespace sharddb {
namespace planner {

// Legacy simple predicate structure for backward compatibility
struct Predicate {
  std::string column_name;
  std::string op;  // "=", "!=", "<", "<=", ">", ">="
  type::Value value;  // Actual value to compare against
};

class SeqScanPlan : public AbstractPlan {
 public:
  // New constructor with predicate expression tree
  SeqScanPlan(std::string table_name, 
              std::unique_ptr<PredicateExpression> predicate_expr,
              std::vector<std::string> projection_columns = {},
              std::vector<std::unique_ptr<AbstractPlan>> children = {})
      : AbstractPlan(PlanType::SeqScan, std::move(children)), 
        table_name_(std::move(table_name)),
        predicate_expr_(std::move(predicate_expr)),
        projection_columns_(std::move(projection_columns)) {}

  const std::string& GetTableName() const { return table_name_; }
  
  const PredicateExpression* GetPredicateExpression() const { return predicate_expr_.get(); }
  bool HasPredicateExpression() const { return predicate_expr_ != nullptr; }
    
  const std::vector<std::string>& GetProjectionColumns() const { return projection_columns_; }
  bool IsSelectAll() const { return projection_columns_.empty(); }

 private:
  std::string table_name_;
  
  // New predicate expression tree (preferred)
  std::unique_ptr<PredicateExpression> predicate_expr_;
    
  std::vector<std::string> projection_columns_;  // Columns to project (empty = *)
};

}  // namespace planner
}  // namespace sharddb
