#pragma once
#include "abstract_plan.h"
#include "predicate_expression.h"
#include <string>
#include <vector>
#include <memory>

namespace sharddb {
namespace planner {

enum class JoinType { INNER, LEFT, RIGHT, FULL };

class JoinPlan : public AbstractPlan {
 public:
  // Constructor that optionally takes child plans (e.g., for filtered scans or nested joins)
  JoinPlan(JoinType join_type, std::string left_col, std::string right_col, 
           std::string table_name_1, std::string table_name_2,
           std::unique_ptr<PredicateExpression> predicate, 
           std::vector<std::unique_ptr<AbstractPlan>> children = {},
           std::unique_ptr<PredicateExpression> where_predicate = nullptr)
      : AbstractPlan(PlanType::Join, std::move(children)),
        join_type_(join_type),
        left_col_(std::move(left_col)),
        right_col_(std::move(right_col)),
        table_name_1_(std::move(table_name_1)),
        table_name_2_(std::move(table_name_2)),
        predicate_(std::move(predicate)),
        where_predicate_(std::move(where_predicate)) {}

  JoinType GetJoinType() const { return join_type_; }
  const std::string& GetLeftColumn() const { return left_col_; }
  const std::string& GetRightColumn() const { return right_col_; }
  const std::string& GetTable1() const { return table_name_1_; }
  const std::string& GetTable2() const { return table_name_2_; }
  const PredicateExpression* GetPredicate() const { return predicate_.get(); }
  const PredicateExpression* GetWherePredicate() const { return where_predicate_.get(); }
  
  // Check if this join has child plans (for filtered/indexed scans)
  bool HasChildPlans() const { return !children_.empty(); }

 private:
  JoinType join_type_;
  std::string left_col_;
  std::string right_col_;
  std::string table_name_1_;
  std::string table_name_2_;
  std::unique_ptr<PredicateExpression> predicate_;  // JOIN ON predicate
  std::unique_ptr<PredicateExpression> where_predicate_;  // WHERE clause predicate
};

}  // namespace planner
}  // namespace sharddb
