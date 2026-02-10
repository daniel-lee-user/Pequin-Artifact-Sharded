#pragma once
#include "abstract_plan.h"
#include <string>
#include <vector>

namespace sharddb {
namespace planner {

enum class OrderByDirection {
  ASC,   // Ascending order
  DESC   // Descending order
};

// Describes one column in the ORDER BY clause
struct OrderByColumn {
  std::string column_name;
  OrderByDirection direction;
  
  OrderByColumn(std::string name, OrderByDirection dir)
      : column_name(std::move(name)), direction(dir) {}
};

class OrderByPlan : public AbstractPlan {
 public:
  OrderByPlan(std::vector<OrderByColumn> order_columns,
              std::vector<std::unique_ptr<AbstractPlan>> children)
      : AbstractPlan(PlanType::OrderBy, std::move(children)),
        order_columns_(std::move(order_columns)) {}

  const std::vector<OrderByColumn>& GetOrderByColumns() const { return order_columns_; }

 private:
  std::vector<OrderByColumn> order_columns_;
};

}  // namespace planner
}  // namespace sharddb
