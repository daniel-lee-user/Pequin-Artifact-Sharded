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

  // Optional Top-N fusion (ORDER BY + LIMIT/OFFSET).
  // When enabled, executor can do partial sort on (offset + limit) rows.
  void SetTopN(uint64_t limit, uint64_t offset) {
    has_top_n_ = true;
    top_n_limit_ = limit;
    top_n_offset_ = offset;
  }
  bool HasTopN() const { return has_top_n_; }
  uint64_t GetTopNLimit() const { return top_n_limit_; }
  uint64_t GetTopNOffset() const { return top_n_offset_; }

 private:
  std::vector<OrderByColumn> order_columns_;
  bool has_top_n_ = false;
  uint64_t top_n_limit_ = 0;
  uint64_t top_n_offset_ = 0;
};

}  // namespace planner
}  // namespace sharddb
