#pragma once
#include "abstract_plan.h"
#include "predicate_expression.h"
#include <string>
#include <vector>
#include <memory>

namespace sharddb {
namespace planner {

class IndexScanPlan : public AbstractPlan {
 public:
  IndexScanPlan(std::string table_name,
                std::string index_name,
                std::vector<std::string> projection_columns,
                std::unique_ptr<PredicateExpression> predicate,
                std::vector<std::unique_ptr<AbstractPlan>> children = {},
                bool select_all = false,
                uint64_t left_probe_nlj_threshold = 256)
      : AbstractPlan(PlanType::IndexScan, std::move(children)),
        table_name_(std::move(table_name)),
        index_name_(std::move(index_name)),
        projection_columns_(std::move(projection_columns)),
        predicate_(std::move(predicate)),
        select_all_(select_all),
        left_probe_nlj_threshold_(left_probe_nlj_threshold) {}

  const std::string& GetTableName() const { return table_name_; }
  const std::string& GetIndexName() const { return index_name_; }
  const std::vector<std::string>& GetProjectionColumns() const { return projection_columns_; }
  const PredicateExpression* GetPredicate() const { return predicate_.get(); }
  bool IsSelectAll() const { return select_all_; }
  uint64_t GetLeftProbeNljThreshold() const { return left_probe_nlj_threshold_; }

 private:
  std::string table_name_;
  std::string index_name_;
  std::vector<std::string> projection_columns_;
  std::unique_ptr<PredicateExpression> predicate_;
  bool select_all_;
  uint64_t left_probe_nlj_threshold_;
};

}  // namespace planner
}  // namespace sharddb
