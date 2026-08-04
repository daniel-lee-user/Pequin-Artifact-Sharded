#pragma once
#include "abstract_plan.h"
#include "predicate_expression.h"
#include <string>
#include <vector>
#include <memory>

namespace sharddb {
namespace planner {

enum class JoinType { INNER, LEFT, RIGHT, FULL };

/// Hint for which physical join algorithm to use.
enum class JoinAlgorithm {
  AUTO,          // Let the executor decide at runtime
  NESTED_LOOP,   // Small datasets or highly specific index
  MERGE,         // Both inputs already sorted on join key
  HASH           // Large unsorted datasets (default for INNER with keys)
};

/// Represents a single equality join key pair (left_col = right_col).
struct JoinKeyPair {
  std::string left_table;   // owning table for left_column (empty = infer from context)
  std::string left_column;
  std::string right_table;  // owning table for right_column (empty = infer from context)
  std::string right_column;
};

class JoinPlan : public AbstractPlan {
 public:
  /// Full constructor used by the translator.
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

  // --- Core accessors ---
  JoinType GetJoinType() const { return join_type_; }
  const std::string& GetLeftColumn() const { return left_col_; }
  const std::string& GetRightColumn() const { return right_col_; }
  const std::string& GetTable1() const { return table_name_1_; }
  const std::string& GetTable2() const { return table_name_2_; }
  const PredicateExpression* GetPredicate() const { return predicate_.get(); }
  const PredicateExpression* GetWherePredicate() const { return where_predicate_.get(); }

  bool HasChildPlans() const { return !children_.empty(); }

  // --- Child scan plans for left/right tables ---
  // These carry the pushed-down single-table predicates + column projections.
  // When set, the join executor runs these instead of scanning tables directly.
  void SetLeftChildPlan(std::unique_ptr<AbstractPlan> p)  { left_child_plan_  = std::move(p); }
  void SetRightChildPlan(std::unique_ptr<AbstractPlan> p) { right_child_plan_ = std::move(p); }
  const AbstractPlan* GetLeftChildPlan() const  { return left_child_plan_.get(); }
  const AbstractPlan* GetRightChildPlan() const { return right_child_plan_.get(); }
  bool HasLeftChildPlan() const  { return left_child_plan_  != nullptr; }
  bool HasRightChildPlan() const { return right_child_plan_ != nullptr; }

  // --- Equality join key pairs (for hash/merge join) ---
  void SetJoinKeys(std::vector<JoinKeyPair> keys) { join_keys_ = std::move(keys); }
  const std::vector<JoinKeyPair>& GetJoinKeys() const { return join_keys_; }

  // --- Residual cross-table predicate (non-equality conditions) ---
  void SetResidualPredicate(std::unique_ptr<PredicateExpression> p) { residual_ = std::move(p); }
  const PredicateExpression* GetResidualPredicate() const { return residual_.get(); }

  // --- Join algorithm hint ---
  void SetAlgorithm(JoinAlgorithm algo) { algorithm_ = algo; }
  JoinAlgorithm GetAlgorithm() const { return algorithm_; }

  // --- Legacy pushdown fields (kept for backward compat / explicit JOIN) ---
  void SetLeftFilterPredicate(std::unique_ptr<PredicateExpression> p) { left_filter_ = std::move(p); }
  void SetRightFilterPredicate(std::unique_ptr<PredicateExpression> p) { right_filter_ = std::move(p); }
  const PredicateExpression* GetLeftFilterPredicate() const { return left_filter_.get(); }
  const PredicateExpression* GetRightFilterPredicate() const { return right_filter_.get(); }

  // --- Output projection for join result ---
  // Empty means SELECT * (all joined columns in join order).
  void SetOutputColumns(std::vector<std::string> output_columns,
                        std::vector<std::string> output_unqual_columns = {}) {
    output_columns_ = std::move(output_columns);
    if (output_unqual_columns.empty()) {
      output_unqual_columns_ = output_columns_;
    } else {
      output_unqual_columns_ = std::move(output_unqual_columns);
    }
  }
  const std::vector<std::string>& GetOutputColumns() const { return output_columns_; }
  const std::vector<std::string>& GetOutputUnqualColumns() const { return output_unqual_columns_; }
  bool IsSelectAllOutput() const { return output_columns_.empty(); }

 private:
  JoinType join_type_;
  std::string left_col_;
  std::string right_col_;
  std::string table_name_1_;
  std::string table_name_2_;
  std::unique_ptr<PredicateExpression> predicate_;        // JOIN ON predicate
  std::unique_ptr<PredicateExpression> where_predicate_;  // Full WHERE (legacy fallback)

  // Child scan plans with pushed-down predicates + column projections
  std::unique_ptr<AbstractPlan> left_child_plan_;
  std::unique_ptr<AbstractPlan> right_child_plan_;

  // Equality join key pairs (for hash/merge join)
  std::vector<JoinKeyPair> join_keys_;

  // Non-equality cross-table predicates
  std::unique_ptr<PredicateExpression> residual_;

  // Join algorithm hint
  JoinAlgorithm algorithm_ = JoinAlgorithm::AUTO;

  // Legacy inline filter predicates (used when child plans are absent)
  std::unique_ptr<PredicateExpression> left_filter_;
  std::unique_ptr<PredicateExpression> right_filter_;

  // Requested SELECT output columns for JOIN results.
  std::vector<std::string> output_columns_;
  std::vector<std::string> output_unqual_columns_;
};

}  // namespace planner
}  // namespace sharddb
