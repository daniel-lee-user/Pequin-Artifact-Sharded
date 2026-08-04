#pragma once
#include "../type/value.h"
#include <string>
#include <vector>
#include <memory>

namespace sharddb {
namespace planner {

// Expression types for predicate tree
enum class PredicateExprType {
  // Leaf nodes (comparisons)
  COMPARE_EQUAL,
  COMPARE_NOT_EQUAL,
  COMPARE_LESS_THAN,
  COMPARE_LESS_THAN_OR_EQUAL,
  COMPARE_GREATER_THAN,
  COMPARE_GREATER_THAN_OR_EQUAL,
  COMPARE_IS_NULL,
  COMPARE_IS_NOT_NULL,
  COMPARE_IN,
  COMPARE_BETWEEN,
  
  // Logical operators (internal nodes)
  LOGICAL_AND,
  LOGICAL_OR,
  LOGICAL_NOT
};

inline std::string PredicateOpToString(PredicateExprType type) {
  switch (type) {
    case PredicateExprType::COMPARE_EQUAL: return "=";
    case PredicateExprType::COMPARE_NOT_EQUAL: return "!=";
    case PredicateExprType::COMPARE_LESS_THAN: return "<";
    case PredicateExprType::COMPARE_LESS_THAN_OR_EQUAL: return "<=";
    case PredicateExprType::COMPARE_GREATER_THAN: return ">";
    case PredicateExprType::COMPARE_GREATER_THAN_OR_EQUAL: return ">=";
    case PredicateExprType::COMPARE_IS_NULL: return "IS NULL";
    case PredicateExprType::COMPARE_IS_NOT_NULL: return "IS NOT NULL";
    case PredicateExprType::COMPARE_IN: return "IN";
    case PredicateExprType::COMPARE_BETWEEN: return "BETWEEN";
    case PredicateExprType::LOGICAL_AND: return "AND";
    case PredicateExprType::LOGICAL_OR: return "OR";
    case PredicateExprType::LOGICAL_NOT: return "NOT";
    default: return "UNKNOWN";
  }
}

// Forward declaration
class PredicateExpression;

// Base class for predicate expressions (tree structure)
class PredicateExpression {
 public:
  PredicateExpression(PredicateExprType type) : type_(type) {}
  virtual ~PredicateExpression() = default;

  PredicateExprType GetType() const { return type_; }
  virtual std::unique_ptr<PredicateExpression> Clone() const = 0;
  virtual std::string ToString() const = 0;
 protected:
  PredicateExprType type_;
};

// Comparison expression (leaf node) - compares column to constant value
class ComparisonExpression : public PredicateExpression {
 public:
  ComparisonExpression(PredicateExprType type, 
                       std::string column_name,
                       type::Value value)
      : PredicateExpression(type),
        column_name_(std::move(column_name)),
        table_name_(""),
        value_(std::move(value)) {}

  ComparisonExpression(PredicateExprType type, 
                       std::string table_name,
                       std::string column_name,
                       type::Value value)
      : PredicateExpression(type),
        column_name_(std::move(column_name)),
        table_name_(std::move(table_name)),
        value_(std::move(value)) {}

  const std::string& GetColumnName() const { return column_name_; }
  const std::string& GetTableName() const { return table_name_; }
  const type::Value& GetValue() const { return value_; }

  std::unique_ptr<PredicateExpression> Clone() const override {
    if (table_name_.empty()) {
      return std::make_unique<ComparisonExpression>(type_, column_name_, value_.Copy());
    } else {
      return std::make_unique<ComparisonExpression>(type_, table_name_, column_name_, value_.Copy());
    }
  }
  std::string ToString() const override {
    std::string out = table_name_.empty() ? "" : table_name_ + ".";
    out += column_name_ + " " + PredicateOpToString(type_);
    if (type_ != PredicateExprType::COMPARE_IS_NULL && type_ != PredicateExprType::COMPARE_IS_NOT_NULL) {
      auto tid = value_.GetTypeId();
      if (tid == type::TypeId::VARCHAR || tid == type::TypeId::VARBINARY) {
        out += " '" + value_.ToString() + "'";
      } else {
        out += " " + value_.ToString();
      }
    }
    return out;
  }

 private:
  std::string column_name_;
  std::string table_name_;  // Optional table qualifier
  type::Value value_;
};

// Column-to-column comparison expression (for JOINs)
class ColumnComparisonExpression : public PredicateExpression {
 public:
  ColumnComparisonExpression(PredicateExprType type,
                             std::string left_table,
                             std::string left_column,
                             std::string right_table,
                             std::string right_column)
      : PredicateExpression(type),
        left_table_(std::move(left_table)),
        left_column_(std::move(left_column)),
        right_table_(std::move(right_table)),
        right_column_(std::move(right_column)) {}

  const std::string& GetLeftTable() const { return left_table_; }
  const std::string& GetLeftColumn() const { return left_column_; }
  const std::string& GetRightTable() const { return right_table_; }
  const std::string& GetRightColumn() const { return right_column_; }

  std::unique_ptr<PredicateExpression> Clone() const override {
    return std::make_unique<ColumnComparisonExpression>(
        type_, left_table_, left_column_, right_table_, right_column_);
  }

  std::string ToString() const override {
  return left_table_ + "." + left_column_ + " " + 
         PredicateOpToString(type_) + " " + 
         right_table_ + "." + right_column_;
  }

 private:
  std::string left_table_;
  std::string left_column_;
  std::string right_table_;
  std::string right_column_;
};

// IN expression (leaf node with multiple values)
class InExpression : public PredicateExpression {
 public:
  InExpression(std::string column_name, std::vector<type::Value> values)
      : PredicateExpression(PredicateExprType::COMPARE_IN),
        column_name_(std::move(column_name)),
        values_(std::move(values)) {}

  const std::string& GetColumnName() const { return column_name_; }
  const std::vector<type::Value>& GetValues() const { return values_; }

  std::unique_ptr<PredicateExpression> Clone() const override {
    std::vector<type::Value> values_copy;
    for (const auto& v : values_) {
      values_copy.push_back(v.Copy());
    }
    return std::make_unique<InExpression>(column_name_, std::move(values_copy));
  }

  std::string ToString() const override {
    std::string out = column_name_ + " IN (";
    for (size_t i = 0; i < values_.size(); ++i) {
      auto tid = values_[i].GetTypeId();
      if (tid == type::TypeId::VARCHAR || tid == type::TypeId::VARBINARY) {
        out += "'" + values_[i].ToString() + "'";
      } else {
        out += values_[i].ToString();
      }
      out += (i == values_.size() - 1 ? "" : ", ");
    }
    out += ")";
    return out;
  }

 private:
  std::string column_name_;
  std::vector<type::Value> values_;
};

// BETWEEN expression (leaf node with range)
class BetweenExpression : public PredicateExpression {
 public:
  BetweenExpression(std::string column_name, 
                    type::Value lower,
                    type::Value upper)
      : PredicateExpression(PredicateExprType::COMPARE_BETWEEN),
        column_name_(std::move(column_name)),
        lower_(std::move(lower)),
        upper_(std::move(upper)) {}

  const std::string& GetColumnName() const { return column_name_; }
  const type::Value& GetLower() const { return lower_; }
  const type::Value& GetUpper() const { return upper_; }

  std::unique_ptr<PredicateExpression> Clone() const override {
    return std::make_unique<BetweenExpression>(column_name_, lower_.Copy(), upper_.Copy());
  }

  std::string ToString() const override {
    auto tid = lower_.GetTypeId();
    if (tid == type::TypeId::VARCHAR || tid == type::TypeId::VARBINARY) {
      return column_name_ + " BETWEEN '" + lower_.ToString() + "' AND '" + upper_.ToString() + "'";
    }
    return column_name_ + " BETWEEN " + lower_.ToString() + " AND " + upper_.ToString();
  }

 private:
  std::string column_name_;
  type::Value lower_;
  type::Value upper_;
};

// Binary logical expression (AND/OR)
class BinaryLogicalExpression : public PredicateExpression {
 public:
  BinaryLogicalExpression(PredicateExprType type,
                          std::unique_ptr<PredicateExpression> left,
                          std::unique_ptr<PredicateExpression> right)
      : PredicateExpression(type),
        left_(std::move(left)),
        right_(std::move(right)) {}

  const PredicateExpression* GetLeft() const { return left_.get(); }
  const PredicateExpression* GetRight() const { return right_.get(); }

  std::unique_ptr<PredicateExpression> Clone() const override {
    return std::make_unique<BinaryLogicalExpression>(
        type_, left_->Clone(), right_->Clone());
  }

  std::string ToString() const override {
    return "(" + left_->ToString() + " " + PredicateOpToString(type_) + " " + right_->ToString() + ")";
  }

 private:
  std::unique_ptr<PredicateExpression> left_;
  std::unique_ptr<PredicateExpression> right_;
};

// Unary logical expression (NOT)
class UnaryLogicalExpression : public PredicateExpression {
 public:
  UnaryLogicalExpression(std::unique_ptr<PredicateExpression> child)
      : PredicateExpression(PredicateExprType::LOGICAL_NOT),
        child_(std::move(child)) {}

  const PredicateExpression* GetChild() const { return child_.get(); }

  std::unique_ptr<PredicateExpression> Clone() const override {
    return std::make_unique<UnaryLogicalExpression>(child_->Clone());
  }

  std::string ToString() const override {
    return "NOT (" + child_->ToString() + ")";
  }

 private:
  std::unique_ptr<PredicateExpression> child_;
};

}  // namespace planner
}  // namespace sharddb
