#include "statement_translator.h"
#include "../planner/index_scan_plan.h"
#include "../planner/limit_plan.h"
#include "../planner/order_by_plan.h"
#include "../planner/aggregate_plan.h"
#include "../planner/join_plan.h"
#include "../catalog/catalog.h"
#include <iostream>
#include <unordered_set>

namespace sharddb {
namespace parser {

std::unique_ptr<planner::AbstractPlan> StatementTranslator::TranslateSelect(const hsql::SelectStatement* stmt) {
  using namespace planner;
  
  if (!stmt) return nullptr;
  
  if (!stmt->fromTable) {
    std::cerr << "Error: SELECT statement must have a FROM clause" << std::endl;
    return nullptr;
  }

  // Check if this is a JOIN query
  if (stmt->fromTable->join) {
    // Parse WHERE clause for JOINs
    std::unique_ptr<planner::PredicateExpression> where_predicate;
    if (stmt->whereClause) {
      where_predicate = BuildPredicateExpression(stmt->whereClause);
      if (!where_predicate) {
        std::cerr << "Error: Failed to build WHERE predicate for JOIN" << std::endl;
        return nullptr;
      }
    }
    
    // Handle JOIN queries
    auto join_plan = PlanJoinIfNeeded(nullptr, stmt, std::move(where_predicate));
    if (!join_plan) {
      std::cerr << "Error: Failed to create JOIN plan" << std::endl;
      return nullptr;
    }
    
    // Wrap in GROUP BY, ORDER BY, then LIMIT
    auto grouped_plan = WrapWithGroupByIfNeeded(std::move(join_plan), stmt);
    auto ordered_plan = WrapWithOrderByIfNeeded(std::move(grouped_plan), stmt);
    return WrapWithLimitIfNeeded(std::move(ordered_plan), stmt);
  }

  // Get table name for simple (non-JOIN) queries
  std::string table_name;
  if (stmt->fromTable->type == hsql::kTableName) {
    table_name = stmt->fromTable->name ? stmt->fromTable->name : "";
  } else {
    std::cerr << "Error: Only simple table references supported in FROM clause" << std::endl;
    return nullptr;
  }

  if (table_name.empty()) {
    std::cerr << "Error: Table name is empty in SELECT" << std::endl;
    return nullptr;
  }

  // Parse projection columns (SELECT clause)
  std::vector<std::string> projection_columns;
  if (stmt->selectList) {
    for (auto* expr : *stmt->selectList) {
      if (expr->type == hsql::kExprStar) {
        // SELECT * - leave projection_columns empty
        projection_columns.clear();
        break;
      } else if (expr->type == hsql::kExprColumnRef) {
        // SELECT col1, col2, ...
        if (expr->name) {
          projection_columns.push_back(expr->name);
        }
      } else if (expr->type == hsql::kExprFunctionRef) {
        // Aggregate functions (COUNT, SUM, etc.) - will be handled by GROUP BY wrapper
        // For now, just collect the column referenced in the function if any
        if (expr->exprList && !expr->exprList->empty()) {
          auto* arg_expr = expr->exprList->at(0);
          if (arg_expr->type == hsql::kExprColumnRef && arg_expr->name) {
            projection_columns.push_back(arg_expr->name);  // Use arg_expr->name, not expr->name!
          }
          // COUNT(*) doesn't add to projection_columns
        }
      } else {
        std::cerr << "Error: Unsupported expression type in SELECT list" << std::endl;
        return nullptr;
      }
    }
  }
  
  // No JOIN, so we don't need child plans
  std::vector<std::unique_ptr<AbstractPlan>> children;
  // Parse WHERE clause into predicate expression tree
  std::unique_ptr<planner::PredicateExpression> predicate_expr;
  if (stmt->whereClause) {
    predicate_expr = BuildPredicateExpression(stmt->whereClause);
    if (!predicate_expr) {
      std::cerr << "Error: Failed to build predicate expression from WHERE clause" << std::endl;
      return nullptr;
    }
  }

  // Check if we can use an index scan
  if (catalog_ && predicate_expr) {
    auto* table_entry = catalog_->GetTable(table_name);
    if (table_entry) {
      // Extract column names from predicate
      std::vector<std::string> predicate_columns;
      ExtractPredicateColumns(predicate_expr.get(), predicate_columns);
      
      // Check if any of the predicate columns have an index
      for (const auto& col_name : predicate_columns) {
        // Get the column index
        const auto* schema = table_entry->GetSchema();
        const auto& columns = schema->GetColumns();
        
        uint32_t col_idx = 0;
        bool found_column = false;
        for (size_t i = 0; i < columns.size(); ++i) {
          if (columns[i].name == col_name) {
            col_idx = static_cast<uint32_t>(i);
            found_column = true;
            break;
          }
        }
        
        if (found_column) {
          // Check if there's an index that starts with this column
          const auto& all_indexes = table_entry->GetAllIndexes();
          for (const auto& [index_name, index] : all_indexes) {
            const auto& indexed_cols = index->GetIndexedColumns();
            if (!indexed_cols.empty() && indexed_cols[0] == col_idx) {
              // Found an index! Use IndexScanPlan
              auto scan_plan = std::make_unique<IndexScanPlan>(
                  std::move(table_name),
                  index_name,
                  std::move(projection_columns),
                  std::move(predicate_expr),
                  std::move(children));
              
              // Wrap in GROUP BY, ORDER BY, then LIMIT
              auto grouped_plan = WrapWithGroupByIfNeeded(std::move(scan_plan), stmt);
              auto ordered_plan = WrapWithOrderByIfNeeded(std::move(grouped_plan), stmt);
              return WrapWithLimitIfNeeded(std::move(ordered_plan), stmt);
            }
          }
        }
      }
    }
  }

  // No suitable index found, use sequential scan
  auto scan_plan = std::make_unique<SeqScanPlan>(std::move(table_name), std::move(predicate_expr), std::move(projection_columns), std::move(children));
  
  // Wrap in GROUP BY, ORDER BY, then LIMIT
  auto grouped_plan = WrapWithGroupByIfNeeded(std::move(scan_plan), stmt);
  auto ordered_plan = WrapWithOrderByIfNeeded(std::move(grouped_plan), stmt);
  return WrapWithLimitIfNeeded(std::move(ordered_plan), stmt);
}
std::unique_ptr<planner::AbstractPlan> StatementTranslator::PlanJoinIfNeeded(std::unique_ptr<planner::AbstractPlan> plan, 
    const hsql::SelectStatement* stmt,
    std::unique_ptr<planner::PredicateExpression> where_predicate) {
  if (!stmt || !stmt->fromTable || !stmt->fromTable->join) {
    return plan;
  }
  const auto* join = stmt->fromTable->join;
  std::unique_ptr<planner::PredicateExpression> predicate_expr;
  if (join->condition) {
    predicate_expr = BuildPredicateExpression(join->condition);
    if (!predicate_expr) {
      std::cerr << "Error: Failed to build predicate expression from JOIN on clause" << std::endl;
      return plan;
    }
  }
  
  // For basic joins, we'll directly scan both tables in the executor (no child plans needed)
  // Child plans would only be needed for:
  // - Filtered scans (WHERE clause on individual tables)
  // - Index scans
  // - Nested joins
  std::vector<std::unique_ptr<planner::AbstractPlan>> children;
  
  // Only add child plans if there's a pre-existing plan (for nested operations)
  if (plan) {
    children.push_back(std::move(plan));
  }
  
  std::string left_table = join->left->name ? join->left->name : "";
  std::string right_table = join->right->name ? join->right->name : "";
  
  // Extract column names from the join condition if it's a ColumnComparisonExpression
  std::string left_col = "";
  std::string right_col = "";
  if (predicate_expr) {
    const auto* col_comp = dynamic_cast<const planner::ColumnComparisonExpression*>(predicate_expr.get());
    if (col_comp) {
      left_col = col_comp->GetLeftColumn();
      right_col = col_comp->GetRightColumn();
    }
  }
  
  switch(join->type) {
    case hsql::kJoinInner:
      return std::make_unique<planner::JoinPlan>(
          planner::JoinType::INNER, 
          left_col,
          right_col,
          left_table, 
          right_table, 
          std::move(predicate_expr), 
          std::move(children),
          std::move(where_predicate));
    case hsql::kJoinFull:
      return std::make_unique<planner::JoinPlan>(
          planner::JoinType::FULL, 
          left_col,
          right_col,
          left_table, 
          right_table, 
          std::move(predicate_expr), 
          std::move(children),
          std::move(where_predicate));
    case hsql::kJoinLeft:
      return std::make_unique<planner::JoinPlan>(
          planner::JoinType::LEFT, 
          left_col,
          right_col,
          left_table, 
          right_table, 
          std::move(predicate_expr), 
          std::move(children),
          std::move(where_predicate));
    case hsql::kJoinRight:
      return std::make_unique<planner::JoinPlan>(
          planner::JoinType::RIGHT, 
          left_col,
          right_col,
          left_table, 
          right_table, 
          std::move(predicate_expr), 
          std::move(children),
          std::move(where_predicate));
    case hsql::kJoinCross:
      // Cross join - Cartesian product (no join condition needed)
      return std::make_unique<planner::JoinPlan>(
          planner::JoinType::INNER,  // Treat as inner join with no condition
          "",
          "",
          left_table, 
          right_table, 
          nullptr,  // No join condition for cross join
          std::move(children),
          std::move(where_predicate));
    case hsql::kJoinNatural:
      // Natural join - TODO: automatically match columns with same name
      std::cerr << "Warning: NATURAL JOIN not yet implemented" << std::endl;
      return nullptr;
  }
  return nullptr;
}

std::unique_ptr<planner::AbstractPlan> StatementTranslator::WrapWithLimitIfNeeded(
    std::unique_ptr<planner::AbstractPlan> plan, 
    const hsql::SelectStatement* stmt) {
  
  if (!stmt || !stmt->limit) {
    // No LIMIT clause, return plan as is
    return plan;
  }

  // Extract LIMIT and OFFSET values
  uint64_t limit_value = UINT64_MAX;  // Default: no limit
  uint64_t offset_value = 0;          // Default: no offset

  // Parse LIMIT
  if (stmt->limit->limit) {
    if (stmt->limit->limit->type == hsql::kExprLiteralInt) {
      limit_value = static_cast<uint64_t>(stmt->limit->limit->ival);
    } else {
      std::cerr << "Error: LIMIT must be an integer literal" << std::endl;
      return nullptr;
    }
  }

  // Parse OFFSET
  if (stmt->limit->offset) {
    if (stmt->limit->offset->type == hsql::kExprLiteralInt) {
      offset_value = static_cast<uint64_t>(stmt->limit->offset->ival);
    } else {
      std::cerr << "Error: OFFSET must be an integer literal" << std::endl;
      return nullptr;
    }
  }

  // Create LimitPlan wrapping the scan plan
  std::vector<std::unique_ptr<planner::AbstractPlan>> children;
  children.push_back(std::move(plan));
  
  return std::make_unique<planner::LimitPlan>(limit_value, offset_value, std::move(children));
}

std::unique_ptr<planner::AbstractPlan> StatementTranslator::WrapWithOrderByIfNeeded(
    std::unique_ptr<planner::AbstractPlan> plan, 
    const hsql::SelectStatement* stmt) {
  
  if (!stmt || !stmt->order || stmt->order->empty()) {
    // No ORDER BY clause, return plan as is
    return plan;
  }

  // Extract ORDER BY columns and directions
  std::vector<planner::OrderByColumn> order_columns;
  
  for (const auto* order_desc : *stmt->order) {
    if (!order_desc || !order_desc->expr) {
      std::cerr << "Error: Invalid ORDER BY expression" << std::endl;
      return nullptr;
    }
    
    // Only support column references for now
    if (order_desc->expr->type != hsql::kExprColumnRef) {
      std::cerr << "Error: ORDER BY only supports column references currently" << std::endl;
      return nullptr;
    }
    
    std::string column_name = order_desc->expr->name ? order_desc->expr->name : "";
    if (column_name.empty()) {
      std::cerr << "Error: Empty column name in ORDER BY" << std::endl;
      return nullptr;
    }
    
    // Determine sort direction
    planner::OrderByDirection direction = planner::OrderByDirection::ASC;  // Default
    if (order_desc->type == hsql::kOrderDesc) {
      direction = planner::OrderByDirection::DESC;
    }
    
    order_columns.emplace_back(column_name, direction);
  }

  // Create OrderByPlan wrapping the scan plan
  std::vector<std::unique_ptr<planner::AbstractPlan>> children;
  children.push_back(std::move(plan));
  
  return std::make_unique<planner::OrderByPlan>(std::move(order_columns), std::move(children));
}

std::unique_ptr<planner::AbstractPlan> StatementTranslator::WrapWithGroupByIfNeeded(
    std::unique_ptr<planner::AbstractPlan> plan,
    const hsql::SelectStatement* stmt) {
  
  if (!stmt) {
    return plan;
  }

  // Check if we have GROUP BY or aggregate functions in SELECT list
  bool has_group_by = stmt->groupBy && stmt->groupBy->columns && !stmt->groupBy->columns->empty();
  bool has_aggregates = false;
  
  std::vector<planner::AggregateTerm> aggregates;
  std::vector<std::string> group_by_columns;
  std::unordered_set<std::string> group_by_set;
  std::unordered_set<std::string> selected_columns;
  
  // First pass: identify aggregate functions and collect all selected columns
  if (stmt->selectList) {
    for (auto* expr : *stmt->selectList) {
      if (expr->type == hsql::kExprFunctionRef) {
        has_aggregates = true;
        
        // Extract function name
        std::string func_name = expr->name ? expr->name : "";
        std::transform(func_name.begin(), func_name.end(), func_name.begin(), ::toupper);
        
        // Check if it's a supported aggregate function
        if (func_name != "COUNT" && func_name != "SUM" && func_name != "AVG" && 
            func_name != "MIN" && func_name != "MAX") {
          std::cerr << "Error: Unsupported aggregate function: " << func_name << std::endl;
          return nullptr;
        }
        
        // Extract column name (or * for COUNT(*))
        std::string col_name;
        if (expr->exprList && !expr->exprList->empty()) {
          auto* arg_expr = expr->exprList->at(0);
          if (arg_expr->type == hsql::kExprStar) {
            col_name = "*";
          } else if (arg_expr->type == hsql::kExprColumnRef && arg_expr->name) {
            col_name = arg_expr->name;
          }
        }
        
        if (col_name.empty() && func_name != "COUNT") {
          std::cerr << "Error: Aggregate function must have a column argument" << std::endl;
          return nullptr;
        }
        
        aggregates.push_back({func_name, col_name});
        
      } else if (expr->type == hsql::kExprColumnRef) {
        if (expr->name) {
          selected_columns.insert(expr->name);
        }
      } else if (expr->type == hsql::kExprStar) {
        // SELECT * with aggregates is not allowed
        if (has_aggregates || has_group_by) {
          std::cerr << "Error: Cannot use SELECT * with GROUP BY or aggregate functions" << std::endl;
          return nullptr;
        }
      }
    }
  }
  
  // Parse GROUP BY columns
  if (has_group_by) {
    for (auto* expr : *stmt->groupBy->columns) {
      if (expr->type == hsql::kExprColumnRef && expr->name) {
        std::string col_name = expr->name;
        group_by_columns.push_back(col_name);
        group_by_set.insert(col_name);
      } else {
        std::cerr << "Error: GROUP BY only supports column references" << std::endl;
        return nullptr;
      }
    }
  }
  
  // Validation: If GROUP BY exists, ensure all selected columns are either:
  // 1. In the GROUP BY clause, OR
  // 2. Used in an aggregate function
  if (has_group_by || has_aggregates) {
    for (const auto& col : selected_columns) {
      if (group_by_set.find(col) == group_by_set.end()) {
        // Column is not in GROUP BY, so it must be in an aggregate function
        // This is implicitly enforced by our parsing above (aggregates are separate from selected_columns)
        // But if we have GROUP BY without putting all non-aggregate columns in it, that's an error
        std::cerr << "Error: Column '" << col << "' must appear in the GROUP BY clause or be used in an aggregate function" << std::endl;
        return nullptr;
      }
    }
    
    // If we have aggregates but no GROUP BY, treat it as a global aggregation
    if (has_aggregates && !has_group_by) {
      // Global aggregation - no grouping columns
      group_by_columns.clear();
    }
    
    // Create AggregatePlan
    std::vector<std::unique_ptr<planner::AbstractPlan>> children;
    children.push_back(std::move(plan));
    
    return std::make_unique<planner::AggregatePlan>(std::move(aggregates), std::move(group_by_columns), std::move(children));
  }
  
  // No GROUP BY or aggregates, return plan as is
  return plan;
}

}  // namespace parser
}  // namespace sharddb
