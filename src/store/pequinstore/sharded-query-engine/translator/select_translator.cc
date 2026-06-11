#include "statement_translator.h"
#include "scan_plan_factory.h"
#include "../planner/index_scan_plan.h"
#include "../planner/limit_plan.h"
#include "../planner/order_by_plan.h"
#include "../planner/aggregate_plan.h"
#include "../planner/join_plan.h"
#include "../catalog/catalog.h"
#include "../../../common/partitioner.h"
#include <iostream>
#include <functional>
#include <set>
#include <unordered_set>

namespace sharddb {
namespace parser {

namespace {

bool FlattenInnerJoinTree(const hsql::TableRef *ref,
    std::vector<std::string> &table_names,
    std::vector<const hsql::Expr *> &join_conditions,
    bool &only_inner_or_cross) {
  if (ref == nullptr) return false;

  if (ref->type == hsql::kTableName) {
    if (ref->name == nullptr) return false;
    table_names.emplace_back(ref->name);
    return true;
  }

  if (ref->type != hsql::kTableJoin || ref->join == nullptr) {
    return false;
  }

  const hsql::JoinDefinition *j = ref->join;
  if (j->type != hsql::kJoinInner && j->type != hsql::kJoinCross) {
    only_inner_or_cross = false;
    return false;
  }

  if (!FlattenInnerJoinTree(j->left, table_names, join_conditions,
      only_inner_or_cross)) {
    return false;
  }
  if (!FlattenInnerJoinTree(j->right, table_names, join_conditions,
      only_inner_or_cross)) {
    return false;
  }

  if (j->condition != nullptr) {
    join_conditions.push_back(j->condition);
  }
  return true;
}

bool IsTrivialTrueCondition(const hsql::Expr *expr) {
  if (expr == nullptr || expr->type != hsql::kExprOperator) return false;
  if (expr->opType != hsql::kOpEquals) return false;
  if (expr->expr == nullptr || expr->expr2 == nullptr) return false;

  if (expr->expr->type == hsql::kExprLiteralInt &&
      expr->expr2->type == hsql::kExprLiteralInt) {
    return expr->expr->ival == expr->expr2->ival;
  }

  if (expr->expr->type == hsql::kExprLiteralFloat &&
      expr->expr2->type == hsql::kExprLiteralFloat) {
    return expr->expr->fval == expr->expr2->fval;
  }

  if (expr->expr->type == hsql::kExprLiteralString &&
      expr->expr2->type == hsql::kExprLiteralString &&
      expr->expr->name != nullptr && expr->expr2->name != nullptr) {
    return std::string(expr->expr->name) == std::string(expr->expr2->name);
  }

  return false;
}

void BuildJoinOutputColumnsFromSelect(
    const hsql::SelectStatement* stmt,
    std::vector<std::string>& output_columns,
    std::vector<std::string>& output_unqual_columns) {
  output_columns.clear();
  output_unqual_columns.clear();
  if (!stmt || !stmt->selectList) {
    return;
  }

  for (auto* expr : *stmt->selectList) {
    if (!expr) continue;
    if (expr->type == hsql::kExprStar) {
      output_columns.clear();
      output_unqual_columns.clear();
      return;
    }

    if (expr->type == hsql::kExprColumnRef && expr->name) {
      std::string unqual = expr->name;
      std::string qual = unqual;
      if (expr->table && expr->table[0] != '\0') {
        qual = std::string(expr->table) + "." + unqual;
      }
      output_columns.push_back(std::move(qual));
      output_unqual_columns.push_back(std::move(unqual));
      continue;
    }

    // Aggregate wrappers consume the join output; provide function arg columns
    // when present so child rows still carry needed values.
    if (expr->type == hsql::kExprFunctionRef && expr->exprList && !expr->exprList->empty()) {
      auto* arg_expr = expr->exprList->at(0);
      if (arg_expr && arg_expr->type == hsql::kExprColumnRef && arg_expr->name) {
        std::string unqual = arg_expr->name;
        std::string qual = unqual;
        if (arg_expr->table && arg_expr->table[0] != '\0') {
          qual = std::string(arg_expr->table) + "." + unqual;
        }
        output_columns.push_back(std::move(qual));
        output_unqual_columns.push_back(std::move(unqual));
      }
    }
  }
}

}  // namespace

std::vector<planner::JoinKeyPair> StatementTranslator::ExtractNWayJoinKeys(
    const planner::PredicateExpression* predicate,
    const std::vector<std::string>& table_names,
    catalog::Catalog* catalog) {

  std::vector<planner::JoinKeyPair> result;
  if (!predicate || !catalog || table_names.size() < 2) return result;

  for (size_t i = 0; i < table_names.size(); ++i) {
    for (size_t j = i + 1; j < table_names.size(); ++j) {
      auto* le = catalog->GetTable(table_names[i]);
      auto* re = catalog->GetTable(table_names[j]);
      if (!le || !re) continue;

      std::vector<std::unique_ptr<planner::PredicateExpression>> lp, rp, res;
      std::vector<planner::JoinKeyPair> keys;
      DecomposeJoinPredicate(predicate,
                             le->GetSchema(), re->GetSchema(),
                             table_names[i], table_names[j],
                             lp, rp, keys, res);

      for (auto& kp : keys) {
        // Deduplicate: skip if this (left_column, right_column) pair was
        // already captured from a different table-pair combination.
        bool already_have = false;
        for (const auto& existing : result) {
          if (existing.left_column == kp.left_column &&
              existing.right_column == kp.right_column) {
            already_have = true;
            break;
          }
        }
        if (!already_have) result.push_back(std::move(kp));
      }
    }
  }

  return result;
}

std::unique_ptr<planner::AbstractPlan> StatementTranslator::TranslateSelect(const hsql::SelectStatement* stmt) {
  using namespace planner;
  
  if (!stmt) return nullptr;
  
  if (!stmt->fromTable) {
    Warning("Error: SELECT statement must have a FROM clause");
    return nullptr;
  }

  std::vector<std::string> join_output_columns;
  std::vector<std::string> join_output_unqual_columns;
  BuildJoinOutputColumnsFromSelect(stmt, join_output_columns,
                                   join_output_unqual_columns);

  // Check if this is an explicit JOIN query.
  if (stmt->fromTable->join) {
    std::vector<std::string> joined_tables;
    std::vector<const hsql::Expr *> join_conditions;
    bool only_inner_or_cross = true;
    bool flattened_inner = FlattenInnerJoinTree(stmt->fromTable, joined_tables,
        join_conditions, only_inner_or_cross);

    if (flattened_inner && only_inner_or_cross && joined_tables.size() >= 3) {
      std::unique_ptr<planner::PredicateExpression> combined_predicate;
        auto append_and = [](std::unique_ptr<planner::PredicateExpression> lhs,
                   std::unique_ptr<planner::PredicateExpression> rhs)
          -> std::unique_ptr<planner::PredicateExpression> {
        if (!lhs) return rhs;
        if (!rhs) return lhs;
        return std::make_unique<planner::BinaryLogicalExpression>(
            planner::PredicateExprType::LOGICAL_AND, std::move(lhs),
            std::move(rhs));
      };

      for (const hsql::Expr *cond : join_conditions) {
        auto on_pred = BuildPredicateExpression(cond);
        if (!on_pred) {
          Warning("Error: Failed to build JOIN ON predicate");
          return nullptr;
        }
        combined_predicate = append_and(std::move(combined_predicate),
            std::move(on_pred));
      }

      if (stmt->whereClause) {
        auto where_pred = BuildPredicateExpression(stmt->whereClause);
        if (!where_pred) {
          Warning("Error: Failed to build WHERE predicate for JOIN");
          return nullptr;
        }
        combined_predicate = append_and(std::move(combined_predicate),
            std::move(where_pred));
      }

      std::unique_ptr<planner::AbstractPlan> left_scan_plan;
      std::unique_ptr<planner::AbstractPlan> right_scan_plan;
      std::vector<std::unique_ptr<planner::AbstractPlan>> extra_children;

      if (catalog_) {
        left_scan_plan = ScanPlanFactory::CreateScanPlan(
            catalog_, joined_tables[0], nullptr, {}, {}, nullptr,
            left_probe_nlj_threshold_);
        right_scan_plan = ScanPlanFactory::CreateScanPlan(
            catalog_, joined_tables[1], nullptr, {}, {}, nullptr,
            left_probe_nlj_threshold_);
        for (size_t i = 2; i < joined_tables.size(); ++i) {
          extra_children.push_back(ScanPlanFactory::CreateScanPlan(
              catalog_, joined_tables[i], nullptr, {}, {}, nullptr,
              left_probe_nlj_threshold_));
        }
      }

      auto join_plan = std::make_unique<planner::JoinPlan>(
          planner::JoinType::INNER,
          "", "",
          joined_tables[0],
          joined_tables[1],
          std::move(combined_predicate),
          std::move(extra_children),
          nullptr);

      if (left_scan_plan) join_plan->SetLeftChildPlan(std::move(left_scan_plan));
      if (right_scan_plan) join_plan->SetRightChildPlan(std::move(right_scan_plan));
      join_plan->SetOutputColumns(join_output_columns, join_output_unqual_columns);
      join_plan->SetJoinKeys(ExtractNWayJoinKeys(combined_predicate.get(), joined_tables, catalog_));

      auto grouped_plan = WrapWithGroupByIfNeeded(std::move(join_plan), stmt);
      auto ordered_plan = WrapWithOrderByIfNeeded(std::move(grouped_plan), stmt);
      auto final_plan = WrapWithLimitIfNeeded(std::move(ordered_plan), stmt);
      AnnotatePlanShardRouting(final_plan.get());
      return final_plan;
    }

    auto* join = stmt->fromTable->join;

    planner::JoinType join_type;
    bool supported_join_type = true;
    switch (join->type) {
      case hsql::kJoinInner: join_type = planner::JoinType::INNER; break;
      case hsql::kJoinLeft:  join_type = planner::JoinType::LEFT;  break;
      case hsql::kJoinRight: join_type = planner::JoinType::RIGHT; break;
      case hsql::kJoinFull:  join_type = planner::JoinType::FULL;  break;
      default:
        supported_join_type = false;
        break;
    }

    // Route explicit JOIN with simple table refs through decomposition path
    // for INNER/LEFT/RIGHT/FULL. Other join forms keep legacy behavior.
    bool can_decompose =
        supported_join_type &&
        join->left && join->left->type == hsql::kTableName && join->left->name &&
        join->right && join->right->type == hsql::kTableName && join->right->name;

    if (!can_decompose) {
      std::unique_ptr<planner::PredicateExpression> where_predicate;
      if (stmt->whereClause) {
        where_predicate = BuildPredicateExpression(stmt->whereClause);
        if (!where_predicate) {
          Warning("Error: Failed to build WHERE predicate for JOIN");
          return nullptr;
        }
      }
      auto join_plan = PlanJoinIfNeeded(nullptr, stmt, std::move(where_predicate));
      if (!join_plan) {
        Warning("Error: Failed to create JOIN plan");
        return nullptr;
      }
      auto grouped_plan = WrapWithGroupByIfNeeded(std::move(join_plan), stmt);
      auto ordered_plan = WrapWithOrderByIfNeeded(std::move(grouped_plan), stmt);
      auto final_plan = WrapWithLimitIfNeeded(std::move(ordered_plan), stmt);
      AnnotatePlanShardRouting(final_plan.get());
      return final_plan;
    }

    std::string left_table = join->left->name;
    std::string right_table = join->right->name;
    std::string left_ref_name =
      (join->left->alias && join->left->alias->name && join->left->alias->name[0] != '\0')
        ? join->left->alias->name : left_table;
    std::string right_ref_name =
      (join->right->alias && join->right->alias->name && join->right->alias->name[0] != '\0')
        ? join->right->alias->name : right_table;

    std::unique_ptr<planner::PredicateExpression> on_predicate;
    if (join->condition) {
      on_predicate = BuildPredicateExpression(join->condition);
      if (!on_predicate) {
        if (!IsTrivialTrueCondition(join->condition)) {
          Warning("Error: Failed to build JOIN ON predicate");
          return nullptr;
        }
      }
    }

    std::unique_ptr<planner::PredicateExpression> where_predicate;
    if (stmt->whereClause) {
      where_predicate = BuildPredicateExpression(stmt->whereClause);
      if (!where_predicate) {
        Warning("Error: Failed to build WHERE predicate for JOIN");
        return nullptr;
      }
    }

    // INNER JOIN: decompose ON + WHERE together.
    // OUTER JOINs: decompose ON only (WHERE must remain post-join to preserve semantics).
    std::unique_ptr<planner::PredicateExpression> decompose_predicate;
    std::unique_ptr<planner::PredicateExpression> join_predicate;
    std::unique_ptr<planner::PredicateExpression> where_for_join_plan;
    if (join_type == planner::JoinType::INNER) {
      if (on_predicate && where_predicate) {
        decompose_predicate = std::make_unique<planner::BinaryLogicalExpression>(
            planner::PredicateExprType::LOGICAL_AND,
            std::move(on_predicate), std::move(where_predicate));
      } else if (on_predicate) {
        decompose_predicate = std::move(on_predicate);
      } else {
        decompose_predicate = std::move(where_predicate);
      }
      join_predicate = decompose_predicate ? decompose_predicate->Clone() : nullptr;
      where_for_join_plan = nullptr;
    } else {
      decompose_predicate = on_predicate ? on_predicate->Clone() : nullptr;
      join_predicate = std::move(on_predicate);      // ON only
      where_for_join_plan = std::move(where_predicate);  // preserve post-join WHERE
    }

    const catalog::TableSchema* left_schema = nullptr;
    const catalog::TableSchema* right_schema = nullptr;
    if (catalog_) {
      auto* le = catalog_->GetTable(left_table);
      auto* re = catalog_->GetTable(right_table);
      if (le) left_schema = le->GetSchema();
      if (re) right_schema = re->GetSchema();
    }

    std::vector<std::unique_ptr<planner::PredicateExpression>> left_parts, right_parts, residual_parts;
    std::vector<planner::JoinKeyPair> join_keys;

    if (decompose_predicate && left_schema && right_schema) {
      DecomposeJoinPredicate(decompose_predicate.get(),
                             left_schema, right_schema,
                             left_ref_name, right_ref_name,
                             left_parts, right_parts, join_keys, residual_parts);

      // Outer-join safety for ON pushdown:
      // LEFT JOIN: cannot push left-only ON filters to left child.
      // RIGHT JOIN: cannot push right-only ON filters to right child.
      // FULL JOIN: do not push single-table ON filters.
      if (join_type == planner::JoinType::LEFT) {
        left_parts.clear();
      } else if (join_type == planner::JoinType::RIGHT) {
        right_parts.clear();
      } else if (join_type == planner::JoinType::FULL) {
        left_parts.clear();
        right_parts.clear();
      }
    }

    std::vector<std::string> left_proj_cols, right_proj_cols;
    auto collect_pred_cols = [&](const planner::PredicateExpression* pred,
                                 const catalog::TableSchema* schema,
                                 std::unordered_set<std::string>& cols) {
      if (!pred || !schema) return;
      std::vector<std::string> extracted;
      ExtractPredicateColumns(pred, extracted);
      for (const auto& c : extracted) {
        if (schema->GetColumnIndex(c) >= 0) cols.insert(c);
      }
    };

    std::unordered_set<std::string> left_needed, right_needed;
    if (stmt->selectList) {
      for (auto* expr : *stmt->selectList) {
        if (expr->type == hsql::kExprStar) {
          left_needed.clear();
          right_needed.clear();
          break;
        }
        const char* col_name = nullptr;
        if (expr->type == hsql::kExprColumnRef) col_name = expr->name;
        else if (expr->type == hsql::kExprFunctionRef && expr->exprList && !expr->exprList->empty()) {
          auto* arg = expr->exprList->at(0);
          if (arg->type == hsql::kExprColumnRef) col_name = arg->name;
        }
        if (col_name && left_schema && left_schema->GetColumnIndex(col_name) >= 0)
          left_needed.insert(col_name);
        if (col_name && right_schema && right_schema->GetColumnIndex(col_name) >= 0)
          right_needed.insert(col_name);
      }
    }

    for (const auto& kp : join_keys) {
      if (!kp.left_column.empty()) left_needed.insert(kp.left_column);
      if (!kp.right_column.empty()) right_needed.insert(kp.right_column);
    }

    for (const auto& rp : residual_parts) {
      collect_pred_cols(rp.get(), left_schema, left_needed);
      collect_pred_cols(rp.get(), right_schema, right_needed);
    }

    if (stmt->groupBy && stmt->groupBy->columns) {
      for (auto* ge : *stmt->groupBy->columns) {
        if (ge->type == hsql::kExprColumnRef && ge->name) {
          if (left_schema && left_schema->GetColumnIndex(ge->name) >= 0) left_needed.insert(ge->name);
          if (right_schema && right_schema->GetColumnIndex(ge->name) >= 0) right_needed.insert(ge->name);
        }
      }
    }
    if (stmt->order) {
      for (auto* od : *stmt->order) {
        if (od->expr && od->expr->type == hsql::kExprColumnRef && od->expr->name) {
          if (left_schema && left_schema->GetColumnIndex(od->expr->name) >= 0) left_needed.insert(od->expr->name);
          if (right_schema && right_schema->GetColumnIndex(od->expr->name) >= 0) right_needed.insert(od->expr->name);
        }
      }
    }

    bool select_star = false;
    if (stmt->selectList) {
      for (auto* expr : *stmt->selectList) {
        if (expr->type == hsql::kExprStar) { select_star = true; break; }
      }
    }
    if (!select_star) {
      left_proj_cols.assign(left_needed.begin(), left_needed.end());
      right_proj_cols.assign(right_needed.begin(), right_needed.end());
    }

    auto left_filter = CombineWithAnd(left_parts);
    auto right_filter = CombineWithAnd(right_parts);

    // For self-joins (same physical table on both sides), transitive
    // propagation across aliases is unsafe and can leak one side's filters
    // to the other side.
    const planner::PredicateExpression* transitive_context =
      (left_table == right_table) ? nullptr : decompose_predicate.get();

    std::unique_ptr<planner::AbstractPlan> left_scan_plan;
    std::unique_ptr<planner::AbstractPlan> right_scan_plan;
    if (catalog_) {
      left_scan_plan = ScanPlanFactory::CreateScanPlan(
          catalog_, left_table, left_filter ? left_filter->Clone() : nullptr,
        left_proj_cols, {}, transitive_context, left_probe_nlj_threshold_);
      right_scan_plan = ScanPlanFactory::CreateScanPlan(
          catalog_, right_table, right_filter ? right_filter->Clone() : nullptr,
        right_proj_cols, {}, transitive_context, left_probe_nlj_threshold_);
    }

    std::vector<std::unique_ptr<planner::AbstractPlan>> children;
    auto join_plan = std::make_unique<planner::JoinPlan>(
      join_type,
        "", "",
        left_ref_name,
        right_ref_name,
      std::move(join_predicate),
        std::move(children),
      std::move(where_for_join_plan));

    if (left_scan_plan) join_plan->SetLeftChildPlan(std::move(left_scan_plan));
    if (right_scan_plan) join_plan->SetRightChildPlan(std::move(right_scan_plan));
    join_plan->SetOutputColumns(join_output_columns, join_output_unqual_columns);
    join_plan->SetLeftFilterPredicate(std::move(left_filter));
    join_plan->SetRightFilterPredicate(std::move(right_filter));
    join_plan->SetJoinKeys(std::move(join_keys));
    join_plan->SetResidualPredicate(CombineWithAnd(residual_parts));

    auto grouped_plan = WrapWithGroupByIfNeeded(std::move(join_plan), stmt);
    auto ordered_plan = WrapWithOrderByIfNeeded(std::move(grouped_plan), stmt);
    auto final_plan = WrapWithLimitIfNeeded(std::move(ordered_plan), stmt);
    AnnotatePlanShardRouting(final_plan.get());
    return final_plan;
  }

  // Handle cross-product (comma-separated tables in FROM clause):
  //   FROM table1, table2  →  INNER JOIN with all WHERE conditions
  if (stmt->fromTable->type == hsql::kTableCrossProduct && stmt->fromTable->list) {
    auto* table_list = stmt->fromTable->list;
    if (table_list->size() < 2) {
      Warning("Error: Cross-product requires at least 2 tables");
      return nullptr;
    }
    if (table_list->size() > 2) {
      // N-way cross-product path:
      // Build one scan child per table and evaluate the full WHERE predicate
      // in the JoinExecutor's N-way predicate evaluator.
      std::vector<std::string> table_names;
      table_names.reserve(table_list->size());
      for (size_t i = 0; i < table_list->size(); ++i) {
        auto* ref = (*table_list)[i];
        if (!ref || ref->type != hsql::kTableName || !ref->name) {
          Warning("Error: Cross-product tables must be simple table references");
          return nullptr;
        }
        table_names.emplace_back(ref->name);
      }

      std::unique_ptr<planner::PredicateExpression> where_predicate;
      if (stmt->whereClause) {
        where_predicate = BuildPredicateExpression(stmt->whereClause);
        if (!where_predicate) {
          Warning("Error: Failed to build WHERE predicate for cross-product");
          return nullptr;
        }
      }

      std::vector<std::unique_ptr<planner::AbstractPlan>> scan_plans;
      scan_plans.reserve(table_names.size());
      for (const auto& table_name : table_names) {
        std::vector<std::string> projection_cols;  // empty => select all
        if (catalog_) {
          scan_plans.push_back(ScanPlanFactory::CreateScanPlan(
              catalog_, table_name, nullptr,
              projection_cols, {}, where_predicate.get(), left_probe_nlj_threshold_));
        } else {
          scan_plans.push_back(std::make_unique<planner::SeqScanPlan>(
              table_name, nullptr, projection_cols,
              std::vector<std::unique_ptr<planner::AbstractPlan>>{}));
        }
      }

      std::vector<std::unique_ptr<planner::AbstractPlan>> extra_children;
      extra_children.reserve(table_names.size() - 2);
      for (size_t i = 2; i < scan_plans.size(); ++i) {
        extra_children.push_back(std::move(scan_plans[i]));
      }

      auto join_plan = std::make_unique<planner::JoinPlan>(
          planner::JoinType::INNER,
          "", "",
          table_names[0],
          table_names[1],
          where_predicate ? where_predicate->Clone() : nullptr,
          std::move(extra_children),
          nullptr);

      if (scan_plans[0]) join_plan->SetLeftChildPlan(std::move(scan_plans[0]));
      if (scan_plans[1]) join_plan->SetRightChildPlan(std::move(scan_plans[1]));
      join_plan->SetOutputColumns(join_output_columns, join_output_unqual_columns);
      join_plan->SetJoinKeys(ExtractNWayJoinKeys(where_predicate.get(), table_names, catalog_));

      auto grouped_plan = WrapWithGroupByIfNeeded(std::move(join_plan), stmt);
      auto ordered_plan = WrapWithOrderByIfNeeded(std::move(grouped_plan), stmt);
      auto final_plan = WrapWithLimitIfNeeded(std::move(ordered_plan), stmt);
      AnnotatePlanShardRouting(final_plan.get());
      return final_plan;
    }

    // Extract the two table names
    auto* left_ref  = (*table_list)[0];
    auto* right_ref = (*table_list)[1];
    if (!left_ref || left_ref->type != hsql::kTableName || !left_ref->name ||
        !right_ref || right_ref->type != hsql::kTableName || !right_ref->name) {
      Warning("Error: Cross-product tables must be simple table references");
      return nullptr;
    }
    std::string left_table  = left_ref->name;
    std::string right_table = right_ref->name;

    // Build the entire WHERE clause as a predicate tree first.
    std::unique_ptr<planner::PredicateExpression> where_predicate;
    if (stmt->whereClause) {
      where_predicate = BuildPredicateExpression(stmt->whereClause);
      if (!where_predicate) {
        Warning("Error: Failed to build WHERE predicate for cross-product");
        return nullptr;
      }
    }

    // --- Predicate pushdown + hash-join key extraction ---
    // We need the schemas to classify columns → look them up in the catalog.
    const catalog::TableSchema* left_schema  = nullptr;
    const catalog::TableSchema* right_schema = nullptr;
    if (catalog_) {
      auto* le = catalog_->GetTable(left_table);
      auto* re = catalog_->GetTable(right_table);
      if (le) left_schema  = le->GetSchema();
      if (re) right_schema = re->GetSchema();
    }

    std::vector<std::unique_ptr<planner::PredicateExpression>> left_parts, right_parts, residual_parts;
    std::vector<planner::JoinKeyPair> join_keys;

    if (where_predicate && left_schema && right_schema) {
      DecomposeJoinPredicate(where_predicate.get(),
                             left_schema, right_schema,
                             left_table, right_table,
                             left_parts, right_parts, join_keys, residual_parts);
    }

    // ----------------------------------------------------------------
    // Build column projection lists for each table.
    // Only columns needed for: join keys, residual predicate, and final
    // SELECT output are projected from each child scan.
    // ----------------------------------------------------------------
    std::vector<std::string> left_proj_cols, right_proj_cols;
    // Helper: collect columns referenced in a predicate for one table
    auto collect_pred_cols = [&](const planner::PredicateExpression* pred,
                                  const catalog::TableSchema* schema,
                                  std::unordered_set<std::string>& cols) {
      if (!pred || !schema) return;
      std::vector<std::string> extracted;
      ExtractPredicateColumns(pred, extracted);
      for (const auto& c : extracted) {
        if (schema->GetColumnIndex(c) >= 0) cols.insert(c);
      }
    };

    // Seed from SELECT list
    std::unordered_set<std::string> left_needed, right_needed;
    if (stmt->selectList) {
      for (auto* expr : *stmt->selectList) {
        if (expr->type == hsql::kExprStar) {
          // SELECT * — need all columns; leave projection empty (= all)
          left_needed.clear();
          right_needed.clear();
          break;
        }
        const char* col_name = nullptr;
        if (expr->type == hsql::kExprColumnRef) col_name = expr->name;
        else if (expr->type == hsql::kExprFunctionRef && expr->exprList && !expr->exprList->empty()) {
          auto* arg = expr->exprList->at(0);
          if (arg->type == hsql::kExprColumnRef) col_name = arg->name;
        }
        if (col_name && left_schema && left_schema->GetColumnIndex(col_name) >= 0)
          left_needed.insert(col_name);
        if (col_name && right_schema && right_schema->GetColumnIndex(col_name) >= 0)
          right_needed.insert(col_name);
      }
    }

    // Add join key columns
    for (const auto& kp : join_keys) {
      if (!kp.left_column.empty())  left_needed.insert(kp.left_column);
      if (!kp.right_column.empty()) right_needed.insert(kp.right_column);
    }

    // Add columns from residual cross-table predicate
    for (const auto& rp : residual_parts) {
      collect_pred_cols(rp.get(), left_schema, left_needed);
      collect_pred_cols(rp.get(), right_schema, right_needed);
    }

    // Add GROUP BY / ORDER BY columns
    if (stmt->groupBy && stmt->groupBy->columns) {
      for (auto* ge : *stmt->groupBy->columns) {
        if (ge->type == hsql::kExprColumnRef && ge->name) {
          if (left_schema && left_schema->GetColumnIndex(ge->name) >= 0) left_needed.insert(ge->name);
          if (right_schema && right_schema->GetColumnIndex(ge->name) >= 0) right_needed.insert(ge->name);
        }
      }
    }
    if (stmt->order) {
      for (auto* od : *stmt->order) {
        if (od->expr && od->expr->type == hsql::kExprColumnRef && od->expr->name) {
          if (left_schema && left_schema->GetColumnIndex(od->expr->name) >= 0) left_needed.insert(od->expr->name);
          if (right_schema && right_schema->GetColumnIndex(od->expr->name) >= 0) right_needed.insert(od->expr->name);
        }
      }
    }

    // If any SELECT * was encountered, leave projections empty (= all columns).
    // Otherwise convert sets to vectors.
    bool select_star = false;
    if (stmt->selectList) {
      for (auto* expr : *stmt->selectList) {
        if (expr->type == hsql::kExprStar) { select_star = true; break; }
      }
    }
    if (!select_star) {
      left_proj_cols.assign(left_needed.begin(), left_needed.end());
      right_proj_cols.assign(right_needed.begin(), right_needed.end());
    }

    // ----------------------------------------------------------------
    // Create child scan plans for left and right tables with pushed-
    // down single-table predicates and column projections.
    // ----------------------------------------------------------------
    auto left_filter  = CombineWithAnd(left_parts);
    auto right_filter = CombineWithAnd(right_parts);

    std::unique_ptr<planner::AbstractPlan> left_scan_plan;
    std::unique_ptr<planner::AbstractPlan> right_scan_plan;

    if (catalog_) {
      left_scan_plan = ScanPlanFactory::CreateScanPlan(
          catalog_, left_table, left_filter ? left_filter->Clone() : nullptr,
          left_proj_cols, {}, where_predicate.get(), left_probe_nlj_threshold_);
      right_scan_plan = ScanPlanFactory::CreateScanPlan(
          catalog_, right_table, right_filter ? right_filter->Clone() : nullptr,
          right_proj_cols, {}, where_predicate.get(), left_probe_nlj_threshold_);
    }

    // ----------------------------------------------------------------
    // Create the JoinPlan with child scan plans
    // ----------------------------------------------------------------
    std::vector<std::unique_ptr<planner::AbstractPlan>> children;
    auto join_plan = std::make_unique<planner::JoinPlan>(
        planner::JoinType::INNER,
        "",  // no explicit left join col
        "",  // no explicit right join col
        left_table,
        right_table,
        nullptr,                       // no ON predicate — cross product
        std::move(children),
        std::move(where_predicate));   // WHERE kept as full fallback

    // Attach child scan plans (with predicates + column projections)
    if (left_scan_plan)  join_plan->SetLeftChildPlan(std::move(left_scan_plan));
    if (right_scan_plan) join_plan->SetRightChildPlan(std::move(right_scan_plan));
    join_plan->SetOutputColumns(join_output_columns, join_output_unqual_columns);

    // Attach legacy inline filters as backup (used if child plans fail)
    join_plan->SetLeftFilterPredicate(std::move(left_filter));
    join_plan->SetRightFilterPredicate(std::move(right_filter));

    // Attach join keys and residual for hash/merge join
    join_plan->SetJoinKeys(std::move(join_keys));
    join_plan->SetResidualPredicate(CombineWithAnd(residual_parts));

    // Wrap in GROUP BY, ORDER BY, then LIMIT
    auto grouped_plan = WrapWithGroupByIfNeeded(std::move(join_plan), stmt);
    auto ordered_plan = WrapWithOrderByIfNeeded(std::move(grouped_plan), stmt);
    auto final_plan = WrapWithLimitIfNeeded(std::move(ordered_plan), stmt);
    AnnotatePlanShardRouting(final_plan.get());
    return final_plan;
  }

  // Get table name for simple (non-JOIN) queries
  std::string table_name;
  if (stmt->fromTable->type == hsql::kTableName) {
    table_name = stmt->fromTable->name ? stmt->fromTable->name : "";
  } else {
    Warning("Error: Only simple table references supported in FROM clause");
    return nullptr;
  }

  if (table_name.empty()) {
    Warning("Error: Table name is empty in SELECT");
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
        Warning("Error: Unsupported expression type in SELECT list");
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
      Warning("Error: Failed to build predicate expression from WHERE clause");
      return nullptr;
    }
  }

  // Use ScanPlanFactory to create optimal scan plan (IndexScan or SeqScan)
  auto scan_plan = ScanPlanFactory::CreateScanPlan(
      catalog_,
      std::move(table_name),
      std::move(predicate_expr),
      std::move(projection_columns),
      std::move(children),
      nullptr,
      left_probe_nlj_threshold_);
  
  // Wrap in GROUP BY, ORDER BY, then LIMIT
  auto grouped_plan = WrapWithGroupByIfNeeded(std::move(scan_plan), stmt);
  auto ordered_plan = WrapWithOrderByIfNeeded(std::move(grouped_plan), stmt);
  auto final_plan = WrapWithLimitIfNeeded(std::move(ordered_plan), stmt);
  AnnotatePlanShardRouting(final_plan.get());
  return final_plan;
}

void StatementTranslator::AddRoutedGroupsForScan(
    const std::string& table_name,
    const planner::PredicateExpression* predicate,
    std::set<uint64_t>& out_groups) const {
  if (server_partitioner_ == nullptr || table_name.empty() || num_groups_ <= 1 || num_shards_ <= 1) {
    return;
  }

  std::string routing_query = "SELECT * FROM " + table_name;
  if (predicate != nullptr) {
    const std::string pred = predicate->ToString();
    if (!pred.empty()) {
      routing_query += " WHERE " + pred;
    } else {
      // no predicate, return
      return;
    }
  } else {
    // no predicate, return.
    return;
  }

  const std::vector<int> empty_txn_groups;
  uint64_t shard = (*server_partitioner_)(
      table_name,
      routing_query,
      num_shards_,
      static_cast<int>(local_group_),
      empty_txn_groups,
      false);

  if (shard == kAllShardsPartition) {
    for (uint64_t g = 0; g < num_groups_; ++g) {
      out_groups.insert(g);
    }
    return;
  }

  out_groups.insert(shard % num_groups_);
}

void StatementTranslator::AnnotatePlanShardRouting(planner::AbstractPlan* plan) const {
  if (plan == nullptr) {
    return;
  }

  std::set<uint64_t> groups;
  for (const auto& child : plan->GetChildren()) {
    AnnotatePlanShardRouting(child.get());
    if (child && child->HasRoutedGroups()) {
      const auto& child_groups = child->GetRoutedGroups();
      groups.insert(child_groups.begin(), child_groups.end());
    }
  }

  using planner::PlanType;
  switch (plan->GetType()) {
    case PlanType::SeqScan: {
      const auto* seq_scan = dynamic_cast<const planner::SeqScanPlan*>(plan);
      if (seq_scan != nullptr) {
        AddRoutedGroupsForScan(
            seq_scan->GetTableName(),
            seq_scan->GetPredicateExpression(),
            groups);
      }
      break;
    }
    case PlanType::IndexScan: {
      const auto* index_scan = dynamic_cast<const planner::IndexScanPlan*>(plan);
      if (index_scan != nullptr) {
        AddRoutedGroupsForScan(
            index_scan->GetTableName(),
            index_scan->GetPredicate(),
            groups);
      }
      break;
    }
    case PlanType::Join: {
      const auto* join_plan = dynamic_cast<const planner::JoinPlan*>(plan);
      if (join_plan != nullptr) {
        if (join_plan->HasLeftChildPlan()) {
          AnnotatePlanShardRouting(const_cast<planner::AbstractPlan*>(join_plan->GetLeftChildPlan()));
          const auto* left_child = join_plan->GetLeftChildPlan();
          if (left_child && left_child->HasRoutedGroups()) {
            const auto& left_groups = left_child->GetRoutedGroups();
            groups.insert(left_groups.begin(), left_groups.end());
          }
        } else if (!join_plan->GetTable1().empty()) {
          AddRoutedGroupsForScan(
              join_plan->GetTable1(),
              join_plan->GetLeftFilterPredicate(),
              groups);
        }

        if (join_plan->HasRightChildPlan()) {
          AnnotatePlanShardRouting(const_cast<planner::AbstractPlan*>(join_plan->GetRightChildPlan()));
          const auto* right_child = join_plan->GetRightChildPlan();
          if (right_child && right_child->HasRoutedGroups()) {
            const auto& right_groups = right_child->GetRoutedGroups();
            groups.insert(right_groups.begin(), right_groups.end());
          }
        } else if (!join_plan->GetTable2().empty()) {
          AddRoutedGroupsForScan(
              join_plan->GetTable2(),
              join_plan->GetRightFilterPredicate(),
              groups);
        }
      }
      break;
    }
    default:
      break;
  }

  if (!groups.empty()) {
    plan->SetRoutedGroups(std::move(groups));
  }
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
      Warning("Error: Failed to build predicate expression from JOIN on clause");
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

  std::vector<std::string> join_output_columns;
  std::vector<std::string> join_output_unqual_columns;
  BuildJoinOutputColumnsFromSelect(stmt, join_output_columns,
                                   join_output_unqual_columns);
  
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
      {
        auto join_plan = std::make_unique<planner::JoinPlan>(
          planner::JoinType::INNER, 
          left_col,
          right_col,
          left_table, 
          right_table, 
          std::move(predicate_expr), 
          std::move(children),
          std::move(where_predicate));
        join_plan->SetOutputColumns(join_output_columns, join_output_unqual_columns);
        return join_plan;
      }
    case hsql::kJoinFull:
      {
        auto join_plan = std::make_unique<planner::JoinPlan>(
          planner::JoinType::FULL, 
          left_col,
          right_col,
          left_table, 
          right_table, 
          std::move(predicate_expr), 
          std::move(children),
          std::move(where_predicate));
        join_plan->SetOutputColumns(join_output_columns, join_output_unqual_columns);
        return join_plan;
      }
    case hsql::kJoinLeft:
      {
        auto join_plan = std::make_unique<planner::JoinPlan>(
          planner::JoinType::LEFT, 
          left_col,
          right_col,
          left_table, 
          right_table, 
          std::move(predicate_expr), 
          std::move(children),
          std::move(where_predicate));
        join_plan->SetOutputColumns(join_output_columns, join_output_unqual_columns);
        return join_plan;
      }
    case hsql::kJoinRight:
      {
        auto join_plan = std::make_unique<planner::JoinPlan>(
          planner::JoinType::RIGHT, 
          left_col,
          right_col,
          left_table, 
          right_table, 
          std::move(predicate_expr), 
          std::move(children),
          std::move(where_predicate));
        join_plan->SetOutputColumns(join_output_columns, join_output_unqual_columns);
        return join_plan;
      }
    case hsql::kJoinCross:
      // Cross join - Cartesian product (no join condition needed)
      {
        auto join_plan = std::make_unique<planner::JoinPlan>(
          planner::JoinType::INNER,  // Treat as inner join with no condition
          "",
          "",
          left_table, 
          right_table, 
          nullptr,  // No join condition for cross join
          std::move(children),
          std::move(where_predicate));
        join_plan->SetOutputColumns(join_output_columns, join_output_unqual_columns);
        return join_plan;
      }
    case hsql::kJoinNatural:
      // Natural join - TODO: automatically match columns with same name
      Warning("NATURAL JOIN not yet implemented");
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
      Warning("Error: LIMIT must be an integer literal");
      return nullptr;
    }
  }

  // Parse OFFSET
  if (stmt->limit->offset) {
    if (stmt->limit->offset->type == hsql::kExprLiteralInt) {
      offset_value = static_cast<uint64_t>(stmt->limit->offset->ival);
    } else {
      Warning("Error: OFFSET must be an integer literal");
      return nullptr;
    }
  }

  // Top-N rewrite: fuse ORDER BY + LIMIT/OFFSET into ORDER BY node.
  // This enables executor partial-sort instead of full-sort + separate LIMIT.
  if (plan && plan->GetType() == planner::PlanType::OrderBy) {
    auto* order_by_plan = static_cast<planner::OrderByPlan*>(plan.get());
    order_by_plan->SetTopN(limit_value, offset_value);
    return plan;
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
      Warning("Error: Invalid ORDER BY expression");
      return nullptr;
    }
    
    // Only support column references for now
    if (order_desc->expr->type != hsql::kExprColumnRef) {
      Warning("Error: ORDER BY only supports column references currently");
      return nullptr;
    }
    
    std::string column_name = order_desc->expr->name ? order_desc->expr->name : "";
    if (column_name.empty()) {
      Warning("Error: Empty column name in ORDER BY");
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
          Warning("Error: Unsupported aggregate function: %s", func_name.c_str());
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
          Warning("Error: Aggregate function must have a column argument");
          return nullptr;
        }
        
        bool is_distinct = expr->distinct;
        aggregates.push_back({func_name, col_name, is_distinct});
        
      } else if (expr->type == hsql::kExprColumnRef) {
        if (expr->name) {
          selected_columns.insert(expr->name);
        }
      } else if (expr->type == hsql::kExprStar) {
        // SELECT * with aggregates is not allowed
        if (has_aggregates || has_group_by) {
          Warning("Error: Cannot use SELECT * with GROUP BY or aggregate functions");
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
        Warning("Error: GROUP BY only supports column references");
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
        Warning("Error: Column '%s' must appear in the GROUP BY clause or be used in an aggregate function", col.c_str());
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
