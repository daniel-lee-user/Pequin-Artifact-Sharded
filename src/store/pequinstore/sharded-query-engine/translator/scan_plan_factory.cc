#include "scan_plan_factory.h"
#include "../planner/seq_scan_plan.h"
#include "../planner/index_scan_plan.h"
#include "../planner/predicate_expression.h"
#include <algorithm>
#include <iostream>
#include <set>
#include <unordered_map>
#include <unordered_set>
#include <deque>
#include <cctype>

namespace sharddb {
namespace parser {

namespace {

struct RangeConstraint {
  bool has_eq = false;
  type::Value eq;

  bool has_lower = false;
  type::Value lower;
  bool lower_inclusive = true;

  bool has_upper = false;
  type::Value upper;
  bool upper_inclusive = true;
};

std::string MakeKey(const std::string& table, const std::string& col) {
  if (table.empty()) return col;
  return table + "." + col;
}

std::string NormalizeColumnName(std::string name) {
  if (name.empty()) return name;
  size_t dot = name.rfind('.');
  if (dot != std::string::npos && dot + 1 < name.size()) {
    name = name.substr(dot + 1);
  }
  for (char& ch : name) {
    ch = static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
  }
  return name;
}

bool HasSuffix(const std::string& s, const std::string& suffix) {
  return s.size() >= suffix.size() &&
         s.compare(s.size() - suffix.size(), suffix.size(), suffix) == 0;
}

void LinkGraphNodes(
    std::unordered_map<std::string, std::unordered_set<std::string>>& graph,
    const std::string& a,
    const std::string& b) {
  if (a.empty() || b.empty() || a == b) return;
  graph[a].insert(b);
  graph[b].insert(a);
}

void AddIdentifierAliasEdges(
    std::unordered_map<std::string, std::unordered_set<std::string>>& graph,
    const std::string& table,
    const std::string& col) {
  if (col.empty()) return;

  const std::string qualified = MakeKey(table, col);
  const std::string unqualified = col;
  LinkGraphNodes(graph, qualified, unqualified);

  // Treat *_id_str and *_id as equivalent identifiers for transitive routing
  // (e.g., ff_c_id_str = 67932 AND ff_c_id = c_id => c_id = 67932).
  if (HasSuffix(unqualified, "_id_str")) {
    const std::string base = unqualified.substr(0, unqualified.size() - 4);  // drop "_str"
    const std::string base_qualified = MakeKey(table, base);
    LinkGraphNodes(graph, unqualified, base);
    LinkGraphNodes(graph, qualified, base_qualified);
    LinkGraphNodes(graph, qualified, base);
    LinkGraphNodes(graph, unqualified, base_qualified);
  }
}

bool IsStricterLower(const type::Value& candidate, bool candidate_inclusive,
                    const type::Value& current, bool current_inclusive) {
  if (candidate.CompareGreaterThan(current) == CmpBool::CmpTrue) return true;
  if (candidate.CompareEquals(current) == CmpBool::CmpTrue) {
    return (!candidate_inclusive && current_inclusive);
  }
  return false;
}

bool IsStricterUpper(const type::Value& candidate, bool candidate_inclusive,
                    const type::Value& current, bool current_inclusive) {
  if (candidate.CompareLessThan(current) == CmpBool::CmpTrue) return true;
  if (candidate.CompareEquals(current) == CmpBool::CmpTrue) {
    return (!candidate_inclusive && current_inclusive);
  }
  return false;
}

void AddComparisonConstraint(RangeConstraint& rc,
                             planner::PredicateExprType t,
                             const type::Value& v) {
  using ET = planner::PredicateExprType;
  switch (t) {
    case ET::COMPARE_EQUAL:
      rc.has_eq = true;
      rc.eq = v.Copy();
      rc.has_lower = true;
      rc.lower = v.Copy();
      rc.lower_inclusive = true;
      rc.has_upper = true;
      rc.upper = v.Copy();
      rc.upper_inclusive = true;
      break;
    case ET::COMPARE_GREATER_THAN:
      if (!rc.has_lower || IsStricterLower(v, false, rc.lower, rc.lower_inclusive)) {
        rc.has_lower = true;
        rc.lower = v.Copy();
        rc.lower_inclusive = false;
      }
      break;
    case ET::COMPARE_GREATER_THAN_OR_EQUAL:
      if (!rc.has_lower || IsStricterLower(v, true, rc.lower, rc.lower_inclusive)) {
        rc.has_lower = true;
        rc.lower = v.Copy();
        rc.lower_inclusive = true;
      }
      break;
    case ET::COMPARE_LESS_THAN:
      if (!rc.has_upper || IsStricterUpper(v, false, rc.upper, rc.upper_inclusive)) {
        rc.has_upper = true;
        rc.upper = v.Copy();
        rc.upper_inclusive = false;
      }
      break;
    case ET::COMPARE_LESS_THAN_OR_EQUAL:
      if (!rc.has_upper || IsStricterUpper(v, true, rc.upper, rc.upper_inclusive)) {
        rc.has_upper = true;
        rc.upper = v.Copy();
        rc.upper_inclusive = true;
      }
      break;
    default:
      break;
  }
}

bool MergeConstraint(RangeConstraint& dst, const RangeConstraint& src) {
  bool changed = false;

  if (src.has_eq) {
    if (!dst.has_eq || dst.eq.CompareNotEquals(src.eq) == CmpBool::CmpTrue) {
      dst.has_eq = true;
      dst.eq = src.eq.Copy();
      changed = true;
    }
    if (!dst.has_lower || dst.lower.CompareNotEquals(src.eq) == CmpBool::CmpTrue || !dst.lower_inclusive) {
      dst.has_lower = true;
      dst.lower = src.eq.Copy();
      dst.lower_inclusive = true;
      changed = true;
    }
    if (!dst.has_upper || dst.upper.CompareNotEquals(src.eq) == CmpBool::CmpTrue || !dst.upper_inclusive) {
      dst.has_upper = true;
      dst.upper = src.eq.Copy();
      dst.upper_inclusive = true;
      changed = true;
    }
  }

  if (src.has_lower && (!dst.has_lower || IsStricterLower(src.lower, src.lower_inclusive, dst.lower, dst.lower_inclusive))) {
    dst.has_lower = true;
    dst.lower = src.lower.Copy();
    dst.lower_inclusive = src.lower_inclusive;
    changed = true;
  }

  if (src.has_upper && (!dst.has_upper || IsStricterUpper(src.upper, src.upper_inclusive, dst.upper, dst.upper_inclusive))) {
    dst.has_upper = true;
    dst.upper = src.upper.Copy();
    dst.upper_inclusive = src.upper_inclusive;
    changed = true;
  }

  return changed;
}

void FlattenConjuncts(const planner::PredicateExpression* p,
                      std::vector<const planner::PredicateExpression*>& out) {
  if (!p) return;
  if (p->GetType() == planner::PredicateExprType::LOGICAL_AND) {
    auto* b = static_cast<const planner::BinaryLogicalExpression*>(p);
    FlattenConjuncts(b->GetLeft(), out);
    FlattenConjuncts(b->GetRight(), out);
    return;
  }
  out.push_back(p);
}

std::unique_ptr<planner::PredicateExpression> AndAppend(
    std::unique_ptr<planner::PredicateExpression> lhs,
    std::unique_ptr<planner::PredicateExpression> rhs) {
  if (!lhs) return rhs;
  if (!rhs) return lhs;
  return std::make_unique<planner::BinaryLogicalExpression>(
      planner::PredicateExprType::LOGICAL_AND, std::move(lhs), std::move(rhs));
}

std::unique_ptr<planner::PredicateExpression> DeriveTransitivePredicateForTable(
    const planner::PredicateExpression* context,
    const std::string& table_name,
    const catalog::TableSchema* schema,
    const planner::PredicateExpression* base_predicate) {
  if (!context || !schema) return nullptr;

  if (base_predicate) {
    Debug("Base predicate for %s before transitive derivation: %s",
          table_name.c_str(), base_predicate->ToString().c_str());
  }

  std::vector<const planner::PredicateExpression*> conjuncts;
  FlattenConjuncts(context, conjuncts);

  std::unordered_map<std::string, RangeConstraint> bounds;
  std::unordered_map<std::string, std::unordered_set<std::string>> graph;
  std::unordered_map<std::string, std::set<planner::PredicateExprType>> existing_pred_ops;

  if (base_predicate) {
    std::vector<const planner::PredicateExpression*> base_conjuncts;
    FlattenConjuncts(base_predicate, base_conjuncts);
    for (const auto* bc : base_conjuncts) {
      auto* cmp = dynamic_cast<const planner::ComparisonExpression*>(bc);
      if (!cmp) continue;
      std::string col = NormalizeColumnName(cmp->GetColumnName());
      if (col.empty()) continue;
      existing_pred_ops[col].insert(cmp->GetType());
    }
  }

  for (const auto* c : conjuncts) {
    if (!c) continue;

    if (auto* cmp = dynamic_cast<const planner::ComparisonExpression*>(c)) {
      std::string key = MakeKey(cmp->GetTableName(), cmp->GetColumnName());
      AddComparisonConstraint(bounds[key], cmp->GetType(), cmp->GetValue());

      AddIdentifierAliasEdges(graph, cmp->GetTableName(), cmp->GetColumnName());
      continue;
    }

    if (auto* colcmp = dynamic_cast<const planner::ColumnComparisonExpression*>(c)) {
      if (colcmp->GetType() != planner::PredicateExprType::COMPARE_EQUAL) continue;
      std::string left_key = MakeKey(colcmp->GetLeftTable(), colcmp->GetLeftColumn());
      std::string right_key = MakeKey(colcmp->GetRightTable(), colcmp->GetRightColumn());
      LinkGraphNodes(graph, left_key, right_key);

      AddIdentifierAliasEdges(graph, colcmp->GetLeftTable(), colcmp->GetLeftColumn());
      AddIdentifierAliasEdges(graph, colcmp->GetRightTable(), colcmp->GetRightColumn());
      continue;
    }
  }

  std::deque<std::string> work;
  for (const auto& [k, _] : bounds) {
    work.push_back(k);
  }

  while (!work.empty()) {
    std::string cur = work.front();
    work.pop_front();

    auto b_it = bounds.find(cur);
    if (b_it == bounds.end()) continue;
    auto g_it = graph.find(cur);
    if (g_it == graph.end()) continue;

    for (const auto& n : g_it->second) {
      if (MergeConstraint(bounds[n], b_it->second)) {
        work.push_back(n);
      }
    }
  }

  std::unique_ptr<planner::PredicateExpression> derived;
  const auto& cols = schema->GetColumns();
  for (const auto& col : cols) {
    std::string qualified = MakeKey(table_name, col.name);

    auto b_it = bounds.find(qualified);
    if (b_it == bounds.end()) {
      b_it = bounds.find(col.name);
    }
    if (b_it == bounds.end()) continue;

    const auto& rc = b_it->second;

    std::string norm_col = NormalizeColumnName(col.name);

    if (rc.has_eq) {
      if (existing_pred_ops[norm_col].count(planner::PredicateExprType::COMPARE_EQUAL) == 0) {
        derived = AndAppend(std::move(derived),
            std::make_unique<planner::ComparisonExpression>(
                planner::PredicateExprType::COMPARE_EQUAL, col.name, rc.eq.Copy()));
      }
      // Equality fully determines bounds; avoid emitting redundant >= / <=.
      continue;
    }

    if (rc.has_lower) {
      planner::PredicateExprType lower_t =
          rc.lower_inclusive ? planner::PredicateExprType::COMPARE_GREATER_THAN_OR_EQUAL
                             : planner::PredicateExprType::COMPARE_GREATER_THAN;
      if (existing_pred_ops[norm_col].count(lower_t) == 0) {
      derived = AndAppend(std::move(derived),
          std::make_unique<planner::ComparisonExpression>(
              lower_t,
              col.name, rc.lower.Copy()));
      }
    }
    if (rc.has_upper) {
      planner::PredicateExprType upper_t =
          rc.upper_inclusive ? planner::PredicateExprType::COMPARE_LESS_THAN_OR_EQUAL
                             : planner::PredicateExprType::COMPARE_LESS_THAN;
      if (existing_pred_ops[norm_col].count(upper_t) == 0) {
      derived = AndAppend(std::move(derived),
          std::make_unique<planner::ComparisonExpression>(
              upper_t,
              col.name, rc.upper.Copy()));
      }
    }
  }

  return derived;
}

}  // namespace

// ---------------------------------------------------------------------------
// CreateScanPlan
// ---------------------------------------------------------------------------
std::unique_ptr<planner::AbstractPlan> ScanPlanFactory::CreateScanPlan(
    catalog::Catalog* catalog,
    std::string table_name,
    std::unique_ptr<planner::PredicateExpression> predicate_expr,
    std::vector<std::string> projection_columns,
    std::vector<std::unique_ptr<planner::AbstractPlan>> children,
  const planner::PredicateExpression* transitive_context,
  uint64_t left_probe_nlj_threshold,
  const std::unordered_map<std::string, type::Value>* runtime_bound_values) {

  if (!catalog) {
    return std::make_unique<planner::SeqScanPlan>(
        std::move(table_name), std::move(predicate_expr),
        std::move(projection_columns), std::move(children));
  }

  auto* table_entry = catalog->GetTable(table_name);
  if (!table_entry) {
    Warning("Table '%s' not found in catalog, using SeqScan", table_name.c_str());
    return std::make_unique<planner::SeqScanPlan>(
        std::move(table_name), std::move(predicate_expr),
        std::move(projection_columns), std::move(children));
  }

  if (transitive_context) {
    auto derived = DeriveTransitivePredicateForTable(
        transitive_context,
        table_name,
        table_entry->GetSchema(),
        predicate_expr.get());
    if (derived) {
      Debug("Transitive derived predicate for %s: %s", table_name.c_str(), derived->ToString().c_str());
      predicate_expr = AndAppend(std::move(predicate_expr), std::move(derived));
      Debug("Final merged predicate for %s: %s", table_name.c_str(), predicate_expr->ToString().c_str());
    }
  }

  if (runtime_bound_values != nullptr && !runtime_bound_values->empty()) {
    for (const auto& [column_name, value] : *runtime_bound_values) {
      predicate_expr = AndAppend(
          std::move(predicate_expr),
          std::make_unique<planner::ComparisonExpression>(
              planner::PredicateExprType::COMPARE_EQUAL,
              column_name,
              value.Copy()));
    }
  }

  if (!predicate_expr) {
    return std::make_unique<planner::SeqScanPlan>(
        std::move(table_name), nullptr,
        std::move(projection_columns), std::move(children));
  }

  std::string index_name = FindSuitableIndex(table_entry, predicate_expr.get());

  if (!index_name.empty()) {
    bool select_all = projection_columns.empty();
    return std::make_unique<planner::IndexScanPlan>(
        std::move(table_name), std::move(index_name),
        std::move(projection_columns), std::move(predicate_expr),
      std::move(children), select_all, left_probe_nlj_threshold);
  }

  return std::make_unique<planner::SeqScanPlan>(
      std::move(table_name), std::move(predicate_expr),
      std::move(projection_columns), std::move(children));
}

// ---------------------------------------------------------------------------
// ExtractUsableColumns
// ---------------------------------------------------------------------------
// Walks the predicate tree and populates two sets:
//   equality_columns  –  columns with = (point-lookup capable)
//   bounded_columns   –  columns with =, <, <=, >, >= (range-scan capable)
//
// AND:  union of children.
// OR:   intersection of children — only columns in EVERY branch help.
// NOT, !=, IS [NOT] NULL, column-to-column: ignored (blurry / unsupported).
// ---------------------------------------------------------------------------
void ScanPlanFactory::ExtractUsableColumns(
    const planner::PredicateExpression* predicate,
    std::set<std::string>& equality_columns,
    std::set<std::string>& bounded_columns) {

  if (!predicate) return;

  using ET = planner::PredicateExprType;

  switch (predicate->GetType()) {

    // --- Leaf: equality ---
    case ET::COMPARE_EQUAL: {
      auto* c = static_cast<const planner::ComparisonExpression*>(predicate);
      const auto& col = c->GetColumnName();
      if (!col.empty()) {
        equality_columns.insert(col);
        bounded_columns.insert(col);
      }
      break;
    }

    // --- Leaf: range comparisons ---
    case ET::COMPARE_GREATER_THAN:
    case ET::COMPARE_GREATER_THAN_OR_EQUAL:
    case ET::COMPARE_LESS_THAN:
    case ET::COMPARE_LESS_THAN_OR_EQUAL: {
      auto* c = static_cast<const planner::ComparisonExpression*>(predicate);
      const auto& col = c->GetColumnName();
      if (!col.empty()) {
        bounded_columns.insert(col);
      }
      break;
    }

    // --- AND: union both children ---
    case ET::LOGICAL_AND: {
      auto* l = static_cast<const planner::BinaryLogicalExpression*>(predicate);
      ExtractUsableColumns(l->GetLeft(),  equality_columns, bounded_columns);
      ExtractUsableColumns(l->GetRight(), equality_columns, bounded_columns);
      break;
    }

    // --- OR: intersect children ---
    //     A column is only useful if it appears in ALL disjuncts.
    case ET::LOGICAL_OR: {
      auto* l = static_cast<const planner::BinaryLogicalExpression*>(predicate);

      std::set<std::string> left_eq, left_bd, right_eq, right_bd;
      ExtractUsableColumns(l->GetLeft(),  left_eq,  left_bd);
      ExtractUsableColumns(l->GetRight(), right_eq, right_bd);

      // Intersection
      for (const auto& col : left_eq) {
        if (right_eq.count(col))  equality_columns.insert(col);
      }
      for (const auto& col : left_bd) {
        if (right_bd.count(col))  bounded_columns.insert(col);
      }
      break;
    }

    // --- Blurry / unsupported: !=, IS [NOT] NULL, NOT, IN, BETWEEN,
    //     column-to-column — don't contribute to index selection. ---
    default:
      break;
  }
}

// ---------------------------------------------------------------------------
// FindSuitableIndex
// ---------------------------------------------------------------------------
// Scores every index (PK and secondary) uniformly.  The PK index is preferred
// as a tiebreaker because the executor can turn a full PK equality match into
// an O(1) hash lookup and a partial leading prefix into a prefix scan.
// If only middle/trailing PK columns match (no leading prefix), the PK index
// scores 0 — any secondary index on those columns will win.
// ---------------------------------------------------------------------------
std::string ScanPlanFactory::FindSuitableIndex(
    catalog::TableEntry* table_entry,
    const planner::PredicateExpression* predicate) {

  if (!table_entry || !predicate) return "";

  const auto* schema = table_entry->GetSchema();
  if (!schema) return "";
  const auto& columns = schema->GetColumns();
  Debug("Finding index for predicate %s", predicate->ToString().c_str());

  // --- 1. Extract usable column sets from predicate ---
  std::set<std::string> equality_cols, bounded_cols;
  ExtractUsableColumns(predicate, equality_cols, bounded_cols);

  if (bounded_cols.empty()) return "";  // Only blurry predicates → SeqScan

  // --- 2. Map column names → schema indices ---
  auto name_to_idx = [&](const std::string& name) -> int {
    std::string norm = NormalizeColumnName(name);
    for (size_t i = 0; i < columns.size(); ++i)
      if (NormalizeColumnName(columns[i].name) == norm) return static_cast<int>(i);
    return -1;
  };

  std::set<uint32_t> eq_idx, bd_idx;
  for (const auto& n : equality_cols) { int i = name_to_idx(n); if (i >= 0) eq_idx.insert(i); }
  for (const auto& n : bounded_cols)  { int i = name_to_idx(n); if (i >= 0) bd_idx.insert(i); }

  if (eq_idx.empty() && bd_idx.empty()) {
    Warning("No predicate columns matched schema for table %s. Falling back to SeqScan. Predicate: %s",
            table_entry->GetName().c_str(), predicate->ToString().c_str());
    return "";
  }

  // --- 3. Score every index (PK and secondary, unified) ---
  //     exact_score  = # consecutive leading columns with equality predicates
  //     total_score  = # consecutive leading columns with any bounded predicate
  //     Rank: higher exact → higher total → prefer PK as tiebreaker.
  //
  //     This means middle/trailing PK columns (e.g., WHERE b=5 on PK(a,b,c))
  //     score 0 for the PK index because 'a' is not matched.  A secondary
  //     index on (b) would score exact=1, naturally winning.
  const std::string pk_index_name = table_entry->GetName() + "_pk";
  const auto& all_indexes = table_entry->GetAllIndexes();
  std::string best_name;
  size_t best_exact = 0, best_total = 0;
  bool best_is_pk = false;

  for (const auto& [idx_name, idx] : all_indexes) {
    const auto& idx_cols = idx->GetIndexedColumns();
    if (idx_cols.empty()) continue;

    // Count consecutive leading columns with equality predicates
    size_t exact = 0;
    for (size_t i = 0; i < idx_cols.size(); ++i) {
      if (eq_idx.count(idx_cols[i])) exact = i + 1; else break;
    }

    // Count consecutive leading columns with any bounded predicate
    size_t total = 0;
    for (size_t i = 0; i < idx_cols.size(); ++i) {
      if (bd_idx.count(idx_cols[i])) total = i + 1; else break;
    }

    bool is_pk = (idx_name == pk_index_name);

        Debug("Index candidate %s: exact_prefix=%zu bounded_prefix=%zu is_pk=%d",
          idx_name.c_str(), exact, total, is_pk);

    // Strictly better: more exact-match columns, then more total-bounded
    // columns, then prefer PK as tiebreaker (enables hash lookup / prefix scan
    // directly on the row storage).
    bool better = (exact > best_exact) ||
                  (exact == best_exact && total > best_total) ||
                  (exact == best_exact && total == best_total && is_pk && !best_is_pk);

    if (better) {
      best_exact = exact;
      best_total = total;
      best_is_pk = is_pk;
      best_name  = idx_name;
    }
  }

  if (best_total == 0) {
    Debug("No index has non-zero bounded prefix on table %s. Falling back to SeqScan.",
            table_entry->GetName().c_str());
    return "";
  }

    Debug("Best index is %s (exact_prefix=%zu bounded_prefix=%zu)",
      best_name.c_str(), best_exact, best_total);

  return best_name;
}

}  // namespace parser
}  // namespace sharddb
