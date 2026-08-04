#include "join_executor.h"
#include "predicate_evaluator.h"
#include "seq_scan_executor.h"
#include "index_scan_executor.h"
#include "nested_loop_join_executor.h"
#include "join_predicate_util.h"
#include "scan_result_materializer.h"
#include "../translator/scan_plan_factory.h"
#include "../type/value_factory.h"
#include "../planner/index_scan_plan.h"
#include "../planner/seq_scan_plan.h"
#include "../storage/table/row_key_utils.h"
#include "../../../common/table_kv_encoder.h"
#include <algorithm>
#include <functional>
#include <memory>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace sharddb {
namespace executor {

namespace {

// ---------------------------------------------------------------------------
// One table participating in the join, in join order.
// ---------------------------------------------------------------------------
struct JoinTableCtx {
  catalog::TableEntry* entry = nullptr;
  const planner::AbstractPlan* child_plan = nullptr;  // pushed-down scan, may be null
  std::string ref_name;  // alias when the query used one, else the table name
};

// A JoinKeyPair with both sides resolved to positions in the join order.
struct ResolvedJoinKey {
  size_t left_table = 0;
  uint32_t left_col = 0;
  size_t right_table = 0;
  uint32_t right_col = 0;
};

// ---------------------------------------------------------------------------
// Column resolution
// ---------------------------------------------------------------------------

// Find which joined table owns `column`.  `qualifier` is the table name or
// alias written in the query (empty when the reference was unqualified).
// `prefer_last` breaks ties towards the rightmost table, which is how the
// right-hand operand of a cross-table comparison must bind.
int FindTableForColumn(const std::vector<JoinTableCtx>& tables,
                       const std::string& qualifier,
                       const std::string& column,
                       bool prefer_last) {
  std::vector<size_t> candidates;
  for (size_t i = 0; i < tables.size(); ++i) {
    if (tables[i].entry->GetSchema()->GetColumnIndex(column) >= 0) {
      candidates.push_back(i);
    }
  }
  if (candidates.empty()) return -1;
  if (candidates.size() == 1) return static_cast<int>(candidates[0]);

  // The same physical table appearing twice means a self-join, where the parser
  // can collapse both operands onto a single alias.  The qualifier is then
  // untrustworthy, so bind by operand position instead.
  bool self_join = false;
  for (size_t a = 0; a + 1 < candidates.size() && !self_join; ++a) {
    for (size_t b = a + 1; b < candidates.size(); ++b) {
      if (tables[candidates[a]].entry == tables[candidates[b]].entry) {
        self_join = true;
        break;
      }
    }
  }

  if (!self_join && !qualifier.empty()) {
    for (size_t i : candidates) {
      if (tables[i].ref_name == qualifier) return static_cast<int>(i);
    }
    for (size_t i : candidates) {
      if (tables[i].entry->GetName() == qualifier) return static_cast<int>(i);
    }
  }
  return static_cast<int>(prefer_last ? candidates.back() : candidates.front());
}

const storage::Row* ResolveRowForColumn(
    const std::vector<JoinTableCtx>& tables,
    const std::vector<const JoinRowData*>& chosen,
    const std::string& qualifier,
    const std::string& column,
    bool prefer_last,
    int& resolved_col_idx) {
  resolved_col_idx = -1;
  int t = FindTableForColumn(tables, qualifier, column, prefer_last);
  if (t < 0) return nullptr;
  resolved_col_idx = tables[t].entry->GetSchema()->GetColumnIndex(column);
  return chosen[t] ? chosen[t]->row_ptr : nullptr;
}

// ---------------------------------------------------------------------------
// Predicate evaluation over a complete N-way tuple.
// ---------------------------------------------------------------------------
bool EvaluateNWayPredicate(const planner::PredicateExpression* pred,
                           const std::vector<JoinTableCtx>& tables,
                           const std::vector<const JoinRowData*>& chosen) {
  if (!pred) return true;

  using ET = planner::PredicateExprType;
  switch (pred->GetType()) {
    case ET::LOGICAL_AND: {
      const auto* b = static_cast<const planner::BinaryLogicalExpression*>(pred);
      return EvaluateNWayPredicate(b->GetLeft(), tables, chosen) &&
             EvaluateNWayPredicate(b->GetRight(), tables, chosen);
    }
    case ET::LOGICAL_OR: {
      const auto* b = static_cast<const planner::BinaryLogicalExpression*>(pred);
      return EvaluateNWayPredicate(b->GetLeft(), tables, chosen) ||
             EvaluateNWayPredicate(b->GetRight(), tables, chosen);
    }
    case ET::LOGICAL_NOT: {
      const auto* u = static_cast<const planner::UnaryLogicalExpression*>(pred);
      return !EvaluateNWayPredicate(u->GetChild(), tables, chosen);
    }
    case ET::COMPARE_IN: {
      const auto* in = static_cast<const planner::InExpression*>(pred);
      int col_idx = -1;
      const storage::Row* row = ResolveRowForColumn(
          tables, chosen, "", in->GetColumnName(), false, col_idx);
      if (!row || col_idx < 0) return false;

      const type::Value& v = row->GetValue(static_cast<uint32_t>(col_idx));
      for (const auto& cand : in->GetValues()) {
        if (v.CompareEquals(cand) == CmpBool::CmpTrue) return true;
      }
      return false;
    }
    case ET::COMPARE_BETWEEN: {
      const auto* bt = static_cast<const planner::BetweenExpression*>(pred);
      int col_idx = -1;
      const storage::Row* row = ResolveRowForColumn(
          tables, chosen, "", bt->GetColumnName(), false, col_idx);
      if (!row || col_idx < 0) return false;

      const type::Value& v = row->GetValue(static_cast<uint32_t>(col_idx));
      return v.CompareGreaterThanEquals(bt->GetLower()) == CmpBool::CmpTrue &&
             v.CompareLessThanEquals(bt->GetUpper()) == CmpBool::CmpTrue;
    }
    case ET::COMPARE_EQUAL:
    case ET::COMPARE_NOT_EQUAL:
    case ET::COMPARE_LESS_THAN:
    case ET::COMPARE_LESS_THAN_OR_EQUAL:
    case ET::COMPARE_GREATER_THAN:
    case ET::COMPARE_GREATER_THAN_OR_EQUAL:
    case ET::COMPARE_IS_NULL:
    case ET::COMPARE_IS_NOT_NULL: {
      if (const auto* cc = dynamic_cast<const planner::ColumnComparisonExpression*>(pred)) {
        int left_idx = -1;
        int right_idx = -1;
        const storage::Row* left_row = ResolveRowForColumn(
            tables, chosen, cc->GetLeftTable(), cc->GetLeftColumn(), false, left_idx);
        const storage::Row* right_row = ResolveRowForColumn(
            tables, chosen, cc->GetRightTable(), cc->GetRightColumn(), true, right_idx);
        if (!left_row || !right_row || left_idx < 0 || right_idx < 0) return false;

        const type::Value& lv = left_row->GetValue(static_cast<uint32_t>(left_idx));
        const type::Value& rv = right_row->GetValue(static_cast<uint32_t>(right_idx));
        switch (pred->GetType()) {
          case ET::COMPARE_EQUAL:
            return lv.CompareEquals(rv) == CmpBool::CmpTrue;
          case ET::COMPARE_NOT_EQUAL:
            return lv.CompareNotEquals(rv) == CmpBool::CmpTrue;
          case ET::COMPARE_LESS_THAN:
            return lv.CompareLessThan(rv) == CmpBool::CmpTrue;
          case ET::COMPARE_LESS_THAN_OR_EQUAL:
            return lv.CompareLessThanEquals(rv) == CmpBool::CmpTrue;
          case ET::COMPARE_GREATER_THAN:
            return lv.CompareGreaterThan(rv) == CmpBool::CmpTrue;
          case ET::COMPARE_GREATER_THAN_OR_EQUAL:
            return lv.CompareGreaterThanEquals(rv) == CmpBool::CmpTrue;
          default:
            return false;
        }
      }

      const auto* c = dynamic_cast<const planner::ComparisonExpression*>(pred);
      if (!c) return false;

      int col_idx = -1;
      const storage::Row* row = ResolveRowForColumn(
          tables, chosen, c->GetTableName(), c->GetColumnName(), false, col_idx);
      if (!row || col_idx < 0) return false;

      const type::Value& v = row->GetValue(static_cast<uint32_t>(col_idx));
      switch (pred->GetType()) {
        case ET::COMPARE_EQUAL:
          return v.CompareEquals(c->GetValue()) == CmpBool::CmpTrue;
        case ET::COMPARE_NOT_EQUAL:
          return v.CompareNotEquals(c->GetValue()) == CmpBool::CmpTrue;
        case ET::COMPARE_LESS_THAN:
          return v.CompareLessThan(c->GetValue()) == CmpBool::CmpTrue;
        case ET::COMPARE_LESS_THAN_OR_EQUAL:
          return v.CompareLessThanEquals(c->GetValue()) == CmpBool::CmpTrue;
        case ET::COMPARE_GREATER_THAN:
          return v.CompareGreaterThan(c->GetValue()) == CmpBool::CmpTrue;
        case ET::COMPARE_GREATER_THAN_OR_EQUAL:
          return v.CompareGreaterThanEquals(c->GetValue()) == CmpBool::CmpTrue;
        case ET::COMPARE_IS_NULL:
          return v.IsNull();
        case ET::COMPARE_IS_NOT_NULL:
          return !v.IsNull();
        default:
          return false;
      }
    }
    default:
      return false;
  }
}

// ---------------------------------------------------------------------------
// Join keys
// ---------------------------------------------------------------------------

// Resolve every declared key pair to a (table position, column index) on each
// side.  Keys that cannot be resolved unambiguously, or that land on a single
// table, are dropped: they only drive pruning and scan-predicate pushdown, and
// the full predicate is still evaluated on every surviving tuple.
std::vector<ResolvedJoinKey> ResolveJoinKeys(
    const std::vector<JoinTableCtx>& tables,
    const std::vector<planner::JoinKeyPair>& join_keys) {
  std::vector<ResolvedJoinKey> out;
  for (const auto& kp : join_keys) {
    int lt = FindTableForColumn(tables, kp.left_table, kp.left_column, false);
    int rt = FindTableForColumn(tables, kp.right_table, kp.right_column, true);
    if (lt < 0 || rt < 0 || lt == rt) continue;

    int lc = tables[lt].entry->GetSchema()->GetColumnIndex(kp.left_column);
    int rc = tables[rt].entry->GetSchema()->GetColumnIndex(kp.right_column);
    if (lc < 0 || rc < 0) continue;

    ResolvedJoinKey k;
    k.left_table = static_cast<size_t>(lt);
    k.left_col = static_cast<uint32_t>(lc);
    k.right_table = static_cast<size_t>(rt);
    k.right_col = static_cast<uint32_t>(rc);
    out.push_back(k);
  }
  return out;
}

// If `key` connects `target` to an already-scanned table, report the column
// index on each side.  Returns false when the key does not constrain `target`.
bool KeyConstrains(const ResolvedJoinKey& key,
                   size_t target,
                   const std::vector<const JoinRowData*>& chosen,
                   uint32_t& target_col,
                   size_t& other_table,
                   uint32_t& other_col) {
  if (key.left_table == target) {
    target_col = key.left_col;
    other_table = key.right_table;
    other_col = key.right_col;
  } else if (key.right_table == target) {
    target_col = key.right_col;
    other_table = key.left_table;
    other_col = key.left_col;
  } else {
    return false;
  }
  return chosen[other_table] != nullptr;
}

// Equality constraints for `target`'s scan, derived from the rows already
// chosen for the preceding tables.
std::unordered_map<std::string, type::Value> BuildRuntimeBindings(
    const std::vector<JoinTableCtx>& tables,
    const std::vector<ResolvedJoinKey>& keys,
    size_t target,
    const std::vector<const JoinRowData*>& chosen) {
  std::unordered_map<std::string, type::Value> bindings;
  const auto& target_cols = tables[target].entry->GetSchema()->GetColumns();

  for (const auto& key : keys) {
    uint32_t target_col = 0;
    size_t other_table = 0;
    uint32_t other_col = 0;
    if (!KeyConstrains(key, target, chosen, target_col, other_table, other_col)) continue;

    bindings.emplace(target_cols[target_col].name,
                     chosen[other_table]->row_ptr->GetValue(other_col).Copy());
  }
  return bindings;
}

// Check a freshly scanned row for `target` against the rows already chosen.
// Redundant when the bindings were pushed into an index probe, but required on
// the fallback path where the table was scanned unrestricted.
bool CandidateMatchesJoinKeys(const std::vector<ResolvedJoinKey>& keys,
                              size_t target,
                              const std::vector<const JoinRowData*>& chosen,
                              const JoinRowData& candidate) {
  for (const auto& key : keys) {
    uint32_t target_col = 0;
    size_t other_table = 0;
    uint32_t other_col = 0;
    if (!KeyConstrains(key, target, chosen, target_col, other_table, other_col)) continue;

    const type::Value& cv = candidate.row_ptr->GetValue(target_col);
    const type::Value& ov = chosen[other_table]->row_ptr->GetValue(other_col);
    if (cv.CompareEquals(ov) != CmpBool::CmpTrue) return false;
  }
  return true;
}

// ---------------------------------------------------------------------------
// Scan plans
// ---------------------------------------------------------------------------

std::unique_ptr<AbstractExecutor> CreateScanExecutor(
    const planner::AbstractPlan* child_plan, catalog::Catalog* catalog) {
  if (!child_plan) return nullptr;
  switch (child_plan->GetType()) {
    case planner::PlanType::SeqScan:
      return std::make_unique<SeqScanExecutor>(
          static_cast<const planner::SeqScanPlan*>(child_plan), catalog);
    case planner::PlanType::IndexScan:
      return std::make_unique<IndexScanExecutor>(
          static_cast<const planner::IndexScanPlan*>(child_plan), catalog);
    case planner::PlanType::Join:
      return std::make_unique<JoinExecutor>(
          static_cast<const planner::JoinPlan*>(child_plan), catalog);
    default:
      Warning("Unsupported child plan type in JOIN");
      return nullptr;
  }
}

bool RunScan(const QueryContext& context,
             const planner::AbstractPlan* scan_plan,
             catalog::Catalog* catalog,
             catalog::TableEntry* entry,
             std::vector<JoinRowData>& out,
             Status& status) {
  auto exec = CreateScanExecutor(scan_plan, catalog);
  if (!exec) {
    status = Status::ExecutionError("Failed to create child executor for join scan");
    return false;
  }
  auto result = exec->Execute(context);
  if (!result.IsSuccess()) {
    status = result.status;
    return false;
  }
  ScanResultMaterializer::Materialize(result, entry, out);
  return true;
}

// Rebuild `table`'s scan plan with `bindings` folded in as extra equality
// conjuncts.  ScanPlanFactory rescores the indexes against the enriched
// predicate, so a bound leading key column turns the scan into an index probe.
std::unique_ptr<planner::AbstractPlan> BuildAugmentedScanPlan(
    catalog::Catalog* catalog,
    const JoinTableCtx& table,
    const std::unordered_map<std::string, type::Value>& bindings,
    uint64_t left_probe_nlj_threshold) {
  std::unique_ptr<planner::PredicateExpression> base_predicate;
  std::vector<std::string> projection_columns;

  if (const auto* child = table.child_plan) {
    if (child->GetType() == planner::PlanType::IndexScan) {
      const auto* p = static_cast<const planner::IndexScanPlan*>(child);
      if (p->GetPredicate()) base_predicate = p->GetPredicate()->Clone();
      projection_columns = p->GetProjectionColumns();
    } else if (child->GetType() == planner::PlanType::SeqScan) {
      const auto* p = static_cast<const planner::SeqScanPlan*>(child);
      if (p->GetPredicateExpression()) base_predicate = p->GetPredicateExpression()->Clone();
      projection_columns = p->GetProjectionColumns();
    }
  }

  return parser::ScanPlanFactory::CreateScanPlan(
      catalog,
      table.entry->GetName(),
      std::move(base_predicate),
      std::move(projection_columns),
      {},
      nullptr,  // transitive derivation already applied when the plan was built
      left_probe_nlj_threshold,
      bindings.empty() ? nullptr : &bindings);
}

uint64_t ProbeThreshold(const std::vector<JoinTableCtx>& tables) {
  uint64_t threshold = 256;
  for (const auto& t : tables) {
    if (t.child_plan && t.child_plan->GetType() == planner::PlanType::IndexScan) {
      threshold = static_cast<const planner::IndexScanPlan*>(t.child_plan)
                      ->GetLeftProbeNljThreshold();
    }
  }
  return threshold;
}

// ---------------------------------------------------------------------------
// Result assembly
// ---------------------------------------------------------------------------

void AppendOutputColumns(const std::string& table_name,
                         const catalog::TableSchema* schema,
                         std::vector<std::string>& column_names,
                         std::vector<std::string>& unqual_column_names) {
  if (!schema) return;
  for (const auto& col : schema->GetColumns()) {
    column_names.push_back(table_name + "." + col.name);
    unqual_column_names.push_back(col.name);
  }
}

void BuildJoinOutputColumns(const planner::JoinPlan* plan,
                            const std::vector<JoinTableCtx>& tables,
                            std::vector<std::string>& column_names,
                            std::vector<std::string>& unqual_column_names) {
  if (plan && !plan->IsSelectAllOutput()) {
    column_names = plan->GetOutputColumns();
    unqual_column_names = plan->GetOutputUnqualColumns();
    if (unqual_column_names.empty()) unqual_column_names = column_names;
    return;
  }

  for (const auto& t : tables) {
    AppendOutputColumns(t.entry->GetName(), t.entry->GetSchema(),
                        column_names, unqual_column_names);
  }
}

ExecutionResult BuildJoinResult(std::vector<JoinTuple> join_tuples,
                                const planner::JoinPlan* plan,
                                const std::vector<JoinTableCtx>& tables,
                                const VersionId& version_id,
                                bool include_purged) {
  std::vector<std::string> column_names;
  std::vector<std::string> unqual_column_names;
  BuildJoinOutputColumns(plan, tables, column_names, unqual_column_names);

  auto join_metadata = std::make_shared<JoinMetadata>();
  join_metadata->include_purged = include_purged;
  for (const auto& t : tables) {
    join_metadata->AddTable(t.entry->GetTable(), t.entry->GetSchema(), t.ref_name);
  }

  return ExecutionResult::SelectSuccessFromJoin(
      std::move(join_tuples), std::move(join_metadata), std::move(column_names),
      std::move(unqual_column_names), version_id, include_purged);
}

// Only rows that survived the join predicate contribute to the snapshot.
void PopulateSnapshotSourceRows(ExecutionResult& result,
                                const std::vector<JoinTableCtx>& tables) {
  std::unordered_set<std::string> seen;
  for (const auto& tuple : result.join_tuples) {
    for (size_t i = 0; i < tables.size() && i < tuple.primary_keys.size(); ++i) {
      const std::string& pk = tuple.primary_keys[i];
      if (pk.empty()) continue;
      if (!seen.insert(std::to_string(i) + ":" + pk).second) continue;
      result.snapshot_source_rows.push_back({tables[i].entry->GetTable(), pk});
    }
  }
}

// ---------------------------------------------------------------------------
// Join order setup
// ---------------------------------------------------------------------------

std::string ScanPlanTableName(const planner::AbstractPlan* plan) {
  if (!plan) return "";
  if (plan->GetType() == planner::PlanType::SeqScan) {
    return static_cast<const planner::SeqScanPlan*>(plan)->GetTableName();
  }
  if (plan->GetType() == planner::PlanType::IndexScan) {
    return static_cast<const planner::IndexScanPlan*>(plan)->GetTableName();
  }
  return "";
}

// Collect the joined tables in plan order: table1, table2, then extra children.
// `ref_name` keeps the alias the query used so that qualified column references
// and the output column map still resolve; `entry` is the physical table.
Status BuildJoinTables(const planner::JoinPlan* plan,
                       catalog::Catalog* catalog,
                       std::vector<JoinTableCtx>& tables) {
  auto resolve = [&](const std::string& ref_name,
                     const planner::AbstractPlan* child_plan) -> Status {
    auto* entry = catalog->GetTable(ref_name);
    if (!entry) {
      // The query used an alias; fall back to the physical name on the scan plan.
      const std::string physical = ScanPlanTableName(child_plan);
      if (!physical.empty()) entry = catalog->GetTable(physical);
    }
    if (!entry || !entry->GetSchema()) return Status::TableNotFound(ref_name);
    tables.push_back({entry, child_plan, ref_name});
    return Status::OK();
  };

  Status st = resolve(plan->GetTable1(),
                      plan->HasLeftChildPlan() ? plan->GetLeftChildPlan() : nullptr);
  if (!st.IsOK()) return st;
  st = resolve(plan->GetTable2(),
               plan->HasRightChildPlan() ? plan->GetRightChildPlan() : nullptr);
  if (!st.IsOK()) return st;

  for (const auto& child : plan->GetChildren()) {
    const std::string table_name = ScanPlanTableName(child.get());
    if (table_name.empty()) {
      return Status::ExecutionError("3+ table join children must be scan plans");
    }
    st = resolve(table_name, child.get());
    if (!st.IsOK()) return st;
  }
  return Status::OK();
}

// ---------------------------------------------------------------------------
// INNER join: index nested loop over N tables
// ---------------------------------------------------------------------------
ExecutionResult ExecuteNestedLoop(const QueryContext& context,
                                  const planner::JoinPlan* plan,
                                  catalog::Catalog* catalog,
                                  const std::vector<JoinTableCtx>& tables) {
  const bool include_purged = context.IsUndoDelete();
  const VersionId& version_id = context.GetVersionId();
  const size_t num_tables = tables.size();

  const auto keys = ResolveJoinKeys(tables, plan->GetJoinKeys());
  const uint64_t nlj_threshold = ProbeThreshold(tables);

  // For an INNER join the translator folds WHERE into the join predicate, so
  // GetPredicate() covers ON + WHERE.  The cross-product path leaves it null
  // and carries the whole WHERE clause instead.
  const planner::PredicateExpression* final_predicate =
      plan->GetPredicate() ? plan->GetPredicate() : plan->GetWherePredicate();

  // Rows of a table whose scan cannot be narrowed by the outer tuple are the
  // same on every iteration, so they are scanned once and reused.
  std::vector<std::vector<JoinRowData>> unbound_rows(num_tables);
  std::vector<bool> unbound_loaded(num_tables, false);

  std::vector<JoinTuple> join_tuples;
  std::vector<const JoinRowData*> chosen(num_tables, nullptr);
  Status status = Status::OK();

  std::function<void(size_t)> probe = [&](size_t depth) {
    if (depth == num_tables) {
      if (!EvaluateNWayPredicate(final_predicate, tables, chosen)) return;

      std::vector<std::string> primary_keys;
      std::vector<std::shared_ptr<const storage::Row>> rows;
      primary_keys.reserve(num_tables);
      rows.reserve(num_tables);
      for (const auto* row : chosen) {
        primary_keys.push_back(row->primary_key);
        rows.push_back(row->row_holder);
      }
      join_tuples.emplace_back(std::move(primary_keys), std::move(rows));
      return;
    }

    const auto bindings = BuildRuntimeBindings(tables, keys, depth, chosen);

    // Probe with the outer tuple's key values pushed into the scan predicate.
    // Worth re-planning only when it buys an index; a predicate-filtered
    // sequential scan would re-walk the whole table for every outer tuple.
    std::vector<JoinRowData> probed_rows;
    const std::vector<JoinRowData>* rows = nullptr;
    if (!bindings.empty()) {
      auto scan_plan = BuildAugmentedScanPlan(catalog, tables[depth], bindings, nlj_threshold);
      if (scan_plan && scan_plan->GetType() == planner::PlanType::IndexScan) {
        if (!RunScan(context, scan_plan.get(), catalog, tables[depth].entry,
                     probed_rows, status)) {
          return;
        }
        rows = &probed_rows;
      }
    }

    if (!rows) {
      if (!unbound_loaded[depth]) {
        std::unique_ptr<planner::AbstractPlan> owned_plan;
        const planner::AbstractPlan* scan_plan = tables[depth].child_plan;
        if (!scan_plan) {
          owned_plan = BuildAugmentedScanPlan(catalog, tables[depth], {}, nlj_threshold);
          scan_plan = owned_plan.get();
        }
        if (!RunScan(context, scan_plan, catalog, tables[depth].entry,
                     unbound_rows[depth], status)) {
          return;
        }
        unbound_loaded[depth] = true;
      }
      rows = &unbound_rows[depth];
    }

    for (const auto& row : *rows) {
      if (!CandidateMatchesJoinKeys(keys, depth, chosen, row)) continue;
      chosen[depth] = &row;
      probe(depth + 1);
      chosen[depth] = nullptr;
      if (!status.IsOK()) return;
    }
  };

  probe(0);
  if (!status.IsOK()) return ExecutionResult::Error(status);

  Debug("Join produced %lu tuples across %lu tables for query %s",
        join_tuples.size(), num_tables, context.getQueryStr().c_str());

  auto result = BuildJoinResult(std::move(join_tuples), plan, tables,
                                version_id, include_purged);
  if (context.CollectSnapshotSources()) {
    PopulateSnapshotSourceRows(result, tables);
  }
  return result;
}

// ---------------------------------------------------------------------------
// Outer join: nested loop over both materialised sides.
//
// Null-extension needs the unmatched rows of the preserved side, so neither
// side can be narrowed by the other and both are scanned in full.
// ---------------------------------------------------------------------------
ExecutionResult ExecuteOuterJoin(const QueryContext& context,
                                 const planner::JoinPlan* plan,
                                 catalog::Catalog* catalog,
                                 const std::vector<JoinTableCtx>& tables) {
  const bool include_purged = context.IsUndoDelete();
  const VersionId& version_id = context.GetVersionId();

  const auto& left = tables[0];
  const auto& right = tables[1];
  Status status = Status::OK();

  auto scan_side = [&](const JoinTableCtx& table,
                       const planner::PredicateExpression* filter,
                       std::vector<JoinRowData>& out) {
    if (table.child_plan) {
      return RunScan(context, table.child_plan, catalog, table.entry, out, status);
    }
    ScanResultMaterializer::MaterializeFromTable(
        table.entry->GetTable(), table.entry->GetSchema(), version_id,
        include_purged, filter, out);
    return true;
  };

  std::vector<JoinRowData> left_rows, right_rows;
  if (!scan_side(left, plan->GetLeftFilterPredicate(), left_rows) ||
      !scan_side(right, plan->GetRightFilterPredicate(), right_rows)) {
    return ExecutionResult::Error(status);
  }

  // Outer joins keep WHERE out of the join predicate: it must be applied after
  // null-extension, not before.
  const planner::PredicateExpression* on_predicate =
      plan->GetPredicate() ? plan->GetPredicate() : plan->GetWherePredicate();

  std::vector<JoinTuple> join_tuples;
  NestedLoopJoinExecutor::Execute(left_rows, right_rows, plan->GetJoinType(),
                                  left.entry->GetSchema(), right.entry->GetSchema(),
                                  left.ref_name, right.ref_name,
                                  on_predicate, join_tuples);

  if (const auto* where = plan->GetWherePredicate()) {
    std::vector<JoinTuple> filtered;
    for (auto& tuple : join_tuples) {
      const storage::Row* lr = tuple.rows.size() > 0 ? tuple.rows[0].get() : nullptr;
      const storage::Row* rr = tuple.rows.size() > 1 ? tuple.rows[1].get() : nullptr;
      if ((lr || rr) &&
          JoinPredicateUtil::Evaluate(lr, rr, left.entry->GetSchema(),
                                      right.entry->GetSchema(), left.ref_name,
                                      right.ref_name, where)) {
        filtered.push_back(std::move(tuple));
      }
    }
    join_tuples = std::move(filtered);
  }

  auto result = BuildJoinResult(std::move(join_tuples), plan, tables,
                                version_id, include_purged);
  if (context.CollectSnapshotSources()) {
    PopulateSnapshotSourceRows(result, tables);
  }
  return result;
}

}  // namespace

// ====================================================================
// Execute — main entry point
// ====================================================================
ExecutionResult JoinExecutor::Execute(const QueryContext& context) {
  if (!plan_ || !catalog_) {
    return ExecutionResult::Error(Status::ExecutionError("Invalid plan or catalog"));
  }

  std::vector<JoinTableCtx> tables;
  Status status = BuildJoinTables(plan_, catalog_, tables);
  if (!status.IsOK()) return ExecutionResult::Error(status);

  if (plan_->GetJoinType() != planner::JoinType::INNER) {
    if (tables.size() != 2) {
      return ExecutionResult::Error(
          Status::ExecutionError("Outer joins support exactly two tables"));
    }
    return ExecuteOuterJoin(context, plan_, catalog_, tables);
  }

  return ExecuteNestedLoop(context, plan_, catalog_, tables);
}

}  // namespace executor
}  // namespace sharddb
