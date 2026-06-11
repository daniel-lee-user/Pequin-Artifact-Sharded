#include "join_executor.h"
#include "predicate_evaluator.h"
#include "seq_scan_executor.h"
#include "index_scan_executor.h"
#include "hash_join_executor.h"
#include "merge_join_executor.h"
#include "nested_loop_join_executor.h"
#include "join_predicate_util.h"
#include "scan_result_materializer.h"
#include "../translator/scan_plan_factory.h"
#include "../type/value_factory.h"
#include "../planner/index_scan_plan.h"
#include "../planner/seq_scan_plan.h"
#include "../storage/table/row_key_utils.h"
#include "../../../common/table_kv_encoder.h"
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <algorithm>
#include <sstream>
#include <unordered_map>
#include <unordered_set>

namespace sharddb {
namespace executor {

namespace {

const char* JoinAlgoName(planner::JoinAlgorithm algo) {
  switch (algo) {
    case planner::JoinAlgorithm::AUTO:
      return "AUTO";
    case planner::JoinAlgorithm::NESTED_LOOP:
      return "NESTED_LOOP";
    case planner::JoinAlgorithm::MERGE:
      return "MERGE";
    case planner::JoinAlgorithm::HASH:
      return "HASH";
    default:
      return "UNKNOWN";
  }
}

std::string DescribeJoinPlan(const planner::JoinPlan* plan) {
  std::ostringstream os;
  os << "JOIN " << plan->GetTable1() << " x " << plan->GetTable2();

  const auto& join_keys = plan->GetJoinKeys();
  if (!join_keys.empty()) {
    os << " keys=[";
    for (size_t i = 0; i < join_keys.size(); ++i) {
      if (i > 0) os << ", ";
      os << join_keys[i].left_column << "=" << join_keys[i].right_column;
    }
    os << "]";
  }

  if (const auto* p = plan->GetPredicate()) {
    os << " on={" << p->ToString() << "}";
  }
  if (const auto* p = plan->GetWherePredicate()) {
    os << " where={" << p->ToString() << "}";
  }
  if (const auto* p = plan->GetLeftFilterPredicate()) {
    os << " left_filter={" << p->ToString() << "}";
  }
  if (const auto* p = plan->GetRightFilterPredicate()) {
    os << " right_filter={" << p->ToString() << "}";
  }

  return os.str();
}

std::string TruncateForLog(const std::string& s, size_t max_len = 900) {
  if (s.size() <= max_len) return s;
  return s.substr(0, max_len) + " ...";
}

bool CanSkipOtherSideWhenFirstScanEmpty(planner::JoinType join_type,
                                        bool scanned_left_first) {
  switch (join_type) {
    case planner::JoinType::INNER:
      return true;
    case planner::JoinType::LEFT:
      return scanned_left_first;
    case planner::JoinType::RIGHT:
      return !scanned_left_first;
    case planner::JoinType::FULL:
      return false;
    default:
      return false;
  }
}

void AppendOutputColumns(const std::string& table_name,
                         const catalog::TableSchema* schema,
                         std::vector<std::string>& column_names,
                         std::vector<std::string>& unqual_column_names) {
  if (!schema) return;
  const auto& cols = schema->GetColumns();
  for (const auto& col : cols) {
    column_names.push_back(table_name + "." + col.name);
    unqual_column_names.push_back(col.name);
  }
}

ExecutionResult BuildEmptyJoinResult(
    const std::vector<std::pair<std::string, const catalog::TableSchema*>>& tables,
    const planner::JoinPlan* plan,
    const VersionId& version_id,
    bool include_purged) {
  std::vector<std::string> column_names;
  std::vector<std::string> unqual_column_names;

  if (plan && !plan->IsSelectAllOutput()) {
    column_names = plan->GetOutputColumns();
    unqual_column_names = plan->GetOutputUnqualColumns();
  } else {
    for (const auto& t : tables) {
      AppendOutputColumns(t.first, t.second, column_names, unqual_column_names);
    }
  }

  return ExecutionResult::SelectSuccessFromJoin(
      {}, nullptr, std::move(column_names), std::move(unqual_column_names),
      version_id, include_purged);
}

void BuildJoinOutputColumns(
    const planner::JoinPlan* plan,
    const std::vector<catalog::TableEntry*>& entries,
    std::vector<std::string>& column_names,
    std::vector<std::string>& unqual_column_names) {
  column_names.clear();
  unqual_column_names.clear();

  if (plan && !plan->IsSelectAllOutput()) {
    column_names = plan->GetOutputColumns();
    unqual_column_names = plan->GetOutputUnqualColumns();
    if (unqual_column_names.empty()) {
      unqual_column_names = column_names;
    }
    return;
  }

  for (auto* entry : entries) {
    if (!entry) continue;
    AppendOutputColumns(entry->GetName(), entry->GetSchema(),
                        column_names, unqual_column_names);
  }
}

Status GetScanChildTableName(const planner::AbstractPlan* child, std::string& table_name) {
  if (!child) {
    return Status::ExecutionError("Invalid child plan in multi-table join");
  }
  if (child->GetType() == planner::PlanType::SeqScan) {
    table_name = static_cast<const planner::SeqScanPlan*>(child)->GetTableName();
    return Status::OK();
  }
  if (child->GetType() == planner::PlanType::IndexScan) {
    table_name = static_cast<const planner::IndexScanPlan*>(child)->GetTableName();
    return Status::OK();
  }
  return Status::ExecutionError("3+ table join children must be scan plans");
}

std::unique_ptr<planner::PredicateExpression> AndPredicate(
    std::unique_ptr<planner::PredicateExpression> lhs,
    std::unique_ptr<planner::PredicateExpression> rhs) {
  if (!lhs) return rhs;
  if (!rhs) return lhs;
  return std::make_unique<planner::BinaryLogicalExpression>(
      planner::PredicateExprType::LOGICAL_AND, std::move(lhs), std::move(rhs));
}

std::unique_ptr<planner::PredicateExpression> BuildRuntimeRangePredicate(
    const std::vector<JoinRowData>& left_rows,
    const catalog::TableSchema* left_schema,
    const std::vector<planner::JoinKeyPair>& join_keys) {
  std::unique_ptr<planner::PredicateExpression> out;
  if (!left_schema || left_rows.empty()) return out;

  for (const auto& kp : join_keys) {
    int left_idx = left_schema->GetColumnIndex(kp.left_column);
    if (left_idx < 0) continue;

    bool initialized = false;
    type::Value min_v;
    type::Value max_v;
    for (const auto& r : left_rows) {
      const type::Value& v = r.row_ptr->GetValue(static_cast<uint32_t>(left_idx));
      if (!initialized) {
        min_v = v.Copy();
        max_v = v.Copy();
        initialized = true;
      } else {
        if (v.CompareLessThan(min_v) == CmpBool::CmpTrue) min_v = v.Copy();
        if (v.CompareGreaterThan(max_v) == CmpBool::CmpTrue) max_v = v.Copy();
      }
    }

    if (!initialized) continue;

    auto ge = std::make_unique<planner::ComparisonExpression>(
        planner::PredicateExprType::COMPARE_GREATER_THAN_OR_EQUAL,
        kp.right_column, min_v.Copy());
    auto le = std::make_unique<planner::ComparisonExpression>(
        planner::PredicateExprType::COMPARE_LESS_THAN_OR_EQUAL,
        kp.right_column, max_v.Copy());

    Debug("Join runtime pushdown: right key %s bounded to [%s, %s] from left rows",
            kp.right_column.c_str(), min_v.ToString().c_str(), max_v.ToString().c_str());
    out = AndPredicate(std::move(out), AndPredicate(std::move(ge), std::move(le)));
  }

  return out;
}

void CollectEqualityConstants(const planner::PredicateExpression* pred,
                             std::unordered_map<std::string, type::Value>& out) {
  if (!pred) return;

  if (pred->GetType() == planner::PredicateExprType::LOGICAL_AND) {
    auto* b = static_cast<const planner::BinaryLogicalExpression*>(pred);
    CollectEqualityConstants(b->GetLeft(), out);
    CollectEqualityConstants(b->GetRight(), out);
    return;
  }

  if (pred->GetType() != planner::PredicateExprType::COMPARE_EQUAL) {
    return;
  }

  auto* c = dynamic_cast<const planner::ComparisonExpression*>(pred);
  if (!c) return;
  if (c->GetColumnName().empty()) return;
  out[c->GetColumnName()] = c->GetValue().Copy();
}

int PredicateSelectivityScore(const planner::PredicateExpression* p) {
  if (!p) return 0;
  using ET = planner::PredicateExprType;
  switch (p->GetType()) {
    case ET::COMPARE_EQUAL:
      return 4;
    case ET::COMPARE_GREATER_THAN:
    case ET::COMPARE_GREATER_THAN_OR_EQUAL:
    case ET::COMPARE_LESS_THAN:
    case ET::COMPARE_LESS_THAN_OR_EQUAL:
      return 2;
    case ET::LOGICAL_AND: {
      auto* b = static_cast<const planner::BinaryLogicalExpression*>(p);
      return PredicateSelectivityScore(b->GetLeft()) + PredicateSelectivityScore(b->GetRight());
    }
    case ET::LOGICAL_OR: {
      auto* b = static_cast<const planner::BinaryLogicalExpression*>(p);
      return std::min(PredicateSelectivityScore(b->GetLeft()), PredicateSelectivityScore(b->GetRight()));
    }
    default:
      return 1;
  }
}

int SideScanScore(const planner::AbstractPlan* child,
                 const planner::PredicateExpression* filter) {
  int score = PredicateSelectivityScore(filter);
  if (!child) return score;
  if (child->GetType() == planner::PlanType::IndexScan) score += 8;
  else if (child->GetType() == planner::PlanType::SeqScan) score += 1;
  return score;
}

const storage::Row *ResolveRowForColumn(
    const std::vector<catalog::TableEntry *> &entries,
    const std::vector<const JoinRowData *> &selected_rows,
    const std::string &table_name,
    const std::string &column_name,
    bool &ambiguous,
    int &resolved_col_idx) {
  ambiguous = false;
  resolved_col_idx = -1;

  if (!table_name.empty()) {
    for (size_t i = 0; i < entries.size(); ++i) {
      if (entries[i]->GetName() == table_name) {
        int idx = entries[i]->GetSchema()->GetColumnIndex(column_name);
        if (idx >= 0) {
          resolved_col_idx = idx;
          return selected_rows[i] ? selected_rows[i]->row_ptr : nullptr;
        }
        return nullptr;
      }
    }
    return nullptr;
}

  const storage::Row *resolved = nullptr;
  for (size_t i = 0; i < entries.size(); ++i) {
    int idx = entries[i]->GetSchema()->GetColumnIndex(column_name);
    if (idx >= 0) {
      if (resolved != nullptr) {
        ambiguous = true;
        resolved_col_idx = -1;
        return nullptr;
      }
      resolved = selected_rows[i] ? selected_rows[i]->row_ptr : nullptr;
      resolved_col_idx = idx;
    }
  }
  return resolved;
}

bool EvaluateNWayPredicate(
    const planner::PredicateExpression *pred,
    const std::vector<catalog::TableEntry *> &entries,
    const std::vector<const JoinRowData *> &selected_rows) {
  if (!pred) return true;

  using ET = planner::PredicateExprType;
  switch (pred->GetType()) {
    case ET::LOGICAL_AND: {
      const auto *b = static_cast<const planner::BinaryLogicalExpression *>(pred);
      return EvaluateNWayPredicate(b->GetLeft(), entries, selected_rows) &&
             EvaluateNWayPredicate(b->GetRight(), entries, selected_rows);
    }
    case ET::LOGICAL_OR: {
      const auto *b = static_cast<const planner::BinaryLogicalExpression *>(pred);
      return EvaluateNWayPredicate(b->GetLeft(), entries, selected_rows) ||
             EvaluateNWayPredicate(b->GetRight(), entries, selected_rows);
    }
    case ET::LOGICAL_NOT: {
      const auto *u = static_cast<const planner::UnaryLogicalExpression *>(pred);
      return !EvaluateNWayPredicate(u->GetChild(), entries, selected_rows);
    }
    case ET::COMPARE_IN: {
      const auto *in = static_cast<const planner::InExpression *>(pred);
      bool ambiguous = false;
      int col_idx = -1;
      const storage::Row *row = ResolveRowForColumn(entries, selected_rows, "",
          in->GetColumnName(), ambiguous, col_idx);
      if (ambiguous || row == nullptr) return false;
      if (col_idx < 0) return false;

      const type::Value &v = row->GetValue(static_cast<uint32_t>(col_idx));
      for (const auto &cand : in->GetValues()) {
        if (v.CompareEquals(cand) == CmpBool::CmpTrue) return true;
      }
      return false;
    }
    case ET::COMPARE_BETWEEN: {
      const auto *bt = static_cast<const planner::BetweenExpression *>(pred);
      bool ambiguous = false;
      int col_idx = -1;
      const storage::Row *row = ResolveRowForColumn(entries, selected_rows, "",
          bt->GetColumnName(), ambiguous, col_idx);
      if (ambiguous || row == nullptr) return false;
      if (col_idx < 0) return false;

      const type::Value &v = row->GetValue(static_cast<uint32_t>(col_idx));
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
      if (const auto *cc = dynamic_cast<const planner::ColumnComparisonExpression *>(pred)) {
        bool amb_left = false;
        bool amb_right = false;
        int left_idx = -1;
        int right_idx = -1;
        const storage::Row *left_row = ResolveRowForColumn(entries, selected_rows,
            cc->GetLeftTable(), cc->GetLeftColumn(), amb_left, left_idx);
        const storage::Row *right_row = ResolveRowForColumn(entries, selected_rows,
            cc->GetRightTable(), cc->GetRightColumn(), amb_right, right_idx);
        if (amb_left || amb_right || left_row == nullptr || right_row == nullptr) return false;
        if (left_idx < 0 || right_idx < 0) return false;

        const type::Value &lv = left_row->GetValue(static_cast<uint32_t>(left_idx));
        const type::Value &rv = right_row->GetValue(static_cast<uint32_t>(right_idx));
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

      const auto *c = dynamic_cast<const planner::ComparisonExpression *>(pred);
      if (!c) return false;

      bool ambiguous = false;
      int col_idx = -1;
      const storage::Row *row = ResolveRowForColumn(entries, selected_rows,
          c->GetTableName(), c->GetColumnName(), ambiguous, col_idx);
      if (ambiguous || row == nullptr) return false;
      if (col_idx < 0) return false;

      const type::Value &v = row->GetValue(static_cast<uint32_t>(col_idx));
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

bool ProbeInnerByOuterRows(
  const QueryContext& context,
    const std::vector<JoinRowData>& outer_rows,
    bool outer_is_left,
    const catalog::TableSchema* left_schema,
    const catalog::TableSchema* right_schema,
    catalog::TableEntry* left_entry,
    catalog::TableEntry* right_entry,
    const planner::PredicateExpression* inner_filter,
    const std::vector<planner::JoinKeyPair>& join_keys,
    const VersionId& version_id,
    bool include_purged,
    std::vector<JoinRowData>& out_inner_rows) {
  if (outer_rows.empty()) return false;

  auto* inner_entry = outer_is_left ? right_entry : left_entry;
  auto* inner_schema = outer_is_left ? right_schema : left_schema;
  auto* inner_table = inner_entry->GetTable();
  if (!inner_entry || !inner_schema || !inner_table) return false;

  std::unordered_map<std::string, type::Value> inner_eq_consts;
  CollectEqualityConstants(inner_filter, inner_eq_consts);

  const auto& inner_pk_cols = inner_entry->GetPrimaryKeyColumns();
  if (inner_pk_cols.empty()) return false;
  std::string pk_index_name = inner_entry->GetName() + "_pk";
  auto* pk_index = inner_entry->GetIndex(pk_index_name);
  if (!pk_index) return false;

  std::unordered_set<std::string> seen;
  size_t probe_count = 0;
  size_t hit_count = 0;
  auto* query_read_set_mgr = context.GetMutableQueryReadSetMgr();

  auto track_probe_row = [&](const std::string& pk,
                             const std::shared_ptr<const storage::Row>& row) {
    if (!row) return;
    const Timestamp& row_time = row->GetVersionTimestamp();

    if (query_read_set_mgr) {
      std::vector<std::string> pk_strs;
      pk_strs.reserve(inner_pk_cols.size());
      for (uint32_t col : inner_pk_cols) {
        pk_strs.push_back(row->GetValue(col).ToString());
      }
      std::string encoded = EncodeTableRow(inner_entry->GetName(), pk_strs);
      query_read_set_mgr->AddToReadSet(std::move(encoded), row_time);
      if (!row->IsCommitted() && !row->GetTxnDigest().empty()) {
        query_read_set_mgr->AddToDepSet(row->GetTxnDigest(), row_time);
      } else if(!row->IsCommitted()) {
        Panic("row is not committed & no txn digest");
      }
    }

    if (context.CollectSnapshotSources() && context.HasSnapshotMgr() && !row->GetTxnDigest().empty()) {
      context.AddSnapshotEvidence(inner_table, pk, row->GetTxnDigest(), row_time, row->IsCommitted());
    }
  };

  for (const auto& outer : outer_rows) {
    std::vector<type::Value> prefix_vals;
    prefix_vals.reserve(inner_pk_cols.size());

    for (uint32_t pk_col : inner_pk_cols) {
      const std::string& inner_col_name = inner_schema->GetColumns()[pk_col].name;
      bool bound = false;
      type::Value bound_val;

      for (const auto& kp : join_keys) {
        if (outer_is_left) {
          if (kp.right_column == inner_col_name) {
            int out_idx = left_schema->GetColumnIndex(kp.left_column);
            if (out_idx >= 0) {
              bound = true;
              bound_val = outer.row_ptr->GetValue(static_cast<uint32_t>(out_idx)).Copy();
              break;
            }
          }
        } else {
          if (kp.left_column == inner_col_name) {
            int out_idx = right_schema->GetColumnIndex(kp.right_column);
            if (out_idx >= 0) {
              bound = true;
              bound_val = outer.row_ptr->GetValue(static_cast<uint32_t>(out_idx)).Copy();
              break;
            }
          }
        }
      }

      if (!bound) {
        auto ce = inner_eq_consts.find(inner_col_name);
        if (ce != inner_eq_consts.end()) {
          bound = true;
          bound_val = ce->second.Copy();
        }
      }

      if (!bound) break;
      prefix_vals.push_back(bound_val.Copy());
    }

    if (prefix_vals.empty()) {
      return false;
    }

    probe_count++;
    if (prefix_vals.size() == inner_pk_cols.size()) {
      std::string key;
      for (const auto& v : prefix_vals) {
        storage::EncodeValueToKey(v, key);
      }
      auto row = inner_table->LookupByKey(key, version_id, include_purged);
      if (!row || row->IsDeleted()) continue;
      if (inner_filter && !PredicateEvaluator::Evaluate(row.get(), inner_schema, inner_filter)) {
        continue;
      }
      if (seen.insert(key).second) {
        track_probe_row(key, row);
        out_inner_rows.push_back({key, row.get(), row});
      }
      hit_count++;
    } else {
      auto entries = pk_index->PrefixScan(prefix_vals, version_id);
      for (const auto& e : entries) {
        if (e.deleted) continue;
        auto row = inner_table->LookupByKey(e.primary_key, version_id, include_purged);
        if (!row || row->IsDeleted()) continue;
        if (inner_filter && !PredicateEvaluator::Evaluate(row.get(), inner_schema, inner_filter)) {
          continue;
        }
        if (seen.insert(e.primary_key).second) {
          track_probe_row(e.primary_key, row);
          out_inner_rows.push_back({e.primary_key, row.get(), row});
        }
        hit_count++;
      }
    }
  }

  Debug("Join probe path (%s outer): outer_rows=%zu probes=%zu hits=%zu unique_inner=%zu",
          outer_is_left ? "left" : "right",
          outer_rows.size(), probe_count, hit_count, out_inner_rows.size());
  return true;
}

bool IsPrimaryKeyScanPlan(const planner::AbstractPlan* plan,
                          const catalog::TableEntry* entry) {
  if (!plan || !entry) return false;
  const std::string pk_index_name = entry->GetName() + "_pk";
  if (plan->GetType() == planner::PlanType::IndexScan) {
    const auto* index_plan = static_cast<const planner::IndexScanPlan*>(plan);
    return index_plan->GetIndexName() == pk_index_name;
  }
  if (plan->GetType() == planner::PlanType::SeqScan) {
    const auto* seq_plan = static_cast<const planner::SeqScanPlan*>(plan);
    const auto* pred = seq_plan->GetPredicateExpression();
    if (!pred) return false;
    std::unordered_map<std::string, type::Value> equality_constants;
    CollectEqualityConstants(pred, equality_constants);
    for (uint32_t pk_col : entry->GetPrimaryKeyColumns()) {
      const auto& col_name = entry->GetSchema()->GetColumns()[pk_col].name;
      if (equality_constants.find(col_name) == equality_constants.end()) {
        return false;
      }
    }
    return true;
  }
  return false;
}

void AddAllColumnBindings(
    catalog::TableEntry* entry,
    const JoinRowData& row,
    std::unordered_map<std::string, type::Value>& bound_values) {

  if (!entry || !row.row_ptr) return;
  const auto* schema = entry->GetSchema();
  if (!schema) return;

  const auto& cols = schema->GetColumns();
  for (uint32_t i = 0; i < static_cast<uint32_t>(cols.size()); ++i) {
    // Only overwrite if not already bound — earlier tables in the join
    // order take precedence, matching SQL left-to-right scoping.
    if (bound_values.find(cols[i].name) == bound_values.end()) {
      bound_values[cols[i].name] = row.row_ptr->GetValue(i).Copy();
    }
  }
}


void AddPrimaryKeyBindings(
    catalog::TableEntry* entry,
    const JoinRowData& row,
    std::unordered_map<std::string, type::Value>& bound_values) {

  if (!entry || !row.row_ptr) return;
  const auto* schema = entry->GetSchema();
  if (!schema) return;

  for (uint32_t pk_col : entry->GetPrimaryKeyColumns()) {
    const std::string& col_name = schema->GetColumns()[pk_col].name;
    bound_values[col_name] = row.row_ptr->GetValue(pk_col).Copy();
  }
}

std::unordered_map<std::string, type::Value> BuildRuntimeBindingsForTable(
    catalog::TableEntry* entry,
    const std::vector<planner::JoinKeyPair>& join_keys,
    const std::unordered_map<std::string, type::Value>& bound_values) {

  std::unordered_map<std::string, type::Value> result;
  if (!entry || bound_values.empty()) return result;

  const auto* schema = entry->GetSchema();
  if (!schema) return result;

  // Build a set of this table's column names for fast membership check.
  std::unordered_set<std::string> this_table_cols;
  for (const auto& col : schema->GetColumns()) {
    this_table_cols.insert(col.name);
  }

  // 1. Direct matches: a bound column name matches one of this table's columns.
  //    e.g. bound_values has "i_id" and this table also has "i_id".
  for (const auto& [col_name, val] : bound_values) {
    if (this_table_cols.count(col_name)) {
      result[col_name] = val.Copy();
    }
  }

  // 2. Join-key bridged matches: a bound value from the left side of a join
  //    key pair maps to this table's column via the right side.
  //    e.g. join key imb_ib_id = ib_id, bound_values has imb_ib_id=X →
  //    inject ib_id=X for this table.
  for (const auto& kp : join_keys) {
    // Case A: bound value is on the left column, target is right column.
    if (this_table_cols.count(kp.right_column)) {
      auto it = bound_values.find(kp.left_column);
      if (it != bound_values.end()) {
        result[kp.right_column] = it->second.Copy();
      }
    }
    // Case B: bound value is on the right column, target is left column.
    if (this_table_cols.count(kp.left_column)) {
      auto it = bound_values.find(kp.right_column);
      if (it != bound_values.end()) {
        result[kp.left_column] = it->second.Copy();
      }
    }
  }

  return result;
}

std::unique_ptr<planner::AbstractPlan> BuildAugmentedScanPlan(
    catalog::Catalog* catalog,
    const planner::AbstractPlan* child_plan,
    catalog::TableEntry* entry,
    const std::unordered_map<std::string, type::Value>& runtime_bindings,
    const planner::PredicateExpression* transitive_context,
    uint64_t left_probe_nlj_threshold) {

  if (!entry) return nullptr;
  const std::string& table_name = entry->GetName();

  // Extract the existing predicate and projection from the child plan (if any).
  std::unique_ptr<planner::PredicateExpression> base_predicate;
  std::vector<std::string> projection_columns;

  if (child_plan) {
    if (child_plan->GetType() == planner::PlanType::IndexScan) {
      const auto* p = static_cast<const planner::IndexScanPlan*>(child_plan);
      if (p->GetPredicate()) {
        base_predicate = p->GetPredicate()->Clone();
      }
      projection_columns = p->GetProjectionColumns();
    } else if (child_plan->GetType() == planner::PlanType::SeqScan) {
      const auto* p = static_cast<const planner::SeqScanPlan*>(child_plan);
      if (p->GetPredicateExpression()) {
        base_predicate = p->GetPredicateExpression()->Clone();
      }
      projection_columns = p->GetProjectionColumns();
    }
  }

  // Delegate to the factory; it will:
  //   - apply transitive predicate derivation (if transitive_context given)
  //   - inject the runtime bindings as extra COMPARE_EQUAL conjuncts
  //   - score all indexes and pick the best one (or fall back to SeqScan)
  return parser::ScanPlanFactory::CreateScanPlan(
      catalog,
      table_name,
      std::move(base_predicate),
      std::move(projection_columns),
      {},                         // no sub-children needed here
      transitive_context,
      left_probe_nlj_threshold,
      runtime_bindings.empty() ? nullptr : &runtime_bindings);
}

// ---------------------------------------------------------------------------
// StateMatchesJoinKeys
// ---------------------------------------------------------------------------
// After scanning a new row for `table_idx`, verify that it is consistent with
// all previously joined rows in `state` via the declared join key pairs.
// This is the cross-table equality check for the N-way join: for every key
// pair (left_col = right_col), if both sides have been materialised so far,
// their values must agree.
//
// `selected` holds pointers into the current state's rows, indexed by table
// position.  `candidate` is the freshly scanned row for `table_idx`.
// ---------------------------------------------------------------------------
bool StateMatchesJoinKeys(
    const std::vector<catalog::TableEntry*>& entries,
    const std::vector<const JoinRowData*>& selected,   // indexed by table_idx
    size_t candidate_table_idx,
    const JoinRowData& candidate,
    const std::vector<planner::JoinKeyPair>& join_keys) {

  if (join_keys.empty()) return true;

  // Build a quick name→(table_idx, col_idx) lookup for every column that
  // appears in any join key pair, across all tables processed so far.
  // We only need to verify pairs that involve the new candidate table.
  auto resolve = [&](const std::string& col_name,
                     size_t for_table_idx) -> std::pair<const storage::Row*, int> {
    auto* entry = entries[for_table_idx];
    if (!entry) return {nullptr, -1};
    int idx = entry->GetSchema()->GetColumnIndex(col_name);
    if (idx < 0) return {nullptr, -1};
    const JoinRowData* rd = (for_table_idx == candidate_table_idx)
                                ? &candidate
                                : selected[for_table_idx];
    if (!rd || !rd->row_ptr) return {nullptr, -1};
    return {rd->row_ptr, idx};
  };

  for (const auto& kp : join_keys) {
    // Find which table owns the left column and which owns the right column.
    int left_table_idx = -1;
    int right_table_idx = -1;
    int left_col_idx = -1;
    int right_col_idx = -1;

    for (size_t i = 0; i < entries.size(); ++i) {
      // Only consider tables that have been scanned (have a row in `selected`
      // or are the current candidate).
      bool has_row = (i == candidate_table_idx) ||
                     (i < selected.size() && selected[i] != nullptr);
      if (!has_row) continue;

      auto* schema = entries[i]->GetSchema();
      if (!schema) continue;

      int l = schema->GetColumnIndex(kp.left_column);
      int r = schema->GetColumnIndex(kp.right_column);

      if (l >= 0 && left_table_idx < 0) {
        left_table_idx = static_cast<int>(i);
        left_col_idx   = l;
      }
      if (r >= 0 && right_table_idx < 0) {
        right_table_idx = static_cast<int>(i);
        right_col_idx   = r;
      }
    }

    // Only enforce the pair if both sides are now available and at least one
    // side is the new candidate (otherwise it was already enforced earlier).
    if (left_table_idx < 0 || right_table_idx < 0) continue;
    if (left_table_idx == right_table_idx) continue;
    bool involves_candidate = (left_table_idx  == static_cast<int>(candidate_table_idx) ||
                               right_table_idx == static_cast<int>(candidate_table_idx));
    if (!involves_candidate) continue;

    auto [left_row, lc] = resolve(kp.left_column,  static_cast<size_t>(left_table_idx));
    auto [right_row, rc] = resolve(kp.right_column, static_cast<size_t>(right_table_idx));

    if (!left_row || !right_row || lc < 0 || rc < 0) continue;

    const type::Value& lv = left_row->GetValue(static_cast<uint32_t>(lc));
    const type::Value& rv = right_row->GetValue(static_cast<uint32_t>(rc));
    if (lv.CompareEquals(rv) != CmpBool::CmpTrue) {
      return false;
    }
  }

  return true;
}

}  // namespace

// ====================================================================
// ChooseAlgorithm — select the physical join strategy
// ====================================================================
planner::JoinAlgorithm JoinExecutor::ChooseAlgorithm(
    const std::vector<JoinRowData>& left_rows,
    const std::vector<JoinRowData>& right_rows,
    planner::JoinType join_type,
    const std::vector<planner::JoinKeyPair>& join_keys,
    planner::JoinAlgorithm hint) const {

  // Honour explicit hint when possible
  if (hint != planner::JoinAlgorithm::AUTO) return hint;

  // Hash join requires equality keys and INNER join
  bool can_hash = !join_keys.empty() && join_type == planner::JoinType::INNER;

  // Small datasets: nested loop is fine (threshold: 100 rows on smaller side)
  size_t smaller = std::min(left_rows.size(), right_rows.size());
  if (smaller <= 100) {
    return planner::JoinAlgorithm::NESTED_LOOP;
  }

  // For INNER with equality keys, hash join is usually best
  if (can_hash) {
    return planner::JoinAlgorithm::HASH;
  }

  // For non-INNER joins or no equality keys, nested loop
  return planner::JoinAlgorithm::NESTED_LOOP;
}

// ====================================================================
// Execute — main entry point
// ====================================================================
ExecutionResult JoinExecutor::Execute(const QueryContext& context) {
  if (!plan_ || !catalog_) {
    return ExecutionResult::Error(Status::ExecutionError("Invalid plan or catalog"));
  }

  if (!plan_->GetChildren().empty()) {
    Debug("JoinExecutor 3+ table path entered: base_tables=(%s,%s) extra_children=%zu query=%s",
            plan_->GetTable1().c_str(),
            plan_->GetTable2().c_str(),
            plan_->GetChildren().size(),
            context.getQueryStr().c_str());
    if (plan_->GetJoinType() != planner::JoinType::INNER) {
      return ExecutionResult::Error(Status::ExecutionError(
          "3+ table join currently supports INNER JOIN only"));
    }

    const auto& join_keys = plan_->GetJoinKeys();
    std::vector<catalog::TableEntry*> ordered_entries;
    std::vector<const planner::AbstractPlan*> ordered_plans;
    ordered_entries.reserve(2 + plan_->GetChildren().size());
    ordered_plans.reserve(2 + plan_->GetChildren().size());

    auto* left_entry = catalog_->GetTable(plan_->GetTable1());
    auto* right_entry = catalog_->GetTable(plan_->GetTable2());
    if (!left_entry) return ExecutionResult::Error(Status::TableNotFound(plan_->GetTable1()));
    if (!right_entry) return ExecutionResult::Error(Status::TableNotFound(plan_->GetTable2()));

    ordered_entries.push_back(left_entry);
    ordered_entries.push_back(right_entry);
    ordered_plans.push_back(plan_->HasLeftChildPlan() ? plan_->GetLeftChildPlan() : nullptr);
    ordered_plans.push_back(plan_->HasRightChildPlan() ? plan_->GetRightChildPlan() : nullptr);

    for (const auto& child : plan_->GetChildren()) {
      std::string table_name;
      Status st = GetScanChildTableName(child.get(), table_name);
      if (!st.IsOK()) return ExecutionResult::Error(st);

      auto* entry = catalog_->GetTable(table_name);
      if (!entry) return ExecutionResult::Error(Status::TableNotFound(table_name));

      ordered_entries.push_back(entry);
      ordered_plans.push_back(child.get());
    }

    bool include_purged = context.IsUndoDelete();
    const auto& version_id = context.GetVersionId();
    std::vector<MultiwayJoinState> states(1);

    for (size_t table_idx = 0; table_idx < ordered_entries.size(); ++table_idx) {
      auto* entry = ordered_entries[table_idx];
      const auto* child_plan = ordered_plans[table_idx];
      if (!entry || !entry->GetSchema()) {
        return ExecutionResult::Error(Status::ExecutionError("Invalid table entry in multi-table join"));
      }

      std::vector<MultiwayJoinState> next_states;
      for (const auto& state : states) {
        auto runtime_bindings = BuildRuntimeBindingsForTable(entry, join_keys, state.bound_values);
        for (const auto& [col, val] : runtime_bindings) {
          Debug("Runtime binding for table %s: %s = %s", entry->GetName().c_str(), col.c_str(), val.ToString().c_str());
        }
        std::unique_ptr<planner::AbstractPlan> augmented_plan;
        try {
          augmented_plan = BuildAugmentedScanPlan(
              catalog_, child_plan, entry, runtime_bindings, nullptr, 256);
        } catch (const Exception& e) {
          return ExecutionResult::Error(Status::ExecutionError(e.what()));
        }
        if (!augmented_plan) {
          return ExecutionResult::Error(Status::ExecutionError(
              "Failed to augment child scan plan in multi-table join"));
        }
        auto child_exec = CreateChildExecutor(augmented_plan.get());
        if (!child_exec) {
          return ExecutionResult::Error(Status::ExecutionError(
              "Failed to create child executor for augmented scan"));
        }


        auto child_result = child_exec->Execute(context);
        if (!child_result.IsSuccess()) return child_result;

        std::vector<JoinRowData> scanned_rows;
        ScanResultMaterializer::Materialize(child_result, entry, scanned_rows);
        if (scanned_rows.empty()) continue;

        if (state.rows.empty()) {
          for (const auto& row : scanned_rows) {
            MultiwayJoinState next_state = state;
            next_state.rows.push_back(row);
            AddAllColumnBindings(entry, row, next_state.bound_values);
            next_states.push_back(std::move(next_state));
          }
          continue;
        }

        std::vector<const JoinRowData*> selected(ordered_entries.size(), nullptr);
        for (size_t i = 0; i < state.rows.size() && i < selected.size(); ++i) {
          selected[i] = &state.rows[i];
        }

        for (const auto& row : scanned_rows) {
          if (!StateMatchesJoinKeys(ordered_entries, selected, table_idx, row, join_keys)) {
            continue;
          }
          MultiwayJoinState next_state = state;
          next_state.rows.push_back(row);
          AddAllColumnBindings(entry, row, next_state.bound_values);
          next_states.push_back(std::move(next_state));
        }
      }

      states = std::move(next_states);
      if (states.empty()) {
        std::vector<std::pair<std::string, const catalog::TableSchema*>> tables;
        tables.reserve(ordered_entries.size());
        for (auto* table_entry : ordered_entries) {
          tables.push_back(std::make_pair(table_entry->GetName(), table_entry->GetSchema()));
        }
        return BuildEmptyJoinResult(tables, plan_, version_id, include_purged);
      }
    }

    std::vector<JoinTuple> join_tuples;
    std::vector<const JoinRowData*> selected(ordered_entries.size(), nullptr);
    for (const auto& state : states) {
      if (state.rows.size() != ordered_entries.size()) continue;
      for (size_t i = 0; i < state.rows.size(); ++i) {
        selected[i] = &state.rows[i];
      }
      if (!EvaluateNWayPredicate(plan_->GetPredicate(), ordered_entries, selected)) continue;

      std::vector<std::string> keys;
      std::vector<std::shared_ptr<const storage::Row>> rows;
      keys.reserve(state.rows.size());
      rows.reserve(state.rows.size());
      for (const auto& row : state.rows) {
        keys.push_back(row.primary_key);
        rows.push_back(row.row_holder);
      }
      join_tuples.emplace_back(std::move(keys), std::move(rows));
    }

    std::vector<std::string> column_names;
    std::vector<std::string> unqual_column_names;
    BuildJoinOutputColumns(plan_, ordered_entries, column_names, unqual_column_names);

    auto join_metadata = std::make_shared<JoinMetadata>();
    join_metadata->include_purged = include_purged;
    for (auto* table_entry : ordered_entries) {
      join_metadata->AddTable(table_entry->GetTable(), table_entry->GetSchema(), table_entry->GetName());
    }

    auto result = ExecutionResult::SelectSuccessFromJoin(
        std::move(join_tuples),
        std::move(join_metadata),
        std::move(column_names),
        std::move(unqual_column_names),
        version_id,
        include_purged);
    return result;
  }

  const std::string& table_name_1 = plan_->GetTable1();
  const std::string& table_name_2 = plan_->GetTable2();

  auto* table_entry_1 = catalog_->GetTable(table_name_1);
  auto* table_entry_2 = catalog_->GetTable(table_name_2);
  auto get_child_table_name = [](const planner::AbstractPlan *p) -> std::string {
    if (!p) return "";
    if (p->GetType() == planner::PlanType::SeqScan) {
      return static_cast<const planner::SeqScanPlan *>(p)->GetTableName();
    }
    if (p->GetType() == planner::PlanType::IndexScan) {
      return static_cast<const planner::IndexScanPlan *>(p)->GetTableName();
    }
    return "";
  };

  if (!table_entry_1 && plan_->HasLeftChildPlan()) {
    std::string physical_left = get_child_table_name(plan_->GetLeftChildPlan());
    if (!physical_left.empty()) {
      table_entry_1 = catalog_->GetTable(physical_left);
    }
  }
  if (!table_entry_2 && plan_->HasRightChildPlan()) {
    std::string physical_right = get_child_table_name(plan_->GetRightChildPlan());
    if (!physical_right.empty()) {
      table_entry_2 = catalog_->GetTable(physical_right);
    }
  }

  if (!table_entry_1) return ExecutionResult::Error(Status::TableNotFound(table_name_1));
  if (!table_entry_2) return ExecutionResult::Error(Status::TableNotFound(table_name_2));

  const auto* schema_1 = table_entry_1->GetSchema();
  const auto* schema_2 = table_entry_2->GetSchema();
  storage::Table* table_1 = table_entry_1->GetTable();
  storage::Table* table_2 = table_entry_2->GetTable();

  auto join_metadata = std::make_shared<JoinMetadata>();
  bool include_purged = context.IsUndoDelete();
  join_metadata->include_purged = include_purged;
  join_metadata->AddTable(table_1, schema_1, table_name_1);
  join_metadata->AddTable(table_2, schema_2, table_name_2);

  const auto& version_id = context.GetVersionId();
  planner::JoinType join_type = plan_->GetJoinType();
  const auto& join_keys = plan_->GetJoinKeys();

  // ------------------------------------------------------------------
  // Step 1: Collect rows — execute child plans then materialise, or
  //         fall back to direct table walk with inline filter.
  // ------------------------------------------------------------------
  std::vector<JoinRowData> left_rows, right_rows;

  auto scan_left_plain = [&]() {
    if (plan_->HasLeftChildPlan()) {
      auto child_exec = CreateChildExecutor(plan_->GetLeftChildPlan());
      if (child_exec) {
        Debug("Executing left child");
        auto result = child_exec->Execute(context);
        if (result.IsSuccess()) {
          ScanResultMaterializer::Materialize(result, table_entry_1, left_rows);
        } else {
          Panic("Left child execution failed with error %s", result.status.ToString().c_str());
        }
      }
    } else {
      Panic("Left child plan for join is nullptr");
      ScanResultMaterializer::MaterializeFromTable(
          table_1, schema_1, version_id, include_purged,
          plan_->GetLeftFilterPredicate(), left_rows);
    }
  };

  auto scan_right_plain = [&]() {
    if (plan_->HasRightChildPlan()) {
      auto child_exec = CreateChildExecutor(plan_->GetRightChildPlan());
      if (child_exec) {
        Debug("Executing right child plan");
        auto result = child_exec->Execute(context);
        if (result.IsSuccess()) {
          ScanResultMaterializer::Materialize(result, table_entry_2, right_rows);
        } else {
          Panic("Right child execution failed with error %s", result.status.ToString().c_str());
        }
      }
    } else {
      Panic("Right child plan for join is nullptr");
      ScanResultMaterializer::MaterializeFromTable(
          table_2, schema_2, version_id, include_purged,
          plan_->GetRightFilterPredicate(), right_rows);
    }
  };

  uint64_t left_probe_nlj_threshold = 256;
  if (plan_->HasLeftChildPlan() &&
      plan_->GetLeftChildPlan()->GetType() == planner::PlanType::IndexScan) {
    auto* lp = static_cast<const planner::IndexScanPlan*>(plan_->GetLeftChildPlan());
    left_probe_nlj_threshold = lp->GetLeftProbeNljThreshold();
  }
  if (plan_->HasRightChildPlan() &&
      plan_->GetRightChildPlan()->GetType() == planner::PlanType::IndexScan) {
    auto* rp = static_cast<const planner::IndexScanPlan*>(plan_->GetRightChildPlan());
    left_probe_nlj_threshold = rp->GetLeftProbeNljThreshold();
  }

  int left_score = SideScanScore(plan_->HasLeftChildPlan() ? plan_->GetLeftChildPlan() : nullptr,
                                 plan_->GetLeftFilterPredicate());
  int right_score = SideScanScore(plan_->HasRightChildPlan() ? plan_->GetRightChildPlan() : nullptr,
                                  plan_->GetRightFilterPredicate());
  bool scan_left_first = (left_score >= right_score);
  Debug("Join scan-order heuristic: left_score=%d right_score=%d -> first=%s",
          left_score, right_score, scan_left_first ? "left" : "right");

  bool used_small_left_point_probe = false;
  if (scan_left_first) {
    scan_left_plain();
    if (left_rows.empty() && CanSkipOtherSideWhenFirstScanEmpty(join_type, true)) {
      Debug("Join early return: left scan empty and join type allows skipping right scan for query %s", context.getQueryStr().c_str());
      return BuildEmptyJoinResult(
          {{table_name_1, schema_1}, {table_name_2, schema_2}},
          plan_,
          version_id, context.IsUndoDelete());
    }
    if (join_type == planner::JoinType::INNER && !join_keys.empty() &&
        left_rows.size() > 0 && left_rows.size() <= left_probe_nlj_threshold) {
      used_small_left_point_probe = ProbeInnerByOuterRows(
          context,
          left_rows, true,
          schema_1, schema_2,
          table_entry_1, table_entry_2,
          plan_->GetRightFilterPredicate(),
          join_keys, version_id, include_purged,
          right_rows);
    }
  } else {
    scan_right_plain();
    if (right_rows.empty() && CanSkipOtherSideWhenFirstScanEmpty(join_type, false)) {
      Debug("Join early return: right scan empty and join type allows skipping left scan for query %s", context.getQueryStr().c_str());
      return BuildEmptyJoinResult(
          {{table_name_1, schema_1}, {table_name_2, schema_2}},
          plan_,
          version_id, context.IsUndoDelete());
    }
    if (join_type == planner::JoinType::INNER && !join_keys.empty() &&
        right_rows.size() > 0 && right_rows.size() <= left_probe_nlj_threshold) {
      used_small_left_point_probe = ProbeInnerByOuterRows(
          context,
          right_rows, false,
          schema_1, schema_2,
          table_entry_1, table_entry_2,
          plan_->GetLeftFilterPredicate(),
          join_keys, version_id, include_purged,
          left_rows);
    }
  }

  if (!used_small_left_point_probe && scan_left_first && plan_->HasRightChildPlan()) {
    const planner::AbstractPlan* right_child_plan = plan_->GetRightChildPlan();
    std::unique_ptr<planner::AbstractPlan> runtime_right_plan;

    if (join_type == planner::JoinType::INNER && !join_keys.empty() && !left_rows.empty()) {
      auto runtime_range = BuildRuntimeRangePredicate(left_rows, schema_1, join_keys);
      if (runtime_range) {
        if (right_child_plan->GetType() == planner::PlanType::IndexScan) {
          auto* p = static_cast<const planner::IndexScanPlan*>(right_child_plan);
          auto combined = AndPredicate(
              p->GetPredicate() ? p->GetPredicate()->Clone() : nullptr,
              std::move(runtime_range));
          runtime_right_plan = std::make_unique<planner::IndexScanPlan>(
              p->GetTableName(),
              p->GetIndexName(),
              p->GetProjectionColumns(),
              std::move(combined),
              std::vector<std::unique_ptr<planner::AbstractPlan>>{},
              p->IsSelectAll());
          right_child_plan = runtime_right_plan.get();
          Debug("Join runtime pushdown applied to right IndexScan child.");
        } else if (right_child_plan->GetType() == planner::PlanType::SeqScan) {
          auto* p = static_cast<const planner::SeqScanPlan*>(right_child_plan);
          auto combined = AndPredicate(
              p->GetPredicateExpression() ? p->GetPredicateExpression()->Clone() : nullptr,
              std::move(runtime_range));
          std::string pk_index_name = p->GetTableName() + "_pk";
          if (table_entry_2->GetIndex(pk_index_name) != nullptr) {
            runtime_right_plan = std::make_unique<planner::IndexScanPlan>(
                p->GetTableName(),
                pk_index_name,
                p->GetProjectionColumns(),
                std::move(combined),
                std::vector<std::unique_ptr<planner::AbstractPlan>>{},
                p->IsSelectAll());
            right_child_plan = runtime_right_plan.get();
            Debug("Join runtime pushdown converted right SeqScan -> IndexScan on %s.",
                    pk_index_name.c_str());
          } else {
            runtime_right_plan = std::make_unique<planner::SeqScanPlan>(
                p->GetTableName(),
                std::move(combined),
                p->GetProjectionColumns(),
                std::vector<std::unique_ptr<planner::AbstractPlan>>{});
            right_child_plan = runtime_right_plan.get();
            Debug("Join runtime pushdown applied to right SeqScan child.");
          }
        }
      }
    }

    auto child_exec = CreateChildExecutor(right_child_plan);
    if (child_exec) {
      Debug("Executing right child plan");
      auto result = child_exec->Execute(context);
      if (result.IsSuccess()) {
        ScanResultMaterializer::Materialize(result, table_entry_2, right_rows);
      } else {
        Panic("Right child execution failed with error %s", result.status.ToString().c_str());
      }
    }
  } else if (!used_small_left_point_probe && scan_left_first) {
    scan_right_plain();
  }

  if (!used_small_left_point_probe && !scan_left_first) {
    scan_left_plain();
  }
  Debug("Warning: rows size is %lu %lu for query %s", left_rows.size(), right_rows.size(), context.getQueryStr().c_str());

  if(left_rows.size() == 0 || right_rows.size() == 0) {
    // should return empty result right away... unless it's a sharded join with data movement
    Debug("Empty join result for query %s", context.getQueryStr().c_str());
    return BuildEmptyJoinResult(
        {{table_name_1, schema_1}, {table_name_2, schema_2}},
      plan_,
        version_id, context.IsUndoDelete());
  }

  // ------------------------------------------------------------------
  // Step 2: Determine join predicate components
  // ------------------------------------------------------------------
  const planner::PredicateExpression* residual = plan_->GetResidualPredicate();

  const planner::PredicateExpression* full_predicate = plan_->GetPredicate();
  const planner::PredicateExpression* where_predicate = plan_->GetWherePredicate();
  const planner::PredicateExpression* nl_predicate =
      full_predicate ? full_predicate : where_predicate;

  // ------------------------------------------------------------------
  // Step 3: Choose algorithm and execute
  // ------------------------------------------------------------------
    planner::JoinAlgorithm algo = used_small_left_point_probe
      ? planner::JoinAlgorithm::NESTED_LOOP
      : ChooseAlgorithm(left_rows, right_rows, join_type, join_keys, plan_->GetAlgorithm());

  std::vector<JoinTuple> join_tuples;

  bool decomposed = (plan_->HasLeftChildPlan() || plan_->HasRightChildPlan() ||
                     plan_->GetLeftFilterPredicate() || plan_->GetRightFilterPredicate() ||
                     !join_keys.empty() || residual);

  if (algo == planner::JoinAlgorithm::HASH) {
    bool ok = HashJoinExecutor::Execute(
        left_rows, right_rows, schema_1, schema_2,
        table_name_1, table_name_2, join_keys, residual, join_tuples);
    if (!ok) algo = planner::JoinAlgorithm::NESTED_LOOP;
  }

  if (algo == planner::JoinAlgorithm::MERGE) {
    // Sort both sides on the first join key before merge
    if (!join_keys.empty()) {
      int lk = schema_1->GetColumnIndex(join_keys[0].left_column);
      int rk = schema_2->GetColumnIndex(join_keys[0].right_column);
      if (lk >= 0 && rk >= 0) {
        std::sort(left_rows.begin(), left_rows.end(),
                  [lk](const JoinRowData& a, const JoinRowData& b) {
                    return a.row_ptr->GetValue(lk).CompareLessThan(
                               b.row_ptr->GetValue(lk)) == CmpBool::CmpTrue;
                  });
        std::sort(right_rows.begin(), right_rows.end(),
                  [rk](const JoinRowData& a, const JoinRowData& b) {
                    return a.row_ptr->GetValue(rk).CompareLessThan(
                               b.row_ptr->GetValue(rk)) == CmpBool::CmpTrue;
                  });
      }
    }
    bool ok = MergeJoinExecutor::Execute(
        left_rows, right_rows, schema_1, schema_2,
        table_name_1, table_name_2, join_keys, residual, join_tuples);
    if (!ok) algo = planner::JoinAlgorithm::NESTED_LOOP;
  }

  if (algo == planner::JoinAlgorithm::NESTED_LOOP) {
    const planner::PredicateExpression* pred_for_nl =
        decomposed ? (nl_predicate ? nl_predicate : where_predicate) : nl_predicate;

    NestedLoopJoinExecutor::Execute(
        left_rows, right_rows, join_type, schema_1, schema_2,
        table_name_1, table_name_2, pred_for_nl, join_tuples);
  }

  Debug("join tuple size for query %s is %lu", context.getQueryStr().c_str(), join_tuples.size());

  // ------------------------------------------------------------------
  // Step 4: WHERE post-filter pass.
  // For INNER joins in decomposed mode, WHERE may already be folded into the
  // join predicate. For OUTER joins, WHERE must be applied after null-extension
  // semantics, even when ON decomposition/pushdown was used.
  // ------------------------------------------------------------------
  bool apply_post_where = where_predicate && (!decomposed || join_type != planner::JoinType::INNER);
  if (apply_post_where) {
    Debug("Applying deprecated code where predicate for where predicate %s", where_predicate->ToString().c_str());
    std::vector<JoinTuple> filtered;
    for (const auto& tuple : join_tuples) {
      Debug("Running join executor legacy");
      std::shared_ptr<const storage::Row> lr;
      std::shared_ptr<const storage::Row> rr;
      if (tuple.rows.size() > 0 && tuple.rows[0])
        lr = tuple.rows[0];
      else if (tuple.primary_keys.size() >= 1 && !tuple.primary_keys[0].empty())
        lr = table_1->LookupByKey(tuple.primary_keys[0], version_id, include_purged);
        
      if (tuple.rows.size() > 1 && tuple.rows[1])
        rr = tuple.rows[1];
      else if (tuple.primary_keys.size() >= 2 && !tuple.primary_keys[1].empty())
        rr = table_2->LookupByKey(tuple.primary_keys[1], version_id, include_purged);
      if ((lr || rr) &&
          JoinPredicateUtil::Evaluate(lr.get(), rr.get(), schema_1, schema_2,
                                      table_name_1, table_name_2, where_predicate)) {
        filtered.push_back(tuple);
      }
    }
    join_tuples = std::move(filtered);
  }

  // ------------------------------------------------------------------
  // Step 5: Build column names and return
  // ------------------------------------------------------------------
  std::vector<std::string> column_names;
  std::vector<std::string> unqual_column_names;
  BuildJoinOutputColumns(plan_, {table_entry_1, table_entry_2},
                         column_names, unqual_column_names);

  auto result = ExecutionResult::SelectSuccessFromJoin(
      std::move(join_tuples),
      std::move(join_metadata),
      std::move(column_names),
      std::move(unqual_column_names),
      version_id,
      context.IsUndoDelete());

  // Populate snapshot source rows from the join result — only rows
  // that actually survive the join predicate get tracked.
  if (context.CollectSnapshotSources()) {
    // Deduplicate: a PK may appear in many join tuples but we only
    // need to walk its version chain once.
    std::unordered_set<std::string> seen;
    for (const auto& tuple : result.join_tuples) {
      if (tuple.primary_keys.size() >= 1 && !tuple.primary_keys[0].empty()) {
        std::string k = "0:" + tuple.primary_keys[0];
        if (seen.insert(k).second) {
          result.snapshot_source_rows.push_back({table_1, tuple.primary_keys[0]});
        }
      }
      if (tuple.primary_keys.size() >= 2 && !tuple.primary_keys[1].empty()) {
        std::string k = "1:" + tuple.primary_keys[1];
        if (seen.insert(k).second) {
          result.snapshot_source_rows.push_back({table_2, tuple.primary_keys[1]});
        }
      }
    }
  }
  return result;
}

// ====================================================================
// CreateChildExecutor
// ====================================================================
std::unique_ptr<AbstractExecutor> JoinExecutor::CreateChildExecutor(
    const planner::AbstractPlan* child_plan) {
  if (!child_plan) return nullptr;
  switch (child_plan->GetType()) {
    case planner::PlanType::SeqScan: {
      const auto* p = static_cast<const planner::SeqScanPlan*>(child_plan);
      if(p && p->GetPredicateExpression()) {
        Debug("Predicate expression for seqscan is %s", p->GetPredicateExpression()->ToString().c_str());
      }
      return std::make_unique<SeqScanExecutor>(p, catalog_);
    }
    case planner::PlanType::IndexScan: {
      const auto* p = static_cast<const planner::IndexScanPlan*>(child_plan);
      if(p && p->GetPredicate()) {
        Debug("Predicate expression for index is %s", p->GetPredicate()->ToString().c_str());
      }
      return std::make_unique<IndexScanExecutor>(p, catalog_);
    }
    case planner::PlanType::Join: {
      const auto* p = static_cast<const planner::JoinPlan*>(child_plan);
      return std::make_unique<JoinExecutor>(p, catalog_);
    }
    default:
      Warning("Unsupported child plan type in JOIN");
      return nullptr;
  }
}

}  // namespace executor
}  // namespace sharddb
