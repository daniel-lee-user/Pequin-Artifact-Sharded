#include "index_scan_executor.h"
#include "seq_scan_executor.h"
#include "join_executor.h"
#include "predicate_evaluator.h"
#include "../type/value_factory.h"
#include "../planner/predicate_expression.h"
#include "../../../common/table_kv_encoder.h"
#include <cctype>
#include <iostream>
#include <unordered_set>

namespace sharddb {
namespace executor {

namespace {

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

std::string BytesToHex(const std::string& data) {
  static const char* kHex = "0123456789abcdef";
  std::string out;
  out.reserve(data.size() * 2);
  for (unsigned char b : data) {
    out.push_back(kHex[(b >> 4) & 0x0F]);
    out.push_back(kHex[b & 0x0F]);
  }
  return out;
}

}  // namespace

// Helper structure to store extracted key bounds
struct IndexKeyBounds {
  std::vector<type::Value> lower_bound;
  std::vector<type::Value> upper_bound;
  std::vector<type::Value> prefix;       // For partial composite key matches
  bool is_point_lookup = false;  // true if lower == upper for all keys
  bool has_bounds = false;        // true if we extracted meaningful bounds
  bool is_partial_key = false;    // true if we have a prefix match (some but not all keys)
  bool use_range_scan = false;    // true if range scan should be used (including prefix+range)
  size_t first_range_pos = SIZE_MAX;  // first indexed column with non-equality bound
  size_t num_exact_matches = 0;   // Number of leading columns with exact matches
  std::unordered_set<std::string> matched_columns;  // Column names fully consumed by the index
};

// Extract index key bounds from predicate for the indexed columns
// Returns bounds that can be used for index range scan
IndexKeyBounds ExtractIndexKeyBounds(
    const planner::PredicateExpression* predicate,
    const std::vector<uint32_t>& indexed_columns,
    const catalog::TableSchema* schema) {
  
  IndexKeyBounds bounds;
  
  if (!predicate || indexed_columns.empty()) {
    return bounds;
  }
  
  // Initialize bounds with min/max for all indexed columns
  for (uint32_t col_idx : indexed_columns) {
    const auto& col = schema->GetColumns()[col_idx];
    bounds.lower_bound.push_back(type::ValueFactory::GetMinValueByType(col.type));
    bounds.upper_bound.push_back(type::ValueFactory::GetMaxValueByType(col.type));
  }
  
  // Track which columns have specific bounds
  std::vector<bool> has_lower(indexed_columns.size(), false);
  std::vector<bool> has_upper(indexed_columns.size(), false);
  std::vector<bool> has_exact(indexed_columns.size(), false);
  
  // Helper to extract constraints from a single comparison
  auto extract_from_comparison = [&](const planner::ComparisonExpression* comp_expr) {
    const std::string col_name = NormalizeColumnName(comp_expr->GetColumnName());
    const type::Value& value = comp_expr->GetValue();
    
    // Find if this column is in the index
    for (size_t i = 0; i < indexed_columns.size(); ++i) {
      uint32_t col_idx = indexed_columns[i];
      const auto& col = schema->GetColumns()[col_idx];
      
      if (NormalizeColumnName(col.name) == col_name) {
        // Found matching indexed column
        switch (comp_expr->GetType()) {
          case planner::PredicateExprType::COMPARE_EQUAL:
            bounds.lower_bound[i] = value.Copy();
            bounds.upper_bound[i] = value.Copy();
            has_exact[i] = true;
            has_lower[i] = true;
            has_upper[i] = true;
            break;
            
          case planner::PredicateExprType::COMPARE_GREATER_THAN:
            // col > value means lower_bound = value + epsilon
            // For simplicity, use value as lower bound (inclusive scan will filter)
            if (!has_lower[i]) {
              bounds.lower_bound[i] = value.Copy();
              has_lower[i] = true;
            } else {
              // Keep the more restrictive bound
              if (value.CompareGreaterThan(bounds.lower_bound[i]) == CmpBool::CmpTrue) {
                bounds.lower_bound[i] = value.Copy();
              }
            }
            break;
            
          case planner::PredicateExprType::COMPARE_GREATER_THAN_OR_EQUAL:
            if (!has_lower[i]) {
              bounds.lower_bound[i] = value.Copy();
              has_lower[i] = true;
            } else {
              if (value.CompareGreaterThan(bounds.lower_bound[i]) == CmpBool::CmpTrue) {
                bounds.lower_bound[i] = value.Copy();
              }
            }
            break;
            
          case planner::PredicateExprType::COMPARE_LESS_THAN:
            // col < value means upper_bound = value - epsilon
            // For simplicity, use value as upper bound (inclusive scan will filter)
            if (!has_upper[i]) {
              bounds.upper_bound[i] = value.Copy();
              has_upper[i] = true;
            } else {
              // Keep the more restrictive bound
              if (value.CompareLessThan(bounds.upper_bound[i]) == CmpBool::CmpTrue) {
                bounds.upper_bound[i] = value.Copy();
              }
            }
            break;
            
          case planner::PredicateExprType::COMPARE_LESS_THAN_OR_EQUAL:
            if (!has_upper[i]) {
              bounds.upper_bound[i] = value.Copy();
              has_upper[i] = true;
            } else {
              if (value.CompareLessThan(bounds.upper_bound[i]) == CmpBool::CmpTrue) {
                bounds.upper_bound[i] = value.Copy();
              }
            }
            break;
            
          default:
            // Other comparison types not useful for index bounds
            break;
        }
        break;  // Found the column, no need to continue
      }
    }
  };
  
  // Traverse predicate tree and extract bounds
  std::function<void(const planner::PredicateExpression*)> traverse = 
      [&](const planner::PredicateExpression* expr) {
    if (!expr) return;
    
    switch (expr->GetType()) {
      case planner::PredicateExprType::COMPARE_EQUAL:
      case planner::PredicateExprType::COMPARE_GREATER_THAN:
      case planner::PredicateExprType::COMPARE_GREATER_THAN_OR_EQUAL:
      case planner::PredicateExprType::COMPARE_LESS_THAN:
      case planner::PredicateExprType::COMPARE_LESS_THAN_OR_EQUAL: {
        const auto* comp_expr = static_cast<const planner::ComparisonExpression*>(expr);
        extract_from_comparison(comp_expr);
        break;
      }
      
      case planner::PredicateExprType::LOGICAL_AND: {
        // For AND, we can combine bounds from both sides
        const auto* logical_expr = static_cast<const planner::BinaryLogicalExpression*>(expr);
        traverse(logical_expr->GetLeft());
        traverse(logical_expr->GetRight());
        break;
      }
      
      case planner::PredicateExprType::LOGICAL_OR:
      case planner::PredicateExprType::LOGICAL_NOT:
        // For OR and NOT, we can't safely narrow bounds
        // Would need disjunctive index scans (future optimization)
        break;
        
      default:
        break;
    }
  };
  
  traverse(predicate);
  
  // Check if we have meaningful bounds
  bounds.has_bounds = false;
  for (size_t i = 0; i < indexed_columns.size(); ++i) {
    if (has_lower[i] || has_upper[i]) {
      bounds.has_bounds = true;
      break;
    }
  }
  
  // Check if this is a point lookup (all keys are exact matches)
  if (bounds.has_bounds) {
    bounds.is_point_lookup = true;
    for (size_t i = 0; i < indexed_columns.size(); ++i) {
      if (!has_exact[i]) {
        bounds.is_point_lookup = false;
        break;
      }
    }
  }

  // Record which columns are fully consumed by the index (exact equality).
  // These can be stripped from the residual predicate passed to CollectRows.
  for (size_t i = 0; i < indexed_columns.size(); ++i) {
    if (has_exact[i]) {
      uint32_t col_idx = indexed_columns[i];
      bounds.matched_columns.insert(schema->GetColumns()[col_idx].name);
    }
  }
  
  // Check for partial composite key scenario - leading columns have exact matches
  // but not all columns are specified.
  if (bounds.has_bounds && !bounds.is_point_lookup) {
    // Count consecutive exact matches from the beginning
    size_t consecutive_exact = 0;
    for (size_t i = 0; i < indexed_columns.size(); ++i) {
      if (has_exact[i]) {
        consecutive_exact = i + 1;
      } else {
        break;  // Stop at first non-exact column
      }
    }
    
    if (consecutive_exact > 0 && consecutive_exact < indexed_columns.size()) {
      // We have a partial key match - build prefix from exact matches.
      bounds.is_partial_key = true;
      bounds.num_exact_matches = consecutive_exact;
      bounds.prefix.reserve(consecutive_exact);
      for (size_t i = 0; i < consecutive_exact; ++i) {
        bounds.prefix.push_back(bounds.lower_bound[i].Copy());
      }

      // If the first non-exact column has any bound, this is a true
      // prefix+range case and should use ordered RangeScan, not PrefixScan.
      size_t next = consecutive_exact;
      if (next < indexed_columns.size() && (has_lower[next] || has_upper[next])) {
        bounds.use_range_scan = true;
        bounds.first_range_pos = next;
      }
    }

    // If there was no exact-prefix case above, but bounds exist anywhere,
    // we still use RangeScan.
    if (!bounds.use_range_scan) {
      for (size_t i = 0; i < indexed_columns.size(); ++i) {
        if (!has_exact[i] && (has_lower[i] || has_upper[i])) {
          bounds.use_range_scan = true;
          bounds.first_range_pos = i;
          break;
        }
      }
    }
  }
  
  return bounds;
}

// ---------------------------------------------------------------------------
// StripMatchedColumns — remove index-consumed predicates from the tree
// ---------------------------------------------------------------------------
// Given an AND-tree of predicates, remove any leaf ComparisonExpression whose
// column is in `matched_columns` AND whose comparison type is equality.
// Returns the residual predicate (may be nullptr if everything was consumed).
// The returned unique_ptr is a freshly-cloned subtree — the original is not
// modified.
// ---------------------------------------------------------------------------
static std::unique_ptr<planner::PredicateExpression> StripMatchedColumns(
    const planner::PredicateExpression* predicate,
    const std::unordered_set<std::string>& matched_columns) {

  if (!predicate || matched_columns.empty()) {
    return predicate ? predicate->Clone() : nullptr;
  }

  switch (predicate->GetType()) {
    // Leaf: equality comparison — strip if the column was consumed by the index
    case planner::PredicateExprType::COMPARE_EQUAL: {
      const auto* comp = static_cast<const planner::ComparisonExpression*>(predicate);
      if (matched_columns.count(comp->GetColumnName())) {
        return nullptr;  // consumed by index
      }
      return predicate->Clone();
    }

    // Leaf: range / other comparisons — keep (index narrows but doesn't
    // guarantee exact filtering for non-equality ops)
    case planner::PredicateExprType::COMPARE_GREATER_THAN:
    case planner::PredicateExprType::COMPARE_GREATER_THAN_OR_EQUAL:
    case planner::PredicateExprType::COMPARE_LESS_THAN:
    case planner::PredicateExprType::COMPARE_LESS_THAN_OR_EQUAL:
    case planner::PredicateExprType::COMPARE_NOT_EQUAL:
    case planner::PredicateExprType::COMPARE_IS_NULL:
    case planner::PredicateExprType::COMPARE_IS_NOT_NULL:
    case planner::PredicateExprType::COMPARE_IN:
    case planner::PredicateExprType::COMPARE_BETWEEN:
      return predicate->Clone();

    // AND: strip from both sides; if one side is fully consumed, return the other
    case planner::PredicateExprType::LOGICAL_AND: {
      const auto* logical = static_cast<const planner::BinaryLogicalExpression*>(predicate);
      auto left  = StripMatchedColumns(logical->GetLeft(), matched_columns);
      auto right = StripMatchedColumns(logical->GetRight(), matched_columns);
      if (!left && !right) return nullptr;
      if (!left)  return right;
      if (!right) return left;
      return std::make_unique<planner::BinaryLogicalExpression>(
          planner::PredicateExprType::LOGICAL_AND,
          std::move(left), std::move(right));
    }

    // OR / NOT — cannot safely strip partial branches; keep as-is
    case planner::PredicateExprType::LOGICAL_OR:
    case planner::PredicateExprType::LOGICAL_NOT:
    default:
      return predicate->Clone();
  }
}

ExecutionResult IndexScanExecutor::Execute(const QueryContext& context) {
  if (!plan_ || !catalog_) {
    return ExecutionResult::Error(Status::ExecutionError("Invalid plan or catalog"));
  }

  // Check if we have child plans (e.g., from a JOIN)
  const auto& children = plan_->GetChildren();
  if (!children.empty()) {
    // Execute child plan and filter its results
    return ExecuteWithChild(context, children[0].get());
  }

  // Normal index scan path
  const std::string& table_name = plan_->GetTableName();
  const std::string& index_name = plan_->GetIndexName();

  // Get the table
  auto* table_entry = catalog_->GetTable(table_name);
  if (!table_entry) {
    return ExecutionResult::Error(Status::TableNotFound(table_name));
  }

  const auto* schema = table_entry->GetSchema();
  auto* table = table_entry->GetTable();

  // Get the index (works for both PK and secondary indexes — the PK index
  // is auto-created as "<table>_pk" in the catalog at table creation time).
  auto* index = table_entry->GetIndex(index_name);
  if (!index) {
    return ExecutionResult::Error(Status::ExecutionError("Index '" + index_name + "' not found"));
  }
  if(!context.getQueryStr().empty()) {
    Debug("Running index scan plan on index %s for query %s", index_name.c_str(), context.getQueryStr().c_str());
  }
  // Get the version from context
  const VersionId& version_id = context.GetVersionId();

  // Prepare column projection.
  // We only build the column_names list here; the actual physical-to-projected
  // mapping is handled lazily via BuildProjectionMap()/GetProjectedValue() at
  // serialization time, since we return zero-copy row_ptr results.
  std::vector<std::shared_ptr<const storage::Row>> matching_rows;
  std::vector<std::string> column_names;
  const auto& projection_cols = plan_->GetProjectionColumns();

  if (plan_->IsSelectAll()) {
    const auto& columns = schema->GetColumns();
    column_names.reserve(columns.size());
    for (size_t i = 0; i < columns.size(); ++i) {
      column_names.push_back(columns[i].name);
    }
  } else {
    column_names.reserve(projection_cols.size());
    for (const auto& col_name : projection_cols) {
      int col_idx = schema->GetColumnIndex(col_name);
      if (col_idx < 0) {
        return ExecutionResult::Error(
            Status::SchemaMismatch("Column '" + col_name + "' does not exist in table"));
      }
      column_names.push_back(col_name);
    }
  }

  const auto* predicate = plan_->GetPredicate();
  const auto& idx_cols = index->GetIndexedColumns();
  const auto& pk_columns = table_entry->GetPrimaryKeyColumns();

  // =====================================================================
  // Point-read fast path (proto::Write mode only)
  // =====================================================================
  // When the caller passes a proto::Write (ExecPointRead), we need both
  // committed + prepared versions for a single PK key.  This is a special
  // storage-level operation (PointReadByKey) that bypasses the index.
  // =====================================================================
  if (context.GetWrite() != nullptr && predicate && !pk_columns.empty() && idx_cols == pk_columns) {
    auto pk_values = PredicateEvaluator::ExtractPrimaryKeyEquality(
        predicate, pk_columns, schema);
    if (pk_values.has_value()) {
      std::vector<type::Value> key_values;
      key_values.reserve(pk_columns.size());
      for (uint32_t pk_col_idx : pk_columns) {
        auto it = pk_values.value().find(pk_col_idx);
        if (it != pk_values.value().end()) {
          key_values.push_back(it->second);
        }
      }

      std::string key = storage::SerializeKey(key_values, schema, pk_columns);
            std::string key_hex = BytesToHex(key);
            Debug("PointRead direct hash lookup, key_hex=%s key_len=%zu",
              key_hex.c_str(), key.size());

      std::vector<std::shared_ptr<const storage::Row>> point_read_rows;
      point_read_rows.reserve(2);
      table->PointReadByKey(key, version_id, point_read_rows);
      assert(point_read_rows.size() <= 2);
      if(point_read_rows.size() == 0) {
        Debug("No read result found for key %s", key_hex.c_str());
      }
      return ExecutionResult::SelectSuccessFromRows(
          std::move(point_read_rows), std::move(column_names), schema);
    }
    // Fall through — if PK extraction failed (partial match etc.), use
    // the regular index-scan path below.
  }

  // =====================================================================
  // Unified index scan: uses OrderedMapIndex for ALL lookups (PK and
  // secondary) via Lookup / PrefixScan / RangeScan.
  // =====================================================================
  Debug("Extracting index key bounds for %s", index_name.c_str());

  IndexKeyBounds bounds = ExtractIndexKeyBounds(predicate, idx_cols, schema);
    Debug("Index bounds summary: has_bounds=%d point=%d partial=%d prefix_eq=%zu use_range=%d first_range_pos=%zu",
      bounds.has_bounds, bounds.is_point_lookup, bounds.is_partial_key,
      bounds.num_exact_matches, bounds.use_range_scan, bounds.first_range_pos);

  // Build the residual predicate by removing conditions the index already
  // enforced.  If every predicate term was consumed, residual is nullptr
  // (meaning all candidate rows from the index satisfy the WHERE clause).
  auto residual_predicate = StripMatchedColumns(predicate, bounds.matched_columns);
  if (residual_predicate) {
    Debug("Residual predicate after index: %s", residual_predicate->ToString().c_str());
  } else {
    Debug("No residual predicate — index fully covers the WHERE clause");
  }

  std::vector<index::IndexEntry> index_entries;
  if (bounds.has_bounds) {
    if (bounds.is_point_lookup) {
      Debug("Index point lookup on %s", index_name.c_str());
      index_entries = index->Lookup(bounds.lower_bound, version_id);
    } else if (bounds.is_partial_key && !bounds.use_range_scan) {
      Debug("Index prefix scan on %s (%zu leading cols)", index_name.c_str(), bounds.num_exact_matches);
      index_entries = index->PrefixScan(bounds.prefix, version_id);
    } else {
      Debug("Index range scan on %s (prefix_eq=%zu first_range_pos=%zu)",
            index_name.c_str(), bounds.num_exact_matches, bounds.first_range_pos);
      index_entries = index->RangeScan(bounds.lower_bound, bounds.upper_bound, version_id);
    }
  } else {
    // No useful bounds — full index scan with min/max range
    Debug("Full index scan (no bounds) on %s", index_name.c_str());
    std::vector<type::Value> lower_bound, upper_bound;
    lower_bound.reserve(idx_cols.size());
    upper_bound.reserve(idx_cols.size());
    for (uint32_t col_idx : idx_cols) {
      const auto& col = schema->GetColumns()[col_idx];
      lower_bound.push_back(type::ValueFactory::GetMinValueByType(col.type));
      upper_bound.push_back(type::ValueFactory::GetMaxValueByType(col.type));
    }
    index_entries = index->RangeScan(lower_bound, upper_bound, version_id);
  }
  Debug("Index returned %zu raw entries for query %s", index_entries.size(), context.getQueryStr().c_str());

  // Deduplicate index entries by primary key and collect the keys
  std::vector<std::string> primary_keys;
  {
    std::unordered_set<std::string> seen;
    primary_keys.reserve(index_entries.size());
    for (const auto& entry : index_entries) {
      if (!entry.deleted && seen.insert(entry.primary_key).second) {
        primary_keys.push_back(entry.primary_key);
      }
    }
  }
  Debug("Index dedup candidate PKs: %zu", primary_keys.size());
  if(residual_predicate) {
    Debug("Index returned %zu candidate PKs, collecting rows for predicate %s", primary_keys.size(), residual_predicate->ToString().c_str());
  }
  // Dispatch to the shared version-chain walker (handles all 3 modes).
  // Pass the residual predicate so only non-index conditions are re-evaluated.
  CollectRows(context, table, schema, residual_predicate.get(), table_name,
              pk_columns, primary_keys, version_id, matching_rows);
    Debug("CollectRows selected %zu row(s) from %zu candidate PK(s)",
      matching_rows.size(), primary_keys.size());

  std::sort(matching_rows.begin(), matching_rows.end(),
    [&pk_columns](const std::shared_ptr<const storage::Row>& a, const std::shared_ptr<const storage::Row>& b) {
      for (uint32_t col : pk_columns) {
        auto val_a = a->GetValue(col);
        auto val_b = b->GetValue(col);
        if (val_a.CompareLessThan(val_b) == sharddb::CmpBool::CmpTrue) return true;
        if (val_b.CompareLessThan(val_a) == sharddb::CmpBool::CmpTrue) return false;
      }
      return false;
    });

  auto result = ExecutionResult::SelectSuccessFromRows(
      std::move(matching_rows), std::move(column_names), schema);
  if (context.CollectSnapshotSources()) {
    result.snapshot_source_rows.reserve(result.result_rows.size());
    for (const auto& rr : result.result_rows) {
      if (rr.row_ptr) {
        std::string rpk = storage::SerializeKey(*rr.row_ptr, schema, pk_columns);
        result.snapshot_source_rows.push_back({table, std::move(rpk)});
      }
    }
  }
  Debug("Returning result: size %lu", result.result_rows.size());
  if(result.result_rows.size() == 0 && predicate) {
    Debug("Index Scan: Result row size is empty with predicate %s", predicate->ToString().c_str());
  }
  return result;
}

// ---------------------------------------------------------------------------
// EncodeRowPK — encode a row's primary-key columns for the read set
// ---------------------------------------------------------------------------
std::string IndexScanExecutor::EncodeRowPK(
    const storage::Row* row,
    const std::string& table_name,
    const std::vector<uint32_t>& pk_columns) {
  std::vector<std::string> pk_strs;
  pk_strs.reserve(pk_columns.size());
  for (uint32_t col : pk_columns) {
    pk_strs.push_back(row->GetValue(col).ToString());
  }
  return EncodeTableRow(table_name, pk_strs);
}

// ---------------------------------------------------------------------------
// CollectRows — unified version-chain walker for all three context modes
// ---------------------------------------------------------------------------
// Handles FindSnapshot, MaterializedSnapshot, and Normal in a single method,
// eliminating the previous 6 duplicate code blocks (3 modes × 2 paths).
// ---------------------------------------------------------------------------
void IndexScanExecutor::CollectRows(
    const QueryContext& context,
    storage::Table* table,
    const catalog::TableSchema* schema,
    const planner::PredicateExpression* predicate,
    const std::string& table_name,
    const std::vector<uint32_t>& pk_columns,
    const std::vector<std::string>& primary_keys,
    const VersionId& version_id,
    std::vector<std::shared_ptr<const storage::Row>>& out_rows) {

  auto* query_read_set_mgr = context.GetMutableQueryReadSetMgr();
  const bool perform_find_snapshot = context.HasSnapshotMgr();
  const bool perform_read_on_snapshot = context.IsSnapshotRead();
  assert(!(perform_find_snapshot && perform_read_on_snapshot));
  Debug("CollectRows: %zu keys, predicate=%s", primary_keys.size(),
          predicate ? predicate->ToString().c_str() : "(none)");
  // ---- Mode 1: Eager + FindSnapshot (SnapshotMgr set, SnapshotRead false) ----
  // Matches Peloton eagerPlusSnapshot: read-path visibility plus snapshot
  // discovery in the same version-chain walk.
  if (perform_find_snapshot && !perform_read_on_snapshot) {
    const auto* read_prepared_pred = context.GetReadPreparedPred();
    size_t snapshot_prepared_k = context.GetSnapshotPreparedK();
    size_t selected_before = out_rows.size();

    for (const auto& key : primary_keys) {
      bool found_committed = false;
      size_t num_prepared_iters = 0;

      table->WalkKeyVersions(key, version_id, [&](std::shared_ptr<const storage::Row> row, bool /*is_first*/) -> bool {
        if (row->IsForceMaterialized()) return false;

        const Timestamp& row_time = row->GetVersionTimestamp();


        if (row->IsCommitted()) {
          found_committed = true;
          if (context.CollectSnapshotSources() && context.HasSnapshotMgr()) {
            context.AddSnapshotEvidence(table, key, row->GetTxnDigest(), row_time, true);
          }
          // Explicit tombstone suppression: if the first visible committed
          // version is a delete marker, stop and return no row for this key.
          if (row->IsDeleted()) {
            Debug("IndexScan tombstone suppression (find-snapshot committed): table=%s key=%s ts=[%lu:%lu] txn=%s",
                    table_name.c_str(), key.c_str(),
                    row_time.getTimestamp(), row_time.getID(),
                    BytesToHex(row->GetTxnDigest()).c_str());
            return true;
          }
          bool matches = !predicate ||
                         PredicateEvaluator::Evaluate(row.get(), schema, predicate);
          if (matches) {
            if (query_read_set_mgr) {
              std::string encoded = EncodeRowPK(row.get(), table_name, pk_columns);
              query_read_set_mgr->AddToReadSet(std::move(encoded), row_time);
            }
            out_rows.push_back(std::move(row));
          }
          return true;  // done with this key
        }

        // Prepared version
        if (found_committed) return true;

        const std::string& txn_digest = row->GetTxnDigest();
        bool should_add = !txn_digest.empty() &&
                          num_prepared_iters < snapshot_prepared_k &&
                          read_prepared_pred && (*read_prepared_pred)(txn_digest);
        if (should_add) {
          if (context.CollectSnapshotSources() && context.HasSnapshotMgr()) {
            context.AddSnapshotEvidence(table, key, txn_digest, row_time, false);
          }
          num_prepared_iters++;

          if (num_prepared_iters == 1) {
            // Explicit tombstone suppression: if the first visible prepared
            // version is a delete marker, stop and return no row for this key.
            if (row->IsDeleted()) {
              Debug("IndexScan tombstone suppression (find-snapshot prepared): table=%s key=%s ts=[%lu:%lu] txn=%s",
                      table_name.c_str(), key.c_str(),
                      row_time.getTimestamp(), row_time.getID(),
                      BytesToHex(row->GetTxnDigest()).c_str());
              return true;
            }
            bool matches = !predicate ||
                           PredicateEvaluator::Evaluate(row.get(), schema, predicate);
            if (matches) {
              if (query_read_set_mgr) {
                std::string encoded = EncodeRowPK(row.get(), table_name, pk_columns);
                query_read_set_mgr->AddToReadSet(std::move(encoded), row_time);
                query_read_set_mgr->AddToDepSet(txn_digest, row_time);
              }
              out_rows.push_back(std::move(row));
            }
          }
        }
        return num_prepared_iters >= snapshot_prepared_k;
      });
    }
    Debug("CollectRows[FindSnapshot]: scanned_keys=%zu selected_rows=%zu",
          primary_keys.size(), out_rows.size() - selected_before);
    return;
  }

  // ---- Mode 2: MaterializedSnapshot ----
  if (perform_read_on_snapshot) {
    const auto* snapshot_set = context.GetSnapshotSet();
    size_t selected_before = out_rows.size();

    for (const auto& key : primary_keys) {
      table->WalkKeyVersions(key, version_id, [&](std::shared_ptr<const storage::Row> row, bool /*is_first*/) -> bool {
        // Visibility: committed always; prepared/force-mat only if in snapshot set
        if (!row->IsCommitted()) {
          const std::string& txn_digest = row->GetTxnDigest();
          if (txn_digest.empty() || !snapshot_set ||
              snapshot_set->find(txn_digest) == snapshot_set->end()) {
            return false;  // not visible, continue
          }
        }

        // Explicit tombstone suppression: if the first visible version is a
        // delete marker, stop and return no row for this key.
        if (row->IsDeleted()) {
          const Timestamp& row_time = row->GetVersionTimestamp();
          Debug("IndexScan tombstone suppression (materialized snapshot): table=%s key=%s ts=[%lu:%lu] committed=%d txn=%s",
                  table_name.c_str(), key.c_str(),
                  row_time.getTimestamp(), row_time.getID(),
                  row->IsCommitted(),
                  BytesToHex(row->GetTxnDigest()).c_str());
          return true;
        }

        bool matches = !predicate ||
                       PredicateEvaluator::Evaluate(row.get(), schema, predicate);
        if (matches) {
          if (query_read_set_mgr) {
            const Timestamp& row_time = row->GetVersionTimestamp();
            std::string encoded = EncodeRowPK(row.get(), table_name, pk_columns);
            query_read_set_mgr->AddToReadSet(std::move(encoded), row_time);
            if (!row->IsCommitted() && !row->GetTxnDigest().empty()) {
              query_read_set_mgr->AddToDepSet(row->GetTxnDigest(), row_time);
            } else if(!row->IsCommitted()) {
              Panic("row is not committed & no txn digest");
            }
          }
          out_rows.push_back(std::move(row));
        }
        return true;  // done — first visible version
      });
    }
    Debug("CollectRows[MaterializedSnapshot]: scanned_keys=%zu selected_rows=%zu",
          primary_keys.size(), out_rows.size() - selected_before);
    return;
  }

  // ---- Mode 3: Normal (non-snapshot) ----
  bool include_purged = context.IsUndoDelete();
  size_t selected_before = out_rows.size();

  for (const auto& key : primary_keys) {
    auto row = table->LookupByKey(key, version_id, include_purged);
    if (!row || row->IsDeleted()) continue;

    bool matches = !predicate ||
                   PredicateEvaluator::Evaluate(row.get(), schema, predicate);
    if (!matches) continue;

    if (query_read_set_mgr) {
      const Timestamp& row_time = row->GetVersionTimestamp();
      std::string encoded = EncodeRowPK(row.get(), table_name, pk_columns);
      Debug("IndexScan ReadSet: encoded key: %s. Version: [%lu:%lu]",
            encoded.c_str(), row_time.getTimestamp(), row_time.getID());
      query_read_set_mgr->AddToReadSet(std::move(encoded), row_time);
      if (!row->IsCommitted() && !row->GetTxnDigest().empty()) {
        query_read_set_mgr->AddToDepSet(row->GetTxnDigest(), row_time);
      } else if(!row->IsCommitted()) {
        Panic("row is not committed & no txn digest");
      }
    }

    out_rows.push_back(std::move(row));
  }
  Debug("CollectRows[Normal]: scanned_keys=%zu selected_rows=%zu",
        primary_keys.size(), out_rows.size() - selected_before);
}

ExecutionResult IndexScanExecutor::ExecuteWithChild(const QueryContext& context, const planner::AbstractPlan* child_plan) {
  // Create executor for child plan
  std::unique_ptr<AbstractExecutor> child_executor;
  
  switch (child_plan->GetType()) {
    case planner::PlanType::SeqScan: {
      const auto* seq_scan_plan = static_cast<const planner::SeqScanPlan*>(child_plan);
      child_executor = std::make_unique<SeqScanExecutor>(seq_scan_plan, catalog_);
      break;
    }
    case planner::PlanType::IndexScan: {
      const auto* index_scan_plan = static_cast<const planner::IndexScanPlan*>(child_plan);
      child_executor = std::make_unique<IndexScanExecutor>(index_scan_plan, catalog_);
      break;
    }
    case planner::PlanType::Join: {
      const auto* join_plan = static_cast<const planner::JoinPlan*>(child_plan);
      child_executor = std::make_unique<JoinExecutor>(join_plan, catalog_);
      break;
    }
    default:
      return ExecutionResult::Error(Status::ExecutionError("Unsupported child plan type"));
  }
  
  if (!child_executor) {
    return ExecutionResult::Error(Status::ExecutionError("Failed to create child executor"));
  }
  
  // Execute child to get input rows
  ExecutionResult child_result = child_executor->Execute(context);
  if (!child_result.IsSuccess()) {
    return child_result;
  }
  
  // Filter child results based on our predicate — work directly on result_rows.
  // If no predicate, return child result as-is (zero copy).
  if (!plan_->GetPredicate()) {
    return std::move(child_result);
  }
  
  // TODO: Implement predicate evaluation on ResultRow objects.
  // For now, pass through all rows when a predicate exists.
  return std::move(child_result);
}

}  // namespace executor
}  // namespace sharddb
