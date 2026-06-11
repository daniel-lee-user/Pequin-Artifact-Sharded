#pragma once
#include "abstract_executor.h"
#include "scan_result_materializer.h"
#include "../planner/join_plan.h"
#include "../catalog/catalog.h"
#include <set>

namespace sharddb {
namespace executor {

/**
 * Join executor — acts as a dispatcher.
 *
 * 1. Runs child scan plans (SeqScan / IndexScan) for each table to collect
 *    pre-filtered, narrowed-down row sets.  Results are materialised via
 *    ScanResultMaterializer into JoinRowData vectors.
 * 2. Selects a join algorithm (hash, merge, or nested loop) based on the
 *    JoinAlgorithm hint and data characteristics.
 * 3. Delegates to the chosen algorithm implementation.
 */
class JoinExecutor : public AbstractExecutor {
 public:
  JoinExecutor(const planner::JoinPlan* plan, catalog::Catalog* catalog)
      : AbstractExecutor(plan), plan_(plan), catalog_(catalog) {}

  ExecutionResult Execute(const QueryContext& context) override;

 private:
  const planner::JoinPlan* plan_;
  catalog::Catalog* catalog_;

  /// Create a child executor from a plan node.
  std::unique_ptr<AbstractExecutor> CreateChildExecutor(const planner::AbstractPlan* child_plan);

  /// Choose the join algorithm based on the hint and data characteristics.
  planner::JoinAlgorithm ChooseAlgorithm(
      const std::vector<JoinRowData>& left_rows,
      const std::vector<JoinRowData>& right_rows,
      planner::JoinType join_type,
      const std::vector<planner::JoinKeyPair>& join_keys,
      planner::JoinAlgorithm hint) const;

    struct MultiwayJoinState {
    // One entry per table processed so far (parallel to ordered_entries).
    std::vector<JoinRowData> rows;

    // Accumulated PK column bindings from every row collected so far.
    // Key: column name (unqualified).  Value: the bound value from the row.
    // Used by BuildRuntimeBindingsForTable and BuildAugmentedScanPlan.
    std::unordered_map<std::string, type::Value> bound_values;
    };
};

}  // namespace executor
}  // namespace sharddb
