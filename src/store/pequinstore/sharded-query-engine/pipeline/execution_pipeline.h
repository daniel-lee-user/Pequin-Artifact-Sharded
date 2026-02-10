#pragma once
#include <string>
#include <memory>
#include "../third_party/sql-parser/src/SQLParser.h"
#include "../planner/abstract_plan.h"
#include "../catalog/catalog.h"
#include "../common/internal_types.h"
#include "../common/query_context.h"

namespace sharddb {
namespace pipeline {

class ExecutionPipeline {
 public:
  explicit ExecutionPipeline(catalog::Catalog* catalog);

  // Executes a raw SQL query string end-to-end
  // timestamp: The timestamp for versioning (default: 1)
  // client_id: The client identifier for versioning (default: 0)
  // committed: Whether writes are committed (true) or prepared (false) (default: true)
  // undo_delete: Whether to treat INSERT as purge/undo delete operation (default: false)
  void ExecuteQuery(const std::string& query, uint64_t timestamp = 1, uint32_t client_id = 0,
                    bool committed = true, bool undo_delete = false);

 private:
  catalog::Catalog* catalog_;

  // Helpers
  std::unique_ptr<planner::AbstractPlan> BuildPlanFromStatement(
      const hsql::SQLStatement* stmt, const VersionId& version_id);
  void ExecutePlan(const planner::AbstractPlan* plan, const QueryContext& context);
};

}  // namespace pipeline
}  // namespace sharddb
