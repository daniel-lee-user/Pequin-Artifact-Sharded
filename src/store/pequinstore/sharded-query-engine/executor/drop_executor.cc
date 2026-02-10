#include "drop_executor.h"
#include "../catalog/table_entry.h"

namespace sharddb {
namespace executor {

ExecutionResult DropExecutor::Execute(const QueryContext& context) {
  if (!plan_ || !catalog_) {
    return ExecutionResult::Error(Status::ExecutionError("Invalid plan or catalog"));
  }

  const std::string& table_name = plan_->GetTableName();

  bool existing = catalog_->DropTable(table_name);

  if (existing || plan_->IfNotExists()) {
    return ExecutionResult::Success(0);
  }

  return ExecutionResult::Error(
    Status::InvalidOperation("Table does not exist: " + table_name));
}

}  // namespace executor
}  // namespace sharddb
