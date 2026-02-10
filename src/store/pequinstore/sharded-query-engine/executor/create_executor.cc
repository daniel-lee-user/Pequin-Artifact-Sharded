#include "create_executor.h"
#include "../catalog/table_entry.h"

namespace sharddb {
namespace executor {

ExecutionResult CreateExecutor::Execute(const QueryContext& context) {
  if (!plan_ || !catalog_) {
    return ExecutionResult::Error(Status::ExecutionError("Invalid plan or catalog"));
  }

  const std::string& table_name = plan_->GetTableName();
  const catalog::TableSchema& schema = plan_->GetSchema();
  bool if_not_exists = plan_->IfNotExists();

  // Check if table already exists
  auto existing = catalog_->GetTable(table_name);
  if (existing) {
    if (if_not_exists) {
      // Do nothing if IF NOT EXISTS
      return ExecutionResult::Success(0);
    } else {
      return ExecutionResult::Error(
          Status::InvalidOperation("Table already exists: " + table_name));
    }
  }

  // Create new TableEntry and register in catalog
  catalog_->CreateTable(table_name, schema);
  return ExecutionResult::Success(0);
}

}  // namespace executor
}  // namespace sharddb
