#pragma once

namespace sharddb {
namespace planner {

enum class PlanType {
  Abstract,
  SeqScan,
  IndexScan,
  Insert,
  Update,
  Delete,
  Aggregate,
  Join,
  Limit,
  OrderBy,
  Create,
  CreateIndex,
  Drop
};

}  // namespace planner
}  // namespace sharddb
