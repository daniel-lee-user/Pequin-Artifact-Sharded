#pragma once
#include "internal_types.h"

namespace sharddb {

// Encapsulates all context needed for a query execution
class QueryContext {
 public:
  QueryContext(uint64_t timestamp, uint32_t client_id, uint32_t shard_id = 0,
               bool committed = true, bool undo_delete = false)
      : version_id_{timestamp, client_id},
        shard_id_(shard_id),
        committed_(committed),
        undo_delete_(undo_delete) {}

  const VersionId& GetVersionId() const { return version_id_; }
  uint64_t GetTimestamp() const { return version_id_.getTimestamp(); }
  uint32_t GetClientId() const { return version_id_.getID(); }
  uint32_t GetShardId() const { return shard_id_; }
  
  // Purge/commit control
  bool IsCommitted() const { return committed_; }
  bool IsUndoDelete() const { return undo_delete_; }
  
  // Future: add transaction context, isolation level, etc.

 private:
  VersionId version_id_;
  uint32_t shard_id_;
  bool committed_;    // Default true: writes are committed; false: writes are prepared
  bool undo_delete_;  // Default false: normal execution; true: purge mode (undo deletes)
};

}  // namespace sharddb
