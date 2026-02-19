#pragma once

#include <cstdint>
#include <limits>
#include "store/common/timestamp.h"

namespace sharddb {

//===----------------------------------------------------------------------===//
// Comparison Result
//===----------------------------------------------------------------------===//

enum class CmpBool : uint8_t {
  CmpFalse = 0,
  CmpTrue = 1,
  CmpNull = 2
};

// Type alias for backward compatibility during transition
using VersionId = Timestamp;

// Helper to combine comparison results (for tri-valued logic)
inline CmpBool CmpBoolAnd(CmpBool a, CmpBool b) {
  if (a == CmpBool::CmpFalse || b == CmpBool::CmpFalse) return CmpBool::CmpFalse;
  if (a == CmpBool::CmpNull || b == CmpBool::CmpNull) return CmpBool::CmpNull;
  return CmpBool::CmpTrue;
}

//===----------------------------------------------------------------------===//
// Record and Version Identifiers
//===----------------------------------------------------------------------===//

// Identifies a specific row in a table heap
struct RowId {
  uint64_t block_id;
  uint32_t offset;

  bool operator==(const RowId& other) const {
    return block_id == other.block_id && offset == other.offset;
  }

  bool IsValid() const { return block_id != INVALID_BLOCK_ID; }

  static constexpr uint64_t INVALID_BLOCK_ID = std::numeric_limits<uint64_t>::max();
};

//===----------------------------------------------------------------------===//
// Constants
//===----------------------------------------------------------------------===//

constexpr size_t DEFAULT_PAGE_SIZE = 4096;  // 4KB pages for in-memory tables

}  // namespace sharddb
