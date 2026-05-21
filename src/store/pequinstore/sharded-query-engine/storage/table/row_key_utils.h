#pragma once
#include <string>
#include <sstream>
#include <vector>
#include <cstring>
#include "../../catalog/table_schema.h"
#include "row.h"

namespace sharddb {
namespace storage {

// Helper to encode a value into a comparable binary format
inline void EncodeValueToKey(const type::Value& val, std::string& key) {
  switch (val.GetTypeId()) {
    case type::TypeId::INTEGER: {
      // Store as big-endian for proper comparison
      int32_t int_val = val.GetAs<int32_t>();
      // Flip sign bit to make negative numbers sort correctly
      uint32_t encoded = static_cast<uint32_t>(int_val) ^ 0x80000000;
      // Convert to big-endian
      encoded = __builtin_bswap32(encoded);
      key.append(reinterpret_cast<const char*>(&encoded), sizeof(encoded));
      break;
    }
    case type::TypeId::BIGINT: {
      int64_t int_val = val.GetAs<int64_t>();
      uint64_t encoded = static_cast<uint64_t>(int_val) ^ 0x8000000000000000ULL;
      encoded = __builtin_bswap64(encoded);
      key.append(reinterpret_cast<const char*>(&encoded), sizeof(encoded));
      break;
    }
    case type::TypeId::VARCHAR: {
      // Peloton varlen values are stored as (pointer,len), not std::string.
      // Use raw data accessors to avoid invalid reinterpret_cast and crashes.
      if (val.IsNull()) {
        uint32_t null_marker = 0xFFFFFFFFu;
        uint32_t marker_be = __builtin_bswap32(null_marker);
        key.append(reinterpret_cast<const char*>(&marker_be), sizeof(marker_be));
        break;
      }
      uint32_t len = val.GetLength();
      const char* data = val.GetData();
      uint32_t len_be = __builtin_bswap32(len);
      key.append(reinterpret_cast<const char*>(&len_be), sizeof(len_be));
      if (data != nullptr && len > 0) {
        key.append(data, len);
      }
      break;
    }
    case type::TypeId::BOOLEAN: {
      bool bool_val = val.GetAs<bool>();
      char c = bool_val ? 1 : 0;
      key.append(&c, 1);
      break;
    }
    default:
      // For other types, fallback to string representation (not ideal)
      std::string str = val.ToString();
      uint32_t len = str.length();
      uint32_t len_be = __builtin_bswap32(len);
      key.append(reinterpret_cast<const char*>(&len_be), sizeof(len_be));
      key.append(str);
      break;
  }
}

// OPTIMIZATION: Serialize key directly from values vector (avoids creating temporary Row)
inline std::string SerializeKey(
    const std::vector<type::Value>& values,
    const catalog::TableSchema* schema,
    const std::vector<uint32_t>& primary_key_cols) {

  std::string key;
  // Pre-allocate space for efficiency (rough estimate)
  key.reserve(primary_key_cols.size() * 8);
  
  for (uint32_t col_idx : primary_key_cols) {
    if (col_idx >= values.size()) {
      throw std::runtime_error("Primary key column index out of range");
    }
    const auto& val = values[col_idx];
    EncodeValueToKey(val, key);
  }
  
  return key;
}

// Helper that serializes primary key column values from a Row into a unique, comparable string key
inline std::string SerializeKey(
    const Row& row,
    const catalog::TableSchema* schema,
    const std::vector<uint32_t>& primary_key_cols) {

  std::string key;
  // Pre-allocate space for efficiency (rough estimate)
  key.reserve(primary_key_cols.size() * 8);
  
  for (uint32_t col_idx : primary_key_cols) {
    const auto& val = row.GetValue(col_idx);
    EncodeValueToKey(val, key);
  }
  
  return key;
}

}  // namespace storage
}  // namespace sharddb
