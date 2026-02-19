#pragma once
#include <memory>
#include <string>
#include <vector>
#include "../../type/value.h"
#include "../../catalog/table_schema.h"

namespace sharddb {
namespace storage {

class Row {
 public:
  Row() = default;

  explicit Row(const catalog::TableSchema* schema, bool deleted = false, bool committed = true, bool is_purged = false)
      : schema_(schema),
        num_cols_(schema->GetColumnCount()),
        deleted_(deleted),
        committed_(committed),
        purged_(is_purged),
        values_(std::make_unique<type::Value[]>(num_cols_)) {}

  Row(const catalog::TableSchema* schema, std::vector<type::Value> values, bool committed = true, bool deleted = false, bool is_purged = false)
      : schema_(schema),
        num_cols_(values.size()),
        deleted_(deleted),
        committed_(committed),
        purged_(is_purged),
        values_(std::make_unique<type::Value[]>(num_cols_)) {
    for (size_t i = 0; i < num_cols_; i++) values_[i] = std::move(values[i]);
  }

  // Accessors
  inline const type::Value& GetValue(uint32_t col_idx) const { return values_[col_idx]; }
  inline void DeleteRow() { deleted_ = true; }
  inline bool IsDeleted() const { return deleted_; }
  inline bool IsCommitted() const { return committed_; }
  inline bool IsPurged() const { return purged_; }
  inline void MarkPurged() { purged_ = true; }

  inline const catalog::TableSchema* GetSchema() const { return schema_; }
  std::string ToString() const;

 private:
  const catalog::TableSchema* schema_;
  size_t num_cols_;
  bool deleted_ = false;
  bool committed_ = true;  // Default: committed (not prepared)
  bool purged_ = false;     // True if this version has been purged
  std::unique_ptr<type::Value[]> values_;
};


}  // namespace storage
}  // namespace sharddb
