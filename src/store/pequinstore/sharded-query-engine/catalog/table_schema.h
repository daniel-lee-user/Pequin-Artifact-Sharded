#pragma once
#include <string>
#include <vector>
#include "../type/type_id.h"

namespace sharddb {
namespace catalog {

struct Column {
    std::string name;
    type::TypeId type;
    bool nullable;
    bool is_primary_key = false;

    Column(std::string name, type::TypeId type, bool nullable, bool is_primary_key = false)
        : name(std::move(name)),
          type(type),
          nullable(nullable),
          is_primary_key(is_primary_key) {}
};

class TableSchema {
 public:
    TableSchema(std::string table_name, std::vector<Column> columns)
        : table_name_(std::move(table_name)), columns_(std::move(columns)) {}

    const std::string& GetTableName() const { return table_name_; }
    const std::vector<Column>& GetColumns() const { return columns_; }
    size_t GetColumnCount() const { return columns_.size(); }

    int GetColumnIndex(const std::string& name) const {
        for (size_t i = 0; i < columns_.size(); i++) {
            if (columns_[i].name == name) return static_cast<int>(i);
        }
        return -1;
    }
    std::string GetColumnName(int index) const {
        if(index < 0 || index >= columns_.size()) {
            return "";
        }
        return columns_[index].name;
    }

    std::string ToString() const;

 private:
    std::string table_name_;
    std::vector<Column> columns_;
};

}  // namespace catalog
}  // namespace sharddb
