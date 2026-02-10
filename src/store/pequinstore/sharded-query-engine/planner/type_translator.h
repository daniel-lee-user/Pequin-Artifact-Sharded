// parser/type_translator.h
#pragma once
#include "../type/type_id.h"
#include "../third_party/sql-parser/src/SQLParser.h"

namespace sharddb {
namespace parser {

inline sharddb::type::TypeId ConvertDataType(hsql::DataType type) {
  using namespace sharddb::type;
    switch (type) {
    case hsql::DataType::BOOLEAN:   return TypeId::BOOLEAN;
    case hsql::DataType::CHAR:      return TypeId::VARCHAR;   // fixed/char both map to string
    case hsql::DataType::TEXT:      return TypeId::VARCHAR;
    case hsql::DataType::VARCHAR:   return TypeId::VARCHAR;

    case hsql::DataType::SMALLINT:  return TypeId::SMALLINT;
    case hsql::DataType::INT:       return TypeId::INTEGER;
    case hsql::DataType::LONG:      return TypeId::BIGINT;
    case hsql::DataType::BIGINT:    return TypeId::BIGINT;

    case hsql::DataType::FLOAT:
    case hsql::DataType::REAL:
    case hsql::DataType::DOUBLE:
    case hsql::DataType::DECIMAL:   return TypeId::DECIMAL;

    case hsql::DataType::DATE:      return TypeId::DATE;
    case hsql::DataType::DATETIME:
    case hsql::DataType::TIME:      return TypeId::TIMESTAMP;

    case hsql::DataType::UNKNOWN:
    default:                        return TypeId::INVALID;
  }
}

}  // namespace parser
}  // namespace sharddb
