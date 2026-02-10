#pragma once

#include "../third_party/sql-parser/src/SQLParser.h"
#include <string>
#include <iostream>
namespace sharddb {

// -------------------- ENUM STRING HELPERS --------------------
inline const char* StatementTypeToString(hsql::StatementType type) {
  switch (type) {
    case hsql::kStmtSelect:       return "SELECT";
    case hsql::kStmtImport:       return "IMPORT";
    case hsql::kStmtInsert:       return "INSERT";
    case hsql::kStmtUpdate:       return "UPDATE";
    case hsql::kStmtDelete:       return "DELETE";
    case hsql::kStmtCreate:       return "CREATE";
    case hsql::kStmtDrop:         return "DROP";
    case hsql::kStmtPrepare:      return "PREPARE";
    case hsql::kStmtExecute:      return "EXECUTE";
    case hsql::kStmtExport:       return "EXPORT";
    case hsql::kStmtRename:       return "RENAME";
    case hsql::kStmtAlter:        return "ALTER";
    case hsql::kStmtShow:         return "SHOW";
    case hsql::kStmtTransaction:  return "TRANSACTION";
    default:                      return "UNKNOWN";
  }
}


inline const char* ExprTypeToString(hsql::ExprType t) {
    using namespace hsql;
    switch (t) {
        case kExprLiteralFloat:   return "LiteralFloat";
        case kExprLiteralString:  return "LiteralString";
        case kExprLiteralInt:     return "LiteralInt";
        case kExprLiteralNull:    return "LiteralNull";
        case kExprLiteralDate:    return "LiteralDate";
        case kExprLiteralInterval:return "LiteralInterval";
        case kExprStar:           return "Star";
        case kExprParameter:      return "Parameter";
        case kExprColumnRef:      return "ColumnRef";
        case kExprFunctionRef:    return "FunctionRef";
        case kExprOperator:       return "Operator";
        case kExprSelect:         return "Select";
        case kExprHint:           return "Hint";
        case kExprArray:          return "Array";
        case kExprArrayIndex:     return "ArrayIndex";
        case kExprExtract:        return "Extract";
        case kExprCast:           return "Cast";
        default:                  return "UnknownExpr";
    }
}
inline const char* OperatorTypeToString(hsql::OperatorType op) {
    using namespace hsql;
    switch (op) {
        case kOpNone: return "None";
        case kOpBetween: return "BETWEEN";
        case kOpCase: return "CASE";
        case kOpCaseListElement: return "CASE_LIST_ELEMENT";
        case kOpPlus: return "+";
        case kOpMinus: return "-";
        case kOpAsterisk: return "*";
        case kOpSlash: return "/";
        case kOpPercentage: return "%";
        case kOpCaret: return "^";
        case kOpEquals: return "=";
        case kOpNotEquals: return "!=";
        case kOpLess: return "<";
        case kOpLessEq: return "<=";
        case kOpGreater: return ">";
        case kOpGreaterEq: return ">=";
        case kOpLike: return "LIKE";
        case kOpNotLike: return "NOT LIKE";
        case kOpILike: return "ILIKE";
        case kOpAnd: return "AND";
        case kOpOr: return "OR";
        case kOpIn: return "IN";
        case kOpConcat: return "||";
        case kOpNot: return "NOT";
        case kOpUnaryMinus: return "UNARY_MINUS";
        case kOpIsNull: return "IS NULL";
        case kOpExists: return "EXISTS";
        default: return "UnknownOperator";
    }
}

inline const char* DatetimeFieldToString(hsql::DatetimeField f) {
    using namespace hsql;
    switch (f) {
        case kDatetimeNone:   return "None";
        case kDatetimeSecond: return "SECOND";
        case kDatetimeMinute: return "MINUTE";
        case kDatetimeHour:   return "HOUR";
        case kDatetimeDay:    return "DAY";
        case kDatetimeMonth:  return "MONTH";
        case kDatetimeYear:   return "YEAR";
        default:              return "UnknownDatetimeField";
    }
}

inline const char* DataTypeToString(hsql::DataType type) {
    switch (type) {
        case hsql::DataType::BIGINT:    return "BIGINT";
        case hsql::DataType::BOOLEAN:   return "BOOLEAN";
        case hsql::DataType::CHAR:      return "CHAR";
        case hsql::DataType::DATE:      return "DATE";
        case hsql::DataType::DATETIME:  return "DATETIME";
        case hsql::DataType::DECIMAL:   return "DECIMAL";
        case hsql::DataType::DOUBLE:    return "DOUBLE";
        case hsql::DataType::FLOAT:     return "FLOAT";
        case hsql::DataType::INT:       return "INT";
        case hsql::DataType::LONG:      return "LONG";
        case hsql::DataType::REAL:      return "REAL";
        case hsql::DataType::SMALLINT:  return "SMALLINT";
        case hsql::DataType::TEXT:      return "TEXT";
        case hsql::DataType::TIME:      return "TIME";
        case hsql::DataType::VARCHAR:   return "VARCHAR";
        default:                  return "UNKNOWN";
    }
}

// -------------------- PRINTING HELPERS --------------------
void PrintExpr(const hsql::Expr* expr, const std::string& indent = "");
void PrintSelectStatement(const hsql::SelectStatement* stmt, const std::string& indent = "");
void PrintUpdateStatement(const hsql::UpdateStatement* stmt, const std::string& indent = "");
void PrintInsertStatement(const hsql::InsertStatement* stmt, const std::string& indent = "");
void PrintDeleteStatement(const hsql::DeleteStatement* stmt, const std::string& indent = "");
void PrintCreateStatement(const hsql::CreateStatement* stmt, const std::string& indent = "");

// Optional: a top-level dispatcher for SQLStatement*
void PrintSQLStatement(const hsql::SQLStatement* stmt, const std::string& indent = "");

}