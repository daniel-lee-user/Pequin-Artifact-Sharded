#include "statement_translator.h"
#include "../type/value_factory.h"
#include "lib/message.h"
#include <iostream>

namespace sharddb {
namespace parser {

using namespace hsql;

// ---------------------------------------------------------------------------
// ExprToValue — shared by DML translator and predicate builder
// ---------------------------------------------------------------------------
type::Value StatementTranslator::ExprToValue(const hsql::Expr* expr) {
  using namespace type;

  if (!expr) {
    return Value(TypeId::INTEGER, 0);
  }

  switch (expr->type) {
    case hsql::kExprLiteralInt:
      // Use BigInt for values that don't fit in a signed 32-bit integer
      if (expr->ival > INT32_MAX || expr->ival < INT32_MIN) {
        return ValueFactory::GetBigIntValue(expr->ival);
      }
      return ValueFactory::GetIntegerValue(static_cast<int32_t>(expr->ival));

    case hsql::kExprLiteralFloat:
      return ValueFactory::GetDecimalValue(expr->fval);

    case hsql::kExprLiteralString:
      if (expr->name) {
        return ValueFactory::GetVarcharValue(std::string(expr->name));
      }
      return ValueFactory::GetNullValueByType(TypeId::VARCHAR);

    case hsql::kExprLiteralNull:
      return ValueFactory::GetNullValueByType(TypeId::INTEGER);

    case hsql::kExprOperator:
      // Handle unary minus for negative literals (e.g., -1000, -3.14)
      if (expr->opType == hsql::kOpUnaryMinus && expr->expr) {
        type::Value child = ExprToValue(expr->expr);
        switch (child.GetTypeId()) {
          case TypeId::INTEGER:
            return ValueFactory::GetIntegerValue(-child.GetAs<int32_t>());
          case TypeId::BIGINT:
            return ValueFactory::GetBigIntValue(-child.GetAs<int64_t>());
          case TypeId::DECIMAL:
            return ValueFactory::GetDecimalValue(-child.GetAs<double>());
          default:
            Warning("Unary minus applied to non-numeric type, treating as NULL INTEGER");
            return ValueFactory::GetNullValueByType(TypeId::INTEGER);
        }
      }
      Warning("Unsupported operator expression, treating as NULL INTEGER");
      return ValueFactory::GetNullValueByType(TypeId::INTEGER);

    default:
      Warning("Unsupported expression type %d, treating as NULL INTEGER", static_cast<int>(expr->type));
      return ValueFactory::GetNullValueByType(TypeId::INTEGER);
  }
}

std::unique_ptr<planner::AbstractPlan> StatementTranslator::Translate(
    const SQLStatement* stmt, const VersionId& version_id) {
  // Store the version ID for use in translation methods
  current_version_id_ = version_id;
  
  switch (stmt->type()) {
    case kStmtSelect:       return TranslateSelect(static_cast<const SelectStatement*>(stmt));
    case kStmtInsert:       return TranslateInsert(static_cast<const InsertStatement*>(stmt));
    case kStmtUpdate:       return TranslateUpdate(static_cast<const UpdateStatement*>(stmt));
    case kStmtDelete:       return TranslateDelete(static_cast<const DeleteStatement*>(stmt));
    case kStmtCreate:       return TranslateCreate(static_cast<const CreateStatement*>(stmt));
    case kStmtDrop:         return TranslateDrop(static_cast<const DropStatement*>(stmt));
    case kStmtPrepare:      return TranslatePrepare(static_cast<const PrepareStatement*>(stmt));
    case kStmtExecute:      return TranslateExecute(static_cast<const ExecuteStatement*>(stmt));
    case kStmtImport:       return TranslateImport(static_cast<const ImportStatement*>(stmt));
    case kStmtExport:       return TranslateExport(static_cast<const ExportStatement*>(stmt));
    case kStmtAlter:        return TranslateAlter(static_cast<const AlterStatement*>(stmt));
    case kStmtShow:         return TranslateShow(static_cast<const ShowStatement*>(stmt));
    case kStmtTransaction:  return TranslateTransaction(static_cast<const TransactionStatement*>(stmt));
    default:                return nullptr;
  }
}

}  // namespace parser
}  // namespace sharddb
