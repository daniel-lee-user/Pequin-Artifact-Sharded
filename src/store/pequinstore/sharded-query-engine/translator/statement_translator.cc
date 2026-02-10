#include "statement_translator.h"

namespace sharddb {
namespace parser {

using namespace hsql;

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
