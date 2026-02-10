#include "statement_translator.h"

namespace sharddb {
namespace parser {

std::unique_ptr<planner::AbstractPlan> StatementTranslator::TranslatePrepare(const hsql::PrepareStatement* stmt) {
  // Not yet implemented
  return nullptr;
}

std::unique_ptr<planner::AbstractPlan> StatementTranslator::TranslateExecute(const hsql::ExecuteStatement* stmt) {
  // Not yet implemented
  return nullptr;
}

std::unique_ptr<planner::AbstractPlan> StatementTranslator::TranslateImport(const hsql::ImportStatement* stmt) {
  // Not yet implemented
  return nullptr;
}

std::unique_ptr<planner::AbstractPlan> StatementTranslator::TranslateExport(const hsql::ExportStatement* stmt) {
  // Not yet implemented
  return nullptr;
}

std::unique_ptr<planner::AbstractPlan> StatementTranslator::TranslateShow(const hsql::ShowStatement* stmt) {
  // Not yet implemented
  return nullptr;
}

std::unique_ptr<planner::AbstractPlan> StatementTranslator::TranslateTransaction(const hsql::TransactionStatement* stmt) {
  // Not yet implemented
  return nullptr;
}

}  // namespace parser
}  // namespace sharddb
