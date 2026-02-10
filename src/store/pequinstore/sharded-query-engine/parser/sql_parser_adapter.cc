
#include "sql_parser_adapter.h"
#include <iostream>

namespace sharddb {
namespace parser {

std::unique_ptr<hsql::SQLParserResult> SQLParserAdapter::Parse(const std::string& query) const {
  auto result = std::make_unique<hsql::SQLParserResult>();
  hsql::SQLParser::parse(query, result.get());

  if (!result->isValid()) {
    std::cerr << "SQL parse error: " << result->errorMsg() << " ("
              << result->errorLine() << ":" << result->errorColumn() << ")\n";
  }

  return result;
}

bool SQLParserAdapter::IsValid(const hsql::SQLParserResult* result) {
  return result && result->isValid();
}

void SQLParserAdapter::PrintSummary(const hsql::SQLParserResult* result) {
  if (!result || !result->isValid()) return;
  
  for (auto* statement : result->getStatements()) {
    switch (statement->type()) {
      case hsql::kStmtSelect: {
        const hsql::SelectStatement* select = static_cast<const hsql::SelectStatement*>(statement);
        PrintSelectStatement(select);
        break;
      }
      case hsql::kStmtInsert: {
        const hsql::InsertStatement* insert = static_cast<const hsql::InsertStatement*>(statement);
        PrintInsertStatement(insert);
        break;
      }
      case hsql::kStmtUpdate: {
        const hsql::UpdateStatement* update = static_cast<const hsql::UpdateStatement*>(statement);
        PrintUpdateStatement(update);
        break;
      }
      case hsql::kStmtDelete: {
        const hsql::DeleteStatement* del = static_cast<const hsql::DeleteStatement*>(statement);
        // std::cout << "Delete from: " << del->tableName << std::endl;
        PrintDeleteStatement(del);
        break;
      }
      case hsql::kStmtCreate: {
        const hsql::CreateStatement* create = static_cast<const hsql::CreateStatement*>(statement);
        // std::cout << "Create table: " << create->tableName << std::endl;
        PrintCreateStatement(create);
        break;
      }
      case hsql::kStmtDrop: {
        const hsql::DropStatement* drop = static_cast<const hsql::DropStatement*>(statement);
        std::cout << "Drop table: " << drop->name << std::endl;
        break;
      }
      case hsql::kStmtPrepare: {
        const hsql::PrepareStatement* prep = static_cast<const hsql::PrepareStatement*>(statement);
        std::cout << "Prepare statement: " << prep->name << std::endl;
        break;
      }
      case hsql::kStmtExecute: {
        const hsql::ExecuteStatement* exec = static_cast<const hsql::ExecuteStatement*>(statement);
        std::cout << "Execute prepared: " << exec->name << std::endl;
        break;
      }
      case hsql::kStmtImport: {
        const hsql::ImportStatement* imp = static_cast<const hsql::ImportStatement*>(statement);
        std::cout << "Import table: " << imp->tableName << std::endl;
        break;
      }
      default:
        std::cout << "Unsupported statement type.\n";
    }
  }
}

}  // namespace parser
}  // namespace sharddb
