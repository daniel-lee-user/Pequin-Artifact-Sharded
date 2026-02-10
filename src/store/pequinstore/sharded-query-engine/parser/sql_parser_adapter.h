
#pragma once
#include <string>
#include <memory>
#include "../third_party/sql-parser/src/SQLParser.h"
#include "../common/debug.h"

namespace sharddb {
namespace parser {

class SQLParserAdapter {
 public:
  SQLParserAdapter() = default;

  // Parses a SQL string and returns a unique_ptr to SQLParserResult
  std::unique_ptr<hsql::SQLParserResult> Parse(const std::string& query) const;

  // Helper: checks if a parse result was successful
  static bool IsValid(const hsql::SQLParserResult* result);

  // Helper: print a friendly parse summary
  static void PrintSummary(const hsql::SQLParserResult* result);
};

}  // namespace parser
}  // namespace sharddb
