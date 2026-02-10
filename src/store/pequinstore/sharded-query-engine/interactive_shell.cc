#include <iostream>
#include <string>
#include <sstream>
#include <memory>
#include <iomanip>
#include "catalog/catalog.h"
#include "pipeline/execution_pipeline.h"
#include "common/query_context.h"

namespace sharddb {

class InteractiveShell {
 public:
  InteractiveShell() {
    catalog_ = std::make_unique<catalog::Catalog>();
    std::cout << "ShardDB Interactive Shell" << std::endl;
    std::cout << "=========================" << std::endl;
    std::cout << "Type 'help' for available commands, 'exit' to quit." << std::endl;
    std::cout << std::endl;
  }

  void Run() {
    std::string input;
    std::string query;
    
    while (true) {
      // Print prompt
      if (query.empty()) {
        std::cout << "sharddb> ";
      } else {
        std::cout << "      -> ";
      }
      
      // Read input line
      if (!std::getline(std::cin, input)) {
        // EOF reached (Ctrl+D)
        std::cout << std::endl;
        break;
      }
      
      // Trim whitespace
      input = Trim(input);
      
      // Skip empty lines
      if (input.empty()) {
        continue;
      }
      
      // Handle special commands
      if (query.empty() && HandleSpecialCommand(input)) {
        continue;
      }
      
      // Accumulate multi-line query
      // OPTIMIZATION: Reserve space to avoid reallocations during concatenation
      if (query.capacity() < query.size() + input.size() + 1) {
        query.reserve(query.size() + input.size() + 100);  // Reserve extra for future appends
      }
      query += input + " ";
      
      // Check if query is complete (ends with semicolon)
      if (input.back() == ';') {
        // Remove trailing semicolon
        query = query.substr(0, query.length() - 2);
        
        // Execute query
        ExecuteQuery(query);
        
        // Reset query buffer
        query.clear();
      }
    }
  }

 private:
  std::unique_ptr<catalog::Catalog> catalog_;
  uint64_t current_timestamp_ = 1;
  uint32_t current_client_id_ = 0;

  std::string Trim(const std::string& str) {
    size_t first = str.find_first_not_of(" \t\n\r");
    if (first == std::string::npos) return "";
    size_t last = str.find_last_not_of(" \t\n\r");
    return str.substr(first, last - first + 1);
  }

  bool HandleSpecialCommand(const std::string& cmd) {
    std::string lower_cmd = ToLower(cmd);
    
    if (lower_cmd == "exit" || lower_cmd == "quit" || lower_cmd == "\\q") {
      std::cout << "Goodbye!" << std::endl;
      exit(0);
    }
    
    if (lower_cmd == "help" || lower_cmd == "\\h" || lower_cmd == "\\?") {
      PrintHelp();
      return true;
    }
    
    if (lower_cmd == "\\d" || lower_cmd == "show tables" || lower_cmd == "show tables;") {
      ShowTables();
      return true;
    }
    
    if (lower_cmd.substr(0, 3) == "\\d " && lower_cmd.length() > 3) {
      std::string table_name = lower_cmd.substr(3);
      DescribeTable(table_name);
      return true;
    }
    
    if (lower_cmd == "\\t" || lower_cmd == "show timestamp" || lower_cmd == "show timestamp;") {
      std::cout << "Current timestamp: " << current_timestamp_ 
                << ", Client ID: " << current_client_id_ << std::endl;
      return true;
    }
    
    if (lower_cmd.substr(0, 14) == "set timestamp " || lower_cmd.substr(0, 15) == "set timestamp=") {
      size_t pos = lower_cmd.find_first_of("0123456789");
      if (pos != std::string::npos) {
        try {
          current_timestamp_ = std::stoull(lower_cmd.substr(pos));
          std::cout << "Timestamp set to: " << current_timestamp_ << std::endl;
        } catch (...) {
          std::cout << "Invalid timestamp value" << std::endl;
        }
      }
      return true;
    }
    
    if (lower_cmd == "clear" || lower_cmd == "\\c") {
      // Clear screen (ANSI escape code)
      std::cout << "\033[2J\033[1;1H";
      return true;
    }
    
    return false;
  }

  std::string ToLower(const std::string& str) {
    std::string result = str;
    for (char& c : result) {
      c = std::tolower(c);
    }
    return result;
  }

  void PrintHelp() {
    std::cout << std::endl;
    std::cout << "ShardDB Interactive Shell - Help" << std::endl;
    std::cout << "=================================" << std::endl;
    std::cout << std::endl;
    std::cout << "SQL Commands (end with semicolon):" << std::endl;
    std::cout << "  CREATE TABLE ...;      Create a new table" << std::endl;
    std::cout << "  INSERT INTO ...;       Insert rows into a table" << std::endl;
    std::cout << "  SELECT ...;            Query data from tables" << std::endl;
    std::cout << "  UPDATE ...;            Update rows in a table" << std::endl;
    std::cout << "  DELETE FROM ...;       Delete rows from a table" << std::endl;
    std::cout << "  DROP TABLE ...;        Drop a table" << std::endl;
    std::cout << "  CREATE INDEX ...;      Create an index on a table" << std::endl;
    std::cout << std::endl;
    std::cout << "Meta Commands (no semicolon needed):" << std::endl;
    std::cout << "  help, \\h, \\?          Show this help message" << std::endl;
    std::cout << "  \\d, SHOW TABLES       List all tables" << std::endl;
    std::cout << "  \\d <table>            Describe table schema" << std::endl;
    std::cout << "  \\t, SHOW TIMESTAMP    Show current timestamp and client ID" << std::endl;
    std::cout << "  SET TIMESTAMP <n>     Set current timestamp" << std::endl;
    std::cout << "  clear, \\c             Clear screen" << std::endl;
    std::cout << "  exit, quit, \\q        Exit the shell" << std::endl;
    std::cout << std::endl;
    std::cout << "Examples:" << std::endl;
    std::cout << "  CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(50), age INT);" << std::endl;
    std::cout << "  INSERT INTO users VALUES (1, 'Alice', 30);" << std::endl;
    std::cout << "  SELECT * FROM users WHERE age > 25;" << std::endl;
    std::cout << "  UPDATE users SET age = 31 WHERE id = 1;" << std::endl;
    std::cout << "  DELETE FROM users WHERE age < 18;" << std::endl;
    std::cout << std::endl;
  }

  void ShowTables() {
    // Since Catalog doesn't have GetAllTables, we'll inform user to use SQL
    std::cout << std::endl;
    std::cout << "To list tables, catalog iteration is not currently exposed." << std::endl;
    std::cout << "Tables are stored in the catalog and can be queried via SQL." << std::endl;
    std::cout << std::endl;
  }

  void DescribeTable(const std::string& table_name) {
    auto* table_entry = catalog_->GetTable(table_name);
    if (!table_entry) {
      std::cout << "Table '" << table_name << "' not found." << std::endl;
      return;
    }
    
    const auto* schema = table_entry->GetSchema();
    const auto& columns = schema->GetColumns();
    
    std::cout << std::endl;
    std::cout << "Table: " << table_name << std::endl;
    std::cout << "------------------------" << std::endl;
    std::cout << std::left << std::setw(20) << "Column" 
              << std::setw(15) << "Type" 
              << std::setw(10) << "Key" << std::endl;
    std::cout << std::left << std::setw(20) << "------" 
              << std::setw(15) << "----" 
              << std::setw(10) << "---" << std::endl;
    
    for (size_t i = 0; i < columns.size(); ++i) {
      const auto& col = columns[i];
      std::string type_str = TypeToString(col.type);
      
      std::cout << std::left << std::setw(20) << col.name
                << std::setw(15) << type_str
                << std::setw(10) << (col.is_primary_key ? "PRIMARY" : "") << std::endl;
    }
    
    std::cout << std::endl;
  }

  std::string TypeToString(type::TypeId type_id) {
    switch (type_id) {
      case type::TypeId::INTEGER: return "INT";
      case type::TypeId::BIGINT: return "BIGINT";
      case type::TypeId::SMALLINT: return "SMALLINT";
      case type::TypeId::TINYINT: return "TINYINT";
      case type::TypeId::DECIMAL: return "DECIMAL";
      case type::TypeId::VARCHAR: return "VARCHAR";
      case type::TypeId::BOOLEAN: return "BOOLEAN";
      case type::TypeId::TIMESTAMP: return "TIMESTAMP";
      case type::TypeId::DATE: return "DATE";
      default: return "UNKNOWN";
    }
  }

  void ExecuteQuery(const std::string& query) {
    if (query.empty()) {
      return;
    }
    
    try {
      // Create execution pipeline
      pipeline::ExecutionPipeline pipeline(catalog_.get());
      
      // Execute query with current timestamp and client ID
      // The pipeline will handle printing results internally
      pipeline.ExecuteQuery(query, current_timestamp_, current_client_id_, true, false);
      
      // Increment timestamp after each query
      current_timestamp_++;
      
    } catch (const std::exception& e) {
      std::cout << "Error: " << e.what() << std::endl;
    } catch (...) {
      std::cout << "Unknown error occurred." << std::endl;
    }
    
    std::cout << std::endl;
  }

  // Placeholder for future use if we want custom result display
  // void DisplaySelectResults(...) { }
};

}  // namespace sharddb

int main() {
  sharddb::InteractiveShell shell;
  shell.Run();
  return 0;
}
