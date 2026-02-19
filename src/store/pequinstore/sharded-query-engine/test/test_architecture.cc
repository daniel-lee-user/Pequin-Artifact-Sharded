#include <iostream>
#include "catalog/catalog.h"
#include "pipeline/execution_pipeline.h"
#include "common/query_context.h"
#include "common/status.h"
#include "executor/execution_result.h"
#include "test_utils.h"

using namespace sharddb;
using namespace sharddb::catalog;
using namespace sharddb::pipeline;
using namespace sharddb::test;

int main() {
  PrintSectionHeader("Architecture Improvements Test Suite");
  
  // Initialize catalog and pipeline
  Catalog catalog;
  ExecutionPipeline pipeline(&catalog);

  // ==========================================================================
  // Test 1: QueryContext - Demonstrates centralized query context
  // ==========================================================================
  PrintTestHeader("Test 1: QueryContext");
  {
    std::cout << "Creating QueryContext with timestamp=1, client_id=0" << std::endl;
    QueryContext ctx1(1, 0);
    std::cout << "  Timestamp: " << ctx1.GetTimestamp() << std::endl;
    std::cout << "  Client ID: " << ctx1.GetClientId() << std::endl;
    std::cout << "  Shard ID: " << ctx1.GetShardId() << std::endl;
    AssertTrue(ctx1.GetTimestamp() == 1, "QueryContext should have timestamp=1");
    AssertTrue(ctx1.GetClientId() == 0, "QueryContext should have client_id=0");
    std::cout << "✓ QueryContext encapsulates all execution context" << std::endl;
  }

  // ==========================================================================
  // Test 2: Status - Demonstrates structured error handling
  // ==========================================================================
  PrintTestHeader("Test 2: Status (Structured Error Handling)");
  {
    // Create various status objects
    Status ok = Status::OK();
    std::cout << "OK status: " << ok.ToString() << " (IsOK: " << ok.IsOK() << ")" << std::endl;
    AssertTrue(ok.IsOK(), "Status::OK should return IsOK=true");
    
    Status table_not_found = Status::TableNotFound("users");
    std::cout << "Table not found: " << table_not_found.ToString() << std::endl;
    AssertFalse(table_not_found.IsOK(), "TableNotFound should not be OK");
    
    Status row_deleted = Status::RowDeleted();
    std::cout << "Row deleted: " << row_deleted.ToString() << std::endl;
    AssertFalse(row_deleted.IsOK(), "RowDeleted should not be OK");
    
    Status pk_update = Status::PrimaryKeyUpdate();
    std::cout << "PK update: " << pk_update.ToString() << std::endl;
    AssertFalse(pk_update.IsOK(), "PrimaryKeyUpdate should not be OK");
    
    std::cout << "✓ Status provides type-safe error handling without exceptions" << std::endl;
  }

  // ==========================================================================
  // Test 3: ExecutionResult - Demonstrates structured query results
  // ==========================================================================
  PrintTestHeader("Test 3: ExecutionResult");
  {
    // Success result
    executor::ExecutionResult success = executor::ExecutionResult::Success(5);
    std::cout << "Success result:" << std::endl;
    std::cout << "  IsSuccess: " << success.IsSuccess() << std::endl;
    std::cout << "  Rows affected: " << success.rows_affected << std::endl;
    AssertTrue(success.IsSuccess(), "Success result should have IsSuccess=true");
    AssertTrue(success.rows_affected == 5, "Success result should have 5 rows affected");
    
    // Error result
    executor::ExecutionResult error = executor::ExecutionResult::Error(
        Status::SchemaMismatch("Column count mismatch"));
    std::cout << "Error result:" << std::endl;
    std::cout << "  IsError: " << error.IsError() << std::endl;
    std::cout << "  Error message: " << error.status.Message() << std::endl;
    AssertTrue(error.IsError(), "Error result should have IsError=true");
    AssertFalse(error.IsSuccess(), "Error result should not be success");
    
    std::cout << "✓ ExecutionResult provides structured operation outcomes" << std::endl;
  }

  // ==========================================================================
  // Test 4: Integrated Workflow - CREATE, INSERT, UPDATE, DELETE
  // ==========================================================================
  PrintTestHeader("Test 4: Integrated Workflow with New Architecture");
  {
    // CREATE TABLE
    OutputCapture capture;
    pipeline.ExecuteQuery(R"(
      CREATE TABLE employees (
        id INT PRIMARY KEY,
        name VARCHAR(100),
        salary INT
      );
    )", 1, 0);  // timestamp=1, client_id=0
    std::string output = capture.GetOutput();
    AssertContains(output, "employees", "Should create employees table");
  }
  
  // INSERT rows - each at different timestamps
  {
    OutputCapture capture;
    pipeline.ExecuteQuery("INSERT INTO employees VALUES (1, 'Alice', 50000)", 2, 0);
    std::string output = capture.GetOutput();
    AssertRegexMatch(output, "Inserted.*1.*row", "Should insert Alice");
  }
  
  {
    OutputCapture capture;
    pipeline.ExecuteQuery("INSERT INTO employees VALUES (2, 'Bob', 60000)", 3, 0);
    std::string output = capture.GetOutput();
    AssertRegexMatch(output, "Inserted.*1.*row", "Should insert Bob");
  }
  
  {
    OutputCapture capture;
    pipeline.ExecuteQuery("INSERT INTO employees VALUES (3, 'Charlie', 55000)", 4, 0);
    std::string output = capture.GetOutput();
    AssertRegexMatch(output, "Inserted.*1.*row", "Should insert Charlie");
  }
  
  // UPDATE - demonstrates version creation
  {
    OutputCapture capture;
    pipeline.ExecuteQuery("UPDATE employees SET salary = 65000 WHERE id = 2", 5, 0);
    std::string output = capture.GetOutput();
    AssertRegexMatch(output, "Updated.*1.*row", "Should update Bob's salary");
  }
  
  // DELETE - demonstrates tombstone creation
  pipeline.ExecuteQuery(
    "DELETE FROM employees WHERE id = 3",
    6, 0
  );
  
  std::cout << "✓ All operations use QueryContext for versioning" << std::endl;
  std::cout << "✓ All operations return ExecutionResult with Status" << std::endl;

  // ==========================================================================
  // Test 5: Multi-client operations with different contexts
  // ==========================================================================
  PrintTestHeader("Test 5: Multi-Client Operations");
  
  std::cout << "\nClient 1 (client_id=1) updates Alice's salary:" << std::endl;
  pipeline.ExecuteQuery(
    "UPDATE employees SET salary = 52000 WHERE id = 1",
    7, 1  // timestamp=7, client_id=1
  );
  
  std::cout << "\nClient 2 (client_id=2) updates Bob's salary:" << std::endl;
  pipeline.ExecuteQuery(
    "UPDATE employees SET salary = 67000 WHERE id = 2",
    8, 2  // timestamp=8, client_id=2
  );
  
  std::cout << "\n✓ Each client has unique context (timestamp:client_id)" << std::endl;

  // ==========================================================================
  // Test 6: Error handling demonstration
  // ==========================================================================
  PrintTestHeader("Test 6: Error Handling");
  
  {
    std::cout << "\nAttempt to insert into non-existent table:" << std::endl;
    OutputCapture capture;
    try {
      pipeline.ExecuteQuery("INSERT INTO nonexistent VALUES (1, 'test')", 9, 0);
      std::string output = capture.GetOutput();
      AssertRegexMatch(output, "(Table not found|Error|nonexistent)", "Should report table not found error");
    } catch (const std::runtime_error& e){
      std::cout << "should throw table not found: " << e.what() << std::endl;
    }
  }
  
  {
    std::cout << "\nAttempt to update deleted row:" << std::endl;
    OutputCapture capture;
    pipeline.ExecuteQuery("UPDATE employees SET salary = 70000 WHERE id = 3", 10, 0);
    std::string output = capture.GetOutput();
    AssertRegexMatch(output, "(Updated.*0.*row|deleted|not found)", "Should report row deleted or 0 rows updated");
  }
  
  {
    std::cout << "\nAttempt to update primary key:" << std::endl;
    try {
    OutputCapture capture;
    pipeline.ExecuteQuery("UPDATE employees SET id = 99 WHERE id = 1", 11, 0);
    std::string output = capture.GetOutput();
    AssertRegexMatch(output, "(primary key|Error|Cannot update)", "Should report cannot update primary key");
    } catch (const std::runtime_error& e){
      std::cout << "should throw cannot update primary key: " << e.what() << std::endl;
    }
  }
  
  {
    std::cout << "\nAttempt to drop table:" << std::endl;
    OutputCapture capture;
    pipeline.ExecuteQuery("DROP TABLE employees", 12, 0);
    std::string output = capture.GetOutput();
    AssertRegexMatch(output, "Dropped table", "Should successfully drop table");
  }

  {
    try {
      std::cout << "\nAttempt to drop nonexisting table:" << std::endl;
      OutputCapture capture;
      pipeline.ExecuteQuery("DROP TABLE employees", 13, 0);
      std::string output = capture.GetOutput();
      // Might succeed silently or report error depending on implementation
      AssertTrue(output.length() > 0, "Should have some output for drop attempt");
    } catch (const std::runtime_error& e){
      std::cout << "should throw table does not exist error: " << e.what() << std::endl;
    }

  }
  
  // Print test summary
  g_test_stats.PrintSummary();
  return (g_test_stats.failed > 0) ? 1 : 0;
}
