#include <iostream>
#include <sstream>
#include "catalog/catalog.h"
#include "pipeline/execution_pipeline.h"
#include "test_utils.h"

using namespace sharddb;
using namespace sharddb::catalog;
using namespace sharddb::pipeline;
using namespace sharddb::test;

int main() {
  PrintSectionHeader("Secondary Index (B+ Tree) Test");
  
  // Initialize catalog and pipeline
  Catalog catalog;
  ExecutionPipeline pipeline(&catalog);

  // Test 1: CREATE TABLE
  PrintTestHeader("Test 1: CREATE TABLE");
  {
    OutputCapture capture;  // Auto-prints captured output on destruction
    pipeline.ExecuteQuery(R"(
      CREATE TABLE employees (
        id INT PRIMARY KEY,
        name VARCHAR(100),
        department VARCHAR(50),
        salary INT,
        age INT
      );
    )", 1, 0);
    std::string output = capture.GetOutput();
    AssertContains(output, "employees", "CREATE TABLE should create 'employees' table");
  }

  // Test 2: INSERT test data
  PrintTestHeader("Test 2: INSERT test data");
  pipeline.ExecuteQuery("INSERT INTO employees VALUES (1, 'Alice', 'Engineering', 70000, 30);", 2, 0);
  pipeline.ExecuteQuery("INSERT INTO employees VALUES (2, 'Bob', 'Sales', 50000, 25);", 3, 0);
  pipeline.ExecuteQuery("INSERT INTO employees VALUES (3, 'Charlie', 'Engineering', 80000, 35);", 4, 0);
  pipeline.ExecuteQuery("INSERT INTO employees VALUES (4, 'Diana', 'Marketing', 60000, 28);", 5, 0);
  pipeline.ExecuteQuery("INSERT INTO employees VALUES (5, 'Eve', 'Engineering', 75000, 32);", 6, 0);
  pipeline.ExecuteQuery("INSERT INTO employees VALUES (6, 'Frank', 'Sales', 90000, 45);", 7, 0);
  pipeline.ExecuteQuery("INSERT INTO employees VALUES (7, 'Grace', 'Marketing', 55000, 29);", 8, 0);
  pipeline.ExecuteQuery("INSERT INTO employees VALUES (8, 'Henry', 'Engineering', 85000, 38);", 9, 0);

  {
    std::cout << "\nVerifying initial dataset:" << std::endl;
    OutputCapture capture;  // Auto-prints captured output
    pipeline.ExecuteQuery("SELECT * FROM employees;", 10, 0);
    std::string output = capture.GetOutput();
    AssertRowCount(output, 8, "Initial SELECT should return 8 rows");
    AssertContains(output, "Alice", "Dataset should contain Alice");
    AssertContains(output, "Henry", "Dataset should contain Henry");
  }

  // Test 3: CREATE INDEX on department
  PrintTestHeader("Test 3: CREATE INDEX on department");
  {
    OutputCapture capture;  // Auto-prints captured output
    pipeline.ExecuteQuery("CREATE INDEX idx_department ON employees(department);", 11, 0);
    std::string output = capture.GetOutput();
    AssertRegexMatch(output, "Index.*idx_department.*created", "Should create idx_department index");
  }
  
  auto* table_entry = catalog.GetTable("employees");
  {
    AssertTrue(table_entry != nullptr, "Table 'employees' should exist in catalog");
    const auto& indexes = table_entry->GetAllIndexes();
    std::cout << "\nIndexes created: " << indexes.size() << std::endl;
    for (const auto& [name, idx] : indexes) {
      std::cout << "  - " << name << std::endl;
    }
    AssertTrue(indexes.size() == 2, "Should have 2 indices (pk and idx_department) after creating idx_department");
  }

  // Test 4: CREATE INDEX on salary
  PrintTestHeader("Test 4: CREATE INDEX on salary");
  {
    OutputCapture capture;  // Auto-prints captured output
    pipeline.ExecuteQuery("CREATE INDEX idx_salary ON employees(salary);", 12, 0);
    std::string output = capture.GetOutput();
    AssertRegexMatch(output, "Index.*idx_salary.*created", "Should create idx_salary index");
  }
  {
    const auto& indexes = table_entry->GetAllIndexes();
    std::cout << "\nTotal indexes: " << indexes.size() << std::endl;
    AssertTrue(indexes.size() == 3, "Should have 3 indices (pk & idx_dept & idx_salary) after creating idx_salary");
  }

  // Test 5: CREATE composite INDEX
  PrintTestHeader("Test 5: CREATE composite INDEX");
  {
    OutputCapture capture;  // Auto-prints captured output
    pipeline.ExecuteQuery("CREATE INDEX idx_dept_salary ON employees(department, salary);", 13, 0);
    std::string output = capture.GetOutput();
    AssertRegexMatch(output, "Index.*idx_dept_salary.*created", "Should create idx_dept_salary index");
  }
  {
    const auto& indexes = table_entry->GetAllIndexes();
    std::cout << "\nTotal indexes: " << indexes.size() << std::endl;
    AssertTrue(indexes.size() == 4, "Should have 4 indexes after creating composite index");
  }

  // Test 6: INSERT more data and verify index updates
  PrintTestHeader("Test 6: INSERT more data and verify index updates");
  pipeline.ExecuteQuery("INSERT INTO employees VALUES (9, 'Iris', 'Sales', 65000, 27);", 14, 0);
  
  {
    std::cout << "\nVerifying Sales employees:" << std::endl;
    OutputCapture capture;  // Auto-prints captured output
    pipeline.ExecuteQuery("SELECT id, name, salary FROM employees WHERE department = 'Sales';", 15, 0);
    std::string output = capture.GetOutput();
    AssertRowCount(output, 3, "Should have 3 Sales employees");
    AssertContains(output, "Bob", "Sales employees should include Bob");
    AssertContains(output, "Frank", "Sales employees should include Frank");
    AssertContains(output, "Iris", "Sales employees should include Iris");
  }
  
  {
    std::cout << "\nVerifying Engineering employees:" << std::endl;
    OutputCapture capture;  // Auto-prints captured output
    pipeline.ExecuteQuery("SELECT id, name, salary FROM employees WHERE department = 'Engineering';", 15, 0);
    std::string output = capture.GetOutput();
    AssertRowCount(output, 4, "Should have 4 Engineering employees");
    AssertContains(output, "Alice", "Engineering employees should include Alice");
    AssertContains(output, "Charlie", "Engineering employees should include Charlie");
  }

  // Test 7: MVCC with indexes
  PrintTestHeader("Test 7: MVCC with indexes");
  {
    std::cout << "\nState at timestamp 10 (before creating indexes):" << std::endl;
    OutputCapture capture;  // Auto-prints captured output
    pipeline.ExecuteQuery("SELECT id, name, department FROM employees;", 10, 0);
    std::string output = capture.GetOutput();
    AssertRowCount(output, 8, "Timestamp 10 should show 8 rows");
  }
  
  {
    std::cout << "\nState at timestamp 15 (after creating indexes and inserting row 9):" << std::endl;
    OutputCapture capture;  // Auto-prints captured output
    pipeline.ExecuteQuery("SELECT id, name, department FROM employees;", 15, 0);
    std::string output = capture.GetOutput();
    AssertRowCount(output, 9, "Timestamp 15 should show 9 rows");
    AssertContains(output, "Iris", "Timestamp 15 should include newly inserted Iris");
  }

  // Print test summary
  g_test_stats.PrintSummary();
  
  return (g_test_stats.failed > 0) ? 1 : 0;
}
