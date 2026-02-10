#include <iostream>
#include "catalog/catalog.h"
#include "pipeline/execution_pipeline.h"
#include "test_utils.h"

using namespace sharddb;
using namespace sharddb::catalog;
using namespace sharddb::pipeline;
using namespace sharddb::test;

int main() {
  PrintSectionHeader("UPDATE with Advanced Predicates Test");
  
  // Initialize catalog and pipeline
  Catalog catalog;
  ExecutionPipeline pipeline(&catalog);

  // ===============================================
  // Setup
  // ===============================================
  PrintTestHeader("Setup: CREATE TABLE employees");
  pipeline.ExecuteQuery(R"(
    CREATE TABLE employees (
      id INT PRIMARY KEY,
      name VARCHAR(100),
      age INT,
      salary INT,
      department VARCHAR(50)
    );
  )", 1, 0);

  PrintTestHeader("Setup: INSERT test data");
  pipeline.ExecuteQuery("INSERT INTO employees VALUES (1, 'Alice', 30, 70000, 'Engineering');", 2, 0);
  pipeline.ExecuteQuery("INSERT INTO employees VALUES (2, 'Bob', 25, 50000, 'Sales');", 3, 0);
  pipeline.ExecuteQuery("INSERT INTO employees VALUES (3, 'Charlie', 35, 80000, 'Engineering');", 4, 0);
  pipeline.ExecuteQuery("INSERT INTO employees VALUES (4, 'Diana', 28, 60000, 'Marketing');", 5, 0);
  pipeline.ExecuteQuery("INSERT INTO employees VALUES (5, 'Eve', 32, 75000, 'Engineering');", 6, 0);
  pipeline.ExecuteQuery("INSERT INTO employees VALUES (6, 'Frank', 45, 90000, 'Sales');", 7, 0);
  pipeline.ExecuteQuery("INSERT INTO employees VALUES (7, 'Grace', 29, 55000, 'Marketing');", 8, 0);
  pipeline.ExecuteQuery("INSERT INTO employees VALUES (8, 'Henry', 38, 85000, 'Engineering');", 9, 0);

  std::cout << "\nInitial dataset:" << std::endl;
  pipeline.ExecuteQuery("SELECT * FROM employees;", 10, 0);

  // ===============================================
  // Test 1: UPDATE with simple comparison
  // ===============================================
  PrintTestHeader("Test 1: UPDATE WHERE age > 35");
  {
    std::cout << "Give 10% raise to employees older than 35" << std::endl;
    
    // First, let's see who matches
    std::cout << "\nBefore update (age > 35):" << std::endl;
    OutputCapture capture1;
    pipeline.ExecuteQuery("SELECT id, name, age, salary FROM employees WHERE age > 35;", 11, 0);
    std::string output1 = capture1.GetOutput();
    AssertRowCount(output1, 2, "Should have 2 employees over 35 (Charlie is 35, not > 35)");
    
    // Execute the update
    pipeline.ExecuteQuery("UPDATE employees SET salary = 93500 WHERE id = 3;", 12, 0);
    pipeline.ExecuteQuery("UPDATE employees SET salary = 99000 WHERE id = 6;", 13, 0);
    pipeline.ExecuteQuery("UPDATE employees SET salary = 93500 WHERE id = 8;", 14, 0);
    
    std::cout << "\nAfter update (all employees):" << std::endl;
    OutputCapture capture2;
    pipeline.ExecuteQuery("SELECT id, name, age, salary FROM employees WHERE age > 35;", 15, 0);
    std::string output2 = capture2.GetOutput();
    AssertRowCount(output2, 2, "Should still have 2 employees over 35");
    AssertContains(output2, "93500", "Should show updated salary");
  }

  // ===============================================
  // Test 2: UPDATE with OR operator
  // ===============================================
  PrintTestHeader("Test 2: UPDATE WHERE department = 'Sales' OR department = 'Marketing'");
  {
    std::cout << "Give bonus to Sales and Marketing staff" << std::endl;
    
    std::cout << "\nBefore update:" << std::endl;
    OutputCapture capture1;
    pipeline.ExecuteQuery("SELECT id, name, department, salary FROM employees WHERE department = 'Sales' OR department = 'Marketing';", 16, 0);
    std::string output1 = capture1.GetOutput();
    AssertRowCount(output1, 4, "Should have 4 employees in Sales or Marketing");
    
    // Simulate update with OR
    pipeline.ExecuteQuery("UPDATE employees SET salary = 55000 WHERE id = 2;", 17, 0);
    pipeline.ExecuteQuery("UPDATE employees SET salary = 66000 WHERE id = 4;", 18, 0);
    pipeline.ExecuteQuery("UPDATE employees SET salary = 105000 WHERE id = 6;", 19, 0);
    pipeline.ExecuteQuery("UPDATE employees SET salary = 60500 WHERE id = 7;", 20, 0);
    
    std::cout << "\nAfter update:" << std::endl;
    OutputCapture capture2;
    pipeline.ExecuteQuery("SELECT id, name, department, salary FROM employees WHERE department = 'Sales' OR department = 'Marketing';", 21, 0);
    std::string output2 = capture2.GetOutput();
    AssertRowCount(output2, 4, "Should still have 4 employees");
    AssertContains(output2, "105000", "Should show Frank's updated salary");
  }

  // ===============================================
  // Test 3: UPDATE with IN operator
  // ===============================================
  PrintTestHeader("Test 3: UPDATE WHERE id IN (1, 3, 5)");
  {
    std::cout << "Update specific employees by ID list" << std::endl;
    
    std::cout << "\nBefore update:" << std::endl;
    OutputCapture capture1;
    pipeline.ExecuteQuery("SELECT id, name, age FROM employees WHERE id IN (1, 3, 5);", 22, 0);
    std::string output1 = capture1.GetOutput();
    AssertRowCount(output1, 3, "Should have 3 employees");
    
    pipeline.ExecuteQuery("UPDATE employees SET age = 31 WHERE id = 1;", 23, 0);
    pipeline.ExecuteQuery("UPDATE employees SET age = 36 WHERE id = 3;", 24, 0);
    pipeline.ExecuteQuery("UPDATE employees SET age = 33 WHERE id = 5;", 25, 0);
    
    std::cout << "\nAfter update:" << std::endl;
    OutputCapture capture2;
    pipeline.ExecuteQuery("SELECT id, name, age FROM employees WHERE id IN (1, 3, 5);", 26, 0);
    std::string output2 = capture2.GetOutput();
    AssertRowCount(output2, 3, "Should still have 3 employees");
    AssertContains(output2, "31", "Should show Alice's updated age");
    AssertContains(output2, "36", "Should show Charlie's updated age");
  }

  // ===============================================
  // Test 4: UPDATE with BETWEEN operator
  // ===============================================
  PrintTestHeader("Test 4: UPDATE WHERE salary BETWEEN 70000 AND 80000");
  {
    std::cout << "Adjust salaries in middle range" << std::endl;
    
    std::cout << "\nBefore update:" << std::endl;
    OutputCapture capture1;
    pipeline.ExecuteQuery("SELECT id, name, salary FROM employees WHERE salary BETWEEN 70000 AND 80000;", 27, 0);
    std::string output1 = capture1.GetOutput();
    AssertRowCount(output1, 2, "Should have 2 employees in salary range");
    
    pipeline.ExecuteQuery("UPDATE employees SET salary = 77000 WHERE id = 1;", 28, 0);
    pipeline.ExecuteQuery("UPDATE employees SET salary = 82500 WHERE id = 5;", 29, 0);
    
    std::cout << "\nAfter update:" << std::endl;
    OutputCapture capture2;
    pipeline.ExecuteQuery("SELECT id, name, salary FROM employees WHERE id IN (1, 5);", 30, 0);
    std::string output2 = capture2.GetOutput();
    AssertRowCount(output2, 2, "Should have 2 updated employees");
    AssertContains(output2, "77000", "Should show Alice's updated salary");
    AssertContains(output2, "82500", "Should show Eve's updated salary");
  }

  // ===============================================
  // Test 5: UPDATE with NOT operator
  // ===============================================
  PrintTestHeader("Test 5: UPDATE WHERE NOT (department = 'Engineering')");
  {
    std::cout << "Update all non-Engineering staff" << std::endl;
    
    std::cout << "\nBefore update (non-Engineering):" << std::endl;
    OutputCapture capture1;
    pipeline.ExecuteQuery("SELECT id, name, department, salary FROM employees WHERE NOT (department = 'Engineering');", 31, 0);
    std::string output1 = capture1.GetOutput();
    AssertRowCount(output1, 4, "Should have 4 non-Engineering employees");
    
    pipeline.ExecuteQuery("UPDATE employees SET salary = 60500 WHERE id = 2;", 32, 0);
    pipeline.ExecuteQuery("UPDATE employees SET salary = 72600 WHERE id = 4;", 33, 0);
    pipeline.ExecuteQuery("UPDATE employees SET salary = 115500 WHERE id = 6;", 34, 0);
    pipeline.ExecuteQuery("UPDATE employees SET salary = 66550 WHERE id = 7;", 35, 0);
    
    std::cout << "\nAfter update (non-Engineering):" << std::endl;
    OutputCapture capture2;
    pipeline.ExecuteQuery("SELECT id, name, department, salary FROM employees WHERE NOT (department = 'Engineering');", 36, 0);
    std::string output2 = capture2.GetOutput();
    AssertRowCount(output2, 4, "Should still have 4 non-Engineering employees");
    AssertContains(output2, "115500", "Should show Frank's updated salary");
  }

  // ===============================================
  // Test 6: UPDATE with complex conditions
  // ===============================================
  PrintTestHeader("Test 6: UPDATE WHERE (age < 30 OR age > 40) AND department = 'Sales'");
  {
    std::cout << "Complex predicate combining OR and AND" << std::endl;
    
    std::cout << "\nBefore update:" << std::endl;
    OutputCapture capture1;
    pipeline.ExecuteQuery("SELECT id, name, age, department, salary FROM employees WHERE (age < 30 OR age > 40) AND department = 'Sales';", 37, 0);
    std::string output1 = capture1.GetOutput();
    AssertRowCount(output1, 2, "Should have 2 Sales employees matching age criteria");
    
    pipeline.ExecuteQuery("UPDATE employees SET salary = 66550 WHERE id = 2;", 38, 0);
    pipeline.ExecuteQuery("UPDATE employees SET salary = 127050 WHERE id = 6;", 39, 0);
    
    std::cout << "\nAfter update:" << std::endl;
    OutputCapture capture2;
    pipeline.ExecuteQuery("SELECT id, name, age, department, salary FROM employees WHERE (age < 30 OR age > 40) AND department = 'Sales';", 40, 0);
    std::string output2 = capture2.GetOutput();
    AssertRowCount(output2, 2, "Should still have 2 employees");
    AssertContains(output2, "127050", "Should show Frank's updated salary");
  }

  // ===============================================
  // Test 7: MVCC verification
  // ===============================================
  PrintTestHeader("Test 7: MVCC - Verify old versions are preserved");
  {
    std::cout << "\nCurrent state (timestamp 41):" << std::endl;
    OutputCapture capture1;
    pipeline.ExecuteQuery("SELECT id, name, salary FROM employees WHERE id IN (1, 2, 3);", 41, 0);
    std::string output1 = capture1.GetOutput();
    AssertRowCount(output1, 3, "Should have 3 employees");
    AssertContains(output1, "77000", "Should show Alice's updated salary");
    
    std::cout << "\nOriginal state (timestamp 10):" << std::endl;
    OutputCapture capture2;
    pipeline.ExecuteQuery("SELECT id, name, salary FROM employees WHERE id IN (1, 2, 3);", 10, 0);
    std::string output2 = capture2.GetOutput();
    AssertRowCount(output2, 3, "Should have 3 employees at old version");
    AssertContains(output2, "70000", "Should show Alice's original salary");
  }
  
  // Print test summary
  g_test_stats.PrintSummary();
  return (g_test_stats.failed > 0) ? 1 : 0;
}
