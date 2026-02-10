#include <iostream>
#include "catalog/catalog.h"
#include "pipeline/execution_pipeline.h"
#include "test_utils.h"

using namespace sharddb;
using namespace sharddb::catalog;
using namespace sharddb::pipeline;
using namespace sharddb::test;

int main() {
  PrintSectionHeader("Advanced Predicate Test Suite - OR, NOT, IN, BETWEEN");
  
  // Initialize catalog and pipeline
  Catalog catalog;
  ExecutionPipeline pipeline(&catalog);

  // ===============================================
  // Setup: CREATE TABLE and INSERT test data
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

  std::cout << "\nInitial dataset (SELECT * FROM employees):" << std::endl;
  pipeline.ExecuteQuery("SELECT * FROM employees;", 10, 0);

  // ===============================================
  // OR OPERATOR TESTS
  // ===============================================
  PrintTestHeader("Test 1: Simple OR - age < 26 OR age > 40");
  {
    std::cout << "Expected: Bob (25), Frank (45)" << std::endl;
    OutputCapture capture;
    pipeline.ExecuteQuery("SELECT name, age FROM employees WHERE age < 26 OR age > 40;", 11, 0);
    std::string output = capture.GetOutput();
    AssertRowCount(output, 2, "Should return 2 employees");
    AssertContains(output, "Bob", "Should include Bob");
    AssertContains(output, "Frank", "Should include Frank");
  }

  PrintTestHeader("Test 2: OR with different columns - salary < 60000 OR age > 35");
  {
    std::cout << "Expected: Bob, Frank, Grace, Henry" << std::endl;
    OutputCapture capture;
    pipeline.ExecuteQuery("SELECT name, salary, age FROM employees WHERE salary < 60000 OR age > 35;", 12, 0);
    std::string output = capture.GetOutput();
    AssertRowCount(output, 4, "Should return 4 employees");
    AssertContains(output, "Bob", "Should include Bob");
    AssertContains(output, "Henry", "Should include Henry");
    AssertContains(output, "Frank", "Should include Frank");
    AssertContains(output, "Grace", "Should include Grace");
  }

  PrintTestHeader("Test 3: Multiple ORs - dept = 'Sales' OR dept = 'Marketing'");
  {
    std::cout << "Expected: Bob, Diana, Frank, Grace" << std::endl;
    OutputCapture capture;
    pipeline.ExecuteQuery("SELECT name, department FROM employees WHERE department = 'Sales' OR department = 'Marketing';", 13, 0);
    std::string output = capture.GetOutput();
    AssertRowCount(output, 4, "Should return 4 employees");
    AssertContains(output, "Bob", "Should include Bob");
    AssertContains(output, "Diana", "Should include Diana");
    AssertContains(output, "Frank", "Should include Frank");
    AssertContains(output, "Grace", "Should include Grace");
  }

  PrintTestHeader("Test 4: OR combined with AND - (age < 30 OR age > 40) AND salary >= 55000");
  {
    std::cout << "Expected: Frank, Grace, Henry" << std::endl;
    OutputCapture capture;
    pipeline.ExecuteQuery("SELECT name, age, salary FROM employees WHERE (age < 30 OR age > 40) AND salary >= 55000;", 14, 0);
    std::string output = capture.GetOutput();
    AssertRowCount(output, 3, "Should return 3 employees");
    AssertContains(output, "Frank", "Should include Frank");
    AssertContains(output, "Diana", "Should include Diana");
    AssertContains(output, "Grace", "Should include Grace");
  }

  // ===============================================
  // NOT OPERATOR TESTS
  // ===============================================
  PrintTestHeader("Test 5: Simple NOT - NOT (department = 'Engineering')");
  {
    std::cout << "Expected: All non-Engineering employees" << std::endl;
    OutputCapture capture;
    pipeline.ExecuteQuery("SELECT name, department FROM employees WHERE NOT (department = 'Engineering');", 15, 0);
    std::string output = capture.GetOutput();
    AssertRowCount(output, 4, "Should return 4 non-Engineering employees");
    AssertContains(output, "Bob", "Should include Bob");
    AssertContains(output, "Diana", "Should include Diana");
  }

  PrintTestHeader("Test 6: NOT with comparison - NOT (age >= 35)");
  {
    std::cout << "Expected: Employees younger than 35" << std::endl;
    OutputCapture capture;
    pipeline.ExecuteQuery("SELECT name, age FROM employees WHERE NOT (age >= 35);", 16, 0);
    std::string output = capture.GetOutput();
    AssertRowCount(output, 5, "Should return 5 employees under 35");
    AssertContains(output, "Alice", "Should include Alice");
    AssertContains(output, "Bob", "Should include Bob");
  }

  PrintTestHeader("Test 7: NOT with AND - NOT (age < 30 AND salary < 60000)");
  {
    std::cout << "Expected: Everyone except Bob and Grace" << std::endl;
    OutputCapture capture;
    pipeline.ExecuteQuery("SELECT name, age, salary FROM employees WHERE NOT (age < 30 AND salary < 60000);", 17, 0);
    std::string output = capture.GetOutput();
    AssertRowCount(output, 6, "Should return 6 employees");
    AssertContains(output, "Alice", "Should include Alice");
    AssertNotContains(output, "Bob", "Should not include Bob");
    AssertNotContains(output, "Grace", "Should not include Grace");
  }

  // ===============================================
  // IN OPERATOR TESTS
  // ===============================================
  PrintTestHeader("Test 8: IN with numbers - id IN (1, 3, 5)");
  {
    std::cout << "Expected: Alice, Charlie, Eve" << std::endl;
    OutputCapture capture;
    pipeline.ExecuteQuery("SELECT name, id FROM employees WHERE id IN (1, 3, 5);", 18, 0);
    std::string output = capture.GetOutput();
    AssertRowCount(output, 3, "Should return 3 employees");
    AssertContains(output, "Alice", "Should include Alice");
    AssertContains(output, "Charlie", "Should include Charlie");
  }

  PrintTestHeader("Test 9: IN with strings - department IN ('Sales', 'Marketing')");
  {
    std::cout << "Expected: Bob, Diana, Frank, Grace" << std::endl;
    OutputCapture capture;
    pipeline.ExecuteQuery("SELECT name, department FROM employees WHERE department IN ('Sales', 'Marketing');", 19, 0);
    std::string output = capture.GetOutput();
    AssertRowCount(output, 4, "Should return 4 employees");
    AssertContains(output, "Bob", "Should include Bob");
    AssertContains(output, "Frank", "Should include Frank");
  }

  PrintTestHeader("Test 10: IN with single value - age IN (30)");
  {
    std::cout << "Expected: Alice" << std::endl;
    OutputCapture capture;
    pipeline.ExecuteQuery("SELECT name, age FROM employees WHERE age IN (30);", 20, 0);
    std::string output = capture.GetOutput();
    AssertRowCount(output, 1, "Should return 1 employee");
    AssertContains(output, "Alice", "Should include Alice");
  }

  PrintTestHeader("Test 11: IN with AND - department IN ('Engineering', 'Sales') AND salary > 70000");
  {
    std::cout << "Expected: Charlie, Eve, Frank, Henry" << std::endl;
    OutputCapture capture;
    pipeline.ExecuteQuery("SELECT name, department, salary FROM employees WHERE department IN ('Engineering', 'Sales') AND salary > 70000;", 21, 0);
    std::string output = capture.GetOutput();
    AssertRowCount(output, 4, "Should return 4 employees");
    AssertContains(output, "Charlie", "Should include Charlie");
    AssertContains(output, "Frank", "Should include Frank");
  }

  // ===============================================
  // BETWEEN OPERATOR TESTS
  // ===============================================
  PrintTestHeader("Test 12: Simple BETWEEN - age BETWEEN 28 AND 35");
  {
    std::cout << "Expected: Alice, Diana, Charlie, Eve, Grace" << std::endl;
    OutputCapture capture;
    pipeline.ExecuteQuery("SELECT name, age FROM employees WHERE age BETWEEN 28 AND 35;", 22, 0);
    std::string output = capture.GetOutput();
    AssertRowCount(output, 5, "Should return 5 employees");
    AssertContains(output, "Alice", "Should include Alice");
    AssertContains(output, "Diana", "Should include Diana");
  }

  PrintTestHeader("Test 13: BETWEEN with salary - salary BETWEEN 60000 AND 80000");
  {
    std::cout << "Expected: Alice, Diana, Eve, Charlie" << std::endl;
    OutputCapture capture;
    pipeline.ExecuteQuery("SELECT name, salary FROM employees WHERE salary BETWEEN 60000 AND 80000;", 23, 0);
    std::string output = capture.GetOutput();
    AssertRowCount(output, 4, "Should return 4 employees");
    AssertContains(output, "Alice", "Should include Alice");
    AssertContains(output, "Charlie", "Should include Charlie");
  }

  PrintTestHeader("Test 14: BETWEEN with AND - age BETWEEN 25 AND 32 AND salary BETWEEN 50000 AND 70000");
  {
    std::cout << "Expected: Alice, Bob, Diana, Grace" << std::endl;
    OutputCapture capture;
    pipeline.ExecuteQuery("SELECT name, age, salary FROM employees WHERE age BETWEEN 25 AND 32 AND salary BETWEEN 50000 AND 70000;", 24, 0);
    std::string output = capture.GetOutput();
    AssertRowCount(output, 4, "Should return 4 employees");
    AssertContains(output, "Alice", "Should include Alice");
    AssertContains(output, "Bob", "Should include Bob");
  }

  PrintTestHeader("Test 15: BETWEEN with boundary values - salary BETWEEN 70000 AND 70000");
  {
    std::cout << "Expected: Alice (exact match)" << std::endl;
    OutputCapture capture;
    pipeline.ExecuteQuery("SELECT name, salary FROM employees WHERE salary BETWEEN 70000 AND 70000;", 25, 0);
    std::string output = capture.GetOutput();
    AssertRowCount(output, 1, "Should return 1 employee");
    AssertContains(output, "Alice", "Should include Alice");
  }

  // ===============================================
  // COMPLEX COMBINATIONS
  // ===============================================
  PrintTestHeader("Test 16: OR with IN - age < 28 OR department IN ('Engineering')");
  {
    std::cout << "Expected: Bob, Alice, Charlie, Eve, Henry" << std::endl;
    OutputCapture capture;
    pipeline.ExecuteQuery("SELECT name, age, department FROM employees WHERE age < 28 OR department IN ('Engineering');", 26, 0);
    std::string output = capture.GetOutput();
    AssertRowCount(output, 5, "Should return 5 employees");
    AssertContains(output, "Bob", "Should include Bob");
    AssertContains(output, "Alice", "Should include Alice");
  }

  PrintTestHeader("Test 17: NOT with IN - NOT (id IN (1, 2, 3))");
  {
    std::cout << "Expected: Diana, Eve, Frank, Grace, Henry (ids 4-8)" << std::endl;
    OutputCapture capture;
    pipeline.ExecuteQuery("SELECT name, id FROM employees WHERE NOT (id IN (1, 2, 3));", 27, 0);
    std::string output = capture.GetOutput();
    AssertRowCount(output, 5, "Should return 5 employees");
    AssertContains(output, "Diana", "Should include Diana");
    AssertNotContains(output, "Alice", "Should not include Alice");
  }

  PrintTestHeader("Test 18: BETWEEN with OR - age BETWEEN 25 AND 30 OR salary BETWEEN 80000 AND 90000");
  {
    std::cout << "Expected: Alice, Bob, Diana, Grace, Charlie, Frank, Henry" << std::endl;
    OutputCapture capture;
    pipeline.ExecuteQuery("SELECT name, age, salary FROM employees WHERE age BETWEEN 25 AND 30 OR salary BETWEEN 80000 AND 90000;", 28, 0);
    std::string output = capture.GetOutput();
    AssertRowCount(output, 7, "Should return 7 employees");
    AssertContains(output, "Alice", "Should include Alice");
    AssertContains(output, "Frank", "Should include Frank");
  }

  PrintTestHeader("Test 19: Complex nested - (age < 30 AND salary > 50000) OR (age > 35 AND department = 'Engineering')");
  {
    std::cout << "Expected: Diana, Grace, Henry (Alice is 30, not < 30)" << std::endl;
    OutputCapture capture;
    pipeline.ExecuteQuery("SELECT name, age, salary, department FROM employees WHERE (age < 30 AND salary > 50000) OR (age > 35 AND department = 'Engineering');", 29, 0);
    std::string output = capture.GetOutput();
    AssertRowCount(output, 3, "Should return 3 employees");
    AssertContains(output, "Diana", "Should include Diana");
    AssertContains(output, "Henry", "Should include Henry");
  }

  PrintTestHeader("Test 20: NOT with BETWEEN - NOT (salary BETWEEN 60000 AND 80000)");
  {
    std::cout << "Expected: Employees with salary < 60000 or > 80000" << std::endl;
    OutputCapture capture;
    pipeline.ExecuteQuery("SELECT name, salary FROM employees WHERE NOT (salary BETWEEN 60000 AND 80000);", 30, 0);
    std::string output = capture.GetOutput();
    AssertRowCount(output, 4, "Should return 4 employees");
    AssertContains(output, "Bob", "Should include Bob");
    AssertContains(output, "Frank", "Should include Frank");
  }

  // ===============================================
  // MVCC with new operators
  // ===============================================
  PrintTestHeader("Test 21: MVCC - OR operator with versioning");
  {
    std::cout << "\nUpdate Alice's age to 50 at timestamp 31:" << std::endl;
    OutputCapture capture1;
    pipeline.ExecuteQuery("UPDATE employees SET age = 50 WHERE id = 1;", 31, 0);
    std::string output1 = capture1.GetOutput();
    AssertContains(output1, "Updated", "Should confirm update");
    
    std::cout << "\nSELECT with OR at timestamp 32 (age < 26 OR age > 45):" << std::endl;
    std::cout << "Expected: Bob (25), Alice (50)" << std::endl;
    OutputCapture capture2;
    pipeline.ExecuteQuery("SELECT name, age FROM employees WHERE age < 26 OR age > 45;", 32, 0);
    std::string output2 = capture2.GetOutput();
    AssertRowCount(output2, 2, "Should return 2 employees at new version");
    AssertContains(output2, "Alice", "Should include Alice with new age");
    AssertContains(output2, "Bob", "Should include Bob");
    
    std::cout << "\nSame query at timestamp 10 (before update):" << std::endl;
    std::cout << "Expected: Bob (25)" << std::endl;
    OutputCapture capture3;
    pipeline.ExecuteQuery("SELECT name, age FROM employees WHERE age < 26 OR age > 45;", 10, 0);
    std::string output3 = capture3.GetOutput();
    AssertRowCount(output3, 1, "Should return 1 employee at old version");
    AssertContains(output3, "Bob", "Should include Bob");
    AssertNotContains(output3, "Frank", "Frank is 45, not > 45");
  }
  
  // Print test summary
  g_test_stats.PrintSummary();
  return (g_test_stats.failed > 0) ? 1 : 0;
}
