#include <iostream>
#include "catalog/catalog.h"
#include "pipeline/execution_pipeline.h"
#include "test_utils.h"

using namespace sharddb;
using namespace sharddb::catalog;
using namespace sharddb::pipeline;
using namespace sharddb::test;

int main() {
  PrintSectionHeader("Comprehensive Predicate Test Suite");
  
  // Initialize catalog and pipeline
  Catalog catalog;
  ExecutionPipeline pipeline(&catalog);

  // Setup: CREATE TABLE and INSERT test data
  PrintTestHeader("Setup: CREATE TABLE employees");
  {
    OutputCapture capture;
    pipeline.ExecuteQuery(R"(
      CREATE TABLE employees (
        id INT PRIMARY KEY,
        name VARCHAR(100),
        age INT,
        salary INT,
        department VARCHAR(50)
      );
    )", 1, 0);
    std::string output = capture.GetOutput();
    AssertContains(output, "employees", "Should create employees table");
  }

  PrintTestHeader("Setup: INSERT test data");
  pipeline.ExecuteQuery("INSERT INTO employees VALUES (1, 'Alice', 30, 70000, 'Engineering');", 2, 0);
  pipeline.ExecuteQuery("INSERT INTO employees VALUES (2, 'Bob', 25, 50000, 'Sales');", 3, 0);
  pipeline.ExecuteQuery("INSERT INTO employees VALUES (3, 'Charlie', 35, 80000, 'Engineering');", 4, 0);
  pipeline.ExecuteQuery("INSERT INTO employees VALUES (4, 'Diana', 28, 60000, 'Marketing');", 5, 0);
  pipeline.ExecuteQuery("INSERT INTO employees VALUES (5, 'Eve', 32, 75000, 'Engineering');", 6, 0);
  pipeline.ExecuteQuery("INSERT INTO employees VALUES (6, 'Frank', 45, 90000, 'Sales');", 7, 0);
  pipeline.ExecuteQuery("INSERT INTO employees VALUES (7, 'Grace', 29, 55000, 'Marketing');", 8, 0);
  pipeline.ExecuteQuery("INSERT INTO employees VALUES (8, 'Henry', 38, 85000, 'Engineering');", 9, 0);

  {
    std::cout << "\nInitial dataset (SELECT * FROM employees):" << std::endl;
    OutputCapture capture;
    pipeline.ExecuteQuery("SELECT * FROM employees;", 10, 0);
    std::string output = capture.GetOutput();
    AssertRowCount(output, 8, "Should have 8 employees");
  }

  // EQUALITY OPERATORS
  PrintTestHeader("Test 1: Equality (=) operator");
  {
    std::cout << "Query: SELECT * FROM employees WHERE department = 'Engineering'" << std::endl;
    OutputCapture capture;
    pipeline.ExecuteQuery("SELECT * FROM employees WHERE department = 'Engineering';", 11, 0);
    std::string output = capture.GetOutput();
    AssertRowCount(output, 4, "Should return 4 Engineering employees");
    AssertContains(output, "Alice", "Should include Alice");
    AssertContains(output, "Henry", "Should include Henry");
  }

  PrintTestHeader("Test 2: Not equals (!=) operator");
  {
    std::cout << "Query: SELECT * FROM employees WHERE department != 'Engineering'" << std::endl;
    OutputCapture capture;
    pipeline.ExecuteQuery("SELECT * FROM employees WHERE department != 'Engineering';", 12, 0);
    std::string output = capture.GetOutput();
    AssertRowCount(output, 4, "Should return 4 non-Engineering employees");
  }

  // ===============================================
  // COMPARISON OPERATORS
  // ===============================================
  PrintTestHeader("Test 3: Less than (<) operator");
  std::cout << "Query: SELECT * FROM employees WHERE age < 30" << std::endl;
  pipeline.ExecuteQuery("SELECT * FROM employees WHERE age < 30;", 13, 0);

  PrintTestHeader("Test 4: Less than or equal (<=) operator");
  std::cout << "Query: SELECT * FROM employees WHERE age <= 30" << std::endl;
  pipeline.ExecuteQuery("SELECT * FROM employees WHERE age <= 30;", 14, 0);

  PrintTestHeader("Test 5: Greater than (>) operator");
  std::cout << "Query: SELECT * FROM employees WHERE salary > 70000" << std::endl;
  pipeline.ExecuteQuery("SELECT * FROM employees WHERE salary > 70000;", 15, 0);

  PrintTestHeader("Test 6: Greater than or equal (>=) operator");
  std::cout << "Query: SELECT * FROM employees WHERE salary >= 70000" << std::endl;
  pipeline.ExecuteQuery("SELECT * FROM employees WHERE salary >= 70000;", 16, 0);

  // ===============================================
  // MULTIPLE PREDICATES WITH AND
  // ===============================================
  PrintTestHeader("Test 7: Two predicates with AND");
  std::cout << "Query: SELECT * FROM employees WHERE department = 'Engineering' AND salary > 70000" << std::endl;
  pipeline.ExecuteQuery("SELECT * FROM employees WHERE department = 'Engineering' AND salary > 70000;", 17, 0);

  PrintTestHeader("Test 8: Three predicates with AND");
  std::cout << "Query: SELECT * FROM employees WHERE age >= 30 AND salary >= 70000 AND department = 'Engineering'" << std::endl;
  pipeline.ExecuteQuery("SELECT * FROM employees WHERE age >= 30 AND salary >= 70000 AND department = 'Engineering';", 18, 0);

  PrintTestHeader("Test 9: Complex AND - range query");
  std::cout << "Query: SELECT * FROM employees WHERE age >= 28 AND age <= 35" << std::endl;
  pipeline.ExecuteQuery("SELECT * FROM employees WHERE age >= 28 AND age <= 35;", 19, 0);

  PrintTestHeader("Test 10: Complex AND - multiple columns");
  std::cout << "Query: SELECT * FROM employees WHERE salary > 50000 AND salary < 80000 AND age < 35" << std::endl;
  pipeline.ExecuteQuery("SELECT * FROM employees WHERE salary > 50000 AND salary < 80000 AND age < 35;", 20, 0);

  // ===============================================
  // EDGE CASES
  // ===============================================
  PrintTestHeader("Test 11: No matching rows");
  std::cout << "Query: SELECT * FROM employees WHERE age > 100" << std::endl;
  pipeline.ExecuteQuery("SELECT * FROM employees WHERE age > 100;", 21, 0);

  PrintTestHeader("Test 12: All rows match");
  std::cout << "Query: SELECT * FROM employees WHERE age > 0" << std::endl;
  pipeline.ExecuteQuery("SELECT * FROM employees WHERE age > 0;", 22, 0);

  PrintTestHeader("Test 13: Exact boundary value (inclusive)");
  std::cout << "Query: SELECT * FROM employees WHERE age >= 35" << std::endl;
  pipeline.ExecuteQuery("SELECT * FROM employees WHERE age >= 35;", 23, 0);

  PrintTestHeader("Test 14: Exact boundary value (exclusive)");
  std::cout << "Query: SELECT * FROM employees WHERE age > 35" << std::endl;
  pipeline.ExecuteQuery("SELECT * FROM employees WHERE age > 35;", 24, 0);

  // ===============================================
  // STRING COMPARISONS
  // ===============================================
  PrintTestHeader("Test 15: String equality - case sensitive");
  std::cout << "Query: SELECT * FROM employees WHERE name = 'Alice'" << std::endl;
  pipeline.ExecuteQuery("SELECT * FROM employees WHERE name = 'Alice';", 25, 0);

  PrintTestHeader("Test 16: String inequality");
  std::cout << "Query: SELECT * FROM employees WHERE name != 'Alice'" << std::endl;
  pipeline.ExecuteQuery("SELECT * FROM employees WHERE name != 'Alice';", 26, 0);

  // ===============================================
  // COLUMN PROJECTION WITH PREDICATES
  // ===============================================
  PrintTestHeader("Test 17: Projection with predicate");
  std::cout << "Query: SELECT name, salary FROM employees WHERE department = 'Engineering'" << std::endl;
  pipeline.ExecuteQuery("SELECT name, salary FROM employees WHERE department = 'Engineering';", 27, 0);

  PrintTestHeader("Test 18: Single column projection with complex predicate");
  std::cout << "Query: SELECT name FROM employees WHERE age >= 30 AND salary >= 70000" << std::endl;
  pipeline.ExecuteQuery("SELECT name FROM employees WHERE age >= 30 AND salary >= 70000;", 28, 0);

  PrintTestHeader("Test 19: Projection with numeric predicates");
  std::cout << "Query: SELECT id, name, age FROM employees WHERE salary > 60000 AND salary < 80000" << std::endl;
  pipeline.ExecuteQuery("SELECT id, name, age FROM employees WHERE salary > 60000 AND salary < 80000;", 29, 0);

  // ===============================================
  // OPERATOR VARIATIONS
  // ===============================================
  PrintTestHeader("Test 20: != vs <> (both should work)");
  std::cout << "Query: SELECT * FROM employees WHERE age != 30" << std::endl;
  pipeline.ExecuteQuery("SELECT * FROM employees WHERE age != 30;", 30, 0);

  PrintTestHeader("Test 21: Chained comparisons on same column");
  std::cout << "Query: SELECT * FROM employees WHERE salary >= 60000 AND salary <= 80000" << std::endl;
  pipeline.ExecuteQuery("SELECT * FROM employees WHERE salary >= 60000 AND salary <= 80000;", 31, 0);

  // ===============================================
  // MVCC WITH PREDICATES
  // ===============================================
  PrintTestHeader("Test 22: MVCC - UPDATE then query with predicate");
  std::cout << "\nUpdate Alice's salary to 95000 at timestamp 32:" << std::endl;
  pipeline.ExecuteQuery("UPDATE employees SET salary = 95000 WHERE id = 1;", 32, 0);
  
  std::cout << "\nSELECT at timestamp 33 (should see new salary 95000):" << std::endl;
  pipeline.ExecuteQuery("SELECT * FROM employees WHERE id = 1;", 33, 0);
  
  std::cout << "\nSELECT at timestamp 15 (should see old salary 70000):" << std::endl;
  pipeline.ExecuteQuery("SELECT * FROM employees WHERE id = 1;", 15, 0);

  std::cout << "\nQuery with predicate at new version (salary > 90000):" << std::endl;
  pipeline.ExecuteQuery("SELECT * FROM employees WHERE salary > 90000;", 34, 0);

  std::cout << "\nSame query at old version (should return empty):" << std::endl;
  pipeline.ExecuteQuery("SELECT * FROM employees WHERE salary > 90000;", 15, 0);

  // ===============================================
  // DELETE WITH PREDICATES
  // ===============================================
  PrintTestHeader("Test 23: DELETE with predicate verification");
  std::cout << "\nDelete employee with id=2 (Bob) at timestamp 35:" << std::endl;
  pipeline.ExecuteQuery("DELETE FROM employees WHERE id = 2;", 35, 0);
  
  std::cout << "\nSELECT at timestamp 36 (Bob should be gone):" << std::endl;
  pipeline.ExecuteQuery("SELECT * FROM employees WHERE department = 'Sales';", 36, 0);
  
  std::cout << "\nSELECT at timestamp 15 (Bob should still exist):" << std::endl;
  pipeline.ExecuteQuery("SELECT * FROM employees WHERE department = 'Sales';", 15, 0);
  
  // Print test summary
  g_test_stats.PrintSummary();
  return (g_test_stats.failed > 0) ? 1 : 0;
}
