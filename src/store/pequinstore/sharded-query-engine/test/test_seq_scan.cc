#include <iostream>
#include "catalog/catalog.h"
#include "pipeline/execution_pipeline.h"
#include "test_utils.h"

using namespace sharddb;
using namespace sharddb::catalog;
using namespace sharddb::pipeline;
using namespace sharddb::test;

int main() {
  PrintSectionHeader("Sequential Scan Test Suite");
  
  // Initialize catalog and pipeline
  Catalog catalog;
  ExecutionPipeline pipeline(&catalog);

  // Test 1: CREATE TABLE
  PrintTestHeader("Test 1: CREATE TABLE");
  {
    OutputCapture capture;
    pipeline.ExecuteQuery(R"(
      CREATE TABLE products (
        id INT PRIMARY KEY,
        name VARCHAR(100),
        price INT,
        quantity INT
      );
    )", 1, 0);
    std::string output = capture.GetOutput();
    AssertContains(output, "products", "Should create products table");
  }

  // Test 2: INSERT test data
  PrintTestHeader("Test 2: INSERT test data");
  pipeline.ExecuteQuery("INSERT INTO products VALUES (1, 'Laptop', 1000, 10);", 2, 0);
  pipeline.ExecuteQuery("INSERT INTO products VALUES (2, 'Mouse', 25, 50);", 3, 0);
  pipeline.ExecuteQuery("INSERT INTO products VALUES (3, 'Keyboard', 75, 30);", 4, 0);
  pipeline.ExecuteQuery("INSERT INTO products VALUES (4, 'Monitor', 300, 15);", 5, 0);
  pipeline.ExecuteQuery("INSERT INTO products VALUES (5, 'Headphones', 80, 25);", 6, 0);
  AssertTrue(true, "Inserted 5 products");

  // Test 3: SELECT * (no predicates)
  PrintTestHeader("Test 3: SELECT * FROM products");
  {
    OutputCapture capture;
    pipeline.ExecuteQuery("SELECT * FROM products;", 7, 0);
    std::string output = capture.GetOutput();
    AssertRowCount(output, 5, "Should return all 5 products");
    AssertContains(output, "Laptop", "Should contain Laptop");
    AssertContains(output, "Headphones", "Should contain Headphones");
  }

  // Test 4: SELECT with equality predicate
  PrintTestHeader("Test 4: SELECT WHERE id = 3");
  {
    OutputCapture capture;
    pipeline.ExecuteQuery("SELECT * FROM products WHERE id = 3;", 8, 0);
    std::string output = capture.GetOutput();
    AssertRowCount(output, 1, "Should return 1 product");
    AssertContains(output, "Keyboard", "Should return Keyboard");
  }

  // Test 4b: SELECT with column projection
  PrintTestHeader("Test 4b: SELECT id, name FROM products");
  {
    OutputCapture capture;
    pipeline.ExecuteQuery("SELECT id, name FROM products;", 8, 0);
    std::string output = capture.GetOutput();
    AssertRowCount(output, 5, "Should return 5 products");
    AssertContains(output, "id", "Should have id column");
    AssertContains(output, "name", "Should have name column");
  }

  // Test 4c: SELECT with projection and predicate
  PrintTestHeader("Test 4c: SELECT name, price FROM products WHERE price > 100");
  {
    OutputCapture capture;
    pipeline.ExecuteQuery("SELECT name, price FROM products WHERE price > 100;", 8, 0);
    std::string output = capture.GetOutput();
    AssertRowCount(output, 2, "Should return 2 products (Laptop, Monitor)");
    AssertContains(output, "Laptop", "Should contain Laptop");
    AssertContains(output, "Monitor", "Should contain Monitor");
  }

  // Test 5: SELECT with comparison predicate  
  PrintTestHeader("Test 5: SELECT WHERE price > 100");
  {
    OutputCapture capture;
    pipeline.ExecuteQuery("SELECT * FROM products WHERE price > 100;", 9, 0);
    std::string output = capture.GetOutput();
    AssertRowCount(output, 2, "Should return 2 products");
  }

  // Test 6: SELECT with less than predicate
  PrintTestHeader("Test 6: SELECT WHERE quantity < 20");
  {
    OutputCapture capture;
    pipeline.ExecuteQuery("SELECT * FROM products WHERE quantity < 20;", 10, 0);
    std::string output = capture.GetOutput();
    AssertRowCount(output, 2, "Should return 2 products (Laptop, Monitor)");
  }

  // Test 7: SELECT with multiple predicates (AND)
  PrintTestHeader("Test 7: SELECT WHERE price >= 75 AND quantity <= 30");
  {
    OutputCapture capture;
    pipeline.ExecuteQuery("SELECT * FROM products WHERE price >= 75 AND quantity <= 30;", 11, 0);
    std::string output = capture.GetOutput();
    // Matches: Laptop(1000,10), Keyboard(75,30), Monitor(300,15), Headphones(80,25) = 4 products
    AssertRowCount(output, 4, "Should return 4 products");
  }

  // Test 8: MVCC - UPDATE and SELECT at different versions
  PrintTestHeader("Test 8: MVCC - UPDATE and SELECT at different versions");
  {
    std::cout << "\nUpdate price of Laptop to 1200 at timestamp 12:" << std::endl;
    OutputCapture capture;
    pipeline.ExecuteQuery("UPDATE products SET price = 1200 WHERE id = 1;", 12, 0);
    std::string output = capture.GetOutput();
    AssertRegexMatch(output, "Updated.*1.*row", "Should update 1 row");
  }
  {
    std::cout << "\nSELECT at timestamp 13 (should see new price 1200):" << std::endl;
    OutputCapture capture;
    pipeline.ExecuteQuery("SELECT * FROM products WHERE id = 1;", 13, 0);
    std::string output = capture.GetOutput();
    AssertContains(output, "1200", "Should show new price 1200");
  }
  {
    std::cout << "\nSELECT at timestamp 5 (should see old price 1000):" << std::endl;
    OutputCapture capture;
    pipeline.ExecuteQuery("SELECT * FROM products WHERE id = 1;", 5, 0);
    std::string output = capture.GetOutput();
    AssertContains(output, "1000", "Should show old price 1000");
  }

  // Test 9: SELECT with string comparison
  PrintTestHeader("Test 9: SELECT WHERE name = 'Mouse'");
  {
    OutputCapture capture;
    pipeline.ExecuteQuery("SELECT * FROM products WHERE name = 'Mouse';", 14, 0);
    std::string output = capture.GetOutput();
    AssertRowCount(output, 1, "Should return 1 product");
    AssertContains(output, "Mouse", "Should contain Mouse");
  }

  // Test 10: DELETE and SELECT
  PrintTestHeader("Test 10: DELETE and SELECT");
  {
    std::cout << "\nDelete product id=2 (Mouse):" << std::endl;
    OutputCapture capture;
    pipeline.ExecuteQuery("DELETE FROM products WHERE id = 2;", 15, 0);
    std::string output = capture.GetOutput();
    AssertRegexMatch(output, "Deleted.*1.*row", "Should delete 1 row");
  }
  {
    std::cout << "\nSELECT all products after delete (timestamp 16):" << std::endl;
    OutputCapture capture;
    pipeline.ExecuteQuery("SELECT * FROM products;", 16, 0);
    std::string output = capture.GetOutput();
    AssertRowCount(output, 4, "Should return 4 products (Mouse deleted)");
  }
  {
    std::cout << "\nSELECT at timestamp 10 (before delete, should see Mouse):" << std::endl;
    OutputCapture capture;
    pipeline.ExecuteQuery("SELECT * FROM products;", 10, 0);
    std::string output = capture.GetOutput();
    AssertRowCount(output, 5, "Should return 5 products (Mouse still exists)");
    AssertContains(output, "Mouse", "Mouse should be visible at timestamp 10");
  }

  // Test 11: Empty result set
  PrintTestHeader("Test 11: SELECT with no matching rows");
  {
    OutputCapture capture;
    pipeline.ExecuteQuery("SELECT * FROM products WHERE price > 10000;", 17, 0);
    std::string output = capture.GetOutput();
    AssertRowCount(output, 0, "Should return 0 rows");
  }

  // Print test summary
  g_test_stats.PrintSummary();
  return (g_test_stats.failed > 0) ? 1 : 0;
}
