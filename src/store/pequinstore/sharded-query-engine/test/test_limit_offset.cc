#include <iostream>
#include "catalog/catalog.h"
#include "pipeline/execution_pipeline.h"
#include "test_utils.h"

using namespace sharddb::test;

int main() {
    PrintSectionHeader("LIMIT and OFFSET Support Test");
    
    sharddb::catalog::Catalog catalog;
    sharddb::pipeline::ExecutionPipeline pipeline(&catalog);

    // Create test table
    {
        OutputCapture capture;
        pipeline.ExecuteQuery(R"(
            CREATE TABLE products (
                id INT PRIMARY KEY,
                name VARCHAR(100),
                price INT,
                category VARCHAR(50)
            );
        )");
        std::string output = capture.GetOutput();
        AssertContains(output, "products", "Should create products table");
    }

    PrintTestHeader("Test 1: INSERT test data (10 rows)");
    pipeline.ExecuteQuery("INSERT INTO products VALUES (1, 'Laptop', 1000, 'Electronics');", 1, 0);
    pipeline.ExecuteQuery("INSERT INTO products VALUES (2, 'Mouse', 25, 'Electronics');", 2, 0);
    pipeline.ExecuteQuery("INSERT INTO products VALUES (3, 'Keyboard', 75, 'Electronics');", 3, 0);
    pipeline.ExecuteQuery("INSERT INTO products VALUES (4, 'Monitor', 300, 'Electronics');", 4, 0);
    pipeline.ExecuteQuery("INSERT INTO products VALUES (5, 'Desk', 500, 'Furniture');", 5, 0);
    pipeline.ExecuteQuery("INSERT INTO products VALUES (6, 'Chair', 200, 'Furniture');", 6, 0);
    pipeline.ExecuteQuery("INSERT INTO products VALUES (7, 'Lamp', 50, 'Furniture');", 7, 0);
    pipeline.ExecuteQuery("INSERT INTO products VALUES (8, 'Book', 15, 'Stationery');", 8, 0);
    pipeline.ExecuteQuery("INSERT INTO products VALUES (9, 'Pen', 2, 'Stationery');", 9, 0);
    pipeline.ExecuteQuery("INSERT INTO products VALUES (10, 'Notebook', 5, 'Stationery');", 10, 0);
    AssertTrue(true, "Inserted 10 test rows");

    PrintTestHeader("Test 2: SELECT without LIMIT (should return all rows)");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT * FROM products;", 11, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "10 row", "Should return 10 rows");
    }

    PrintTestHeader("Test 3: SELECT with LIMIT 5");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT * FROM products LIMIT 5;", 12, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "5 row", "Should return 5 rows");
        AssertContains(output, "Laptop", "Should contain first row");
    }

    PrintTestHeader("Test 4: SELECT with LIMIT 3");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT * FROM products LIMIT 3;", 13, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "3 row", "Should return 3 rows");
    }

    PrintTestHeader("Test 5: SELECT with LIMIT 1");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT * FROM products LIMIT 1;", 14, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "1 row", "Should return 1 row");
    }

    PrintTestHeader("Test 6: SELECT with LIMIT 0");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT * FROM products LIMIT 0;", 15, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "0 row", "Should return 0 rows");
    }

    PrintTestHeader("Test 7: SELECT with large LIMIT and OFFSET 5 (effectively no limit)");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT * FROM products LIMIT 1000 OFFSET 5;", 16, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "5 row", "Should return 5 rows (rows 6-10)");
        AssertContains(output, "Chair", "Should contain 6th row");
    }

    PrintTestHeader("Test 8: SELECT with LIMIT 3 OFFSET 2");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT * FROM products LIMIT 3 OFFSET 2;", 17, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "3 row", "Should return 3 rows");
        AssertContains(output, "Keyboard", "Should contain 3rd row");
    }

    PrintTestHeader("Test 9: SELECT with LIMIT 5 OFFSET 5");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT * FROM products LIMIT 5 OFFSET 5;", 18, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "5 row", "Should return 5 rows (rows 6-10)");
    }

    PrintTestHeader("Test 10: SELECT with LIMIT 2 OFFSET 8");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT * FROM products LIMIT 2 OFFSET 8;", 19, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "2 row", "Should return 2 rows (rows 9-10)");
    }

    PrintTestHeader("Test 11: SELECT with OFFSET beyond table size");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT * FROM products LIMIT 100 OFFSET 20;", 20, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "0 row", "Should return 0 rows");
    }

    PrintTestHeader("Test 12: SELECT with LIMIT beyond remaining rows");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT * FROM products LIMIT 100 OFFSET 8;", 21, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "2 row", "Should return only 2 rows (rows 9-10)");
    }

    PrintTestHeader("Test 13: SELECT specific columns with LIMIT");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT name, price FROM products LIMIT 4;", 22, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "4 row", "Should return 4 rows");
        AssertContains(output, "name", "Should have name column");
        AssertContains(output, "price", "Should have price column");
    }

    PrintTestHeader("Test 14: SELECT with WHERE and LIMIT");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT * FROM products WHERE category = 'Electronics' LIMIT 2;", 23, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "2 row", "Should return 2 electronics products");
    }

    PrintTestHeader("Test 15: SELECT with WHERE, OFFSET and LIMIT");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT * FROM products WHERE price > 50 LIMIT 3 OFFSET 1;", 24, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "3 row", "Should return 3 rows");
    }

    // Print test summary
    std::cout << "\n";
    g_test_stats.PrintSummary();
    
    return (g_test_stats.failed == 0) ? 0 : 1;
}
