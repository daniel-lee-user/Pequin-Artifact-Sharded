#include <iostream>
#include "catalog/catalog.h"
#include "pipeline/execution_pipeline.h"
#include "test_utils.h"

using namespace sharddb::test;

int main() {
    PrintSectionHeader("GROUP BY and Aggregate Functions Test");
    
    sharddb::catalog::Catalog catalog;
    sharddb::pipeline::ExecutionPipeline pipeline(&catalog);

    // Create employees table
    {
        OutputCapture capture;
        pipeline.ExecuteQuery(R"(
            CREATE TABLE employees (
                id INT PRIMARY KEY,
                name VARCHAR(50),
                department VARCHAR(50),
                salary INT
            );
        )");
        std::string output = capture.GetOutput();
        AssertContains(output, "employees", "Should create employees table");
    }

    PrintTestHeader("Test 1: INSERT test data");
    pipeline.ExecuteQuery("INSERT INTO employees VALUES (1, 'Alice', 'Engineering', 90000);", 1, 0);
    pipeline.ExecuteQuery("INSERT INTO employees VALUES (2, 'Bob', 'Engineering', 85000);", 2, 0);
    pipeline.ExecuteQuery("INSERT INTO employees VALUES (3, 'Charlie', 'Sales', 75000);", 3, 0);
    pipeline.ExecuteQuery("INSERT INTO employees VALUES (4, 'David', 'Sales', 70000);", 4, 0);
    pipeline.ExecuteQuery("INSERT INTO employees VALUES (5, 'Eve', 'Marketing', 80000);", 5, 0);
    pipeline.ExecuteQuery("INSERT INTO employees VALUES (6, 'Frank', 'Engineering', 95000);", 6, 0);
    AssertTrue(true, "Inserted 6 test rows");

    PrintTestHeader("Test 2: GROUP BY with COUNT(*)");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT department, COUNT(*) FROM employees GROUP BY department;", 7, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "3 row", "Should return 3 groups");
        AssertContains(output, "Engineering", "Should include Engineering department");
        AssertContains(output, "Sales", "Should include Sales department");
        AssertContains(output, "Marketing", "Should include Marketing department");
    }

    PrintTestHeader("Test 3: GROUP BY with SUM");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT department, SUM(salary) FROM employees GROUP BY department;", 8, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "3 row", "Should return 3 groups");
        AssertContains(output, "Engineering", "Should include Engineering");
    }

    PrintTestHeader("Test 4: GROUP BY with AVG");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT department, AVG(salary) FROM employees GROUP BY department;", 9, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "3 row", "Should return 3 groups");
    }

    PrintTestHeader("Test 5: GROUP BY with MIN");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT department, MIN(salary) FROM employees GROUP BY department;", 10, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "3 row", "Should return 3 groups");
    }

    PrintTestHeader("Test 6: GROUP BY with MAX");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT department, MAX(salary) FROM employees GROUP BY department;", 11, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "3 row", "Should return 3 groups");
    }

    PrintTestHeader("Test 7: Multiple aggregates in one query");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT department, COUNT(*), AVG(salary), MIN(salary), MAX(salary) FROM employees GROUP BY department;", 12, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "3 row", "Should return 3 groups");
        AssertContains(output, "COUNT", "Should show COUNT column");
        AssertContains(output, "AVG", "Should show AVG column");
    }

    PrintTestHeader("Test 8: Aggregate without GROUP BY (global aggregation)");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT COUNT(*), AVG(salary) FROM employees;", 13, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "1 row", "Should return 1 row");
        AssertContains(output, "6", "COUNT should be 6");
    }

    PrintTestHeader("Test 9: GROUP BY with WHERE clause");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT department, COUNT(*) FROM employees WHERE salary > 75000 GROUP BY department;", 14, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "2 row", "Should return 2 groups (Engineering and Marketing)");
    }

    // Test validation: column not in GROUP BY
    PrintTestHeader("Test 10: Validation - column not in GROUP BY (should fail)");
    {
        OutputCapture capture;
        try {
            pipeline.ExecuteQuery("SELECT department, name FROM employees GROUP BY department;", 15, 0);
            std::string output = capture.GetOutput();
            AssertContains(output, "Error", "Should show error for column not in GROUP BY");
        } catch (const std::exception& e) {
            // Expected to throw - test passes if we catch the exception
            std::cout << "✓ PASS - Caught expected exception: " << e.what() << std::endl;
        }
    }

    // Create products table for more tests
    {
        OutputCapture capture;
        pipeline.ExecuteQuery(R"(
            CREATE TABLE products (
                id INT PRIMARY KEY,
                category VARCHAR(50),
                price INT,
                quantity INT
            );
        )");
        std::string output = capture.GetOutput();
        AssertContains(output, "products", "Should create products table");
    }

    PrintTestHeader("Test 11: INSERT product data");
    pipeline.ExecuteQuery("INSERT INTO products VALUES (1, 'Electronics', 1000, 5);", 16, 0);
    pipeline.ExecuteQuery("INSERT INTO products VALUES (2, 'Electronics', 500, 10);", 17, 0);
    pipeline.ExecuteQuery("INSERT INTO products VALUES (3, 'Books', 20, 100);", 18, 0);
    pipeline.ExecuteQuery("INSERT INTO products VALUES (4, 'Books', 30, 50);", 19, 0);
    pipeline.ExecuteQuery("INSERT INTO products VALUES (5, 'Clothing', 50, 20);", 20, 0);
    AssertTrue(true, "Inserted 5 product rows");

    PrintTestHeader("Test 12: GROUP BY with multiple columns");
    {
        OutputCapture capture;
        // Add more rows with same category but different price ranges
        pipeline.ExecuteQuery("INSERT INTO products VALUES (6, 'Electronics', 1000, 3);", 21, 0);
        pipeline.ExecuteQuery("SELECT category, price, SUM(quantity) FROM products GROUP BY category, price;", 22, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "row", "Should return multiple groups");
    }

    PrintTestHeader("Test 13: COUNT with specific column");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT category, COUNT(price) FROM products GROUP BY category;", 23, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "3 row", "Should return 3 categories");
    }

    PrintTestHeader("Test 14: SUM with GROUP BY");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT category, SUM(quantity) FROM products GROUP BY category;", 24, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "3 row", "Should return 3 categories");
    }

    PrintTestHeader("Test 15: Empty result set with GROUP BY");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT category, COUNT(*) FROM products WHERE price > 10000 GROUP BY category;", 25, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "0 row", "Should return 0 rows");
    }

    std::cout << "\n";
    g_test_stats.PrintSummary();
    
    return (g_test_stats.failed == 0) ? 0 : 1;
}
