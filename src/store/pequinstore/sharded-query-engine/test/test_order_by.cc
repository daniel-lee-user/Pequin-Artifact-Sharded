#include <iostream>
#include "catalog/catalog.h"
#include "pipeline/execution_pipeline.h"
#include "test_utils.h"

using namespace sharddb;
using namespace sharddb::catalog;
using namespace sharddb::pipeline;
using namespace sharddb::test;

int main() {
    PrintSectionHeader("ORDER BY Support Test");
    
    sharddb::catalog::Catalog catalog;
    sharddb::pipeline::ExecutionPipeline pipeline(&catalog);

    // Create users table
    {
        OutputCapture capture;
        pipeline.ExecuteQuery(R"(
            CREATE TABLE users (
                id INT PRIMARY KEY,
                name VARCHAR(50),
                age INT
            );
        )");
        std::string output = capture.GetOutput();
        AssertContains(output, "users", "Should create users table");
    }

    PrintTestHeader("Test 1: INSERT test data");
    pipeline.ExecuteQuery("INSERT INTO users VALUES (1, 'Alice', 30);", 1, 0);
    pipeline.ExecuteQuery("INSERT INTO users VALUES (2, 'Bob', 25);", 2, 0);
    pipeline.ExecuteQuery("INSERT INTO users VALUES (3, 'Charlie', 35);", 3, 0);
    pipeline.ExecuteQuery("INSERT INTO users VALUES (4, 'David', 20);", 4, 0);
    pipeline.ExecuteQuery("INSERT INTO users VALUES (5, 'Eve', 28);", 5, 0);
    AssertTrue(true, "Inserted 5 test rows");

    PrintTestHeader("Test 2: ORDER BY age ASC");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT id, name, age FROM users ORDER BY age ASC;", 6, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "5 row", "Should return 5 rows");
        // Verify ordering by checking if David (age 20) appears before Charlie (age 35)
        size_t david_pos = output.find("David");
        size_t charlie_pos = output.find("Charlie");
        AssertTrue(david_pos < charlie_pos, "David (age 20) should appear before Charlie (age 35) in ASC order");
    }

    PrintTestHeader("Test 3: ORDER BY age DESC");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT id, name, age FROM users ORDER BY age DESC;", 7, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "5 row", "Should return 5 rows");
        // Charlie (35) should appear before David (20) in DESC order
        size_t charlie_pos = output.find("Charlie");
        size_t david_pos = output.find("David");
        AssertTrue(charlie_pos < david_pos, "Charlie (age 35) should appear before David (age 20) in DESC order");
    }

    PrintTestHeader("Test 4: ORDER BY name ASC (VARCHAR column)");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT id, name, age FROM users ORDER BY name ASC;", 8, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "5 row", "Should return 5 rows");
        // Alice should appear before Eve in alphabetical order
        size_t alice_pos = output.find("Alice");
        size_t eve_pos = output.find("Eve");
        AssertTrue(alice_pos < eve_pos, "Alice should appear before Eve in alphabetical order");
    }

    // Create employees table for multi-column ORDER BY
    {
        OutputCapture capture;
        pipeline.ExecuteQuery(R"(
            CREATE TABLE employees (
                id INT PRIMARY KEY,
                department VARCHAR(50),
                salary INT
            );
        )");
        std::string output = capture.GetOutput();
        AssertContains(output, "employees", "Should create employees table");
    }

    PrintTestHeader("Test 5: INSERT employee data");
    pipeline.ExecuteQuery("INSERT INTO employees VALUES (1, 'Engineering', 80000);", 9, 0);
    pipeline.ExecuteQuery("INSERT INTO employees VALUES (2, 'Engineering', 90000);", 10, 0);
    pipeline.ExecuteQuery("INSERT INTO employees VALUES (3, 'Sales', 70000);", 11, 0);
    pipeline.ExecuteQuery("INSERT INTO employees VALUES (4, 'Sales', 75000);", 12, 0);
    pipeline.ExecuteQuery("INSERT INTO employees VALUES (5, 'Marketing', 65000);", 13, 0);
    AssertTrue(true, "Inserted 5 employee rows");

    PrintTestHeader("Test 6: ORDER BY multiple columns (department ASC, salary DESC)");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT id, department, salary FROM employees ORDER BY department ASC, salary DESC;", 14, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "5 row", "Should return 5 rows");
        // Engineering should come first, and within Engineering, 90000 should come before 80000
        size_t eng_90k_pos = output.find("90000");
        size_t eng_80k_pos = output.find("80000");
        AssertTrue(eng_90k_pos < eng_80k_pos, "In Engineering dept, 90000 salary should appear before 80000");
    }

    // Create products table for WHERE with ORDER BY
    {
        OutputCapture capture;
        pipeline.ExecuteQuery(R"(
            CREATE TABLE products (
                id INT PRIMARY KEY,
                name VARCHAR(50),
                price INT
            );
        )");
        std::string output = capture.GetOutput();
        AssertContains(output, "products", "Should create products table");
    }

    PrintTestHeader("Test 7: INSERT product data");
    pipeline.ExecuteQuery("INSERT INTO products VALUES (1, 'Laptop', 1000);", 15, 0);
    pipeline.ExecuteQuery("INSERT INTO products VALUES (2, 'Mouse', 25);", 16, 0);
    pipeline.ExecuteQuery("INSERT INTO products VALUES (3, 'Keyboard', 75);", 17, 0);
    pipeline.ExecuteQuery("INSERT INTO products VALUES (4, 'Monitor', 300);", 18, 0);
    pipeline.ExecuteQuery("INSERT INTO products VALUES (5, 'Headphones', 150);", 19, 0);
    AssertTrue(true, "Inserted 5 product rows");

    PrintTestHeader("Test 8: ORDER BY with WHERE clause");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT id, name, price FROM products WHERE price > 50 ORDER BY price ASC;", 20, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "4 row", "Should return 4 rows (excludes Mouse)");
        AssertContains(output, "Keyboard", "Should include Keyboard");
        AssertNotContains(output, "Mouse", "Should exclude Mouse (price 25)");
        // Keyboard (75) should appear before Laptop (1000)
        size_t keyboard_pos = output.find("Keyboard");
        size_t laptop_pos = output.find("Laptop");
        AssertTrue(keyboard_pos < laptop_pos, "Keyboard (75) should appear before Laptop (1000)");
    }

    // Create scores table for ORDER BY with LIMIT
    {
        OutputCapture capture;
        pipeline.ExecuteQuery(R"(
            CREATE TABLE scores (
                id INT PRIMARY KEY,
                player VARCHAR(50),
                score INT
            );
        )");
        std::string output = capture.GetOutput();
        AssertContains(output, "scores", "Should create scores table");
    }

    PrintTestHeader("Test 9: INSERT score data");
    pipeline.ExecuteQuery("INSERT INTO scores VALUES (1, 'Alice', 85);", 21, 0);
    pipeline.ExecuteQuery("INSERT INTO scores VALUES (2, 'Bob', 92);", 22, 0);
    pipeline.ExecuteQuery("INSERT INTO scores VALUES (3, 'Charlie', 78);", 23, 0);
    pipeline.ExecuteQuery("INSERT INTO scores VALUES (4, 'David', 95);", 24, 0);
    pipeline.ExecuteQuery("INSERT INTO scores VALUES (5, 'Eve', 88);", 25, 0);
    AssertTrue(true, "Inserted 5 score rows");

    PrintTestHeader("Test 10: ORDER BY with LIMIT (top 3 scores)");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT id, player, score FROM scores ORDER BY score DESC LIMIT 3;", 26, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "3 row", "Should return 3 rows");
        AssertContains(output, "David", "Should include David (95)");
        AssertContains(output, "Bob", "Should include Bob (92)");
        AssertContains(output, "Eve", "Should include Eve (88)");
        AssertNotContains(output, "Charlie", "Should not include Charlie (78)");
    }

    // Create rankings table for ORDER BY with LIMIT and OFFSET
    {
        OutputCapture capture;
        pipeline.ExecuteQuery(R"(
            CREATE TABLE rankings (
                id INT PRIMARY KEY,
                team VARCHAR(50),
                points INT
            );
        )");
        std::string output = capture.GetOutput();
        AssertContains(output, "rankings", "Should create rankings table");
    }

    PrintTestHeader("Test 11: INSERT ranking data");
    for (int i = 1; i <= 10; i++) {
        std::string query = "INSERT INTO rankings VALUES (" + std::to_string(i) + 
                           ", 'Team" + std::to_string(i) + "', " + std::to_string(100 - i * 5) + ");";
        pipeline.ExecuteQuery(query, 26 + i, 0);
    }
    AssertTrue(true, "Inserted 10 ranking rows");

    PrintTestHeader("Test 12: ORDER BY with LIMIT and OFFSET");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT id, team, points FROM rankings ORDER BY points DESC LIMIT 3 OFFSET 3;", 37, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "3 row", "Should return 3 rows");
        // Should get ranks 4-6 (points: 85, 80, 75)
        AssertContains(output, "Team4", "Should include Team4");
        AssertContains(output, "Team5", "Should include Team5");
        AssertContains(output, "Team6", "Should include Team6");
    }

    // Create books table for VARCHAR ordering
    {
        OutputCapture capture;
        pipeline.ExecuteQuery(R"(
            CREATE TABLE books (
                id INT PRIMARY KEY,
                title VARCHAR(100),
                pub_year INT
            );
        )");
        std::string output = capture.GetOutput();
        AssertContains(output, "books", "Should create books table");
    }

    PrintTestHeader("Test 13: INSERT book data");
    pipeline.ExecuteQuery("INSERT INTO books VALUES (1, 'Zebra Tales', 2020);", 38, 0);
    pipeline.ExecuteQuery("INSERT INTO books VALUES (2, 'Apple Stories', 2019);", 39, 0);
    pipeline.ExecuteQuery("INSERT INTO books VALUES (3, 'Mountain Climb', 2021);", 40, 0);
    pipeline.ExecuteQuery("INSERT INTO books VALUES (4, 'Beach Adventure', 2018);", 41, 0);
    AssertTrue(true, "Inserted 4 book rows");

    PrintTestHeader("Test 14: ORDER BY VARCHAR column (alphabetical)");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT id, title, pub_year FROM books ORDER BY title ASC;", 42, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "4 row", "Should return 4 rows");
        // Apple Stories should appear before Zebra Tales
        size_t apple_pos = output.find("Apple Stories");
        size_t zebra_pos = output.find("Zebra Tales");
        AssertTrue(apple_pos < zebra_pos, "Apple Stories should appear before Zebra Tales");
    }

    // Create empty table
    {
        OutputCapture capture;
        pipeline.ExecuteQuery(R"(
            CREATE TABLE empty_test (
                id INT PRIMARY KEY,
                value INT
            );
        )");
        std::string output = capture.GetOutput();
        AssertContains(output, "empty_test", "Should create empty_test table");
    }

    PrintTestHeader("Test 15: ORDER BY with empty result set");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT id, value FROM empty_test ORDER BY value ASC;", 43, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "0 row", "Should return 0 rows");
    }

    // Create single row table
    {
        OutputCapture capture;
        pipeline.ExecuteQuery(R"(
            CREATE TABLE single_row (
                id INT PRIMARY KEY,
                data INT
            );
        )");
        std::string output = capture.GetOutput();
        AssertContains(output, "single_row", "Should create single_row table");
    }

    PrintTestHeader("Test 16: INSERT single row");
    pipeline.ExecuteQuery("INSERT INTO single_row VALUES (1, 100);", 44, 0);
    AssertTrue(true, "Inserted single row");

    PrintTestHeader("Test 17: ORDER BY with single row");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT id, data FROM single_row ORDER BY data DESC;", 45, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "1 row", "Should return 1 row");
        AssertContains(output, "100", "Should contain value 100");
    }

    // Create dupes table for duplicate values
    {
        OutputCapture capture;
        pipeline.ExecuteQuery(R"(
            CREATE TABLE dupes (
                id INT PRIMARY KEY,
                category VARCHAR(50),
                value INT
            );
        )");
        std::string output = capture.GetOutput();
        AssertContains(output, "dupes", "Should create dupes table");
    }

    PrintTestHeader("Test 18: INSERT duplicate value data");
    pipeline.ExecuteQuery("INSERT INTO dupes VALUES (1, 'A', 50);", 46, 0);
    pipeline.ExecuteQuery("INSERT INTO dupes VALUES (2, 'B', 50);", 47, 0);
    pipeline.ExecuteQuery("INSERT INTO dupes VALUES (3, 'C', 50);", 48, 0);
    pipeline.ExecuteQuery("INSERT INTO dupes VALUES (4, 'D', 30);", 49, 0);
    pipeline.ExecuteQuery("INSERT INTO dupes VALUES (5, 'E', 30);", 50, 0);
    AssertTrue(true, "Inserted 5 rows with duplicate values");

    PrintTestHeader("Test 19: ORDER BY with duplicate values");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT id, category, value FROM dupes ORDER BY value DESC;", 51, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "5 row", "Should return 5 rows");
        // All 50s should appear before all 30s
        size_t first_50 = output.find("50");
        size_t first_30 = output.find("30");
        AssertTrue(first_50 < first_30, "Value 50 should appear before value 30");
    }

    // Create indexed table for index scan with ORDER BY
    {
        OutputCapture capture;
        pipeline.ExecuteQuery(R"(
            CREATE TABLE indexed (
                id INT PRIMARY KEY,
                amount INT
            );
        )");
        std::string output = capture.GetOutput();
        AssertContains(output, "indexed", "Should create indexed table");
    }

    PrintTestHeader("Test 20: INSERT indexed data");
    pipeline.ExecuteQuery("INSERT INTO indexed VALUES (5, 500);", 52, 0);
    pipeline.ExecuteQuery("INSERT INTO indexed VALUES (2, 200);", 53, 0);
    pipeline.ExecuteQuery("INSERT INTO indexed VALUES (8, 800);", 54, 0);
    pipeline.ExecuteQuery("INSERT INTO indexed VALUES (1, 100);", 55, 0);
    AssertTrue(true, "Inserted 4 rows");

    PrintTestHeader("Test 21: ORDER BY with index scan (WHERE id > 0)");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT id, amount FROM indexed WHERE id > 0 ORDER BY amount DESC;", 56, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "4 row", "Should return 4 rows");
        // 800 should appear before 100
        size_t pos_800 = output.find("800");
        size_t pos_100 = output.find("100");
        AssertTrue(pos_800 < pos_100, "800 should appear before 100 in DESC order");
    }

    // Create complex table
    {
        OutputCapture capture;
        pipeline.ExecuteQuery(R"(
            CREATE TABLE complex (
                id INT PRIMARY KEY,
                category VARCHAR(50),
                price INT,
                quantity INT
            );
        )");
        std::string output = capture.GetOutput();
        AssertContains(output, "complex", "Should create complex table");
    }

    PrintTestHeader("Test 22: INSERT complex data");
    pipeline.ExecuteQuery("INSERT INTO complex VALUES (1, 'Electronics', 100, 5);", 57, 0);
    pipeline.ExecuteQuery("INSERT INTO complex VALUES (2, 'Electronics', 200, 3);", 58, 0);
    pipeline.ExecuteQuery("INSERT INTO complex VALUES (3, 'Books', 30, 10);", 59, 0);
    pipeline.ExecuteQuery("INSERT INTO complex VALUES (4, 'Books', 25, 15);", 60, 0);
    pipeline.ExecuteQuery("INSERT INTO complex VALUES (5, 'Clothing', 50, 8);", 61, 0);
    AssertTrue(true, "Inserted 5 complex rows");

    PrintTestHeader("Test 23: ORDER BY with complex WHERE clause");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT id, category, price, quantity FROM complex WHERE price > 25 AND quantity < 10 ORDER BY price ASC;", 62, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "3 row", "Should return 3 rows");
        // Should get Clothing(50), Electronics(100), Electronics(200) - Books excluded by quantity < 10
        size_t clothing_pos = output.find("Clothing");
        size_t electronics_pos = output.find("Electronics");
        AssertTrue(clothing_pos < electronics_pos, "Clothing (price 50) should appear before Electronics (price 100)");
    }

    // Create rankings2 table for all DESC
    {
        OutputCapture capture;
        pipeline.ExecuteQuery(R"(
            CREATE TABLE rankings2 (
                id INT PRIMARY KEY,
                level INT,
                score INT
            );
        )");
        std::string output = capture.GetOutput();
        AssertContains(output, "rankings2", "Should create rankings2 table");
    }

    PrintTestHeader("Test 24: INSERT rankings2 data");
    pipeline.ExecuteQuery("INSERT INTO rankings2 VALUES (1, 10, 500);", 63, 0);
    pipeline.ExecuteQuery("INSERT INTO rankings2 VALUES (2, 10, 600);", 64, 0);
    pipeline.ExecuteQuery("INSERT INTO rankings2 VALUES (3, 5, 300);", 65, 0);
    pipeline.ExecuteQuery("INSERT INTO rankings2 VALUES (4, 5, 400);", 66, 0);
    AssertTrue(true, "Inserted 4 ranking rows");

    PrintTestHeader("Test 25: ORDER BY multiple columns all DESC");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT id, level, score FROM rankings2 ORDER BY level DESC, score DESC;", 67, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "4 row", "Should return 4 rows");
        // Level 10 with score 600 should be first
        size_t level10_score600 = output.find("600");
        size_t level5_score300 = output.find("300");
        AssertTrue(level10_score600 < level5_score300, "Level 10, score 600 should appear before level 5, score 300");
    }

    g_test_stats.PrintSummary();
    return (g_test_stats.failed > 0) ? 1 : 0;
}
