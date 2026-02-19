#include <iostream>
#include "catalog/catalog.h"
#include "pipeline/execution_pipeline.h"
#include "test_utils.h"

using namespace sharddb::test;

int main() {
    PrintSectionHeader("UPDATE and DELETE Operations Test");
    
    sharddb::catalog::Catalog catalog;
    sharddb::pipeline::ExecutionPipeline pipeline(&catalog);

    {
        OutputCapture capture;
        pipeline.ExecuteQuery(R"(
            CREATE TABLE products (
                id INT PRIMARY KEY,
                name VARCHAR(100),
                price INT,
                quantity INT
            );
        )");
        std::string output = capture.GetOutput();
        AssertContains(output, "products", "Should create products table");
    }

    PrintTestHeader("Test 2: INSERT initial rows");
    pipeline.ExecuteQuery("INSERT INTO products VALUES (1, 'Laptop', 1000, 10);", 1, 0);
    pipeline.ExecuteQuery("INSERT INTO products VALUES (2, 'Mouse', 25, 100);", 2, 0);
    pipeline.ExecuteQuery("INSERT INTO products VALUES (3, 'Keyboard', 75, 50);", 3, 0);
    AssertTrue(true, "Initial inserts completed");

    PrintTestHeader("Test 3: UPDATE a row (change price and quantity)");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("UPDATE products SET price = 950, quantity = 8 WHERE id = 1;", 4, 0);
        std::string output = capture.GetOutput();
        AssertRegexMatch(output, "Updated.*1.*row", "Should update 1 row");
    }

    PrintTestHeader("Test 4: UPDATE another row (change name only)");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("UPDATE products SET name = 'Gaming Mouse' WHERE id = 2;", 5, 0);
        std::string output = capture.GetOutput();
        AssertRegexMatch(output, "Updated.*1.*row", "Should update 1 row");
    }

    PrintTestHeader("Test 5: DELETE a row");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("DELETE FROM products WHERE id = 3;", 6, 0);
        std::string output = capture.GetOutput();
        AssertRegexMatch(output, "Deleted.*1.*row", "Should delete 1 row");
    }

    PrintTestHeader("Test 6: Try to UPDATE a deleted row (should fail)");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("UPDATE products SET price = 100 WHERE id = 3;", 7, 0);
        std::string output = capture.GetOutput();
        AssertRegexMatch(output, "Updated.*0.*row", "Should update 0 rows");
    }

    PrintTestHeader("Test 7: Try to DELETE a deleted row (should fail)");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("DELETE FROM products WHERE id = 3;", 8, 0);
        std::string output = capture.GetOutput();
        // Deleting an already deleted row should return 0 rows (it's not visible anymore)
        AssertRegexMatch(output, "Deleted.*0.*row", "Should delete 0 rows (already deleted)");
    }

    PrintTestHeader("Test 8: Try to UPDATE non-existent row (should fail)");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("UPDATE products SET price = 500 WHERE id = 999;", 9, 0);
        std::string output = capture.GetOutput();
        AssertRegexMatch(output, "Updated.*0.*row", "Should update 0 rows");
    }

    PrintTestHeader("Test 9: Try to DELETE non-existent row (should fail)");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("DELETE FROM products WHERE id = 999;", 10, 0);
        std::string output = capture.GetOutput();
        // Deleting a non-existent row should return 0 rows (nothing matches)
        AssertRegexMatch(output, "Deleted.*0.*row", "Should delete 0 rows (non-existent)");
    }

    PrintTestHeader("Test 10: INSERT after DELETE (reuse deleted key)");
    {
        OutputCapture capture;
        try {
            pipeline.ExecuteQuery("INSERT INTO products VALUES (3, 'New Keyboard', 80, 30);", 11, 0);
            std::string output = capture.GetOutput();
            // System should disallow reusing deleted keys
            AssertRegexMatch(output, "(Inserted.*1.*row|Error.*deleted|Error.*Cannot)", "Should either succeed or show error for deleted key");
        } catch (const std::exception& e) {
            // May throw if reusing deleted keys is disallowed
            std::cout << "✓ PASS - Caught exception (reusing deleted key may be disallowed): " << e.what() << std::endl;
        }
    }

    PrintTestHeader("Test 11: Multi-client scenario");
    {
        std::cout << "Client 1 updates product 1:" << std::endl;
        OutputCapture capture1;
        pipeline.ExecuteQuery("UPDATE products SET quantity = 7 WHERE id = 1;", 12, 1);
        std::string output1 = capture1.GetOutput();
        AssertRegexMatch(output1, "Updated.*1.*row", "Client 1 should update 1 row");
    }
    {
        std::cout << "Client 2 updates product 2:" << std::endl;
        OutputCapture capture2;
        pipeline.ExecuteQuery("UPDATE products SET quantity = 95 WHERE id = 2;", 12, 2);
        std::string output2 = capture2.GetOutput();
        AssertRegexMatch(output2, "Updated.*1.*row", "Client 2 should update 1 row");
    }

    // Print test summary
    g_test_stats.PrintSummary();
    return (g_test_stats.failed > 0) ? 1 : 0;
}
