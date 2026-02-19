#include <iostream>
#include "catalog/catalog.h"
#include "pipeline/execution_pipeline.h"
#include "test_utils.h"

using namespace sharddb::test;

int main() {
    PrintSectionHeader("Committed/Prepared Writes and Purge Operations Test");
    
    sharddb::catalog::Catalog catalog;
    sharddb::pipeline::ExecutionPipeline pipeline(&catalog);

    // Create test table
    {
        OutputCapture capture;
        pipeline.ExecuteQuery(R"(
            CREATE TABLE orders (
                order_id INT PRIMARY KEY,
                customer_id INT,
                amount INT,
                status VARCHAR(20)
            );
        )");
        std::string output = capture.GetOutput();
        AssertContains(output, "orders", "Should create orders table");
    }

    // ========================================
    // Test 1: Normal Committed Writes
    // ========================================
    PrintTestHeader("Test 1: INSERT with committed=true (default, normal writes)");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("INSERT INTO orders VALUES (1, 101, 500, 'pending');", 1, 0, true, false);
        pipeline.ExecuteQuery("INSERT INTO orders VALUES (2, 102, 750, 'pending');", 2, 0, true, false);
        std::string output = capture.GetOutput();
        AssertRegexMatch(output, "Inserted.*1.*row", "Should insert committed rows");
    }

    PrintTestHeader("Test 2: Verify committed writes are visible in SELECT");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT * FROM orders WHERE order_id = 1;", 3, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "101", "Should see committed row in SELECT");
        AssertContains(output, "500", "Should see committed row data");
    }

    // ========================================
    // Test 3: Prepared (Uncommitted) Writes
    // ========================================
    PrintTestHeader("Test 3: INSERT with committed=false (prepared writes)");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("INSERT INTO orders VALUES (3, 103, 1000, 'prepared');", 4, 0, false, false);
        pipeline.ExecuteQuery("INSERT INTO orders VALUES (4, 104, 1200, 'prepared');", 5, 0, false, false);
        std::string output = capture.GetOutput();
        AssertRegexMatch(output, "Inserted.*1.*row", "Should insert prepared rows");
    }

    PrintTestHeader("Test 4: Verify prepared writes are visible in SELECT");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT * FROM orders WHERE order_id = 3;", 6, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "103", "Prepared rows should still be visible in SELECT");
        AssertContains(output, "1000", "Prepared row data should be readable");
    }

    // ========================================
    // Test 5: DELETE Operations
    // ========================================
    PrintTestHeader("Test 5: DELETE committed row with committed=true");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("DELETE FROM orders WHERE order_id = 1;", 7, 0, true, false);
        std::string output = capture.GetOutput();
        AssertRegexMatch(output, "Deleted.*1.*row", "Should delete committed row");
    }

    PrintTestHeader("Test 6: DELETE prepared row with committed=false");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("DELETE FROM orders WHERE order_id = 3;", 8, 0, false, false);
        std::string output = capture.GetOutput();
        AssertRegexMatch(output, "Deleted.*1.*row", "Should delete prepared row");
    }

    PrintTestHeader("Test 7: Verify deleted rows are not visible");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT * FROM orders WHERE order_id = 1;", 9, 0);
        std::string output = capture.GetOutput();
        AssertNotContains(output, "101", "Deleted row should not be visible");
    }

    // ========================================
    // Test 8-10: Purge Operations (undo_delete=true)
    // ========================================
    PrintTestHeader("Test 8: PURGE prepared delete (undo_delete=true on prepared delete)");
    {
        OutputCapture capture;
        // This should mark the DELETE at version 8 as purged, making the previous version visible
        // The data in this INSERT ('restored') is ignored - purge only marks as purged
        pipeline.ExecuteQuery("INSERT INTO orders VALUES (3, 103, 1000, 'restored');", 8, 0, true, true);
        std::string output = capture.GetOutput();
        // Purge should succeed because the delete was prepared (not committed)
        AssertRegexMatch(output, "(Inserted.*1.*row|Purged.*1.*row)", "Should purge prepared delete");
    }

    PrintTestHeader("Test 9: Verify purged row is visible again");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT * FROM orders WHERE order_id = 3;", 11, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "103", "Purged row should be visible again");
        // After purging the DELETE, the previous version (from version 4) becomes visible
        // That version had status='prepared', not 'restored' (purge doesn't insert new data)
        AssertContains(output, "prepared", "Purged delete reveals previous version's data");
    }

    PrintTestHeader("Test 10: PURGE committed delete should fail (undo_delete=true on committed delete)");
    {
        OutputCapture capture;
        try {
            // This should fail because the delete at timestamp 7 was committed
            pipeline.ExecuteQuery("INSERT INTO orders VALUES (1, 101, 500, 'should_fail');", 12, 0, true, true);
            std::string output = capture.GetOutput();
            // Purge should fail or have no effect because the delete was committed
            AssertRegexMatch(output, "(Error|0.*row)", "Should not purge committed delete");
        } catch (const std::exception& e) {
            // Expected to throw - test passes if we catch the exception
            std::cout << "✓ PASS - Caught expected exception: " << e.what() << std::endl;
        }
    }

    // ========================================
    // Test 11-13: UPDATE Operations with Committed Flag
    // ========================================
    PrintTestHeader("Test 11: UPDATE with committed=true (committed update)");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("UPDATE orders SET amount = 800 WHERE order_id = 2;", 13, 0, true, false);
        std::string output = capture.GetOutput();
        AssertRegexMatch(output, "Updated.*1.*row", "Should update row as committed");
    }

    PrintTestHeader("Test 12: Verify committed update is visible");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT * FROM orders WHERE order_id = 2;", 14, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "800", "Should see updated amount");
    }

    PrintTestHeader("Test 13: UPDATE with committed=false (prepared update)");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("UPDATE orders SET status = 'processing' WHERE order_id = 4;", 15, 0, false, false);
        std::string output = capture.GetOutput();
        AssertRegexMatch(output, "Updated.*1.*row", "Should update row as prepared");
    }

    PrintTestHeader("Test 14: Verify prepared update is visible");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT * FROM orders WHERE order_id = 4;", 16, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "processing", "Should see prepared update");
    }

    // ========================================
    // Test 15-17: Complex Purge Scenarios
    // ========================================
    PrintTestHeader("Test 15: Insert prepared row, delete as prepared, then purge");
    {
        OutputCapture capture;
        // Insert prepared
        pipeline.ExecuteQuery("INSERT INTO orders VALUES (5, 105, 2000, 'prepared');", 17, 0, false, false);
        // Delete prepared
        pipeline.ExecuteQuery("DELETE FROM orders WHERE order_id = 5;", 18, 0, false, false);
        // Purge should succeed - the data in this INSERT ('restored') is ignored
        // Purge only marks the DELETE at v18 as purged, doesn't insert new data
        pipeline.ExecuteQuery("INSERT INTO orders VALUES (5, 105, 2000, 'restored');", 18, 0, true, true);
        std::string output = capture.GetOutput();
        AssertContains(output, "row", "Should handle prepared write-delete-purge cycle");
    }

    PrintTestHeader("Test 16: Verify purged row from prepared delete");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT * FROM orders WHERE order_id = 5;", 20, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "105", "Should see purged prepared delete");
        // After purging the DELETE at v18, the previous version (from v17) becomes visible
        // That version had status='prepared', not 'restored' (purge doesn't insert new data)
        AssertContains(output, "prepared", "Purged delete reveals previous version's data");
    }

    PrintTestHeader("Test 17: Insert prepared row, delete as committed, purge should fail");
    {
        OutputCapture capture;
        try {
            // Insert prepared
            pipeline.ExecuteQuery("INSERT INTO orders VALUES (6, 106, 3000, 'prepared');", 21, 0, false, false);
            // Delete committed (cannot be purged)
            pipeline.ExecuteQuery("DELETE FROM orders WHERE order_id = 6;", 22, 0, true, false);
            // Purge should fail
            pipeline.ExecuteQuery("INSERT INTO orders VALUES (6, 106, 3000, 'should_fail');", 23, 0, true, true);
            std::string output = capture.GetOutput();
            AssertRegexMatch(output, "(Error|0.*row)", "Should not purge committed delete");
        } catch (const std::exception& e) {
            // Expected to throw - test passes if we catch the exception
            std::cout << "✓ PASS - Caught expected exception: " << e.what() << std::endl;
        }
    }

    // ========================================
    // Test 18-20: Edge Cases
    // ========================================
    PrintTestHeader("Test 18: Purge non-existent row should fail");
    {
        OutputCapture capture;
        try {
            pipeline.ExecuteQuery("INSERT INTO orders VALUES (999, 999, 9999, 'nonexistent');", 24, 0, true, true);
            std::string output = capture.GetOutput();
            AssertRegexMatch(output, "(Error|0.*row)", "Should fail to purge non-existent row");
        } catch (const std::exception& e) {
            // Expected to throw - test passes if we catch the exception
            std::cout << "✓ PASS - Caught expected exception: " << e.what() << std::endl;
        }
    }

    PrintTestHeader("Test 19: Purge on normal INSERT (undo_delete=false) should work as normal INSERT");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("INSERT INTO orders VALUES (7, 107, 4000, 'normal');", 25, 0, true, false);
        std::string output = capture.GetOutput();
        AssertRegexMatch(output, "Inserted.*1.*row", "Should insert normally when undo_delete=false");
    }

    PrintTestHeader("Test 20: Verify normal insert is visible");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT * FROM orders WHERE order_id = 7;", 26, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "107", "Should see normal inserted row");
        AssertContains(output, "4000", "Should see normal inserted data");
    }

    // ========================================
    // Test 21-22: Multiple Prepared Writes
    // ========================================
    PrintTestHeader("Test 21: Multiple prepared writes with same key");
    {
        OutputCapture capture;
        // First prepared write
        pipeline.ExecuteQuery("INSERT INTO orders VALUES (8, 108, 5000, 'v1');", 27, 0, false, false);
        // Second prepared update
        pipeline.ExecuteQuery("UPDATE orders SET status = 'v2' WHERE order_id = 8;", 28, 0, false, false);
        // Third prepared update
        pipeline.ExecuteQuery("UPDATE orders SET amount = 5500 WHERE order_id = 8;", 29, 0, false, false);
        std::string output = capture.GetOutput();
        AssertContains(output, "row", "Should handle multiple prepared writes");
    }

    PrintTestHeader("Test 22: Verify latest prepared version is visible");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT * FROM orders WHERE order_id = 8;", 30, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "5500", "Should see latest prepared amount");
        AssertContains(output, "v2", "Should see latest prepared status");
    }

    // Print test summary
    std::cout << "\n";
    g_test_stats.PrintSummary();
    
    return (g_test_stats.failed == 0) ? 0 : 1;
}
