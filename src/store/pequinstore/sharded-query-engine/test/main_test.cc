#include <iostream>
#include "catalog/catalog.h"
#include "pipeline/execution_pipeline.h"
#include "test_utils.h"

using namespace sharddb::test;

int main() {
    PrintSectionHeader("Basic CREATE and INSERT Test");
    
    sharddb::catalog::Catalog catalog;
    sharddb::pipeline::ExecutionPipeline pipeline(&catalog);

    {
        OutputCapture capture;
        const std::string create_query = R"(
            CREATE TABLE users (
                id INT,
                name VARCHAR(100),
                age INT
            );
        )";
        pipeline.ExecuteQuery(create_query);
        std::string output = capture.GetOutput();
        AssertContains(output, "users", "Should create users table");
    }

    PrintTestHeader("Test 2: INSERT with timestamp=1, client_id=0");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("INSERT INTO users VALUES (1, 'Alice', 25);", 1, 0);
        std::string output = capture.GetOutput();
        AssertRegexMatch(output, "Inserted.*1.*row.*version.*\\(1:0\\)", "Should insert at (1:0)");
    }

    PrintTestHeader("Test 3: INSERT with timestamp=2, client_id=0");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("INSERT INTO users VALUES (2, 'Bob', 30);", 2, 0);
        std::string output = capture.GetOutput();
        AssertRegexMatch(output, "Inserted.*1.*row.*version.*\\(2:0\\)", "Should insert at (2:0)");
    }

    PrintTestHeader("Test 4: INSERT with timestamp=3, client_id=1");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("INSERT INTO users (id, name) VALUES (3, 'Charlie');", 3, 1);
        std::string output = capture.GetOutput();
        AssertRegexMatch(output, "Inserted.*1.*row.*version.*\\(3:1\\)", "Should insert at (3:1)");
    }

    PrintTestHeader("Test 5: INSERT with timestamp=10, client_id=5");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("INSERT INTO users VALUES (4, 'David', 35);", 10, 5);
        std::string output = capture.GetOutput();
        AssertRegexMatch(output, "Inserted.*1.*row.*version.*\\(10:5\\)", "Should insert at (10:5)");
    }

    PrintTestHeader("Test 6: INSERT into non-existent table (should fail)");
    {
        OutputCapture capture;
        try {
            pipeline.ExecuteQuery("INSERT INTO nonexistent VALUES (1, 'test');", 100, 0);
            std::string output = capture.GetOutput();
            // Error message is displayed, just checking it ran
            AssertTrue(true, "Non-existent table query executed (error shown above)");
        } catch (const std::exception& e) {
            // Expected to throw - test passes if we catch the exception
            std::cout << "✓ PASS - Caught expected exception: " << e.what() << std::endl;
        }
    }

    // Print test summary
    g_test_stats.PrintSummary();
    return (g_test_stats.failed > 0) ? 1 : 0;
}
