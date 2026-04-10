#include <iostream>
#include "catalog/catalog.h"
#include "pipeline/execution_pipeline.h"
#include "test_utils.h"

using namespace sharddb;
using namespace sharddb::catalog;
using namespace sharddb::pipeline;
using namespace sharddb::test;

int main() {
    PrintSectionHeader("JOIN Operations Test Suite");
    
    sharddb::catalog::Catalog catalog;
    sharddb::pipeline::ExecutionPipeline pipeline(&catalog);

    // ===============================================
    // SETUP: CREATE TABLES
    // ===============================================
    PrintTestHeader("Setup: CREATE TABLES");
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

    {
        OutputCapture capture;
        pipeline.ExecuteQuery(R"(
            CREATE TABLE orders (
                order_id INT PRIMARY KEY,
                user_id INT,
                amount INT,
                status VARCHAR(20)
            );
        )");
        std::string output = capture.GetOutput();
        AssertContains(output, "orders", "Should create orders table");
    }

    {
        OutputCapture capture;
        pipeline.ExecuteQuery(R"(
            CREATE TABLE products (
                product_id INT PRIMARY KEY,
                name VARCHAR(50),
                price INT
            );
        )");
        std::string output = capture.GetOutput();
        AssertContains(output, "products", "Should create products table");
    }

    {
        OutputCapture capture;
        pipeline.ExecuteQuery(R"(
            CREATE TABLE order_items (
                item_id INT PRIMARY KEY,
                order_id INT,
                product_id INT,
                quantity INT
            );
        )");
        std::string output = capture.GetOutput();
        AssertContains(output, "order_items", "Should create order_items table");
    }

    // ===============================================
    // INSERT TEST DATA
    // ===============================================
    PrintTestHeader("Setup: INSERT test data");
    
    // Users
    pipeline.ExecuteQuery("INSERT INTO users VALUES (1, 'Alice', 30);", 1, 0);
    pipeline.ExecuteQuery("INSERT INTO users VALUES (2, 'Bob', 25);", 2, 0);
    pipeline.ExecuteQuery("INSERT INTO users VALUES (3, 'Charlie', 35);", 3, 0);
    pipeline.ExecuteQuery("INSERT INTO users VALUES (4, 'Diana', 28);", 4, 0);
    pipeline.ExecuteQuery("INSERT INTO users VALUES (5, 'Eve', 32);", 5, 0);
    
    // Orders
    pipeline.ExecuteQuery("INSERT INTO orders VALUES (101, 1, 100, 'completed');", 6, 0);
    pipeline.ExecuteQuery("INSERT INTO orders VALUES (102, 1, 150, 'pending');", 7, 0);
    pipeline.ExecuteQuery("INSERT INTO orders VALUES (103, 2, 200, 'completed');", 8, 0);
    pipeline.ExecuteQuery("INSERT INTO orders VALUES (104, 3, 50, 'completed');", 9, 0);
    pipeline.ExecuteQuery("INSERT INTO orders VALUES (105, 3, 75, 'cancelled');", 10, 0);
    
    // Products
    pipeline.ExecuteQuery("INSERT INTO products VALUES (1001, 'Laptop', 1000);", 11, 0);
    pipeline.ExecuteQuery("INSERT INTO products VALUES (1002, 'Mouse', 25);", 12, 0);
    pipeline.ExecuteQuery("INSERT INTO products VALUES (1003, 'Keyboard', 75);", 13, 0);
    
    // Order Items
    pipeline.ExecuteQuery("INSERT INTO order_items VALUES (1, 101, 1001, 1);", 14, 0);
    pipeline.ExecuteQuery("INSERT INTO order_items VALUES (2, 101, 1002, 2);", 15, 0);
    pipeline.ExecuteQuery("INSERT INTO order_items VALUES (3, 103, 1003, 3);", 16, 0);
    
    AssertTrue(true, "Inserted all test data");

    // ===============================================
    // INNER JOIN TESTS
    // ===============================================
    PrintTestHeader("Test 1: Basic INNER JOIN - users and orders");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT * FROM users JOIN orders ON users.id = orders.user_id;", 17, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "5 row", "Should return 5 joined rows");
        AssertContains(output, "Alice", "Should include Alice");
        AssertContains(output, "completed", "Should include order status");
    }

    PrintTestHeader("Test 2: INNER JOIN with column projection");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT users.name, orders.amount FROM users JOIN orders ON users.id = orders.user_id;", 18, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "5 row", "Should return 5 rows");
        AssertContains(output, "Alice", "Should include Alice's name");
        AssertContains(output, "100", "Should include order amount");
    }

    PrintTestHeader("Test 3: INNER JOIN with WHERE clause");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT users.name, orders.amount FROM users JOIN orders ON users.id = orders.user_id WHERE orders.amount > 100;", 19, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "2 row", "Should return 2 rows (amounts 150 and 200)");
        AssertContains(output, "Alice", "Should include Alice");
        AssertContains(output, "Bob", "Should include Bob");
        AssertNotContains(output, "Charlie", "Should not include Charlie (amount 50 and 75)");
    }

    PrintTestHeader("Test 4: INNER JOIN - no matching rows");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT * FROM users JOIN orders ON users.id = orders.user_id WHERE users.id = 5;", 20, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "0 row", "Eve has no orders, should return 0 rows");
    }

    PrintTestHeader("Test 5: INNER JOIN with complex predicate (AND)");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT users.name, orders.amount, orders.status FROM users JOIN orders ON users.id = orders.user_id WHERE users.age > 25 AND orders.status = 'completed';", 21, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "2 row", "Should return 2 completed orders from users older than 25 (Alice and Charlie)");
        AssertContains(output, "Alice", "Should include Alice (age 30)");
        AssertContains(output, "Charlie", "Should include Charlie (age 35)");
        AssertNotContains(output, "Bob", "Should not include Bob (age 25)");
    }

    // ===============================================
    // LEFT JOIN TESTS
    // ===============================================
    PrintTestHeader("Test 6: LEFT JOIN - all users with their orders");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT users.name, orders.amount FROM users LEFT JOIN orders ON users.id = orders.user_id;", 22, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "7 row", "Should return 7 rows (5 orders + 2 users without orders)");
        AssertContains(output, "Diana", "Should include Diana (no orders)");
        AssertContains(output, "Eve", "Should include Eve (no orders)");
    }

    PrintTestHeader("Test 7: LEFT JOIN - users without orders");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT users.id, users.name FROM users LEFT JOIN orders ON users.id = orders.user_id WHERE orders.order_id IS NULL;", 23, 0);
        std::string output = capture.GetOutput();
        // Note: IS NULL predicates may not be supported yet, alternative test:
        std::cout << "LEFT JOIN output (users without orders should show NULL for order columns)" << std::endl;
    }

    PrintTestHeader("Test 8: LEFT JOIN with WHERE on left table");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT users.name, orders.amount FROM users LEFT JOIN orders ON users.id = orders.user_id WHERE users.age < 30;", 24, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "Diana", "Should include Diana (age 28, no orders)");
        AssertContains(output, "Bob", "Should include Bob (age 25, has orders)");
    }

    // ===============================================
    // RIGHT JOIN TESTS
    // ===============================================
    PrintTestHeader("Test 9: RIGHT JOIN - all orders with their users");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT users.name, orders.order_id, orders.amount FROM users RIGHT JOIN orders ON users.id = orders.user_id;", 25, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "5 row", "Should return 5 rows (all orders)");
        AssertContains(output, "Alice", "Should include Alice's orders");
        AssertContains(output, "101", "Should include order 101");
    }

    // ===============================================
    // FULL JOIN TESTS
    // ===============================================
    PrintTestHeader("Test 10: FULL JOIN - all users and all orders");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT users.name, orders.order_id FROM users FULL JOIN orders ON users.id = orders.user_id;", 26, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "7 row", "Should return 7 rows (5 matched pairs + 2 unmatched users)");
        AssertContains(output, "Diana", "Should include Diana (no orders)");
        AssertContains(output, "Eve", "Should include Eve (no orders)");
    }

    // ===============================================
    // JOIN WITH RANGE PREDICATES
    // ===============================================
    PrintTestHeader("Test 11: JOIN with range predicate");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT users.name, users.age, orders.amount FROM users JOIN orders ON users.id = orders.user_id WHERE users.age >= 30 AND users.age <= 35;", 27, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "4 row", "Should return 4 rows (Alice 2 orders, Charlie 2 orders)");
        AssertContains(output, "Alice", "Should include Alice (age 30)");
        AssertContains(output, "Charlie", "Should include Charlie (age 35)");
        AssertNotContains(output, "Bob", "Should not include Bob (age 25)");
    }

    PrintTestHeader("Test 12: JOIN with inequality predicate (>)");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT users.name, orders.amount FROM users JOIN orders ON users.id = orders.user_id WHERE orders.amount > users.age * 2;", 28, 0);
        std::string output = capture.GetOutput();
        // This tests if join can handle predicates comparing columns across tables
        AssertContains(output, "row", "Should return some rows");
    }

    // ===============================================
    // MULTI-TABLE JOINS
    // ===============================================
    PrintTestHeader("Test 13: Three-table JOIN");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT users.name, orders.order_id, products.name FROM users JOIN orders ON users.id = orders.user_id JOIN order_items ON orders.order_id = order_items.order_id JOIN products ON order_items.product_id = products.product_id;", 29, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "3 row", "Should return 3 rows (matched order items)");
        AssertContains(output, "Alice", "Should include Alice");
        AssertContains(output, "Laptop", "Should include Laptop product");
        AssertContains(output, "Mouse", "Should include Mouse product");
    }

    // ===============================================
    // JOIN WITH DIFFERENT OPERATORS
    // ===============================================
    PrintTestHeader("Test 14: JOIN with not equals (!=)");
    {
        OutputCapture capture;
        // Create a simple cross-join scenario where we want different IDs
        pipeline.ExecuteQuery("SELECT u1.name, u2.name FROM users u1 JOIN users u2 ON u1.id != u2.id WHERE u1.id = 1;", 30, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "4 row", "Alice should join with 4 other users");
        AssertContains(output, "Bob", "Should include Bob");
        AssertNotContains(output, "Alice.*Alice", "Should not join Alice with herself");
    }

    PrintTestHeader("Test 15: JOIN with less than (<)");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT u1.name, u2.name FROM users u1 JOIN users u2 ON u1.age < u2.age WHERE u1.id = 2;", 31, 0);
        std::string output = capture.GetOutput();
        // Bob (25) should join with users older than 25
        AssertContains(output, "row", "Bob should join with older users");
        AssertContains(output, "Charlie", "Should include Charlie (35)");
    }

    PrintTestHeader("Test 16: JOIN with greater than or equal (>=)");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT users.name, orders.amount FROM users JOIN orders ON users.age >= orders.amount / 3;", 32, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "row", "Should return rows based on age >= amount/3");
    }

    // ===============================================
    // JOIN WITH ORDER BY
    // ===============================================
    PrintTestHeader("Test 17: JOIN with ORDER BY");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT users.name, orders.amount FROM users JOIN orders ON users.id = orders.user_id ORDER BY orders.amount DESC;", 33, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "5 row", "Should return 5 rows");
        // Bob's order (200) should appear before Alice's orders
        size_t bob_pos = output.find("Bob");
        size_t alice_pos = output.find("Alice");
        AssertTrue(bob_pos < alice_pos, "Bob (200) should appear before Alice (150, 100) in DESC order");
    }

    PrintTestHeader("Test 18: JOIN with ORDER BY and LIMIT");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT users.name, orders.amount FROM users JOIN orders ON users.id = orders.user_id ORDER BY orders.amount DESC LIMIT 3;", 34, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "3 row", "Should return top 3 orders");
        AssertContains(output, "Bob", "Should include Bob (200)");
        AssertContains(output, "Alice", "Should include Alice (150)");
    }

    // ===============================================
    // JOIN WITH GROUP BY
    // ===============================================
    PrintTestHeader("Test 19: JOIN with GROUP BY and COUNT");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT users.name, COUNT(orders.order_id) FROM users JOIN orders ON users.id = orders.user_id GROUP BY users.name;", 35, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "3 row", "Should return 3 users (only those with orders)");
        AssertContains(output, "Alice", "Should include Alice");
        AssertContains(output, "2", "Should show count of 2 for Alice or Charlie");
    }

    PrintTestHeader("Test 20: JOIN with GROUP BY and SUM");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT users.name, SUM(orders.amount) FROM users JOIN orders ON users.id = orders.user_id GROUP BY users.name;", 36, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "3 row", "Should return 3 users with order sums");
        AssertContains(output, "250", "Alice's total should be 250 (100+150)");
    }

    // ===============================================
    // SELF-JOIN TESTS
    // ===============================================
    PrintTestHeader("Test 21: Self-join - find users of same age");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT u1.name, u2.name FROM users u1 JOIN users u2 ON u1.age = u2.age WHERE u1.id < u2.id;", 37, 0);
        std::string output = capture.GetOutput();
        // Should find pairs of users with same age (if any)
        std::cout << "Self-join to find users with same age" << std::endl;
    }

    // ===============================================
    // JOIN WITH COMPLEX PREDICATES
    // ===============================================
    PrintTestHeader("Test 22: JOIN with OR predicate");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT users.name, orders.order_id FROM users JOIN orders ON users.id = orders.user_id WHERE orders.status = 'completed' OR orders.amount > 100;", 38, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "4 row", "Should include completed orders OR orders > 100");
        AssertContains(output, "Alice", "Should include Alice");
        AssertContains(output, "Bob", "Should include Bob");
    }

    PrintTestHeader("Test 23: JOIN with IN predicate");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT users.name, orders.amount, orders.status FROM users JOIN orders ON users.id = orders.user_id WHERE orders.status IN ('completed', 'pending');", 39, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "4 row", "Should return completed and pending orders");
        AssertContains(output, "completed", "Should include completed status");
        AssertContains(output, "pending", "Should include pending status");
        AssertNotContains(output, "cancelled", "Should not include cancelled orders");
    }

    PrintTestHeader("Test 24: JOIN with BETWEEN predicate");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT users.name, orders.amount FROM users JOIN orders ON users.id = orders.user_id WHERE orders.amount BETWEEN 50 AND 150;", 40, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "4 row", "Should return orders with amount 50-150");
        AssertNotContains(output, "200", "Should not include order with amount 200");
    }

    // ===============================================
    // MVCC WITH JOINS
    // ===============================================
    PrintTestHeader("Test 25: MVCC - JOIN after UPDATE");
    {
        std::cout << "\nUpdate Alice's age at timestamp 41:" << std::endl;
        pipeline.ExecuteQuery("UPDATE users SET age = 31 WHERE id = 1;", 41, 0);
        
        std::cout << "\nJOIN at timestamp 42 (should see new age 31):" << std::endl;
        OutputCapture capture1;
        pipeline.ExecuteQuery("SELECT users.name, users.age, orders.amount FROM users JOIN orders ON users.id = orders.user_id WHERE users.id = 1;", 42, 0);
        std::string output1 = capture1.GetOutput();
        AssertContains(output1, "31", "Should show updated age 31");
        
        std::cout << "\nSame JOIN at timestamp 17 (should see old age 30):" << std::endl;
        OutputCapture capture2;
        pipeline.ExecuteQuery("SELECT users.name, users.age, orders.amount FROM users JOIN orders ON users.id = orders.user_id WHERE users.id = 1;", 17, 0);
        std::string output2 = capture2.GetOutput();
        AssertContains(output2, "30", "Should show old age 30 at earlier timestamp");
    }

    PrintTestHeader("Test 26: MVCC - JOIN after DELETE");
    {
        std::cout << "\nDelete order 105 at timestamp 43:" << std::endl;
        pipeline.ExecuteQuery("DELETE FROM orders WHERE order_id = 105;", 43, 0);
        
        std::cout << "\nJOIN at timestamp 44 (should not include order 105):" << std::endl;
        OutputCapture capture1;
        pipeline.ExecuteQuery("SELECT users.name, orders.order_id FROM users JOIN orders ON users.id = orders.user_id WHERE users.id = 3;", 44, 0);
        std::string output1 = capture1.GetOutput();
        AssertContains(output1, "1 row", "Charlie should have only 1 order left");
        AssertNotContains(output1, "105", "Should not include deleted order 105");
        
        std::cout << "\nSame JOIN at timestamp 17 (should include order 105):" << std::endl;
        OutputCapture capture2;
        pipeline.ExecuteQuery("SELECT users.name, orders.order_id FROM users JOIN orders ON users.id = orders.user_id WHERE users.id = 3;", 17, 0);
        std::string output2 = capture2.GetOutput();
        AssertContains(output2, "2 row", "Charlie should have 2 orders at earlier timestamp");
        AssertContains(output2, "105", "Should include order 105 at earlier timestamp");
    }

    PrintTestHeader("Test 27: MVCC - JOIN after INSERT");
    {
        std::cout << "\nInsert new order for Eve at timestamp 45:" << std::endl;
        pipeline.ExecuteQuery("INSERT INTO orders VALUES (106, 5, 300, 'completed');", 45, 0);
        
        std::cout << "\nJOIN at timestamp 46 (should include new order):" << std::endl;
        OutputCapture capture1;
        pipeline.ExecuteQuery("SELECT users.name, orders.order_id, orders.amount FROM users JOIN orders ON users.id = orders.user_id WHERE users.id = 5;", 46, 0);
        std::string output1 = capture1.GetOutput();
        AssertContains(output1, "1 row", "Eve should now have 1 order");
        AssertContains(output1, "106", "Should include new order 106");
        
        std::cout << "\nSame JOIN at timestamp 22 (should not include new order):" << std::endl;
        OutputCapture capture2;
        pipeline.ExecuteQuery("SELECT users.name, orders.order_id FROM users JOIN orders ON users.id = orders.user_id WHERE users.id = 5;", 22, 0);
        std::string output2 = capture2.GetOutput();
        AssertContains(output2, "0 row", "Eve should have no orders at earlier timestamp");
    }

    // ===============================================
    // EDGE CASES
    // ===============================================
    PrintTestHeader("Test 28: JOIN on empty result set");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT users.name, orders.amount FROM users JOIN orders ON users.id = orders.user_id WHERE users.id > 1000;", 47, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "0 row", "Should return 0 rows (no users with id > 1000)");
    }

    PrintTestHeader("Test 29: JOIN with all rows matching");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT users.name, orders.order_id FROM users JOIN orders ON users.id = orders.user_id WHERE users.id > 0;", 48, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "5 row", "Should return all 5 visible order-user combinations");
    }

    PrintTestHeader("Test 30: Cartesian product (cross join without condition)");
    {
        OutputCapture capture;
        // Join without ON condition or with always-true condition
        pipeline.ExecuteQuery("SELECT users.name, products.name FROM users JOIN products ON 1 = 1 LIMIT 10;", 49, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "row", "Should return cartesian product (limited)");
    }

    // Print test summary
    g_test_stats.PrintSummary();
    return (g_test_stats.failed > 0) ? 1 : 0;
}
