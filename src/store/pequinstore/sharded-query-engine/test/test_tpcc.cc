/***********************************************************************
 * test_tpcc.cpp
 * 
 * Tests for TPC-C benchmark queries on the sharded query engine
 * This simulates key TPC-C transactions:
 * - New Order
 * - Payment
 * - Order Status
 * - Delivery
 * - Stock Level
 **********************************************************************/

#include <iostream>
#include "catalog/catalog.h"
#include "pipeline/execution_pipeline.h"
#include "test_utils.h"

using namespace sharddb;
using namespace sharddb::catalog;
using namespace sharddb::pipeline;
using namespace sharddb::test;

int main() {
    PrintSectionHeader("TPC-C Benchmark Queries Test Suite");
    
    sharddb::catalog::Catalog catalog;
    sharddb::pipeline::ExecutionPipeline pipeline(&catalog);

    // ===============================================
    // SETUP: CREATE TPC-C SCHEMA
    // ===============================================
    PrintTestHeader("Setup: CREATE TPC-C TABLES");
    
    {
        OutputCapture capture;
        pipeline.ExecuteQuery(R"(
            CREATE TABLE warehouse (
                w_id INT PRIMARY KEY,
                w_name VARCHAR(50),
                w_street_1 VARCHAR(50),
                w_street_2 VARCHAR(50),
                w_city VARCHAR(50),
                w_state VARCHAR(2),
                w_zip VARCHAR(9),
                w_tax INT,
                w_ytd INT
            );
        )");
        std::string output = capture.GetOutput();
        AssertContains(output, "warehouse", "Should create warehouse table");
    }

    {
        OutputCapture capture;
        pipeline.ExecuteQuery(R"(
            CREATE TABLE district (
                d_w_id INT,
                d_id INT,
                d_name VARCHAR(50),
                d_street_1 VARCHAR(50),
                d_street_2 VARCHAR(50),
                d_city VARCHAR(50),
                d_state VARCHAR(2),
                d_zip VARCHAR(9),
                d_tax INT,
                d_ytd INT,
                d_next_o_id INT,
                PRIMARY KEY (d_w_id, d_id)
            );
        )");
        std::string output = capture.GetOutput();
        AssertContains(output, "district", "Should create district table");
    }

    {
        OutputCapture capture;
        pipeline.ExecuteQuery(R"(
            CREATE TABLE customer (
                c_w_id INT,
                c_d_id INT,
                c_id INT,
                c_first VARCHAR(16),
                c_middle VARCHAR(2),
                c_last VARCHAR(16),
                c_street_1 VARCHAR(20),
                c_street_2 VARCHAR(20),
                c_city VARCHAR(20),
                c_state VARCHAR(2),
                c_zip VARCHAR(9),
                c_phone VARCHAR(16),
                c_since INT,
                c_credit VARCHAR(2),
                c_credit_lim INT,
                c_discount INT,
                c_balance INT,
                c_ytd_payment INT,
                c_payment_cnt INT,
                c_delivery_cnt INT,
                c_data VARCHAR(500),
                PRIMARY KEY (c_w_id, c_d_id, c_id)
            );
        )");
        std::string output = capture.GetOutput();
        AssertContains(output, "customer", "Should create customer table");
    }

    {
        OutputCapture capture;
        pipeline.ExecuteQuery(R"(
            CREATE TABLE item (
                i_id INT PRIMARY KEY,
                i_im_id INT,
                i_name VARCHAR(24),
                i_price INT,
                i_data VARCHAR(50)
            );
        )");
        std::string output = capture.GetOutput();
        AssertContains(output, "item", "Should create item table");
    }

    {
        OutputCapture capture;
        pipeline.ExecuteQuery(R"(
            CREATE TABLE stock (
                s_i_id INT,
                s_w_id INT,
                s_quantity INT,
                s_dist_01 VARCHAR(24),
                s_dist_02 VARCHAR(24),
                s_dist_03 VARCHAR(24),
                s_dist_04 VARCHAR(24),
                s_dist_05 VARCHAR(24),
                s_dist_06 VARCHAR(24),
                s_dist_07 VARCHAR(24),
                s_dist_08 VARCHAR(24),
                s_dist_09 VARCHAR(24),
                s_dist_10 VARCHAR(24),
                s_ytd INT,
                s_order_cnt INT,
                s_remote_cnt INT,
                s_data VARCHAR(50),
                PRIMARY KEY (s_i_id, s_w_id)
            );
        )");
        std::string output = capture.GetOutput();
        AssertContains(output, "stock", "Should create stock table");
    }

    {
        OutputCapture capture;
        pipeline.ExecuteQuery(R"(
            CREATE TABLE oorder (
                o_w_id INT,
                o_d_id INT,
                o_id INT,
                o_c_id INT,
                o_entry_d INT,
                o_carrier_id INT,
                o_ol_cnt INT,
                o_all_local INT,
                PRIMARY KEY (o_w_id, o_d_id, o_id)
            );
        )");
        std::string output = capture.GetOutput();
        AssertContains(output, "oorder", "Should create oorder table");
    }

    {
        OutputCapture capture;
        pipeline.ExecuteQuery(R"(
            CREATE TABLE new_order (
                no_w_id INT,
                no_d_id INT,
                no_o_id INT,
                PRIMARY KEY (no_w_id, no_d_id, no_o_id)
            );
        )");
        std::string output = capture.GetOutput();
        AssertContains(output, "new_order", "Should create new_order table");
    }

    {
        OutputCapture capture;
        pipeline.ExecuteQuery(R"(
            CREATE TABLE order_line (
                ol_w_id INT,
                ol_d_id INT,
                ol_o_id INT,
                ol_number INT,
                ol_i_id INT,
                ol_supply_w_id INT,
                ol_delivery_d INT,
                ol_quantity INT,
                ol_amount INT,
                ol_dist_info VARCHAR(24),
                PRIMARY KEY (ol_w_id, ol_d_id, ol_o_id, ol_number)
            );
        )");
        std::string output = capture.GetOutput();
        AssertContains(output, "order_line", "Should create order_line table");
    }

    {
        OutputCapture capture;
        pipeline.ExecuteQuery(R"(
            CREATE TABLE history (
                row_id INT,
                h_c_id INT,
                h_c_d_id INT,
                h_c_w_id INT,
                h_d_id INT,
                h_w_id INT,
                h_date INT,
                h_amount INT,
                h_data VARCHAR(24),
                PRIMARY KEY (row_id, h_c_id, h_c_d_id, h_c_w_id)
            );
        )");
        std::string output = capture.GetOutput();
        AssertContains(output, "history", "Should create history table");
    }

    // ===============================================
    // INSERT SAMPLE DATA
    // ===============================================
    PrintTestHeader("Setup: INSERT sample TPC-C data");
    
    // Insert Warehouse
    pipeline.ExecuteQuery("INSERT INTO warehouse VALUES (1, 'Warehouse_1', '123 Main St', '', 'City1', 'ST', '12345', 500, 1000000);", 1, 0);
    
    // Insert Districts
    pipeline.ExecuteQuery("INSERT INTO district VALUES (1, 1, 'District_1', '456 Oak Ave', '', 'City1', 'ST', '12345', 300, 500000, 3001);", 2, 0);
    pipeline.ExecuteQuery("INSERT INTO district VALUES (1, 2, 'District_2', '789 Elm St', '', 'City1', 'ST', '12345', 400, 600000, 3002);", 3, 0);
    
    // Insert Customers
    pipeline.ExecuteQuery("INSERT INTO customer VALUES (1, 1, 1, 'John', 'A', 'Smith', '111 Pine St', '', 'City1', 'ST', '12345', '555-0001', 1609459200, 'GC', 50000, 500, -1000, 50000, 10, 5, 'Customer data 1');", 4, 0);
    pipeline.ExecuteQuery("INSERT INTO customer VALUES (1, 1, 2, 'Jane', 'B', 'Doe', '222 Maple Ave', '', 'City1', 'ST', '12345', '555-0002', 1609459200, 'BC', 50000, 600, -2000, 60000, 15, 8, 'Customer data 2');", 5, 0);
    pipeline.ExecuteQuery("INSERT INTO customer VALUES (1, 1, 3, 'Bob', 'C', 'Smith', '333 Cedar Ln', '', 'City1', 'ST', '12345', '555-0003', 1609459200, 'GC', 50000, 400, -500, 40000, 5, 3, 'Customer data 3');", 6, 0);
    
    // Insert Items
    pipeline.ExecuteQuery("INSERT INTO item VALUES (1, 100, 'Item_1', 1000, 'Item data 1');", 7, 0);
    pipeline.ExecuteQuery("INSERT INTO item VALUES (2, 101, 'Item_2', 2000, 'Item data 2');", 8, 0);
    pipeline.ExecuteQuery("INSERT INTO item VALUES (3, 102, 'Item_3', 1500, 'Item data 3');", 9, 0);
    
    // Insert Stock
    pipeline.ExecuteQuery("INSERT INTO stock VALUES (1, 1, 50, 'dist_01', 'dist_02', 'dist_03', 'dist_04', 'dist_05', 'dist_06', 'dist_07', 'dist_08', 'dist_09', 'dist_10', 100, 10, 2, 'Stock data 1');", 10, 0);
    pipeline.ExecuteQuery("INSERT INTO stock VALUES (2, 1, 15, 'dist_01', 'dist_02', 'dist_03', 'dist_04', 'dist_05', 'dist_06', 'dist_07', 'dist_08', 'dist_09', 'dist_10', 200, 20, 3, 'Stock data 2');", 11, 0);
    pipeline.ExecuteQuery("INSERT INTO stock VALUES (3, 1, 75, 'dist_01', 'dist_02', 'dist_03', 'dist_04', 'dist_05', 'dist_06', 'dist_07', 'dist_08', 'dist_09', 'dist_10', 150, 15, 1, 'Stock data 3');", 12, 0);
    
    // Insert Orders
    pipeline.ExecuteQuery("INSERT INTO oorder VALUES (1, 1, 2991, 1, 1640995200, 0, 5, 1);", 13, 0);
    pipeline.ExecuteQuery("INSERT INTO oorder VALUES (1, 1, 2992, 2, 1640995300, 0, 3, 1);", 14, 0);
    pipeline.ExecuteQuery("INSERT INTO oorder VALUES (1, 1, 2993, 1, 1640995400, 1, 4, 1);", 15, 0);
    pipeline.ExecuteQuery("INSERT INTO oorder VALUES (1, 1, 2994, 3, 1640995500, 0, 2, 1);", 16, 0);
    
    // Insert New Orders
    pipeline.ExecuteQuery("INSERT INTO new_order VALUES (1, 1, 2991);", 17, 0);
    pipeline.ExecuteQuery("INSERT INTO new_order VALUES (1, 1, 2992);", 18, 0);
    pipeline.ExecuteQuery("INSERT INTO new_order VALUES (1, 1, 2994);", 19, 0);
    
    // Insert Order Lines
    pipeline.ExecuteQuery("INSERT INTO order_line VALUES (1, 1, 2991, 1, 1, 1, 0, 5, -5000, 'dist info 1');", 20, 0);
    pipeline.ExecuteQuery("INSERT INTO order_line VALUES (1, 1, 2991, 2, 2, 1, 0, 3, 6000, 'dist info 2');", 21, 0);
    pipeline.ExecuteQuery("INSERT INTO order_line VALUES (1, 1, 2992, 1, 3, 1, 0, 2, 3000, 'dist info 3');", 22, 0);
    pipeline.ExecuteQuery("INSERT INTO order_line VALUES (1, 1, 2993, 1, 1, 1, 1640995401, 4, 4000, 'dist info 4');", 23, 0);
    pipeline.ExecuteQuery("INSERT INTO order_line VALUES (1, 1, 2994, 1, 2, 1, 0, 6, 12000, 'dist info 5');", 24, 0);

    std::cout << "✓ Loaded sample TPC-C data" << std::endl;

    // ===============================================
    // TEST 1: NEW ORDER - Warehouse Query (SELECT *)
    // ===============================================
    PrintTestHeader("Test 1: New Order - Warehouse Query");
    {
        OutputCapture capture;
        // Match new_order.cc line: "SELECT * FROM {} WHERE w_id = {}"
        pipeline.ExecuteQuery("SELECT * FROM warehouse WHERE w_id = 1;", 25, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "500", "Should retrieve warehouse tax rate (500)");
        AssertContains(output, "1 row", "Should return 1 row");
    }

    // ===============================================
    // TEST 2: NEW ORDER - District Query (SELECT *)
    // ===============================================
    PrintTestHeader("Test 2: New Order - District Query");
    {
        OutputCapture capture;
        // Match new_order.cc line: "SELECT * FROM {} WHERE d_id = {} AND d_w_id = {}"
        pipeline.ExecuteQuery("SELECT * FROM district WHERE d_id = 1 AND d_w_id = 1;", 26, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "300", "Should retrieve district tax rate");
        AssertContains(output, "3001", "Should retrieve next order ID (3001)");
    }

    // ===============================================
    // TEST 3: NEW ORDER - Customer Query (SELECT *)
    // ===============================================
    PrintTestHeader("Test 3: New Order - Customer Query");
    {
        OutputCapture capture;
        // Match new_order.cc line: "SELECT * FROM {} WHERE c_id = {} AND c_d_id = {} AND c_w_id = {}"
        pipeline.ExecuteQuery("SELECT * FROM customer WHERE c_id = 1 AND c_d_id = 1 AND c_w_id = 1;", 27, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "500", "Should retrieve customer discount");
        AssertContains(output, "Smith", "Should retrieve customer last name");
        AssertContains(output, "GC", "Should retrieve customer credit");
    }

    // ===============================================
    // TEST 4: NEW ORDER - Item Lookup (SELECT *)
    // ===============================================
    PrintTestHeader("Test 4: New Order - Item Query");
    {
        OutputCapture capture;
        // Match new_order.cc line: "SELECT * FROM {} WHERE i_id = {}"
        pipeline.ExecuteQuery("SELECT * FROM item WHERE i_id = 1;", 28, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "1000", "Should retrieve item price");
        AssertContains(output, "Item_1", "Should retrieve item name");
    }

    // ===============================================
    // TEST 5: NEW ORDER - Stock Query and Update (SELECT *)
    // ===============================================
    PrintTestHeader("Test 5: New Order - Stock Query");
    {
        OutputCapture capture;
        // Match new_order.cc line: "SELECT * FROM {} WHERE s_i_id = {} AND s_w_id = {}"
        pipeline.ExecuteQuery("SELECT * FROM stock WHERE s_i_id = 1 AND s_w_id = 1;", 29, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "50", "Should retrieve stock quantity");
    }

    {
        OutputCapture capture;
        // Match new_order.cc stock update pattern
        pipeline.ExecuteQuery("UPDATE stock SET s_quantity = 45, s_ytd = 105, s_order_cnt = 11 WHERE s_i_id = 1 AND s_w_id = 1;", 30, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "1 row", "Should update 1 stock row");
    }

    // ===============================================
    // TEST 6: PAYMENT - Warehouse Query and Update (SELECT *)
    // ===============================================
    PrintTestHeader("Test 6: Payment - Warehouse YTD Update");
    {
        OutputCapture capture;
        // Match payment.cc pattern: SELECT *, then UPDATE
        pipeline.ExecuteQuery("SELECT * FROM warehouse WHERE w_id = 1;", 31, 0);
        std::string output = capture.GetOutput();
        // Verify warehouse data before update
    }
    
    {
        OutputCapture capture;
        // Match payment.cc line: "UPDATE {} SET w_ytd = {} WHERE w_id = {}"
        pipeline.ExecuteQuery("UPDATE warehouse SET w_ytd = 1005000 WHERE w_id = 1;", 32, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "1 row", "Should update 1 warehouse row");
    }

    {
        OutputCapture capture;
        // Verify the update
        pipeline.ExecuteQuery("SELECT w_ytd FROM warehouse WHERE w_id = 1;", 33, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "1005000", "Should retrieve updated YTD");
    }

    // ===============================================
    // TEST 7: PAYMENT - Customer by Last Name (Secondary Index)
    // ===============================================
    PrintTestHeader("Test 7: Payment - Customer Lookup by Last Name");
    {
        OutputCapture capture;
        // Match payment.cc line: "SELECT * FROM {} WHERE c_d_id = {} AND c_w_id = {} AND c_last = '{}' ORDER BY c_first"
        pipeline.ExecuteQuery("SELECT * FROM customer WHERE c_d_id = 1 AND c_w_id = 1 AND c_last = 'Smith' ORDER BY c_first;", 34, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "John", "Should find John Smith");
        AssertContains(output, "Bob", "Should find Bob Smith");
        AssertContains(output, "2 row", "Should return 2 customers with last name Smith");
    }

    // ===============================================
    // TEST 8: ORDER STATUS - Most Recent Order (ORDER BY DESC LIMIT 1)
    // ===============================================
    PrintTestHeader("Test 8: Order Status - Most Recent Order");
    {
        OutputCapture capture;
        // Match order_status.cc line: "SELECT * FROM {} WHERE o_w_id = {} AND o_d_id = {} AND o_c_id = {} ORDER BY o_id DESC LIMIT 1"
        pipeline.ExecuteQuery("SELECT * FROM oorder WHERE o_w_id = 1 AND o_d_id = 1 AND o_c_id = 1 ORDER BY o_id DESC LIMIT 1;", 35, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "2993", "Should retrieve most recent order (2993)");
        AssertContains(output, "1 row", "Should return 1 order");
    }

    // ===============================================
    // TEST 9: ORDER STATUS - Order Lines for Order (SELECT *)
    // ===============================================
    PrintTestHeader("Test 9: Order Status - Order Lines");
    {
        OutputCapture capture;
        // Match order_status.cc line: "SELECT * FROM {} WHERE ol_o_id = {} AND ol_d_id = {} AND ol_w_id = {} AND ol_number < {}"
        pipeline.ExecuteQuery("SELECT * FROM order_line WHERE ol_o_id = 2993 AND ol_d_id = 1 AND ol_w_id = 1;", 36, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "1 row", "Order 2993 should have 1 line");
    }

    // ===============================================
    // TEST 10: DELIVERY - Find Oldest New Order (MIN or ORDER BY LIMIT 1)
    // ===============================================
    PrintTestHeader("Test 10: Delivery - Find Oldest New Order");
    {
        OutputCapture capture;
        // Match delivery.cc line: "SELECT MIN(no_o_id) FROM {} WHERE no_d_id = {} AND no_w_id = {}"
        pipeline.ExecuteQuery("SELECT MIN(no_o_id) FROM new_order WHERE no_d_id = 1 AND no_w_id = 1;", 37, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "2991", "Should find oldest new order (2991)");
    }

    // ===============================================
    // TEST 11: DELIVERY - Delete New Order
    // ===============================================
    PrintTestHeader("Test 11: Delivery - Delete New Order");
    {
        OutputCapture capture;
        // Match delivery.cc line: "DELETE FROM {} WHERE no_o_id = {} AND no_d_id = {} AND no_w_id = {}"
        pipeline.ExecuteQuery("DELETE FROM new_order WHERE no_o_id = 2991 AND no_d_id = 1 AND no_w_id = 1;", 38, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "1 row", "Should delete 1 new order");
    }

    {
        OutputCapture capture;
        pipeline.ExecuteQuery("SELECT no_o_id FROM new_order WHERE no_o_id = 2991 AND no_d_id = 1 AND no_w_id = 1;", 39, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "0 row", "Order should be deleted");
    }

    // ===============================================
    // TEST 12: DELIVERY - Query Order then Update Carrier (SELECT * then UPDATE)
    // ===============================================
    PrintTestHeader("Test 12: Delivery - Update Order Carrier");
    {
        OutputCapture capture;
        // Match delivery.cc line: "SELECT * FROM {} WHERE o_id = {} AND o_d_id = {} AND o_w_id = {}"
        pipeline.ExecuteQuery("SELECT * FROM oorder WHERE o_id = 2991 AND o_d_id = 1 AND o_w_id = 1;", 40, 0);
        std::string output = capture.GetOutput();
        // Should find the order before update
    }
    
    {
        OutputCapture capture;
        // Match delivery.cc line: "UPDATE {} SET o_carrier_id = {} WHERE o_id = {} AND o_d_id = {} AND o_w_id = {}"
        pipeline.ExecuteQuery("UPDATE oorder SET o_carrier_id = 5 WHERE o_id = 2991 AND o_d_id = 1 AND o_w_id = 1;", 41, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "1 row", "Should update 1 order");
    }

    // ===============================================
    // TEST 13: DELIVERY - Query Order Lines then Update Delivery Date (SELECT * then UPDATE)
    // ===============================================
    PrintTestHeader("Test 13: Delivery - Update Order Lines");
    {
        OutputCapture capture;
        // Match delivery.cc line: "SELECT * FROM {} WHERE ol_o_id = {} AND ol_d_id = {} AND ol_w_id = {}"
        pipeline.ExecuteQuery("SELECT * FROM order_line WHERE ol_o_id = 2991 AND ol_d_id = 1 AND ol_w_id = 1;", 42, 0);
        std::string output = capture.GetOutput();
        // Should find 2 order lines
    }
    
    {
        OutputCapture capture;
        // Match delivery.cc line: "UPDATE {} SET ol_delivery_d = {} WHERE ol_o_id = {} AND ol_d_id = {} AND ol_w_id = {}"
        pipeline.ExecuteQuery("UPDATE order_line SET ol_delivery_d = 1640995800 WHERE ol_o_id = 2991 AND ol_d_id = 1 AND ol_w_id = 1;", 43, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "2 row", "Should update 2 order lines");
    }

    // ===============================================
    // TEST 14: STOCK LEVEL - Get Next Order ID from District (SELECT d_next_o_id)
    // ===============================================
    PrintTestHeader("Test 14: Stock Level - District Query");
    {
        OutputCapture capture;
        // Match stock_level.cc line: "SELECT d_next_o_id FROM {} WHERE d_id = {} AND d_w_id = {}"
        pipeline.ExecuteQuery("SELECT d_next_o_id FROM district WHERE d_id = 1 AND d_w_id = 1;", 44, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "3001", "Should retrieve next_o_id");
    }

    // ===============================================
    // TEST 15: STOCK LEVEL - Recent Order Lines (Range Query for last 20 orders)
    // ===============================================
    PrintTestHeader("Test 15: Stock Level - Recent Order Lines");
    {
        OutputCapture capture;
        // Match stock_level.cc line: "SELECT ol_i_id FROM {} WHERE ol_w_id = {} AND ol_d_id = {} AND ol_o_id < {} AND ol_o_id >= {}"
        // For testing: next_o_id=3001, so range is [2981, 3001)
        pipeline.ExecuteQuery("SELECT ol_i_id FROM order_line WHERE ol_w_id = 1 AND ol_d_id = 1 AND ol_o_id < 3001 AND ol_o_id >= 2981;", 45, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "5 row", "Should return 5 order lines from last 20 orders");
    }

    // ===============================================
    // TEST 16: STOCK LEVEL - Stock Below Threshold (point reads per item)
    // ===============================================
    PrintTestHeader("Test 16: Stock Level - Stock Below Threshold");
    {
        OutputCapture capture;
        // Match stock_level.cc pattern: "SELECT s_i_id FROM {} WHERE s_w_id = {} AND s_i_id = {} AND s_quantity < {}"
        // This tests the per-item lookup pattern (join-free version)
        pipeline.ExecuteQuery("SELECT s_i_id FROM stock WHERE s_w_id = 1 AND s_i_id = 2 AND s_quantity < 20;", 46, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "2", "Should find item with quantity 15");
        AssertContains(output, "1 row", "Only 1 stock item below threshold");
    }

    // ===============================================
    // TEST 17: Multi-Warehouse Scenario
    // ===============================================
    PrintTestHeader("Test 17: Multi-Warehouse - Add Second Warehouse");
    {
        OutputCapture capture;
        pipeline.ExecuteQuery("INSERT INTO warehouse VALUES (2, 'Warehouse_2', '789 Second St', '', 'City2', 'ST', '54321', 600, 2000000);", 47, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "1 row", "Should insert warehouse 2");
    }

    {
        OutputCapture capture;
        // Match new_order.cc pattern: multi-warehouse inserts use full row insertion
        pipeline.ExecuteQuery("INSERT INTO stock VALUES (1, 2, 30, 'dist2_01', 'dist2_02', 'dist2_03', 'dist2_04', 'dist2_05', 'dist2_06', 'dist2_07', 'dist2_08', 'dist2_09', 'dist2_10', 50, 5, 1, 'Stock w2');", 48, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "1 row", "Should insert stock for warehouse 2");
    }

    {
        OutputCapture capture;
        // Match delivery.cc pattern: "SELECT * FROM stock WHERE s_w_id = {} AND s_i_id = {}"
        pipeline.ExecuteQuery("SELECT * FROM stock WHERE s_i_id = 1 ORDER BY s_w_id;", 49, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "2 row", "Should return stock from both warehouses");
    }

    // ===============================================
    // TEST 18: Complex Composite Key Queries
    // ===============================================
    PrintTestHeader("Test 18: Complex Composite Key Lookups");
    {
        OutputCapture capture;
        // Match payment.cc pattern: "SELECT * FROM customer WHERE c_w_id = {} AND c_d_id = {} AND c_id = {}"
        pipeline.ExecuteQuery("SELECT * FROM customer WHERE c_w_id = 1 AND c_d_id = 1 AND c_id = 2;", 50, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "Jane", "Should find customer with composite key");
        AssertContains(output, "Doe", "Should retrieve customer last name");
    }

    {
        OutputCapture capture;
        // Match stock_level.cc range pattern: "SELECT * FROM order_line WHERE ol_w_id = {} AND ol_d_id = {} AND ol_o_id < {} AND ol_o_id >= {}"
        pipeline.ExecuteQuery("SELECT * FROM order_line WHERE ol_w_id = 1 AND ol_d_id = 1 AND ol_o_id <= 2994 AND ol_o_id >= 2992;", 51, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "3 row", "Should return order lines in range");
    }

    // ===============================================
    // TEST 19: Range Predicates on Non-Key Columns
    // ===============================================
    PrintTestHeader("Test 19: Range Predicates on Stock Quantity");
    {
        OutputCapture capture;
        // Match stock_level.cc pattern: "SELECT * FROM stock WHERE s_w_id = {} AND s_quantity < {}"
        // Extended to test range on non-key column (s_quantity)
        pipeline.ExecuteQuery("SELECT * FROM stock WHERE s_w_id = 1 AND s_quantity >= 10 AND s_quantity <= 60;", 52, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "2 row", "Should return items with quantity between 10 and 60");
    }

    // ===============================================
    // TEST 20: IN Predicate
    // ===============================================
    PrintTestHeader("Test 20: IN Predicate on Items");
    {
        OutputCapture capture;
        // Match new_order.cc pattern: "SELECT * FROM item WHERE i_id = {}"
        // Extended to test IN predicate (multiple i_id values)
        pipeline.ExecuteQuery("SELECT * FROM item WHERE i_id IN (1, 3);", 53, 0);
        std::string output = capture.GetOutput();
        AssertContains(output, "Item_1", "Should include item 1");
        AssertContains(output, "Item_3", "Should include item 3");
        AssertContains(output, "2 row", "Should return 2 items");
    }

    // Print test summary
    g_test_stats.PrintSummary();
    return (g_test_stats.failed > 0) ? 1 : 0;
}
