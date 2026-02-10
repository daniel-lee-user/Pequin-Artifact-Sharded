/*
 * Example: Using the Parameterized Timestamp Interface
 * 
 * This example demonstrates how to execute queries with custom
 * timestamps and client IDs for multi-version concurrency control.
 */

#include <iostream>
#include "catalog/catalog.h"
#include "pipeline/execution_pipeline.h"

// Mock transaction manager for demonstration
class SimpleTransactionManager {
 public:
  uint64_t GetNextTimestamp() { return ++current_timestamp_; }
  uint32_t GetClientId() const { return client_id_; }
  
  SimpleTransactionManager(uint32_t client_id) 
      : client_id_(client_id), current_timestamp_(0) {}
  
 private:
  uint32_t client_id_;
  uint64_t current_timestamp_;
};

int main() {
  // Setup
  sharddb::catalog::Catalog catalog;
  sharddb::pipeline::ExecutionPipeline pipeline(&catalog);
  SimpleTransactionManager tx_mgr(0);  // Client 0
  
  std::cout << "=== Parameterized Timestamp Interface Examples ===\n\n";
  
  // Example 1: Using default parameters (backward compatibility)
  std::cout << "Example 1: Default parameters (1:0)\n";
  pipeline.ExecuteQuery("CREATE TABLE accounts (id INT, balance INT);");
  pipeline.ExecuteQuery("INSERT INTO accounts VALUES (1, 1000);");
  std::cout << "\n";
  
  // Example 2: Explicit timestamp, default client
  std::cout << "Example 2: Custom timestamp=42, default client=0\n";
  pipeline.ExecuteQuery("INSERT INTO accounts VALUES (2, 2000);", 42);
  std::cout << "\n";
  
  // Example 3: Both timestamp and client ID
  std::cout << "Example 3: Custom timestamp=100, client=5\n";
  pipeline.ExecuteQuery("INSERT INTO accounts VALUES (3, 3000);", 100, 5);
  std::cout << "\n";
  
  // Example 4: Transaction manager integration
  std::cout << "Example 4: Using transaction manager\n";
  uint64_t ts = tx_mgr.GetNextTimestamp();
  uint32_t client = tx_mgr.GetClientId();
  std::cout << "Transaction manager assigned timestamp=" << ts 
            << ", client=" << client << "\n";
  pipeline.ExecuteQuery("INSERT INTO accounts VALUES (4, 4000);", ts, client);
  std::cout << "\n";
  
  // Example 5: Simulating concurrent clients
  std::cout << "Example 5: Simulating two concurrent clients at same timestamp\n";
  uint64_t concurrent_ts = 200;
  pipeline.ExecuteQuery("INSERT INTO accounts VALUES (5, 5000);", concurrent_ts, 1);
  pipeline.ExecuteQuery("INSERT INTO accounts VALUES (6, 6000);", concurrent_ts, 2);
  std::cout << "\n";
  
  // Example 6: Time-ordered sequence
  std::cout << "Example 6: Time-ordered INSERT sequence\n";
  for (int i = 1; i <= 3; i++) {
    uint64_t ts = 1000 + i * 10;
    std::string query = "INSERT INTO accounts VALUES (" 
                       + std::to_string(10 + i) + ", " 
                       + std::to_string((10 + i) * 100) + ");";
    std::cout << "  Inserting at timestamp " << ts << "\n";
    pipeline.ExecuteQuery(query, ts, 0);
  }
  
  std::cout << "\n=== All examples complete ===\n";
  std::cout << "\nKey Points:\n";
  std::cout << "• Default parameters maintain backward compatibility\n";
  std::cout << "• Timestamps can be provided for version control\n";
  std::cout << "• Client IDs enable multi-client tracking\n";
  std::cout << "• Easy integration with transaction managers\n";
  
  return 0;
}
