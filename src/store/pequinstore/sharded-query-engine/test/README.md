# Test Directory

This directory contains all test files for the sharded query engine.

## Test Files

### Basic Tests
- **main_test.cpp** - Basic CREATE TABLE and INSERT tests with parameterized timestamps
- **queryexec-test.cpp** - Query execution tests

### DML Tests
- **test_update_delete.cpp** - UPDATE and DELETE statement tests
- **test_update_predicates.cpp** - UPDATE with WHERE clause predicates
- **test_update_all_rows.cpp** - UPDATE all rows in a table

### Query Tests
- **test_seq_scan.cpp** - Sequential scan tests
- **test_predicates.cpp** - WHERE clause predicate tests
- **test_advanced_predicates.cpp** - Complex predicate tests (AND, OR, BETWEEN, IN)
- **test_secondary_index.cpp** - Secondary index tests with B+ tree

### Architecture Tests
- **test_architecture.cpp** - Overall architecture and integration tests

### Examples
- **example_parameterized_usage.cpp** - Example showing parameterized timestamp usage

## Building Tests

The Makefile automatically builds all tests:

```bash
# Build all tests
make all

# Build specific test
make test-secondary-index
make sharddb-test
make test-predicates
```

## Running Tests

```bash
# Set library path
export LD_LIBRARY_PATH=./third_party/sql-parser:$LD_LIBRARY_PATH

# Run specific test
./test-secondary-index
./sharddb-test
./test-predicates
```

## Test Organization

Tests are organized by functionality:

```
test/
├── main_test.cpp                    - Basic functionality
├── queryexec-test.cpp               - Query execution
├── test_seq_scan.cpp                - Sequential scans
├── test_predicates.cpp              - Simple predicates
├── test_advanced_predicates.cpp     - Complex predicates
├── test_update_delete.cpp           - DML operations
├── test_update_predicates.cpp       - Conditional updates
├── test_update_all_rows.cpp         - Bulk updates
├── test_secondary_index.cpp         - Index operations
├── test_architecture.cpp            - Integration tests
└── example_parameterized_usage.cpp  - Usage examples
```

## Adding New Tests

1. Create a new `.cpp` file in the `test/` directory
2. Add a target in the Makefile:
   ```makefile
   TARGET_NEW = my-new-test
   
   $(TARGET_NEW): $(OBJ_FILES) test/my_new_test.o
       $(CXX) $(CFLAGS) -o $@ $^ $(LDFLAGS)
   ```
3. Add `$(TARGET_NEW)` to the `all:` target
4. Add `$(TARGET_NEW)` to the `clean:` target

The Makefile will automatically:
- Find and compile your test file
- Link it with all library object files
- Generate the test executable

## Test Structure

Each test typically follows this structure:

```cpp
#include <iostream>
#include "catalog/catalog.h"
#include "pipeline/execution_pipeline.h"

int main() {
    sharddb::catalog::Catalog catalog;
    sharddb::pipeline::ExecutionPipeline pipeline(&catalog);
    
    // Test 1: Setup
    std::cout << "=== Test 1: CREATE TABLE ===" << std::endl;
    pipeline.ExecuteQuery("CREATE TABLE ...");
    
    // Test 2: Operations
    std::cout << "=== Test 2: INSERT DATA ===" << std::endl;
    pipeline.ExecuteQuery("INSERT INTO ...");
    
    // Test 3: Verification
    std::cout << "=== Test 3: SELECT DATA ===" << std::endl;
    pipeline.ExecuteQuery("SELECT * FROM ...");
    
    return 0;
}
```

## Notes

- All test files have `main()` functions and are standalone executables
- Tests use the `ExecutionPipeline` interface for SQL execution
- Each test creates its own catalog instance (clean state)
- Tests output results to stdout for verification
