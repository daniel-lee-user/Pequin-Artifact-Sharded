# Test Validation Framework

## Overview

This directory contains a lightweight C++ test framework (`test_utils.h`) that enables automated validation of query execution outputs. The framework provides:

- **Output Capture**: Capture stdout from queries while optionally displaying it
- **Assertions**: Validate outputs against expected patterns, row counts, and content
- **Regex Matching**: Use regular expressions for flexible output validation
- **Test Statistics**: Track and report pass/fail rates
- **Colorized Output**: Clear visual feedback with ANSI colors

## Quick Start

### Basic Test Structure

```cpp
#include "test_utils.h"
using namespace sharddb::test;

int main() {
  PrintSectionHeader("My Test Suite");
  
  Catalog catalog;
  ExecutionPipeline pipeline(&catalog);
  
  PrintTestHeader("Test 1: Create Table");
  {
    OutputCapture capture;  // Automatically prints captured output
    pipeline.ExecuteQuery("CREATE TABLE users (id INT, name VARCHAR(50));", 1, 0);
    std::string output = capture.GetOutput();
    AssertContains(output, "users", "Should create users table");
  }
  
  // Print summary and return exit code
  g_test_stats.PrintSummary();
  return (g_test_stats.failed > 0) ? 1 : 0;
}
```

## API Reference

### Headers and Display

#### `PrintSectionHeader(title)`
Prints a major section header with cyan color and borders.

```cpp
PrintSectionHeader("Secondary Index Tests");
```
**Output:**
```
========================================
  Secondary Index Tests
========================================
```

#### `PrintTestHeader(title)`
Prints a test subsection header with blue color.

```cpp
PrintTestHeader("Test 1: CREATE INDEX");
```
**Output:**
```
--- Test 1: CREATE INDEX ---
```

### Output Capture

#### `OutputCapture`
Captures stdout output and optionally redisplays it.

**Constructor:**
```cpp
OutputCapture(bool print_captured = true)
```
- `print_captured = true`: Automatically print captured output in destructor (default)
- `print_captured = false`: Capture silently without printing

**Methods:**
- `std::string GetOutput() const`: Get the captured output string
- `void Clear()`: Clear the captured buffer

**Example:**
```cpp
{
  OutputCapture capture;  // Auto-print on destruction
  pipeline.ExecuteQuery("SELECT * FROM users;", 1, 0);
  std::string output = capture.GetOutput();
  // Validate output...
}  // Output automatically printed here
```

**Silent Capture:**
```cpp
{
  OutputCapture capture(false);  // Don't print
  pipeline.ExecuteQuery("SHOW TABLES;", 1, 0);
  std::string output = capture.GetOutput();
  // Only validation messages printed
}
```

### Assertion Functions

All assertions automatically:
- Print ✓ PASS (green) or ✗ FAIL (red)
- Update global test statistics (`g_test_stats`)
- Display the test name
- Show expected vs actual on failure

#### `AssertTrue(condition, test_name, message="")`
Asserts a boolean condition is true.

```cpp
AssertTrue(table_entry != nullptr, "Table should exist in catalog");
AssertTrue(indexes.size() == 3, "Should have 3 indexes", "Expected composite index");
```

#### `AssertFalse(condition, test_name, message="")`
Asserts a boolean condition is false.

```cpp
AssertFalse(output.empty(), "Output should not be empty");
```

#### `AssertEquals(actual, expected, test_name)`
Asserts string equality.

```cpp
AssertEquals(result, "SUCCESS", "Query should return SUCCESS");
```

#### `AssertContains(haystack, needle, test_name)`
Asserts a string contains a substring.

```cpp
AssertContains(output, "Alice", "Result should contain Alice");
AssertContains(output, "created successfully", "Should confirm creation");
```

#### `AssertRegexMatch(text, pattern, test_name)`
Asserts text matches a regex pattern.

```cpp
AssertRegexMatch(output, "Index.*idx_\\w+.*created", "Should create named index");
AssertRegexMatch(output, "Query returned \\d+ row\\(s\\)", "Should report row count");
```

**Common Patterns:**
- `\\d+` - One or more digits
- `\\w+` - One or more word characters
- `.*` - Zero or more of any character
- `(foo|bar)` - Match either "foo" or "bar"

#### `AssertRowCount(output, expected_count, test_name)`
Asserts query output contains specific row count. Searches for pattern "Query returned X row(s)".

```cpp
AssertRowCount(output, 8, "Should return 8 employees");
AssertRowCount(output, 0, "Empty result set expected");
```

### Test Statistics

#### `g_test_stats`
Global test statistics object that tracks results.

**Properties:**
- `int total` - Total number of assertions
- `int passed` - Number of passed assertions
- `int failed` - Number of failed assertions

**Methods:**
- `void RecordPass()` - Increment pass count (called by assert functions)
- `void RecordFail()` - Increment fail count (called by assert functions)
- `void PrintSummary()` - Print formatted test summary

**Example:**
```cpp
int main() {
  // ... run tests ...
  
  g_test_stats.PrintSummary();
  return (g_test_stats.failed > 0) ? 1 : 0;
}
```

**Summary Output:**
```
========================================
           TEST SUMMARY
========================================
Total Tests:  21
Passed:       21
Failed:       0
Pass Rate:    100%
========================================
✓ ALL TESTS PASSED!
```

## Usage Patterns

### Pattern 1: Query with Output Validation

```cpp
PrintTestHeader("Test: SELECT with WHERE clause");
{
  OutputCapture capture;
  pipeline.ExecuteQuery("SELECT * FROM users WHERE age > 25;", 10, 0);
  std::string output = capture.GetOutput();
  
  AssertRowCount(output, 5, "Should return 5 users");
  AssertContains(output, "Alice", "Should include Alice");
  AssertRegexMatch(output, "age.*[3-9]\\d", "Ages should be > 25");
}
```

### Pattern 2: DDL Operation Validation

```cpp
PrintTestHeader("Test: CREATE INDEX");
{
  OutputCapture capture;
  pipeline.ExecuteQuery("CREATE INDEX idx_name ON users(name);", 1, 0);
  std::string output = capture.GetOutput();
  
  AssertRegexMatch(output, "Index.*idx_name.*created", "Should create index");
}

// Verify index exists
auto* table = catalog.GetTable("users");
AssertTrue(table != nullptr, "Table should exist");
AssertTrue(table->GetAllIndexes().size() == 1, "Should have 1 index");
```

### Pattern 3: Multiple Assertions per Query

```cpp
{
  OutputCapture capture;
  pipeline.ExecuteQuery("SELECT id, name, salary FROM employees WHERE dept = 'Sales';", 10, 0);
  std::string output = capture.GetOutput();
  
  AssertRowCount(output, 3, "Sales department has 3 employees");
  AssertContains(output, "Bob", "Bob is in Sales");
  AssertContains(output, "Frank", "Frank is in Sales");
  AssertContains(output, "Iris", "Iris is in Sales");
  AssertRegexMatch(output, "salary.*[5-9]\\d{4}", "Salaries in expected range");
}
```

### Pattern 4: Silent Capture for Complex Validation

```cpp
{
  OutputCapture capture(false);  // Don't auto-print
  pipeline.ExecuteQuery("SELECT * FROM large_table;", 10, 0);
  std::string output = capture.GetOutput();
  
  // Do complex validation
  int row_count = CountRows(output);
  AssertTrue(row_count > 1000, "Should have over 1000 rows");
  
  // Optionally print summary
  std::cout << "Processed " << row_count << " rows" << std::endl;
}
```

### Pattern 5: MVCC Validation

```cpp
PrintTestHeader("Test: Time-Travel Query");
{
  std::cout << "State at timestamp 5:" << std::endl;
  OutputCapture capture;
  pipeline.ExecuteQuery("SELECT * FROM users;", 5, 0);
  std::string output = capture.GetOutput();
  AssertRowCount(output, 3, "Had 3 users at timestamp 5");
}

{
  std::cout << "State at timestamp 10:" << std::endl;
  OutputCapture capture;
  pipeline.ExecuteQuery("SELECT * FROM users;", 10, 0);
  std::string output = capture.GetOutput();
  AssertRowCount(output, 5, "Have 5 users at timestamp 10");
}
```

## Best Practices

### 1. Use Descriptive Test Names
```cpp
// Good
AssertContains(output, "Alice", "Result should include Alice from Engineering dept");

// Less helpful
AssertContains(output, "Alice", "Test 5");
```

### 2. Group Related Assertions
```cpp
PrintTestHeader("Test 3: Index Creation and Verification");
{
  OutputCapture capture;
  pipeline.ExecuteQuery("CREATE INDEX idx ON table(col);", 1, 0);
  AssertRegexMatch(capture.GetOutput(), "created", "Index creation");
}
{
  auto* table = catalog.GetTable("table");
  AssertTrue(table != nullptr, "Table exists");
  AssertTrue(table->GetAllIndexes().size() == 1, "Index registered");
}
```

### 3. Use Regex for Flexible Matching
```cpp
// Instead of exact string matching:
AssertContains(output, "Index 'idx_name' created successfully on table 'users'.");

// Use regex for robustness:
AssertRegexMatch(output, "Index.*idx_name.*created.*users", "Index creation message");
```

### 4. Print Context Before Validation
```cpp
{
  std::cout << "\nVerifying Engineering department:" << std::endl;
  OutputCapture capture;
  pipeline.ExecuteQuery("SELECT * FROM employees WHERE dept = 'Engineering';", 10, 0);
  std::string output = capture.GetOutput();
  AssertRowCount(output, 4, "4 Engineering employees");
}
```

### 5. Return Proper Exit Code
```cpp
int main() {
  // ... tests ...
  g_test_stats.PrintSummary();
  
  // Non-zero exit code on failure for CI/CD integration
  return (g_test_stats.failed > 0) ? 1 : 0;
}
```

## Common Regex Patterns

| Pattern | Meaning | Example |
|---------|---------|---------|
| `\d` | Single digit | `\d` matches "5" |
| `\d+` | One or more digits | `\d+` matches "123" |
| `\w` | Word character (a-z, A-Z, 0-9, _) | `\w+` matches "hello" |
| `\s` | Whitespace | `\s+` matches "   " |
| `.` | Any character | `a.c` matches "abc" |
| `.*` | Zero or more of any character | `a.*z` matches "abcxyz" |
| `(foo\|bar)` | Alternation (OR) | Matches "foo" or "bar" |
| `[0-9]` | Character class | Matches any digit |
| `[a-zA-Z]` | Character class | Matches any letter |
| `^` | Start of string | `^Hello` matches "Hello world" |
| `$` | End of string | `world$` matches "Hello world" |

**Example Usage:**
```cpp
// Match table creation with any name
AssertRegexMatch(output, "Table '\\w+' created", "Table creation");

// Match numeric ID
AssertRegexMatch(output, "id:\\s*\\d+", "ID field");

// Match row count message
AssertRegexMatch(output, "Query returned \\d+ row\\(s\\)", "Row count message");

// Match either success message
AssertRegexMatch(output, "(created|inserted|updated) successfully", "Success message");
```

## Color Codes

The framework uses ANSI color codes for terminal output:

| Color | Usage | Macro |
|-------|-------|-------|
| Green | PASS indicators | `GREEN` |
| Red | FAIL indicators | `RED` |
| Cyan | Section headers | `CYAN` |
| Blue | Test headers | `BLUE` |
| Bold | Emphasis | `BOLD` |
| Reset | Reset formatting | `RESET` |

## Example: Complete Test File

See `test_secondary_index.cpp` for a complete example with:
- Multiple test sections
- Output capture and validation
- Regex pattern matching
- Row count assertions
- Content validation
- Test summary reporting

## Converting Existing Tests

To convert an existing test file:

1. **Add includes:**
   ```cpp
   #include "test_utils.h"
   using namespace sharddb::test;
   ```

2. **Replace print statements with headers:**
   ```cpp
   // Before
   std::cout << "========== Test 1 ==========" << std::endl;
   
   // After
   PrintTestHeader("Test 1: Description");
   ```

3. **Wrap queries with OutputCapture:**
   ```cpp
   // Before
   pipeline.ExecuteQuery("SELECT * FROM users;", 1, 0);
   
   // After
   {
     OutputCapture capture;
     pipeline.ExecuteQuery("SELECT * FROM users;", 1, 0);
     std::string output = capture.GetOutput();
     AssertRowCount(output, 5, "Should return 5 users");
   }
   ```

4. **Add test summary:**
   ```cpp
   // At end of main()
   g_test_stats.PrintSummary();
   return (g_test_stats.failed > 0) ? 1 : 0;
   ```

## Troubleshooting

### Tests pass but no output shown
Make sure `OutputCapture` is using default constructor (auto-print enabled):
```cpp
OutputCapture capture;  // Correct - will print
OutputCapture capture(false);  // Captures silently
```

### Regex not matching
Remember to escape special characters with double backslash:
```cpp
// Wrong: "\d+" (escaped for C++ string, but not regex)
AssertRegexMatch(output, "\d+", "test");

// Correct: "\\d+" (escaped for both C++ string and regex)
AssertRegexMatch(output, "\\d+", "test");
```

### Output captured twice
Don't manually print captured output if using default constructor:
```cpp
{
  OutputCapture capture;  // Auto-prints
  pipeline.ExecuteQuery("...", 1, 0);
  std::string output = capture.GetOutput();
  // Don't: std::cout << output;  // Would print twice
  AssertContains(output, "foo", "test");
}  // Auto-printed here
```

## Next Steps

1. Convert remaining test files to use this framework
2. Add more specific assertions as needed
3. Consider integrating with CI/CD for automated testing
4. Document expected outputs for each query type
