#!/bin/bash

# Script to run all tests in the sharded-query-engine test suite
# Usage: ./run_all_tests.sh [test-pattern...]
# Examples:
#   ./run_all_tests.sh                    # Run all tests
#   ./run_all_tests.sh test-partial-key   # Run only partial-key test
#   ./run_all_tests.sh test-update test-delete  # Run multiple specific tests
#   ./run_all_tests.sh test-*-predicates  # Run all predicate tests (pattern matching)

# Don't exit on error - we want to run all tests even if some fail
set +e

# Show help message
if [ "$1" == "-h" ] || [ "$1" == "--help" ]; then
    echo "Usage: $0 [test-pattern...]"
    echo ""
    echo "Run tests in the sharded-query-engine test suite."
    echo ""
    echo "Options:"
    echo "  -h, --help          Show this help message"
    echo "  -l, --list          List all available tests without running them"
    echo ""
    echo "Examples:"
    echo "  $0                           # Run all tests"
    echo "  $0 test-partial-key-scan     # Run only the partial-key-scan test"
    echo "  $0 test-update test-delete   # Run multiple specific tests"
    echo "  $0 '*predicates'             # Run all tests ending with 'predicates'"
    echo "  $0 'test-*-index'            # Run all index-related tests"
    echo ""
    exit 0
fi

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Test directory
TEST_DIR=".obj/store/pequinstore/sharded-query-engine"

# Check if test directory exists
if [ ! -d "$TEST_DIR" ]; then
    echo -e "${RED}Error: Test directory $TEST_DIR not found${NC}"
    echo "Please run 'make' first to build the tests"
    exit 1
fi

# List mode
if [ "$1" == "-l" ] || [ "$1" == "--list" ]; then
    echo -e "${BLUE}Available tests:${NC}"
    find "$TEST_DIR" -name "test-*" -type f -executable | sort | while read test; do
        echo "  $(basename "$test")"
    done
    exit 0
fi

# Find all test executables
if [ $# -eq 0 ]; then
    # No arguments - run all tests
    TESTS=$(find "$TEST_DIR" -name "test-*" -type f -executable | sort)
else
    # Arguments provided - filter tests based on patterns
    TESTS=""
    for pattern in "$@"; do
        # Add wildcard matching if pattern doesn't include path
        if [[ "$pattern" != */* ]]; then
            pattern="$TEST_DIR/$pattern"
        fi
        
        # Find tests matching this pattern
        matching_tests=$(find "$TEST_DIR" -name "*${pattern##*/}*" -type f -executable 2>/dev/null)
        if [ -n "$matching_tests" ]; then
            TESTS="$TESTS"$'\n'"$matching_tests"
        else
            echo -e "${YELLOW}Warning: No tests found matching pattern '${pattern##*/}'${NC}"
        fi
    done
    
    # Remove leading newline and duplicates, then sort
    TESTS=$(echo "$TESTS" | grep -v '^$' | sort -u)
fi

if [ -z "$TESTS" ]; then
    echo -e "${RED}No test executables found${NC}"
    if [ $# -gt 0 ]; then
        echo "No tests matched the provided patterns: $@"
    else
        echo "Please run 'make' first to build the tests"
    fi
    exit 1
fi

# Count total tests
TOTAL_TESTS=$(echo "$TESTS" | wc -l)
PASSED=0
FAILED=0
CRASHED=0

echo -e "${BLUE}========================================${NC}"
echo -e "${BLUE}  Running All Sharded Query Engine Tests${NC}"
echo -e "${BLUE}========================================${NC}"
if [ $# -eq 0 ]; then
    echo -e "Found ${TOTAL_TESTS} test suites (all tests)\n"
else
    echo -e "Found ${TOTAL_TESTS} test suites matching: $*\n"
fi

# Array to store failed tests
declare -a FAILED_TESTS
declare -a CRASHED_TESTS

# Run each test
for test in $TESTS; do
    test_name=$(basename "$test")
    echo -e "${YELLOW}Running: ${test_name}${NC}"
    echo "----------------------------------------"
    
    # Run the test and capture exit code
    "$test" 2>&1
    exit_code=$?
    
    echo ""
    
    # Check exit code
    if [ $exit_code -eq 0 ]; then
        echo -e "${GREEN}✓ PASSED: ${test_name}${NC}\n"
        ((PASSED++))
    elif [ $exit_code -eq 124 ]; then
        echo -e "${RED}✗ TIMEOUT: ${test_name} (exceeded 30 seconds)${NC}\n"
        CRASHED_TESTS+=("$test_name (timeout)")
        ((CRASHED++))
    elif [ $exit_code -eq 134 ] || [ $exit_code -eq 139 ]; then
        echo -e "${RED}✗ CRASHED: ${test_name} (exit code: $exit_code)${NC}\n"
        CRASHED_TESTS+=("$test_name (exit $exit_code)")
        ((CRASHED++))
    else
        echo -e "${RED}✗ FAILED: ${test_name} (exit code: $exit_code)${NC}\n"
        FAILED_TESTS+=("$test_name (exit $exit_code)")
        ((FAILED++))
    fi
done

# Print summary
echo -e "${BLUE}========================================${NC}"
echo -e "${BLUE}           TEST SUMMARY${NC}"
echo -e "${BLUE}========================================${NC}"
echo -e "Total Test Suites: ${TOTAL_TESTS}"
echo -e "${GREEN}Passed:            ${PASSED}${NC}"
echo -e "${RED}Failed:            ${FAILED}${NC}"
echo -e "${RED}Crashed:           ${CRASHED}${NC}"

# Calculate pass rate
if [ $TOTAL_TESTS -gt 0 ]; then
    PASS_RATE=$(awk "BEGIN {printf \"%.1f\", ($PASSED/$TOTAL_TESTS)*100}")
    echo -e "Pass Rate:         ${PASS_RATE}%"
fi

echo -e "${BLUE}========================================${NC}"

# List failed tests
if [ $FAILED -gt 0 ]; then
    echo -e "\n${RED}Failed Tests:${NC}"
    for test in "${FAILED_TESTS[@]}"; do
        echo -e "  - $test"
    done
fi

# List crashed tests
if [ $CRASHED -gt 0 ]; then
    echo -e "\n${RED}Crashed Tests:${NC}"
    for test in "${CRASHED_TESTS[@]}"; do
        echo -e "  - $test"
    done
fi

# Exit with appropriate code
if [ $FAILED -gt 0 ] || [ $CRASHED -gt 0 ]; then
    echo -e "\n${RED}Some tests failed or crashed${NC}"
    exit 1
else
    echo -e "\n${GREEN}All tests passed!${NC}"
    exit 0
fi
