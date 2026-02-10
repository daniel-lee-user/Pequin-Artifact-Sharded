#pragma once

#include <iostream>
#include <sstream>
#include <string>
#include <regex>
#include <vector>
#include <functional>

namespace sharddb {
namespace test {

// ANSI color codes for terminal output
#define RESET   "\033[0m"
#define RED     "\033[31m"
#define GREEN   "\033[32m"
#define YELLOW  "\033[33m"
#define BLUE    "\033[34m"
#define MAGENTA "\033[35m"
#define CYAN    "\033[36m"
#define BOLD    "\033[1m"

// Test statistics
struct TestStats {
  int total = 0;
  int passed = 0;
  int failed = 0;
  
  void RecordPass() { total++; passed++; }
  void RecordFail() { total++; failed++; }
  
  void PrintSummary() const {
    std::cout << "\n" << BOLD << "========================================" << RESET << std::endl;
    std::cout << BOLD << "           TEST SUMMARY" << RESET << std::endl;
    std::cout << BOLD << "========================================" << RESET << std::endl;
    std::cout << "Total Tests:  " << total << std::endl;
    std::cout << GREEN << "Passed:       " << passed << RESET << std::endl;
    if (failed > 0) {
      std::cout << RED << "Failed:       " << failed << RESET << std::endl;
    } else {
      std::cout << "Failed:       " << failed << std::endl;
    }
    double pass_rate = total > 0 ? (100.0 * passed / total) : 0.0;
    std::cout << "Pass Rate:    " << pass_rate << "%" << std::endl;
    std::cout << BOLD << "========================================" << RESET << std::endl;
    
    if (failed == 0) {
      std::cout << GREEN << BOLD << "✓ ALL TESTS PASSED!" << RESET << std::endl;
    } else {
      std::cout << RED << BOLD << "✗ SOME TESTS FAILED" << RESET << std::endl;
    }
  }
};

// Global test statistics
static TestStats g_test_stats;

// Test assertion functions
inline void AssertTrue(bool condition, const std::string& test_name, const std::string& message = "") {
  if (condition) {
    std::cout << GREEN << "✓ PASS" << RESET << " - " << test_name << std::endl;
    g_test_stats.RecordPass();
  } else {
    std::cout << RED << "✗ FAIL" << RESET << " - " << test_name << std::endl;
    if (!message.empty()) {
      std::cout << "  Reason: " << message << std::endl;
    }
    g_test_stats.RecordFail();
  }
}

inline void AssertFalse(bool condition, const std::string& test_name, const std::string& message = "") {
  AssertTrue(!condition, test_name, message);
}

inline void AssertEquals(const std::string& actual, const std::string& expected, 
                         const std::string& test_name) {
  if (actual == expected) {
    std::cout << GREEN << "✓ PASS" << RESET << " - " << test_name << std::endl;
    g_test_stats.RecordPass();
  } else {
    std::cout << RED << "✗ FAIL" << RESET << " - " << test_name << std::endl;
    std::cout << "  Expected: " << expected << std::endl;
    std::cout << "  Actual:   " << actual << std::endl;
    g_test_stats.RecordFail();
  }
}

inline void AssertContains(const std::string& haystack, const std::string& needle, 
                           const std::string& test_name) {
  if (haystack.find(needle) != std::string::npos) {
    std::cout << GREEN << "✓ PASS" << RESET << " - " << test_name << std::endl;
    g_test_stats.RecordPass();
  } else {
    std::cout << RED << "✗ FAIL" << RESET << " - " << test_name << std::endl;
    std::cout << "  Expected to find: " << needle << std::endl;
    std::cout << "  In: " << haystack.substr(0, 100) << "..." << std::endl;
    g_test_stats.RecordFail();
  }
}

inline void AssertNotContains(const std::string& haystack, const std::string& needle, 
                              const std::string& test_name) {
  if (haystack.find(needle) == std::string::npos) {
    std::cout << GREEN << "✓ PASS" << RESET << " - " << test_name << std::endl;
    g_test_stats.RecordPass();
  } else {
    std::cout << RED << "✗ FAIL" << RESET << " - " << test_name << std::endl;
    std::cout << "  Expected NOT to find: " << needle << std::endl;
    std::cout << "  But found in: " << haystack.substr(0, 100) << "..." << std::endl;
    g_test_stats.RecordFail();
  }
}

inline void AssertRegexMatch(const std::string& text, const std::string& pattern, 
                             const std::string& test_name) {
  try {
    std::regex regex_pattern(pattern);
    if (std::regex_search(text, regex_pattern)) {
      std::cout << GREEN << "✓ PASS" << RESET << " - " << test_name << std::endl;
      g_test_stats.RecordPass();
    } else {
      std::cout << RED << "✗ FAIL" << RESET << " - " << test_name << std::endl;
      std::cout << "  Pattern: " << pattern << std::endl;
      std::cout << "  Did not match in: " << text.substr(0, 100) << "..." << std::endl;
      g_test_stats.RecordFail();
    }
  } catch (const std::regex_error& e) {
    std::cout << RED << "✗ FAIL" << RESET << " - " << test_name << std::endl;
    std::cout << "  Invalid regex pattern: " << pattern << std::endl;
    std::cout << "  Error: " << e.what() << std::endl;
    g_test_stats.RecordFail();
  }
}

inline void AssertRowCount(const std::string& output, int expected_count, 
                           const std::string& test_name) {
  // Look for "Query returned X row(s):" pattern
  std::regex count_regex(R"(Query returned (\d+) row\(s\))");
  std::smatch match;
  
  if (std::regex_search(output, match, count_regex)) {
    int actual_count = std::stoi(match[1].str());
    if (actual_count == expected_count) {
      std::cout << GREEN << "✓ PASS" << RESET << " - " << test_name 
                << " (expected " << expected_count << " rows)" << std::endl;
      g_test_stats.RecordPass();
    } else {
      std::cout << RED << "✗ FAIL" << RESET << " - " << test_name << std::endl;
      std::cout << "  Expected row count: " << expected_count << std::endl;
      std::cout << "  Actual row count:   " << actual_count << std::endl;
      g_test_stats.RecordFail();
    }
  } else {
    std::cout << RED << "✗ FAIL" << RESET << " - " << test_name << std::endl;
    std::cout << "  Could not find row count in output" << std::endl;
    g_test_stats.RecordFail();
  }
}

// Capture stdout and stderr to a string
class OutputCapture {
 public:
  OutputCapture(bool print_captured = true) : print_captured_(print_captured) {
    old_cout_buf_ = std::cout.rdbuf();
    old_cerr_buf_ = std::cerr.rdbuf();
    std::cout.rdbuf(buffer_.rdbuf());
    std::cerr.rdbuf(buffer_.rdbuf());
  }
  
  ~OutputCapture() {
    std::cout.rdbuf(old_cout_buf_);
    std::cerr.rdbuf(old_cerr_buf_);
    if (print_captured_) {
      std::cout << buffer_.str();
    }
  }
  
  std::string GetOutput() const {
    return buffer_.str();
  }
  
  void Clear() {
    buffer_.str("");
    buffer_.clear();
  }
  
 private:
  std::stringstream buffer_;
  std::streambuf* old_cout_buf_;
  std::streambuf* old_cerr_buf_;
  bool print_captured_;
};

// Section header
inline void PrintSectionHeader(const std::string& title) {
  std::cout << "\n" << CYAN << BOLD << "========================================" << RESET << std::endl;
  std::cout << CYAN << BOLD << "  " << title << RESET << std::endl;
  std::cout << CYAN << BOLD << "========================================" << RESET << std::endl;
}

// Test header
inline void PrintTestHeader(const std::string& title) {
  std::cout << "\n" << BLUE << "--- " << title << " ---" << RESET << std::endl;
}

}  // namespace test
}  // namespace sharddb
