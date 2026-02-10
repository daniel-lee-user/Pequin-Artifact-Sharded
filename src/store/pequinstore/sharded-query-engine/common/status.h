#pragma once
#include <string>

namespace sharddb {

enum class ErrorCode {
  OK = 0,
  TABLE_NOT_FOUND,
  ROW_NOT_FOUND,
  DUPLICATE_KEY,
  TYPE_MISMATCH,
  SCHEMA_MISMATCH,
  VERSION_CONFLICT,
  INVALID_OPERATION,
  ROW_DELETED,
  PRIMARY_KEY_UPDATE,
  PARSE_ERROR,
  EXECUTION_ERROR
};

class Status {
 public:
  Status() : code_(ErrorCode::OK) {}
  Status(ErrorCode code, std::string msg) 
      : code_(code), message_(std::move(msg)) {}
  
  // Factory methods for common statuses
  static Status OK() { return Status(); }
  
  static Status TableNotFound(const std::string& table) {
    return Status(ErrorCode::TABLE_NOT_FOUND, "Table not found: " + table);
  }
  
  static Status RowNotFound() {
    return Status(ErrorCode::ROW_NOT_FOUND, "Row not found");
  }
  
  static Status RowNotFound(const std::string& details) {
    return Status(ErrorCode::ROW_NOT_FOUND, "Row not found: " + details);
  }
  
  static Status DuplicateKey() {
    return Status(ErrorCode::DUPLICATE_KEY, "Duplicate primary key");
  }
  
  static Status DuplicateKey(const std::string& key) {
    return Status(ErrorCode::DUPLICATE_KEY, "Duplicate primary key: " + key);
  }
  
  static Status TypeMismatch(const std::string& details) {
    return Status(ErrorCode::TYPE_MISMATCH, "Type mismatch: " + details);
  }
  
  static Status SchemaMismatch(const std::string& details) {
    return Status(ErrorCode::SCHEMA_MISMATCH, "Schema mismatch: " + details);
  }
  
  static Status VersionConflict(const std::string& details) {
    return Status(ErrorCode::VERSION_CONFLICT, "Version conflict: " + details);
  }
  
  static Status InvalidOperation(const std::string& details) {
    return Status(ErrorCode::INVALID_OPERATION, "Invalid operation: " + details);
  }
  
  static Status RowDeleted() {
    return Status(ErrorCode::ROW_DELETED, "Row is deleted");
  }
  
  static Status PrimaryKeyUpdate() {
    return Status(ErrorCode::PRIMARY_KEY_UPDATE, "Cannot update primary key columns");
  }
  
  static Status ParseError(const std::string& details) {
    return Status(ErrorCode::PARSE_ERROR, "Parse error: " + details);
  }
  
  static Status ExecutionError(const std::string& details) {
    return Status(ErrorCode::EXECUTION_ERROR, "Execution error: " + details);
  }
  
  // Status checks
  bool IsOK() const { return code_ == ErrorCode::OK; }
  bool IsError() const { return code_ != ErrorCode::OK; }
  
  ErrorCode Code() const { return code_; }
  const std::string& Message() const { return message_; }
  
  // Conversion to string for logging
  std::string ToString() const {
    if (IsOK()) return "OK";
    return message_;
  }
  
 private:
  ErrorCode code_;
  std::string message_;
};

}  // namespace sharddb
