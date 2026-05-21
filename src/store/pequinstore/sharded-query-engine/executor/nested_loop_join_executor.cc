#include "nested_loop_join_executor.h"
#include "join_predicate_util.h"
#include <set>

namespace sharddb {
namespace executor {

void NestedLoopJoinExecutor::Execute(
    const std::vector<JoinRowData>& left_rows,
    const std::vector<JoinRowData>& right_rows,
    planner::JoinType join_type,
    const catalog::TableSchema* left_schema,
    const catalog::TableSchema* right_schema,
    const std::string& left_table,
    const std::string& right_table,
    const planner::PredicateExpression* predicate,
    std::vector<JoinTuple>& join_tuples) {
  Debug("Executing nested join");
  if (join_type == planner::JoinType::INNER) {
    for (const auto& ld : left_rows) {
      for (const auto& rd : right_rows) {
        Debug("Predicate is %s", predicate ? predicate->ToString().c_str() : "<null>");
        if (JoinPredicateUtil::Evaluate(ld.row_ptr, rd.row_ptr,
                                        left_schema, right_schema,
                                        left_table, right_table, predicate)) {
          join_tuples.emplace_back(ld.primary_key, rd.primary_key, ld.row_holder, rd.row_holder);
        }
      }
    }
  } else if (join_type == planner::JoinType::LEFT) {
    for (const auto& ld : left_rows) {
      bool matched = false;
      for (const auto& rd : right_rows) {
        if (JoinPredicateUtil::Evaluate(ld.row_ptr, rd.row_ptr,
                                        left_schema, right_schema,
                                        left_table, right_table, predicate)) {
          matched = true;
          join_tuples.emplace_back(ld.primary_key, rd.primary_key, ld.row_holder, rd.row_holder);
        }
      }
      if (!matched) {
        JoinTuple t;
        t.primary_keys.push_back(ld.primary_key);
        t.rows.push_back(ld.row_holder);
        t.primary_keys.push_back("");
        t.rows.push_back(nullptr);
        join_tuples.push_back(std::move(t));
      }
    }
  } else if (join_type == planner::JoinType::RIGHT) {
    std::set<std::string> matched_right;
    for (const auto& ld : left_rows) {
      for (const auto& rd : right_rows) {
        if (JoinPredicateUtil::Evaluate(ld.row_ptr, rd.row_ptr,
                                        left_schema, right_schema,
                                        left_table, right_table, predicate)) {
          matched_right.insert(rd.primary_key);
          join_tuples.emplace_back(ld.primary_key, rd.primary_key, ld.row_holder, rd.row_holder);
        }
      }
    }
    for (const auto& rd : right_rows) {
      if (matched_right.find(rd.primary_key) == matched_right.end()) {
        JoinTuple t;
        t.primary_keys.push_back("");
        t.rows.push_back(nullptr);
        t.primary_keys.push_back(rd.primary_key);
        t.rows.push_back(rd.row_holder);
        join_tuples.push_back(std::move(t));
      }
    }
  } else if (join_type == planner::JoinType::FULL) {
    std::set<std::string> matched_left, matched_right;
    for (const auto& ld : left_rows) {
      bool found = false;
      for (const auto& rd : right_rows) {
        if (JoinPredicateUtil::Evaluate(ld.row_ptr, rd.row_ptr,
                                        left_schema, right_schema,
                                        left_table, right_table, predicate)) {
          found = true;
          matched_left.insert(ld.primary_key);
          matched_right.insert(rd.primary_key);
          join_tuples.emplace_back(ld.primary_key, rd.primary_key, ld.row_holder, rd.row_holder);
        }
      }
      if (!found) {
        JoinTuple t;
        t.primary_keys.push_back(ld.primary_key);
        t.rows.push_back(ld.row_holder);
        t.primary_keys.push_back("");
        t.rows.push_back(nullptr);
        join_tuples.push_back(std::move(t));
      }
    }
    for (const auto& rd : right_rows) {
      if (matched_right.find(rd.primary_key) == matched_right.end()) {
        JoinTuple t;
        t.primary_keys.push_back("");
        t.rows.push_back(nullptr);
        t.primary_keys.push_back(rd.primary_key);
        t.rows.push_back(rd.row_holder);
        join_tuples.push_back(std::move(t));
      }
    }
  }
}

}  // namespace executor
}  // namespace sharddb
