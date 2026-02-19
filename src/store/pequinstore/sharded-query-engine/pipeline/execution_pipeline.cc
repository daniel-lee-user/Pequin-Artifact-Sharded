#include "execution_pipeline.h"
#include "../planner/create_plan.h"
#include "../planner/create_index_plan.h"
#include "../planner/insert_plan.h"
#include "../planner/update_plan.h"
#include "../planner/delete_plan.h"
#include "../planner/drop_plan.h"
#include "../planner/seq_scan_plan.h"
#include "../planner/index_scan_plan.h"
#include "../planner/limit_plan.h"
#include "../planner/order_by_plan.h"
#include "../planner/aggregate_plan.h"
#include "../planner/join_plan.h"
#include "../translator/statement_translator.h"
#include "../executor/create_executor.h"
#include "../executor/create_index_executor.h"
#include "../executor/insert_executor.h"
#include "../executor/update_executor.h"
#include "../executor/delete_executor.h"
#include "../executor/drop_executor.h"
#include "../executor/seq_scan_executor.h"
#include "../executor/index_scan_executor.h"
#include "../executor/limit_executor.h"
#include "../executor/order_by_executor.h"
#include "../executor/aggregate_executor.h"
#include "../executor/join_executor.h"
#include "../executor/abstract_executor.h"
#include "../parser/sql_parser_adapter.h"
#include <iostream>

namespace sharddb {
namespace pipeline {

ExecutionPipeline::ExecutionPipeline(catalog::Catalog* catalog)
    : catalog_(catalog) {}

void ExecutionPipeline::ExecuteQuery(const std::string& query, uint64_t timestamp, uint32_t client_id,
                                     bool committed, bool undo_delete) {
  parser::SQLParserAdapter parser = parser::SQLParserAdapter();
  std::unique_ptr<hsql::SQLParserResult> result;
  result = parser.Parse(query);

  if (!result || !result->isValid()) {
    if(result){
      std::cerr << "SQL Parse Error: " << result->errorMsg() << std::endl;
    }
    return;
  }

  // Create query context with timestamp, client_id, and purge flags
  QueryContext context(timestamp, client_id, 0, committed, undo_delete);

  for (size_t i = 0; i < result->getStatements().size(); ++i) {
    const hsql::SQLStatement* stmt = result->getStatement(i);

    auto plan = BuildPlanFromStatement(stmt, context.GetVersionId());
    if (!plan) {
      std::cerr << "Unsupported statement type." << std::endl;
      continue;
    }

    ExecutePlan(plan.get(), context);
  }
}

std::unique_ptr<planner::AbstractPlan> ExecutionPipeline::BuildPlanFromStatement(
    const hsql::SQLStatement* stmt, const VersionId& version_id) {
  parser::StatementTranslator translator(catalog_);
  return translator.Translate(stmt, version_id);
}

void ExecutionPipeline::ExecutePlan(const planner::AbstractPlan* plan, const QueryContext& context) {
  using namespace planner;
  using namespace executor;

  ExecutionResult exec_result;

  switch (plan->GetType()) {
    case PlanType::Create: {
      auto* create_plan = dynamic_cast<const CreatePlan*>(plan);
      CreateExecutor executor(create_plan, catalog_);
      exec_result = executor.Execute(context);
      if (exec_result.IsSuccess()) {
        std::cout << "Table '" << create_plan->GetTableName() << "' created successfully." << std::endl;
      }
      break;
    }
    case PlanType::CreateIndex: {
      auto* create_index_plan = dynamic_cast<const CreateIndexPlan*>(plan);
      CreateIndexExecutor executor(create_index_plan, catalog_);
      exec_result = executor.Execute(context);
      break;
    }
    case PlanType::Insert: {
      auto* insert_plan = dynamic_cast<const InsertPlan*>(plan);
      InsertExecutor executor(insert_plan, catalog_);
      exec_result = executor.Execute(context);
      if (exec_result.IsSuccess()) {
        std::cout << "Inserted " << exec_result.rows_affected << " row(s) into table '" 
                  << insert_plan->GetTableName() << "' at version (" 
                  << context.GetTimestamp() << ":" << context.GetClientId() << ")." << std::endl;
      }
      break;
    }
    case PlanType::IndexScan: {
      auto* index_scan_plan = dynamic_cast<const IndexScanPlan*>(plan);
      IndexScanExecutor executor(index_scan_plan, catalog_);
      exec_result = executor.Execute(context);
      if (exec_result.IsSuccess()) {
        // Print query results
        std::cout << "Index Query returned " << exec_result.result_rows.size() << " row(s):" << std::endl;
        
        // Print column headers
        for (size_t i = 0; i < exec_result.column_names.size(); ++i) {
          std::cout << exec_result.column_names[i];
          if (i < exec_result.column_names.size() - 1) std::cout << " | ";
        }
        std::cout << std::endl;
        
        // Print separator
        for (size_t i = 0; i < exec_result.column_names.size(); ++i) {
          std::cout << std::string(exec_result.column_names[i].length(), '-');
          if (i < exec_result.column_names.size() - 1) std::cout << "-+-";
        }
        std::cout << std::endl;
        
        // Print rows
        for (const auto& result_row : exec_result.result_rows) {
          for (size_t i = 0; i < result_row.Size(); ++i) {
            std::cout << result_row.GetValue(i).ToString();
            if (i < result_row.Size() - 1) std::cout << " | ";
          }
          std::cout << std::endl;
        }
      }
      break;
    }
    case PlanType::Update: {
      auto* update_plan = dynamic_cast<const UpdatePlan*>(plan);
      UpdateExecutor executor(update_plan, catalog_);
      exec_result = executor.Execute(context);
      if (exec_result.IsSuccess()) {
        std::cout << "Updated " << exec_result.rows_affected << " row(s) in table '" 
                  << update_plan->GetTableName() << "' at version (" 
                  << context.GetTimestamp() << ":" << context.GetClientId() << ")." << std::endl;
      }
      break;
    }
    case PlanType::Delete: {
      auto* delete_plan = dynamic_cast<const DeletePlan*>(plan);
      DeleteExecutor executor(delete_plan, catalog_);
      exec_result = executor.Execute(context);
      if (exec_result.IsSuccess()) {
        std::cout << "Deleted " << exec_result.rows_affected << " row(s) from table '" 
                  << delete_plan->GetTableName() << "' at version (" 
                  << context.GetTimestamp() << ":" << context.GetClientId() << ")." << std::endl;
      }
      break;
    }
    case PlanType::Drop: {
      auto* drop_plan = dynamic_cast<const DropPlan*>(plan);
      DropExecutor executor(drop_plan, catalog_);
      exec_result = executor.Execute(context);
      if (exec_result.IsSuccess()) {
        std::cout << "Dropped table '" << drop_plan->GetTableName() << "'." << std::endl;
      }
      break;
    }
    case PlanType::Aggregate: {
      auto* aggregate_plan = dynamic_cast<const AggregatePlan*>(plan);
      AggregateExecutor executor(aggregate_plan, catalog_);
      exec_result = executor.Execute(context);
      if (exec_result.IsSuccess()) {
        // Print query results
        std::cout << "Query returned " << exec_result.result_rows.size() << " row(s):" << std::endl;
        
        // Print column headers
        for (size_t i = 0; i < exec_result.column_names.size(); ++i) {
          std::cout << exec_result.column_names[i];
          if (i < exec_result.column_names.size() - 1) std::cout << " | ";
        }
        std::cout << std::endl;
        
        // Print separator
        for (size_t i = 0; i < exec_result.column_names.size(); ++i) {
          std::cout << std::string(exec_result.column_names[i].length(), '-');
          if (i < exec_result.column_names.size() - 1) std::cout << "-+-";
        }
        std::cout << std::endl;
        
        // Print rows
        for (const auto& result_row : exec_result.result_rows) {
          for (size_t i = 0; i < result_row.Size(); ++i) {
            std::cout << result_row.GetValue(i).ToString();
            if (i < result_row.Size() - 1) std::cout << " | ";
          }
          std::cout << std::endl;
        }
      }
      break;
    }
    case PlanType::OrderBy: {
      auto* order_by_plan = dynamic_cast<const OrderByPlan*>(plan);
      OrderByExecutor executor(order_by_plan, catalog_);
      exec_result = executor.Execute(context);
      if (exec_result.IsSuccess()) {
        // Print query results (same as SeqScan)
        std::cout << "Query returned " << exec_result.result_rows.size() << " row(s):" << std::endl;
        
        // Print column headers
        for (size_t i = 0; i < exec_result.column_names.size(); ++i) {
          std::cout << exec_result.column_names[i];
          if (i < exec_result.column_names.size() - 1) std::cout << " | ";
        }
        std::cout << std::endl;
        
        // Print separator
        for (size_t i = 0; i < exec_result.column_names.size(); ++i) {
          std::cout << std::string(exec_result.column_names[i].length(), '-');
          if (i < exec_result.column_names.size() - 1) std::cout << "-+-";
        }
        std::cout << std::endl;
        
        // Print rows
        for (const auto& result_row : exec_result.result_rows) {
          for (size_t i = 0; i < result_row.Size(); ++i) {
            std::cout << result_row.GetValue(i).ToString();
            if (i < result_row.Size() - 1) std::cout << " | ";
          }
          std::cout << std::endl;
        }
      }
      break;
    }
    case PlanType::Limit: {
      auto* limit_plan = dynamic_cast<const LimitPlan*>(plan);
      LimitExecutor executor(limit_plan, catalog_);
      exec_result = executor.Execute(context);
      if (exec_result.IsSuccess()) {
        // Print query results (same as SeqScan)
        std::cout << "Query returned " << exec_result.result_rows.size() << " row(s):" << std::endl;
        
        // Print column headers
        for (size_t i = 0; i < exec_result.column_names.size(); ++i) {
          std::cout << exec_result.column_names[i];
          if (i < exec_result.column_names.size() - 1) std::cout << " | ";
        }
        std::cout << std::endl;
        
        // Print separator
        for (size_t i = 0; i < exec_result.column_names.size(); ++i) {
          std::cout << std::string(exec_result.column_names[i].length(), '-');
          if (i < exec_result.column_names.size() - 1) std::cout << "-+-";
        }
        std::cout << std::endl;
        
        // Print rows
        for (const auto& result_row : exec_result.result_rows) {
          for (size_t i = 0; i < result_row.Size(); ++i) {
            std::cout << result_row.GetValue(i).ToString();
            if (i < result_row.Size() - 1) std::cout << " | ";
          }
          std::cout << std::endl;
        }
      }
      break;
    }
    case PlanType::SeqScan: {
      auto* seq_scan_plan = dynamic_cast<const SeqScanPlan*>(plan);
      SeqScanExecutor executor(seq_scan_plan, catalog_);
      exec_result = executor.Execute(context);
      if (exec_result.IsSuccess()) {
        // Print query results
        std::cout << "Query returned " << exec_result.result_rows.size() << " row(s):" << std::endl;
        
        // Print column headers
        for (size_t i = 0; i < exec_result.column_names.size(); ++i) {
          std::cout << exec_result.column_names[i];
          if (i < exec_result.column_names.size() - 1) std::cout << " | ";
        }
        std::cout << std::endl;
        
        // Print separator
        for (size_t i = 0; i < exec_result.column_names.size(); ++i) {
          std::cout << std::string(exec_result.column_names[i].length(), '-');
          if (i < exec_result.column_names.size() - 1) std::cout << "-+-";
        }
        std::cout << std::endl;
        
        // Print rows
        for (const auto& result_row : exec_result.result_rows) {
          for (size_t i = 0; i < result_row.Size(); ++i) {
            std::cout << result_row.GetValue(i).ToString();
            if (i < result_row.Size() - 1) std::cout << " | ";
          }
          std::cout << std::endl;
        }
      }
      break;
    }
    case PlanType::Join: {
      auto* join_plan = dynamic_cast<const JoinPlan*>(plan);
      JoinExecutor executor(join_plan, catalog_);
      exec_result = executor.Execute(context);
      if (exec_result.IsSuccess()) {
        // Materialize join results for printing
        auto materialized_rows = exec_result.MaterializeJoinResult();
        std::cout << "Query returned " << materialized_rows.size() << " row(s):" << std::endl;
        
        // Print column headers
        const auto& col_names = exec_result.GetColumnNames();
        for (size_t i = 0; i < col_names.size(); ++i) {
          std::cout << col_names[i];
          if (i < col_names.size() - 1) std::cout << " | ";
        }
        std::cout << std::endl;
        
        // Print separator
        for (size_t i = 0; i < col_names.size(); ++i) {
          std::cout << std::string(col_names[i].length(), '-');
          if (i < col_names.size() - 1) std::cout << "-+-";
        }
        std::cout << std::endl;
        
        // Print rows
        for (const auto& row : materialized_rows) {
          for (size_t i = 0; i < row.size(); ++i) {
            std::cout << row[i].ToString();
            if (i < row.size() - 1) std::cout << " | ";
          }
          std::cout << std::endl;
        }
      }
      break;
    }
    default:
      exec_result = ExecutionResult::Error(
          Status::ExecutionError("Executor for this plan type not yet implemented"));
      break;
  }

  // Print error and throw exception if execution failed
  if (exec_result.IsError()) {
    std::string error_msg = exec_result.status.Message();
    std::cerr << "Error: " << error_msg << std::endl;
    throw std::runtime_error(error_msg);
  }
}

}  // namespace pipeline
}  // namespace sharddb
