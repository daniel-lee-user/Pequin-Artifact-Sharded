// include the sql parser
#include "third_party/sql-parser/src/SQLParser.h"
#include "common/debug.h"
#include "catalog/catalog.h"
#include "pipeline/execution_pipeline.h"
using namespace hsql;

int main(int argc, char *argv[]) {
    if (argc <= 1) {
        fprintf(stderr, "Usage: ./example \"SELECT * FROM test;\"\n");
        fprintf(stderr, "Example: ./example \"CREATE TABLE users (id INT, name VARCHAR(100));\"\n");
        return -1;
    }
    std::string query = argv[1];

    // Create catalog and execution pipeline
    sharddb::catalog::Catalog catalog;
    sharddb::pipeline::ExecutionPipeline pipeline(&catalog);

    // parse a given query
    std::cout << "Query is: " << query << std::endl;

    hsql::SQLParserResult* result = new hsql::SQLParserResult();
    hsql::SQLParser::parse(query, result);
 
    // check whether the parsing was successful
    if (result->isValid()) {
        printf("Parsed successfully!\n");
        printf("Number of statements: %lu\n", result->size());
        // process the statements...
        const hsql::SQLStatement* statement = result->getStatement(0);
        printf("Statement type: %s\n", sharddb::StatementTypeToString(statement->type()));
        
        // For CREATE, INSERT, and SELECT statements, use the execution pipeline
        // if (statement->type() == hsql::kStmtCreate) {
        //     std::cout << "\n=== Executing CREATE statement ===" << std::endl;
        //     pipeline.ExecuteQuery(query);
        //     std::cout << "=== Execution complete ===" << std::endl;
        // } else if (statement->type() == hsql::kStmtInsert) {
        //     std::cout << "\n=== Executing INSERT statement ===" << std::endl;
        //     pipeline.ExecuteQuery(query);
        //     std::cout << "=== Execution complete ===" << std::endl;
        // } else if (statement->type() == hsql::kStmtSelect) {
        //     std::cout << "\n=== Executing SELECT statement ===" << std::endl;
        //     pipeline.ExecuteQuery(query);
        //     std::cout << "=== Execution complete ===" << std::endl;
        // }
        
        // Print statement details
        switch (statement->type()) {
            case hsql::kStmtSelect: {
                const hsql::SelectStatement* select = static_cast<const hsql::SelectStatement*>(statement);
                sharddb::PrintSelectStatement(select);
                break;
            }
            case hsql::kStmtInsert: {
                const hsql::InsertStatement* insert = static_cast<const hsql::InsertStatement*>(statement);
                sharddb::PrintInsertStatement(insert);
                break;
            }
            case hsql::kStmtUpdate: {
                const hsql::UpdateStatement* update = static_cast<const hsql::UpdateStatement*>(statement);
                sharddb::PrintUpdateStatement(update);
                break;
            }
            case hsql::kStmtDelete: {
                const hsql::DeleteStatement* del = static_cast<const hsql::DeleteStatement*>(statement);
                // std::cout << "Delete from: " << del->tableName << std::endl;
                sharddb::PrintDeleteStatement(del);
                break;
            }
            case hsql::kStmtCreate: {
                const hsql::CreateStatement* create = static_cast<const hsql::CreateStatement*>(statement);
                // std::cout << "Create table: " << create->tableName << std::endl;
                sharddb::PrintCreateStatement(create);
                break;
            }
            case hsql::kStmtDrop: {
                const hsql::DropStatement* drop = static_cast<const hsql::DropStatement*>(statement);
                std::cout << "Drop table: " << drop->name << std::endl;
                break;
            }
            case hsql::kStmtPrepare: {
                const hsql::PrepareStatement* prep = static_cast<const hsql::PrepareStatement*>(statement);
                std::cout << "Prepare statement: " << prep->name << std::endl;
                break;
            }
            case hsql::kStmtExecute: {
                const hsql::ExecuteStatement* exec = static_cast<const hsql::ExecuteStatement*>(statement);
                std::cout << "Execute prepared: " << exec->name << std::endl;
                break;
            }
            case hsql::kStmtImport: {
                const hsql::ImportStatement* imp = static_cast<const hsql::ImportStatement*>(statement);
                std::cout << "Import table: " << imp->tableName << std::endl;
                break;
            }
            default:
                std::cout << "Unsupported statement type.\n";
        }
    } else {
        printf("The SQL string is invalid!\n");
        return -1;
    }

    delete result;
    return 0;
}