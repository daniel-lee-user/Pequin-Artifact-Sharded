# Translator Module

This directory contains the SQL statement translation logic, which converts parsed SQL statements (from the hsql parser) into execution plans.

## Structure

The translator is organized into multiple files based on statement type:

### Main Files

- **statement_translator.h** - Main interface and dispatcher class
- **statement_translator.cpp** - Main dispatcher that routes statements to appropriate translators

### Statement Type Translators

- **select_translator.cpp** - Handles SELECT statements
  - Projection columns
  - WHERE clause predicates
  - Automatic index selection based on available indexes
  
- **dml_translator.cpp** - Handles Data Manipulation Language (DML) statements
  - INSERT statements
  - UPDATE statements
  - DELETE statements
  
- **ddl_translator.cpp** - Handles Data Definition Language (DDL) statements
  - CREATE TABLE
  - CREATE INDEX
  - DROP TABLE
  - ALTER TABLE (stub)
  
- **utility_translator.cpp** - Handles utility statements (mostly stubs)
  - PREPARE
  - EXECUTE
  - IMPORT
  - EXPORT
  - SHOW
  - TRANSACTION

- **predicate_builder.cpp** - Helper functions for building predicate expressions
  - `BuildPredicateExpression()` - Converts hsql::Expr to PredicateExpression tree
  - `ExtractPredicateColumns()` - Extracts column names from predicates for index selection
  - `ExtractPredicates()` - Legacy function for backward compatibility
  - `ExtractKeyValues()` - Extracts primary key values from WHERE clauses

## Usage

```cpp
#include "translator/statement_translator.h"

// Create translator with catalog for index lookup
catalog::Catalog catalog;
parser::StatementTranslator translator(&catalog);

// Parse SQL
parser::SQLParserAdapter parser;
auto statements = parser.Parse("SELECT * FROM employees WHERE department = 'Sales'");

// Translate to execution plan
VersionId vid{1, 0};
auto plan = translator.Translate(statements[0].get(), vid);

// Execute plan...
```

## Index Selection

The SELECT translator automatically chooses between sequential scan and index scan:

1. Extracts column names from WHERE clause predicates
2. Checks catalog for indexes on those columns
3. If an index exists that starts with a predicate column, creates `IndexScanPlan`
4. Otherwise, creates `SeqScanPlan`

## Design Principles

- **Separation of Concerns**: Each statement type has its own translation file
- **Single Responsibility**: Each translator focuses on one type of operation
- **Extensibility**: Easy to add new statement types by creating new translator files
- **Maintainability**: Smaller files are easier to understand and modify
- **Reusability**: Predicate building logic is shared across translators

## Adding New Translators

To add a new statement type:

1. Add method declaration to `statement_translator.h`
2. Add case to dispatcher in `statement_translator.cpp`
3. Create implementation in appropriate translator file (or create new file)
4. Makefile will automatically pick up new .cpp files

## Dependencies

- **hsql** - SQL parser library (third_party/sql-parser)
- **planner/** - Plan node definitions (AbstractPlan, SeqScanPlan, etc.)
- **catalog/** - Schema and index metadata
- **type/** - Value types and type system
