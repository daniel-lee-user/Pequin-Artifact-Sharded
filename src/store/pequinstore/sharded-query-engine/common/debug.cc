#include "debug.h"

using namespace hsql;
namespace sharddb {

void PrintExpr(const hsql::Expr* expr, const std::string& indent) {
    if (!expr) return;
    using namespace hsql;

    std::cout << indent << "Expr(" << ExprTypeToString(expr->type) << ")";

    if (expr->table) std::cout << " table = " << expr->table;
    if (expr->getName()) std::cout << " name = " << expr->getName();
    if (expr->alias) std::cout << " alias = " << expr->alias;

    if (expr->opType != kOpNone)
        std::cout << " op: " << OperatorTypeToString(expr->opType);

    if (expr->datetimeField != kDatetimeNone)
        std::cout << " datetime = " << DatetimeFieldToString(expr->datetimeField);

    // Print literal values
    if (expr->isLiteral()) {
        switch (expr->type) {
            case kExprLiteralInt: std::cout << " ival = " << expr->ival; break;
            case kExprLiteralFloat: std::cout << " fval = " << expr->fval; break;
            case kExprLiteralString:
                if (expr->name) std::cout << " sval = '" << expr->name << "'";
                break;
            default: break;
        }
    }

    std::cout << std::endl;

    // Recurse
    if (expr->expr)  PrintExpr(expr->expr, indent + "  ");
    if (expr->expr2) PrintExpr(expr->expr2, indent + "  ");
    if (expr->exprList) {
        for (auto* e : *expr->exprList)
            PrintExpr(e, indent + "  ");
    }
}

void PrintTableRef(const hsql::TableRef* table, const std::string& indent) {
    if (!table) return;
    using namespace hsql;

    std::cout << indent << "TableRef(";
    switch (table->type) {
        case kTableName:
            std::cout << "Name";
            break;
        case kTableSelect:
            std::cout << "Subselect";
            break;
        case kTableJoin:
            std::cout << "Join";
            break;
        case kTableCrossProduct:
            std::cout << "CrossProduct";
            break;
    }
    std::cout << ")";
    if (table->name) std::cout << " name=" << table->name;
    if (table->schema) std::cout << " schema=" << table->schema;
    if (table->alias && table->alias->name)
        std::cout << " alias=" << table->alias->name;
    std::cout << std::endl;

    // Handle JOIN details
    if (table->join) {
        std::cout << indent << "  Join Type: ";
        switch (table->join->type) {
            case kJoinInner: std::cout << "INNER"; break;
            case kJoinLeft: std::cout << "LEFT"; break;
            case kJoinRight: std::cout << "RIGHT"; break;
            case kJoinFull: std::cout << "FULL"; break;
            case kJoinCross: std::cout << "CROSS"; break;
            case kJoinNatural: std::cout << "NATURAL"; break;
        }
        std::cout << std::endl;
        
        if (table->join->left) {
            std::cout << indent << "  Left Table:" << std::endl;
            PrintTableRef(table->join->left, indent + "    ");
        }
        
        if (table->join->right) {
            std::cout << indent << "  Right Table:" << std::endl;
            PrintTableRef(table->join->right, indent + "    ");
        }
        
        if (table->join->condition) {
            std::cout << indent << "  Join Condition:" << std::endl;
            PrintExpr(table->join->condition, indent + "    ");
        }
    }

    // Recurse into subselects or cross products
    if (table->select)
        PrintExpr(reinterpret_cast<const hsql::Expr*>(table->select), indent + "  ");
    if (table->list) {
        for (auto* t : *table->list)
            PrintTableRef(t, indent + "  ");
    }
}

void PrintUpdateStatement(const hsql::UpdateStatement* stmt, const std::string& indent) {
    if (!stmt) return;
    using namespace hsql;

    std::cout << indent << "UPDATE Statement\n";

    if (stmt->table) {
        std::cout << indent << "Table:\n";
        PrintTableRef(stmt->table, indent + "  ");
    }

    if (stmt->updates && !stmt->updates->empty()) {
        std::cout << indent << "Set Clauses:\n";
        for (const auto* upd : *stmt->updates) {
            if (upd) {
                std::cout << indent << "  Column: " << (upd->column ? upd->column : "(null)") << "\n";
                std::cout << indent << "  Value:\n";
                PrintExpr(upd->value, indent + "    ");
            }
        }
    }

    if (stmt->where) {
        std::cout << indent << "Where Clause:\n";
        PrintExpr(stmt->where, indent + "  ");
    }
}



void PrintSelectStatement(const SelectStatement* select, const std::string& prefix) {
    if (!select) return;
    std::cout << prefix << "SelectStatement" << std::endl;

    // FROM
    if (select->fromTable) {
        std::cout << prefix << "  From:" << std::endl;
        PrintTableRef(select->fromTable, prefix + "    ");
    }

    // SELECT list
    if (select->selectList) {
        std::cout << prefix << "  Select List:" << std::endl;
        for (auto* e : *select->selectList) {
            PrintExpr(e, prefix + "    ");
        }
    }

    // WHERE
    if (select->whereClause) {
        std::cout << prefix << "  Where:" << std::endl;
        PrintExpr(select->whereClause, prefix + "    ");
    }

    // GROUP BY
    if (select->groupBy) {
        std::cout << prefix << "  Group By:" << std::endl;
        if (select->groupBy->columns) {
            for (auto* e : *select->groupBy->columns) {
                PrintExpr(e, prefix + "    ");
            }
        }
        if (select->groupBy->having) {
            std::cout << prefix << "  Having:" << std::endl;
            PrintExpr(select->groupBy->having, prefix + "    ");
        }
    }

    // ORDER BY
    if (select->order) {
        std::cout << prefix << "  Order By:" << std::endl;
        for (auto* o : *select->order) {
            if (o && o->expr) PrintExpr(o->expr, prefix + "    ");
        }
    }

    // LIMIT/OFFSET
    if (select->limit) {
        std::cout << prefix << "  Limit:" << std::endl;
        if (select->limit->limit) PrintExpr(select->limit->limit, prefix + "    ");
        if (select->limit->offset) PrintExpr(select->limit->offset, prefix + "    ");
    }

    // WITH clauses
    if (select->withDescriptions) {
        std::cout << prefix << "  With:" << std::endl;
        for (auto* w : *select->withDescriptions) {
            if (w) {
                std::cout << prefix << "    Alias: " << w->alias << std::endl;
                PrintSelectStatement(w->select, prefix + "      ");
            }
        }
    }

    // SET operations (UNION, INTERSECT, etc.)
    if (select->setOperations) {
        for (auto* setOp : *select->setOperations) {
            std::cout << prefix << "  Set Operation:" << std::endl;
            if (setOp->nestedSelectStatement) {
                PrintSelectStatement(setOp->nestedSelectStatement, prefix + "    ");
            }
            if (setOp->resultOrder) {
                std::cout << prefix << "    Result Order:" << std::endl;
                for (auto* o : *setOp->resultOrder) {
                    if (o && o->expr) PrintExpr(o->expr, prefix + "      ");
                }
            }
            if (setOp->resultLimit) {
                std::cout << prefix << "    Result Limit:" << std::endl;
                if (setOp->resultLimit->limit)
                    PrintExpr(setOp->resultLimit->limit, prefix + "      ");
                if (setOp->resultLimit->offset)
                    PrintExpr(setOp->resultLimit->offset, prefix + "      ");
            }
        }
    }

    // LOCKING
    if (select->lockings) {
        std::cout << prefix << "  Locking Clauses:" << std::endl;
        for (auto* l : *select->lockings) {
            std::cout << prefix << "    (Lock mode applied to tables)" << std::endl;
            if (l->tables) {
                for (auto* t : *l->tables) {
                    std::cout << prefix << "      Table: " << t << std::endl;
                }
            }
        }
    }
}

void PrintInsertStatement(const hsql::InsertStatement* stmt, const std::string& indent) {
    if (!stmt) return;
    using namespace hsql;

    std::cout << indent << "INSERT Statement\n";

    if (stmt->schema)
        std::cout << indent << "Schema: " << stmt->schema << "\n";
    if (stmt->tableName)
        std::cout << indent << "Table: " << stmt->tableName << "\n";

    if (stmt->columns && !stmt->columns->empty()) {
        std::cout << indent << "Columns:\n";
        for (const auto* col : *stmt->columns)
            std::cout << indent << "  " << (col ? col : "(null)") << "\n";
    }

    if (stmt->values && !stmt->values->empty()) {
        std::cout << indent << "Values:\n";
        for (const auto* val : *stmt->values)
            PrintExpr(val, indent + "  ");
    }

    if (stmt->select) {
        std::cout << indent << "Select Subquery:\n";
        // You already have PrintSelectStatement implemented.
        PrintSelectStatement(stmt->select, indent + "  ");
    }
}

void PrintDeleteStatement(const hsql::DeleteStatement* stmt, const std::string& indent) {
    if (!stmt) return;
    using namespace hsql;

    std::cout << indent << "DELETE Statement\n";

    if (stmt->schema)
        std::cout << indent << "Schema: " << stmt->schema << "\n";
    if (stmt->tableName)
        std::cout << indent << "Table: " << stmt->tableName << "\n";

    if (stmt->expr) {
        std::cout << indent << "Where Clause:\n";
        PrintExpr(stmt->expr, indent + "  ");
    }
}

void PrintCreateStatement(const hsql::CreateStatement* stmt, const std::string& indent) {
    if (!stmt) return;
    using namespace hsql;

    std::cout << indent << "CREATE Statement\n";

    // Basic info
    std::cout << indent << "Type: ";
    switch (stmt->type) {
        case kCreateTable: std::cout << "TABLE"; break;
        case kCreateTableFromTbl: std::cout << "TABLE FROM FILE"; break;
        case kCreateView: std::cout << "VIEW"; break;
        case kCreateIndex: std::cout << "INDEX"; break;
        default: std::cout << "(unknown)"; break;
    }
    std::cout << std::endl;

    if (stmt->schema) std::cout << indent << "Schema: " << stmt->schema << "\n";
    if (stmt->tableName) std::cout << indent << "Table: " << stmt->tableName << "\n";
    if (stmt->indexName) std::cout << indent << "Index: " << stmt->indexName << "\n";
    if (stmt->filePath) std::cout << indent << "File Path: " << stmt->filePath << "\n";
    if (stmt->ifNotExists) std::cout << indent << "IF NOT EXISTS\n";

    // Columns
    if (stmt->columns && !stmt->columns->empty()) {
        std::cout << indent << "Columns:\n";
        for (const auto* col : *stmt->columns) {
            if (!col) continue;
            std::cout << indent << "  " << (col->name ? col->name : "(null)") << " ";
            std::cout << "(Type: " << DataTypeToString(col->type.data_type) << ")\n";

            // Column constraints
            if (col->column_constraints && !col->column_constraints->empty()) {
                std::cout << indent << "    Constraints: ";
                for (auto c : *col->column_constraints) {
                    switch (c) {
                        case ConstraintType::PrimaryKey: std::cout << "PRIMARY_KEY "; break;
                        case ConstraintType::NotNull: std::cout << "NOT_NULL "; break;
                        case ConstraintType::Unique: std::cout << "UNIQUE "; break;
                        case ConstraintType::ForeignKey: std::cout << "FOREIGN_KEY "; break;
                        case ConstraintType::Null: std::cout << "NULL "; break;
                    }
                }
                std::cout << "\n";
            }

            // References (FKs)
            if (col->references && !col->references->empty()) {
                for (const auto* ref : *col->references) {
                    std::cout << indent << "    References: ";
                    if (ref->schema) std::cout << ref->schema << ".";
                    if (ref->table) std::cout << ref->table;
                    if (ref->columns) {
                        std::cout << "(";
                        for (size_t i = 0; i < ref->columns->size(); ++i) {
                            std::cout << (*ref->columns)[i];
                            if (i + 1 < ref->columns->size()) std::cout << ", ";
                        }
                        std::cout << ")";
                    }
                    std::cout << "\n";
                }
            }
        }
    }

    // Table-level constraints
    if (stmt->tableConstraints && !stmt->tableConstraints->empty()) {
        std::cout << indent << "Table Constraints:\n";
        for (const auto* constr : *stmt->tableConstraints) {
            if (!constr) continue;
            std::cout << indent << "  Constraint: ";
            switch (constr->type) {
                case ConstraintType::PrimaryKey: std::cout << "PRIMARY KEY"; break;
                case ConstraintType::Unique: std::cout << "UNIQUE"; break;
                case ConstraintType::ForeignKey: std::cout << "FOREIGN KEY"; break;
                case ConstraintType::NotNull: std::cout << "NOT NULL"; break;
                case ConstraintType::Null: std::cout << "NULL"; break;
            }

            if (constr->columnNames && !constr->columnNames->empty()) {
                std::cout << " (";
                for (size_t i = 0; i < constr->columnNames->size(); ++i) {
                    std::cout << (*constr->columnNames)[i];
                    if (i + 1 < constr->columnNames->size()) std::cout << ", ";
                }
                std::cout << ")";
            }
            std::cout << "\n";

            // Foreign key constraint details
            if (auto fk = dynamic_cast<const hsql::ForeignKeyConstraint*>(constr)) {
                if (fk->references) {
                    const auto* ref = fk->references;
                    std::cout << indent << "    References: ";
                    if (ref->schema) std::cout << ref->schema << ".";
                    if (ref->table) std::cout << ref->table;
                    if (ref->columns) {
                        std::cout << "(";
                        for (size_t i = 0; i < ref->columns->size(); ++i) {
                            std::cout << (*ref->columns)[i];
                            if (i + 1 < ref->columns->size()) std::cout << ", ";
                        }
                        std::cout << ")";
                    }
                    std::cout << "\n";
                }
            }
        }
    }

    // Index columns
    if (stmt->indexColumns && !stmt->indexColumns->empty()) {
        std::cout << indent << "Index Columns: ";
        for (size_t i = 0; i < stmt->indexColumns->size(); ++i) {
            std::cout << (*stmt->indexColumns)[i];
            if (i + 1 < stmt->indexColumns->size()) std::cout << ", ";
        }
        std::cout << "\n";
    }

    // View columns
    if (stmt->viewColumns && !stmt->viewColumns->empty()) {
        std::cout << indent << "View Columns: ";
        for (size_t i = 0; i < stmt->viewColumns->size(); ++i) {
            std::cout << (*stmt->viewColumns)[i];
            if (i + 1 < stmt->viewColumns->size()) std::cout << ", ";
        }
        std::cout << "\n";
    }

    // View SELECT subquery
    if (stmt->select) {
        std::cout << indent << "Select (View Definition):\n";
        PrintSelectStatement(stmt->select, indent + "  ");
    }
}


}