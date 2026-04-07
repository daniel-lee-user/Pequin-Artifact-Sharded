d := $(dir $(lastword $(MAKEFILE_LIST)))

# Add include path for sharded-query-engine files
$(call add-CFLAGS,$(addprefix $(d), \
	catalog/table_entry.cc common/printable.cc common/debug.cc common/snapshot_stubs.cc \
	executor/abstract_executor.cc executor/aggregate_executor.cc executor/create_executor.cc \
	executor/create_index_executor.cc executor/delete_executor.cc executor/drop_executor.cc \
	executor/hash_join_executor.cc executor/index_scan_executor.cc executor/insert_executor.cc \
	executor/join_executor.cc executor/limit_executor.cc executor/merge_join_executor.cc \
	executor/nested_loop_join_executor.cc executor/order_by_executor.cc executor/predicate_evaluator.cc \
	executor/seq_scan_executor.cc executor/update_executor.cc \
	function/date_functions.cc index/ordered_map_index.cc parser/sql_parser_adapter.cc pipeline/execution_pipeline.cc \
	planner/aggregate_plan.cc planner/create_plan.cc planner/delete_plan.cc planner/drop_plan.cc \
	planner/index_scan_plan.cc planner/insert_plan.cc planner/join_plan.cc planner/limit_plan.cc \
	planner/order_by_plan.cc planner/seq_scan_plan.cc planner/update_plan.cc \
	storage/table/row.cc translator/ddl_translator.cc translator/dml_translator.cc translator/predicate_builder.cc \
	translator/scan_plan_factory.cc translator/select_translator.cc translator/statement_translator.cc translator/utility_translator.cc \
	type/array_type.cc type/bigint_type.cc type/boolean_type.cc type/date_type.cc type/decimal_type.cc \
	type/integer_parent_type.cc type/integer_type.cc type/numeric_type.cc type/smallint_type.cc \
	type/timestamp_type.cc type/tinyint_type.cc type/type.cc type/value.cc type/varlen_type.cc \
	util/string_util.cc interactive_shell.cc \
	test/main_test.cc test/test_advanced_predicates.cc test/test_architecture.cc test/test_committed_purge.cc \
	test/test_group_by.cc test/test_join.cc test/test_limit_offset.cc test/test_order_by.cc \
	test/test_partial_key_scan.cc test/test_predicates.cc test/test_secondary_index.cc test/test_seq_scan.cc test/test_tpcc.cc \
	test/test_update_all_rows.cc test/test_update_delete.cc test/test_update_predicates.cc), \
	-iquote store -iquote store/pequinstore/sharded-query-engine/third_party/sql-parser/src \
	-iquote store/pequinstore/sharded-query-engine)

# Sharded Query Engine - Source files
SRCS += $(addprefix $(d), \
	catalog/table_entry.cc \
	common/printable.cc \
	common/debug.cc \
	common/snapshot_stubs.cc \
	executor/abstract_executor.cc \
	executor/aggregate_executor.cc \
	executor/create_executor.cc \
	executor/create_index_executor.cc \
	executor/delete_executor.cc \
	executor/drop_executor.cc \
	executor/hash_join_executor.cc \
	executor/index_scan_executor.cc \
	executor/insert_executor.cc \
	executor/join_executor.cc \
	executor/limit_executor.cc \
	executor/merge_join_executor.cc \
	executor/nested_loop_join_executor.cc \
	executor/order_by_executor.cc \
	executor/predicate_evaluator.cc \
	executor/seq_scan_executor.cc \
	executor/update_executor.cc \
	function/date_functions.cc \
	index/ordered_map_index.cc \
	parser/sql_parser_adapter.cc \
	pipeline/execution_pipeline.cc \
	planner/aggregate_plan.cc \
	planner/create_plan.cc \
	planner/delete_plan.cc \
	planner/drop_plan.cc \
	planner/index_scan_plan.cc \
	planner/insert_plan.cc \
	planner/join_plan.cc \
	planner/limit_plan.cc \
	planner/order_by_plan.cc \
	planner/seq_scan_plan.cc \
	planner/update_plan.cc \
	storage/table/row.cc \
	translator/ddl_translator.cc \
	translator/dml_translator.cc \
	translator/predicate_builder.cc \
	translator/scan_plan_factory.cc \
	translator/select_translator.cc \
	translator/statement_translator.cc \
	translator/utility_translator.cc \
	type/array_type.cc \
	type/bigint_type.cc \
	type/boolean_type.cc \
	type/date_type.cc \
	type/decimal_type.cc \
	type/integer_parent_type.cc \
	type/integer_type.cc \
	type/numeric_type.cc \
	type/smallint_type.cc \
	type/timestamp_type.cc \
	type/tinyint_type.cc \
	type/type.cc \
	type/value.cc \
	type/varlen_type.cc \
	util/string_util.cc \
	interactive_shell.cc \
	test/main_test.cc \
	test/test_advanced_predicates.cc \
	test/test_architecture.cc \
	test/test_committed_purge.cc \
	test/test_concurrent_purge.cc \
	test/test_group_by.cc \
	test/test_join.cc \
	test/test_limit_offset.cc \
	test/test_order_by.cc \
	test/test_partial_key_scan.cc \
	test/test_predicates.cc \
	test/test_secondary_index.cc \
	test/test_seq_scan.cc \
	test/test_tpcc.cc \
	test/test_update_all_rows.cc \
	test/test_update_delete.cc \
	test/test_update_predicates.cc \
	third_party/sql-parser/src/SQLParser.cc \
	third_party/sql-parser/src/SQLParserResult.cc \
	third_party/sql-parser/src/sql/CreateStatement.cc \
	third_party/sql-parser/src/sql/Expr.cc \
	third_party/sql-parser/src/sql/PrepareStatement.cc \
	third_party/sql-parser/src/sql/SQLStatement.cc \
	third_party/sql-parser/src/sql/statements.cc \
	third_party/sql-parser/src/util/sqlhelper.cc \
	third_party/sql-parser/src/parser/bison_parser.cc \
	third_party/sql-parser/src/parser/flex_lexer.cc)

# Sharded Query Engine - Object files
LIB-sharded-query-catalog := $(o)catalog/table_entry.o

LIB-sharded-query-common := $(o)common/printable.o \
	$(o)common/debug.o

LIB-sharded-query-executor := $(o)executor/abstract_executor.o \
	$(o)executor/aggregate_executor.o \
	$(o)executor/create_executor.o \
	$(o)executor/create_index_executor.o \
	$(o)executor/delete_executor.o \
	$(o)executor/drop_executor.o \
	$(o)executor/hash_join_executor.o \
	$(o)executor/index_scan_executor.o \
	$(o)executor/insert_executor.o \
	$(o)executor/join_executor.o \
	$(o)executor/limit_executor.o \
	$(o)executor/merge_join_executor.o \
	$(o)executor/nested_loop_join_executor.o \
	$(o)executor/order_by_executor.o \
	$(o)executor/predicate_evaluator.o \
	$(o)executor/seq_scan_executor.o \
	$(o)executor/update_executor.o

LIB-sharded-query-function := $(o)function/date_functions.o

LIB-sharded-query-index := $(o)index/ordered_map_index.o

LIB-sharded-query-parser := $(o)parser/sql_parser_adapter.o

LIB-sharded-query-pipeline := $(o)pipeline/execution_pipeline.o

LIB-sharded-query-planner := $(o)planner/aggregate_plan.o \
	$(o)planner/create_plan.o \
	$(o)planner/delete_plan.o \
	$(o)planner/drop_plan.o \
	$(o)planner/index_scan_plan.o \
	$(o)planner/insert_plan.o \
	$(o)planner/join_plan.o \
	$(o)planner/limit_plan.o \
	$(o)planner/order_by_plan.o \
	$(o)planner/seq_scan_plan.o \
	$(o)planner/update_plan.o

LIB-sharded-query-storage := $(o)storage/table/row.o

LIB-sharded-query-translator := $(o)translator/ddl_translator.o \
	$(o)translator/dml_translator.o \
	$(o)translator/predicate_builder.o \
	$(o)translator/select_translator.o \
	$(o)translator/statement_translator.o \
	$(o)translator/utility_translator.o \
	$(o)translator/scan_plan_factory.o

LIB-sharded-query-type := $(o)type/array_type.o \
	$(o)type/bigint_type.o \
	$(o)type/boolean_type.o \
	$(o)type/date_type.o \
	$(o)type/decimal_type.o \
	$(o)type/integer_parent_type.o \
	$(o)type/integer_type.o \
	$(o)type/numeric_type.o \
	$(o)type/smallint_type.o \
	$(o)type/timestamp_type.o \
	$(o)type/tinyint_type.o \
	$(o)type/type.o \
	$(o)type/value.o \
	$(o)type/varlen_type.o

LIB-sharded-query-util := $(o)util/string_util.o

LIB-sharded-query-sqlparser := $(o)third_party/sql-parser/src/SQLParser.o \
	$(o)third_party/sql-parser/src/SQLParserResult.o \
	$(o)third_party/sql-parser/src/sql/CreateStatement.o \
	$(o)third_party/sql-parser/src/sql/Expr.o \
	$(o)third_party/sql-parser/src/sql/PrepareStatement.o \
	$(o)third_party/sql-parser/src/sql/SQLStatement.o \
	$(o)third_party/sql-parser/src/sql/statements.o \
	$(o)third_party/sql-parser/src/util/sqlhelper.o \
	$(o)third_party/sql-parser/src/parser/bison_parser.o \
	$(o)third_party/sql-parser/src/parser/flex_lexer.o

# External dependencies required by read set management (EncodeTableRow, protobuf, message)
# and snapshot management (SnapshotManager::AddToLocalSnapshot via executors)
LIB-sharded-query-readset-deps := .obj/store/common/table_kv_encoder.o \
	.obj/store/common/common-proto.o \
	.obj/store/pequinstore/pequin-proto.o \
	.obj/store/pequinstore/query-proto.o \
	.obj/store/pequinstore/snapshot_mgr.o \
	$(o)common/snapshot_stubs.o \
	.obj/lib/message.o

# Test executables
$(o)sharddb-test: $(LIB-sharded-query-catalog) $(LIB-sharded-query-common) $(LIB-sharded-query-executor) \
	$(LIB-sharded-query-expression) $(LIB-sharded-query-function) $(LIB-sharded-query-index) \
	$(LIB-sharded-query-parser) $(LIB-sharded-query-pipeline) $(LIB-sharded-query-planner) \
	$(LIB-sharded-query-storage) $(LIB-sharded-query-translator) $(LIB-sharded-query-type) \
	$(LIB-sharded-query-util) $(LIB-sharded-query-sqlparser) .obj/store/common/timestamp.o $(LIB-sharded-query-readset-deps) $(o)test/main_test.o

$(o)test-update-delete: $(LIB-sharded-query-catalog) $(LIB-sharded-query-common) $(LIB-sharded-query-executor) \
	$(LIB-sharded-query-expression) $(LIB-sharded-query-function) $(LIB-sharded-query-index) \
	$(LIB-sharded-query-parser) $(LIB-sharded-query-pipeline) $(LIB-sharded-query-planner) \
	$(LIB-sharded-query-storage) $(LIB-sharded-query-translator) $(LIB-sharded-query-type) \
	$(LIB-sharded-query-util) $(LIB-sharded-query-sqlparser) .obj/store/common/timestamp.o $(LIB-sharded-query-readset-deps) $(o)test/test_update_delete.o

$(o)test-architecture: $(LIB-sharded-query-catalog) $(LIB-sharded-query-common) $(LIB-sharded-query-executor) \
	$(LIB-sharded-query-expression) $(LIB-sharded-query-function) $(LIB-sharded-query-index) \
	$(LIB-sharded-query-parser) $(LIB-sharded-query-pipeline) $(LIB-sharded-query-planner) \
	$(LIB-sharded-query-storage) $(LIB-sharded-query-translator) $(LIB-sharded-query-type) \
	$(LIB-sharded-query-util) $(LIB-sharded-query-sqlparser) .obj/store/common/timestamp.o $(LIB-sharded-query-readset-deps) $(o)test/test_architecture.o

$(o)test-seq-scan: $(LIB-sharded-query-catalog) $(LIB-sharded-query-common) $(LIB-sharded-query-executor) \
	$(LIB-sharded-query-expression) $(LIB-sharded-query-function) $(LIB-sharded-query-index) \
	$(LIB-sharded-query-parser) $(LIB-sharded-query-pipeline) $(LIB-sharded-query-planner) \
	$(LIB-sharded-query-storage) $(LIB-sharded-query-translator) $(LIB-sharded-query-type) \
	$(LIB-sharded-query-util) $(LIB-sharded-query-sqlparser) .obj/store/common/timestamp.o $(LIB-sharded-query-readset-deps) $(o)test/test_seq_scan.o

$(o)test-predicates: $(LIB-sharded-query-catalog) $(LIB-sharded-query-common) $(LIB-sharded-query-executor) \
	$(LIB-sharded-query-expression) $(LIB-sharded-query-function) $(LIB-sharded-query-index) \
	$(LIB-sharded-query-parser) $(LIB-sharded-query-pipeline) $(LIB-sharded-query-planner) \
	$(LIB-sharded-query-storage) $(LIB-sharded-query-translator) $(LIB-sharded-query-type) \
	$(LIB-sharded-query-util) $(LIB-sharded-query-sqlparser) .obj/store/common/timestamp.o $(LIB-sharded-query-readset-deps) $(o)test/test_predicates.o

$(o)test-advanced-predicates: $(LIB-sharded-query-catalog) $(LIB-sharded-query-common) $(LIB-sharded-query-executor) \
	$(LIB-sharded-query-expression) $(LIB-sharded-query-function) $(LIB-sharded-query-index) \
	$(LIB-sharded-query-parser) $(LIB-sharded-query-pipeline) $(LIB-sharded-query-planner) \
	$(LIB-sharded-query-storage) $(LIB-sharded-query-translator) $(LIB-sharded-query-type) \
	$(LIB-sharded-query-util) $(LIB-sharded-query-sqlparser) .obj/store/common/timestamp.o $(LIB-sharded-query-readset-deps) $(o)test/test_advanced_predicates.o

$(o)test-update-predicates: $(LIB-sharded-query-catalog) $(LIB-sharded-query-common) $(LIB-sharded-query-executor) \
	$(LIB-sharded-query-expression) $(LIB-sharded-query-function) $(LIB-sharded-query-index) \
	$(LIB-sharded-query-parser) $(LIB-sharded-query-pipeline) $(LIB-sharded-query-planner) \
	$(LIB-sharded-query-storage) $(LIB-sharded-query-translator) $(LIB-sharded-query-type) \
	$(LIB-sharded-query-util) $(LIB-sharded-query-sqlparser) .obj/store/common/timestamp.o $(LIB-sharded-query-readset-deps) $(o)test/test_update_predicates.o

$(o)test-update-all-rows: $(LIB-sharded-query-catalog) $(LIB-sharded-query-common) $(LIB-sharded-query-executor) \
	$(LIB-sharded-query-expression) $(LIB-sharded-query-function) $(LIB-sharded-query-index) \
	$(LIB-sharded-query-parser) $(LIB-sharded-query-pipeline) $(LIB-sharded-query-planner) \
	$(LIB-sharded-query-storage) $(LIB-sharded-query-translator) $(LIB-sharded-query-type) \
	$(LIB-sharded-query-util) $(LIB-sharded-query-sqlparser) .obj/store/common/timestamp.o $(LIB-sharded-query-readset-deps) $(o)test/test_update_all_rows.o

$(o)test-secondary-index: $(LIB-sharded-query-catalog) $(LIB-sharded-query-common) $(LIB-sharded-query-executor) \
	$(LIB-sharded-query-expression) $(LIB-sharded-query-function) $(LIB-sharded-query-index) \
	$(LIB-sharded-query-parser) $(LIB-sharded-query-pipeline) $(LIB-sharded-query-planner) \
	$(LIB-sharded-query-storage) $(LIB-sharded-query-translator) $(LIB-sharded-query-type) \
	$(LIB-sharded-query-util) $(LIB-sharded-query-sqlparser) .obj/store/common/timestamp.o $(LIB-sharded-query-readset-deps) $(o)test/test_secondary_index.o

$(o)test-committed-purge: $(LIB-sharded-query-catalog) $(LIB-sharded-query-common) $(LIB-sharded-query-executor) \
	$(LIB-sharded-query-expression) $(LIB-sharded-query-function) $(LIB-sharded-query-index) \
	$(LIB-sharded-query-parser) $(LIB-sharded-query-pipeline) $(LIB-sharded-query-planner) \
	$(LIB-sharded-query-storage) $(LIB-sharded-query-translator) $(LIB-sharded-query-type) \
	$(LIB-sharded-query-util) $(LIB-sharded-query-sqlparser) .obj/store/common/timestamp.o $(LIB-sharded-query-readset-deps) $(o)test/test_committed_purge.o

$(o)test-concurrent-purge: $(LIB-sharded-query-catalog) $(LIB-sharded-query-common) $(LIB-sharded-query-executor) \
	$(LIB-sharded-query-expression) $(LIB-sharded-query-function) $(LIB-sharded-query-index) \
	$(LIB-sharded-query-parser) $(LIB-sharded-query-pipeline) $(LIB-sharded-query-planner) \
	$(LIB-sharded-query-storage) $(LIB-sharded-query-translator) $(LIB-sharded-query-type) \
	$(LIB-sharded-query-util) $(LIB-sharded-query-sqlparser) .obj/store/common/timestamp.o $(LIB-sharded-query-readset-deps) $(o)test/test_concurrent_purge.o

$(o)test-limit-offset: $(LIB-sharded-query-catalog) $(LIB-sharded-query-common) $(LIB-sharded-query-executor) \
	$(LIB-sharded-query-expression) $(LIB-sharded-query-function) $(LIB-sharded-query-index) \
	$(LIB-sharded-query-parser) $(LIB-sharded-query-pipeline) $(LIB-sharded-query-planner) \
	$(LIB-sharded-query-storage) $(LIB-sharded-query-translator) $(LIB-sharded-query-type) \
	$(LIB-sharded-query-util) $(LIB-sharded-query-sqlparser) .obj/store/common/timestamp.o $(LIB-sharded-query-readset-deps) $(o)test/test_limit_offset.o

$(o)test-order-by: $(LIB-sharded-query-catalog) $(LIB-sharded-query-common) $(LIB-sharded-query-executor) \
	$(LIB-sharded-query-expression) $(LIB-sharded-query-function) $(LIB-sharded-query-index) \
	$(LIB-sharded-query-parser) $(LIB-sharded-query-pipeline) $(LIB-sharded-query-planner) \
	$(LIB-sharded-query-storage) $(LIB-sharded-query-translator) $(LIB-sharded-query-type) \
	$(LIB-sharded-query-util) $(LIB-sharded-query-sqlparser) .obj/store/common/timestamp.o $(LIB-sharded-query-readset-deps) $(o)test/test_order_by.o

$(o)test-group-by: $(LIB-sharded-query-catalog) $(LIB-sharded-query-common) $(LIB-sharded-query-executor) \
	$(LIB-sharded-query-expression) $(LIB-sharded-query-function) $(LIB-sharded-query-index) \
	$(LIB-sharded-query-parser) $(LIB-sharded-query-pipeline) $(LIB-sharded-query-planner) \
	$(LIB-sharded-query-storage) $(LIB-sharded-query-translator) $(LIB-sharded-query-type) \
	$(LIB-sharded-query-util) $(LIB-sharded-query-sqlparser) .obj/store/common/timestamp.o $(LIB-sharded-query-readset-deps) $(o)test/test_group_by.o

$(o)test-join: $(LIB-sharded-query-catalog) $(LIB-sharded-query-common) $(LIB-sharded-query-executor) \
	$(LIB-sharded-query-expression) $(LIB-sharded-query-function) $(LIB-sharded-query-index) \
	$(LIB-sharded-query-parser) $(LIB-sharded-query-pipeline) $(LIB-sharded-query-planner) \
	$(LIB-sharded-query-storage) $(LIB-sharded-query-translator) $(LIB-sharded-query-type) \
	$(LIB-sharded-query-util) $(LIB-sharded-query-sqlparser) .obj/store/common/timestamp.o $(LIB-sharded-query-readset-deps) $(o)test/test_join.o

$(o)test-tpcc: $(LIB-sharded-query-catalog) $(LIB-sharded-query-common) $(LIB-sharded-query-executor) \
	$(LIB-sharded-query-expression) $(LIB-sharded-query-function) $(LIB-sharded-query-index) \
	$(LIB-sharded-query-parser) $(LIB-sharded-query-pipeline) $(LIB-sharded-query-planner) \
	$(LIB-sharded-query-storage) $(LIB-sharded-query-translator) $(LIB-sharded-query-type) \
	$(LIB-sharded-query-util) $(LIB-sharded-query-sqlparser) .obj/store/common/timestamp.o $(LIB-sharded-query-readset-deps) $(o)test/test_tpcc.o

$(o)test-partial-key-scan: $(LIB-sharded-query-catalog) $(LIB-sharded-query-common) $(LIB-sharded-query-executor) \
	$(LIB-sharded-query-expression) $(LIB-sharded-query-function) $(LIB-sharded-query-index) \
	$(LIB-sharded-query-parser) $(LIB-sharded-query-pipeline) $(LIB-sharded-query-planner) \
	$(LIB-sharded-query-storage) $(LIB-sharded-query-translator) $(LIB-sharded-query-type) \
	$(LIB-sharded-query-util) $(LIB-sharded-query-sqlparser) .obj/store/common/timestamp.o $(LIB-sharded-query-readset-deps) $(o)test/test_partial_key_scan.o

# Interactive shell executable
$(o)sharddb: $(LIB-sharded-query-catalog) $(LIB-sharded-query-common) $(LIB-sharded-query-executor) \
	$(LIB-sharded-query-expression) $(LIB-sharded-query-function) $(LIB-sharded-query-index) \
	$(LIB-sharded-query-parser) $(LIB-sharded-query-pipeline) $(LIB-sharded-query-planner) \
	$(LIB-sharded-query-storage) $(LIB-sharded-query-translator) $(LIB-sharded-query-type) \
	$(LIB-sharded-query-util) $(LIB-sharded-query-sqlparser) .obj/store/common/timestamp.o $(LIB-sharded-query-readset-deps) $(o)interactive_shell.o

BINS += $(o)sharddb-test $(o)test-update-delete $(o)test-architecture $(o)test-seq-scan $(o)test-predicates \
	$(o)test-advanced-predicates $(o)test-update-predicates $(o)test-update-all-rows $(o)test-secondary-index \
	$(o)test-committed-purge $(o)test-concurrent-purge $(o)test-limit-offset $(o)test-order-by $(o)test-group-by $(o)test-join \
	$(o)test-tpcc $(o)test-partial-key-scan $(o)sharddb
