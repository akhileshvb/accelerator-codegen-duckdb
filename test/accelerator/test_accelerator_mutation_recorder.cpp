#include "catch.hpp"
#include "test_helpers.hpp"

#include "duckdb/accelerator/mutation_recorder.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/storage/object_cache.hpp"

using namespace duckdb;

namespace {

class TestMutationConsumer final : public MutationConsumer {
public:
	vector<TableMutationEvent> events;

	void OnTableMutation(ClientContext &context, const TableMutationEvent &event) override {
		(void)context;
		events.push_back(event);
	}
};

class TestMutationWatchProvider final : public MutationWatchProvider {
public:
	bool TryGetWatchedColumns(TableCatalogEntry &table, vector<PhysicalIndex> &columns) override {
		(void)table;
		columns = {PhysicalIndex(0)};
		return true;
	}

	bool TryGetUpdateOldColumns(TableCatalogEntry &table, const vector<PhysicalIndex> &updated_columns,
	                            vector<PhysicalIndex> &old_columns) override {
		(void)table;
		(void)updated_columns;
		old_columns = {PhysicalIndex(0)};
		return true;
	}
};

} // namespace

TEST_CASE("MutationRecorder IsActive and Record fan-out", "[accelerator]") {
	DuckDB db(nullptr);
	Connection con(db);

	REQUIRE_FALSE(MutationRecorder::IsActive(*con.context));

	auto consumer = make_uniq<TestMutationConsumer>();
	auto *consumer_ptr = consumer.get();
	con.context->registered_state->Insert("test_mutation_consumer", std::move(consumer));

	REQUIRE(MutationRecorder::IsActive(*con.context));

	TableMutationEvent event;
	event.kind = TableMutationKind::INSERT;
	event.table_name = "lineitem";
	TableMutationRow row;
	row.values.push_back(ProjectedColumnValue {PhysicalIndex(0), Value::DATE(duckdb::Date::FromString("1995-06-01"))});
	event.rows.push_back(std::move(row));

	MutationRecorder::Record(*con.context, event);
	REQUIRE(consumer_ptr->events.size() == 1);
	REQUIRE(consumer_ptr->events[0].kind == TableMutationKind::INSERT);
	REQUIRE(consumer_ptr->events[0].table_name == "lineitem");
	REQUIRE(consumer_ptr->events[0].rows.size() == 1);
}

TEST_CASE("MutationRecorder RecordInsert projects minimal columns", "[accelerator]") {
	DuckDB db(nullptr);
	Connection con(db);

	auto consumer = make_uniq<TestMutationConsumer>();
	auto *consumer_ptr = consumer.get();
	con.context->registered_state->Insert("test_mutation_consumer", std::move(consumer));

	REQUIRE_NO_FAIL(con.Query("CREATE TABLE lineitem(l_shipdate DATE)"));
	REQUIRE_NO_FAIL(con.Query("BEGIN TRANSACTION"));
	auto &table = Catalog::GetEntry<TableCatalogEntry>(*con.context, INVALID_CATALOG, DEFAULT_SCHEMA, "lineitem");

	DataChunk chunk;
	chunk.Initialize(Allocator::Get(*con.context), {LogicalType::DATE}, 1);
	chunk.SetValue(0, 0, Value::DATE(duckdb::Date::FromString("1995-03-15")));
	chunk.SetCardinality(1);

	vector<PhysicalIndex> projected {PhysicalIndex(0)};
	MutationRecorder::RecordInsert(*con.context, table, chunk, projected);
	REQUIRE_NO_FAIL(con.Query("COMMIT"));

	REQUIRE(consumer_ptr->events.size() == 1);
	REQUIRE(consumer_ptr->events[0].kind == TableMutationKind::INSERT);
	REQUIRE(consumer_ptr->events[0].rows.size() == 1);
	REQUIRE(consumer_ptr->events[0].rows[0].values.size() == 1);
	REQUIRE(consumer_ptr->events[0].rows[0].values[0].column_index.index == 0);
	REQUIRE(consumer_ptr->events[0].rows[0].values[0].value.GetValue<date_t>() ==
	        duckdb::Date::FromString("1995-03-15"));
}

TEST_CASE("MutationRecorder hooks fire on DML when watch provider is registered", "[accelerator]") {
	DuckDB db(nullptr);
	Connection con(db);

	auto consumer = make_uniq<TestMutationConsumer>();
	auto *consumer_ptr = consumer.get();
	con.context->registered_state->Insert("test_mutation_consumer", std::move(consumer));
	ObjectCache::GetObjectCache(*con.context).Put("accel_state_registry", make_shared_ptr<TestMutationWatchProvider>());

	REQUIRE_NO_FAIL(con.Query("CREATE TABLE lineitem(l_shipdate DATE, l_partkey BIGINT)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO lineitem VALUES ('1995-01-01', 1)"));

	REQUIRE(consumer_ptr->events.size() == 1);
	REQUIRE(consumer_ptr->events[0].kind == TableMutationKind::INSERT);

	REQUIRE_NO_FAIL(con.Query("DELETE FROM lineitem WHERE l_partkey = 1"));
	REQUIRE(consumer_ptr->events.size() == 2);
	REQUIRE(consumer_ptr->events[1].kind == TableMutationKind::DELETE);
	REQUIRE(consumer_ptr->events[1].rows.size() == 1);

	REQUIRE_NO_FAIL(con.Query("INSERT INTO lineitem VALUES ('1995-02-01', 2)"));
	REQUIRE_NO_FAIL(con.Query("UPDATE lineitem SET l_shipdate = '1995-03-01' WHERE l_partkey = 2"));
	REQUIRE(consumer_ptr->events.size() == 4);
	REQUIRE(consumer_ptr->events[3].kind == TableMutationKind::UPDATE);
}
