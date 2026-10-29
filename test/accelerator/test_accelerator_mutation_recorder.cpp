#include "catch.hpp"
#include "test_helpers.hpp"

#include "duckdb/accelerator/mutation_recorder.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/storage/object_cache.hpp"
#include "duckdb/storage/storage_info.hpp"

using namespace duckdb;

namespace {

class TestMutationConsumer final : public MutationConsumer {
public:
	vector<TableMutationEvent> events;
	//! values[event][column][row]: the event's vectors are only valid during the callback.
	vector<vector<vector<Value>>> values;

	void OnTableMutation(ClientContext &context, const TableMutationEvent &event) override {
		(void)context;
		events.push_back(event);
		values.emplace_back();
		for (auto *vector : event.vectors) {
			values.back().emplace_back();
			for (idx_t row = 0; row < event.row_count; row++) {
				values.back().back().push_back(vector->GetValue(row));
			}
		}
	}

	idx_t RowCount(TableMutationKind kind) const {
		idx_t total = 0;
		for (auto &event : events) {
			total += event.kind == kind ? event.row_count : 0;
		}
		return total;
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
	Vector vec(LogicalType::DATE, 1);
	vec.SetValue(0, Value::DATE(duckdb::Date::FromString("1995-06-01")));
	event.columns.push_back(PhysicalIndex(0));
	event.vectors.push_back(&vec);
	event.row_count = 1;

	MutationRecorder::Record(*con.context, event);
	REQUIRE(consumer_ptr->events.size() == 1);
	REQUIRE(consumer_ptr->events[0].kind == TableMutationKind::INSERT);
	REQUIRE(consumer_ptr->events[0].table_name == "lineitem");
	REQUIRE(consumer_ptr->events[0].row_count == 1);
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
	REQUIRE(consumer_ptr->events[0].row_count == 1);
	REQUIRE(consumer_ptr->events[0].columns.size() == 1);
	REQUIRE(consumer_ptr->events[0].columns[0].index == 0);
	REQUIRE(consumer_ptr->events[0].vectors[0]->GetType() == LogicalType::DATE);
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
	REQUIRE(consumer_ptr->events[1].row_count == 1);

	REQUIRE_NO_FAIL(con.Query("INSERT INTO lineitem VALUES ('1995-02-01', 2)"));
	REQUIRE_NO_FAIL(con.Query("UPDATE lineitem SET l_shipdate = '1995-03-01' WHERE l_partkey = 2"));
	REQUIRE(consumer_ptr->events.size() == 4);
	REQUIRE(consumer_ptr->events[3].kind == TableMutationKind::UPDATE);
}

TEST_CASE("MutationRecorder records every path a DML statement takes", "[accelerator]") {
	DuckDB db(nullptr);
	Connection con(db);

	auto consumer = make_uniq<TestMutationConsumer>();
	auto *consumer_ptr = consumer.get();
	con.context->registered_state->Insert("test_mutation_consumer", std::move(consumer));
	ObjectCache::GetObjectCache(*con.context).Put("accel_state_registry", make_shared_ptr<TestMutationWatchProvider>());

	// The kinds recorded by `sql`, in order.
	auto kinds = [&](const string &sql) {
		consumer_ptr->events.clear();
		REQUIRE_NO_FAIL(con.Query(sql));
		vector<TableMutationKind> out;
		for (auto &event : consumer_ptr->events) {
			out.push_back(event.kind);
		}
		return out;
	};
	using K = TableMutationKind;
	const vector<K> del_ins {K::DELETE, K::INSERT};

	REQUIRE_NO_FAIL(con.Query("CREATE TABLE keyed(id INTEGER PRIMARY KEY, v INTEGER, w INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("CREATE INDEX keyed_w ON keyed(w)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO keyed VALUES (1, 10, 100), (2, 20, 200), (3, 30, 300)"));

	SECTION("a delete from a table with a unique index") {
		REQUIRE(kinds("DELETE FROM keyed WHERE id = 1") == vector<K> {K::DELETE});
	}
	SECTION("a delete with RETURNING") {
		REQUIRE(kinds("DELETE FROM keyed WHERE id = 2 RETURNING id") == vector<K> {K::DELETE});
	}
	SECTION("an update of an indexed column runs, and is recorded, as a delete and an insert") {
		REQUIRE(kinds("UPDATE keyed SET w = 101 WHERE id = 1") == del_ins);
	}
	SECTION("an update of an unindexed column is recorded in place") {
		REQUIRE(kinds("UPDATE keyed SET v = 11 WHERE id = 1") == vector<K> {K::UPDATE});
	}
	SECTION("an upsert's update, in place or as a delete and an insert") {
		REQUIRE(kinds("INSERT INTO keyed VALUES (1, 12, 100) ON CONFLICT DO UPDATE SET v = excluded.v") ==
		        vector<K> {K::UPDATE});
		REQUIRE(kinds("INSERT INTO keyed VALUES (1, 12, 102) ON CONFLICT DO UPDATE SET w = excluded.w") == del_ins);
	}
	SECTION("an update of a row the same transaction inserted") {
		REQUIRE(kinds("BEGIN; INSERT INTO keyed VALUES (4, 40, 400); UPDATE keyed SET w = 401 WHERE id = 4; COMMIT") ==
		        vector<K> {K::INSERT, K::DELETE, K::INSERT});
	}
}

TEST_CASE("MutationRecorder records every row of a statement that crosses a row group boundary", "[accelerator]") {
	DuckDB db(nullptr);
	Connection con(db);

	auto consumer = make_uniq<TestMutationConsumer>();
	auto *consumer_ptr = consumer.get();
	con.context->registered_state->Insert("test_mutation_consumer", std::move(consumer));
	ObjectCache::GetObjectCache(*con.context).Put("accel_state_registry", make_shared_ptr<TestMutationWatchProvider>());

	// Chunks of irregular size, so that one straddles the boundary at 122880 rows.
	const string source = "SELECT i, i FROM range(400000) t(i) WHERE i % 7 <> 3";
	auto expected = con.Query("SELECT count(*) FROM (" + source + ")")->GetValue(0, 0).GetValue<idx_t>();
	REQUIRE(expected > 2 * DEFAULT_ROW_GROUP_SIZE);

	SECTION("INSERT ... SELECT, parallel") {
		REQUIRE_NO_FAIL(con.Query("SET preserve_insertion_order = false"));
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE t(a BIGINT, b BIGINT)"));
		REQUIRE_NO_FAIL(con.Query("INSERT INTO t " + source));
		REQUIRE(consumer_ptr->RowCount(TableMutationKind::INSERT) == expected);
	}
	SECTION("INSERT ... SELECT, in order") {
		REQUIRE_NO_FAIL(con.Query("SET preserve_insertion_order = true"));
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE t(a BIGINT, b BIGINT)"));
		REQUIRE_NO_FAIL(con.Query("INSERT INTO t " + source));
		REQUIRE(consumer_ptr->RowCount(TableMutationKind::INSERT) == expected);
	}
	SECTION("INSERT ... SELECT, one thread") {
		REQUIRE_NO_FAIL(con.Query("SET threads = 1"));
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE t(a BIGINT, b BIGINT)"));
		REQUIRE_NO_FAIL(con.Query("INSERT INTO t " + source));
		REQUIRE(consumer_ptr->RowCount(TableMutationKind::INSERT) == expected);
	}
	SECTION("an UPDATE run as a delete and an insert") {
		REQUIRE_NO_FAIL(con.Query("CREATE TABLE t(a BIGINT PRIMARY KEY, b BIGINT)"));
		REQUIRE_NO_FAIL(con.Query("INSERT INTO t " + source));
		consumer_ptr->events.clear();
		REQUIRE_NO_FAIL(con.Query("UPDATE t SET a = a + 1000000"));
		REQUIRE(consumer_ptr->RowCount(TableMutationKind::DELETE) == expected);
		REQUIRE(consumer_ptr->RowCount(TableMutationKind::INSERT) == expected);
	}
}

TEST_CASE("MutationRecorder records a row once when a join matches it more than once", "[accelerator]") {
	DuckDB db(nullptr);
	Connection con(db);

	auto consumer = make_uniq<TestMutationConsumer>();
	auto *consumer_ptr = consumer.get();
	con.context->registered_state->Insert("test_mutation_consumer", std::move(consumer));
	ObjectCache::GetObjectCache(*con.context).Put("accel_state_registry", make_shared_ptr<TestMutationWatchProvider>());

	REQUIRE_NO_FAIL(con.Query("CREATE TABLE t(v INTEGER, id INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE s(v INTEGER, id INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO t VALUES (10, 1), (20, 2), (30, 3)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO s VALUES (101, 1), (102, 1), (103, 1), (202, 2)"));
	consumer_ptr->events.clear();
	consumer_ptr->values.clear();

	SECTION("an in-place UPDATE ... FROM records the value the engine kept") {
		REQUIRE_NO_FAIL(con.Query("UPDATE t SET v = s.v FROM s WHERE t.id = s.id"));
		REQUIRE(consumer_ptr->events.size() == 1);
		REQUIRE(consumer_ptr->events[0].kind == TableMutationKind::UPDATE);
		REQUIRE(consumer_ptr->events[0].row_count == 2);
		// columns: the old v, then the new v
		auto &old_v = consumer_ptr->values[0][0];
		auto &new_v = consumer_ptr->values[0][1];
		for (idx_t row = 0; row < 2; row++) {
			auto id = old_v[row] == Value::INTEGER(10) ? 1 : 2;
			REQUIRE(old_v[row] == Value::INTEGER(id * 10));
			auto result = con.Query("SELECT v FROM t WHERE id = " + to_string(id));
			REQUIRE(new_v[row] == result->GetValue(0, 0));
		}
	}
	SECTION("a DELETE ... USING deletes it once") {
		REQUIRE_NO_FAIL(con.Query("DELETE FROM t USING s WHERE t.id = s.id"));
		REQUIRE(consumer_ptr->RowCount(TableMutationKind::DELETE) == 2);
		REQUIRE(con.Query("SELECT count(*) FROM t")->GetValue(0, 0) == Value::BIGINT(1));
	}
}
