#include "catch.hpp"
#include "test_helpers.hpp"

#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"

using namespace duckdb;

namespace {

class CallbackOrderTracker final : public ClientContextState {
public:
	vector<string> order;

	void TransactionPreCommit(MetaTransaction &transaction, ClientContext &context) override {
		(void)transaction;
		(void)context;
		order.push_back("precommit");
	}

	void TransactionCommit(MetaTransaction &transaction, ClientContext &context) override {
		(void)transaction;
		(void)context;
		order.push_back("commit");
	}

	void TransactionRollback(MetaTransaction &transaction, ClientContext &context, optional_ptr<ErrorData>) override {
		(void)transaction;
		(void)context;
		order.push_back("rollback");
	}
};

} // namespace

TEST_CASE("TransactionPreCommit runs before TransactionCommit", "[accelerator]") {
	DuckDB db(nullptr);
	Connection con(db);

	auto tracker = make_uniq<CallbackOrderTracker>();
	auto *tracker_ptr = tracker.get();
	con.context->registered_state->Insert("callback_order_tracker", std::move(tracker));

	REQUIRE_NO_FAIL(con.Query("BEGIN TRANSACTION"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE t(i INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO t VALUES (42)"));
	REQUIRE_NO_FAIL(con.Query("COMMIT"));

	REQUIRE(tracker_ptr->order.size() == 2);
	REQUIRE(tracker_ptr->order[0] == "precommit");
	REQUIRE(tracker_ptr->order[1] == "commit");
}

TEST_CASE("TransactionRollback discards pending callbacks", "[accelerator]") {
	DuckDB db(nullptr);
	Connection con(db);

	auto tracker = make_uniq<CallbackOrderTracker>();
	auto *tracker_ptr = tracker.get();
	con.context->registered_state->Insert("callback_order_tracker", std::move(tracker));

	REQUIRE_NO_FAIL(con.Query("BEGIN TRANSACTION"));
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE t2(i INTEGER)"));
	REQUIRE_NO_FAIL(con.Query("ROLLBACK"));

	REQUIRE(tracker_ptr->order.size() == 1);
	REQUIRE(tracker_ptr->order[0] == "rollback");
}

TEST_CASE("Committed data visible only after TransactionCommit", "[accelerator]") {
	DuckDB db(nullptr);
	Connection writer(db);
	Connection reader(db);

	REQUIRE_NO_FAIL(writer.Query("CREATE TABLE vis(i INTEGER)"));
	REQUIRE_NO_FAIL(writer.Query("INSERT INTO vis VALUES (1)"));

	REQUIRE_NO_FAIL(writer.Query("BEGIN TRANSACTION"));
	REQUIRE_NO_FAIL(writer.Query("INSERT INTO vis VALUES (2)"));

	auto during_txn = reader.Query("SELECT sum(i) FROM vis");
	REQUIRE(CHECK_COLUMN(during_txn, 0, {1}));

	REQUIRE_NO_FAIL(writer.Query("COMMIT"));

	auto after_commit = reader.Query("SELECT sum(i) FROM vis");
	REQUIRE(CHECK_COLUMN(after_commit, 0, {3}));
}
