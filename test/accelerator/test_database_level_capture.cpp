#include "catch.hpp"
#include "test_helpers.hpp"

#include "duckdb/accelerator/capture_registry.hpp"
#include "duckdb/accelerator/mutation_recorder.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/storage/object_cache.hpp"

using namespace duckdb;

namespace {

//! Records mutations (kind, rows), transaction events and commits, each with the context that produced it
class Recorder final : public MutationConsumer {
public:
	vector<std::tuple<TableMutationKind, idx_t, ClientContext *>> mutations;
	vector<std::pair<string, ClientContext *>> events;

	void OnTableMutation(ClientContext &context, const TableMutationEvent &event) override {
		mutations.emplace_back(event.kind, event.row_count, &context);
	}
	void TransactionBegin(MetaTransaction &, ClientContext &context) override {
		events.emplace_back("begin", &context);
	}
	void TransactionPreCommit(MetaTransaction &, ClientContext &context) override {
		events.emplace_back("precommit", &context);
	}
	void TransactionCommit(MetaTransaction &, ClientContext &context) override {
		events.emplace_back("commit", &context);
	}
	void TransactionRollback(MetaTransaction &, ClientContext &context, optional_ptr<ErrorData>) override {
		events.emplace_back("rollback", &context);
	}

	idx_t Rows(TableMutationKind kind, ClientContext &context) const {
		idx_t rows = 0;
		for (auto &m : mutations) {
			rows += std::get<0>(m) == kind && std::get<2>(m) == &context ? std::get<1>(m) : 0;
		}
		return rows;
	}
	idx_t Count(const string &name, ClientContext &context) const {
		return NumericCast<idx_t>(std::count(events.begin(), events.end(), std::make_pair(name, &context)));
	}
};

//! Commit ids with the committing context
class CommitRecorder final : public CommitObserver {
public:
	vector<ClientContext *> commits;

	void OnCommit(AttachedDatabase &, transaction_t) override {
	}
	void OnCommitWithContext(ClientContext &context, AttachedDatabase &db, transaction_t) override {
		if (db.GetName() == "memory") { // the transaction also commits on the temp database
			commits.push_back(&context);
		}
	}
};

class FirstColumnProvider final : public MutationWatchProvider {
public:
	bool TryGetWatchedColumns(TableCatalogEntry &, vector<PhysicalIndex> &columns) override {
		columns = {PhysicalIndex(0)};
		return true;
	}
	bool TryGetUpdateOldColumns(TableCatalogEntry &, const vector<PhysicalIndex> &,
	                            vector<PhysicalIndex> &old_columns) override {
		old_columns = {PhysicalIndex(0)};
		return true;
	}
};

void WriteRows(Connection &con) {
	REQUIRE_NO_FAIL(con.Query("INSERT INTO t VALUES (1), (2), (3)"));
	REQUIRE_NO_FAIL(con.Query("UPDATE t SET a = a + 10 WHERE a >= 2"));
	REQUIRE_NO_FAIL(con.Query("DELETE FROM t WHERE a = 1"));
}

} // namespace

TEST_CASE("Database-level capture sees connections opened before and after registration", "[accelerator]") {
	DuckDB db(nullptr);
	Connection before(db);
	ObjectCache::GetObjectCache(*before.context).Put("accel_state_registry", make_shared_ptr<FirstColumnProvider>());
	REQUIRE_NO_FAIL(before.Query("CREATE TABLE t(a INTEGER)"));
	auto &registry = db.instance->GetCaptureRegistry();
	REQUIRE_FALSE(MutationRecorder::IsActive(*before.context));

	auto recorder = make_shared_ptr<Recorder>();
	auto commits = make_shared_ptr<CommitRecorder>();
	registry.Add(recorder);
	registry.Add(commits);
	REQUIRE(MutationRecorder::IsActive(*before.context));
	Connection after(db);
	for (auto *con : {&before, &after}) {
		recorder->mutations.clear();
		recorder->events.clear();
		commits->commits.clear();
		WriteRows(*con);
		auto &context = *con->context;
		REQUIRE(recorder->Rows(TableMutationKind::INSERT, context) == 3);
		REQUIRE(recorder->Rows(TableMutationKind::UPDATE, context) == 2);
		REQUIRE(recorder->Rows(TableMutationKind::DELETE, context) == 1);
		REQUIRE(recorder->mutations.size() == 3);
		for (auto name : {"begin", "precommit", "commit"}) {
			REQUIRE(recorder->Count(name, context) == 3);
		}
		REQUIRE(std::count(commits->commits.begin(), commits->commits.end(), &context) == 3);
		REQUIRE(recorder->Count("rollback", context) == 0);
		REQUIRE_NO_FAIL(con->Query("DELETE FROM t"));
	}

	recorder->events.clear();
	REQUIRE_NO_FAIL(after.Query("BEGIN"));
	REQUIRE_NO_FAIL(after.Query("INSERT INTO t VALUES (100)"));
	REQUIRE_NO_FAIL(after.Query("ROLLBACK"));
	REQUIRE(recorder->Count("rollback", *after.context) == 1);
	REQUIRE(recorder->Count("commit", *after.context) == 0);

	registry.Remove(recorder.get());
	registry.Remove(commits.get());
	REQUIRE_FALSE(MutationRecorder::IsActive(*before.context));
	auto event_count = recorder->events.size();
	REQUIRE_NO_FAIL(before.Query("INSERT INTO t VALUES (7)"));
	REQUIRE(recorder->events.size() == event_count);
}

TEST_CASE("Per-connection consumers keep working and are not called twice", "[accelerator]") {
	DuckDB db(nullptr);
	Connection con(db), other(db);
	ObjectCache::GetObjectCache(*con.context).Put("accel_state_registry", make_shared_ptr<FirstColumnProvider>());
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE t(a INTEGER)"));

	auto recorder = make_shared_ptr<Recorder>();
	auto commits = make_shared_ptr<CommitRecorder>();
	con.context->registered_state->Insert("recorder", recorder);
	con.context->registered_state->Insert("commits", commits);
	commits->commits.clear();
	REQUIRE_NO_FAIL(con.Query("INSERT INTO t VALUES (1), (2)"));
	REQUIRE_NO_FAIL(other.Query("INSERT INTO t VALUES (3)"));
	REQUIRE(recorder->mutations.size() == 1);
	REQUIRE(commits->commits.size() == 1);

	// registered at both levels: once for `con`, and `other` is now observed as well
	db.instance->GetCaptureRegistry().Add(recorder);
	db.instance->GetCaptureRegistry().Add(commits);
	commits->commits.clear();
	recorder->mutations.clear();
	recorder->events.clear();
	REQUIRE_NO_FAIL(con.Query("INSERT INTO t VALUES (4)"));
	REQUIRE(recorder->mutations.size() == 1);
	for (auto name : {"begin", "precommit", "commit"}) {
		REQUIRE(recorder->Count(name, *con.context) == 1);
	}
	REQUIRE(commits->commits.size() == 1);
	REQUIRE_NO_FAIL(other.Query("INSERT INTO t VALUES (5)"));
	REQUIRE(recorder->mutations.size() == 2);
	REQUIRE(commits->commits.size() == 2);
	db.instance->GetCaptureRegistry().Remove(recorder.get());
	db.instance->GetCaptureRegistry().Remove(commits.get());
}
