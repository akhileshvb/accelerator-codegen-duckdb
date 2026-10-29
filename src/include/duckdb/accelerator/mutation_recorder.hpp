#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/types/vector.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/storage/object_cache.hpp"
#include "duckdb/storage/storage_index.hpp"

namespace duckdb {

class ClientContext;
class DataChunk;
class TableCatalogEntry;

enum class TableMutationKind : uint8_t { INSERT = 0, DELETE = 1, UPDATE = 2 };

//! A mutation as columns, not cells: `columns[i]` is the table column that `vectors[i]` holds for `row_count` rows
//! (row r of every vector is the same row). The vectors belong to the recording statement and are valid only during
//! MutationConsumer::OnTableMutation; they may be flat, constant or dictionary (use ToUnifiedFormat).
//! DELETE / INSERT: one vector per projected column. UPDATE: the first `old_count` vectors are the old values of the
//! watched columns, the rest the new values of `updated_columns` (in that order).
struct TableMutationEvent {
	TableMutationKind kind = TableMutationKind::INSERT;
	idx_t catalog_oid = 0;
	idx_t schema_oid = 0;
	idx_t table_oid = 0;
	string table_name;
	vector<PhysicalIndex> updated_columns;
	vector<PhysicalIndex> columns;
	vector<Vector *> vectors; // not const: Vector::ToUnifiedFormat is non-const (it does not modify a flat vector)
	idx_t row_count = 0;
	idx_t old_count = 0;
};

//! Optional per-connection consumer for table mutations (implemented in accelerator_codegen).
class MutationConsumer : public ClientContextState {
public:
	virtual void OnTableMutation(ClientContext &context, const TableMutationEvent &event) = 0;
};

class AttachedDatabase;

//! Optional per-connection observer of commit ids (implemented in accelerator_codegen). Told the commit id of each
//! of the connection's transactions that commits on `db`, while the commit is still serialized: a transaction sees
//! that commit iff its start time is greater than the commit id.
class CommitObserver : public ClientContextState {
public:
	//! Out of line (and exported) so that the type has one typeinfo, which the commit path's dynamic_cast and
	//! implementations in other libraries share.
	DUCKDB_API ~CommitObserver() override;
	virtual void OnCommit(AttachedDatabase &db, transaction_t commit_id) = 0;
	//! Called by the engine instead of OnCommit; the context identifies the committing connection.
	virtual void OnCommitWithContext(ClientContext &context, AttachedDatabase &db, transaction_t commit_id) {
		(void)context;
		OnCommit(db, commit_id);
	}
};

class MutationWatchProvider : public ObjectCacheEntry {
public:
	static constexpr const char *CACHE_KEY = "accel_mutation_watch_provider";
	string GetObjectType() override {
		return "MutationWatchProvider";
	}
	optional_idx GetEstimatedCacheMemory() const override {
		return optional_idx();
	}
	virtual bool TryGetWatchedColumns(TableCatalogEntry &table, vector<PhysicalIndex> &columns) = 0;
	virtual bool TryGetUpdateOldColumns(TableCatalogEntry &table, const vector<PhysicalIndex> &updated_columns,
	                                    vector<PhysicalIndex> &old_columns) = 0;

	static MutationWatchProvider *TryGet(ClientContext &context);
};

class MutationRecorder {
public:
	static bool IsActive(ClientContext &context);
	//! The columns to record for a mutation of `table`; false when nothing records its mutations.
	static bool WatchedColumns(ClientContext &context, TableCatalogEntry &table, vector<PhysicalIndex> &columns);
	//! The old values to record with an update of `updated_columns`; false when nothing records it.
	static bool UpdateOldColumns(ClientContext &context, TableCatalogEntry &table,
	                             const vector<PhysicalIndex> &updated_columns, vector<PhysicalIndex> &old_columns);
	static void Record(ClientContext &context, const TableMutationEvent &event);

	//! Selects the first occurrence of each row id of `row_ids`; returns how many rows that is (`count` when no row id
	//! repeats). A join-driven UPDATE or DELETE can produce a row id more than once.
	static idx_t FirstOccurrences(Vector &row_ids, idx_t count, SelectionVector &sel);
	//! The current values of `columns` of the rows `row_ids`, as the engine's transaction sees them.
	static void FetchRows(ClientContext &context, TableCatalogEntry &table, Vector &row_ids, idx_t count,
	                      const vector<PhysicalIndex> &columns, DataChunk &fetch_chunk);

	static void RecordInsert(ClientContext &context, TableCatalogEntry &table, DataChunk &inserted_rows,
	                         const vector<PhysicalIndex> &projected_columns);
	static void RecordDelete(ClientContext &context, TableCatalogEntry &table, Vector &row_ids, idx_t count,
	                         const vector<PhysicalIndex> &projected_columns);
	static void RecordUpdate(ClientContext &context, TableCatalogEntry &table, Vector &row_ids,
	                         const vector<PhysicalIndex> &updated_columns, DataChunk &new_values,
	                         const vector<PhysicalIndex> &old_value_columns, DataChunk *old_values = nullptr);
};

} // namespace duckdb
