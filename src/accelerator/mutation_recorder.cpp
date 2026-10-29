#include "duckdb/accelerator/mutation_recorder.hpp"
#include "duckdb/accelerator/capture_registry.hpp"

#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/types/selection_vector.hpp"
#include "duckdb/common/types/vector.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/storage/object_cache.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/transaction/duck_transaction.hpp"

namespace duckdb {

CommitObserver::~CommitObserver() = default;
namespace {

TableMutationEvent MakeBaseEvent(TableCatalogEntry &table, TableMutationKind kind) {
	TableMutationEvent event;
	event.kind = kind;
	event.catalog_oid = table.catalog.GetOid();
	event.schema_oid = table.schema.oid;
	event.table_oid = table.oid;
	event.table_name = table.name;
	return event;
}

idx_t FindColumnPosition(const vector<PhysicalIndex> &columns, PhysicalIndex target) {
	for (idx_t i = 0; i < columns.size(); i++) {
		if (columns[i].index == target.index) {
			return i;
		}
	}
	return DConstants::INVALID_INDEX;
}

//! Adds the projected columns of `chunk` (dense: column i of the chunk is projected column i; otherwise the chunk is
//! indexed by table column) to the event, by reference.
void AppendColumns(TableMutationEvent &event, DataChunk &chunk, const vector<PhysicalIndex> &projected_columns,
                   bool dense_projected_chunk) {
	for (idx_t col_idx = 0; col_idx < projected_columns.size(); col_idx++) {
		const auto chunk_column = dense_projected_chunk ? col_idx : projected_columns[col_idx].index;
		event.columns.push_back(projected_columns[col_idx]);
		event.vectors.push_back(&chunk.data[chunk_column]);
	}
}

} // namespace

MutationWatchProvider *MutationWatchProvider::TryGet(ClientContext &context) {
	auto &db = DatabaseInstance::GetDatabase(context);
	auto &cache = db.GetObjectCache();
	auto entry = cache.GetObject("accel_state_registry");
	if (!entry) {
		return nullptr;
	}
	return dynamic_cast<MutationWatchProvider *>(entry.get());
}

bool MutationRecorder::IsActive(ClientContext &context) {
	for (auto &state : DatabaseCaptureRegistry::Get(context).States(context)) {
		if (dynamic_cast<MutationConsumer *>(state.get()) != nullptr) {
			return true;
		}
	}
	return false;
}

bool MutationRecorder::WatchedColumns(ClientContext &context, TableCatalogEntry &table, vector<PhysicalIndex> &columns) {
	auto *provider = IsActive(context) ? MutationWatchProvider::TryGet(context) : nullptr;
	return provider && provider->TryGetWatchedColumns(table, columns);
}

bool MutationRecorder::UpdateOldColumns(ClientContext &context, TableCatalogEntry &table,
                                        const vector<PhysicalIndex> &updated_columns,
                                        vector<PhysicalIndex> &old_columns) {
	auto *provider = IsActive(context) ? MutationWatchProvider::TryGet(context) : nullptr;
	return provider && provider->TryGetUpdateOldColumns(table, updated_columns, old_columns);
}

idx_t MutationRecorder::FirstOccurrences(Vector &row_ids, idx_t count, SelectionVector &sel) {
	row_ids.Flatten(count);
	auto ids = FlatVector::GetData<row_t>(row_ids);
	unordered_set<row_t> seen;
	seen.reserve(count);
	idx_t unique_count = 0;
	for (idx_t i = 0; i < count; i++) {
		if (seen.insert(ids[i]).second) {
			sel.set_index(unique_count++, i);
		}
	}
	return unique_count;
}

void MutationRecorder::FetchRows(ClientContext &context, TableCatalogEntry &table, Vector &row_ids, idx_t count,
                                const vector<PhysicalIndex> &columns, DataChunk &fetch_chunk) {
	row_ids.Flatten(count);
	auto &data_table = table.GetStorage();
	vector<LogicalType> types;
	vector<StorageIndex> storage_columns;
	types.reserve(columns.size());
	storage_columns.reserve(columns.size());
	for (auto &column : columns) {
		types.push_back(data_table.GetTypes()[column.index]);
		storage_columns.emplace_back(column.index);
	}
	fetch_chunk.Initialize(Allocator::Get(context), types, count);
	auto &transaction = DuckTransaction::Get(context, table.catalog);
	auto fetch_state = ColumnFetchState();
	fetch_state.allow_vector_scan = true;
	data_table.Fetch(transaction, fetch_chunk, storage_columns, row_ids, count, fetch_state);
}

void MutationRecorder::Record(ClientContext &context, const TableMutationEvent &event) {
	for (auto &state : DatabaseCaptureRegistry::Get(context).States(context)) {
		auto *consumer = dynamic_cast<MutationConsumer *>(state.get());
		if (consumer) {
			consumer->OnTableMutation(context, event);
		}
	}
}

void MutationRecorder::RecordInsert(ClientContext &context, TableCatalogEntry &table, DataChunk &inserted_rows,
                                    const vector<PhysicalIndex> &projected_columns) {
	if (!IsActive(context) || projected_columns.empty() || inserted_rows.size() == 0) {
		return;
	}
	auto event = MakeBaseEvent(table, TableMutationKind::INSERT);
	AppendColumns(event, inserted_rows, projected_columns, false);
	event.row_count = inserted_rows.size();
	event.old_count = event.columns.size();
	Record(context, event);
}

void MutationRecorder::RecordDelete(ClientContext &context, TableCatalogEntry &table, Vector &row_ids, idx_t count,
                                    const vector<PhysicalIndex> &projected_columns) {
	if (!IsActive(context) || projected_columns.empty() || count == 0) {
		return;
	}
	// A row a join matched more than once is deleted once.
	SelectionVector first_occurrences(count);
	const idx_t unique_count = FirstOccurrences(row_ids, count, first_occurrences);
	Vector unique_ids(row_ids);
	if (unique_count != count) {
		unique_ids.Slice(row_ids, first_occurrences, unique_count);
	}
	DataChunk fetch_chunk;
	FetchRows(context, table, unique_ids, unique_count, projected_columns, fetch_chunk);
	if (fetch_chunk.size() == 0) {
		return;
	}
	auto event = MakeBaseEvent(table, TableMutationKind::DELETE);
	AppendColumns(event, fetch_chunk, projected_columns, true);
	event.row_count = fetch_chunk.size();
	event.old_count = event.columns.size();
	Record(context, event);
}

void MutationRecorder::RecordUpdate(ClientContext &context, TableCatalogEntry &table, Vector &row_ids,
                                    const vector<PhysicalIndex> &updated_columns, DataChunk &new_values,
                                    const vector<PhysicalIndex> &old_value_columns, DataChunk *old_values) {
	if (!IsActive(context) || updated_columns.empty() || new_values.size() == 0) {
		return;
	}
	const idx_t count = new_values.size();
	row_ids.Flatten(count);
	auto event = MakeBaseEvent(table, TableMutationKind::UPDATE);
	event.updated_columns = updated_columns;

	DataChunk fetched_old;
	const DataChunk *old_chunk = old_values;
	if (!old_chunk && !old_value_columns.empty()) {
		FetchRows(context, table, row_ids, count, old_value_columns, fetched_old);
		old_chunk = &fetched_old;
	}

	if (old_chunk) {
		AppendColumns(event, const_cast<DataChunk &>(*old_chunk), old_value_columns, true);
	}
	event.old_count = event.columns.size();
	AppendColumns(event, new_values, updated_columns, true);
	event.row_count = count;
	Record(context, event);
}

} // namespace duckdb
