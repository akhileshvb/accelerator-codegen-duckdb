#include "duckdb/accelerator/mutation_recorder.hpp"

#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/types/data_chunk.hpp"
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

void AppendProjectedRow(TableMutationEvent &event, DataChunk &chunk, idx_t row_idx,
                        const vector<PhysicalIndex> &projected_columns, bool dense_projected_chunk) {
	TableMutationRow row;
	row.values.reserve(projected_columns.size());
	for (idx_t col_idx = 0; col_idx < projected_columns.size(); col_idx++) {
		const auto chunk_column = dense_projected_chunk ? col_idx : projected_columns[col_idx].index;
		ProjectedColumnValue projected {projected_columns[col_idx], chunk.GetValue(chunk_column, row_idx)};
		row.values.push_back(std::move(projected));
	}
	event.rows.push_back(std::move(row));
}

void FetchOldRows(ClientContext &context, TableCatalogEntry &table, Vector &row_ids, idx_t count,
                  const vector<PhysicalIndex> &columns, DataChunk &fetch_chunk) {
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
	data_table.Fetch(transaction, fetch_chunk, storage_columns, row_ids, count, fetch_state);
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
	if (!context.registered_state) {
		return false;
	}
	for (auto &state : context.registered_state->States()) {
		if (dynamic_cast<MutationConsumer *>(state.get()) != nullptr) {
			return true;
		}
	}
	return false;
}

void MutationRecorder::Record(ClientContext &context, const TableMutationEvent &event) {
	if (!context.registered_state) {
		return;
	}
	for (auto &state : context.registered_state->States()) {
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
	for (idx_t row = 0; row < inserted_rows.size(); row++) {
		AppendProjectedRow(event, inserted_rows, row, projected_columns, false);
	}
	Record(context, event);
}

void MutationRecorder::RecordDelete(ClientContext &context, TableCatalogEntry &table, Vector &row_ids, idx_t count,
                                    const vector<PhysicalIndex> &projected_columns) {
	if (!IsActive(context) || projected_columns.empty() || count == 0) {
		return;
	}
	DataChunk fetch_chunk;
	row_ids.Flatten(count);
	FetchOldRows(context, table, row_ids, count, projected_columns, fetch_chunk);
	auto event = MakeBaseEvent(table, TableMutationKind::DELETE);
	for (idx_t row = 0; row < fetch_chunk.size(); row++) {
		AppendProjectedRow(event, fetch_chunk, row, projected_columns, true);
	}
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
		FetchOldRows(context, table, row_ids, count, old_value_columns, fetched_old);
		old_chunk = &fetched_old;
	}

	for (idx_t row = 0; row < count; row++) {
		TableMutationRow mutation_row;
		mutation_row.values.reserve(updated_columns.size() + (old_chunk ? old_value_columns.size() : 0));
		if (old_chunk) {
			for (idx_t col_idx = 0; col_idx < old_value_columns.size(); col_idx++) {
				ProjectedColumnValue projected {old_value_columns[col_idx], old_chunk->GetValue(col_idx, row)};
				mutation_row.values.push_back(std::move(projected));
			}
		}
		for (idx_t col_idx = 0; col_idx < updated_columns.size(); col_idx++) {
			ProjectedColumnValue projected {updated_columns[col_idx], new_values.GetValue(col_idx, row)};
			mutation_row.values.push_back(std::move(projected));
		}
		event.rows.push_back(std::move(mutation_row));
	}
	Record(context, event);
}

} // namespace duckdb
