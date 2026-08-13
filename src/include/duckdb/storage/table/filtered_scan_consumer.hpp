//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/table/filtered_scan_consumer.hpp
//
// Synchronous filtered scan-consumer seam: after MVCC visibility and table
// filters are applied, invoke a callback with the qualifying selection instead
// of materializing a DataChunk.
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/types/selection_vector.hpp"
#include "duckdb/common/enums/scan_options.hpp"

#include <functional>

namespace duckdb {

class CollectionScanState;
class RowGroup;
struct TransactionData;

enum class FilteredScanConsumerResult : uint8_t {
	//! Continue scanning subsequent vectors / row groups
	CONTINUE,
	//! Stop the scan early (e.g. client interrupt)
	STOP
};

//! Invoked once per non-empty post-filter vector.
//!
//! Contract:
//! - `sel` / `count` are the rows that survived MVCC + all table filters for this vector.
//! - Filter columns have already been scanned/advanced via ColumnData::Filter.
//! - Non-filter columns have NOT been advanced; the consumer MUST Select or Skip
//!   every non-filter projected column before returning.
//! - Do not retain Vector / string_t / segment pointers past the callback return.
using FilteredScanConsumer = std::function<FilteredScanConsumerResult(
    TransactionData transaction, CollectionScanState &state, RowGroup &row_group, SelectionVector &sel, idx_t count)>;

} // namespace duckdb
