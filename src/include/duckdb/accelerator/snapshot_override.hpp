#pragma once

#include "duckdb/common/common.hpp"

namespace duckdb {

class ClientContext;

// Snapshot reads for the accelerator's SQL fallback: while an override is set for
// `context`, every DuckDB transaction it starts gets `start_time` instead of a new
// start timestamp, so it sees exactly the snapshot of the transaction that started
// at that time. That transaction must still be active (it keeps those row versions
// alive). Transaction ids stay fresh.
void SetTransactionStartOverride(ClientContext &context, transaction_t start_time);
void ClearTransactionStartOverride(ClientContext &context);

} // namespace duckdb
