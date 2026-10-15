#pragma once

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/main/client_context_state.hpp"

namespace duckdb {

//! Database-level registry of ClientContextStates that observe EVERY connection of the DatabaseInstance, including
//! connections opened before registration. A registered state receives the transaction callbacks
//! (TransactionBegin/PreCommit/Commit/Rollback), and, if it is a MutationConsumer / CommitObserver, mutation events
//! and commit ids. A state that is also in the writing connection's registered_state is called once.
//! Callbacks may run concurrently on several threads. Remove does not wait for in-flight callbacks.
class DatabaseCaptureRegistry {
public:
	DUCKDB_API static DatabaseCaptureRegistry &Get(ClientContext &context);

	DUCKDB_API void Add(shared_ptr<ClientContextState> state);
	DUCKDB_API void Remove(const ClientContextState *state);
	bool Empty() const {
		return count == 0;
	}
	//! The context's own states followed by the registered ones it does not already have
	DUCKDB_API vector<shared_ptr<ClientContextState>> States(ClientContext &context);

private:
	mutex lock;
	vector<shared_ptr<ClientContextState>> states;
	atomic<idx_t> count {0};
};

} // namespace duckdb
