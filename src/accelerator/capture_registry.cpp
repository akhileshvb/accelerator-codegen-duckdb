#include "duckdb/accelerator/capture_registry.hpp"

#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"

namespace duckdb {

DatabaseCaptureRegistry &DatabaseCaptureRegistry::Get(ClientContext &context) {
	return DatabaseInstance::GetDatabase(context).GetCaptureRegistry();
}

void DatabaseCaptureRegistry::Add(shared_ptr<ClientContextState> state) {
	lock_guard<mutex> guard(lock);
	states.push_back(std::move(state));
	count = states.size();
}

void DatabaseCaptureRegistry::Remove(const ClientContextState *state) {
	lock_guard<mutex> guard(lock);
	for (idx_t i = 0; i < states.size(); i++) {
		if (states[i].get() == state) {
			states.erase(states.begin() + NumericCast<int64_t>(i));
			break;
		}
	}
	count = states.size();
}

vector<shared_ptr<ClientContextState>> DatabaseCaptureRegistry::States(ClientContext &context) {
	auto result = context.registered_state->States();
	if (Empty()) {
		return result;
	}
	lock_guard<mutex> guard(lock);
	auto own_count = result.size();
	for (auto &state : states) {
		bool present = false;
		for (idx_t i = 0; i < own_count && !present; i++) {
			present = result[i].get() == state.get();
		}
		if (!present) {
			result.push_back(state);
		}
	}
	return result;
}

} // namespace duckdb
