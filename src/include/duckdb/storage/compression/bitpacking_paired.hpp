//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/compression/bitpacking_paired.hpp
//
// Query-specific prototype: decode two INT32 Bitpacking streams (DATE physical
// type) and emit (lhs < rhs) without materializing date Vectors.
// Does not change the on-disk format.
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"

namespace duckdb {

class ColumnSegment;
struct ColumnScanState;

//! Decode `scan_count` values from two Bitpacking INT32 segment scan states and
//! write `out_less[i] = (lhs[i] < rhs[i])`.
//!
//! Preconditions (caller must ensure):
//! - both segments use CompressionType::COMPRESSION_BITPACKING
//! - both scan states are initialized for PhysicalType::INT32 (DATE)
//! - scan advances match a normal ScanPartial of the same count
//!
//! Returns false if either stream cannot be handled (should not happen for
//! valid bitpacking INT32 segments); on false, scan states may be partially
//! advanced — callers must only invoke this when fallback is still possible
//! *before* any advance, or must support all bitpacking modes (this function does).
bool BitpackingPairedCompareLessINT32(ColumnSegment &lhs_segment, ColumnScanState &lhs_state,
                                      ColumnSegment &rhs_segment, ColumnScanState &rhs_state, idx_t scan_count,
                                      bool *out_less);

} // namespace duckdb
