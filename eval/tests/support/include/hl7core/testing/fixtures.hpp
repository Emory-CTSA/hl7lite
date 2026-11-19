// Seeded, deterministic synthetic batches driven by the column table (REQ-035, REQ-022).
// Values cover nulls, empty lists, extras, non-ASCII UTF-8, NaN (several payloads), -0, infinities and
// integer boundaries (e.g. INT64_MIN as a real value in a non-null column). The same (table, seed, rows)
// always gives the same batch on every platform (own splitmix64 generator, no <random> distributions).
#pragma once

#include <cstdint>
#include <span>

#include "hl7core/parse/records/batch.hpp"

namespace hl7core {

// Default row count of a fixture batch; a test parameter, not a tuned value.
inline constexpr std::int64_t kFixtureRows = 64;

// frugal: REQ-035
// frugal: REQ-022
// frugal: ISS-182
RecordBatch fixture_batch(std::span<const ColumnDesc> cols, std::uint64_t seed, std::int64_t rows = kFixtureRows);
RecordBatch fixture_batch(int kind, std::uint64_t seed, std::int64_t rows = kFixtureRows);

}  // namespace hl7core
