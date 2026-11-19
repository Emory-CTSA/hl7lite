// frugal: ISS-207 (R8: test support, moved out of hl7core; lives in hl7core_testing, include path unchanged)
// Canonical JSON-lines text of a batch and its FNV-1a 64 digest (DES-012, REQ-035).
// One record per line; keys in schema order; missing values are `null`.
//   bool: true/false; integers and timestamps: decimal
//   floats: JSON string of 16 hex digits of the IEEE-754 double bits (float32 widened); NaN -> 7ff8000000000000
//   string: JSON string; any code point outside 0x20..0x7e is \uXXXX (lowercase hex, surrogate pairs above
//           the BMP); quote and backslash get a backslash prefix
//   bytes: JSON string of lowercase hex
//   list: JSON array; extras: array of objects {segment,set_id,field,repetition,component,subcomponent,raw}
#pragma once

#include <cstdint>
#include <string>
#include <string_view>

#include "hl7core/parse/records/batch.hpp"

namespace hl7core {

// frugal: DES-012
// frugal: REQ-035
void write_canonical(const RecordBatch& b, std::string& out);  // appends
std::uint64_t fnv1a64(std::string_view text);
std::string digest_hex(std::uint64_t d);  // 16 lowercase hex digits

}  // namespace hl7core
