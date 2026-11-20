// frugal: ISS-207
// Coding table authoring (REQ-038): compile a sorted CSV into a `.h7ct` file and open a profile's pinned tables.
// Moved out of hl7core (R8): libhl7core keeps only SHA-256; the run-time reader (coding.hpp) lives beside the compiler.
#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "coding.hpp"
#include "hl7core/parse/sites/site.hpp"

namespace hl7core {

enum class CsvErr : std::uint8_t {
  ok,
  empty,          // no header row
  bad_header,     // empty or duplicate column name, no key column, or a key column after a non-key column
  bad_quote,      // malformed RFC 4180 quoting
  bad_row_width,  // a row with a different number of cells than the header
  unsorted,       // key smaller than the previous row's key
  duplicate_key,  // key equal to the previous row's key
  too_large,      // the arena would exceed 4 GiB
};
const char* csv_err_name(CsvErr e);

struct CsvError {
  CsvErr code = CsvErr::ok;
  std::size_t row = 0;  // 1-based record number in the file (the header is record 1); 0 when not row-specific
  bool ok() const { return code == CsvErr::ok; }
};

// Compiles a sorted CSV (UTF-8 bytes, RFC 4180 quoting, header row, key columns marked by a trailing `*` and leading)
// into the bytes of a `.h7ct` file with the given release number. Rows must be strictly sorted by the composite key,
// column by column, bytewise. Never throws on bad input.
// frugal: REQ-038
CsvError compile_coding_csv(std::string_view csv, std::uint32_t version, std::string& out);

// A profile's pinned coding tables, opened and verified. Entries with the same id chain: the first is the base and
// each later one is an overlay (overlay-only changes, REQ-038).
struct LoadedCoding {
  std::vector<std::string> ids;
  std::vector<CodingSet> sets;  // parallel to ids
  const CodingSet* find(std::string_view id) const {
    for (std::size_t i = 0; i < ids.size(); ++i)
      if (ids[i] == id) return &sets[i];
    return nullptr;
  }
};

// The pin loader's error: a tool code, not a SiteErr (the coding_* names left the site error list at ABI 8). code is static text:
// "ok", "coding_missing", "coding_hash_mismatch", "coding_version_mismatch" or "bad_value"; path "/coding/<index>".
// frugal: ISS-403
struct PinError {
  const char* code = "ok";
  std::string path;
  bool ok() const { return std::string_view(code) == "ok"; }
};

// Opens every `coding` entry of the profile that names a `file` (a pin without one is a placeholder and is skipped),
// resolving the file against the first directory in `dirs` that has it (absolute paths as they are). Fails with
// coding_missing, coding_version_mismatch or coding_hash_mismatch (bad_value: an overlay whose columns differ from its base)
// and the path "/coding/<index>". The `version` of a pin is the decimal release number of the table. Never throws.
// frugal: REQ-038
PinError load_pinned_coding(const Site& profile, std::span<const std::string> dirs, LoadedCoding& out);

}  // namespace hl7core
