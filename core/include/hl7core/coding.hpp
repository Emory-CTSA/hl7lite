// Coding tables: immutable, versioned, content-pinned lookup files (REQ-038). Dependency-free.
//
// A table is authored as a sorted CSV (see compile_coding_csv), compiled once into a `.h7ct` file and then only ever
// read: a new release is a new file, never an edit. The file is built for memory-mapped reads: a fixed header, a
// row index of u32 offsets and a string arena, rows sorted by their key columns, so lookup() is a binary search with
// no allocation. The header carries the format version, the table's own release number and the SHA-256 of everything
// after the header; a Profile pins a table by {id, version, sha256, file} and load_coding() rejects any difference.
// An institution changes or extends a table only through an overlay table that CodingSet consults first; the base
// file is never opened for writing. docs/PROFILES.md specifies the file layout and the pin workflow.
//
// Errors are values (REQ-036): codes and row numbers, never cell text.
#pragma once

#include <cstddef>
#include <cstdint>
#include <initializer_list>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "hl7core/corpus.hpp"
#include "hl7core/profile.hpp"

namespace hl7core {

// ---- SHA-256 (FIPS 180-4) ------------------------------------------------------------------------------------------

class Sha256 {
 public:
  Sha256();
  void update(const void* data, std::size_t n);
  void final(std::uint8_t out[32]);  // the object is spent afterwards
 private:
  void block(const std::uint8_t* p);
  std::uint32_t h_[8];
  std::uint8_t buf_[64];
  std::uint64_t total_ = 0;
  std::size_t fill_ = 0;
};
std::string sha256_hex(std::string_view data);  // 64 lowercase hex characters

// ---- compiled file ---------------------------------------------------------------------------------------------------

inline constexpr std::uint32_t kCodingFormat = 1;       // `.h7ct` format_version this build reads and writes
inline constexpr std::size_t kCodingHeaderSize = 128;

enum class CodingErr : std::uint8_t {
  ok,
  missing,             // the file cannot be opened or mapped
  bad_magic,           // not a .h7ct file
  bad_format_version,  // a format_version this build does not read
  corrupt,             // header fields inconsistent with the file size
  hash_mismatch,       // body hash differs from the header, or from the expected pin
  version_mismatch,    // table release differs from the expected pin
};
const char* coding_err_name(CodingErr e);  // fixed ASCII

// What a profile pin demands of a table. Empty sha256 / check_version false: not checked.
struct CodingExpect {
  std::string_view sha256;  // 64 lowercase hex
  bool check_version = false;
  std::uint32_t version = 0;
};

class CodingTable;

// One row: views into the mapping, valid while the table is open. No allocation.
class CodingRow {
 public:
  std::size_t size() const;                      // column count
  std::string_view operator[](std::size_t col) const;  // empty for a column beyond size()
  std::size_t index() const { return row_; }
 private:
  friend class CodingTable;
  CodingRow(const CodingTable* t, std::size_t r) : t_(t), row_(r) {}
  const CodingTable* t_;
  std::size_t row_;
};

// frugal: REQ-038
class CodingTable {
 public:
  CodingTable() = default;
  CodingTable(CodingTable&&) = default;
  CodingTable& operator=(CodingTable&&) = default;

  // Maps the file and checks magic, format version and the layout against the file size. With an expectation it also
  // checks the release number and recomputes the body hash (the whole body is read once). The table is open only on ok.
  CodingErr open(const char* path, const CodingExpect& expect = {});
  CodingErr verify() const;  // recompute the body hash against the header (ok / hash_mismatch)
  bool is_open() const { return open_; }

  std::size_t size() const { return nrows_; }  // rows
  std::uint32_t version() const { return version_; }
  std::size_t columns() const { return ncols_; }
  std::size_t key_columns() const { return nkeys_; }
  std::string_view column_name(std::size_t i) const;
  std::string body_sha256() const;  // header hash as 64 lowercase hex

  // Row whose first key_columns() cells equal `key`, by binary search; nullopt when absent or the key count is wrong.
  // Allocates nothing.
  std::optional<CodingRow> lookup(std::initializer_list<std::string_view> key) const { return lookup_n(key.begin(), key.size()); }
  std::optional<CodingRow> lookup_n(const std::string_view* key, std::size_t n) const;
  CodingRow row(std::size_t i) const { return CodingRow(this, i); }  // i < size()

 private:
  friend class CodingRow;
  std::string_view cell(std::size_t r, std::size_t c) const;
  const unsigned char* body() const { return reinterpret_cast<const unsigned char*>(file_.view().data()) + kCodingHeaderSize; }

  MappedFile file_;
  bool open_ = false;
  std::uint32_t version_ = 0;
  std::uint32_t ncols_ = 0, nkeys_ = 0;
  std::uint64_t nrows_ = 0;
  std::uint64_t body_size_ = 0, names_off_ = 0, index_off_ = 0, arena_off_ = 0, arena_size_ = 0;  // within the body
};

// A base table plus overlays, consulted newest overlay first. Overlays add rows and override base rows by key; nothing
// removes one, and no table is modified. Every table in a set must have the same columns and key columns.
// frugal: REQ-038
class CodingSet {
 public:
  bool set_base(CodingTable&& t);       // false if t is not open or a base exists
  bool add_overlay(CodingTable&& t);    // false without a base, or when the columns differ from the base
  bool empty() const { return tables_.empty(); }
  std::size_t layers() const { return tables_.size(); }  // base + overlays
  const CodingTable& base() const { return tables_.front(); }
  std::optional<CodingRow> lookup(std::initializer_list<std::string_view> key) const { return lookup_n(key.begin(), key.size()); }
  std::optional<CodingRow> lookup_n(const std::string_view* key, std::size_t n) const;

 private:
  std::vector<CodingTable> tables_;  // [0] base, then overlays oldest to newest
};

// ---- compile from CSV ------------------------------------------------------------------------------------------------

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

// Opens every `coding` entry of the profile that names a `file` (a pin without one is a placeholder and is skipped),
// resolving the file against the first directory in `dirs` that has it (absolute paths as they are). Fails with
// coding_missing, coding_version_mismatch or coding_hash_mismatch and the path "/coding/<index>". The `version` of a pin
// is the decimal release number of the table. Never throws.
// frugal: REQ-038
ProfileError load_coding(const Profile& profile, std::span<const std::string> dirs, LoadedCoding& out);

}  // namespace hl7core
