// frugal: ISS-207 (R8: run-time reader only; SHA-256 is sha256.hpp, the CSV compiler and pin loader are in tools/codegen/profile)
// Coding tables: immutable, versioned, content-pinned lookup files (REQ-038). Dependency-free.
//
// A table is authored as a sorted CSV (see compile_coding_csv), compiled once into a `.h7ct` file and then only ever
// read: a new release is a new file, never an edit. The file is built for memory-mapped reads: a fixed header, a
// row index of u32 offsets and a string arena, rows sorted by their key columns, so lookup() is a binary search with
// no allocation. The header carries the format version, the table's own release number and the SHA-256 of everything
// after the header; a Profile pins a table by {id, version, sha256, file} and the pin loader (tools/codegen/profile/coding_compile.hpp) rejects any difference.
// An institution changes or extends a table only through an overlay table that CodingSet consults first; the base
// file is never opened for writing. docs/PROFILES.md specifies the file layout and the pin workflow.
//
// Errors are values (REQ-036): codes and row numbers, never cell text.
#pragma once

#include <cstddef>
#include <cstdint>
#include <initializer_list>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "hl7core/io/mapped_file.hpp"

namespace hl7core {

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
  // Same checks over a caller-owned buffer holding the whole file (no copy); the buffer must outlive the table.
  CodingErr load(const std::uint8_t* data, std::size_t size, const CodingExpect& expect = {});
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
  const unsigned char* body() const { return data_ + kCodingHeaderSize; }

  MappedFile file_;                    // only when opened by path
  const unsigned char* data_ = nullptr;  // the file bytes: file_'s mapping or the caller's buffer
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

// Run-time reader over a byte buffer: the whole of a `.h7ct` file already in memory (a mapping, an embedded resource).
// The buffer must outlive `out`. The authoring side (CSV compiler, profile pin loader) is tools/codegen/profile/coding_compile.hpp.
// frugal: REQ-038
inline CodingErr load_coding(const std::uint8_t* data, std::size_t size, CodingTable& out, const CodingExpect& expect = {}) {
  return out.load(data, size, expect);
}

}  // namespace hl7core
