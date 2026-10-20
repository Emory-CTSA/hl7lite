// Columnar record batch (struct of arrays), driven by the generated column table.
//
// Layout per column (all contiguous, owned by the batch):
//   fixed scalar : data = rows * width bytes (a null row holds zero bytes; the value is never read)
//   string/bytes : offsets = rows+1 int64, data = one byte arena
//   list<T>      : offsets = rows+1 int64 into children[0] (the item column)
//   extras       : offsets = rows+1 int64 into children[0..6] (the Extra fields, flattened)
//   nullable     : validity = LSB-first bitmap, bit set = value present. Missing values are never sentinels.
// Appending a value touches only the column's own vectors: no per-field allocation, no virtual dispatch.
// Errors (type mismatch, null in a non-nullable column, invalid UTF-8, a column skipped in a row) throw
// std::logic_error / std::out_of_range with a column index, never input text.
#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>
#include <vector>

#include "records.hpp"

namespace hl7core {

using schema::ColumnDesc;

constexpr std::size_t fixed_width(hl7c_type t) {
  switch (t) {
    case HL7C_T_BOOL: case HL7C_T_INT8: return 1;
    case HL7C_T_INT16: return 2;
    case HL7C_T_INT32: case HL7C_T_FLOAT32: return 4;
    case HL7C_T_INT64: case HL7C_T_FLOAT64: case HL7C_T_TIMESTAMP_NS: return 8;
    default: return 0;  // string, bytes, list, extras
  }
}
constexpr bool is_varlen(hl7c_type t) { return t == HL7C_T_STRING || t == HL7C_T_BYTES; }

struct Column {
  ColumnDesc desc{};
  std::int64_t length = 0;            // values appended (rows for a top-level column, items for a child)
  std::vector<std::uint8_t> validity; // empty unless desc.nullable
  std::vector<std::uint8_t> data;
  std::vector<std::int64_t> offsets;
  std::vector<Column> children;
};

// Capacity hints; callers derive them from their input. Zero means no reservation.
struct ReserveHint {
  std::int64_t rows = 0;       // expected rows
  std::int64_t avg_bytes = 0;  // average bytes per string/bytes value
  std::int64_t avg_items = 0;  // average items per list
};

// Decode one UTF-8 code point at p (< end). Returns the byte count (1..4), or 0 if malformed
// (truncated, overlong, surrogate, or above U+10FFFF).
inline int utf8_decode(const std::uint8_t* p, const std::uint8_t* end, std::uint32_t& cp) {
  const std::uint32_t b0 = *p;
  if (b0 < 0x80) { cp = b0; return 1; }
  int n; std::uint32_t min;
  if ((b0 & 0xE0) == 0xC0) { n = 2; cp = b0 & 0x1F; min = 0x80; }
  else if ((b0 & 0xF0) == 0xE0) { n = 3; cp = b0 & 0x0F; min = 0x800; }
  else if ((b0 & 0xF8) == 0xF0) { n = 4; cp = b0 & 0x07; min = 0x10000; }
  else return 0;
  if (end - p < n) return 0;
  for (int i = 1; i < n; ++i) {
    if ((p[i] & 0xC0) != 0x80) return 0;
    cp = (cp << 6) | (p[i] & 0x3F);
  }
  if (cp < min || cp > 0x10FFFF || (cp >= 0xD800 && cp <= 0xDFFF)) return 0;
  return n;
}
bool valid_utf8(std::string_view s);

// frugal: DES-013
// frugal: REQ-022
// frugal: REQ-024
class RecordBatch {
 public:
  // Batch over an arbitrary column table; the table (and its names) must outlive the batch.
  explicit RecordBatch(std::span<const ColumnDesc> cols, ReserveHint hint = {});
  // Batch for a generated kind (hl7c_kind value).
  explicit RecordBatch(int kind, ReserveHint hint = {});

  int kind() const { return kind_; }  // -1 for a custom table
  std::int64_t rows() const { return rows_; }
  std::size_t column_count() const { return cols_.size(); }
  const Column& column(std::size_t i) const { return cols_[i]; }

  // One value per column per row, in any column order, then end_row().
  void append_null(std::size_t c);                        // nullable columns only
  void append_int(std::size_t c, std::int64_t v);         // bool, int8..int64, timestamp_ns (range checked)
  void append_f64(std::size_t c, double v);               // float32 (narrowed), float64
  void append_bytes(std::size_t c, std::string_view v);   // string (UTF-8 validated), bytes
  // Lists and extras: push items, then end_list(c) closes the row's value (an empty list is end_list alone).
  void list_push_int(std::size_t c, std::int64_t v);
  void list_push_f64(std::size_t c, double v);
  void list_push_bytes(std::size_t c, std::string_view v);
  void list_push_extra(std::size_t c, std::string_view segment, std::int32_t set_id, std::int32_t field,
                       std::int32_t repetition, std::int32_t component, std::int32_t subcomponent,
                       std::string_view raw);
  void end_list(std::size_t c);
  void end_row();  // every column must have received exactly one value

 private:
  std::vector<Column> cols_;
  std::int64_t rows_ = 0;
  int kind_ = -1;
};

}  // namespace hl7core
