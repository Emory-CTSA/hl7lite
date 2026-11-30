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

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <optional>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include "hl7core/generated/hl7/engine_ids.hpp"
#include "hl7core/parse/parsers/kernels/simd.hpp"  // SimdTier
#include "hl7core/generated/records/records.hpp"

namespace hl7core {

using schema::ColumnDesc;

constexpr std::size_t fixed_width(hl7c_type t) {
  switch (t) {
    case HL7C_T_BOOL: case HL7C_T_INT8: case HL7C_T_UINT8: return 1;
    case HL7C_T_INT16: case HL7C_T_UINT16: return 2;
    case HL7C_T_INT32: case HL7C_T_UINT32: case HL7C_T_FLOAT32: return 4;
    case HL7C_T_INT64: case HL7C_T_FLOAT64: case HL7C_T_TIMESTAMP_NS: return 8;
    default: return 0;  // string, bytes, list, extras
  }
}
constexpr bool is_varlen(hl7c_type t) { return t == HL7C_T_STRING || t == HL7C_T_BYTES; }

// TargetColumns (the stored form of a plan target, DES-043, REQ-062) and the target table kTargets come from
// tools/codegen/data/engine_ids.yaml (generated/engine_ids.hpp, ISS-227). n == 0: no column (none, date32, b64, unknown names).
// frugal: REQ-062, ISS-227
constexpr TargetColumns target_columns(std::string_view t) {
  for (const TargetDef& d : kTargets)
    if (t == d.name) return d.columns;
  return TargetColumns{};
}

// frugal: ISS-236  std::allocator whose value construction (resize(n), emplace_back()) default-initializes: a trivial element is
// left unwritten, so resize() does not zero bytes the caller overwrites at once. A resize or insert that must zero passes the
// value explicitly (resize(n, 0)); every other construction forwards as std::allocator does.
template <class T>
struct DefaultInitAllocator : std::allocator<T> {
  using value_type = T;
  template <class U>
  struct rebind { using other = DefaultInitAllocator<U>; };
  DefaultInitAllocator() noexcept = default;
  template <class U>
  DefaultInitAllocator(const DefaultInitAllocator<U>&) noexcept {}
  template <class U, class... Args>
  void construct(U* p, Args&&... a) {
    if constexpr (sizeof...(Args) == 0) ::new (static_cast<void*>(p)) U;
    else ::new (static_cast<void*>(p)) U(std::forward<Args>(a)...);
  }
};
template <class T>
using BufVec = std::vector<T, DefaultInitAllocator<T>>;  // frugal: ISS-236  a Column buffer

struct Column {
  ColumnDesc desc{};
  std::int64_t length = 0;            // values appended (rows for a top-level column, items for a child)
  BufVec<std::uint8_t> validity;      // empty unless desc.nullable
  BufVec<std::uint8_t> data;          // resize() leaves new bytes unwritten (DefaultInitAllocator): write or zero them
  BufVec<std::int64_t> offsets;
  std::vector<Column> children;
};

// frugal: ISS-161  one column of a run of n rows (RecordBatch::run_open .. run_close): buffers pre-sized once, values written
// at row k in [0, n) through raw pointers with no capacity, type or range check (debug builds assert them). A row never
// written stays null: validity bit 0, zero bytes in a fixed-width slot, an empty string (its offset is filled by the next
// write or run_close). Rows are written in increasing order, at most one value each. String data is sized to the bytes
// given at open and grows only when a value does not fit (never, when they are an upper bound).
struct RunCol {
  Column* col = nullptr;
  std::uint8_t* valid = nullptr;  // validity bytes; null: not nullable
  std::uint8_t* data = nullptr;   // fixed width: the slot of row 0; string/bytes: the data buffer
  std::int64_t* off = nullptr;    // string/bytes: the end offset of row 0, 1, ...
  std::size_t index = 0;          // the column's index (error messages)
  std::size_t base = 0;           // the column's length at open: the validity bit of row 0
  std::size_t rows = 0;           // n
  std::size_t pos = 0, cap = 0;   // string/bytes: data bytes used / sized
  std::size_t start = 0;          // string/bytes: data bytes at open
  std::size_t next = 0;           // string/bytes: first row whose offset is unwritten
  std::size_t count = 0;          // values written
  std::size_t last = static_cast<std::size_t>(-1);  // last row written (debug order check)
  bool nullable = false;          // col->desc.nullable
  bool utf8 = false;              // a string column (UTF-8 text)

  template <class T>
  void put(std::size_t k, T v) {
    assert(fixed_width(col->desc.type) == sizeof(T) && !is_varlen(col->desc.type));
    std::memcpy(data + k * sizeof(T), &v, sizeof(T));
    mark(k);
  }
  void put_bytes(std::size_t k, std::string_view v) {
    assert(is_varlen(col->desc.type) && k >= next);
    for (; next < k; ++next) off[next] = static_cast<std::int64_t>(pos);
    if (v.size() > cap - pos) grow(v.size());
    if (!v.empty()) std::memcpy(data + pos, v.data(), v.size());
    pos += v.size();
    off[k] = static_cast<std::int64_t>(pos);
    next = k + 1;
    mark(k);
  }
  // frugal: ISS-273  v in rows [k, k + n) (n >= 1)
  void put_bytes_n(std::size_t k, std::size_t n, std::string_view v) {
    assert(is_varlen(col->desc.type) && k >= next && n);
    for (; next < k; ++next) off[next] = static_cast<std::int64_t>(pos);
    if (v.size() * n > cap - pos) grow(v.size() * n);
    for (std::size_t j = 0; j < n; ++j) {
      if (!v.empty()) std::memcpy(data + pos, v.data(), v.size());
      pos += v.size();
      off[k + j] = static_cast<std::int64_t>(pos);
      mark(k + j);
    }
    next = k + n;
  }
  // frugal: ISS-274  fixed width, nullable, same type: row `src` of run column s (this one, or another) in rows [k, k + n) of this
  // one (a null source: nothing). Rows are not written twice: with s == *this, row src itself is skipped.
  void copy_fixed(const RunCol& s, std::size_t src, std::size_t k, std::size_t n) {
    assert(!is_varlen(col->desc.type) && valid && s.valid && s.col->desc.type == col->desc.type);
    const std::size_t i = s.base + src;
    if (!((s.valid[i >> 3] >> (i & 7)) & 1u)) return;
    const std::size_t w = fixed_width(col->desc.type);
    for (std::size_t j = k; j < k + n; ++j) {
      if (&s == this && j == src) continue;
      std::memcpy(data + j * w, s.data + src * w, w);
      mark(j);
    }
  }

 private:
  void mark(std::size_t k) {
    assert(k < rows && (last == static_cast<std::size_t>(-1) || k > last));
    last = k;
    if (valid) {
      const std::size_t i = base + k;
      valid[i >> 3] = static_cast<std::uint8_t>(valid[i >> 3] | (1u << (i & 7)));
    }
    ++count;
  }
  void grow(std::size_t need);  // data sized for need more bytes (doubling the run's bytes)
};

// frugal: ISS-438  an extras column open for entries (RecordBatch::extras_open .. close): the 7 child buffers sized up front (to their
// capacity), each entry written with plain stores through raw pointers, one room check per entry (grow() when short). Between open and
// close the children's buffers are larger than their contents and their lengths are stale until sync(): nothing else may append to the
// column, and end_list(c) needs a sync() first. close() trims the buffers back to the entries written (exact buffers again).
struct ExtrasRun {
  Column* col = nullptr;            // null: not open
  std::size_t index = 0;            // the column's index (error messages)
  std::size_t base = 0;             // the children's length at open
  std::size_t n = 0, ncap = 0;      // entries written / room since open
  Column* ch = nullptr;            // col->children.data()
  std::uint8_t* d[5]{};             // set_id, field, repetition, component, subcomponent: int32 slot of entry 0
  std::int64_t* off[2]{};           // segment / raw: the end offset slot of entry 0
  std::uint8_t* bytes[2]{};         // segment / raw data
  std::size_t pos[2]{}, cap[2]{};   // segment / raw: data bytes used / sized

  void push(std::string_view seg, std::int32_t set_id, std::int32_t field, std::int32_t rep, std::int32_t comp, std::int32_t sub,
            std::string_view raw) {
    if (n == ncap || seg.size() > cap[0] - pos[0] || raw.size() > cap[1] - pos[1]) [[unlikely]] grow(seg.size(), raw.size());
    const std::int32_t v[5] = {set_id, field, rep, comp, sub};
    for (int k = 0; k < 5; ++k) std::memcpy(d[k] + n * 4, &v[k], 4);
    put(0, seg);
    put(1, raw);
    ++n;
  }
  void sync() noexcept {   // the children's lengths: base + n
    for (int k = 0; k < 7; ++k) ch[k].length = static_cast<std::int64_t>(base + n);
  }
  void close() noexcept;   // sync, trim the buffers, not open
  void grow(std::size_t seg, std::size_t raw);   // room for one more entry of these sizes (doubling)

 private:
  void put(int k, std::string_view v) {
    if (!v.empty()) std::memcpy(bytes[k] + pos[k], v.data(), v.size());
    pos[k] += v.size();
    off[k][n] = static_cast<std::int64_t>(pos[k]);
  }
};
[[noreturn]] void extras_bad_utf8(std::size_t c);   // frugal: ISS-438  the error list_push_extra throws for an invalid segment name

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
// Whole-string check with utf8_decode's exact rules. ASCII runs are skipped a vector block at a time (AVX2 32 bytes, else
// SSE2 16, per the build's HL7CORE_HAVE_* paths); every non-ASCII byte goes through utf8_decode, so all paths agree.
// frugal: ISS-151
bool valid_utf8(std::string_view s);
namespace detail {
using Scan = SimdTier;  // as in message.hpp
// valid_utf8 on one path (a path the build lacks runs scalar); the scalar path is the reference.
bool valid_utf8_as(Scan k, std::string_view s);
}  // namespace detail

class BatchPool;  // frugal: ISS-237  core/parse/records/batch_pool.hpp

// frugal: DES-013
// frugal: REQ-022
// frugal: REQ-024
class RecordBatch {
 public:
  // Batch over an arbitrary column table; the table (and its names) must outlive the batch.
  explicit RecordBatch(std::span<const ColumnDesc> cols, ReserveHint hint = {});
  // Batch for a generated record (hl7c_record value).
  explicit RecordBatch(int kind, ReserveHint hint = {});
  // frugal: ISS-237  a batch from a builder's take() is linked to the builder's pool: when it is destroyed (or assigned over) its
  // columns go back there for a later take() to reuse. A move carries the link; a copy is a plain, unlinked batch.
  // frugal: ISS-300  the run-column list goes with the token
  RecordBatch(const RecordBatch& o)
      : cols_(o.cols_), rows_(o.rows_), kind_(o.kind_), run_token_(o.run_token_), run_cols_(o.run_cols_), written_(o.written_) {}
  RecordBatch(RecordBatch&& o) noexcept
      : cols_(std::move(o.cols_)), rows_(o.rows_), kind_(o.kind_), run_token_(o.run_token_), run_cols_(std::move(o.run_cols_)),
        home_(std::move(o.home_)), slot_(o.slot_),
        oversized_(o.oversized_), written_(o.written_) {}
  RecordBatch& operator=(const RecordBatch& o) {
    if (this != &o) *this = RecordBatch(o);
    return *this;
  }
  RecordBatch& operator=(RecordBatch&& o) noexcept;
  ~RecordBatch() {
    if (home_) release();
  }

  // frugal: ISS-397  the builder marks a batch far over its slot's typical size: its columns are freed, not kept as the pool's spare
  void mark_oversized() noexcept { oversized_ = true; }
  int kind() const { return kind_; }  // -1 for a custom table
  std::int64_t rows() const { return rows_; }
  std::size_t column_count() const { return cols_.size(); }
  const Column& column(std::size_t i) const { return cols_[i]; }

  // One value per column per row, in any column order, then end_row().
  void append_null(std::size_t c);                        // nullable columns only
  void append_int(std::size_t c, std::int64_t v);         // bool, int8..int64, uint8/uint16, timestamp_ns (range checked)
  void append_f64(std::size_t c, double v);               // float64 only; a float32 column throws (a narrowing is a bug, REQ-054)
  void append_bytes(std::size_t c, std::string_view v);   // string (UTF-8 validated), bytes
  // append_bytes without the UTF-8 check (ISS-151), for text already known valid: a delimiter-bounded slice of a message
  // that passed valid_utf8 with ASCII separators, or site text (the JSON reader rejects invalid UTF-8 at load).
  // Never for transformed text (recipe outputs: a regex capture can split a sequence). Debug builds assert validity.
  // frugal: ISS-151
  void append_bytes_trusted(std::size_t c, std::string_view v);
  // Typed appenders (REQ-054, REQ-062): the value goes straight into the column bytes; the column type must match exactly.
  // frugal: REQ-054
  void append_i16(std::size_t c, std::int16_t v);
  void append_u16(std::size_t c, std::uint16_t v);
  void append_i32(std::size_t c, std::int32_t v);
  void append_u32(std::size_t c, std::uint32_t v);   // frugal: ISS-212
  void append_f32(std::size_t c, float v);
  void append_u8(std::size_t c, std::uint8_t v);
  void append_i64(std::size_t c, std::int64_t v);
  // dec: c int64 mantissa, c+1 int8 scale (value = mantissa * 10^-scale).
  void append_dec(std::size_t c, std::int64_t mantissa, std::int8_t scale);
  // Composite targets write the consecutive columns of target_columns(): c, c+1, c+2. All column types are checked before anything
  // is written. A null value is append_null on each of the columns.
  void append_dt(std::size_t c, std::int64_t utc_ns, std::uint8_t precision, std::int16_t zone_min);   // zone: +-1440
  void append_tod(std::size_t c, std::int64_t ns_since_midnight, std::uint8_t precision, std::int16_t zone_min);
  // index 0 absent, 1 not in table (raw is stored in c+1; otherwise c+1 gets null, or "" when it is not nullable), 2.. a table entry.
  // Column c is uint8 or uint16 and the index must fit.
  void append_code(std::size_t c, std::uint32_t index, std::string_view raw = {});
  void append_tri(std::size_t c, std::uint8_t v);          // 0 false, 1 true, 2 unknown
  // SN (ISS-232): c uint8 CmpOp (SN.1, 0 none); c+1 float32 SN.2; c+2 uint8 SnSep (SN.3, 1..5); c+3 float32 SN.4. nullopt: null
  // (nullable columns). Codes and texts: kCmpOpText / kSnSepText (engine_ids.yaml code_tables).
  void append_cmp(std::size_t c, std::uint8_t op, std::optional<float> n1, std::optional<std::uint8_t> sep, std::optional<float> n2);
  // Lists and extras: push items, then end_list(c) closes the row's value (an empty list is end_list alone).
  void list_push_int(std::size_t c, std::int64_t v);
  void list_push_f64(std::size_t c, double v);   // list<float64> only
  void list_push_f32(std::size_t c, float v);
  // Bulk list<float32> items (ISS-152): list_grow_f32 appends n zeroed items to the row's open list and returns them for the
  // caller to fill (valid until the next append to column c); list_trim_f32 drops the last k items (an unused or abandoned tail).
  // frugal: ISS-152
  float* list_grow_f32(std::size_t c, std::size_t n);
  void list_trim_f32(std::size_t c, std::size_t k);
  void list_push_i32(std::size_t c, std::int32_t v);
  void list_push_bytes(std::size_t c, std::string_view v);
  void list_push_extra(std::size_t c, std::string_view segment, std::int32_t set_id, std::int32_t field,
                       std::int32_t repetition, std::int32_t component, std::int32_t subcomponent,
                       std::string_view raw);
  // list_push_extra without the segment's UTF-8 check, for a name already known valid (as append_bytes_trusted).
  // frugal: ISS-236
  void list_push_extra_trusted(std::size_t c, std::string_view segment, std::int32_t set_id, std::int32_t field,
                               std::int32_t repetition, std::int32_t component, std::int32_t subcomponent,
                               std::string_view raw);
  // frugal: ISS-438  extras column c open for ExtrasRun::push (std::out_of_range / std::logic_error as list_push_extra on a bad c)
  ExtrasRun extras_open(std::size_t c);
  void end_list(std::size_t c);
  void end_row();  // every column must have received exactly one value

  // Bulk appends (ISS-153): n copies of one value into column c, for columns constant over a run of n rows (the OBR header
  // columns of a bed kind). Same type rules as the single appenders; n = 0 writes nothing. The rows of the run are closed by
  // end_rows(n), not end_row().
  // frugal: ISS-153
  void append_null_repeat(std::size_t c, std::size_t n);                         // nullable columns only
  void append_int_repeat(std::size_t c, std::int64_t v, std::size_t n);          // as append_int
  void append_bytes_repeat(std::size_t c, std::string_view v, std::size_t n);    // as append_bytes (validated once)
  void append_bytes_repeat_trusted(std::size_t c, std::string_view v, std::size_t n);  // as append_bytes_trusted
  // frugal: ISS-230  n more copies of the column's last value (any column but extras: a null, a typed value, a string, a whole
  // list). For a value already decoded once (a message or parent scoped cell repeated down the rows of its scope). Throws
  // std::logic_error on an empty or extras column.
  void append_last_repeat(std::size_t c, std::size_t n);
  // frugal: ISS-234  n copies of the last value of column src (a null or a fixed-width value) into column dst of the same type
  // (StoreBinding::Item::empty_from). Throws std::logic_error on a type mismatch, a variable-width/list column or an empty src.
  void append_copy_last(std::size_t dst, std::size_t src, std::size_t n);
  // Closes n rows: every column must have exactly n values more than rows(). Throws std::logic_error otherwise.
  void end_rows(std::size_t n);
  // The invariant of end_rows(n) without closing: every column not marked in skip (skip[i] != 0; skip may be shorter than
  // the column count) has exactly rows() + n values. Throws std::logic_error naming the first bad column.
  void check_rows(std::size_t n, std::span<const std::uint8_t> skip = {}) const;
  // frugal: ISS-161  run writes (RunCol): run_open pre-sizes column c (not a list/extras column) for n more rows, its string
  // data for `bytes` bytes; run_close fills the unwritten string offsets, trims the string data to what was written and adds n
  // to the column's length (std::logic_error when a non-nullable column missed a row). end_rows(n) then closes the rows.
  // Nothing else may append to column c between the two.
  RunCol run_open(std::size_t c, std::size_t n, std::size_t bytes = 0);
  void run_close(RunCol& r);
  // frugal: ISS-270  cuts every column back to rows() values (length, validity, data, offsets, list children): drops the cells
  // of rows a failed store left open. Only shrinks, so it does not allocate.
  void discard_open_rows() noexcept;
  // frugal: ISS-154  reserves every buffer of this batch to the size the same buffer has in o (a batch of the same column
  // table, e.g. the one a builder's take() just handed out), so the next batch of a stream does not regrow; no values change.
  void reserve_like(const RecordBatch& o) {
    for (std::size_t i = 0; i < cols_.size() && i < o.cols_.size(); ++i) reserve_like(cols_[i], o.cols_[i]);
  }
  // frugal: ISS-273  open text runs across store calls (ParsePlanExtractor, kNoExtras store_rows). A writer that owns some string columns
  // opens a run per column with open_run (rows written at k from the column's length at open, RunCol::put_bytes / put_bytes_n, a
  // null writes nothing), sets its nonzero token, and before each end_rows(n) advances every run column with close_rows.
  // frugal: ISS-300  open_run and grow_run size a run to the rows asked for, not to the buffers' capacity: validity, fixed-width slots
  // and offsets hold exactly base + rows rows (only the newly exposed validity bytes and slots are zeroed; a reused batch's high-water
  // capacity is neither walked nor zeroed); string data is sized to its capacity (unwritten bytes, not zeroed). The writer asks for
  // the rows of the call in hand and grows (at least doubling) when a later call needs more; run_capacity tells whether a call fits
  // without allocating. The batch lists its run columns (each open_run adds one entry while no token is set): trim_runs cuts back
  // only those, so a trim costs O(run columns), not O(columns). Between calls the batch is closed (length == rows() for all columns)
  // but a run column's buffers may hold more than its length: readers use logical lengths (offsets[length], length + 1 offsets,
  // (length + 7) / 8 validity bytes), and any other writer must trim_runs() first (no appender may touch a run column while the
  // token is set; debug builds assert exact buffers in the appenders). discard_runs (a failed call: every column, an open row's
  // appended cells too) and trim_runs cut back to exact buffers (shrinks only) and clear the token and the list.
  std::uint64_t run_token() const { return run_token_; }
  void set_run_token(std::uint64_t t) { run_token_ = t; }
  // frugal: ISS-404  the epoch of this batch's open runs: 0 (none) in a new, copied or moved batch and after every trim, discard and
  // assignment; stamp_epoch() gives a process-unique nonzero one when a writer opens runs. A writer compares (batch address, epoch)
  // to the pair it stamped: a batch whose columns were replaced or cut back (even one with the same address and row count) reopens.
  std::uint64_t epoch() const { return epoch_; }
  std::uint64_t stamp_epoch() noexcept;   // batch_pool.cpp
  // frugal: ISS-300  r (re)written in place: room for `rows` rows in column c of a closed batch (its buffers exact, or runs of the
  // same writer still open: then a larger existing size is kept)
  void open_run(RunCol& r, std::size_t c, std::size_t rows);
  std::size_t open_runs(std::span<RunCol> rc, std::size_t rows);   // open_run(rc[i], rc[i].index, rows) for each: -> the least room
  RunCol open_run(std::size_t c, std::size_t rows) {
    RunCol r;
    open_run(r, c, rows);
    return r;
  }
  void grow_run(RunCol& r, std::size_t rows);     // exactly `rows` rows from r.base, if more (validity, slots, offsets; data grows in put_bytes)
  // frugal: ISS-300  column c's buffers have capacity for `rows` more rows (offsets / fixed data, and validity): open_run(c, rows)
  // does not allocate
  bool run_fits(std::size_t c, std::size_t rows) const {
    const Column& col = cols_[c];
    const std::size_t end = static_cast<std::size_t>(col.length) + rows;
    if (col.desc.nullable && col.validity.capacity() < (end + 7) / 8) return false;
    return is_varlen(col.desc.type) ? col.offsets.capacity() >= end + 1 : col.data.capacity() >= end * fixed_width(col.desc.type);
  }
  static void close_rows(RunCol& r, std::size_t n) {
    if (r.off) {   // frugal: ISS-274  a fixed-width run column has no offsets
      const std::size_t end = static_cast<std::size_t>(r.col->length) - r.base + n;
      for (; r.next < end; ++r.next) r.off[r.next] = static_cast<std::int64_t>(r.pos);
    }
    r.col->length += static_cast<std::int64_t>(n);
  }
  void trim_runs() noexcept {   // exact buffers again (a closed batch: no row open)
    if (run_token_) trim_run_cols(), run_token_ = 0, epoch_ = 0;   // frugal: ISS-404
  }
  // discard_open_rows for a writer that may have runs open (a failed call): the open rows cut back, the token cleared
  void discard_runs() noexcept { discard_open_rows(), run_cols_.clear(), run_token_ = 0, epoch_ = 0; }   // frugal: ISS-404
  // frugal: ISS-465  cuts the batch back to its first n rows (n at most rows(); a failed message's closed rows), then as discard_runs.
  // Only shrinks, so it does not allocate.
  void truncate_rows(std::int64_t n) noexcept {
    if (n < rows_) rows_ = n;
    discard_runs();
  }

 private:
  friend class BatchPool;
  RecordBatch(std::vector<Column>&& cols, int kind) noexcept : cols_(std::move(cols)), kind_(kind) {}  // a pool spare, reset
  void release() noexcept;   // columns back to home_ (batch_pool.cpp)
  void trim_run_cols() noexcept;   // frugal: ISS-300  the listed run columns cut back to rows(), the list cleared
  void open_check(std::size_t c) const;   // frugal: ISS-300  open_run's debug checks
  // frugal: ISS-568  column c for a writer: marks the batch written (one plain store; see written_)
  Column& wcol(std::size_t c) {
    written_ = true;
    return cols_.at(c);
  }
  static void reserve_like(Column& c, const Column& o) {
    c.validity.reserve(o.validity.size());
    c.data.reserve(o.data.size());
    c.offsets.reserve(o.offsets.size());
    for (std::size_t i = 0; i < c.children.size() && i < o.children.size(); ++i) reserve_like(c.children[i], o.children[i]);
  }
  std::vector<Column> cols_;
  std::int64_t rows_ = 0;
  int kind_ = -1;
  std::uint64_t run_token_ = 0;   // frugal: ISS-273  0: exact buffers
  std::vector<std::uint32_t> run_cols_;   // frugal: ISS-300  the columns open_run opened since the last trim / discard
  std::uint64_t epoch_ = 0;   // frugal: ISS-404  see epoch(); no constructor lists it
  std::shared_ptr<BatchPool> home_;   // frugal: ISS-237  the pool the columns go back to (null: freed)
  std::uint32_t slot_ = 0;
  bool oversized_ = false;
  // frugal: ISS-568  set by every member that puts a value into a column (the appenders, list pushes, run and extras opens), never
  // cleared: a batch from the pool starts false. release() lets give() skip the scrub walk only for a batch never written (a 0-row
  // batch whose cells were appended without end_row and then dropped is scrubbed like any other).
  bool written_ = false;
};

}  // namespace hl7core
