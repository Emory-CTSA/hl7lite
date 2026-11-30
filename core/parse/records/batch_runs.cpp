// frugal: ISS-273  RecordBatch's text-run lifecycle (open_run, grow_run). A file of its own: in batch.cpp these vector resizes
// changed GCC's inlining of the shared appenders (append_bytes_trusted and others), which must stay as they are.
#include <algorithm>
#include <cassert>
#include <cstddef>
#include <cstring>
#include <limits>
#include <stdexcept>
#include <string>

#include "hl7core/parse/records/batch.hpp"

namespace hl7core {
namespace {
// the rows from base that r's validity and offsets hold
std::size_t run_room(const RunCol& r) {
  std::size_t n = is_varlen(r.col->desc.type) ? r.col->offsets.size() - 1 - r.base
                                              : r.col->data.size() / fixed_width(r.col->desc.type) - r.base;   // frugal: ISS-274
  if (r.nullable) n = std::min(n, r.col->validity.size() * 8 - r.base);
  return n;
}
// frugal: ISS-300  v grown to n bytes, the new ones zeroed (one byte, the common open of a few rows, without a memset call)
inline void zero_grow(BufVec<std::uint8_t>& v, std::size_t n) {
  const std::size_t have = v.size();
  if (have >= n) return;
  v.resize(n);
  if (n - have == 1) v[have] = 0;
  else std::memset(v.data() + have, 0, n - have);
}

// frugal: ISS-273  a run from the column's length: validity, slots and offsets sized; string data to its capacity
// frugal: ISS-300  sized to `rows` rows (this call's), in place: a reused batch's high-water buffers are not zeroed or walked
[[gnu::always_inline]] inline void open_col(Column& col, RunCol& r, std::size_t c, std::size_t rows) {
  const std::size_t base = static_cast<std::size_t>(col.length), end = base + rows;
  std::size_t room = std::numeric_limits<std::size_t>::max();   // the rows from base every buffer holds (at least rows)
  r.col = &col;
  r.index = c;
  r.base = base;
  r.next = r.count = 0;
  r.last = static_cast<std::size_t>(-1);
  r.nullable = col.desc.nullable;
  r.utf8 = col.desc.type == HL7C_T_STRING;
  r.valid = nullptr;
  if (r.nullable) {   // only the new validity bytes are zeroed
    zero_grow(col.validity, (end + 7) / 8);
    r.valid = col.validity.data();
    room = std::min(room, col.validity.size() * 8 - base);   // whole bytes: at least rows
  }
  if (is_varlen(col.desc.type)) {
    if (col.offsets.size() < end + 1) col.offsets.resize(end + 1);
    r.off = col.offsets.data() + base + 1;
    room = std::min(room, col.offsets.size() - 1 - base);
    r.pos = r.start = static_cast<std::size_t>(col.offsets[base]);
    col.data.resize(col.data.capacity());   // unwritten bytes (DefaultInitAllocator)
    r.cap = col.data.size();
    r.data = col.data.data();
  } else {   // frugal: ISS-274  an unwritten row is a null with a zero slot: only the new slots are zeroed
    const std::size_t w = fixed_width(col.desc.type), have = col.data.size();
    if (have <= end * w) {
      zero_grow(col.data, end * w);
      room = std::min(room, rows);
    } else {
      room = std::min(room, have / w - base);   // a kept run (ISS-468): no division on the sized path
    }
    r.off = nullptr;
    r.pos = r.cap = r.start = 0;
    r.data = col.data.data() + base * w;
  }
  r.rows = room;
}
}  // namespace

// frugal: ISS-300
void RecordBatch::open_check(std::size_t c) const {
  const Column& col = cols_[c];
  (void)col;
  assert(col.length == rows_ && col.desc.type != HL7C_T_LIST && col.desc.type != HL7C_T_EXTRAS);
  // exact buffers, or (frugal: ISS-468) runs still open from the same writer, reopened as they are (sizes only grow)
  assert(run_token_ || (is_varlen(col.desc.type) ? col.offsets.size() == static_cast<std::size_t>(rows_) + 1 && col.data.size() == static_cast<std::size_t>(col.offsets.back())
                                                 : col.data.size() == static_cast<std::size_t>(rows_) * fixed_width(col.desc.type)));
  // listed once: a reopen under a set token (ISS-468) reopens columns already listed
  assert(!run_token_ || std::find(run_cols_.begin(), run_cols_.end(), c) != run_cols_.end());
}

// frugal: ISS-273
// frugal: ISS-300  in place, sized to `rows` rows; listed as a run column unless the token is set (a reopen by the same writer)
void RecordBatch::open_run(RunCol& r, std::size_t c, std::size_t rows) {
  open_check(c);
  written_ = true;   // frugal: ISS-568
  if (!run_token_) {
    if (run_cols_.capacity() == 0) run_cols_.reserve(cols_.size());   // one allocation per batch at most
    run_cols_.push_back(static_cast<std::uint32_t>(c));
  }
  open_col(cols_[c], r, c, rows);
}

// frugal: ISS-300  open_run for each of rc (column rc[i].index), in one pass: -> the least room
std::size_t RecordBatch::open_runs(std::span<RunCol> rc, std::size_t rows) {
  const bool list = !run_token_;
  written_ = true;   // frugal: ISS-568
  if (list && run_cols_.capacity() == 0) run_cols_.reserve(cols_.size());
  std::size_t room = std::numeric_limits<std::size_t>::max();
  for (RunCol& r : rc) {
    const std::size_t c = r.index;
#ifndef NDEBUG
    open_check(c);
#endif
    if (list) run_cols_.push_back(static_cast<std::uint32_t>(c));
    open_col(cols_[c], r, c, rows);
    room = std::min(room, r.rows);
  }
  return room;
}

// frugal: ISS-273
// frugal: ISS-300  room for at least `rows` rows from r.base: the buffers' capacity when it holds them (no allocation; the new validity
// bytes and slots zeroed once, which the batch's later calls amortize), else exactly that (the caller doubles)
void RecordBatch::grow_run(RunCol& r, std::size_t rows) {
  Column& col = *r.col;
  std::size_t end = r.base + rows;
  {
    std::size_t cap = is_varlen(col.desc.type) ? col.offsets.capacity() - 1 : col.data.capacity() / fixed_width(col.desc.type);
    if (r.nullable) cap = std::min(cap, col.validity.capacity() * 8);
    end = std::max(end, cap);
  }
  if (r.nullable) {
    const std::size_t nb = (end + 7) / 8, have = col.validity.size();
    if (have < nb) {
      col.validity.resize(nb);
      std::memset(col.validity.data() + have, 0, nb - have);
    }
    r.valid = col.validity.data();
  }
  if (!is_varlen(col.desc.type)) {   // frugal: ISS-274  an unwritten row is a null with a zero slot
    const std::size_t w = fixed_width(col.desc.type), have = col.data.size();
    if (have < end * w) {
      col.data.resize(end * w);
      std::memset(col.data.data() + have, 0, end * w - have);
    }
    r.data = col.data.data() + r.base * w;
    r.rows = run_room(r);
    return;
  }
  if (col.offsets.size() < end + 1) col.offsets.resize(end + 1);
  r.off = col.offsets.data() + r.base + 1;
  r.rows = run_room(r);
}

// frugal: ISS-300  the listed run columns back to rows() values: validity, offsets and data shrink (a closed batch: length is rows())
void RecordBatch::trim_run_cols() noexcept {
  const auto n = static_cast<std::size_t>(rows_);
  for (const std::uint32_t c : run_cols_) {
    Column& col = cols_[c];
    assert(col.length == rows_);
    if (col.desc.nullable) {
      col.validity.resize((n + 7) / 8);
      if (n % 8) col.validity.back() = static_cast<std::uint8_t>(col.validity.back() & ((1u << (n % 8)) - 1));
    }
    if (is_varlen(col.desc.type)) {
      col.offsets.resize(n + 1);
      col.data.resize(static_cast<std::size_t>(col.offsets.back()));
    } else {
      col.data.resize(n * fixed_width(col.desc.type));
    }
  }
  run_cols_.clear();
}

// frugal: ISS-438  the extras writer (ExtrasRun) lives here too, for the same reason: batch.cpp's appender inlining stays as it is
[[noreturn]] void extras_bad_utf8(std::size_t c) { throw std::logic_error("invalid UTF-8 (column " + std::to_string(c) + ")"); }

namespace {
// frugal: ISS-438  r's buffers sized for ncap entries from r.base and b0 / b1 segment / raw data bytes; the pointers re-derived
void size_extras(ExtrasRun& r, std::size_t ncap, std::size_t b0, std::size_t b1) {
  Column* ch = r.ch;
  const std::size_t rows = r.base + ncap;
  for (int k = 0; k < 5; ++k) {
    ch[k + 1].data.resize(rows * 4);
    r.d[k] = ch[k + 1].data.data() + r.base * 4;
  }
  Column* v[2] = {&ch[0], &ch[6]};
  const std::size_t nb[2] = {b0, b1};
  for (int k = 0; k < 2; ++k) {
    v[k]->offsets.resize(rows + 1);
    r.off[k] = v[k]->offsets.data() + r.base + 1;
    v[k]->data.resize(nb[k]);
    r.bytes[k] = v[k]->data.data();
    r.cap[k] = nb[k];
  }
  r.ncap = ncap;
}
}  // namespace

// frugal: ISS-438  sized to the buffers' existing capacity (no allocation): the entries the int32 children and both offset vectors hold
ExtrasRun RecordBatch::extras_open(std::size_t c) {
  Column& col = wcol(c);   // frugal: ISS-568
  if (col.desc.type != HL7C_T_EXTRAS) throw std::logic_error("not an extras column (column " + std::to_string(c) + ")");
  assert(col.offsets.size() == static_cast<std::size_t>(col.length) + 1);
  ExtrasRun r;
  r.col = &col;
  r.index = c;
  r.ch = col.children.data();
  r.base = static_cast<std::size_t>(r.ch[0].length);
  for (int k = 1; k < 6; ++k) assert(r.ch[k].data.size() == r.base * 4);
  std::size_t room = std::numeric_limits<std::size_t>::max();
  for (int k = 1; k < 6; ++k) room = std::min(room, r.ch[k].data.capacity() / 4 - r.base);
  for (const int k : {0, 6}) {
    assert(r.ch[k].offsets.size() == r.base + 1 && r.ch[k].data.size() == static_cast<std::size_t>(r.ch[k].offsets.back()));
    room = std::min(room, r.ch[k].offsets.capacity() - (r.base + 1));
  }
  r.pos[0] = r.ch[0].data.size();
  r.pos[1] = r.ch[6].data.size();
  size_extras(r, room, r.ch[0].data.capacity(), r.ch[6].data.capacity());
  return r;
}

// frugal: ISS-438  at least doubling (amortized as push_back growth)
void ExtrasRun::grow(std::size_t seg, std::size_t raw) {
  const std::size_t nc = n < ncap ? ncap : std::max<std::size_t>(2 * ncap, 16);
  const std::size_t b0 = seg > cap[0] - pos[0] ? std::max<std::size_t>({2 * cap[0], pos[0] + seg, 64}) : cap[0];
  const std::size_t b1 = raw > cap[1] - pos[1] ? std::max<std::size_t>({2 * cap[1], pos[1] + raw, 256}) : cap[1];
  size_extras(*this, nc, b0, b1);
}

// frugal: ISS-438
void ExtrasRun::close() noexcept {
  if (!col) return;
  sync();
  const std::size_t rows = base + n;
  for (int k = 1; k < 6; ++k) ch[k].data.resize(rows * 4);
  ch[0].offsets.resize(rows + 1);
  ch[0].data.resize(pos[0]);
  ch[6].offsets.resize(rows + 1);
  ch[6].data.resize(pos[1]);
  col = nullptr;
}

}  // namespace hl7core
