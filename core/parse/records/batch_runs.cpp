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
// frugal: ISS-274  a fixed-width column's data resized to its capacity, the new bytes zeroed
void fixed_to_capacity(Column& col) {
  const std::size_t old = col.data.size();
  col.data.resize(col.data.capacity());
  if (col.data.size() > old) std::memset(col.data.data() + old, 0, col.data.size() - old);
}
}  // namespace

// frugal: ISS-273  validity, offsets and data resized to their capacity (new validity bytes 0; the rest written by the run)
RunCol RecordBatch::open_run(std::size_t c) {
  Column& col = cols_[c];
  assert(col.length == rows_ && col.desc.type != HL7C_T_LIST && col.desc.type != HL7C_T_EXTRAS);
  // exact buffers, or (frugal: ISS-468) runs still open from the same writer, reopened as they are: the resizes below change nothing
  assert(run_token_ || (is_varlen(col.desc.type) ? col.offsets.size() == static_cast<std::size_t>(rows_) + 1 && col.data.size() == static_cast<std::size_t>(col.offsets.back())
                                                 : col.data.size() == static_cast<std::size_t>(rows_) * fixed_width(col.desc.type)));
  RunCol r;
  r.col = &col;
  r.index = c;
  r.base = static_cast<std::size_t>(col.length);
  r.nullable = col.desc.nullable;
  r.utf8 = col.desc.type == HL7C_T_STRING;
  if (col.desc.nullable) {
    col.validity.resize(col.validity.capacity(), 0);
    r.valid = col.validity.data();
  }
  if (!is_varlen(col.desc.type)) {   // frugal: ISS-274  slots to capacity, new bytes zeroed (an unwritten row is a null with a zero slot)
    fixed_to_capacity(col);
    r.data = col.data.data() + r.base * fixed_width(col.desc.type);
    r.rows = run_room(r);
    return r;
  }
  col.offsets.resize(col.offsets.capacity());
  r.off = col.offsets.data() + r.base + 1;
  r.pos = r.start = static_cast<std::size_t>(col.offsets[r.base]);
  col.data.resize(col.data.capacity());
  r.cap = col.data.size();
  r.data = col.data.data();
  r.rows = run_room(r);
  return r;
}

// frugal: ISS-273
void RecordBatch::grow_run(RunCol& r, std::size_t rows) {
  Column& col = *r.col;
  if (r.nullable) {
    col.validity.reserve((r.base + rows + 7) / 8);
    col.validity.resize(col.validity.capacity(), 0);
    r.valid = col.validity.data();
  }
  if (!is_varlen(col.desc.type)) {   // frugal: ISS-274
    col.data.reserve((r.base + rows) * fixed_width(col.desc.type));
    fixed_to_capacity(col);
    r.data = col.data.data() + r.base * fixed_width(col.desc.type);
    r.rows = run_room(r);
    return;
  }
  col.offsets.reserve(r.base + rows + 1);
  col.offsets.resize(col.offsets.capacity());
  r.off = col.offsets.data() + r.base + 1;
  r.rows = run_room(r);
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
  Column& col = cols_.at(c);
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
