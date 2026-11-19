// frugal: ISS-273  RecordBatch's text-run lifecycle (open_run, grow_run). A file of its own: in batch.cpp these vector resizes
// changed GCC's inlining of the shared appenders (append_bytes_trusted and others), which must stay as they are.
#include <algorithm>
#include <cassert>
#include <cstddef>
#include <cstring>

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
  assert(is_varlen(col.desc.type) ? col.offsets.size() == static_cast<std::size_t>(rows_) + 1 && col.data.size() == static_cast<std::size_t>(col.offsets.back())
                                  : col.data.size() == static_cast<std::size_t>(rows_) * fixed_width(col.desc.type));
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

}  // namespace hl7core
