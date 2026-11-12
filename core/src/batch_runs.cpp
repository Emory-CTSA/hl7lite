// frugal: ISS-273  RecordBatch's text-run lifecycle (open_run, grow_run). A file of its own: in batch.cpp these vector resizes
// changed GCC's inlining of the shared appenders (append_bytes_trusted and others), which must stay as they are.
#include <algorithm>
#include <cassert>
#include <cstddef>

#include "hl7core/batch.hpp"

namespace hl7core {
namespace {
// the rows from base that r's validity and offsets hold
std::size_t run_room(const RunCol& r) {
  std::size_t n = r.col->offsets.size() - 1 - r.base;
  if (r.nullable) n = std::min(n, r.col->validity.size() * 8 - r.base);
  return n;
}
}  // namespace

// frugal: ISS-273  validity, offsets and data resized to their capacity (new validity bytes 0; the rest written by the run)
RunCol RecordBatch::open_run(std::size_t c) {
  Column& col = cols_[c];
  assert(is_varlen(col.desc.type) && col.length == rows_ && col.offsets.size() == static_cast<std::size_t>(rows_) + 1 &&
         col.data.size() == static_cast<std::size_t>(col.offsets.back()));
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
  col.offsets.reserve(r.base + rows + 1);
  col.offsets.resize(col.offsets.capacity());
  r.off = col.offsets.data() + r.base + 1;
  r.rows = run_room(r);
}

}  // namespace hl7core
