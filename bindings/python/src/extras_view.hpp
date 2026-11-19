// Read-only view of an extras column's flattened entries, used by hl7core._bench (the benchmark
// wrappers, ISS-193; segment_field_table, ISS-241). No rule lives here: selection by segment and field only.
#pragma once

#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <string>
#include <string_view>

#include "hl7core/cabi/hl7core_c.h"

namespace hl7py {

inline void check_status(hl7c_status s, const char* what) {
  if (s.code)
    throw std::invalid_argument(std::string(what) + ": code " + std::to_string(s.code) + " position " + std::to_string(s.position));
}

// frugal: ISS-181
// Read-only view of the flattened entries of an extras column (children: 0 segment, 1 set_id, 2 field, 6 raw), optionally limited
// to the entries of one row. Selection and the number rule run here, in C++, over the batch's own buffers (no per-entry Python
// object): the bulk read-back of the generic ParsePlanExtractor's `store everything` output.
struct ExtrasView {
  const char* sdata = nullptr;
  const int64_t* soff = nullptr;
  const int32_t* sid = nullptr;
  const int32_t* fld = nullptr;
  const char* rdata = nullptr;
  const int64_t* roff = nullptr;
  int64_t lo = 0, hi = 0;

  ExtrasView(const hl7c_batch* b, int col, int64_t row, const char* what) {
    hl7c_column_desc d;
    check_status(hl7c_column_info(b, col, -1, &d), what);
    if (d.type != HL7C_T_EXTRAS) throw std::invalid_argument(std::string(what) + ": not an extras column");
    hl7c_span sd{}, so{}, si{}, sf{}, rd{}, ro{}, top{};
    check_status(hl7c_column_data(b, col, 0, &sd), what);
    check_status(hl7c_column_offsets(b, col, 0, &so), what);
    check_status(hl7c_column_data(b, col, 1, &si), what);
    check_status(hl7c_column_data(b, col, 2, &sf), what);
    check_status(hl7c_column_data(b, col, 6, &rd), what);
    check_status(hl7c_column_offsets(b, col, 6, &ro), what);
    if (si.ptr && (si.elem_size != 4 || sf.elem_size != 4)) throw std::invalid_argument(std::string(what) + ": unexpected extras layout");
    const int64_t n = (so.ptr && so.len > 0) ? so.len - 1 : 0;
    sdata = static_cast<const char*>(sd.ptr);
    soff = static_cast<const int64_t*>(so.ptr);
    sid = static_cast<const int32_t*>(si.ptr);
    fld = static_cast<const int32_t*>(sf.ptr);
    rdata = static_cast<const char*>(rd.ptr);
    roff = static_cast<const int64_t*>(ro.ptr);
    lo = 0;
    hi = n;
    if (row >= 0) {
      check_status(hl7c_column_offsets(b, col, -1, &top), what);
      if (!top.ptr || row + 2 > top.len) throw std::out_of_range(std::string(what) + ": row out of range");
      const auto* t = static_cast<const int64_t*>(top.ptr);
      lo = t[row];
      hi = t[row + 1];
    }
  }
  bool seg_is(int64_t i, const std::string& s) const {
    const int64_t a = soff[i], e = soff[i + 1];
    return static_cast<size_t>(e - a) == s.size() && (s.empty() || std::memcmp(sdata + a, s.data(), s.size()) == 0);
  }
  std::string_view raw(int64_t i) const {
    const int64_t a = roff[i], e = roff[i + 1];
    return {rdata ? rdata + a : "", static_cast<size_t>(e - a)};
  }
};

}  // namespace hl7py
