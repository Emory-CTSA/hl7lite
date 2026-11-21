// Allocation-free helpers over a field's text: repetitions, components, subcomponents, escape decoding and numbers.
// Header-only, pure functions, no state; the callbacks receive views into the input.
// Umbrella over kernels/ (splitters, SWAR, lock primitives, shape counters) and engines/ (f64, ints, f32): ISS-087.
#pragma once

#include <cstddef>
#include <string_view>

#include "hl7core/parse/parsers/report.hpp"
#include "hl7core/parse/parsers/message.hpp"
#include "hl7core/parse/parsers/kernels/simd.hpp"
#include "hl7core/parse/parsers/kernels/split.hpp"
#include "hl7core/parse/parsers/kernels/number_stats.hpp"
#include "hl7core/parse/parsers/kernels/swar.hpp"
#include "hl7core/parse/parsers/kernels/lock.hpp"
#include "hl7core/parse/parsers/decoders/f64.hpp"
#include "hl7core/parse/parsers/decoders/ints.hpp"
#include "hl7core/parse/parsers/decoders/f32.hpp"

namespace hl7core {

// frugal: ISS-222  NumberCounts (report.hpp) is the one counting type. too_wide / rounded: decode_floats only; `empty` is not set
// by the decoders.

// ---- the number API names (ISS-074, ISS-198, DES-034): float32 is the default; the double engine is the f64 engine ----
// decode_numbers(float*) is the default bulk number decode. The double engine is the f64 engine (decode_numbers_f64,
// for_each_number_f64) the parse_plan selects for float64 fields (no dynamic float32-to-float64 fallback); its forwarders
// decode_numbers(double*) and for_each_number were removed (ISS-344, owner Q9).
// frugal: DES-034
inline std::size_t decode_numbers(std::string_view obx5, const Separators& seps, float* out, std::size_t cap,
                                  NumberCounts& c) {
  return decode_floats(obx5, seps, out, cap, c);
}

// One part of segment `seg` by 1-based HL7 positions, raw text (no unescaping); 0 = whole at that level: field 0 = the whole
// segment (absent when rep, comp or sub is nonzero), rep 0 = the whole field (all repetitions), comp 0 = the whole repetition,
// sub 0 = the whole component. A 0 level is not split, so the next level splits the unsplit text. MSH-1 and MSH-2 are never
// split (rep, comp and sub <= 1: the field; > 1: absent). Absent (segment, field or part out of range): data() nullptr;
// present but empty: non-null data(). A segment without a repetition separator (Message::has_rep false) skips that split.
// frugal: REQ-077, ISS-432
inline std::string_view field_part(const Message& m, std::size_t seg, std::size_t field, std::size_t rep, std::size_t comp,
                                   std::size_t sub) {
  if (seg >= m.segment_count()) return {};
  if (field == 0) return (rep | comp | sub) ? std::string_view{} : m.segment(seg);
  std::string_view f = m.field(seg, field);
  if (f.data() == nullptr) return f;
  if (field <= 2 && m.is_segment(seg, segment_tag("MSH"))) return rep <= 1 && comp <= 1 && sub <= 1 ? f : std::string_view{};
  const Separators& s = m.separators();
  if (rep) {
    if (m.has_rep(seg))
      f = nth_split(f, s.rep, rep);
    else if (rep > 1)
      return {};
  }
  if (comp) f = nth_split(f, s.comp, comp);
  if (sub) f = nth_split(f, s.sub, sub);
  return f;
}

}  // namespace hl7core
