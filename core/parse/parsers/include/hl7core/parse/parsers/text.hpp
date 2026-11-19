// Allocation-free helpers over a field's text: repetitions, components, subcomponents, escape decoding and numbers.
// Header-only, pure functions, no state; the callbacks receive views into the input.
// Umbrella over kernels/ (splitters, SWAR, lock primitives, shape counters) and engines/ (f64, ints, f32): ISS-087.
#pragma once

#include <cstddef>
#include <string_view>

#include "hl7core/parse/report.hpp"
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

}  // namespace hl7core
