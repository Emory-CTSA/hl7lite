// Allocation-free helpers over a field's text: repetitions, components, subcomponents, escape decoding and numbers.
// Header-only, pure functions, no state; the callbacks receive views into the input.
// Umbrella over kernels/ (splitters, SWAR, lock primitives, shape counters) and engines/ (f64, ints, f32): ISS-087.
#pragma once

#include <cstddef>
#include <string_view>

#include "hl7core/report.hpp"
#include "hl7core/message.hpp"
#include "hl7core/kernels/simd.hpp"
#include "hl7core/kernels/split.hpp"
#include "hl7core/kernels/number_stats.hpp"
#include "hl7core/kernels/swar.hpp"
#include "hl7core/kernels/lock.hpp"
#include "hl7core/engines/f64.hpp"
#include "hl7core/engines/ints.hpp"
#include "hl7core/engines/f32.hpp"

namespace hl7core {

// frugal: ISS-222  the one counting type (report.hpp). too_wide / rounded: decode_floats only; `empty` is not set by the decoders.
using NumberCount = NumberCounts;
// N17: the alias stays for its outside users (bed_rows.cpp, runner, _bench, benches, tests) until 5f.

// ---- the number API names (ISS-074, ISS-198, DES-034): float32 is the default; the double engine is the f64 engine ----
// decode_numbers(float*) is the default bulk number decode. The double overload and for_each_number forward to the
// _f64 functions, the f64 engine the parse_plan selects for float64 fields (no dynamic float32-to-float64 fallback).
// A double* never converts to float*, and a float* never converts to double*, so overload resolution is exact by pointer type.
// frugal: DES-034
inline std::size_t decode_numbers(std::string_view obx5, const Separators& seps, float* out, std::size_t cap,
                                  NumberCount& c) {
  return decode_floats(obx5, seps, out, cap, c);
}

// frugal: DES-034
inline std::size_t decode_numbers(std::string_view obx5, const Separators& seps, double* out, std::size_t cap,
                                  NumberCount& c) {
  return decode_numbers_f64(obx5, seps, out, cap, c);
}

// frugal: DES-034
template <class F>
inline NumberCount for_each_number(std::string_view obx5, const Separators& seps, F&& f) {
  return for_each_number_f64(obx5, seps, static_cast<F&&>(f));
}

}  // namespace hl7core
