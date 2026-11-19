// The double engine F64: see engine.hpp for the Engine interface.
#pragma once

#include "hl7core/parse/dispatch/engines/engine.hpp"

namespace hl7core {

// double: wraps the existing double engine (decode_numbers_f64); reached only through the router (D4).
class F64 {
 public:
  using value_type = double;
  static constexpr EngineId kId = EngineId::f64;
  static constexpr EngineCaps kCaps{"f64", ValueKind::f64, sizeof(double), false, false, detail::kF64Tier};  // frugal: ISS-210
  F64() = default;
  explicit F64(const EngineContext&) {}
  ValueCount decode(std::string_view field, const Separators& seps, double* out, std::size_t cap) const {
    NumberCounts c;
    decode_numbers_f64(field, seps, out, cap, c);
    return ValueCount{c};
  }
  EngineResult<double> reference(std::string_view token) const {
    EngineResult<double> r;
    if (parse_double(token, r.value)) r.verdict = Verdict::ok;
    return r;
  }
};

}  // namespace hl7core
