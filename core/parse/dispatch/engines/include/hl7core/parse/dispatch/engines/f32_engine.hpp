// The float32 engine F32: see engine.hpp for the Engine interface.
#pragma once

#include "hl7core/parse/dispatch/engines/engine.hpp"

namespace hl7core {

namespace detail {

inline bool ref_is_dig(char c) { return c >= '0' && c <= '9'; }

// [+-](digits[.digits]|.digits)[e[+-]digits] converted by strtof; non-finite and range errors are bad (the decode_floats grammar).
// D2 rules (REQ-059), from the digit string (integer + fraction digits, leading zeros dropped, "0" = 1): exponent form = bad;
// integer beyond int32 = too_wide, magnitude > 2^24 = rounded; decimal > 8 significant digits = too_wide, mantissa > 2^24 = rounded.
// A too_wide token carries its nearest float in `value`.
// frugal: REQ-059
inline EngineResult<float> ref_f32(std::string_view t) {
  EngineResult<float> r;
  if (t.empty()) return r;
  std::size_t i = 0, nd = 0;
  std::string ds;
  bool neg = false, dot = false, ex = false;
  if (t[0] == '+' || t[0] == '-') neg = t[0] == '-', ++i;
  while (i < t.size() && ref_is_dig(t[i])) ds.push_back(t[i++]), ++nd;
  if (i < t.size() && t[i] == '.') {
    dot = true;
    ++i;
    while (i < t.size() && ref_is_dig(t[i])) ds.push_back(t[i++]), ++nd;
  }
  if (nd == 0) return r;
  if (i < t.size() && (t[i] == 'e' || t[i] == 'E')) {
    ex = true;
    ++i;
    if (i < t.size() && (t[i] == '+' || t[i] == '-')) ++i;
    std::size_t ne = 0;
    while (i < t.size() && ref_is_dig(t[i])) ++i, ++ne;
    if (!ne) return r;
  }
  if (i != t.size()) return r;
  const std::size_t z0 = ds.find_first_not_of('0');
  const std::string sg = z0 == std::string::npos ? std::string("0") : ds.substr(z0);  // significant digits
  const unsigned long long mag = sg.size() <= 18 ? std::stoull(sg) : ~0ull;
  if (ex) return r;  // exponent forms are bad
  bool round = false, wide = false;
  if (dot) {
    wide = sg.size() > 8;
    round = mag > (1ull << 24);
  } else {
    wide = mag > (neg ? 2147483648ull : 2147483647ull);
    round = mag > (1ull << 24);
  }
  const std::string z(t);
  errno = 0;
  const float f = std::strtof(z.c_str(), nullptr);
  if (errno == ERANGE && f == 0) return r;
  if (!std::isfinite(f) && !wide) return r;
  r.value = f;  // too_wide is stored as the nearest float (+-infinity beyond the float range)
  r.verdict = wide ? Verdict::too_wide : Verdict::ok;
  r.rounded = round && !wide;
  return r;
}

}  // namespace detail

// float32: wraps decode_floats with the D2 range rules (REQ-059). A too_wide token is stored as the nearest float (also in parsed, output
// aligned with the tokens); the caller decides what too_wide > 0 means.
// frugal: REQ-059
class F32 {
 public:
  using value_type = float;
  static constexpr EngineId kId = EngineId::f32;
  static constexpr EngineCaps kCaps{"f32", ValueKind::f32, sizeof(float), false, false, detail::kF32Tier};  // frugal: ISS-210
  F32() = default;
  explicit F32(const EngineContext&) {}
  ValueCount decode(std::string_view field, const Separators& seps, float* out, std::size_t cap) const {
    NumberCounts c;
    decode_floats(field, seps, out, cap, c);
    return ValueCount{c};
  }
  // frugal: ISS-236  decode() that also reports the bad token starts and the empty positions (decode_floats_marked); out of line, as
  // decode() is behind the engine table, so the decode loops stay out of the caller
  HL7CORE_NOINLINE ValueCount decode_marked(std::string_view field, const Separators& seps, float* out, std::size_t cap,
                                            std::vector<std::size_t>& bad_at, std::size_t& empty) const {
    NumberCounts c;
    decode_floats_marked(field, seps, out, cap, c, bad_at, empty);
    return ValueCount{c};
  }
  EngineResult<float> reference(std::string_view token) const { return detail::ref_f32(token); }
};

}  // namespace hl7core
