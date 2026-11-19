// The integer engines I16 / I32 / U16 / U32 (IntEngine): see engine.hpp for the Engine interface.
#pragma once

#include "hl7core/parse/dispatch/engines/engine.hpp"

namespace hl7core {

namespace detail {

// [+-]digits{1,} that fits I (the decode_ints grammar); anything else is bad.
template <class I>
inline EngineResult<I> ref_int(std::string_view t) {
  EngineResult<I> r;
  std::size_t i = 0;
  bool neg = false;
  if (!t.empty() && (t[0] == '+' || t[0] == '-')) neg = t[0] == '-', i = 1;
  if (i == t.size()) return r;
  unsigned long long m = 0;
  bool over = false;
  for (; i < t.size(); ++i) {
    const unsigned d = static_cast<unsigned char>(t[i]) - static_cast<unsigned>('0');
    if (d > 9) return r;
    if (m < (1ull << 40)) m = m * 10 + d; else over = true;
  }
  const long long sv = neg ? -static_cast<long long>(m) : static_cast<long long>(m);
  if (over || sv < static_cast<long long>(std::numeric_limits<I>::min()) || sv > static_cast<long long>(std::numeric_limits<I>::max()))
    return r;
  r.value = static_cast<I>(sv);
  r.verdict = Verdict::ok;
  return r;
}

}  // namespace detail

// int16_t / uint16_t / int32_t / uint32_t: wraps decode_ints. Out-of-range integers are `bad` (the int engines keep their exact ranges).
template <class I, EngineId Id, ValueKind Kind>
class IntEngine {
 public:
  using value_type = I;
  static constexpr EngineId kId = Id;
  static constexpr EngineCaps kCaps{kEngineNames[static_cast<std::size_t>(Id)], Kind, sizeof(I), false, false, detail::kIntsTier};  // frugal: ISS-210
  IntEngine() = default;
  explicit IntEngine(const EngineContext&) {}
  ValueCount decode(std::string_view field, const Separators& seps, I* out, std::size_t cap) const {
    NumberCounts c;
    decode_ints<I>(field, seps, out, cap, c);
    return ValueCount{c};
  }
  EngineResult<I> reference(std::string_view token) const { return detail::ref_int<I>(token); }
};
using I16 = IntEngine<std::int16_t, EngineId::i16, ValueKind::i16>;
using I32 = IntEngine<std::int32_t, EngineId::i32, ValueKind::i32>;
using U16 = IntEngine<std::uint16_t, EngineId::u16, ValueKind::u16>;
// frugal: ISS-212  u32 (id 9) is back (owner 2026-11-08): the nm_u32 plan of the 5-9 digit integer NM overrides (target uint32).
using U32 = IntEngine<std::uint32_t, EngineId::u32, ValueKind::u32>;

}  // namespace hl7core
