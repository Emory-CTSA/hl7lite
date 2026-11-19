// The scaled decimal engine Dec: see engine.hpp for the Engine interface.
#pragma once

#include "hl7core/parse/dispatch/engines/engine.hpp"

namespace hl7core {

// dec: exact scaled decimal, DecValue{int64 mantissa, int8 scale} (parsers/decoders/dec.hpp has the layout and rules). More than 18 significant digits is too_wide:
// stored as the nearest representable value, counted in `parsed` and `too_wide` (the f32 rule); exponent forms and junk are `bad`.
// frugal: ISS-078
// frugal: REQ-061
class Dec {
 public:
  using value_type = DecValue;
  static constexpr EngineId kId = EngineId::dec;
  static constexpr EngineCaps kCaps{"dec", ValueKind::dec, sizeof(DecValue), false, true, SimdTier::scalar};
  Dec() = default;
  explicit Dec(const EngineContext&) {}
  ValueCount decode(std::string_view field, const Separators& seps, DecValue* out, std::size_t cap) const {
    ValueCount c;
    detail::for_each_token_at(field, seps, [&](std::string_view t, std::size_t at) {
      const DecParse p = dec_parse(t);
      if (p.status == NumStatus::bad) {
        if (c.bad == 0) c.first_bad_pos = at;
        ++c.bad;
        return;
      }
      if (c.parsed < cap) out[c.parsed] = p.value;
      ++c.parsed;
      c.too_wide += p.status == NumStatus::too_wide;
    });
    return c;
  }
  EngineResult<DecValue> reference(std::string_view token) const {
    EngineResult<DecValue> r;
    const DecParse p = dec_parse_reference(token);
    if (p.status == NumStatus::bad) return r;
    r.value = p.value;
    r.verdict = p.status == NumStatus::too_wide ? Verdict::too_wide : Verdict::ok;
    return r;
  }
};

}  // namespace hl7core
