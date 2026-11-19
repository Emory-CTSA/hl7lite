// The int64 engine I64: see engine.hpp for the Engine interface.
#pragma once

#include "hl7core/parse/dispatch/engines/engine.hpp"

namespace hl7core {

// int64: decimal integer tokens [+-]digits that fit int64 (dec.hpp has the rules); anything else, including a value beyond the range, is `bad`.
// Tokens are split like the other engines; stream/bulk array sink only. reference() is i64_parse_reference, the oracle of the SWAR i64_parse.
// frugal: ISS-097
// frugal: REQ-061
class I64 {
 public:
  using value_type = std::int64_t;
  static constexpr EngineId kId = EngineId::i64;
  static constexpr EngineCaps kCaps{"i64", ValueKind::i64, sizeof(std::int64_t), false, true, SimdTier::scalar};
  I64() = default;
  explicit I64(const EngineContext&) {}
  ValueCount decode(std::string_view field, const Separators& seps, std::int64_t* out, std::size_t cap) const {
    ValueCount c;
    detail::for_each_token_at(field, seps, [&](std::string_view t, std::size_t at) {
      const I64Parse p = i64_parse(t);
      if (p.status != NumStatus::ok) {
        if (c.bad == 0) c.first_bad_pos = at;
        ++c.bad;
        return;
      }
      if (c.parsed < cap) out[c.parsed] = p.value;
      ++c.parsed;
    });
    return c;
  }
  EngineResult<std::int64_t> reference(std::string_view token) const {
    EngineResult<std::int64_t> r;
    const I64Parse p = i64_parse_reference(token);
    if (p.status == NumStatus::ok) r.value = p.value, r.verdict = Verdict::ok;
    return r;
  }
};

}  // namespace hl7core
