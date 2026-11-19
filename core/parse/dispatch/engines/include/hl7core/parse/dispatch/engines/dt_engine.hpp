// The timestamp engine DtEngine / Dt: see engine.hpp for the Engine interface.
#pragma once

#include "hl7core/parse/dispatch/engines/engine.hpp"

namespace hl7core {

// dt: DTM / TS.1 / DT / short DTM via TimeParser, output int64 UTC time in units of Div nanoseconds (floor division; 1 = ns).
// Tokens are split on seps.rep / seps.comp like the number engines. reference() is TimeParser::parse_reference (the scalar
// oracle of the fast parse() that decode() uses).
template <std::int64_t Div = 1>
class DtEngine {
 public:
  using value_type = std::int64_t;
  static constexpr EngineId kId = EngineId::dt;
  static constexpr EngineCaps kCaps{"dt", ValueKind::epoch_ns, sizeof(std::int64_t), false, true, SimdTier::scalar};
  explicit DtEngine(const EngineContext& c) : tp_(c.time) {}
  explicit DtEngine(const TimeParser& tp) : tp_(&tp) {}
  ValueCount decode(std::string_view field, const Separators& seps, std::int64_t* out, std::size_t cap) const {
    TimeBrief t;
    const std::size_t stored = decode_times_brief(*tp_, field, seps, out, cap, t);
    if constexpr (Div != 1)
      for (std::size_t k = 0; k < stored; ++k) out[k] = scale(out[k]);
    ValueCount c;
    c.parsed = t.parsed;
    c.bad = t.bad;
    c.first_bad_pos = t.first_bad_pos;
    c.err_class = static_cast<std::uint8_t>(t.first_err);
    return c;
  }
  EngineResult<std::int64_t> reference(std::string_view token) const {
    EngineResult<std::int64_t> r;
    const TimeValue v = tp_->parse_reference(token);
    if (v.ok()) {
      r.value = scale(v.utc_ns);
      r.verdict = Verdict::ok;
    } else {
      r.err_class = static_cast<std::uint8_t>(v.err);
    }
    return r;
  }

 private:
  static std::int64_t scale(std::int64_t ns) {
    if constexpr (Div == 1) {
      return ns;
    } else {
      const std::int64_t q = ns / Div;
      return (ns % Div != 0 && ns < 0) ? q - 1 : q;
    }
  }
  const TimeParser* tp_;
};
using Dt = DtEngine<1>;

}  // namespace hl7core
