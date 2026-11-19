// The time-of-day engine Tod: see engine.hpp for the Engine interface.
#pragma once

#include "hl7core/parse/dispatch/engines/engine.hpp"

namespace hl7core {

// tod: HL7 TM -> int64 nanoseconds since midnight (wall clock as written, see time.hpp parse_tod). decode() stores the nanoseconds; the companions
// (digits given, zone offset) and the TodCount tallies come from decode_tods / decode_full. The offset repair tolerance is the profile's
// (EngineContext::time), 0 without one. reference() is parse_tod_reference, the scalar oracle of the SWAR parse_tod that decode() uses.
// frugal: ISS-079
class Tod {
 public:
  using value_type = std::int64_t;
  static constexpr EngineId kId = EngineId::tod;
  static constexpr EngineCaps kCaps{"tod", ValueKind::tod_ns, sizeof(std::int64_t), false, true, SimdTier::scalar};
  Tod() = default;
  explicit Tod(const EngineContext& c) : snap_(c.time ? c.time->repair_snap_minutes() : 0) {}
  ValueCount decode(std::string_view field, const Separators& seps, std::int64_t* out, std::size_t cap) const {
    TimeBrief t;
    decode_tods_brief(snap_, field, seps, TodOut{out, nullptr, nullptr}, cap, t);
    ValueCount c;
    c.parsed = t.parsed;
    c.bad = t.bad;
    c.first_bad_pos = t.first_bad_pos;
    c.err_class = static_cast<std::uint8_t>(t.first_err);
    return c;
  }
  // With companions and tallies; null columns are skipped. Returns the number stored.
  std::size_t decode_full(std::string_view field, const Separators& seps, const TodOut& out, std::size_t cap, TodCount& c) const {
    return decode_tods(snap_, field, seps, out, cap, c);
  }
  TodValue parse(std::string_view token) const { return parse_tod(token, snap_); }
  EngineResult<std::int64_t> reference(std::string_view token) const {
    EngineResult<std::int64_t> r;
    const TodValue v = parse_tod_reference(token, snap_);
    if (v.ok()) {
      r.value = v.ns;
      r.verdict = Verdict::ok;
    } else {
      r.err_class = static_cast<std::uint8_t>(v.err);
    }
    return r;
  }

 private:
  int snap_ = 0;
};

}  // namespace hl7core
