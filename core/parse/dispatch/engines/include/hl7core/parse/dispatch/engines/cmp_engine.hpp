// The SN comparator engine Cmp (the comparator table is cmp.hpp): see engine.hpp for the Engine interface.
#pragma once

#include "hl7core/parse/dispatch/engines/cmp.hpp"
#include "hl7core/parse/dispatch/engines/engine.hpp"

namespace hl7core {

// cmp: the SN comparator (SN.1) -> u8 CmpOp (1 < , 2 <=, 3 =, 4 >=, 5 >, 6 <>; cmp.hpp). Tokens are split on seps.rep / seps.comp like the other
// engines (the plan `sn_cmp` hands it SN.1 alone; the numbers SN.2/SN.4 go to f32, SN.3 to the sn_sep target). Empty tokens are
// skipped (no comparator = CmpOp::none, the column default); a token that is not one of the six texts is `bad`.
// frugal: ISS-081
class Cmp {
 public:
  using value_type = std::uint8_t;
  static constexpr EngineId kId = EngineId::cmp;
  static constexpr EngineCaps kCaps{"cmp", ValueKind::cmp_op, sizeof(std::uint8_t), false, true, SimdTier::scalar};
  Cmp() = default;
  explicit Cmp(const EngineContext&) {}
  ValueCount decode(std::string_view field, const Separators& seps, std::uint8_t* out, std::size_t cap) const {
    ValueCount c;
    const std::size_t n = field.size();
    std::size_t i = 0;
    while (i < n) {
      if (field[i] == seps.rep || field[i] == seps.comp) {
        ++i;
        continue;
      }
      std::size_t e = i + 1;
      while (e < n && field[e] != seps.rep && field[e] != seps.comp) ++e;
      const int op = cmp_op(field.substr(i, e - i));
      if (op < 0) {
        if (c.bad == 0) c.first_bad_pos = i;
        ++c.bad;
      } else {
        if (c.parsed < cap) out[c.parsed] = static_cast<std::uint8_t>(op);
        ++c.parsed;
      }
      i = e;
    }
    return c;
  }
  EngineResult<std::uint8_t> reference(std::string_view token) const {
    EngineResult<std::uint8_t> r;
    const int op = cmp_op_reference(token);
    if (op >= 0) {
      r.value = static_cast<std::uint8_t>(op);
      r.verdict = Verdict::ok;
    }
    return r;
  }
};

}  // namespace hl7core
