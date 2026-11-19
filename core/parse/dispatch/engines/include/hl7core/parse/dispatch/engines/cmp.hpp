// SN (structured numeric) codes for the `cmp` engine (ISS-081). SN = comparator ^ number1 ^ separator/suffix ^ number2 (SN.1..SN.4), e.g.
// "<^5", ">=^2^-^3" (2 to 3 with a comparator), "^1^/^128" (a titer, 1:128), "^100^+" (100 or more). The routing plan `sn_cmp` slices an SN
// field into components: SN.1 -> the cmp engine (one comparator token -> CmpOp), SN.2/SN.4 -> f32, SN.3 -> SnSep (target sn_sep, ISS-232,
// owner decision 2026-11-08). That plan is the one SN path: the whole-field decode_sn was removed in step 5d once the SN fixtures passed
// through `sn_cmp` (ISS-215, owner decision 2026-11-07).
//
// CmpOp / SnSep and their texts (kCmpOpText, kSnSepText) are generated from tools/codegen/data/engine_ids.yaml `code_tables` (engine_ids.hpp) and
// named through the C ABI by hl7c_enum_name(HL7C_ENUM_SN_COMPARATOR / HL7C_ENUM_SN_SEPARATOR, code). Not HL7 numbered tables.
//
// Tokens are case-sensitive ASCII. Errors are values; no allocation, nothing throws.
#pragma once

#include <cstdint>
#include <string_view>

#include "hl7core/generated/hl7/engine_ids.hpp"

namespace hl7core {

// Comparator token -> CmpOp. The scalar oracle: compares against the six texts. -1: not a comparator. An empty token is `none`.
inline constexpr int cmp_op_reference(std::string_view t) {
  if (t.empty()) return static_cast<int>(CmpOp::none);
  for (std::size_t i = 1; i < kCmpOpCount; ++i)
    if (t == kCmpOpText[i]) return static_cast<int>(i);
  return -1;
}
// The same by switch on the length and bytes (no comparison loop).
inline constexpr int cmp_op(std::string_view t) {
  switch (t.size()) {
    case 0: return 0;
    case 1:
      switch (t[0]) {
        case '<': return 1;
        case '=': return 3;
        case '>': return 5;
        default: return -1;
      }
    case 2:
      if (t[1] == '=') return t[0] == '<' ? 2 : t[0] == '>' ? 4 : -1;
      return t[0] == '<' && t[1] == '>' ? 6 : -1;
    default: return -1;
  }
}

// frugal: ISS-232
// SN.3 separator/suffix token -> SnSep (1..5). 0: empty (none; the column stores null). -1: not one of the five texts (`bad`).
inline constexpr int sn_sep(std::string_view t) {
  if (t.empty()) return static_cast<int>(SnSep::none);
  if (t.size() != 1) return -1;
  switch (t[0]) {
    case '-': return static_cast<int>(SnSep::dash);
    case '+': return static_cast<int>(SnSep::plus);
    case '/': return static_cast<int>(SnSep::slash);
    case '.': return static_cast<int>(SnSep::dot);
    case ':': return static_cast<int>(SnSep::colon);
    default: return -1;
  }
}

// The switches agree with the generated tables: every text decodes to its own code.
constexpr bool sn_tables_agree() {
  for (std::size_t i = 0; i < kCmpOpCount; ++i)
    if (cmp_op(kCmpOpText[i]) != static_cast<int>(i) || cmp_op_reference(kCmpOpText[i]) != static_cast<int>(i)) return false;
  for (std::size_t i = 0; i < kSnSepCount; ++i)
    if (sn_sep(kSnSepText[i]) != static_cast<int>(i)) return false;
  return true;
}
static_assert(sn_tables_agree(), "cmp.hpp switches vs engine_ids.yaml code_tables");

}  // namespace hl7core
