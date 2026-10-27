// SN (structured numeric) support for the `cmp` engine (ISS-081): the comparator enum, the whole-field SN decode with float32 numbers and the
// counters. SN = comparator ^ number1 ^ separator/suffix ^ number2 (SN.1..SN.4), e.g. "<^5", ">=^2^-^3" (2 to 3 with a comparator), "^1^/^128"
// (a titer, 1:128), "^100^+" (100 or more). The routing plan `sn_cmp` slices an SN field into components and gives SN.1 to the cmp engine
// (one comparator token -> CmpOp) and SN.2/SN.4 to the f32 engine; decode_sn() is the same composition done in one pass over a field for callers that
// hold the whole SN text, and it must agree with the plan (a test pins that).
//
// Numbers are float32 through the f32 token helper (detail::float_token): D2 rules, `too_wide` is stored as the nearest float and counted,
// `rounded` counted, exponent forms are bad. The comparator is case-sensitive ASCII. Errors are values; no allocation, nothing throws.
#pragma once

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string_view>

#include "hl7core/message.hpp"
#include "hl7core/text.hpp"

namespace hl7core {

// SN.1. none = no comparator given (the number alone, or a range).
enum class CmpOp : std::uint8_t { none = 0, lt, le, eq, ge, gt, ne };
inline constexpr const char* kCmpOpText[7] = {"", "<", "<=", "=", ">=", ">", "<>"};

// SN.3 separator/suffix: '-' range, '+' "or more", '/' ratio, '.' decimal-style, ':' ratio; anything else is `other` (kept as text elsewhere).
enum class SnSep : std::uint8_t { none = 0, dash, plus, slash, dot, colon, other };

// Why an SN repetition did not parse.
enum class SnErr : std::uint8_t {
  ok = 0,
  bad_comparator,  // SN.1 present and not one of < <= = >= > <>
  bad_number,      // SN.2 or SN.4 present and not a number
  no_number,       // SN.2 absent (a comparator or separator alone, or only SN.4)
  no_separator,    // SN.4 present without SN.3
  too_many,        // more than four components
};

inline constexpr std::uint8_t kSnHasNum1 = 1, kSnHasNum2 = 2, kSnTooWide1 = 4, kSnTooWide2 = 8;

struct SnValue {
  CmpOp op = CmpOp::none;
  SnSep sep = SnSep::none;
  std::uint8_t flags = 0;  // kSnHas*, kSnTooWide*
  float num1 = 0, num2 = 0;
  friend bool operator==(const SnValue& a, const SnValue& b) {
    return a.op == b.op && a.sep == b.sep && a.flags == b.flags && std::memcmp(&a.num1, &b.num1, sizeof(float)) == 0 &&
           std::memcmp(&a.num2, &b.num2, sizeof(float)) == 0;
  }
};

// Comparator token -> CmpOp. The scalar oracle: compares against the six texts. -1: not a comparator. An empty token is `none`.
inline int cmp_op_reference(std::string_view t) {
  if (t.empty()) return static_cast<int>(CmpOp::none);
  for (int i = 1; i < 7; ++i)
    if (t == kCmpOpText[i]) return i;
  return -1;
}
// The same by switch on the length and bytes (no comparison loop).
inline int cmp_op(std::string_view t) {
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

inline SnSep sn_sep(std::string_view t) {
  if (t.empty()) return SnSep::none;
  if (t.size() == 1) switch (t[0]) {
      case '-': return SnSep::dash;
      case '+': return SnSep::plus;
      case '/': return SnSep::slash;
      case '.': return SnSep::dot;
      case ':': return SnSep::colon;
      default: break;
    }
  return SnSep::other;
}

// Counters of one decode_sn call, in the style of TimeCount. Tallies count accepted repetitions only.
struct SnCount {
  std::size_t parsed = 0;          // repetitions that parsed (stored up to the capacity)
  std::size_t bad = 0;             // non-empty repetitions that did not
  std::size_t first_bad_pos = 0;   // byte offset in the field of the first bad repetition; meaningful when bad > 0
  SnErr first_err = SnErr::ok;
  std::size_t too_wide = 0;        // numbers outside the f32 rules (stored as the nearest float)
  std::size_t rounded = 0;         // numbers stored as the nearest float
  std::uint32_t err[6] = {};       // bad repetitions per SnErr (index = enumerator; [0] stays 0)
  std::uint32_t ops[7] = {};       // accepted repetitions per CmpOp
  std::uint32_t with_num2 = 0;     // accepted repetitions with a second number
  std::uint32_t other_sep = 0;     // accepted repetitions whose SN.3 is none of the five separators
  friend bool operator==(const SnCount&, const SnCount&) = default;
};

namespace detail {
// One repetition [s, s + n) of an SN field (components split on `comp`, no `rep` inside) -> `v`; SnErr::ok on success. `tw`/`rd` count the numbers.
// The oracle for the cmp engine's float part is float_token, the same helper decode_floats uses for general tokens. frugal: ISS-081
inline SnErr sn_parse(const char* s, std::size_t n, char comp, SnValue& v, std::size_t& tw, std::size_t& rd) {
  std::string_view c[4];
  std::size_t k = 0, b = 0;
  for (std::size_t i = 0; i <= n; ++i) {
    if (i == n || s[i] == comp) {
      if (k == 4) return SnErr::too_many;
      c[k++] = std::string_view(s + b, i - b);
      b = i + 1;
    }
  }
  while (k < 4) c[k++] = {};
  const int op = cmp_op(c[0]);
  if (op < 0) return SnErr::bad_comparator;
  v = SnValue{};
  v.op = static_cast<CmpOp>(op);
  v.sep = sn_sep(c[2]);
  float* const num[2] = {&v.num1, &v.num2};
  const std::string_view txt[2] = {c[1], c[3]};
  for (int j = 0; j < 2; ++j) {
    if (txt[j].empty()) continue;
    const unsigned st = float_token(txt[j].data(), txt[j].size(), *num[j]);
    if (st == fs_bad) return SnErr::bad_number;
    v.flags |= static_cast<std::uint8_t>(kSnHasNum1 << j);
    if (st == fs_too_wide) v.flags |= static_cast<std::uint8_t>(kSnTooWide1 << j), ++tw;
    else if (st == fs_rounded) ++rd;
  }
  if (!(v.flags & kSnHasNum1)) return SnErr::no_number;
  if ((v.flags & kSnHasNum2) && v.sep == SnSep::none) return SnErr::no_separator;
  return SnErr::ok;
}
}  // namespace detail

// Whole-field decode: the repetitions of `field` (split on seps.rep, empty ones skipped), each an SN (components split on seps.comp). Stores up to
// `cap` values in order; `c` receives the counts of the whole field (parsed also past the capacity). A bad repetition is not stored. Returns the
// number stored. Reads only inside the field. A number that failed after a good comparator leaves nothing of that repetition behind.
// frugal: ISS-081
inline std::size_t decode_sn(std::string_view field, const Separators& seps, SnValue* out, std::size_t cap, SnCount& c) {
  c = SnCount{};
  const std::size_t n = field.size();
  std::size_t i = 0;
  while (i < n) {
    if (field[i] == seps.rep) {
      ++i;
      continue;
    }
    std::size_t e = i + 1;
    while (e < n && field[e] != seps.rep) ++e;
    SnValue v;
    std::size_t tw = 0, rd = 0;
    const SnErr err = detail::sn_parse(field.data() + i, e - i, seps.comp, v, tw, rd);
    if (err == SnErr::ok) {
      if (c.parsed < cap) out[c.parsed] = v;
      ++c.parsed;
      c.too_wide += tw;
      c.rounded += rd;
      ++c.ops[static_cast<std::size_t>(v.op)];
      c.with_num2 += (v.flags & kSnHasNum2) != 0;
      c.other_sep += v.sep == SnSep::other;
    } else {
      if (c.bad == 0) {
        c.first_bad_pos = i;
        c.first_err = err;
      }
      ++c.bad;
      ++c.err[static_cast<std::size_t>(err)];
    }
    i = e;
  }
  return c.parsed < cap ? c.parsed : cap;
}

}  // namespace hl7core
