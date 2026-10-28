// Wide integer and exact decimal parsers for the `i64` and `dec` engines (ISS-097, ISS-078; REQ-061). Each has a scalar oracle (*_reference, the
// plainest implementation of the rules) and a fast parser that must agree with it bit for bit; the conformance test (engine_test.cpp, dec_test.cpp)
// compares them on boundaries and random tokens. Errors are values; no allocation in the fast paths, nothing throws.
//
// i64: [+-]digits, the whole token a decimal integer that fits int64 (-9223372036854775808 .. 9223372036854775807). Leading zeros are free
//   (any number of them); 18 digits or fewer always fit; a 19-digit value is checked against the range; a value outside the range, a decimal
//   point, an exponent, a space or any other character is `bad` (the int engines keep their exact ranges; there is no too_wide for integers).
//   The fast parser converts 8 digits per step with a 64-bit SWAR multiply chain (little-endian; scalar elsewhere).
//
// dec: an exact scaled decimal, DecValue{int64_t mantissa; int8_t scale; 7 zero bytes}, value = mantissa * 10^-scale. Grammar: [+-](digits[.digits]|.digits),
//   so "5.", ".5" and "007" are fine, "." "+" "-" "1e3" "1.2.3" " 1" are bad. scale = number of digits after the point as written, kept even for
//   zeros ("1.50" -> 150, 2; "-0.00" -> 0, 2: zero has no sign). Up to 18 significant digits (the digits of integer part and fraction without leading
//   zeros) are exact, so the mantissa never exceeds 10^18 - 1. A token with more is `too_wide`: it is stored as the nearest representable value
//   (the digit string rounded half away from zero to 18 significant digits, the scale lowered by the digits dropped, so it can go negative) and
//   counted in `parsed` and `too_wide`, like the f32 engine's too_wide. A fraction of more than 127 digits is too_wide as well (scale capped at
//   127, the surplus digits rounded away). A token whose rounded scale would fall below -128 (an integer part of 147 or more significant digits) has
//   no representation and is `bad`. Exponent forms are `bad`.
#pragma once

#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>

namespace hl7core {

enum class NumStatus : std::uint8_t { ok, bad, too_wide };

// ---- i64 -------------------------------------------------------------------------------------------------------------------

struct I64Parse {
  std::int64_t value = 0;
  NumStatus status = NumStatus::bad;
};

// The scalar oracle: digit by digit with an overflow check on the unsigned magnitude.
// frugal: ISS-097
inline I64Parse i64_parse_reference(std::string_view t) {
  I64Parse r;
  std::size_t i = 0;
  bool neg = false;
  if (!t.empty() && (t[0] == '+' || t[0] == '-')) neg = t[0] == '-', i = 1;
  if (i == t.size()) return r;
  std::uint64_t m = 0;
  for (; i < t.size(); ++i) {
    const unsigned d = static_cast<unsigned char>(t[i]) - static_cast<unsigned>('0');
    if (d > 9) return r;
    if (m > (UINT64_MAX - d) / 10) return r;   // beyond 2^64 (the value is out of range anyway; a later junk byte is bad as well)
    m = m * 10 + d;
  }
  if (m > (neg ? 9223372036854775808ull : 9223372036854775807ull)) return r;
  r.value = neg ? static_cast<std::int64_t>(0 - m) : static_cast<std::int64_t>(m);
  r.status = NumStatus::ok;
  return r;
}

namespace detail {
// Eight ASCII digits at p -> their value; false when any byte is not '0'..'9'. Little-endian only.
inline bool swar_digits8(const char* p, std::uint64_t& v) {
  std::uint64_t x;
  std::memcpy(&x, p, 8);
  if (((x & 0xF0F0F0F0F0F0F0F0ull) | (((x + 0x0606060606060606ull) & 0xF0F0F0F0F0F0F0F0ull) >> 4)) != 0x3333333333333333ull) return false;
  x = ((x & 0x0F0F0F0F0F0F0F0Full) * 2561) >> 8;
  x = ((x & 0x00FF00FF00FF00FFull) * 6553601) >> 16;
  x = ((x & 0x0000FFFF0000FFFFull) * 42949672960001ull) >> 32;
  v = x;
  return true;
}
}  // namespace detail

// The fast parser: up to 18 digits by 8-digit SWAR blocks, a scalar tail, anything longer (19 digits, leading zeros past 18) through the oracle.
// frugal: ISS-097
inline I64Parse i64_parse(std::string_view t) {
  const char* p = t.data();
  std::size_t n = t.size();
  bool neg = false;
  if (n != 0 && (*p == '+' || *p == '-')) neg = *p == '-', ++p, --n;
  if (n == 0) return {};
  if (n > 18) return i64_parse_reference(t);
  std::uint64_t v = 0;
  if constexpr (std::endian::native == std::endian::little) {
    while (n >= 8) {
      std::uint64_t b;
      if (!detail::swar_digits8(p, b)) return {};
      v = v * 100000000ull + b;
      p += 8, n -= 8;
    }
  }
  for (; n != 0; --n, ++p) {
    const unsigned d = static_cast<unsigned char>(*p) - static_cast<unsigned>('0');
    if (d > 9) return {};
    v = v * 10 + d;
  }
  I64Parse r;
  r.value = neg ? -static_cast<std::int64_t>(v) : static_cast<std::int64_t>(v);
  r.status = NumStatus::ok;
  return r;
}

// ---- dec -------------------------------------------------------------------------------------------------------------------

// Layout (16 bytes, no implicit padding): mantissa at 0, scale at 8, bytes 9..15 always zero (so values compare with memcmp).
struct DecValue {
  std::int64_t mantissa;
  std::int8_t scale;
  std::uint8_t reserved[7];   // always zero; no default member initializers, so the type stays trivial (DecValue{} is all zero)
  friend bool operator==(const DecValue&, const DecValue&) = default;
};
static_assert(sizeof(DecValue) == 16 && alignof(DecValue) == 8);

inline constexpr int kDecMaxDigits = 18;   // significant digits stored exactly
inline constexpr int kDecMaxScale = 127;
inline constexpr int kDecMinScale = -128;

struct DecParse {
  DecValue value{};
  NumStatus status = NumStatus::bad;
};

// The scalar oracle: collects the digit string, strips leading zeros, drops digits from the end when there are more than 18 significant or the scale
// would pass 127, rounding half away from zero on the first dropped digit.
// frugal: ISS-078
inline DecParse dec_parse_reference(std::string_view t) {
  DecParse r;
  std::size_t i = 0;
  bool neg = false, dot = false;
  if (!t.empty() && (t[0] == '+' || t[0] == '-')) neg = t[0] == '-', i = 1;
  std::string all;
  std::size_t nfrac = 0;
  for (; i < t.size(); ++i) {
    const char c = t[i];
    if (c >= '0' && c <= '9') {
      all.push_back(c);
      nfrac += dot;
    } else if (c == '.' && !dot) {
      dot = true;
    } else {
      return r;
    }
  }
  if (all.empty()) return r;
  const std::size_t z = all.find_first_not_of('0');
  const std::string sig = z == std::string::npos ? std::string() : all.substr(z);
  long long k = 0;
  if (static_cast<long long>(nfrac) - kDecMaxScale > k) k = static_cast<long long>(nfrac) - kDecMaxScale;
  if (static_cast<long long>(sig.size()) - kDecMaxDigits > k) k = static_cast<long long>(sig.size()) - kDecMaxDigits;
  const std::size_t sz = sig.size();
  const std::size_t keep = static_cast<long long>(sz) > k ? sz - static_cast<std::size_t>(k) : 0;
  std::uint64_t m = 0;
  for (std::size_t j = 0; j < keep; ++j) m = m * 10 + static_cast<unsigned>(sig[j] - '0');
  const bool up = k > 0 && sz >= static_cast<std::size_t>(k) && sig[sz - static_cast<std::size_t>(k)] >= '5';   // first dropped digit (an implicit 0 when k > sz)
  m += up;
  const long long scale = static_cast<long long>(nfrac) - k;
  if (scale < kDecMinScale) return r;
  r.value.mantissa = neg ? -static_cast<std::int64_t>(m) : static_cast<std::int64_t>(m);
  r.value.scale = static_cast<std::int8_t>(scale);
  r.status = k > 0 ? NumStatus::too_wide : NumStatus::ok;
  return r;
}

// The fast parser: one pass accumulating up to 18 significant digits; a token that needs rounding (too_wide or an out-of-range scale) goes to the oracle.
// frugal: ISS-078
inline DecParse dec_parse(std::string_view t) {
  const char* p = t.data();
  const char* const e = p + t.size();
  bool neg = false, dot = false, any = false;
  if (p != e && (*p == '+' || *p == '-')) neg = *p == '-', ++p;
  std::uint64_t m = 0;
  unsigned sig = 0, nfrac = 0;
  for (; p != e; ++p) {
    const unsigned d = static_cast<unsigned char>(*p) - static_cast<unsigned>('0');
    if (d <= 9) {
      any = true;
      nfrac += dot;
      if (m != 0 || d != 0) {
        if (++sig > static_cast<unsigned>(kDecMaxDigits)) return dec_parse_reference(t);
        m = m * 10 + d;
      }
    } else if (*p == '.' && !dot) {
      dot = true;
    } else {
      return {};
    }
  }
  if (!any) return {};
  if (nfrac > static_cast<unsigned>(kDecMaxScale)) return dec_parse_reference(t);
  DecParse r;
  r.value.mantissa = neg ? -static_cast<std::int64_t>(m) : static_cast<std::int64_t>(m);
  r.value.scale = static_cast<std::int8_t>(nfrac);
  r.status = NumStatus::ok;
  return r;
}

}  // namespace hl7core
