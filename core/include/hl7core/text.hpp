// Allocation-free helpers over a field's text: repetitions, components, subcomponents, escape decoding and numbers.
// Header-only, pure functions, no state; the callbacks receive views into the input.
#pragma once

#include <bit>
#include <charconv>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>

#include "message.hpp"

// Vector window in for_each_number: needs SSE2 and little-endian byte order (HL7CORE_FORCE_SCALAR turns it off).
#if defined(HL7CORE_HAVE_SSE2) && defined(__BYTE_ORDER__) && __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
#define HL7CORE_NUMBER_WINDOW 1
#include <emmintrin.h>
#else
#define HL7CORE_NUMBER_WINDOW 0
#endif

namespace hl7core {

// Calls f(piece) for each piece of sv split on sep (empty pieces included; an empty sv gives one empty piece).
template <class F>
inline void for_each_split(std::string_view sv, char sep, F&& f) {
  const char* p = sv.data();
  const char* const end = p + sv.size();
  for (;;) {
    const char* q = p == end ? nullptr : static_cast<const char*>(std::memchr(p, sep, static_cast<std::size_t>(end - p)));
    if (!q) {
      f(std::string_view(p, static_cast<std::size_t>(end - p)));
      return;
    }
    f(std::string_view(p, static_cast<std::size_t>(q - p)));
    p = q + 1;
  }
}

// frugal: DES-016
template <class F> inline void for_each_repetition(std::string_view sv, char rep, F&& f) { for_each_split(sv, rep, f); }
template <class F> inline void for_each_repetition(std::string_view sv, const Separators& s, F&& f) { for_each_split(sv, s.rep, f); }
template <class F> inline void for_each_component(std::string_view sv, char comp, F&& f) { for_each_split(sv, comp, f); }
template <class F> inline void for_each_component(std::string_view sv, const Separators& s, F&& f) { for_each_split(sv, s.comp, f); }
template <class F> inline void for_each_subcomponent(std::string_view sv, char sub, F&& f) { for_each_split(sv, sub, f); }
template <class F> inline void for_each_subcomponent(std::string_view sv, const Separators& s, F&& f) { for_each_split(sv, s.sub, f); }

namespace detail {
inline int hex_val(char c) {
  if (c >= '0' && c <= '9') return c - '0';
  if (c >= 'a' && c <= 'f') return c - 'a' + 10;
  if (c >= 'A' && c <= 'F') return c - 'A' + 10;
  return -1;
}
}  // namespace detail

// Decodes HL7 escapes (\F\ \S\ \T\ \R\ \E\ \.br\ \Xhh..\). Returns false and leaves `out` untouched when the field
// has no escape character; otherwise replaces `out` with the decoded text and returns true. Unknown, invalid-hex and
// unterminated sequences are kept literally.
// frugal: DES-016
inline bool unescape(std::string_view s, const Separators& seps, std::string& out) {
  if (s.empty() || !std::memchr(s.data(), seps.esc, s.size())) return false;
  out.clear();
  const char esc = seps.esc;
  std::size_t i = 0;
  const std::size_t n = s.size();
  while (i < n) {
    if (s[i] != esc) {
      const void* q = std::memchr(s.data() + i, esc, n - i);
      const std::size_t j = q ? static_cast<std::size_t>(static_cast<const char*>(q) - s.data()) : n;
      out.append(s.data() + i, j - i);
      i = j;
      continue;
    }
    const void* q = i + 1 < n ? std::memchr(s.data() + i + 1, esc, n - i - 1) : nullptr;
    if (!q) {  // unterminated: rest is literal
      out.append(s.data() + i, n - i);
      break;
    }
    const std::size_t j = static_cast<std::size_t>(static_cast<const char*>(q) - s.data());
    const std::string_view seq = s.substr(i + 1, j - i - 1);
    bool done = true;
    if (seq.size() == 1 && seq[0] == 'F') out.push_back(seps.field);
    else if (seq.size() == 1 && seq[0] == 'S') out.push_back(seps.comp);
    else if (seq.size() == 1 && seq[0] == 'T') out.push_back(seps.sub);
    else if (seq.size() == 1 && seq[0] == 'R') out.push_back(seps.rep);
    else if (seq.size() == 1 && seq[0] == 'E') out.push_back(esc);
    else if (seq == ".br") out.push_back('\r');
    else if (seq.size() >= 3 && seq[0] == 'X' && (seq.size() - 1) % 2 == 0) {
      done = true;
      for (std::size_t k = 1; k < seq.size(); ++k) {
        if (detail::hex_val(seq[k]) < 0) { done = false; break; }
      }
      if (done) {
        for (std::size_t k = 1; k < seq.size(); k += 2) {
          out.push_back(static_cast<char>(detail::hex_val(seq[k]) * 16 + detail::hex_val(seq[k + 1])));
        }
      }
    } else done = false;
    if (!done) out.append(s.data() + i, j - i + 1);
    i = j + 1;
  }
  return true;
}

namespace detail {
inline constexpr double kPow10[] = {1e0,  1e1,  1e2,  1e3,  1e4,  1e5,  1e6,  1e7,  1e8,  1e9,  1e10, 1e11,
                                    1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22};
}

// Parses a whole token as a finite double. Accepts what std::from_chars accepts for the general format plus one
// leading '+' before a digit or '.'; rejects empty text, trailing junk, inf/nan and out-of-range values.
// Plain [+-]digits[.digits] with at most 15 significant digits and at most 22 fraction digits takes a fast path that
// is exact (the mantissa and the power of ten are both exact doubles, so one division rounds correctly); everything
// else (exponents, long mantissas) goes to std::from_chars.
// frugal: DES-016
inline bool parse_double(std::string_view t, double& v) {
  const char* p = t.data();
  const char* const end = p + t.size();
  if (p == end) return false;
  bool neg = false;
  if (*p == '-') { neg = true; ++p; }
  else if (*p == '+') {
    ++p;
    if (p == end || !((*p >= '0' && *p <= '9') || *p == '.')) return false;
  }
  const char* const digits_start = p;
  std::uint64_t m = 0;
  int sig = 0, frac = 0, nd = 0;
  bool dot = false, fast = true;
  for (; p != end; ++p) {
    const unsigned d = static_cast<unsigned char>(*p) - '0';
    if (d <= 9) {
      ++nd;
      if (m != 0 || d != 0) ++sig;
      if (sig > 15) { fast = false; break; }
      m = m * 10 + d;
      if (dot) ++frac;
    } else if (*p == '.' && !dot) {
      dot = true;
    } else {
      fast = false;
      break;
    }
  }
  if (fast && nd > 0 && frac <= 22) {
    const double r = frac ? static_cast<double>(m) / detail::kPow10[frac] : static_cast<double>(m);
    v = neg ? -r : r;
    return true;
  }
  double r = 0;
  const auto res = std::from_chars(digits_start - (neg ? 1 : 0), end, r);
  if (res.ec != std::errc() || res.ptr != end || !std::isfinite(r)) return false;
  v = r;
  return true;
}

struct NumberCount {
  std::size_t parsed = 0;  // tokens that parsed as numbers (f was called for each)
  std::size_t bad = 0;     // non-empty tokens that did not parse
};

namespace detail {
// True when the first n bytes (1 <= n <= 8) at p are all ASCII digits; v receives their value (first byte most
// significant). Reads 8 bytes at p (the caller guarantees they exist). Little-endian only (the caller guards).
// frugal: DES-018
inline bool swar_int(const char* p, unsigned n, std::uint64_t& v) {
  if (n <= 4) {  // 32-bit lanes: two multiplies instead of three
    std::uint32_t w4;
    std::memcpy(&w4, p, 4);
    const std::uint32_t x4 = w4 ^ 0x30303030u;
    const std::uint32_t bad4 = (((x4 & 0x7F7F7F7Fu) + 0x76767676u) | x4) & 0x80808080u;
    std::uint32_t y4 = x4 << (8 * (4 - n));
    y4 = ((y4 & 0x0F0F0F0Fu) * 2561u) >> 8;
    y4 = ((y4 & 0x00FF00FFu) * 6553601u) >> 16;
    v = y4;
    return (bad4 ? static_cast<unsigned>(std::countr_zero(bad4)) >> 3 : 4u) >= n;
  }
  std::uint64_t w;
  std::memcpy(&w, p, 8);
  const std::uint64_t x = w ^ 0x3030303030303030ull;  // digit bytes become 0..9
  const std::uint64_t bad = (((x & 0x7F7F7F7F7F7F7F7Full) + 0x7676767676767676ull) | x) & 0x8080808080808080ull;
  const unsigned digits = bad ? static_cast<unsigned>(std::countr_zero(bad)) >> 3 : 8u;
  std::uint64_t y = x << (8 * (8 - n));  // the n digits to the top bytes, zeros (leading zeros) below
  y = ((y & 0x0F0F0F0F0F0F0F0Full) * 2561) >> 8;
  y = ((y & 0x00FF00FF00FF00FFull) * 6553601) >> 16;
  v = ((y & 0x0000FFFF0000FFFFull) * 42949672960001ull) >> 32;
  return digits >= n;
}

inline bool is_number_char(char c) { return (c >= '0' && c <= '9') || c == '.' || c == '+' || c == '-'; }

// Split first, then parse each token (the straightforward definition; used when a separator is itself a number
// character, and as the behavioural reference for the fused scan).
// frugal: DES-016
template <class F>
inline NumberCount for_each_number_split(std::string_view obx5, const Separators& seps, F&& f) {
  NumberCount c;
  for_each_split(obx5, seps.rep, [&](std::string_view rep) {
    for_each_split(rep, seps.comp, [&](std::string_view tok) {
      if (tok.empty()) return;
      double v;
      if (parse_double(tok, v)) {
        f(v);
        ++c.parsed;
      } else {
        ++c.bad;
      }
    });
  });
  return c;
}
}  // namespace detail

namespace detail {
// Body of for_each_number. Wide enables the 16-byte separator window (only worthwhile for fields of 16+ bytes).
// frugal: DES-018
template <bool Wide, class F>
inline NumberCount number_walk(std::string_view obx5, char rep, char comp, F&& f) {
  NumberCount c;
  const char* p = obx5.data();
  const char* const end = p + obx5.size();
#if HL7CORE_NUMBER_WINDOW
  [[maybe_unused]] const __m128i vrep = _mm_set1_epi8(rep), vcomp = _mm_set1_epi8(comp);
  [[maybe_unused]] unsigned cool = 0;  // general-path tokens left before the window is tried again (decimal-heavy data skips it)
#endif
  while (p != end) {
#if HL7CORE_NUMBER_WINDOW
    if constexpr (Wide) {
     if (cool) {
      --cool;
     } else if (end - p >= 16) {
      // Window: locate every separator in 16 bytes at once, then convert each complete plain-integer token (optional
      // sign, 1..8 digits) with SWAR; the token walk follows the mask (blsr/tzcnt), not the digit parse, so the
      // conversions overlap. A token that is anything else is parsed by the general code below, then the window restarts.
      const __m128i v = _mm_loadu_si128(reinterpret_cast<const __m128i*>(p));
      std::uint32_t mask = static_cast<std::uint32_t>(
          _mm_movemask_epi8(_mm_or_si128(_mm_cmpeq_epi8(v, vrep), _mm_cmpeq_epi8(v, vcomp))));
      if (mask) {
        const char* const nxt = p + (32 - std::countl_zero(mask));  // just past the last separator in the window
        const char* st = p;
        bool plain = true;
        while (mask) {
          const char* const e = p + std::countr_zero(mask);
          mask &= mask - 1;
          std::size_t len = static_cast<std::size_t>(e - st);
          if (len == 0) {  // empty token
            ++st;
            continue;
          }
          const char c0 = *st;
          const std::size_t sign = (c0 == '-') | (c0 == '+');
          const char* const s0 = st + sign;
          len -= sign;
          std::uint64_t val;
          if (len - 1 < 8 && end - s0 >= 8 && detail::swar_int(s0, static_cast<unsigned>(len), val)) {
            const double r = static_cast<double>(val);
            f(c0 == '-' ? -r : r);
            ++c.parsed;
            st = e + 1;
          } else {
            plain = false;
            break;
          }
        }
        p = st;
        if (plain) {
          p = nxt;
          continue;
        }
        cool = 8;
      }
     }
    }
#endif
    char ch = *p;
    if (ch == rep || ch == comp) {  // empty token
      ++p;
      continue;
    }
    const char* const t = p;
    bool neg = false;
    if (ch == '-') { neg = true; ++p; }
    else if (ch == '+') ++p;
    std::uint64_t m = 0;
    int nd = 0, frac = 0;
    bool dot = false;
    for (; p != end; ++p) {
      const unsigned d = static_cast<unsigned char>(*p) - static_cast<unsigned>('0');
      if (d <= 9) {
        m = m * 10 + d;
        ++nd;
        frac += dot;
      } else if (*p == '.' && !dot) {
        dot = true;
      } else {
        break;
      }
    }
    if (p == end || *p == rep || *p == comp) {
      if (nd > 0 && nd <= 15) {
        const double r = frac ? static_cast<double>(m) / detail::kPow10[frac] : static_cast<double>(m);
        f(neg ? -r : r);
        ++c.parsed;
        if (p != end) ++p;
        continue;
      }
    } else {
      while (p != end && *p != rep && *p != comp) ++p;
    }
    double v;
    if (parse_double(std::string_view(t, static_cast<std::size_t>(p - t)), v)) {
      f(v);
      ++c.parsed;
    } else {
      ++c.bad;
    }
    if (p != end) ++p;
  }
  return c;
}
}  // namespace detail

// Walks OBX.5-style text: repetitions, then components; empty tokens are skipped; f(double) per parsed token.
// One pass: digits are accumulated straight to the next repetition or component separator (or the end); a token that
// is not plain [+-]digits[.digits] with at most 15 digits (exponents, junk, long mantissas) is cut at its separator
// and handed whole to parse_double, so accept/reject and values are exactly those of for_each_number_split.
// frugal: DES-017
// frugal: DES-016
template <class F>
inline NumberCount for_each_number(std::string_view obx5, const Separators& seps, F&& f) {
  const char rep = seps.rep, comp = seps.comp;
  if (detail::is_number_char(rep) || detail::is_number_char(comp)) return detail::for_each_number_split(obx5, seps, f);
#if HL7CORE_NUMBER_WINDOW
  if (obx5.size() >= 16) return detail::number_walk<true>(obx5, rep, comp, f);
#endif
  return detail::number_walk<false>(obx5, rep, comp, f);
}

}  // namespace hl7core
