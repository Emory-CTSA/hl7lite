// Allocation-free helpers over a field's text: repetitions, components, subcomponents, escape decoding and numbers.
// Header-only, pure functions, no state; the callbacks receive views into the input.
#pragma once

#include <charconv>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>

#include "message.hpp"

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

// Walks OBX.5-style text: repetitions, then components; empty tokens are skipped; f(double) per parsed token.
// frugal: DES-016
template <class F>
inline NumberCount for_each_number(std::string_view obx5, const Separators& seps, F&& f) {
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

}  // namespace hl7core
