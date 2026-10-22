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
#include <type_traits>

#include "message.hpp"

// Vector window in for_each_number: needs SSE2 and little-endian byte order (HL7CORE_FORCE_SCALAR turns it off).
#if defined(HL7CORE_HAVE_SSE2) && defined(__BYTE_ORDER__) && __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
#define HL7CORE_NUMBER_WINDOW 1
#include <emmintrin.h>
#else
#define HL7CORE_NUMBER_WINDOW 0
#endif
// 32-byte window (and batched integer conversion) in for_each_number: additionally needs AVX2.
#if HL7CORE_NUMBER_WINDOW && defined(HL7CORE_HAVE_AVX2)
#define HL7CORE_NUMBER_WINDOW32 1
#include <immintrin.h>
#else
#define HL7CORE_NUMBER_WINDOW32 0
#endif
// Hot per-token helpers of the number walk: GCC stops inlining them once the walk grows (measured: the 16-byte path
// lost 20% to a call to swar_int and the accumulator spilled to memory), so they are forced inline.
#if defined(__GNUC__) || defined(__clang__)
#define HL7CORE_HOT inline __attribute__((always_inline))
#define HL7CORE_LAMBDA_HOT __attribute__((always_inline))
#else
#define HL7CORE_HOT inline
#define HL7CORE_LAMBDA_HOT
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
    // countr_zero(0) is 32: no branch (a `bad4 ? .. : 4` was laid out as cold by GCC, yet short tokens always take it)
    return (static_cast<unsigned>(std::countr_zero(bad4)) >> 3) >= n;
  }
  std::uint64_t w;
  std::memcpy(&w, p, 8);
  const std::uint64_t x = w ^ 0x3030303030303030ull;  // digit bytes become 0..9
  const std::uint64_t bad = (((x & 0x7F7F7F7F7F7F7F7Full) + 0x7676767676767676ull) | x) & 0x8080808080808080ull;
  const unsigned digits = static_cast<unsigned>(std::countr_zero(bad)) >> 3;  // countr_zero(0) is 64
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
// Where number_walk sends each value: a per-value callback (for_each_number) or an array (decode_numbers).
template <class F>
struct CallSink {
  F& f;
  void one(double v) { f(v); }
};
// frugal: REQ-044
struct ArraySink {
  double* out;
  std::size_t cap, n = 0;  // n: values stored so far (<= cap)
  void one(double v) {
    if (n < cap) out[n++] = v;
  }
};

// Value of an aligned digit word: byte i (address order) holds a digit 0..9, the token's digits occupy the top
// bytes and zeros the bytes below (the layout swar_int builds). Three SWAR multiplies, no validity test.
// frugal: DES-024
HL7CORE_HOT std::uint64_t swar_value(std::uint64_t y) {
  y = ((y & 0x0F0F0F0F0F0F0F0Full) * 2561) >> 8;
  y = ((y & 0x00FF00FF00FF00FFull) * 6553601) >> 16;
  return ((y & 0x0000FFFF0000FFFFull) * 42949672960001ull) >> 32;
}

// Separator window: none, 16-byte (SSE2), 32-byte (AVX2, batched conversion) then 16-byte.
enum class NumWin { scalar, w16, w32 };

#if HL7CORE_NUMBER_WINDOW32
// Sign masks for the 16 combinations of 4 lanes (bit i of the index: lane i negative).
// Four token words to four doubles. Lane i holds one whole token ([+-] and 1..8 digits, at most 8 bytes) in its top
// bytes and zero bytes below. A lane holding '-' is negative; subs_epu8 by '0' turns digits into 0..9 and the sign
// and zero bytes into 0 (leading zeros); the digits are reduced pairwise (maddubs 10/1, madd 100/1, mul 10000 + add),
// converted int32 -> double, and the sign bit set by xor (so "-0" gives -0.0 like the scalar path).
// frugal: DES-024
HL7CORE_HOT __m256d batch_to_double(__m256i v) {
  const __m256i minus = _mm256_cmpeq_epi8(v, _mm256_set1_epi8('-'));
  const __m256i neg = _mm256_andnot_si256(_mm256_cmpeq_epi64(minus, _mm256_setzero_si256()),
                                          _mm256_set1_epi64x(static_cast<long long>(1ull << 63)));
  v = _mm256_subs_epu8(v, _mm256_set1_epi8('0'));
  v = _mm256_maddubs_epi16(v, _mm256_set1_epi16(0x010A));
  v = _mm256_madd_epi16(v, _mm256_set1_epi32(0x00010064));
  v = _mm256_add_epi64(_mm256_mul_epu32(v, _mm256_set1_epi64x(10000)), _mm256_srli_epi64(v, 32));
  const __m128i lo = _mm256_castsi256_si128(_mm256_permutevar8x32_epi32(v, _mm256_setr_epi32(0, 2, 4, 6, 0, 2, 4, 6)));
  return _mm256_xor_pd(_mm256_cvtepi32_pd(lo), _mm256_castsi256_pd(neg));
}

// Sends the first k (1..4) lanes of v. The array sink stores all 4 lanes with one store when 4 fit (lanes past k are
// scratch, overwritten by the next values), so out[stored..cap) may be written; never out[cap..).
template <class Sink>
HL7CORE_HOT void emit4(Sink& sink, __m256d v, unsigned k) {
  if constexpr (std::is_same_v<Sink, ArraySink>) {
    if (sink.cap - sink.n >= 4) {
      _mm256_storeu_pd(sink.out + sink.n, v);
      sink.n += k;
      return;
    }
  }
  alignas(32) double t[4];
  _mm256_store_pd(t, v);
  for (unsigned i = 0; i < k; ++i) sink.one(t[i]);
}
#endif

#if HL7CORE_NUMBER_WINDOW32
// 32-byte window over p (end - p >= 32, p at a token start). Accepts the window only when every byte up to and
// including its last separator belongs to a plain integer token ([+-] then 1..8 digits) or is a separator, tested
// for the whole window at once: digits | separators | (signs at token starts), with every sign followed by a digit
// and no run of 9+ digits. Then each token is converted without further tests and p moves past the last separator
// (a token that runs past the window waits for the next one) and the result is true. Otherwise the tokens that end
// before the first offending byte are converted the same way, p moves to the offending token, and the result is
// false (also for a window without a separator); the caller parses that token on the general path.
// Token loads read 8 bytes at the token start, or the 8 bytes ending at `end` near the end: never past `end`.
// frugal: DES-024
// frugal: REQ-043
// frugal: REQ-045
// Batched: when the window has no empty token, no 9-byte token (sign + 8 digits) and 40+ bytes remain (so
// every 8-byte token load is in bounds), the separators are walked four tokens per step: each token (sign included)
// is loaded and shifted to the top of its word, the four words are put in one register and converted together
// (batch_to_double). With 4+ tokens only whole groups of 4 are taken (the rest start the next window); with fewer,
// lanes past the last token (tzcnt of an empty mask is 32) are computed from in-bounds loads but not sent.
// Otherwise each token is converted on its own (swar_value).
// Shape dispatch (per window, so a field whose shape changes is re-sniffed at every window): when every token taken
// has the same length L, sign included (separators exactly every L+1 bytes: one compare with kStrideMask[L]), the
// groups use constant offsets and a constant shift (stride_groups<L>) instead of walking the separator mask; plain
// integers of mixed length take the mask walk; anything else the per-token or general path. Further shape kernels
// (S3: fixed-fraction decimals) hook in at the same point.
// frugal: DES-024
template <unsigned L, class Sink>
HL7CORE_HOT void stride_groups(const char* p, unsigned n, Sink& sink) {  // n: a multiple of 4
  constexpr unsigned S = L + 1, sh = 8 * (8 - L);
  for (unsigned g = 0; g < n; g += 4, p += 4 * S) {
    std::uint64_t y[4];
    for (unsigned i = 0; i < 4; ++i) {
      std::memcpy(&y[i], p + i * S, 8);
      y[i] <<= sh;
    }
    emit4(sink, batch_to_double(_mm256_set_epi64x(static_cast<long long>(y[3]), static_cast<long long>(y[2]),
                                                  static_cast<long long>(y[1]), static_cast<long long>(y[0]))), 4);
  }
}
// Separator masks of a 32-byte window of equal L-byte tokens: bits L, 2L+1, 3L+2, ...
inline constexpr std::uint32_t kStrideMask[9] = {
#define HL7CORE_SM(L)                                                                                             \
  [] { std::uint32_t m = 0; for (unsigned b = (L); b < 32; b += (L) + 1) m |= 1u << b; return m; }()
    0, HL7CORE_SM(1), HL7CORE_SM(2), HL7CORE_SM(3), HL7CORE_SM(4), HL7CORE_SM(5), HL7CORE_SM(6), HL7CORE_SM(7),
    HL7CORE_SM(8)
#undef HL7CORE_SM
};

template <class Sink>
HL7CORE_HOT bool number_window32(const char*& p, const char* end, __m256i vrep, __m256i vcomp, Sink& sink,
                                 NumberCount& c) {
  const __m256i x = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(p));
  const std::uint32_t msep = static_cast<std::uint32_t>(
      _mm256_movemask_epi8(_mm256_or_si256(_mm256_cmpeq_epi8(x, vrep), _mm256_cmpeq_epi8(x, vcomp))));
  if (!msep) return false;
  const __m256i d = _mm256_sub_epi8(x, _mm256_set1_epi8('0'));
  const std::uint32_t mdig =
      static_cast<std::uint32_t>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(_mm256_min_epu8(d, _mm256_set1_epi8(9)), d)));
  const std::uint32_t mneg = static_cast<std::uint32_t>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(x, _mm256_set1_epi8('-'))));
  const std::uint32_t msg =
      mneg | static_cast<std::uint32_t>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(x, _mm256_set1_epi8('+'))));
  unsigned last = 31u - static_cast<unsigned>(std::countl_zero(msep));
  const std::uint32_t wm = static_cast<std::uint32_t>((std::uint64_t{2} << last) - 1);  // bytes 0..last
  const std::uint32_t sg = msg & ((msep << 1) | 1u);                                    // signs at token starts
  std::uint32_t run8 = mdig & (mdig >> 1);                                              // runs of 2+ digits
  run8 &= run8 >> 2;                                                                    // 4+
  run8 &= run8 >> 4;                                                                    // 8+ (bit i: i..i+7)
  const std::uint32_t run9 = run8 & (mdig >> 8);                                        // 9+
  const std::uint32_t bad = (~(mdig | msep | sg) | ((sg << 1) & ~mdig) | run9) & wm;
  std::uint32_t m = msep;
  if (bad) {  // keep the tokens that end before the first offending byte; the caller parses the next one
    m &= (1u << std::countr_zero(bad)) - 1;
    if (!m) return false;
    last = 31u - static_cast<unsigned>(std::countl_zero(m));
  }
  if (!(m & ((m << 1) | 1u)) && !((sg << 1) & run8 & wm) && end - p >= 40) {
    unsigned s = 0;  // start of the next token (window offset)
    const auto group = [&]() HL7CORE_LAMBDA_HOT {
      std::uint64_t y[4];
      for (unsigned i = 0; i < 4; ++i) {
        const unsigned e = static_cast<unsigned>(std::countr_zero(m));
        m &= m - 1;
        std::uint64_t w;
        std::memcpy(&w, p + (s & 31u), 8);
        y[i] = w << ((8 * (8 - (e - s))) & 63u);
        s = e + 1;
      }
      return batch_to_double(_mm256_set_epi64x(static_cast<long long>(y[3]), static_cast<long long>(y[2]),
                                               static_cast<long long>(y[1]), static_cast<long long>(y[0])));
    };
    const unsigned na = static_cast<unsigned>(std::popcount(m));
    if (na < 4) {
      emit4(sink, group(), na);
      c.parsed += na;
      p += last + 1;
      return !bad;
    }
    const unsigned n = na & ~3u;  // whole groups only; the rest start the next window
    c.parsed += n;
    const unsigned L = static_cast<unsigned>(std::countr_zero(m));  // first token length (p is at a token start)
    const std::uint32_t lim = static_cast<std::uint32_t>((std::uint64_t{2} << last) - 1);  // up to the (cut) last
    if (L <= 8 && m == (kStrideMask[L] & lim)) {
      switch (L) {
        case 1: stride_groups<1>(p, n, sink); break;
        case 2: stride_groups<2>(p, n, sink); break;
        case 3: stride_groups<3>(p, n, sink); break;
        case 4: stride_groups<4>(p, n, sink); break;
        case 5: stride_groups<5>(p, n, sink); break;
        case 6: stride_groups<6>(p, n, sink); break;
        case 7: stride_groups<7>(p, n, sink); break;
        default: stride_groups<8>(p, n, sink); break;
      }
      s = n * (L + 1);
    } else {
      for (unsigned g = 0; g < n; g += 4) emit4(sink, group(), 4);
    }
    p += s;  // just past the separator of the last token taken
    if (n < na) return true;  // stopped at a group boundary: the next window goes on from there
    return !bad;
  }
  unsigned s = 0;  // current token start (window offset)
  unsigned k = 0;  // tokens converted (counted locally, once per window)
  while (m) {
    const unsigned e = static_cast<unsigned>(std::countr_zero(m));
    m &= m - 1;
    if (e == s) {  // empty token
      ++s;
      continue;
    }
    const unsigned sgn = (msg >> s) & 1u;
    const unsigned neg = (mneg >> s) & 1u;
    const char* const q = p + s + sgn;
    const unsigned len = e - s - sgn;  // 1..8 by the window test
    std::uint64_t w;
    if (end - q >= 8) {
      std::memcpy(&w, q, 8);
    } else {
      std::memcpy(&w, end - 8, 8);
      w >>= 8 * static_cast<unsigned>(q - (end - 8));
    }
    const std::uint64_t y = (w ^ 0x3030303030303030ull) << (8 * (8 - len));
    // sign by setting the sign bit (branch-free; "-0" gives -0.0 as in the scalar path)
    sink.one(std::bit_cast<double>(std::bit_cast<std::uint64_t>(static_cast<double>(swar_value(y))) |
                                   (static_cast<std::uint64_t>(neg) << 63)));
    ++k;
    s = e + 1;
  }
  c.parsed += k;
  p += last + 1;
  return !bad;
}
#endif

// Body of for_each_number. Win selects the separator window (only worthwhile for fields of 16+ bytes).
// frugal: DES-018
// frugal: DES-024
template <NumWin Win, class Sink>
inline NumberCount number_walk(std::string_view obx5, char rep, char comp, Sink& sink) {
  NumberCount c;
  const char* p = obx5.data();
  const char* const end = p + obx5.size();
  [[maybe_unused]] constexpr bool Wide = Win != NumWin::scalar;
#if HL7CORE_NUMBER_WINDOW
  [[maybe_unused]] const __m128i vrep = _mm_set1_epi8(rep), vcomp = _mm_set1_epi8(comp);
  [[maybe_unused]] unsigned cool = 0;  // general-path tokens left before the window is tried again (decimal-heavy data skips it)
#endif
#if HL7CORE_NUMBER_WINDOW32
  [[maybe_unused]] const __m256i vrep32 = _mm256_set1_epi8(rep), vcomp32 = _mm256_set1_epi8(comp);
  [[maybe_unused]] unsigned backoff = 9;
#endif
  while (p != end) {
#if HL7CORE_NUMBER_WINDOW32
    if constexpr (Win == NumWin::w32) {
      if (!cool && end - p >= 32) {
        const char* const p0 = p;
        if (number_window32(p, end, vrep32, vcomp32, sink, c)) {
          backoff = 9;
          continue;
        }
        // The token at p is not a plain integer: it goes to the general path (the 16-byte window below would fail on
        // it too). After a window that made progress, the shape is sniffed again right after that one token; windows
        // that fail at once (decimal data, a shape no kernel takes) back off exponentially (9..72 general tokens),
        // so thrashing costs no more than the general path. Measured: a fixed 9 cost decimals 5% (dec_fixed2).
        if (p != p0) {
          backoff = 9;
          cool = 1;
        } else {
          cool = backoff;
          if (backoff < 72) backoff *= 2;
        }
      }
    }
#endif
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
            sink.one(c0 == '-' ? -r : r);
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
        sink.one(neg ? -r : r);
        ++c.parsed;
        if (p != end) ++p;
        continue;
      }
    } else {
      while (p != end && *p != rep && *p != comp) ++p;
    }
    double v;
    if (parse_double(std::string_view(t, static_cast<std::size_t>(p - t)), v)) {
      sink.one(v);
      ++c.parsed;
    } else {
      ++c.bad;
    }
    if (p != end) ++p;
  }
  return c;
}

#if HL7CORE_NUMBER_WINDOW32
inline constexpr NumWin kNumWinMax = NumWin::w32, kNumWin = NumWin::w32;
#elif HL7CORE_NUMBER_WINDOW
inline constexpr NumWin kNumWinMax = NumWin::w16, kNumWin = NumWin::w16;
#else
inline constexpr NumWin kNumWinMax = NumWin::scalar, kNumWin = NumWin::scalar;
#endif

// for_each_number with an explicit widest window (Win is capped at what the build supports); the micro-benchmark
// and the parity test call it to compare the variants.
// frugal: DES-024
template <NumWin Win, class Sink>
inline NumberCount number_walk_as(std::string_view obx5, const Separators& seps, Sink& sink) {
  const char rep = seps.rep, comp = seps.comp;
  if (is_number_char(rep) || is_number_char(comp)) {
    return for_each_number_split(obx5, seps, [&](double v) { sink.one(v); });
  }
  constexpr NumWin W = static_cast<int>(Win) < static_cast<int>(kNumWinMax) ? Win : kNumWinMax;
  if constexpr (W != NumWin::scalar) {
    if (obx5.size() >= 16) return number_walk<W>(obx5, rep, comp, sink);
  }
  return number_walk<NumWin::scalar>(obx5, rep, comp, sink);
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
  detail::CallSink<std::remove_reference_t<F>> sink{f};
  return detail::number_walk_as<detail::kNumWin>(obx5, seps, sink);
}

// Bulk form of for_each_number: stores the parsed values, in order, to out[0..cap) with no callback and no
// allocation. Returns how many were stored (min(c.parsed, cap)). c receives the counts of the whole text, exactly
// as for_each_number reports them: decoding continues past a full array, so c.parsed - stored values did not fit
// (size out by the token count, at most count(rep, comp) + 1, to store all). out[stored..cap) may receive scratch
// values (vector stores); nothing at or past out + cap is written.
// frugal: REQ-044
// frugal: DES-024
inline std::size_t decode_numbers(std::string_view obx5, const Separators& seps, double* out, std::size_t cap,
                                  NumberCount& c) {
  detail::ArraySink sink{out, cap};
  c = detail::number_walk_as<detail::kNumWin>(obx5, seps, sink);
  return sink.n;
}

}  // namespace hl7core
