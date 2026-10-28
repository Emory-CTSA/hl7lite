// Allocation-free helpers over a field's text: repetitions, components, subcomponents, escape decoding and numbers.
// Header-only, pure functions, no state; the callbacks receive views into the input.
#pragma once

#include <array>
#include <bit>
#include <charconv>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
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
#define HL7CORE_NOINLINE inline __attribute__((noinline))
#else
#define HL7CORE_HOT inline
#define HL7CORE_LAMBDA_HOT
#define HL7CORE_NOINLINE inline
#endif

namespace hl7core {

namespace detail {
// One memchr per piece: the reference form, and the whole of for_each_split without SSE2.
template <class F>
inline void split_memchr(std::string_view sv, char sep, F&& f) {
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
#if HL7CORE_NUMBER_WINDOW
// A separator mask per block (AVX2 32 bytes, SSE2 16), the pieces emitted by tzcnt/blsr with no call per piece (S5-F). Fields under 32 (16)
// bytes use an overlapping load of the last block, or two overlapping 8-byte loads under 16, so no byte outside the view is read. A block
// without a separator hands the rest of the piece to memchr (long pieces: memchr runs at 32 bytes a cycle). Same pieces, in the same order,
// as split_memchr.
// frugal: DES-031
template <class F>
inline void split_mask(std::string_view sv, char sep, F&& f) {
  const char* const base = sv.data();
  const std::size_t n = sv.size();
  const char* const end = base + n;
  const char* piece = base;
  const auto emit = [&](const char* q) {
    f(std::string_view(piece, static_cast<std::size_t>(q - piece)));
    piece = q + 1;
  };
  std::size_t i = 0;
#if HL7CORE_NUMBER_WINDOW32
  if (n >= 32) {
    const __m256i vs = _mm256_set1_epi8(sep);
    while (i + 32 <= n) {
      std::uint32_t m = static_cast<std::uint32_t>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(base + i)), vs)));
      if (!m) {  // a long piece: memchr finds its end
        const void* q = std::memchr(base + i + 32, sep, n - i - 32);
        if (!q) { i = n; break; }
        emit(static_cast<const char*>(q));
        i = static_cast<std::size_t>(static_cast<const char*>(q) - base) + 1;
        continue;
      }
      while (m) { emit(base + i + std::countr_zero(m)); m &= m - 1; }
      i += 32;
    }
    if (i < n) {
      std::uint32_t m = static_cast<std::uint32_t>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(end - 32)), vs)));
      m &= ~0u << (32 - (n - i));  // the positions before i were handled
      while (m) { emit(end - 32 + std::countr_zero(m)); m &= m - 1; }
    }
    f(std::string_view(piece, static_cast<std::size_t>(end - piece)));
    return;
  }
#endif
  if (n >= 16) {
    const __m128i vs = _mm_set1_epi8(sep);
    while (i + 16 <= n) {
      std::uint32_t m = static_cast<std::uint32_t>(_mm_movemask_epi8(_mm_cmpeq_epi8(_mm_loadu_si128(reinterpret_cast<const __m128i*>(base + i)), vs)));
      if (!m) {
        const void* q = std::memchr(base + i + 16, sep, n - i - 16);
        if (!q) { i = n; break; }
        emit(static_cast<const char*>(q));
        i = static_cast<std::size_t>(static_cast<const char*>(q) - base) + 1;
        continue;
      }
      while (m) { emit(base + i + std::countr_zero(m)); m &= m - 1; }
      i += 16;
    }
    if (i < n) {
      std::uint32_t m = static_cast<std::uint32_t>(_mm_movemask_epi8(_mm_cmpeq_epi8(_mm_loadu_si128(reinterpret_cast<const __m128i*>(end - 16)), vs)));
      m &= (0xFFFFu << (16 - (n - i))) & 0xFFFFu;
      while (m) { emit(end - 16 + std::countr_zero(m)); m &= m - 1; }
    }
    f(std::string_view(piece, static_cast<std::size_t>(end - piece)));
    return;
  }
  if (n >= 8) {  // two overlapping 8-byte loads in one register: bytes 0-7 are positions 0-7, bytes 8-15 are positions n-8..n-1 (those below 8 are duplicates)
    std::uint64_t lo, hi;
    std::memcpy(&lo, base, 8);
    std::memcpy(&hi, end - 8, 8);
    const __m128i reg = _mm_set_epi64x(static_cast<long long>(hi), static_cast<long long>(lo));
    const std::uint32_t m = static_cast<std::uint32_t>(_mm_movemask_epi8(_mm_cmpeq_epi8(reg, _mm_set1_epi8(sep))));
    std::uint32_t mlo = m & 0xFFu, mhi = (m >> 8) & 0xFFu & (0xFFu << (16 - n));
    while (mlo) { emit(base + std::countr_zero(mlo)); mlo &= mlo - 1; }
    while (mhi) { emit(end - 8 + std::countr_zero(mhi)); mhi &= mhi - 1; }
    f(std::string_view(piece, static_cast<std::size_t>(end - piece)));
    return;
  }
  for (const char* q = base; q < end; ++q)
    if (*q == sep) emit(q);
  f(std::string_view(piece, static_cast<std::size_t>(end - piece)));
}
#endif
}  // namespace detail

// Calls f(piece) for each piece of sv split on sep (empty pieces included; an empty sv gives one empty piece).
// frugal: DES-016
template <class F>
inline void for_each_split(std::string_view sv, char sep, F&& f) {
#if HL7CORE_NUMBER_WINDOW
  detail::split_mask(sv, sep, f);
#else
  detail::split_memchr(sv, sep, f);
#endif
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
  std::size_t too_wide = 0;  // decode_floats only: valid numbers outside the float32 rules (stored as the nearest float, also in parsed)
  std::size_t rounded = 0;   // decode_floats only: stored, but as the nearest float (counted in parsed too)
};

// Shape counters of the number decode (for_each_number, decode_numbers): which kernel took how many tokens, how often
// a shape was sniffed, locked and lost. Counted only when the build defines HL7CORE_NUMBER_STATS=1 (every counting
// site expands to nothing otherwise, so the default build pays nothing); per thread, cumulative until reset. Every
// non-empty token is counted once, in exactly one tok_* field (the sum equals parsed + bad). Counts only, no text.
// frugal: REQ-049
// frugal: DES-026
struct NumberStats {
  std::uint64_t tok_split = 0;      // split-then-parse path (a separator is a number character)
  std::uint64_t tok_general = 0;    // general per-token path (decimals, junk, short fields, tails)
  std::uint64_t tok_w16 = 0;        // 16-byte window, per token
  std::uint64_t tok_single32 = 0;   // 32-byte window, per token (empty tokens or 9-byte tokens in the window)
  std::uint64_t tok_walk = 0;       // 32-byte window, batched separator-mask walk
  std::uint64_t tok_stride[9] = {}; // 32-byte window, equal-length stride groups, by length L (sign included)
  std::uint64_t tok_lock[9] = {};   // shape-locked group kernel, 4 tokens per group, by L
  std::uint64_t tok_lock8[5] = {};  // shape-locked narrow kernel, 8 tokens per group, by L (L <= 4)
  std::uint64_t tok_dlock = 0;      // shape-locked decimal kernel (fixed-width [sign]digits.digits tokens, 4 per group)
  std::uint64_t windows32 = 0, windows16 = 0;  // window tests
  std::uint64_t groups = 0;         // locked groups converted (field tails included)
  std::uint64_t sniffs = 0;         // lock attempts
  std::uint64_t locks = 0;          // sniffs that took at least one group
  std::uint64_t lock_fails = 0;     // locks left at a group that failed the layout test (re-sniffed after it)
  std::uint64_t sniff_backoffs = 0; // failed sniffs that paused sniffing
  std::uint64_t backoffs = 0;       // windows that failed at once and sent general tokens (9..72) to the general path
  std::uint64_t ints_lock_tok = 0;  // decode_ints: tokens converted by the typed locked kernels
  std::uint64_t ints_window_tok = 0;  // decode_ints: tokens converted by the typed 32-byte window
  std::uint64_t ints_window_fails = 0;  // decode_ints: windows the typed path could not take (bad byte, empty token, 9+ digits, value out of range)
  std::uint64_t ints_scalar_tok = 0;  // decode_ints: tokens converted by the scalar tier (also those that were bad)
  std::uint64_t floats_window_tok = 0;  // decode_floats: tokens converted by the float 32-byte window
  std::uint64_t floats_window_fails = 0;  // decode_floats: windows the float path could not take (bad byte, empty token, 9+ byte token, second dot, mantissa above 2^24)
  std::uint64_t floats_scalar_tok = 0;  // decode_floats: tokens converted by the scalar tier (also those that were bad)
  std::uint64_t floats_lock_tok = 0;  // decode_floats: tokens converted by the shape-locked decimal kernels
  std::uint64_t floats_sniffs = 0, floats_locks = 0, floats_layout_exits = 0;  // lock attempts, attempts that took a block, locks left on a layout failure
  std::uint64_t ints_sniffs = 0, ints_locks = 0, ints_layout_exits = 0, ints_range_blocks = 0;  // lock attempts, attempts that took a block, locks left on a layout failure, blocks redone token by token (a value out of range)
  NumberStats& operator+=(const NumberStats& o) {  // merges another thread's counters
    tok_split += o.tok_split, tok_general += o.tok_general, tok_w16 += o.tok_w16, tok_single32 += o.tok_single32;
    tok_walk += o.tok_walk, tok_dlock += o.tok_dlock;
    for (unsigned i = 0; i < 9; ++i) tok_stride[i] += o.tok_stride[i], tok_lock[i] += o.tok_lock[i];
    for (unsigned i = 0; i < 5; ++i) tok_lock8[i] += o.tok_lock8[i];
    windows32 += o.windows32, windows16 += o.windows16, groups += o.groups, sniffs += o.sniffs, locks += o.locks;
    lock_fails += o.lock_fails, sniff_backoffs += o.sniff_backoffs, backoffs += o.backoffs;
    ints_lock_tok += o.ints_lock_tok, ints_window_tok += o.ints_window_tok, ints_window_fails += o.ints_window_fails, ints_scalar_tok += o.ints_scalar_tok, ints_sniffs += o.ints_sniffs, ints_locks += o.ints_locks;
    ints_layout_exits += o.ints_layout_exits, ints_range_blocks += o.ints_range_blocks;
    floats_window_tok += o.floats_window_tok, floats_window_fails += o.floats_window_fails, floats_scalar_tok += o.floats_scalar_tok;
    floats_lock_tok += o.floats_lock_tok, floats_sniffs += o.floats_sniffs, floats_locks += o.floats_locks, floats_layout_exits += o.floats_layout_exits;
    return *this;
  }
};
inline constexpr bool kNumberStats =
#if defined(HL7CORE_NUMBER_STATS) && HL7CORE_NUMBER_STATS
    true;
#else
    false;
#endif
// This thread's counters (all zero unless kNumberStats).
// frugal: REQ-049
inline NumberStats& number_stats() {
  thread_local NumberStats s;
  return s;
}
inline void number_stats_reset() { number_stats() = NumberStats{}; }
#if defined(HL7CORE_NUMBER_STATS) && HL7CORE_NUMBER_STATS
#define HL7CORE_NSTAT(field, n) (::hl7core::number_stats().field += static_cast<std::uint64_t>(n))
#else
#define HL7CORE_NSTAT(field, n) ((void)0)
#endif

namespace detail {
// True when the first n bytes (1 <= n <= 8) at p are all ASCII digits; v receives their value (first byte most
// significant). Reads 8 bytes at p (the caller guarantees they exist). Little-endian only (the caller guards).
// frugal: DES-018
HL7CORE_HOT bool swar_int(const char* p, unsigned n, std::uint64_t& v) {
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
// Out of line and cold: the reference path is rare (a separator that is a number character), and inlined into number_walk_as it grew the function enough that the
// callback form on fields under 16 bytes went from 13 to 21 cycles per field (compiler inlining, not logic; measured in tiny/t1d1/cb after S5 added for_each_split's mask walk).
template <class F>
__attribute__((noinline, cold)) NumberCount for_each_number_split(std::string_view obx5, const Separators& seps, F&& f) {
  NumberCount c;
  for_each_split(obx5, seps.rep, [&](std::string_view rep) {
    for_each_split(rep, seps.comp, [&](std::string_view tok) {
      if (tok.empty()) return;
      HL7CORE_NSTAT(tok_split, 1);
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

// Separator window: none, 16-byte (SSE2), 32-byte (AVX2, batched conversion) then 16-byte; lock4 = w32 plus the
// shape-locked group kernel (4 tokens per group), lock8 = lock4 with the narrow 8-token kernel for L <= 4 (S2b).
enum class NumWin { scalar, w16, w32, lock4, lock8 };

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
constexpr std::uint32_t stride_mask(unsigned L) {
  std::uint32_t m = 0;
  for (unsigned b = L; b < 32; b += L + 1) m |= 1u << b;
  return m;
}
inline constexpr std::uint32_t kStrideMask[9] = {0,
                                                 stride_mask(1), stride_mask(2), stride_mask(3), stride_mask(4),
                                                 stride_mask(5), stride_mask(6), stride_mask(7), stride_mask(8)};

// lockL (S2b, shape-locked variants): when not null and the window starts with 3+ equal-length plain-integer tokens
// that fill it at the stride positions, *lockL receives that length and the window returns true without taking
// anything (the caller tries the lock at p, and on failure calls the window again with lockL null).
template <class Sink>
HL7CORE_HOT bool number_window32(const char*& p, const char* end, __m256i vrep, __m256i vcomp, Sink& sink,
                                 NumberCount& c, unsigned* lockL = nullptr) {
  const __m256i x = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(p));
  const std::uint32_t msep = static_cast<std::uint32_t>(
      _mm256_movemask_epi8(_mm256_or_si256(_mm256_cmpeq_epi8(x, vrep), _mm256_cmpeq_epi8(x, vcomp))));
  HL7CORE_NSTAT(windows32, 1);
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
    const unsigned L = static_cast<unsigned>(std::countr_zero(m));  // first token length (p is at a token start)
    const std::uint32_t lim = static_cast<std::uint32_t>((std::uint64_t{2} << last) - 1);  // up to the (cut) last
    const bool stride = L <= 8 && m == (kStrideMask[L] & lim);  // every token taken has length L
    if (lockL && stride && na >= 3) {  // S2b sniff: 3+ equal plain-integer tokens; the lock's first group test confirms
      *lockL = L;
      return true;  // nothing taken: the caller locks at p
    }
    if (na < 4) {
      emit4(sink, group(), na);
      c.parsed += na;
      HL7CORE_NSTAT(tok_walk, na);
      p += last + 1;
      return !bad;
    }
    const unsigned n = na & ~3u;  // whole groups only; the rest start the next window
    c.parsed += n;
    if (stride) {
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
      HL7CORE_NSTAT(tok_stride[L], n);
    } else {
      for (unsigned g = 0; g < n; g += 4) emit4(sink, group(), 4);
      HL7CORE_NSTAT(tok_walk, n);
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
  HL7CORE_NSTAT(tok_single32, k);
  p += last + 1;
  return !bad;
}

// Shape-locked group kernels (S2b). A locked shape is "T tokens of L bytes (sign included), each followed by the
// separator": stride S = L + 1, group G = T * S bytes, a fixed sign byte ('-', '+' or none) at every token start and
// one fixed separator byte. Token positions are then constants, so a group is read as one or two 256-bit vectors, each
// built from two 16-byte loads at constant offsets (base), checked against the layout with one subtract/min/compare
// per vector (lo/rng: digit '0'+0..9, separator and sign exact, bytes past the group unchecked), and turned into token
// lanes with one vpshufb per vector (the token at the top of its lane, zeros below), then reduced as batch_to_double
// does. T = 4: 64-bit lanes, any L (L8 needs two vectors: its second token straddles the 16-byte half). T = 8 (narrow,
// L <= 4): 32-bit lanes, two reduction steps give 8 int32 (lock_ints), converted by two cvtdq2pd.
// frugal: DES-026
// frugal: REQ-043
struct LockGeo {
  unsigned L = 0, T = 0, S = 0, G = 0, nv = 0;
  unsigned base[2][2] = {};          // [vector][half]: offset of the 16-byte load in the group
  unsigned need = 0;                 // bytes from the group start that the loads touch
  unsigned char cls[2][32] = {};     // per vector byte: 0 digit, 1 separator, 2 token start, 3 unchecked
  unsigned char shuf[2][32] = {};    // vpshufb control per vector (0x80: zero); the two results are or-ed
  unsigned char sgn[32] = {};        // vpshufb control broadcasting each lane's first token byte (its sign) over the lane
};
// K > 0: a decimal shape with the dot at byte K of the token (1 <= K <= L - 2, sign counted): layout class 4 at the dot, and the lane
// controls skip the dot byte, so a lane holds the token's other L - 1 bytes at its top.
constexpr LockGeo lock_geo(unsigned L, unsigned T, unsigned K = 0) {
  LockGeo g;
  g.L = L;
  g.T = T;
  g.S = L + 1;
  g.G = T * g.S;
  if (T == 4 && L <= 7) {
    g.nv = 1;
    g.base[0][1] = 2 * g.S;
  } else if (T == 4) {  // L8: tokens 1 and 3 come from loads 2 bytes later
    g.nv = 2;
    g.base[0][1] = 18;
    g.base[1][0] = 2;
    g.base[1][1] = 20;
  } else if (L <= 3) {
    g.nv = 1;
    g.base[0][1] = 4 * g.S;
  } else {  // narrow L4: tokens 3 and 7 come from loads 4 bytes later
    g.nv = 2;
    g.base[0][1] = 20;
    g.base[1][0] = 4;
    g.base[1][1] = 24;
  }
  for (unsigned v = 0; v < g.nv; ++v)
    for (unsigned h = 0; h < 2; ++h) {
      if (g.base[v][h] + 16 > g.need) g.need = g.base[v][h] + 16;
      for (unsigned j = 0; j < 16; ++j) {
        const unsigned a = g.base[v][h] + j, pos = a % g.S;
        g.cls[v][16 * h + j] = static_cast<unsigned char>(a >= g.G ? 3 : pos == L ? 1 : pos == 0 ? 2 : (K && pos == K) ? 4 : 0);
      }
    }
  const unsigned W = 16 / (T / 2);  // lane bytes
  for (unsigned v = 0; v < 2; ++v)
    for (unsigned b = 0; b < 32; ++b) g.shuf[v][b] = 0x80;
  for (unsigned h = 0; h < 2; ++h)
    for (unsigned i = 0; i < T / 2; ++i) {
      const unsigned t0 = (h * (T / 2) + i) * g.S;  // token start in the group
      unsigned v = 0;
      while (v + 1 < g.nv && !(g.base[v][h] <= t0 && t0 + L <= g.base[v][h] + 16)) ++v;
      const unsigned nb = K ? L - 1 : L;  // bytes of the token that reach the lane
      for (unsigned k = W - nb; k < W; ++k) {
        const unsigned idx = k - (W - nb);
        g.shuf[v][16 * h + i * W + k] = static_cast<unsigned char>(t0 + idx + (K && idx >= K ? 1 : 0) - g.base[v][h]);
      }
      for (unsigned k = 0; k < W; ++k) g.sgn[16 * h + i * W + k] = static_cast<unsigned char>(i * W + (W - nb));
    }
  return g;
}
template <unsigned L, unsigned T>
inline constexpr LockGeo kLockGeo = lock_geo(L, T);
// The decimal shapes of token length L (4 tokens per vector, 64-bit lanes): index K = dot position, 1..L-2.
template <unsigned L>
struct LockGeoDots {
  LockGeo g[9];
};
template <unsigned L>
constexpr LockGeoDots<L> make_lock_geo_dots() {
  LockGeoDots<L> d{};
  for (unsigned K = 1; K + 2 <= L; ++K) d.g[K] = lock_geo(L, 4, K);
  return d;
}
template <unsigned L>
inline constexpr LockGeoDots<L> kLockGeoDots = make_lock_geo_dots<L>();
// Byte classes of 64 bytes of L-byte tokens and separators from a token start (0 digit, 1 separator, 2 token start):
// the pattern a field tail is padded with.
struct LockFill {
  unsigned char pos[64] = {};
};
constexpr LockFill lock_fill(unsigned L) {
  LockFill f;
  for (unsigned i = 0; i < 64; ++i) f.pos[i] = static_cast<unsigned char>(i % (L + 1) == L ? 1 : i % (L + 1) == 0 ? 2 : 0);
  return f;
}
template <unsigned L>
inline constexpr LockFill kLockFill = lock_fill(L);

// Layout test vectors of one locked shape (built once per lock: the separator and sign are runtime bytes).
struct LockVec {
  __m256i lo[2], rng[2];
  __m256d neg;  // sign bit of each double when the shape is negative
};
template <unsigned L, unsigned T>
HL7CORE_HOT LockVec lock_vec(char sep, char sg) {
  constexpr const LockGeo& g = kLockGeo<L, T>;
  LockVec lv;
  const __m256i st = _mm256_set1_epi8(sg ? sg : '0'), strng = _mm256_set1_epi8(sg ? 0 : 9);
  for (unsigned v = 0; v < g.nv; ++v) {
    const __m256i cl = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(g.cls[v]));
    const __m256i md = _mm256_cmpeq_epi8(cl, _mm256_setzero_si256()), ms = _mm256_cmpeq_epi8(cl, _mm256_set1_epi8(1)),
                  mt = _mm256_cmpeq_epi8(cl, _mm256_set1_epi8(2)), ma = _mm256_cmpeq_epi8(cl, _mm256_set1_epi8(3));
    lv.lo[v] = _mm256_or_si256(_mm256_or_si256(_mm256_and_si256(md, _mm256_set1_epi8('0')), _mm256_and_si256(ms, _mm256_set1_epi8(sep))),
                               _mm256_and_si256(mt, st));
    lv.rng[v] = _mm256_or_si256(_mm256_or_si256(_mm256_and_si256(md, _mm256_set1_epi8(9)), ma), _mm256_and_si256(mt, strng));
  }
  lv.neg = _mm256_castsi256_pd(_mm256_set1_epi64x(sg == '-' ? static_cast<long long>(1ull << 63) : 0));
  return lv;
}
template <unsigned L, unsigned T>
HL7CORE_HOT void lock_load(const char* q, __m256i* x) {
  constexpr const LockGeo& g = kLockGeo<L, T>;
  for (unsigned v = 0; v < g.nv; ++v)
    x[v] = _mm256_inserti128_si256(_mm256_castsi128_si256(_mm_loadu_si128(reinterpret_cast<const __m128i*>(q + g.base[v][0]))),
                                   _mm_loadu_si128(reinterpret_cast<const __m128i*>(q + g.base[v][1])), 1);
}
// 0xFF per byte that fits the layout.
template <unsigned L, unsigned T>
HL7CORE_HOT __m256i lock_ok(const __m256i* x, const LockVec& lv) {
  __m256i u = _mm256_sub_epi8(x[0], lv.lo[0]);
  __m256i ok = _mm256_cmpeq_epi8(_mm256_min_epu8(u, lv.rng[0]), u);
  if constexpr (kLockGeo<L, T>.nv == 2) {
    u = _mm256_sub_epi8(x[1], lv.lo[1]);
    ok = _mm256_and_si256(ok, _mm256_cmpeq_epi8(_mm256_min_epu8(u, lv.rng[1]), u));
  }
  return ok;
}
// Token values of a checked group: T = 8: 8 int32 (lane i: token i); T = 4: 64-bit lanes, the value in the low
// dword (L > 4) or the high dword (L <= 4).
template <unsigned L, unsigned T>
HL7CORE_HOT __m256i lock_ints(const __m256i* x) {
  constexpr const LockGeo& g = kLockGeo<L, T>;
  __m256i t = _mm256_shuffle_epi8(x[0], _mm256_loadu_si256(reinterpret_cast<const __m256i*>(g.shuf[0])));
  if constexpr (g.nv == 2)
    t = _mm256_or_si256(t, _mm256_shuffle_epi8(x[1], _mm256_loadu_si256(reinterpret_cast<const __m256i*>(g.shuf[1]))));
  t = _mm256_subs_epu8(t, _mm256_set1_epi8('0'));  // digits 0..9, sign and zero bytes 0
  t = _mm256_maddubs_epi16(t, _mm256_set1_epi16(0x010A));
  t = _mm256_madd_epi16(t, _mm256_set1_epi32(0x00010064));
  if constexpr (T == 4 && L > 4) t = _mm256_add_epi64(_mm256_mul_epu32(t, _mm256_set1_epi64x(10000)), _mm256_srli_epi64(t, 32));
  return t;
}
// Fixed-width tokens whose first byte is '+' or '-' per token (Mode 2 below): the layout test accepts either sign, one vpshufb
// broadcasts each token's sign byte over its lane, a compare with '-' gives the lane mask and the value is negated by (v ^ m) - m.
// frugal: DES-028
struct LockPm {
  __m256i lo[2], rng[2], nstart[2];
};
template <unsigned L, unsigned T>
inline LockPm lock_pm_vec(char sep) {
  constexpr const LockGeo& g = kLockGeo<L, T>;
  LockPm lv{};
  for (unsigned v = 0; v < g.nv; ++v) {
    const __m256i cl = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(g.cls[v]));
    const __m256i md = _mm256_cmpeq_epi8(cl, _mm256_setzero_si256()), ms = _mm256_cmpeq_epi8(cl, _mm256_set1_epi8(1)),
                  mt = _mm256_cmpeq_epi8(cl, _mm256_set1_epi8(2)), ma = _mm256_cmpeq_epi8(cl, _mm256_set1_epi8(3));
    lv.lo[v] = _mm256_or_si256(_mm256_and_si256(md, _mm256_set1_epi8('0')), _mm256_and_si256(ms, _mm256_set1_epi8(sep)));
    lv.rng[v] = _mm256_or_si256(_mm256_or_si256(_mm256_and_si256(md, _mm256_set1_epi8(9)), ma), mt);  // token starts: tested separately
    lv.nstart[v] = _mm256_andnot_si256(mt, _mm256_set1_epi8(-1));
  }
  return lv;
}
// 0xFF per byte that fits the layout (digits and separators exact, token-start bytes '+' or '-').
template <unsigned L, unsigned T>
HL7CORE_HOT __m256i lock_pm_ok(const __m256i* x, const LockPm& lv) {
  constexpr unsigned nv = kLockGeo<L, T>.nv;
  __m256i ok = _mm256_set1_epi8(-1);
  for (unsigned v = 0; v < nv; ++v) {
    const __m256i u = _mm256_sub_epi8(x[v], lv.lo[v]);
    const __m256i base = _mm256_cmpeq_epi8(_mm256_min_epu8(u, lv.rng[v]), u);
    const __m256i sg = _mm256_or_si256(_mm256_cmpeq_epi8(x[v], _mm256_set1_epi8('-')), _mm256_cmpeq_epi8(x[v], _mm256_set1_epi8('+')));
    ok = _mm256_and_si256(ok, _mm256_and_si256(base, _mm256_or_si256(sg, lv.nstart[v])));
  }
  return ok;
}
template <unsigned L, unsigned T>
struct SignCtl {
  unsigned char b[32];
};
template <unsigned L, unsigned T>
constexpr SignCtl<L, T> make_sign_ctl() {  // per lane slot: the byte holding the token's first byte (its sign), broadcast over the slot
  SignCtl<L, T> c{};
  constexpr unsigned W = T == 8 ? 4 : 8;
  for (unsigned h = 0; h < 2; ++h)
    for (unsigned j = 0; j < 16 / W; ++j)
      for (unsigned k = 0; k < W; ++k) c.b[16 * h + j * W + k] = static_cast<unsigned char>(j * W + (W - L));
  return c;
}
template <unsigned L, unsigned T>
inline constexpr SignCtl<L, T> kSignCtl = make_sign_ctl<L, T>();

// Tokens into lanes (vpshufb), the per-token '-' mask when Pm (sm: dword masks for T = 8, qword masks for T = 4), then the two
// 32-bit-lane reduction steps: T = 8 gives 8 int32 magnitudes, T = 4 gives (high 4 digits, low 4 digits) dwords per 64-bit lane.
template <unsigned L, unsigned T, bool Pm>
HL7CORE_HOT __m256i ints_reduce(const __m256i* x, __m256i& sm) {
  constexpr const LockGeo& g = kLockGeo<L, T>;
  __m256i t = _mm256_shuffle_epi8(x[0], _mm256_loadu_si256(reinterpret_cast<const __m256i*>(g.shuf[0])));
  if constexpr (g.nv == 2) t = _mm256_or_si256(t, _mm256_shuffle_epi8(x[1], _mm256_loadu_si256(reinterpret_cast<const __m256i*>(g.shuf[1]))));
  if constexpr (Pm) sm = _mm256_cmpeq_epi8(_mm256_shuffle_epi8(t, _mm256_loadu_si256(reinterpret_cast<const __m256i*>(kSignCtl<L, T>.b))), _mm256_set1_epi8('-'));
  else sm = _mm256_setzero_si256();
  t = _mm256_subs_epu8(t, _mm256_set1_epi8('0'));  // digits 0..9; sign and zero bytes 0
  t = _mm256_maddubs_epi16(t, _mm256_set1_epi16(0x010A));
  return _mm256_madd_epi16(t, _mm256_set1_epi32(0x00010064));
}

// Converts a checked group and sends its first k (1..T) tokens. Pm: the tokens carry '+' or '-' each (ints_reduce's lane masks negate).
template <unsigned L, unsigned T, bool Pm, class Sink>
HL7CORE_HOT void lock_emit(const __m256i* x, const LockVec& lv, Sink& sink, unsigned k) {
  if constexpr (Pm) {
    __m256i sm;
    __m256i t = ints_reduce<L, T, true>(x, sm);
    const __m256d sbit = _mm256_castsi256_pd(_mm256_set1_epi64x(static_cast<long long>(1ull << 63)));
    if constexpr (T == 8) {  // 8 int32 magnitudes in token order, dword masks
      const __m256i m0 = _mm256_cvtepi32_epi64(_mm256_castsi256_si128(sm)), m1 = _mm256_cvtepi32_epi64(_mm256_extracti128_si256(sm, 1));
      const __m256d d0 = _mm256_xor_pd(_mm256_cvtepi32_pd(_mm256_castsi256_si128(t)), _mm256_and_pd(_mm256_castsi256_pd(m0), sbit));
      const __m256d d1 = _mm256_xor_pd(_mm256_cvtepi32_pd(_mm256_extracti128_si256(t, 1)), _mm256_and_pd(_mm256_castsi256_pd(m1), sbit));
      if (k > 4) {
        emit4(sink, d0, 4);
        emit4(sink, d1, k - 4);
      } else {
        emit4(sink, d0, k);
      }
    } else {  // 64-bit lanes (value in the low dword for L > 4, else the high dword), qword masks
      if constexpr (L > 4) t = _mm256_add_epi64(_mm256_mul_epu32(t, _mm256_set1_epi64x(10000)), _mm256_srli_epi64(t, 32));
      const __m256i idx = L > 4 ? _mm256_setr_epi32(0, 2, 4, 6, 0, 2, 4, 6) : _mm256_setr_epi32(1, 3, 5, 7, 1, 3, 5, 7);
      emit4(sink, _mm256_xor_pd(_mm256_cvtepi32_pd(_mm256_castsi256_si128(_mm256_permutevar8x32_epi32(t, idx))), _mm256_and_pd(_mm256_castsi256_pd(sm), sbit)), k);
    }
    return;
  }
  const __m256i t = lock_ints<L, T>(x);
  if constexpr (T == 8) {
    const __m256d d0 = _mm256_xor_pd(_mm256_cvtepi32_pd(_mm256_castsi256_si128(t)), lv.neg);
    const __m256d d1 = _mm256_xor_pd(_mm256_cvtepi32_pd(_mm256_extracti128_si256(t, 1)), lv.neg);
    if (k > 4) {
      emit4(sink, d0, 4);
      emit4(sink, d1, k - 4);
    } else {
      emit4(sink, d0, k);
    }
  } else {
    const __m256i idx = L > 4 ? _mm256_setr_epi32(0, 2, 4, 6, 0, 2, 4, 6) : _mm256_setr_epi32(1, 3, 5, 7, 1, 3, 5, 7);
    emit4(sink, _mm256_xor_pd(_mm256_cvtepi32_pd(_mm256_castsi256_si128(_mm256_permutevar8x32_epi32(t, idx))), lv.neg), k);
  }
}

// Runs locked groups from q (a token start) while they fit the layout: two groups per step, then single groups; a
// field tail shorter than the loads (fewer than `need` bytes) that still has the shape is copied to a local buffer
// pre-filled with the layout ("0..0" tokens and separators), converted as whole groups and truncated to its token
// count. Every load is inside [q, end) or the buffer. Returns where it stopped; st: 0 the field is done (q == end),
// 1 the group at q failed the layout test, 2 the tail at q does not have the shape.
// frugal: DES-026
// frugal: REQ-043
// frugal: REQ-045
// Pm: '+' or '-' on every token (pv tests the layout, the sign is per token); otherwise lv holds the constant sign (or none).
// frugal: REQ-043
// frugal: REQ-059
template <unsigned L, unsigned T, bool Pm>
HL7CORE_HOT __m256i lock_check(const __m256i* x, const LockVec& lv, const LockPm& pv) {
  if constexpr (Pm) return lock_pm_ok<L, T>(x, pv);
  else return lock_ok<L, T>(x, lv);
}
template <unsigned L, unsigned T, bool Pm, class Sink>
HL7CORE_HOT const char* lock_run(const char* q, const char* end, const LockVec& lv, const LockPm& pv, char sep, char sg, Sink& sink,
                                 std::size_t& parsed, int& st) {
  constexpr const LockGeo& g = kLockGeo<L, T>;
  constexpr std::ptrdiff_t G = g.G, need = g.need;
  while (end - q >= G + need) {
    __m256i a[2], b[2];
    lock_load<L, T>(q, a);
    lock_load<L, T>(q + G, b);
    if (_mm256_movemask_epi8(_mm256_and_si256(lock_check<L, T, Pm>(a, lv, pv), lock_check<L, T, Pm>(b, lv, pv))) != -1) break;
    lock_emit<L, T, Pm>(a, lv, sink, T);
    lock_emit<L, T, Pm>(b, lv, sink, T);
    q += 2 * G;
    parsed += 2 * T;
    HL7CORE_NSTAT(groups, 2);
  }
  while (end - q >= need) {
    __m256i a[2];
    lock_load<L, T>(q, a);
    if (_mm256_movemask_epi8(lock_check<L, T, Pm>(a, lv, pv)) != -1) {
      st = 1;
      return q;
    }
    lock_emit<L, T, Pm>(a, lv, sink, T);
    q += G;
    parsed += T;
    HL7CORE_NSTAT(groups, 1);
  }
  const unsigned r = static_cast<unsigned>(end - q);
  if (r == 0) {
    st = 0;
    return q;
  }
  if ((r + 1) % g.S) {
    st = 2;
    return q;
  }
  constexpr unsigned kMaxTok = static_cast<unsigned>(need) / g.S;                    // r < need
  constexpr unsigned kFill = (kMaxTok - 1) / T * g.G + static_cast<unsigned>(need);  // bytes the tail loads touch
  static_assert(kFill <= 64 && need <= 64);
  // buf[32..96): the layout pattern, then the tail bytes over its start: the 32 bytes ending at `end` (in bounds: the
  // sniff saw 32 bytes at or after the field start), plus the 32 at q first when the tail is longer than 32
  alignas(32) char buf[96];
  const __m256i vst = _mm256_set1_epi8(sg ? sg : '0'), vsep = _mm256_set1_epi8(sep), vdig = _mm256_set1_epi8('0');
  for (unsigned h = 0; h < 2; ++h) {
    const __m256i pos = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(kLockFill<L>.pos + 32 * h));
    const __m256i ms = _mm256_cmpeq_epi8(pos, _mm256_set1_epi8(1)), mt = _mm256_cmpeq_epi8(pos, _mm256_set1_epi8(2));
    _mm256_store_si256(reinterpret_cast<__m256i*>(buf + 32 + 32 * h), _mm256_blendv_epi8(_mm256_blendv_epi8(vdig, vsep, ms), vst, mt));
  }
  if (r > 32) _mm256_storeu_si256(reinterpret_cast<__m256i*>(buf + 32), _mm256_loadu_si256(reinterpret_cast<const __m256i*>(q)));
  _mm256_storeu_si256(reinterpret_cast<__m256i*>(buf + r), _mm256_loadu_si256(reinterpret_cast<const __m256i*>(end - 32)));
  const unsigned k = (r + 1) / g.S;
  for (unsigned j = 0; j < k; j += T) {
    __m256i a[2];
    lock_load<L, T>(buf + 32 + j * g.S, a);
    if (_mm256_movemask_epi8(lock_check<L, T, Pm>(a, lv, pv)) != -1) {
      st = 1;
      return q + j * g.S;
    }
    const unsigned n = k - j < T ? k - j : T;
    lock_emit<L, T, Pm>(a, lv, sink, n);
    parsed += n;
    HL7CORE_NSTAT(groups, 1);
  }
  st = 0;
  return end;
}

// Lock at p (a token start, end - p >= 32, lock_sniff found L): the first token's sign byte and separator complete the
// shape, the first group's layout test confirms it (4..8 tokens agree), then lock_run goes on. Returns as
// number_lock32.
// frugal: DES-026
// frugal: REQ-043
template <unsigned L, unsigned T, bool Pm, class Sink>
HL7CORE_HOT int lock_go(const char*& p, const char* end, char sg, Sink& sink, NumberCount& c) {
  const char sep = p[L];
  LockVec lv{};
  LockPm pv{};
  if constexpr (Pm) pv = lock_pm_vec<L, T>(sep);
  else lv = lock_vec<L, T>(sep, sg);
  std::size_t parsed = 0;
  int st = 0;
  const char* const q = lock_run<L, T, Pm>(p, end, lv, pv, sep, Pm ? '+' : sg, sink, parsed, st);
  if (q == p) return -1;
  c.parsed += parsed;
  if constexpr (T == 8) HL7CORE_NSTAT(tok_lock8[L], parsed);
  else HL7CORE_NSTAT(tok_lock[L], parsed);
  HL7CORE_NSTAT(locks, 1);
  if (st == 1) HL7CORE_NSTAT(lock_fails, 1);
  p = q;
  return st ? 1 : 0;
}
// Lock at p with the length L that number_window32 sniffed. Returns -1 (no lock, p unchanged), 0 (field done), 1
// (lock left at p: the window/general path goes on from there).
// frugal: DES-026
template <bool Narrow, bool Pm, class Sink>
HL7CORE_HOT int number_lock_len(const char*& p, const char* end, unsigned L, char sg, Sink& sink, NumberCount& c) {
  constexpr unsigned T = Narrow ? 8 : 4;
  switch (L) {
    case 1: return lock_go<1, T, Pm>(p, end, sg, sink, c);
    case 2: return lock_go<2, T, Pm>(p, end, sg, sink, c);
    case 3: return lock_go<3, T, Pm>(p, end, sg, sink, c);
    case 4: return lock_go<4, T, Pm>(p, end, sg, sink, c);
    case 5: return lock_go<5, 4, Pm>(p, end, sg, sink, c);
    case 6: return lock_go<6, 4, Pm>(p, end, sg, sink, c);
    case 7: return lock_go<7, 4, Pm>(p, end, sg, sink, c);
    default: return lock_go<8, 4, Pm>(p, end, sg, sink, c);
  }
}
// A signed first token tries the constant sign first, then '+'/'-' per token (fixed-width signed fields; REQ-059 parity with the integer
// and float32 locks).
// frugal: REQ-043
// frugal: REQ-043
// frugal: REQ-059
template <bool Narrow, class Sink>
HL7CORE_NOINLINE int number_lock_pm(const char*& p, const char* end, unsigned L, Sink& sink, NumberCount& c) {
  return number_lock_len<Narrow, true>(p, end, L, '+', sink, c);
}
template <bool Narrow, class Sink>
HL7CORE_HOT int number_lock(const char*& p, const char* end, unsigned L, Sink& sink, NumberCount& c) {
  HL7CORE_NSTAT(sniffs, 1);
  const char sg = (*p == '-' || *p == '+') ? *p : 0;
  if (sg && L == 1) return -1;
  const int r = number_lock_len<Narrow, false>(p, end, L, sg, sink, c);
  if (r >= 0 || !sg) return r;
  return number_lock_pm<Narrow>(p, end, L, sink, c);
}
// The array sink's lock runs out of line on a copy of the sink (measured: inlined, the bulk rows were 15-30% slower;
// out of line with the caller's own sink, the window path lost 6% because the sink then lives in memory). The
// callback sink inlines the lock (out of line, its captured state would escape into the call: same 6%).
template <bool Narrow>
HL7CORE_NOINLINE int number_lock32(const char*& p, const char* end, unsigned L, ArraySink& sink, NumberCount& c) {
  return number_lock<Narrow>(p, end, L, sink, c);
}

// Shape-locked decimals (REQ-043 parity with floats_lock): fixed-width tokens [sign]digits '.' digits (L <= 8 bytes, the dot at byte K of every
// token, K counting the sign). The layout test is lock_ok's with the dot as an exact byte, the lane controls skip the dot (LockGeo K), so each
// 64-bit lane holds the digits and the mantissa (at most 7 digits, always exact) comes out of the integer reduction; then double(m) / 10^(L-1-K)
// (the scalar tier's one correctly rounded division) and the sign by xor (so "-0.0" is -0.0 as the scalar tier). Mode 0: unsigned; 1: one sign
// byte at every token start; 2: '+' or '-' per token. Groups of 4 tokens, two groups per step, then single groups.
// frugal: REQ-043
// frugal: DES-029
inline LockVec lock_vec_dot(const LockGeo& g, char sep, char sg) {
  LockVec lv;
  const __m256i st = _mm256_set1_epi8(sg ? sg : '0'), strng = _mm256_set1_epi8(sg ? 0 : 9);
  for (unsigned v = 0; v < g.nv; ++v) {
    const __m256i cl = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(g.cls[v]));
    const __m256i md = _mm256_cmpeq_epi8(cl, _mm256_setzero_si256()), ms = _mm256_cmpeq_epi8(cl, _mm256_set1_epi8(1)),
                  mt = _mm256_cmpeq_epi8(cl, _mm256_set1_epi8(2)), ma = _mm256_cmpeq_epi8(cl, _mm256_set1_epi8(3)),
                  mp = _mm256_cmpeq_epi8(cl, _mm256_set1_epi8(4));
    lv.lo[v] = _mm256_or_si256(_mm256_or_si256(_mm256_and_si256(md, _mm256_set1_epi8('0')), _mm256_and_si256(ms, _mm256_set1_epi8(sep))),
                               _mm256_or_si256(_mm256_and_si256(mt, st), _mm256_and_si256(mp, _mm256_set1_epi8('.'))));
    lv.rng[v] = _mm256_or_si256(_mm256_or_si256(_mm256_and_si256(md, _mm256_set1_epi8(9)), ma), _mm256_and_si256(mt, strng));
  }
  lv.neg = _mm256_castsi256_pd(_mm256_set1_epi64x(0));
  return lv;
}
inline LockPm lock_pm_vec_dot(const LockGeo& g, char sep) {
  LockPm lv{};
  for (unsigned v = 0; v < g.nv; ++v) {
    const __m256i cl = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(g.cls[v]));
    const __m256i md = _mm256_cmpeq_epi8(cl, _mm256_setzero_si256()), ms = _mm256_cmpeq_epi8(cl, _mm256_set1_epi8(1)),
                  mt = _mm256_cmpeq_epi8(cl, _mm256_set1_epi8(2)), ma = _mm256_cmpeq_epi8(cl, _mm256_set1_epi8(3)),
                  mp = _mm256_cmpeq_epi8(cl, _mm256_set1_epi8(4));
    lv.lo[v] = _mm256_or_si256(_mm256_or_si256(_mm256_and_si256(md, _mm256_set1_epi8('0')), _mm256_and_si256(ms, _mm256_set1_epi8(sep))),
                               _mm256_and_si256(mp, _mm256_set1_epi8('.')));
    lv.rng[v] = _mm256_or_si256(_mm256_or_si256(_mm256_and_si256(md, _mm256_set1_epi8(9)), ma), mt);  // token starts: tested separately
    lv.nstart[v] = _mm256_andnot_si256(mt, _mm256_set1_epi8(-1));
  }
  return lv;
}
// Tokens into 64-bit lanes (the dot skipped by the control), the per-token '-' mask when Pm, then the two reduction steps.
template <unsigned L, bool Pm>
HL7CORE_HOT __m256i floats_reduce(const __m256i* x, const LockGeo& gd, __m256i& sm) {
  constexpr unsigned nv = kLockGeo<L, 4>.nv;
  __m256i t = _mm256_shuffle_epi8(x[0], _mm256_loadu_si256(reinterpret_cast<const __m256i*>(gd.shuf[0])));
  if constexpr (nv == 2) t = _mm256_or_si256(t, _mm256_shuffle_epi8(x[1], _mm256_loadu_si256(reinterpret_cast<const __m256i*>(gd.shuf[1]))));
  if constexpr (Pm) sm = _mm256_cmpeq_epi8(_mm256_shuffle_epi8(t, _mm256_loadu_si256(reinterpret_cast<const __m256i*>(gd.sgn))), _mm256_set1_epi8('-'));
  else sm = _mm256_setzero_si256();
  t = _mm256_subs_epu8(t, _mm256_set1_epi8('0'));  // digits 0..9; sign and zero bytes 0
  t = _mm256_maddubs_epi16(t, _mm256_set1_epi16(0x010A));
  return _mm256_madd_epi16(t, _mm256_set1_epi32(0x00010064));
}
// The 4 tokens of a checked group as 4 doubles to the sink.
template <unsigned L, int Mode, class Sink>
HL7CORE_HOT void dlock_emit(const __m256i* x, const LockGeo& gd, __m256d dv, __m256d sbit, Sink& sink) {
  __m256i sm, t = floats_reduce<L, Mode == 2>(x, gd, sm);
  if constexpr (L > 5) t = _mm256_add_epi64(_mm256_mul_epu32(t, _mm256_set1_epi64x(10000)), _mm256_srli_epi64(t, 32));  // more than 4 digits
  const __m256i idx = L > 5 ? _mm256_setr_epi32(0, 2, 4, 6, 0, 2, 4, 6) : _mm256_setr_epi32(1, 3, 5, 7, 1, 3, 5, 7);
  __m256d d = _mm256_div_pd(_mm256_cvtepi32_pd(_mm256_castsi256_si128(_mm256_permutevar8x32_epi32(t, idx))), dv);
  if constexpr (Mode == 2) d = _mm256_xor_pd(d, _mm256_and_pd(_mm256_castsi256_pd(sm), _mm256_castsi256_pd(_mm256_set1_epi64x(static_cast<long long>(1ull << 63)))));
  else if constexpr (Mode == 1) d = _mm256_xor_pd(d, sbit);
  emit4(sink, d, 4);
}
// Runs locked decimal groups from q while they fit the layout; returns where it stopped (a group failed the layout test, or fewer bytes than
// a group's loads remain: the walk goes on from there). fail: stopped on a layout failure.
template <unsigned L, int Mode, class Sink>
HL7CORE_HOT const char* dlock_run(const char* q, const char* end, char sep, char sg, unsigned K, Sink& sink, bool& fail) {
  constexpr std::ptrdiff_t G = 4 * (L + 1), need = kLockGeo<L, 4>.need;
  const LockGeo& gd = kLockGeoDots<L>.g[K];
  const LockVec lv = lock_vec_dot(gd, sep, Mode == 1 ? sg : '\0');
  LockPm pv{};
  if constexpr (Mode == 2) pv = lock_pm_vec_dot(gd, sep);
  const __m256d dv = _mm256_set1_pd(kPow10[L - 1 - K]);  // fraction digits: the token minus the dot and everything up to it
  const __m256d sbit = _mm256_castsi256_pd(_mm256_set1_epi64x(Mode == 1 && sg == '-' ? static_cast<long long>(1ull << 63) : 0));
  const auto ok = [&](const __m256i* x) {
    if constexpr (Mode == 2) return lock_pm_ok<L, 4>(x, pv);
    else return lock_ok<L, 4>(x, lv);
  };
  while (end - q >= 2 * G + need) {
    __m256i a[2], b[2];
    lock_load<L, 4>(q, a);
    lock_load<L, 4>(q + G, b);
    if (_mm256_movemask_epi8(_mm256_and_si256(ok(a), ok(b))) != -1) break;
    dlock_emit<L, Mode>(a, gd, dv, sbit, sink);
    dlock_emit<L, Mode>(b, gd, dv, sbit, sink);
    q += 2 * G;
  }
  while (end - q >= need) {
    __m256i a[2];
    lock_load<L, 4>(q, a);
    if (_mm256_movemask_epi8(ok(a)) != -1) {
      fail = true;
      return q;
    }
    dlock_emit<L, Mode>(a, gd, dv, sbit, sink);
    q += G;
  }
  return q;
}
template <int Mode, class Sink>
HL7CORE_HOT const char* dlock_len(unsigned L, unsigned K, const char* p, const char* end, char sep, char sg, Sink& sink, bool& fail) {
  switch (L) {
    case 3: return dlock_run<3, Mode>(p, end, sep, sg, K, sink, fail);
    case 4: return dlock_run<4, Mode>(p, end, sep, sg, K, sink, fail);
    case 5: return dlock_run<5, Mode>(p, end, sep, sg, K, sink, fail);
    case 6: return dlock_run<6, Mode>(p, end, sep, sg, K, sink, fail);
    case 7: return dlock_run<7, Mode>(p, end, sep, sg, K, sink, fail);
    default: return dlock_run<8, Mode>(p, end, sep, sg, K, sink, fail);
  }
}
// Lock attempt at p (a token start, end - p >= 32) whose token is not a plain integer: the first token's length, dot position and sign byte
// give the shape, the first group's layout test confirms it. A signed first token tries a constant sign first, then '+'/'-' per token. Takes
// whole groups; the rest (a changed shape, a short tail) goes on from the returned p. False when nothing was taken (p unchanged); the caller
// treats that as a failed window.
// frugal: REQ-043
// frugal: DES-029
template <class Sink>
HL7CORE_NOINLINE bool number_dlock(const char*& p, const char* end, char rep, char comp, Sink& sink, NumberCount& c) {
  HL7CORE_NSTAT(sniffs, 1);
  // Cheap sniff on the 32 bytes at p: the separators sit exactly every L + 1 bytes and the dots at the same offset K in every token, so a
  // failing attempt (mixed lengths, no dots) costs a few operations and builds no lock vectors.
  const __m256i v = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(p));
  const unsigned m = static_cast<unsigned>(
      _mm256_movemask_epi8(_mm256_or_si256(_mm256_cmpeq_epi8(v, _mm256_set1_epi8(rep)), _mm256_cmpeq_epi8(v, _mm256_set1_epi8(comp)))));
  if (!m) return false;
  const unsigned L = static_cast<unsigned>(std::countr_zero(m));
  if (L < 3 || L > 8) return false;
  const std::uint32_t lim = static_cast<std::uint32_t>((std::uint64_t{2} << (31u - static_cast<unsigned>(std::countl_zero(m)))) - 1);  // up to the last separator
  if (m != (kStrideMask[L] & lim)) return false;
  const unsigned mdot = static_cast<unsigned>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(v, _mm256_set1_epi8('.')))) & lim;
  const unsigned md = mdot & ((1u << L) - 1);
  if (std::popcount(md) != 1) return false;
  const unsigned K = static_cast<unsigned>(std::countr_zero(md));
  if (K == 0 || mdot != (m >> (L - K))) return false;
  const char sep = p[L];
  const char sg = (*p == '-' || *p == '+') ? *p : 0;
  if (K + 2 > L || (sg && K < 2)) return false;
  bool fail = false;
  const char* q = p;
  if (!sg) {
    q = dlock_len<0>(L, K, p, end, sep, sg, sink, fail);
  } else {
    q = dlock_len<1>(L, K, p, end, sep, sg, sink, fail);
    if (q == p) {
      fail = false;
      q = dlock_len<2>(L, K, p, end, sep, sg, sink, fail);
    }
  }
  if (q == p) return false;
  const std::size_t n = static_cast<std::size_t>(q - p) / (L + 1);
  c.parsed += n;
  HL7CORE_NSTAT(tok_dlock, n);
  HL7CORE_NSTAT(groups, n / 4);
  HL7CORE_NSTAT(locks, 1);
  if (fail) HL7CORE_NSTAT(lock_fails, 1);
  p = q;
  return true;
}
// The array sink runs on a copy (as number_lock32: the caller's sink stays in registers).
template <class Sink>
HL7CORE_HOT bool number_dlock_as(const char*& p, const char* end, char rep, char comp, Sink& sink, NumberCount& c) {
  if constexpr (std::is_same_v<Sink, ArraySink>) {
    ArraySink loc = sink;
    const bool r = number_dlock(p, end, rep, comp, loc, c);
    sink.n = loc.n;
    return r;
  } else {
    return number_dlock(p, end, rep, comp, sink, c);
  }
}
#endif

#if HL7CORE_NUMBER_WINDOW
// Separator masks of 16 bytes of equal L-byte tokens from a token start: bits L, 2L+1, 3L+2, ...
constexpr std::uint32_t stride_mask16(unsigned L) {
  std::uint32_t m = 0;
  for (unsigned b = L; b < 16; b += L + 1) m |= 1u << b;
  return m;
}
inline constexpr std::uint32_t kStrideMask16[9] = {0,
                                                   stride_mask16(1), stride_mask16(2), stride_mask16(3), stride_mask16(4),
                                                   stride_mask16(5), stride_mask16(6), stride_mask16(7), stride_mask16(8)};
// 16-byte window with a whole-window validity test (S3c, SSE2 only), for windows whose tokens differ in length or sign; equal-length windows keep the
// per-token validity loop (see below). Like number_window32: the bytes up to the last separator must be digits |
// separators | signs at token starts, a digit after every sign, no token of 9+ bytes (sign and digits fit the 8-byte token word); the complete
// tokens are then converted by swar_value without a per-token validity test, the sign or-ed into bit 63 (so "-0" gives -0.0). Returns 0 when
// the whole prefix was taken (p is past the last separator), 1 when it stopped at an offending token (p is at that token, the tokens before it
// were converted), 2 when the window has no separator (nothing taken). Token loads read 8 bytes at the token, or the 8 bytes ending at `end`.
// frugal: DES-030
// frugal: REQ-043
template <class Sink>
HL7CORE_HOT int number_window16(const char*& p, const char* end, __m128i vrep, __m128i vcomp, Sink& sink, NumberCount& c) {
  const __m128i x = _mm_loadu_si128(reinterpret_cast<const __m128i*>(p));
  const std::uint32_t msep = static_cast<std::uint32_t>(_mm_movemask_epi8(_mm_or_si128(_mm_cmpeq_epi8(x, vrep), _mm_cmpeq_epi8(x, vcomp))));
  HL7CORE_NSTAT(windows16, 1);
  if (!msep) return 2;
  {  // Equal-length tokens (separators exactly every L + 1 bytes): per-token validity predicts well and the window test would only add its fixed cost.
    const unsigned L0 = static_cast<unsigned>(std::countr_zero(msep));
    const std::uint32_t lim = static_cast<std::uint32_t>((std::uint64_t{2} << (31u - static_cast<unsigned>(std::countl_zero(msep)))) - 1);
    if (L0 - 1 < 8 && msep == (kStrideMask16[L0] & lim)) {
      std::uint32_t mk = msep;
      const char* st = p;
      unsigned k = 0;
      while (mk) {
        const char* const e = p + std::countr_zero(mk);
        mk &= mk - 1;
        std::size_t len = static_cast<std::size_t>(e - st);
        const char c0 = *st;
        const std::size_t sign = (c0 == '-') | (c0 == '+');
        const char* const s0 = st + sign;
        len -= sign;
        std::uint64_t val;
        if (len - 1 < 8 && end - s0 >= 8 && swar_int(s0, static_cast<unsigned>(len), val)) {
          const double r = static_cast<double>(val);
          sink.one(c0 == '-' ? -r : r);
          ++k;
          st = e + 1;
        } else {
          c.parsed += k;
          HL7CORE_NSTAT(tok_w16, k);
          p = st;
          return 1;
        }
      }
      c.parsed += k;
      HL7CORE_NSTAT(tok_w16, k);
      p = st;
      return 0;
    }
  }
  const __m128i d = _mm_sub_epi8(x, _mm_set1_epi8('0'));
  const std::uint32_t mdig = static_cast<std::uint32_t>(_mm_movemask_epi8(_mm_cmpeq_epi8(_mm_min_epu8(d, _mm_set1_epi8(9)), d)));
  const std::uint32_t mneg = static_cast<std::uint32_t>(_mm_movemask_epi8(_mm_cmpeq_epi8(x, _mm_set1_epi8('-'))));
  const std::uint32_t msg = mneg | static_cast<std::uint32_t>(_mm_movemask_epi8(_mm_cmpeq_epi8(x, _mm_set1_epi8('+'))));
  unsigned last = 31u - static_cast<unsigned>(std::countl_zero(msep));
  const std::uint32_t wm = (2u << last) - 1;           // bytes 0..last
  const std::uint32_t sg = msg & ((msep << 1) | 1u);   // signs at token starts
  std::uint32_t run8 = mdig & (mdig >> 1);             // runs of 2+ digits
  run8 &= run8 >> 2;                                   // 4+
  run8 &= run8 >> 4;                                   // 8+ (bit i: i..i+7)
  const std::uint32_t run9 = run8 & (mdig >> 8);       // 9+
  const std::uint32_t bad = (~(mdig | msep | sg) | ((sg << 1) & ~mdig) | run9 | ((sg << 1) & run8)) & wm;
  std::uint32_t m = msep;
  if (bad) {  // keep the tokens that end before the first offending byte; the caller parses the next one
    m &= (1u << std::countr_zero(bad)) - 1;
    if (!m) return 1;
    last = 31u - static_cast<unsigned>(std::countl_zero(m));
  }
  unsigned s = 0, k = 0;
  while (m) {
    const unsigned e = static_cast<unsigned>(std::countr_zero(m));
    m &= m - 1;
    if (e == s) {  // empty token
      ++s;
      continue;
    }
    const unsigned sgn = (msg >> s) & 1u, neg = (mneg >> s) & 1u;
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
    sink.one(std::bit_cast<double>(std::bit_cast<std::uint64_t>(static_cast<double>(swar_value(y))) | (static_cast<std::uint64_t>(neg) << 63)));
    ++k;
    s = e + 1;
  }
  c.parsed += k;
  HL7CORE_NSTAT(tok_w16, k);
  p += last + 1;
  return bad ? 1 : 0;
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
  [[maybe_unused]] unsigned snooze = 0, wait = 1;  // lock variants: windows without a lock attempt; next pause
#endif
  while (p != end) {
#if HL7CORE_NUMBER_WINDOW32
    if constexpr (Win == NumWin::w32 || Win == NumWin::lock4 || Win == NumWin::lock8) {
      if (!cool && end - p >= 32) {
        const char* p0 = p;
        bool ok;
        if constexpr (Win != NumWin::w32) {
          // Shape lock (S2b): the window's own stride test is the sniff (no extra work on other windows); the lock
          // runs out of line. A lock attempt that fails at once (equal lengths but mixed signs or separators) pauses
          // the attempts for 1, 2, 4 .. 16 windows; a lock that ran resets the pause.
          unsigned L = 0;
          ok = number_window32(p, end, vrep32, vcomp32, sink, c, snooze ? nullptr : &L);
          if (snooze) --snooze;
          if (L) {
            int r;
            if constexpr (std::is_same_v<Sink, ArraySink>) {
              ArraySink loc = sink;
              r = number_lock32<Win == NumWin::lock8>(p, end, L, loc, c);
              sink.n = loc.n;
            } else {
              r = number_lock<Win == NumWin::lock8>(p, end, L, sink, c);
            }
            if (r < 0) {
              HL7CORE_NSTAT(sniff_backoffs, 1);
              snooze = wait;
              if (wait < 16) wait *= 2;
            } else {
              wait = 1;
              if (r != 1 || end - p < 32) continue;
            }
            p0 = p;
            ok = number_window32(p, end, vrep32, vcomp32, sink, c);
          }
        } else {
          ok = number_window32(p, end, vrep32, vcomp32, sink, c);
        }
        if (ok) {
          backoff = 9;
          continue;
        }
        // The token at p is not a plain integer: it goes to the general path (the 16-byte window below would fail on
        // it too). After a window that made progress, the shape is sniffed again right after that one token; windows
        // that fail at once (decimal data, a shape no kernel takes) back off exponentially (9..72 general tokens),
        // so thrashing costs no more than the general path. Measured: a fixed 9 cost decimals 5% (dec_fixed2).
        if constexpr (Win != NumWin::w32) {  // a decimal run of fixed-width tokens locks like an integer one (number_dlock)
          if (p == p0 && number_dlock_as(p, end, rep, comp, sink, c)) {
            backoff = 9;
            continue;
          }
        }
        if (p != p0) {
          backoff = 9;
          cool = 1;
        } else {
          HL7CORE_NSTAT(backoffs, 1);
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
      const int r = number_window16(p, end, vrep, vcomp, sink, c);  // 0: the window was taken, 1: stopped at an offending token, 2: no separator
      if (r == 0) continue;
      if (r == 1) cool = 8;
     }
    }
#endif
    char ch = *p;
    if (ch == rep || ch == comp) {  // empty token
      ++p;
      continue;
    }
    const char* const t = p;
    HL7CORE_NSTAT(tok_general, 1);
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
inline constexpr NumWin kNumWinMax = NumWin::lock8, kNumWin = NumWin::lock8;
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
inline NumberCount for_each_number_f64(std::string_view obx5, const Separators& seps, F&& f) {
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
inline std::size_t decode_numbers_f64(std::string_view obx5, const Separators& seps, double* out, std::size_t cap,
                                      NumberCount& c) {
  detail::ArraySink sink{out, cap};
  c = detail::number_walk_as<detail::kNumWin>(obx5, seps, sink);
  return sink.n;
}

// ---- decode_ints: typed integer decode (REQ-048, DES-028; plan velvety-petting-dream) ---------------------------------
// Tokens are split on rep and comp as in for_each_number (empty tokens are skipped). A token that is a plain integer
// ([+-]digits, any number of digits, leading zeros allowed) and fits I is stored; every other non-empty token (decimal, exponent,
// junk, sign only, out of range, negative for an unsigned I other than -0) is counted in `bad`. `parsed` counts the integers
// that fit, also those past capacity; the return value is how many were stored (min(parsed, cap)). Nothing at or past
// out + cap is written; vector stores of the locked kernels need 16 free slots and are not used when fewer are left.
using IntCount = NumberCount;

namespace detail {
template <class I>
inline constexpr bool kIntType = std::is_same_v<I, std::int16_t> || std::is_same_v<I, std::uint16_t> ||
                                 std::is_same_v<I, std::int32_t> || std::is_same_v<I, std::uint32_t>;

// True when all 8 bytes are digit values 0..9 (the swar_int test on an already xor-ed word).
HL7CORE_HOT bool digits_ok8(std::uint64_t x) {
  return ((((x & 0x7F7F7F7F7F7F7F7Full) + 0x7676767676767676ull) | x) & 0x8080808080808080ull) == 0;
}
// The value of a range-checked sign and magnitude as I; false when it does not fit.
template <class I>
HL7CORE_HOT bool int_fit(bool neg, std::uint64_t m, I& v) {
  if constexpr (!std::is_signed_v<I>) {
    const std::int64_t sv = neg ? -static_cast<std::int64_t>(m) : static_cast<std::int64_t>(m);
    if (sv < 0 || sv > static_cast<std::int64_t>(std::numeric_limits<I>::max())) return false;
    v = static_cast<I>(sv);
    return true;
  }
  // Branch-free sign: the largest magnitude is max (+ 1 when negative; the negation is a two's complement select).
  const std::uint64_t n = static_cast<std::uint64_t>(neg);
  const std::uint64_t mx = static_cast<std::uint64_t>(std::numeric_limits<I>::max());
  const std::uint64_t lim = std::is_signed_v<I> ? mx + n : mx & (n - 1);
  if (m > lim) return false;
  v = static_cast<I>((m ^ (~n + 1)) + n);
  return true;
}
// Skips an optional '-'/'+' at p and returns whether it was '-'. Branch-free: a random sign byte mispredicted (13-15 cycles on
// `tiny/<signed>/tNs`); the digit loads now wait on the sign test, which costs unsigned data 0-5 cycles (docs/SIMD_BASELINE.md).
template <class I>
HL7CORE_HOT bool int_sign(const char*& p) {
  const bool neg = *p == '-';
  p += static_cast<std::size_t>(neg | (*p == '+'));
  return neg;
}
// Scalar tier: the token [t, t + n) (n >= 1, no separator inside, hi = end of the text) to I. False when it is not a plain
// integer or does not fit. 1-10 digits: one branch-free SWAR conversion with a validity test (8-byte loads at the token, or the 8
// bytes ending at its end for the head of 9-10 digits; the text must have 8 readable bytes at the token start, else the byte loop
// below runs); more digits (leading zeros), or a token near the end of the text: the byte loop, which detects overflow without wrapping.
// frugal: REQ-048
template <class I>
HL7CORE_HOT bool int_token(const char* t, std::size_t n, I& v, const char* hi) {
  const char* p = t;
  const char* const e = t + n;
  const bool neg = int_sign<I>(p);
  const std::size_t nd = static_cast<std::size_t>(e - p);
  if (nd - 1 < 10) {  // 1..10 digits (nd == 0 wraps to a large value)
    std::uint64_t w;
    if (nd <= 8 && hi - p >= 8) {
      std::memcpy(&w, p, 8);
      const std::uint64_t x = (w ^ 0x3030303030303030ull) << (8 * (8 - nd));
      if (!digits_ok8(x)) return false;
      return int_fit<I>(neg, swar_value(x), v);
    }
    if (nd > 8) {  // head of 1-2 digits, then the last 8 digits (inside the token)
      const unsigned d0 = static_cast<unsigned char>(p[0]) - static_cast<unsigned>('0');
      const unsigned d1 = static_cast<unsigned char>(p[1]) - static_cast<unsigned>('0');
      std::memcpy(&w, e - 8, 8);
      const std::uint64_t x = w ^ 0x3030303030303030ull;
      if (d0 > 9 || (nd == 10 && d1 > 9) || !digits_ok8(x)) return false;
      const std::uint64_t head = nd == 10 ? d0 * 10 + d1 : d0;
      return int_fit<I>(neg, head * 100000000ull + swar_value(x), v);
    }
  }
  if (p == e) return false;
  std::uint64_t m = 0;
  bool over = false;  // once the magnitude reaches 2^40 it exceeds every supported type however many zeros follow
  for (; p != e; ++p) {
    const unsigned d = static_cast<unsigned char>(*p) - static_cast<unsigned>('0');
    if (d > 9) return false;
    if (m < (std::uint64_t{1} << 40)) m = m * 10 + d;
    else over = true;
  }
  if (over) return false;
  return int_fit<I>(neg, m, v);
}

#if HL7CORE_NUMBER_WINDOW32
// Typed locked kernels. A locked shape (see lock_geo) holds T tokens of L bytes per vector; here 8 tokens become 8 int32. L <= 4:
// lock_ints<L, 8> (32-bit lanes, two reduction steps). L >= 5: two registers of 4 tokens, each reduced in 32-bit lanes to
// (high 4 digits, low 4 digits) dwords, combined by packus_epi32 + madd_epi16(10000, 1) + permute4x64 (no 64-bit lanes).
// frugal: DES-028
// The 8 tokens at q (S = L + 1 bytes apart) as 8 int32 in token order, sign applied. Mode 0: unsigned digits; 1: every token starts
// with the same sign byte (lv tests it; neg: it is '-'); 2: every token starts with '+' or '-' (pv tests it, a per-token mask negates).
// False when the layout test fails for any byte the loads cover.
// frugal: DES-028
// frugal: REQ-048
template <unsigned L, int Mode>
HL7CORE_HOT bool ints_conv8(const char* q, const LockVec& lv, const LockPm& pv, bool neg, __m256i& v) {
  constexpr unsigned S = L + 1, T = L <= 4 ? 8 : 4;
  constexpr bool Pm = Mode == 2;
  if constexpr (T == 8) {
    __m256i x[2], sm;
    lock_load<L, 8>(q, x);
    if constexpr (Pm) {
      if (_mm256_movemask_epi8(lock_pm_ok<L, 8>(x, pv)) != -1) return false;
    } else {
      if (_mm256_movemask_epi8(lock_ok<L, 8>(x, lv)) != -1) return false;
    }
    v = ints_reduce<L, 8, Pm>(x, sm);
    if constexpr (Pm) v = _mm256_sub_epi32(_mm256_xor_si256(v, sm), sm);
  } else {
    __m256i a[2], b[2], sx, sy;
    lock_load<L, 4>(q, a);
    lock_load<L, 4>(q + 4 * S, b);
    if constexpr (Pm) {
      if (_mm256_movemask_epi8(_mm256_and_si256(lock_pm_ok<L, 4>(a, pv), lock_pm_ok<L, 4>(b, pv))) != -1) return false;
    } else {
      if (_mm256_movemask_epi8(_mm256_and_si256(lock_ok<L, 4>(a, lv), lock_ok<L, 4>(b, lv))) != -1) return false;
    }
    const __m256i X = ints_reduce<L, 4, Pm>(a, sx), Y = ints_reduce<L, 4, Pm>(b, sy);
    v = _mm256_madd_epi16(_mm256_packus_epi32(X, Y), _mm256_set1_epi32(0x00012710));
    if constexpr (Pm) {
      const __m256i m = _mm256_packs_epi32(sx, sy);  // the same token order as v (before the final permute)
      v = _mm256_sub_epi32(_mm256_xor_si256(v, m), m);
    }
    v = _mm256_permute4x64_epi64(v, 0xD8);
  }
  if constexpr (Mode == 1) {
    if (neg) v = _mm256_sub_epi32(_mm256_setzero_si256(), v);
  }
  return true;
}
// Range test and packed store of 16 values (v0 = tokens 0-7, v1 = 8-15) for a 16-bit I. False when a value does not fit.
template <class I>
HL7CORE_HOT bool ints_store16(I* out, __m256i v0, __m256i v1) {
  const __m256i c65535 = _mm256_set1_epi32(65535);
  __m256i in0, in1;
  if constexpr (std::is_signed_v<I>) {
    const __m256i c = _mm256_set1_epi32(32768);
    const __m256i w0 = _mm256_add_epi32(v0, c), w1 = _mm256_add_epi32(v1, c);
    in0 = _mm256_cmpeq_epi32(_mm256_min_epu32(w0, c65535), w0);
    in1 = _mm256_cmpeq_epi32(_mm256_min_epu32(w1, c65535), w1);
  } else {  // negative values are huge as unsigned: not in range (the lock excludes '-' for unsigned types anyway)
    in0 = _mm256_cmpeq_epi32(_mm256_min_epu32(v0, c65535), v0);
    in1 = _mm256_cmpeq_epi32(_mm256_min_epu32(v1, c65535), v1);
  }
  if (_mm256_movemask_epi8(_mm256_and_si256(in0, in1)) != -1) return false;
  const __m256i pk = std::is_signed_v<I> ? _mm256_packs_epi32(v0, v1) : _mm256_packus_epi32(v0, v1);
  _mm256_storeu_si256(reinterpret_cast<__m256i*>(out), _mm256_permute4x64_epi64(pk, 0xD8));
  return true;
}
// Runs blocks of 16 locked tokens from q (a token start) while the layout holds and room remains. Returns where it stopped:
// q at a token start (a layout failure, or fewer than a block of input or output left); the scalar tier goes on from there.
// A block whose layout holds but has a value out of range is converted token by token (the offsets are known): the stored
// values stay dense and the others are counted bad.
// frugal: DES-028
// frugal: REQ-048
template <class I, unsigned L, int Mode>
HL7CORE_HOT const char* ints_lock_run(const char* q, const char* end, char sep, char sg, I* out, std::size_t cap, std::size_t& j, IntCount& c) {
  constexpr unsigned S = L + 1, T = L <= 4 ? 8 : 4;
  constexpr std::ptrdiff_t blk = 16 * S + static_cast<std::ptrdiff_t>(kLockGeo<L, T>.need);
  const LockVec lv = lock_vec<L, T>(sep, Mode == 1 ? sg : '\0');
  LockPm pv{};
  if constexpr (Mode == 2) pv = lock_pm_vec<L, T>(sep);
  const bool neg = sg == '-';
  while (end - q >= blk && cap - j >= 16) {
    __m256i v0, v1;
    if (!(ints_conv8<L, Mode>(q, lv, pv, neg, v0) && ints_conv8<L, Mode>(q + 8 * S, lv, pv, neg, v1))) {
      HL7CORE_NSTAT(ints_layout_exits, 1);
      return q;
    }
    bool fits = true;
    if constexpr (sizeof(I) == 2) {
      fits = ints_store16<I>(out + j, v0, v1);
    } else {
      if constexpr (Mode == 2 && !std::is_signed_v<I>) fits = _mm256_movemask_ps(_mm256_castsi256_ps(_mm256_or_si256(v0, v1))) == 0;  // uint32: only -0
      if (fits) {
        _mm256_storeu_si256(reinterpret_cast<__m256i*>(out + j), v0);
        _mm256_storeu_si256(reinterpret_cast<__m256i*>(out + j + 8), v1);
      }
    }
    if (!fits) {
      HL7CORE_NSTAT(ints_range_blocks, 1);
      HL7CORE_NSTAT(ints_scalar_tok, 16);  // converted token by token (the layout holds, so the offsets are known)
      for (unsigned t = 0; t < 16; ++t) {
        I v;
        if (int_token<I>(q + t * S, L, v, end)) {
          ++c.parsed;
          out[j++] = v;
        } else {
          ++c.bad;
        }
      }
      q += 16 * S;
      continue;
    }
    j += 16;
    c.parsed += 16;
    HL7CORE_NSTAT(ints_lock_tok, 16);
    q += 16 * S;
  }
  return q;
}
template <class I, int Mode>
HL7CORE_HOT const char* ints_lock_len(unsigned L, const char* p, const char* end, char sep, char sg, I* out, std::size_t cap, std::size_t& j, IntCount& c) {
  switch (L) {
    case 1: return ints_lock_run<I, 1, Mode>(p, end, sep, sg, out, cap, j, c);
    case 2: return ints_lock_run<I, 2, Mode>(p, end, sep, sg, out, cap, j, c);
    case 3: return ints_lock_run<I, 3, Mode>(p, end, sep, sg, out, cap, j, c);
    case 4: return ints_lock_run<I, 4, Mode>(p, end, sep, sg, out, cap, j, c);
    case 5: return ints_lock_run<I, 5, Mode>(p, end, sep, sg, out, cap, j, c);
    case 6: return ints_lock_run<I, 6, Mode>(p, end, sep, sg, out, cap, j, c);
    case 7: return ints_lock_run<I, 7, Mode>(p, end, sep, sg, out, cap, j, c);
    default: return ints_lock_run<I, 8, Mode>(p, end, sep, sg, out, cap, j, c);
  }
}
// Lock attempt at p (a token start, not a separator): the first token's length and sign byte give the shape, the first block's
// layout test confirms it. A signed first token tries a constant sign (Mode 1) and, when the first block fails, a '+'/'-' per token
// (Mode 2: fixed-width fields); pm_hint remembers which of the two worked last and is tried first. Returns false when nothing was
// taken (p unchanged).
template <class I>
HL7CORE_HOT bool ints_lock(const char*& p, const char* end, char rep, char comp, I* out, std::size_t cap, std::size_t& j, IntCount& c, bool& pm_hint) {
  if (end - p < 64 || cap - j < 16) return false;
  HL7CORE_NSTAT(ints_sniffs, 1);
  const __m128i v = _mm_loadu_si128(reinterpret_cast<const __m128i*>(p));
  const unsigned m = static_cast<unsigned>(_mm_movemask_epi8(_mm_or_si128(_mm_cmpeq_epi8(v, _mm_set1_epi8(rep)), _mm_cmpeq_epi8(v, _mm_set1_epi8(comp)))));
  if (!m) return false;
  const unsigned L = static_cast<unsigned>(std::countr_zero(m));
  if (L == 0 || L > 8) return false;
  const char sep = p[L];
  const char sg = (*p == '-' || *p == '+') ? *p : 0;
  if (sg && L == 1) return false;
  const char* q = p;
  if (!sg) {
    q = ints_lock_len<I, 0>(L, p, end, sep, sg, out, cap, j, c);
  } else {
    // a constant '-' cannot fit an unsigned type (only -0 does), so unsigned types go straight to the per-token sign shape
    const bool const_ok = std::is_signed_v<I> || sg == '+';
    if (const_ok && !pm_hint) q = ints_lock_len<I, 1>(L, p, end, sep, sg, out, cap, j, c);
    if (q == p) {
      q = ints_lock_len<I, 2>(L, p, end, sep, sg, out, cap, j, c);
      if (q != p) pm_hint = true;
    }
    if (q == p && const_ok && pm_hint) {
      q = ints_lock_len<I, 1>(L, p, end, sep, sg, out, cap, j, c);
      if (q != p) pm_hint = false;
    }
  }
  if (q == p) return false;
  HL7CORE_NSTAT(ints_locks, 1);
  p = q;
  return true;
}
// Typed 32-byte window for fields that do not lock (mixed lengths, per-token signs). As number_window32: one separator mask, one
// validity test for the whole prefix up to the last separator (digits | separators | signs at token starts, a digit after every
// sign, no 9+ digit run, no sign + 8 digits, no empty token); the complete tokens are then converted 8 per vector (each token's 8
// bytes shifted to the top of a word, two registers of 4 reduced in 32-bit lanes, packus + madd, sign by (v ^ m) - m from the sign
// bits) and stored as one or two full vectors (scratch past the last value, inside cap: the caller has 16 free slots). Nothing is
// stored and 0 returned when the window is not usable or a value does not fit I; p moves past the last separator otherwise.
// frugal: DES-028
// frugal: REQ-048
template <class I>
HL7CORE_HOT unsigned ints_window(const char*& p, __m256i vrep, __m256i vcomp, I* out, std::size_t& j, IntCount& c) {
  const __m256i x = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(p));
  const std::uint32_t msep = static_cast<std::uint32_t>(_mm256_movemask_epi8(_mm256_or_si256(_mm256_cmpeq_epi8(x, vrep), _mm256_cmpeq_epi8(x, vcomp))));
  if (!msep || (msep & ((msep << 1) | 1u))) return 0;  // no separator, or an empty token
  const __m256i d = _mm256_sub_epi8(x, _mm256_set1_epi8('0'));
  const std::uint32_t mdig = static_cast<std::uint32_t>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(_mm256_min_epu8(d, _mm256_set1_epi8(9)), d)));
  const std::uint32_t mneg = static_cast<std::uint32_t>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(x, _mm256_set1_epi8('-'))));
  const std::uint32_t msg = mneg | static_cast<std::uint32_t>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(x, _mm256_set1_epi8('+'))));
  const unsigned last = 31u - static_cast<unsigned>(std::countl_zero(msep));
  const std::uint32_t wm = static_cast<std::uint32_t>((std::uint64_t{2} << last) - 1);
  const std::uint32_t sg = msg & ((msep << 1) | 1u);  // signs at token starts
  std::uint32_t run8 = mdig & (mdig >> 1);
  run8 &= run8 >> 2;
  run8 &= run8 >> 4;  // bit i: digits i..i+7
  const std::uint32_t run9 = run8 & (mdig >> 8);
  if ((((~(mdig | msep | sg)) | ((sg << 1) & ~mdig) | run9 | ((sg << 1) & run8)) & wm) != 0) return 0;
  const unsigned na = static_cast<unsigned>(std::popcount(msep));  // 1..16
  const unsigned ng = (na + 7) / 8;
  __m256i v[2];
  std::uint32_t m = msep;
  unsigned s = 0;
  for (unsigned g = 0; g < ng; ++g) {
    std::uint64_t y[8];
    unsigned nb = 0;
    for (unsigned i = 0; i < 8; ++i) {
      const unsigned e = static_cast<unsigned>(std::countr_zero(m));  // 32 for the padding lanes: their values are never stored
      m &= m - 1;
      std::uint64_t w;
      std::memcpy(&w, p + (s & 31u), 8);
      y[i] = w << ((8 * (8 - (e - s))) & 63u);
      nb |= ((mneg >> (s & 31u)) & 1u) << i;
      s = e + 1;
    }
    const auto red = [](std::uint64_t a, std::uint64_t b, std::uint64_t cc, std::uint64_t dd) {
      __m256i t = _mm256_set_epi64x(static_cast<long long>(dd), static_cast<long long>(cc), static_cast<long long>(b), static_cast<long long>(a));
      t = _mm256_subs_epu8(t, _mm256_set1_epi8('0'));  // digits 0..9; the sign byte and the zero fill become 0
      t = _mm256_maddubs_epi16(t, _mm256_set1_epi16(0x010A));
      return _mm256_madd_epi16(t, _mm256_set1_epi32(0x00010064));
    };
    const __m256i X = red(y[0], y[1], y[2], y[3]), Y = red(y[4], y[5], y[6], y[7]);
    __m256i vm = _mm256_permute4x64_epi64(_mm256_madd_epi16(_mm256_packus_epi32(X, Y), _mm256_set1_epi32(0x00012710)), 0xD8);
    const __m256i lane = _mm256_setr_epi32(1, 2, 4, 8, 16, 32, 64, 128);
    const __m256i ng_mask = _mm256_cmpeq_epi32(_mm256_and_si256(_mm256_set1_epi32(static_cast<int>(nb)), lane), lane);
    v[g] = _mm256_sub_epi32(_mm256_xor_si256(vm, ng_mask), ng_mask);
  }
  if (ng == 1) v[1] = v[0];
  // range: only the lanes that hold tokens count
  const __m256i idx = _mm256_setr_epi32(0, 1, 2, 3, 4, 5, 6, 7);
  const __m256i live0 = _mm256_cmpgt_epi32(_mm256_set1_epi32(static_cast<int>(na < 8 ? na : 8)), idx);
  const __m256i live1 = _mm256_cmpgt_epi32(_mm256_set1_epi32(static_cast<int>(na > 8 ? na - 8 : 0)), idx);
  __m256i out0 = _mm256_setzero_si256(), out1 = out0;  // lanes that do not fit
  if constexpr (sizeof(I) == 2) {
    const __m256i c65535 = _mm256_set1_epi32(65535);
    if constexpr (std::is_signed_v<I>) {
      const __m256i c = _mm256_set1_epi32(32768);
      const __m256i w0 = _mm256_add_epi32(v[0], c), w1 = _mm256_add_epi32(v[1], c);
      out0 = _mm256_xor_si256(_mm256_cmpeq_epi32(_mm256_min_epu32(w0, c65535), w0), _mm256_set1_epi32(-1));
      out1 = _mm256_xor_si256(_mm256_cmpeq_epi32(_mm256_min_epu32(w1, c65535), w1), _mm256_set1_epi32(-1));
    } else {
      out0 = _mm256_xor_si256(_mm256_cmpeq_epi32(_mm256_min_epu32(v[0], c65535), v[0]), _mm256_set1_epi32(-1));
      out1 = _mm256_xor_si256(_mm256_cmpeq_epi32(_mm256_min_epu32(v[1], c65535), v[1]), _mm256_set1_epi32(-1));
    }
  } else if constexpr (!std::is_signed_v<I>) {  // uint32: only -0 may be negative
    out0 = _mm256_cmpgt_epi32(_mm256_setzero_si256(), v[0]);
    out1 = _mm256_cmpgt_epi32(_mm256_setzero_si256(), v[1]);
  }
  if (_mm256_movemask_epi8(_mm256_or_si256(_mm256_and_si256(out0, live0), _mm256_and_si256(out1, live1))) != 0) return 0;
  if constexpr (sizeof(I) == 2) {
    const __m256i pk = std::is_signed_v<I> ? _mm256_packs_epi32(v[0], v[1]) : _mm256_packus_epi32(v[0], v[1]);
    _mm256_storeu_si256(reinterpret_cast<__m256i*>(out + j), _mm256_permute4x64_epi64(pk, 0xD8));
  } else {
    _mm256_storeu_si256(reinterpret_cast<__m256i*>(out + j), v[0]);
    if (ng == 2) _mm256_storeu_si256(reinterpret_cast<__m256i*>(out + j + 8), v[1]);
  }
  j += na;
  c.parsed += na;
  p += last + 1;
  return na;
}
#endif
}  // namespace detail

namespace detail {
// Tiny fields (under 16 bytes, S3a): one fused pass per token, no vector setup. A field under 16 bytes holds at most 15 digits, which cannot
// overflow a uint64_t, so the magnitude needs no overflow guard; int_fit does the range test. Same results as the general loop.
// frugal: REQ-050
// frugal: DES-027
template <class I>
HL7CORE_HOT std::size_t ints_tiny(const char* p, const char* end, char rep, char comp, I* out, std::size_t cap, IntCount& c) {
  std::size_t j = 0;
  while (p != end) {
    if (*p == rep || *p == comp) {  // empty token
      ++p;
      continue;
    }
    const bool neg = int_sign<I>(p);
    const char* const d0 = p;
    std::uint64_t m = 0;
    for (; p != end; ++p) {
      const unsigned d = static_cast<unsigned char>(*p) - static_cast<unsigned>('0');
      if (d > 9) break;
      m = m * 10 + d;
    }
    HL7CORE_NSTAT(ints_scalar_tok, 1);
    I v;
    if ((p == end || *p == rep || *p == comp)) {
      if (p != d0 && int_fit<I>(neg, m, v)) {
        ++c.parsed;
        if (j < cap) out[j++] = v;
      } else {
        ++c.bad;
      }
    } else {  // junk inside the token: bad, skip to its end
      while (p != end && *p != rep && *p != comp) ++p;
      ++c.bad;
    }
    if (p != end) ++p;
  }
  return j;
}
}  // namespace detail

// Typed integer decode of OBX.5-style text into out[0..cap): see the comment above. I is int16_t, uint16_t, int32_t or uint32_t.
// c receives the counts of the whole text; the result is the number of values stored.
// frugal: REQ-048
// frugal: DES-028
namespace detail {
template <class I>
inline std::size_t decode_ints_impl(std::string_view obx5, const Separators& seps, I* out, std::size_t cap, IntCount& c) {
  c = IntCount{};
  const char* p = obx5.data();
  const char* const end = p + obx5.size();
  const char rep = seps.rep, comp = seps.comp;
  std::size_t j = 0;
#if HL7CORE_NUMBER_WINDOW32
  const bool lockable = !detail::is_number_char(rep) && !detail::is_number_char(comp);
  unsigned skip = 0, wait = 1;  // scalar tokens before the next lock attempt; the pause after a failed attempt doubles up to 64
  unsigned cool = 0, backoff = 9;  // the same for the typed window
  bool pm_hint = false;            // the last lock used a '+'/'-' per token sign
  const __m256i vrep = _mm256_set1_epi8(rep), vcomp = _mm256_set1_epi8(comp);
#endif
  while (p != end) {
    if (*p == rep || *p == comp) {  // empty token
      ++p;
      continue;
    }
#if HL7CORE_NUMBER_WINDOW32
    if (lockable) {
      if (skip) {
        --skip;
      } else if (detail::ints_lock<I>(p, end, rep, comp, out, cap, j, c, pm_hint)) {
        wait = 1;
        skip = 1;  // one scalar token, then sniff again at the next token start
        continue;
      } else {
        skip = wait;
        if (wait < 64) wait *= 2;
      }
      if (cool) {
        --cool;
      } else if (end - p >= 40 && cap - j >= 16) {
        const unsigned n = detail::ints_window<I>(p, vrep, vcomp, out, j, c);
        if (n) {
          HL7CORE_NSTAT(ints_window_tok, n);
          backoff = 9;
          continue;
        }
        HL7CORE_NSTAT(ints_window_fails, 1);
        cool = backoff;  // the scalar tier takes the next tokens before the window is tried again (9, 18 .. 72)
        if (backoff < 72) backoff *= 2;
      }
    }
#endif
    const char* const t = p;
#if HL7CORE_NUMBER_WINDOW32
    if (lockable && end - p >= 16) {  // the token end from one 16-byte compare; a longer token falls through to the byte loop
      const __m128i v16 = _mm_loadu_si128(reinterpret_cast<const __m128i*>(p));
      const unsigned m16 = static_cast<unsigned>(_mm_movemask_epi8(_mm_or_si128(_mm_cmpeq_epi8(v16, _mm256_castsi256_si128(vrep)), _mm_cmpeq_epi8(v16, _mm256_castsi256_si128(vcomp)))));
      if (m16) p += std::countr_zero(m16);
    }
#endif
    while (p != end && *p != rep && *p != comp) ++p;
    I v;
    HL7CORE_NSTAT(ints_scalar_tok, 1);
    if (detail::int_token<I>(t, static_cast<std::size_t>(p - t), v, end)) {
      ++c.parsed;
      if (j < cap) out[j++] = v;
    } else {
      ++c.bad;
    }
    if (p != end) ++p;
  }
  return j;
}
}  // namespace detail

template <class I>
inline std::size_t decode_ints(std::string_view obx5, const Separators& seps, I* out, std::size_t cap, IntCount& c) {
  static_assert(detail::kIntType<I>, "decode_ints: I must be int16_t, uint16_t, int32_t or uint32_t");
  if (obx5.size() < 16) {  // S3a: no window or lock fits a field this short
    c = IntCount{};
    return detail::ints_tiny<I>(obx5.data(), obx5.data() + obx5.size(), seps.rep, seps.comp, out, cap, c);
  }
  return detail::decode_ints_impl<I>(obx5, seps, out, cap, c);
}

// Float decimal decode (S3b, REQ-051). A token is [+-]digits[.digits] (or anything std::from_chars<float> accepts after one optional
// '+', whole token consumed, finite). Kernels convert only tokens of at most 8 digits whose mantissa is at most 2^24: both the
// mantissa and 10^f (f <= 7 here) are exact floats, so one float division is the correctly rounded float of the decimal, bit for bit
// what from_chars returns. Anything else (more digits, a larger mantissa, exponent, second dot, junk) is declined by the kernels and
// decided by from_chars in the scalar tier, so accept/reject and every bit pattern equal the reference.
namespace detail {
inline constexpr float kPow10f[11] = {1e0f, 1e1f, 1e2f, 1e3f, 1e4f, 1e5f, 1e6f, 1e7f, 1e8f, 1e9f, 1e10f};

// D2 range rules (ruling 4, decision 8 of 2026-10-27), decided here only, so the kernels stay as they are. Grammar
// [+-](digits[.digits]|.digits), else `bad`; an exponent form is `bad`. Significant digits = the integer and fraction digits with leading
// zeros dropped (a zero counts 1). Integer (no dot): beyond int32 -> too_wide, magnitude above 2^24 -> rounded. Decimal: more than 8
// significant digits -> too_wide, digit-string mantissa above 2^24 -> rounded. Rounded and too_wide tokens are stored as the nearest float
// (from_chars; beyond the float range +-infinity); a bad token is not stored.
// Status of one scalar token: ok / rounded / too_wide (all stored) / bad (not stored); the callers count them, so the noinline
// helpers take no NumberCount.
enum FloatStatus : unsigned { fs_ok = 0, fs_rounded = 1, fs_too_wide = 2, fs_bad = 3 };
// A plain 1..8 digit decimal/integer (no sign beyond '-'/'+') whose mantissa is above 2^24: rounded, decided by the caller; from_chars
// converts (it takes '-' itself, not '+'). frugal: REQ-059
HL7CORE_NOINLINE unsigned float_round(const char* t, std::size_t n, float& v) {
  const char* const b = t + (*t == '+');
  float r = 0;
  std::from_chars(*t == '-' ? t : b, t + n, r);
  v = r;
  return fs_rounded;
}
// frugal: REQ-059
HL7CORE_NOINLINE unsigned float_slow(const char* t, std::size_t n, float& v) {
  const char* p = t;
  const char* const e = t + n;
  bool neg = false;
  if (p != e && (*p == '-' || *p == '+')) neg = *p++ == '-';
  const char* const b = p;  // from_chars starts here (it takes '-' itself, not '+')
  std::uint64_t mant = 0;
  unsigned sig = 0, nd = 0;
  bool dot = false, ex = false;
  for (; p != e; ++p) {
    const unsigned d = static_cast<unsigned char>(*p) - static_cast<unsigned>('0');
    if (d <= 9) {
      ++nd;
      if (sig || d) {
        ++sig;
        if (sig <= 18) mant = mant * 10 + d;
      }
    } else if (*p == '.' && !dot) {
      dot = true;
    } else {
      break;
    }
  }
  if (nd == 0) return fs_bad;
  if (p != e && (*p == 'e' || *p == 'E')) {
    ex = true;
    ++p;
    if (p != e && (*p == '+' || *p == '-')) ++p;
    const char* const d0 = p;
    while (p != e && *p >= '0' && *p <= '9') ++p;
    if (p == d0) return fs_bad;
  }
  if (p != e || ex) return fs_bad;  // exponent forms are `bad` (decision 8, 2026-10-27)
  bool round = false, wide = false;
  if (dot) {
    wide = sig > 8;
    round = mant > (1u << 24);
  } else {
    wide = sig > 10 || mant > (neg ? 2147483648ull : 2147483647ull);
    round = mant > (1u << 24);
  }
  float r = 0;
  const auto res = std::from_chars(neg ? t : b, e, r);
  if (res.ec == std::errc::result_out_of_range && wide) {  // beyond float range: the nearest float is +-infinity
    r = neg ? -std::numeric_limits<float>::infinity() : std::numeric_limits<float>::infinity();
  } else if (res.ec != std::errc() || res.ptr != e || !std::isfinite(r)) {
    return fs_bad;
  }
  v = r;
  return wide ? fs_too_wide : round ? fs_rounded : fs_ok;
}
// Scalar tier: the token [t, t + n) (n >= 1, no separator inside) to float; false when it is not a number. A byte loop for the plain
// decimals of at most 8 digits with a mantissa up to 2^24 (measured faster than a SWAR conversion with dot removal and than
// from_chars, docs/SIMD_BASELINE.md S3b), from_chars for the rest. Reads only inside the token.
// frugal: REQ-051
// frugal: DES-029
HL7CORE_HOT unsigned float_token(const char* t, std::size_t n, float& v) {
  const char* p = t;
  const char* const e = t + n;
  bool neg = false;
  if (*p == '-') {
    neg = true;
    ++p;
  } else if (*p == '+') {
    ++p;
    if (p == e || !((*p >= '0' && *p <= '9') || *p == '.')) return fs_bad;
  }
  std::uint32_t m = 0;
  unsigned nd = 0, fr = 0;
  bool dot = false;
  for (; p != e; ++p) {
    const unsigned d = static_cast<unsigned char>(*p) - static_cast<unsigned>('0');
    if (d <= 9) {
      m = m * 10 + d;
      ++nd;
      fr += dot;
    } else if (*p == '.' && !dot) {
      dot = true;
    } else {
      break;
    }
  }
  if (p == e && nd - 1 < 8) {  // nd == 0 wraps to a large value
    if (m <= (1u << 24)) {
      const float r = static_cast<float>(m) / kPow10f[fr];
      v = neg ? -r : r;
      return fs_ok;
    }
    return float_round(t, n, v);  // 1..8 plain digits, mantissa above 2^24: the rounded case is already decided
  }
  return float_slow(t, n, v);
}

#if HL7CORE_NUMBER_WINDOW32
// Float 32-byte window (D1). Like ints_window, plus a '.' between two digits in a token (one per token): the whole prefix up to the last
// separator must be digits | separators | signs at token starts | such dots, a digit after every sign, no token of 9+ bytes (sign, digits
// and dot together fit the 8-byte token word), no empty token. The complete tokens are converted 8 per group: each token's 8 bytes are
// shifted to the top of a word (the only per-token scalar work), then in 4-token registers the dot byte and the bytes after it are found
// with byte compares and shifts (no per-token dot logic): V = the digits with the dot read as a 0 digit, F = the fraction digits alone,
// f = their count; the mantissa is m = (V - F) / 10 + F (V - F is a multiple of 10: exact division by multiplying with the inverse of 5)
// when there is a dot, V otherwise. Two registers of 4 reduce in 32-bit lanes (as ints_window), then float(m) / 10^f (a permute of the
// eight powers by f) and the sign by xor. Declines (nothing stored, 0 returned) when the window is not usable, a token has a second dot
// or a mantissa exceeds 2^24 (the scalar tier then decides). p moves past the last separator otherwise.
// frugal: DES-029
// frugal: REQ-051
// The conversion of floats_window for a window whose tokens are all integers (no dot): no dot search, fraction digits, mantissa cut or
// division; the window's validity test has passed (msep = separator mask, na = tokens 1..16, last = the last separator's byte). A
// separate function, so the decimal window keeps its own register allocation (inlined as a branch it cost the decimal rows ~10%).
// frugal: REQ-059
// The validity test of floats_window for the 32 bytes x at a token start: 0 = not usable, 1 = integers of at most 4 bytes each, 2 = other
// integers, 3 = decimals; msep = the separator mask, last = the last separator's byte, na = the tokens (set when usable).
HL7CORE_HOT int floats_window_test(__m256i x, __m256i vrep, __m256i vcomp, std::uint32_t& msep_out, unsigned& last_out, unsigned& na_out) {
  const std::uint32_t msep = static_cast<std::uint32_t>(_mm256_movemask_epi8(_mm256_or_si256(_mm256_cmpeq_epi8(x, vrep), _mm256_cmpeq_epi8(x, vcomp))));
  if (!msep || (msep & ((msep << 1) | 1u))) return 0;  // no separator, or an empty token
  const __m256i d = _mm256_sub_epi8(x, _mm256_set1_epi8('0'));
  const std::uint32_t mdig = static_cast<std::uint32_t>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(_mm256_min_epu8(d, _mm256_set1_epi8(9)), d)));
  const std::uint32_t msg = static_cast<std::uint32_t>(_mm256_movemask_epi8(_mm256_or_si256(_mm256_cmpeq_epi8(x, _mm256_set1_epi8('-')), _mm256_cmpeq_epi8(x, _mm256_set1_epi8('+')))));
  const std::uint32_t mdot = static_cast<std::uint32_t>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(x, _mm256_set1_epi8('.'))));
  const unsigned last = 31u - static_cast<unsigned>(std::countl_zero(msep));
  const std::uint32_t wm = static_cast<std::uint32_t>((std::uint64_t{2} << last) - 1);
  const std::uint32_t sg = msg & ((msep << 1) | 1u);  // signs at token starts
  std::uint32_t r8 = ~msep & (~msep >> 1);
  r8 &= r8 >> 2;
  r8 &= r8 >> 4;  // bit i: bytes i..i+7 are not separators
  const std::uint32_t run9 = r8 & (~msep >> 8);  // a token of 9+ bytes
  if ((((~(mdig | msep | sg | mdot)) | ((sg << 1) & ~mdig) | (mdot & ~((mdig << 1) & (mdig >> 1))) | run9) & wm) != 0) return 0;
  msep_out = msep;
  last_out = last;
  na_out = static_cast<unsigned>(std::popcount(msep));  // 1..16
  if (mdot & wm) return 3;
  std::uint32_t r4 = ~msep & (~msep >> 1);
  r4 &= r4 >> 2;  // bit i: bytes i..i+3 are not separators
  return (r4 & (~msep >> 4) & wm) ? 2 : 1;
}
// The separator layout a lock's first block needs (ISS-091): tokens of the first token's width L (1..8), so the separators of the first
// min(16 (L+1), 64) bytes are exactly every (L+1)th byte. False means floats_lock at p must fail (it also fails with fewer than 64 bytes
// left); msep = the separator mask of the 32 bytes at p.
HL7CORE_HOT bool floats_lock_sep_ok(const char* p, const char* end, std::uint32_t msep, __m256i vrep, __m256i vcomp) {
  static constexpr auto kSepPat = [] {
    std::array<std::uint64_t, 18> t{};  // [L]: the pattern, [9 + L]: the bytes it covers
    for (unsigned l = 1; l <= 8; ++l) {
      const unsigned n = 16 * (l + 1) < 64 ? 16 * (l + 1) : 64;
      for (unsigned i = l; i < n; i += l + 1) t[l] |= std::uint64_t{1} << i;
      t[9 + l] = n == 64 ? ~std::uint64_t{0} : (std::uint64_t{1} << n) - 1;
    }
    return t;
  }();
  if (end - p < 64) return false;
  const unsigned L = static_cast<unsigned>(std::countr_zero(msep));
  if (L == 0 || L > 8) return false;
  const __m256i b = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(p + 32));
  const std::uint64_t m64 = msep | static_cast<std::uint64_t>(static_cast<std::uint32_t>(_mm256_movemask_epi8(_mm256_or_si256(_mm256_cmpeq_epi8(b, vrep), _mm256_cmpeq_epi8(b, vcomp))))) << 32;
  return (m64 & kSepPat[9 + L]) == kSepPat[L];
}
// A window of at most 8 integer tokens of at most 4 bytes each (sign and up to 4 digits: a sampled waveform): one 32-bit lane per token,
// so the gather, the digit reduction and the sign are single vectors and the value comes out of two multiply-adds in token order (at
// most 9999: exact, no range check). Same bits as floats_window_ints. frugal: REQ-059
// Converts the i4 window at p; with skip/wait (the caller's lock pause and its next length, ISS-091) it runs on into the following i4
// windows while end/cap leave room for one (40 bytes, 16 slots), counting the pause down per window as the caller would; where the pause
// runs out it does the caller's sniff when floats_lock_sep_ok shows the sniff must fail (a failed sniff's pause update) and returns
// otherwise, so the caller sniffs. The constants and the calls are paid once per run. Returns the tokens stored.
HL7CORE_NOINLINE unsigned floats_window_i4(const char*& p, __m256i x, std::uint32_t msep, unsigned na, unsigned last, float* out, std::size_t& j, NumberCount& c,
                                           __m256i vrep, __m256i vcomp, const char* end, std::size_t cap, unsigned* skip, unsigned* wait) {
  unsigned total = 0;
  for (;;) {
  std::uint32_t m = msep;
  unsigned s = 0;
  const __m256i hi = _mm256_broadcastsi128_si256(_mm256_extracti128_si256(x, 1)), lo = _mm256_broadcastsi128_si256(_mm256_castsi256_si128(x));
  for (unsigned g = 0; g < (na + 7) / 8; ++g) {
  std::uint64_t acc = 0;
  for (unsigned i = 0; i < 8; ++i) {
    acc |= static_cast<std::uint64_t>(std::countr_zero(m)) << (8 * i);  // 32 for the padding lanes: zeroed below
    m &= m - 1;
  }
  const __m128i E = _mm_cvtsi64_si128(static_cast<long long>(acc));
  const __m128i Sv = _mm_insert_epi8(_mm_slli_si128(_mm_add_epi8(E, _mm_set1_epi8(1)), 1), static_cast<int>(s), 0);  // token starts: previous end + 1
  s = static_cast<unsigned>((acc >> 56) & 0xff) + 1;
  const __m256i EB = _mm256_broadcastsi128_si256(E), SB = _mm256_broadcastsi128_si256(Sv);
  const __m256i cE = _mm256_setr_epi8(0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4, 5, 5, 5, 5, 6, 6, 6, 6, 7, 7, 7, 7);
  const __m256i j4 = _mm256_setr_epi8(-4, -3, -2, -1, -4, -3, -2, -1, -4, -3, -2, -1, -4, -3, -2, -1, -4, -3, -2, -1, -4, -3, -2, -1, -4, -3, -2, -1, -4, -3, -2, -1);
  const __m256i idx = _mm256_add_epi8(_mm256_shuffle_epi8(EB, cE), j4);                                                      // source offset of each lane byte
  const __m256i valid = _mm256_cmpgt_epi8(idx, _mm256_sub_epi8(_mm256_shuffle_epi8(SB, cE), _mm256_set1_epi8(1)));           // idx >= token start
  const __m256i lt16 = _mm256_cmpgt_epi8(_mm256_set1_epi8(16), idx);
  const __m256i none = _mm256_set1_epi8(-128);
  const __m256i clo = _mm256_blendv_epi8(none, idx, _mm256_and_si256(valid, lt16));
  const __m256i chi = _mm256_blendv_epi8(none, _mm256_sub_epi8(idx, _mm256_set1_epi8(16)), _mm256_andnot_si256(lt16, valid));
  __m256i Z = _mm256_or_si256(_mm256_shuffle_epi8(lo, clo), _mm256_shuffle_epi8(hi, chi));
  Z = _mm256_and_si256(Z, _mm256_cmpgt_epi32(_mm256_set1_epi32(static_cast<int>(na - 8 * g)), _mm256_setr_epi32(0, 1, 2, 3, 4, 5, 6, 7)));
  const __m256i neg = _mm256_xor_si256(_mm256_cmpeq_epi32(_mm256_cmpeq_epi8(Z, _mm256_set1_epi8('-')), _mm256_setzero_si256()), _mm256_set1_epi32(-1));
  const __m256i dg = _mm256_subs_epu8(Z, _mm256_set1_epi8('0'));  // digits 0..9; sign and zero fill become 0
  const __m256i V = _mm256_madd_epi16(_mm256_maddubs_epi16(dg, _mm256_set1_epi16(0x010A)), _mm256_set1_epi32(0x00010064));
  _mm256_storeu_ps(out + j + 8 * g, _mm256_xor_ps(_mm256_cvtepi32_ps(V), _mm256_and_ps(_mm256_castsi256_ps(neg), _mm256_castsi256_ps(_mm256_set1_epi32(static_cast<int>(0x80000000u))))));
  }
  j += na;
  c.parsed += na;
  p += last + 1;
  total += na;
  if (!skip) break;  // one window
  if (*skip) --*skip;
  if (end - p < 40 || cap - j < 16) break;
  x = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(p));
  if (floats_window_test(x, vrep, vcomp, msep, last, na) != 1) break;
  if (!*skip) {  // the caller would sniff for a lock here: done here when floats_lock_sep_ok shows the sniff must fail
    if (floats_lock_sep_ok(p, end, msep, vrep, vcomp)) break;
    HL7CORE_NSTAT(floats_sniffs, 1);
    *skip = *wait;
    if (*wait < 256) *wait *= 2;
  }
  }
  return total;
}
HL7CORE_NOINLINE unsigned floats_window_ints(const char*& p, __m256i x, std::uint32_t msep, unsigned na, unsigned last, float* out, std::size_t& j, NumberCount& c) {
  const unsigned ng = (na + 7) / 8;
  const __m256i zero = _mm256_setzero_si256();
  const __m256i qidx = _mm256_setr_epi64x(0, 1, 2, 3);
  __m256 v[2] = {_mm256_setzero_ps(), _mm256_setzero_ps()};
  __m256i bad = zero;  // a mantissa above 2^24
  std::uint32_t m = msep;
  unsigned s = 0;
  (void)x;
  for (unsigned g = 0; g < ng; ++g) {
    std::uint64_t y[8];
    for (unsigned i = 0; i < 8; ++i) {
      const unsigned e = static_cast<unsigned>(std::countr_zero(m));  // 32 for the padding lanes: zeroed below
      m &= m - 1;
      std::uint64_t w;
      std::memcpy(&w, p + (s & 31u), 8);
      y[i] = w << ((8 * (8 - (e - s))) & 63u);
      s = e + 1;
    }
    const unsigned live = na - 8 * g < 8 ? na - 8 * g : 8;
    __m256i Xi[2], Ni[2];
    for (unsigned h = 0; h < 2; ++h) {
      __m256i Z = _mm256_set_epi64x(static_cast<long long>(y[4 * h + 3]), static_cast<long long>(y[4 * h + 2]), static_cast<long long>(y[4 * h + 1]), static_cast<long long>(y[4 * h]));
      const unsigned lh = live > 4 * h ? (live - 4 * h < 4 ? live - 4 * h : 4) : 0;
      Z = _mm256_and_si256(Z, _mm256_cmpgt_epi64(_mm256_set1_epi64x(lh), qidx));
      Ni[h] = _mm256_cmpeq_epi8(Z, _mm256_set1_epi8('-'));
      const __m256i dg = _mm256_subs_epu8(Z, _mm256_set1_epi8('0'));
      Xi[h] = _mm256_madd_epi16(_mm256_maddubs_epi16(dg, _mm256_set1_epi16(0x010A)), _mm256_set1_epi32(0x00010064));
    }
    const __m256i V = _mm256_permute4x64_epi64(_mm256_madd_epi16(_mm256_packus_epi32(Xi[0], Xi[1]), _mm256_set1_epi32(0x00012710)), 0xD8);
    // a token is negative when one of its bytes is '-' (its 64-bit lane of Ni is not zero); the mask dwords are taken in the token order
    // V had before its permute (t0 t1 t4 t5 | t2 t3 t6 t7) and permuted alike
    const __m256i ones = _mm256_set1_epi32(-1);
    const __m256i n0 = _mm256_andnot_si256(_mm256_cmpeq_epi64(Ni[0], zero), ones), n1 = _mm256_andnot_si256(_mm256_cmpeq_epi64(Ni[1], zero), ones);
    const __m256i negm = _mm256_permute4x64_epi64(_mm256_castps_si256(_mm256_shuffle_ps(_mm256_castsi256_ps(n0), _mm256_castsi256_ps(n1), 0x88)), 0xD8);
    bad = _mm256_or_si256(bad, _mm256_cmpgt_epi32(V, _mm256_set1_epi32(1 << 24)));
    v[g] = _mm256_xor_ps(_mm256_cvtepi32_ps(V), _mm256_and_ps(_mm256_castsi256_ps(negm), _mm256_castsi256_ps(_mm256_set1_epi32(static_cast<int>(0x80000000u)))));
  }
  if (_mm256_movemask_epi8(bad) != 0) return 0;
  _mm256_storeu_ps(out + j, v[0]);
  if (ng == 2) _mm256_storeu_ps(out + j + 8, v[1]);
  j += na;
  c.parsed += na;
  p += last + 1;
  return na;
}
// end, cap, skip, wait (the caller's lock pause, counted down per window when not null): an i4 window may run on into the following i4
// windows (floats_window_i4).
HL7CORE_NOINLINE unsigned floats_window(const char*& p, __m256i vrep, __m256i vcomp, float* out, std::size_t& j, NumberCount& c, const char* end = nullptr,
                                        std::size_t cap = 0, unsigned* skip = nullptr, unsigned* wait = nullptr) {
  const __m256i x = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(p));
  std::uint32_t msep = 0;
  unsigned last = 0, na = 0;
  const int kind = floats_window_test(x, vrep, vcomp, msep, last, na);
  if (kind == 0) return 0;
  if (kind == 1) return floats_window_i4(p, x, msep, na, last, out, j, c, vrep, vcomp, end, cap, skip, wait);  // every token at most 4 bytes
  if (kind == 2) {
    const unsigned n = floats_window_ints(p, x, msep, na, last, out, j, c);
    if (n && skip && *skip) --*skip;
    return n;
  }
  const unsigned ng = (na + 7) / 8;
  const __m256i zero = _mm256_setzero_si256();
  const __m256i qidx = _mm256_setr_epi64x(0, 1, 2, 3);
  const __m256 pow = _mm256_setr_ps(1e0f, 1e1f, 1e2f, 1e3f, 1e4f, 1e5f, 1e6f, 1e7f);
  __m256 v[2];
  __m256i bad = zero;  // a second dot in a token, or a mantissa above 2^24
  std::uint32_t m = msep;
  unsigned s = 0;
  for (unsigned g = 0; g < ng; ++g) {
    std::uint64_t y[8];
    for (unsigned i = 0; i < 8; ++i) {
      const unsigned e = static_cast<unsigned>(std::countr_zero(m));  // 32 for the padding lanes: zeroed below
      m &= m - 1;
      std::uint64_t w;
      std::memcpy(&w, p + (s & 31u), 8);
      y[i] = w << ((8 * (8 - (e - s))) & 63u);
      s = e + 1;
    }
    const unsigned live = na - 8 * g < 8 ? na - 8 * g : 8;
    __m256i Xv[2], Xf[2], Fq[2];
    for (unsigned h = 0; h < 2; ++h) {
      __m256i Z = _mm256_set_epi64x(static_cast<long long>(y[4 * h + 3]), static_cast<long long>(y[4 * h + 2]), static_cast<long long>(y[4 * h + 1]), static_cast<long long>(y[4 * h]));
      const unsigned lh = live > 4 * h ? (live - 4 * h < 4 ? live - 4 * h : 4) : 0;
      Z = _mm256_and_si256(Z, _mm256_cmpgt_epi64(_mm256_set1_epi64x(lh), qidx));  // padding tokens become 0
      const __m256i M = _mm256_cmpeq_epi8(Z, _mm256_set1_epi8('.'));
      __m256i P = _mm256_or_si256(M, _mm256_slli_epi64(M, 8));
      P = _mm256_or_si256(P, _mm256_slli_epi64(P, 16));
      P = _mm256_or_si256(P, _mm256_slli_epi64(P, 32));  // the dot byte and every byte after it
      const __m256i frac = _mm256_andnot_si256(M, P);   // the bytes after the dot
      const __m256i one = _mm256_set1_epi8(1);
      const __m256i f = _mm256_sad_epu8(_mm256_and_si256(frac, one), zero);
      bad = _mm256_or_si256(bad, _mm256_cmpgt_epi64(_mm256_sad_epu8(_mm256_and_si256(M, one), zero), _mm256_set1_epi64x(1)));
      const __m256i neg = _mm256_andnot_si256(_mm256_cmpeq_epi64(_mm256_cmpeq_epi8(Z, _mm256_set1_epi8('-')), zero), _mm256_set1_epi64x(256));
      Fq[h] = _mm256_slli_epi64(_mm256_or_si256(f, neg), 32);  // (f | neg << 8) in the low-digits dword: it rides the value pipeline
      const __m256i dg = _mm256_subs_epu8(Z, _mm256_set1_epi8('0'));  // digits 0..9; sign, dot and zero fill become 0
      Xv[h] = _mm256_madd_epi16(_mm256_maddubs_epi16(dg, _mm256_set1_epi16(0x010A)), _mm256_set1_epi32(0x00010064));
      Xf[h] = _mm256_madd_epi16(_mm256_maddubs_epi16(_mm256_and_si256(dg, frac), _mm256_set1_epi16(0x010A)), _mm256_set1_epi32(0x00010064));
    }
    const __m256i c1 = _mm256_set1_epi32(0x00012710);
    const __m256i V = _mm256_permute4x64_epi64(_mm256_madd_epi16(_mm256_packus_epi32(Xv[0], Xv[1]), c1), 0xD8);
    const __m256i F = _mm256_permute4x64_epi64(_mm256_madd_epi16(_mm256_packus_epi32(Xf[0], Xf[1]), c1), 0xD8);
    const __m256i L = _mm256_permute4x64_epi64(_mm256_madd_epi16(_mm256_packus_epi32(Fq[0], Fq[1]), c1), 0xD8);
    const __m256i fl = _mm256_and_si256(L, _mm256_set1_epi32(255)), ng_bit = _mm256_srli_epi32(L, 8);
    const __m256i cut = _mm256_add_epi32(_mm256_mullo_epi32(_mm256_srli_epi32(_mm256_sub_epi32(V, F), 1), _mm256_set1_epi32(static_cast<int>(0xCCCCCCCDu))), F);
    const __m256i mant = _mm256_blendv_epi8(V, cut, _mm256_cmpgt_epi32(fl, zero));
    bad = _mm256_or_si256(bad, _mm256_cmpgt_epi32(mant, _mm256_set1_epi32(1 << 24)));
    v[g] = _mm256_xor_ps(_mm256_div_ps(_mm256_cvtepi32_ps(mant), _mm256_permutevar8x32_ps(pow, fl)), _mm256_castsi256_ps(_mm256_slli_epi32(ng_bit, 31)));
  }
  if (_mm256_movemask_epi8(bad) != 0) return 0;
  _mm256_storeu_ps(out + j, v[0]);
  if (ng == 2) _mm256_storeu_ps(out + j + 8, v[1]);
  j += na;
  c.parsed += na;
  p += last + 1;
  if (skip && *skip) --*skip;
  return na;
}
// Shape-locked decimals (D2): fixed-width tokens [sign]digits '.' digits (L <= 8 bytes, the dot at byte K of every token). The layout
// test is lock_ok's with the dot as an exact byte, the lane controls skip the dot (LockGeo K), so each lane holds the digits and the
// mantissa comes out of the integer reduction (at most 7 digits: always below 2^24, no range check); then float(m) / 10^(L-1-K) with a
// splat divisor (the same exact division as the window) and the sign by xor. Blocks of 16 tokens, two 8-token conversions.
// frugal: DES-029
// frugal: REQ-051
// (lock_vec_dot, lock_pm_vec_dot and floats_reduce are defined above, with the double engine's decimal locks.)
// The 8 tokens at q as 8 floats in token order. Mode 0: unsigned; 1: one sign byte at every token start (sbit: its sign bit); 2: '+' or '-'
// per token. False when the layout test fails for any byte the loads cover.
template <unsigned L, int Mode>
HL7CORE_HOT bool floats_conv8(const char* q, const LockGeo& gd, const LockVec& lv, const LockPm& pv, __m256 dv, __m256 sbit, __m256& r) {
  constexpr unsigned S = L + 1;
  constexpr bool Pm = Mode == 2;
  __m256i a[2], b[2], sx, sy;
  lock_load<L, 4>(q, a);
  lock_load<L, 4>(q + 4 * S, b);
  if constexpr (Pm) {
    if (_mm256_movemask_epi8(_mm256_and_si256(lock_pm_ok<L, 4>(a, pv), lock_pm_ok<L, 4>(b, pv))) != -1) return false;
  } else {
    if (_mm256_movemask_epi8(_mm256_and_si256(lock_ok<L, 4>(a, lv), lock_ok<L, 4>(b, lv))) != -1) return false;
  }
  const __m256i X = floats_reduce<L, Pm>(a, gd, sx), Y = floats_reduce<L, Pm>(b, gd, sy);
  const __m256i v = _mm256_permute4x64_epi64(_mm256_madd_epi16(_mm256_packus_epi32(X, Y), _mm256_set1_epi32(0x00012710)), 0xD8);
  r = _mm256_div_ps(_mm256_cvtepi32_ps(v), dv);
  if constexpr (Pm) {
    const __m256i m = _mm256_permute4x64_epi64(_mm256_packs_epi32(sx, sy), 0xD8);  // the same token order as v
    r = _mm256_xor_ps(r, _mm256_and_ps(_mm256_castsi256_ps(m), _mm256_castsi256_ps(_mm256_set1_epi32(static_cast<int>(0x80000000u)))));
  } else if constexpr (Mode == 1) {
    r = _mm256_xor_ps(r, sbit);
  }
  return true;
}
template <unsigned L, int Mode>
HL7CORE_HOT const char* floats_lock_run(const char* q, const char* end, char sep, char sg, unsigned K, float* out, std::size_t cap, std::size_t& j,
                                        NumberCount& c) {
  constexpr unsigned S = L + 1;
  constexpr std::ptrdiff_t blk = 16 * S + static_cast<std::ptrdiff_t>(kLockGeo<L, 4>.need);
  const LockGeo& gd = kLockGeoDots<L>.g[K];
  const LockVec lv = lock_vec_dot(gd, sep, Mode == 1 ? sg : '\0');
  LockPm pv{};
  if constexpr (Mode == 2) pv = lock_pm_vec_dot(gd, sep);
  const __m256 dv = _mm256_set1_ps(kPow10f[L - 1 - K]);  // fraction digits: the token minus the dot and everything up to it
  const __m256 sbit = _mm256_castsi256_ps(_mm256_set1_epi32(Mode == 1 && sg == '-' ? static_cast<int>(0x80000000u) : 0));
  while (end - q >= blk && cap - j >= 16) {
    __m256 r0, r1;
    if (!(floats_conv8<L, Mode>(q, gd, lv, pv, dv, sbit, r0) && floats_conv8<L, Mode>(q + 8 * S, gd, lv, pv, dv, sbit, r1))) {
      HL7CORE_NSTAT(floats_layout_exits, 1);
      return q;
    }
    _mm256_storeu_ps(out + j, r0);
    _mm256_storeu_ps(out + j + 8, r1);
    j += 16;
    c.parsed += 16;
    HL7CORE_NSTAT(floats_lock_tok, 16);
    q += 16 * S;
  }
  return q;
}
template <int Mode>
HL7CORE_HOT const char* floats_lock_len(unsigned L, unsigned K, const char* p, const char* end, char sep, char sg, float* out, std::size_t cap, std::size_t& j,
                                        NumberCount& c) {
  switch (L) {
    case 3: return floats_lock_run<3, Mode>(p, end, sep, sg, K, out, cap, j, c);
    case 4: return floats_lock_run<4, Mode>(p, end, sep, sg, K, out, cap, j, c);
    case 5: return floats_lock_run<5, Mode>(p, end, sep, sg, K, out, cap, j, c);
    case 6: return floats_lock_run<6, Mode>(p, end, sep, sg, K, out, cap, j, c);
    case 7: return floats_lock_run<7, Mode>(p, end, sep, sg, K, out, cap, j, c);
    default: return floats_lock_run<8, Mode>(p, end, sep, sg, K, out, cap, j, c);
  }
}
// Shape-locked integers (K = 0): fixed-width tokens [sign]digits of at most 7 digits (the mantissa is below 2^24, so float(m) is exact and
// no range check is needed; 8 unsigned digits are not locked). The layout test and the reduction are the integer engine's (ints_reduce);
// the sign goes on the float by xor (so "-0" is -0.0f, as the scalar tier). Mode as floats_conv8.
// frugal: REQ-059
// frugal: DES-029
template <unsigned L, int Mode>
HL7CORE_HOT bool floats_iconv8(const char* q, const LockVec& lv, const LockPm& pv, __m256 sbit, __m256& r) {
  constexpr unsigned S = L + 1, T = L <= 4 ? 8 : 4;
  constexpr bool Pm = Mode == 2;
  const __m256 sgn = _mm256_castsi256_ps(_mm256_set1_epi32(static_cast<int>(0x80000000u)));
  if constexpr (T == 8) {
    __m256i x[2], sm;
    lock_load<L, 8>(q, x);
    if constexpr (Pm) {
      if (_mm256_movemask_epi8(lock_pm_ok<L, 8>(x, pv)) != -1) return false;
    } else {
      if (_mm256_movemask_epi8(lock_ok<L, 8>(x, lv)) != -1) return false;
    }
    r = _mm256_cvtepi32_ps(ints_reduce<L, 8, Pm>(x, sm));
    if constexpr (Pm) r = _mm256_xor_ps(r, _mm256_and_ps(_mm256_castsi256_ps(sm), sgn));
  } else {
    __m256i a[2], b[2], sx, sy;
    lock_load<L, 4>(q, a);
    lock_load<L, 4>(q + 4 * S, b);
    if constexpr (Pm) {
      if (_mm256_movemask_epi8(_mm256_and_si256(lock_pm_ok<L, 4>(a, pv), lock_pm_ok<L, 4>(b, pv))) != -1) return false;
    } else {
      if (_mm256_movemask_epi8(_mm256_and_si256(lock_ok<L, 4>(a, lv), lock_ok<L, 4>(b, lv))) != -1) return false;
    }
    const __m256i X = ints_reduce<L, 4, Pm>(a, sx), Y = ints_reduce<L, 4, Pm>(b, sy);
    r = _mm256_cvtepi32_ps(_mm256_permute4x64_epi64(_mm256_madd_epi16(_mm256_packus_epi32(X, Y), _mm256_set1_epi32(0x00012710)), 0xD8));
    if constexpr (Pm) r = _mm256_xor_ps(r, _mm256_and_ps(_mm256_castsi256_ps(_mm256_permute4x64_epi64(_mm256_packs_epi32(sx, sy), 0xD8)), sgn));
  }
  if constexpr (Mode == 1) r = _mm256_xor_ps(r, sbit);
  return true;
}
template <unsigned L, int Mode>
HL7CORE_HOT const char* floats_ilock_run(const char* q, const char* end, char sep, char sg, float* out, std::size_t cap, std::size_t& j, NumberCount& c) {
  constexpr unsigned S = L + 1, T = L <= 4 ? 8 : 4;
  constexpr std::ptrdiff_t blk = 16 * S + static_cast<std::ptrdiff_t>(kLockGeo<L, T>.need);
  const LockVec lv = lock_vec<L, T>(sep, Mode == 1 ? sg : '\0');
  LockPm pv{};
  if constexpr (Mode == 2) pv = lock_pm_vec<L, T>(sep);
  const __m256 sbit = _mm256_castsi256_ps(_mm256_set1_epi32(Mode == 1 && sg == '-' ? static_cast<int>(0x80000000u) : 0));
  while (end - q >= blk && cap - j >= 16) {
    __m256 r0, r1;
    if (!(floats_iconv8<L, Mode>(q, lv, pv, sbit, r0) && floats_iconv8<L, Mode>(q + 8 * S, lv, pv, sbit, r1))) {
      HL7CORE_NSTAT(floats_layout_exits, 1);
      return q;
    }
    _mm256_storeu_ps(out + j, r0);
    _mm256_storeu_ps(out + j + 8, r1);
    j += 16;
    c.parsed += 16;
    HL7CORE_NSTAT(floats_lock_tok, 16);
    q += 16 * S;
  }
  return q;
}
template <int Mode>
HL7CORE_HOT const char* floats_ilock_len(unsigned L, const char* p, const char* end, char sep, char sg, float* out, std::size_t cap, std::size_t& j,
                                         NumberCount& c) {
  switch (L) {
    case 1: return floats_ilock_run<1, Mode>(p, end, sep, sg, out, cap, j, c);
    case 2: return floats_ilock_run<2, Mode>(p, end, sep, sg, out, cap, j, c);
    case 3: return floats_ilock_run<3, Mode>(p, end, sep, sg, out, cap, j, c);
    case 4: return floats_ilock_run<4, Mode>(p, end, sep, sg, out, cap, j, c);
    case 5: return floats_ilock_run<5, Mode>(p, end, sep, sg, out, cap, j, c);
    case 6: return floats_ilock_run<6, Mode>(p, end, sep, sg, out, cap, j, c);
    case 7: return floats_ilock_run<7, Mode>(p, end, sep, sg, out, cap, j, c);
    default: return floats_ilock_run<8, Mode>(p, end, sep, sg, out, cap, j, c);
  }
}
// Lock attempt at p (a token start, not a separator): the first token's length, dot position and sign byte give the shape, the first
// block's layout test confirms it. A signed first token tries a constant sign first, then '+'/'-' per token (pm_hint remembers which worked
// last). A first token without a dot locks as an integer shape (K = 0). Returns false when nothing was taken (p unchanged).
HL7CORE_NOINLINE bool floats_lock(const char*& p, const char* end, char rep, char comp, float* out, std::size_t cap, std::size_t& j, NumberCount& c, bool& pm_hint) {
  if (end - p < 64 || cap - j < 16) return false;
  HL7CORE_NSTAT(floats_sniffs, 1);
  const __m128i v = _mm_loadu_si128(reinterpret_cast<const __m128i*>(p));
  const unsigned m = static_cast<unsigned>(_mm_movemask_epi8(_mm_or_si128(_mm_cmpeq_epi8(v, _mm_set1_epi8(rep)), _mm_cmpeq_epi8(v, _mm_set1_epi8(comp)))));
  if (!m) return false;
  const unsigned L = static_cast<unsigned>(std::countr_zero(m));
  if (L == 0 || L > 8) return false;
  if (end - p < 16 * static_cast<std::ptrdiff_t>(L + 1)) return false;  // not even one 16-token block (the kernels need that and more)
  {  // the separator layout of the first block (ISS-091): anything else fails its layout test; rejected before the kernels' setup
    const __m256i vr = _mm256_set1_epi8(rep), vc = _mm256_set1_epi8(comp), a = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(p));
    if (!floats_lock_sep_ok(p, end, static_cast<std::uint32_t>(_mm256_movemask_epi8(_mm256_or_si256(_mm256_cmpeq_epi8(a, vr), _mm256_cmpeq_epi8(a, vc)))), vr, vc)) return false;
  }
  const unsigned md = static_cast<unsigned>(_mm_movemask_epi8(_mm_cmpeq_epi8(v, _mm_set1_epi8('.')))) & ((1u << L) - 1);
  if (std::popcount(md) > 1) return false;
  const unsigned K = md ? static_cast<unsigned>(std::countr_zero(md)) : 0;  // 0: an integer shape
  const char sep = p[L];
  const char sg = (*p == '-' || *p == '+') ? *p : 0;
  if (K ? (L < 3 || K + 2 > L || (sg && K < 2)) : ((sg && L < 2) || (!sg && L > 7))) return false;
  const char* q = p;
  if (!sg) {
    q = K ? floats_lock_len<0>(L, K, p, end, sep, sg, out, cap, j, c) : floats_ilock_len<0>(L, p, end, sep, sg, out, cap, j, c);
  } else {
    if (!pm_hint) q = K ? floats_lock_len<1>(L, K, p, end, sep, sg, out, cap, j, c) : floats_ilock_len<1>(L, p, end, sep, sg, out, cap, j, c);
    if (q == p) {
      q = K ? floats_lock_len<2>(L, K, p, end, sep, sg, out, cap, j, c) : floats_ilock_len<2>(L, p, end, sep, sg, out, cap, j, c);
      if (q != p) pm_hint = true;
    }
    if (q == p && pm_hint) {
      q = K ? floats_lock_len<1>(L, K, p, end, sep, sg, out, cap, j, c) : floats_ilock_len<1>(L, p, end, sep, sg, out, cap, j, c);
      if (q != p) pm_hint = false;
    }
  }
  if (q == p) return false;
  HL7CORE_NSTAT(floats_locks, 1);
  p = q;
  return true;
}
#endif
}  // namespace detail

// Decimal and integer tokens of OBX.5-style text as float into out[0..cap): tokens are split on rep and comp (empty ones skipped); a
// token that is a number (see above) is stored, every other non-empty token (exponent forms included) counts in `bad` and is not stored.
// D2 range rules (float_slow): a number beyond the float32 rules is stored as the nearest float (output stays aligned with the tokens) and
// counts in c.too_wide (and parsed; the caller decides what too_wide > 0 means); a stored token that is only the nearest float counts in
// c.rounded (and parsed).
// c receives the counts of the whole text
// (parsed also past capacity); the result is the number stored, min(parsed, cap). Nothing at or past out + cap is written; the window's
// 8-lane stores need 16 free slots and are not used when fewer are left.
// frugal: REQ-051
// frugal: DES-029
namespace detail {
// Tiny fields (under 16 bytes, S3a): one fused pass per token, no vector setup; at most 15 digits, so the mantissa cannot overflow a uint64_t.
// A plain decimal of at most 8 digits with m <= 2^24 is converted at once, everything else is float_slow's (from_chars) to decide.
// frugal: REQ-050
// frugal: DES-027
HL7CORE_HOT std::size_t floats_tiny(const char* p, const char* end, char rep, char comp, float* out, std::size_t cap, NumberCount& c) {
  std::size_t j = 0;
  while (p != end) {
    if (*p == rep || *p == comp) {  // empty token
      ++p;
      continue;
    }
    const char* const t = p;
    const bool neg = *p == '-';  // branch-free sign
    p += static_cast<std::size_t>(neg | (*p == '+'));
    std::uint64_t m = 0;
    unsigned nd = 0, fr = 0;
    bool dot = false;
    for (; p != end; ++p) {
      const unsigned d = static_cast<unsigned char>(*p) - static_cast<unsigned>('0');
      if (d <= 9) {
        m = m * 10 + d;
        ++nd;
        fr += dot;
      } else if (*p == '.' && !dot && *p != rep && *p != comp) {
        dot = true;
      } else {
        break;
      }
    }
    HL7CORE_NSTAT(floats_scalar_tok, 1);
    float v;
    unsigned st;
    if ((p == end || *p == rep || *p == comp) && nd - 1 < 8 && m <= (1u << 24)) {  // nd == 0 wraps to a large value
      const float r = static_cast<float>(static_cast<std::uint32_t>(m)) / kPow10f[fr];
      v = neg ? -r : r;
      st = fs_ok;
    } else {
      while (p != end && *p != rep && *p != comp) ++p;
      st = float_slow(t, static_cast<std::size_t>(p - t), v);
    }
    if (st < fs_bad) {  // ok, rounded and too_wide are stored
      ++c.parsed;
      c.rounded += st & 1;
      c.too_wide += st >> 1;
      if (j < cap) out[j++] = v;
    } else {
      ++c.bad;
    }
    if (p != end) ++p;
  }
  return j;
}
// Single-token fields of 1..8 bytes (ISS-091): [+-]digits with at most one '.', 1..8 digits, mantissa <= 2^24; the only bytes accepted are
// number characters, so the caller checks that rep and comp are not number characters. False: not this form (the caller takes
// floats_tiny, which decides it); true: v is what floats_tiny stores (the same conversion), and the token counts as parsed, ok.
// frugal: REQ-050
HL7CORE_HOT bool float_one(const char* t, std::size_t n, float& v) {
  const char* p = t;
  const char* const e = t + n;
  const bool neg = *p == '-';
  p += static_cast<std::size_t>(neg | (*p == '+'));
  std::uint32_t m = 0;
  unsigned nd = 0, fr = 0;
  bool dot = false;
  for (; p != e; ++p) {
    const unsigned d = static_cast<unsigned char>(*p) - static_cast<unsigned>('0');
    if (d <= 9) {
      m = m * 10 + d;
      ++nd;
      fr += dot;
    } else if (*p == '.' && !dot) {
      dot = true;
    } else {
      return false;
    }
  }
  if (nd == 0 || m > (1u << 24)) return false;
  const float r = static_cast<float>(m) / kPow10f[fr];
  v = neg ? -r : r;
  return true;
}
}  // namespace detail

namespace detail {
// UseWindow false: the scalar tier only, with the 16-byte token-end search (benchmark baseline).
template <bool UseWindow>
inline std::size_t decode_floats_impl(std::string_view obx5, const Separators& seps, float* out, std::size_t cap, NumberCount& c) {
  c = NumberCount{};
  const char* p = obx5.data();
  const char* const end = p + obx5.size();
  const char rep = seps.rep, comp = seps.comp;
  std::size_t j = 0;
#if HL7CORE_NUMBER_WINDOW32
  const bool lockable = !detail::is_number_char(rep) && !detail::is_number_char(comp);
  unsigned skip = 0, wait = 32;  // scalar tokens or windows before the next lock attempt; the pause after a failed attempt doubles up to 256 (1 after a lock)
  unsigned cool = 0, backoff = 9;  // the same for the window (9 .. 288)
  bool pm_hint = false;            // the last lock used a '+'/'-' per token sign
  const __m256i vrep = _mm256_set1_epi8(rep), vcomp = _mm256_set1_epi8(comp);
#endif
  while (p != end) {
    if (*p == rep || *p == comp) {  // empty token
      ++p;
      continue;
    }
#if HL7CORE_NUMBER_WINDOW32
    if (UseWindow && lockable) {
      if (!skip && detail::floats_lock(p, end, rep, comp, out, cap, j, c, pm_hint)) {
        wait = 1;
        skip = 1;  // one scalar token, then sniff again at the next token start
        continue;
      } else if (!skip) {
        skip = wait;
        if (wait < 256) wait *= 2;
      }
      if (!cool && end - p >= 40 && cap - j >= 16) {
        // a window counts for the lock pause like a scalar token (the pause was only counted down by scalar tokens), where a sniff
        // could still look (the field tail keeps the scalar-only count); floats_window counts it down (an i4 run per window)
        const unsigned n = detail::floats_window(p, vrep, vcomp, out, j, c, end, cap, &skip, &wait);
        if (n) {
          HL7CORE_NSTAT(floats_window_tok, n);
          backoff = 9;
          continue;
        }
        HL7CORE_NSTAT(floats_window_fails, 1);
        cool = backoff;
        if (backoff < 288) backoff *= 2;
      }
    }
#endif
    // The scalar tier takes a burst of tokens before the kernels are tried again (until the lock or window pause runs out), in a
    // tight loop without the per-token pause bookkeeping (measured: the bookkeeping cost the declined regimes 4-18%).
    unsigned burst = 1;
#if HL7CORE_NUMBER_WINDOW32
    if (UseWindow && lockable) {
      burst = skip;
      if (cool && cool < burst) burst = cool;
      if (!burst) burst = 1;
    }
#endif
    unsigned done = 0;
    do {
      const char* const t = p;
#if HL7CORE_NUMBER_WINDOW32
      if (lockable && end - p >= 16) {  // the token end from one 16-byte compare; a longer token falls through to the byte loop
        const __m128i v16 = _mm_loadu_si128(reinterpret_cast<const __m128i*>(p));
        const unsigned m16 = static_cast<unsigned>(_mm_movemask_epi8(_mm_or_si128(_mm_cmpeq_epi8(v16, _mm256_castsi256_si128(vrep)), _mm_cmpeq_epi8(v16, _mm256_castsi256_si128(vcomp)))));
        if (m16) p += std::countr_zero(m16);
      }
#endif
      while (p != end && *p != rep && *p != comp) ++p;
      float v;
      HL7CORE_NSTAT(floats_scalar_tok, 1);
      const unsigned st = detail::float_token(t, static_cast<std::size_t>(p - t), v);
      if (st < fs_bad) {  // ok, rounded and too_wide are stored
        ++c.parsed;
        c.rounded += st & 1;
        c.too_wide += st >> 1;
        if (j < cap) out[j++] = v;
      } else {
        ++c.bad;
      }
      if (p != end) ++p;
      ++done;
      while (p != end && (*p == rep || *p == comp)) ++p;  // empty tokens
    } while (done < burst && p != end);
#if HL7CORE_NUMBER_WINDOW32
    skip -= skip < done ? skip : done;
    cool -= cool < done ? cool : done;
#endif
  }
  return j;
}
}  // namespace detail

inline std::size_t decode_floats(std::string_view obx5, const Separators& seps, float* out, std::size_t cap, NumberCount& c) {
  if (obx5.size() < 16) {  // S3a: no window or lock fits
    // one short plain token (vitals, lab): no token loop and no per-status counter updates (ISS-091)
    if (obx5.size() - 1 < 8 && cap && !detail::is_number_char(seps.rep) && !detail::is_number_char(seps.comp)) {
      float v;
      if (detail::float_one(obx5.data(), obx5.size(), v)) {
        HL7CORE_NSTAT(floats_scalar_tok, 1);
        out[0] = v;
        c = NumberCount{1, 0, 0, 0};
        return 1;
      }
    }
    c = NumberCount{};
    return detail::floats_tiny(obx5.data(), obx5.data() + obx5.size(), seps.rep, seps.comp, out, cap, c);
  }
  return detail::decode_floats_impl<true>(obx5, seps, out, cap, c);
}

// ---- the number API names (ISS-074, DES-034): float32 is the default; the double engine is router-only (EngineId::f64) --
// decode_numbers(float*) is the default bulk number decode. The double overload and for_each_number are deprecated
// forwarders to the _f64 functions; they are kept only so out-of-tree callers get a pointed diagnostic, and the build
// turns the warning into an error (-Werror=deprecated-declarations). A double* never converts to float*, and a float*
// never converts to double*, so overload resolution is exact by pointer type.
// frugal: DES-034
inline std::size_t decode_numbers(std::string_view obx5, const Separators& seps, float* out, std::size_t cap,
                                  NumberCount& c) {
  return decode_floats(obx5, seps, out, cap, c);
}

// frugal: DES-034
[[deprecated("double path: use decode_numbers(float*) / decode_floats; the double engine is reachable through the router (EngineId::f64) only, plan D4")]]
inline std::size_t decode_numbers(std::string_view obx5, const Separators& seps, double* out, std::size_t cap,
                                  NumberCount& c) {
  return decode_numbers_f64(obx5, seps, out, cap, c);
}

// frugal: DES-034
template <class F>
[[deprecated("double path: use decode_numbers(float*) / decode_floats; the double engine is reachable through the router (EngineId::f64) only, plan D4")]]
inline NumberCount for_each_number(std::string_view obx5, const Separators& seps, F&& f) {
  return for_each_number_f64(obx5, seps, static_cast<F&&>(f));
}

}  // namespace hl7core
