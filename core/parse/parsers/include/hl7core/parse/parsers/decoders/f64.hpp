// The f64 number engine: parse_double, the field walker number_walk (scalar, 16- and 32-byte windows, locks) and
// for_each_number_f64 / decode_numbers_f64. Split from text.hpp (ISS-087).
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
#include <vector>

#include "hl7core/parse/parsers/report.hpp"
#include "hl7core/parse/parsers/message.hpp"
#include "hl7core/parse/parsers/kernels/simd.hpp"
#include "hl7core/parse/parsers/kernels/number_stats.hpp"
#include "hl7core/parse/parsers/kernels/swar.hpp"
#include "hl7core/parse/parsers/kernels/lock.hpp"

namespace hl7core {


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

namespace detail {

// Split first, then parse each token (the straightforward definition; used when a separator is itself a number
// character, and as the behavioural reference for the fused scan).
// frugal: DES-016
// Out of line and cold: the reference path is rare (a separator that is a number character), and inlined into number_walk_as it grew the function enough that the
// callback form on fields under 16 bytes went from 13 to 21 cycles per field (compiler inlining, not logic; measured in tiny/t1d1/cb after S5 added for_each_split's mask walk).
template <class F>
__attribute__((noinline, cold)) NumberCounts for_each_number_split(std::string_view obx5, const Separators& seps, F&& f) {
  NumberCounts c;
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
// Where number_walk sends each value: a per-value callback (for_each_number_f64) or an array (decode_numbers_f64).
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
                                 NumberCounts& c, unsigned* lockL = nullptr) {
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
HL7CORE_HOT int lock_go(const char*& p, const char* end, char sg, Sink& sink, NumberCounts& c) {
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
HL7CORE_HOT int number_lock_len(const char*& p, const char* end, unsigned L, char sg, Sink& sink, NumberCounts& c) {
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
HL7CORE_NOINLINE int number_lock_pm(const char*& p, const char* end, unsigned L, Sink& sink, NumberCounts& c) {
  return number_lock_len<Narrow, true>(p, end, L, '+', sink, c);
}
template <bool Narrow, class Sink>
HL7CORE_HOT int number_lock(const char*& p, const char* end, unsigned L, Sink& sink, NumberCounts& c) {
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
HL7CORE_NOINLINE int number_lock32(const char*& p, const char* end, unsigned L, ArraySink& sink, NumberCounts& c) {
  return number_lock<Narrow>(p, end, L, sink, c);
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
HL7CORE_NOINLINE bool number_dlock(const char*& p, const char* end, char rep, char comp, Sink& sink, NumberCounts& c) {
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
HL7CORE_HOT bool number_dlock_as(const char*& p, const char* end, char rep, char comp, Sink& sink, NumberCounts& c) {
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
HL7CORE_HOT int number_window16(const char*& p, const char* end, __m128i vrep, __m128i vcomp, Sink& sink, NumberCounts& c) {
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

// Body of for_each_number_f64. Win selects the separator window (only worthwhile for fields of 16+ bytes).
// frugal: DES-018
// frugal: DES-024
template <NumWin Win, class Sink>
inline NumberCounts number_walk(std::string_view obx5, char rep, char comp, Sink& sink) {
  NumberCounts c;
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
// frugal: ISS-307
// frugal: DES-051
// The tiers of the f64 walk: sse2 = NumWin::w16, avx2 = NumWin::lock8 (the NumWin windows stay its parameter, N18).
inline constexpr TierSet kF64Tiers = tier_bit(SimdTier::scalar) | (HL7CORE_NUMBER_WINDOW ? tier_bit(SimdTier::sse2) : 0u) |
                                     (HL7CORE_NUMBER_WINDOW32 ? tier_bit(SimdTier::avx2) : 0u);
inline constexpr SimdTier kF64Tier = pick(kMaxTier, kF64Tiers);

// for_each_number_f64 with an explicit widest window (Win is capped at what the build supports); the micro-benchmark
// and the parity test call it to compare the variants.
// frugal: DES-024
template <NumWin Win, class Sink>
inline NumberCounts number_walk_as(std::string_view obx5, const Separators& seps, Sink& sink) {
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
inline NumberCounts for_each_number_f64(std::string_view obx5, const Separators& seps, F&& f) {
  detail::CallSink<std::remove_reference_t<F>> sink{f};
  return detail::number_walk_as<detail::kNumWin>(obx5, seps, sink);
}

// Bulk form of for_each_number_f64: stores the parsed values, in order, to out[0..cap) with no callback and no
// allocation. Returns how many were stored (min(c.parsed, cap)). c receives the counts of the whole text, exactly
// as for_each_number_f64 reports them: decoding continues past a full array, so c.parsed - stored values did not fit
// (size out by the token count, at most count(rep, comp) + 1, to store all). out[stored..cap) may receive scratch
// values (vector stores); nothing at or past out + cap is written.
// frugal: REQ-044
// frugal: DES-024
inline std::size_t decode_numbers_f64(std::string_view obx5, const Separators& seps, double* out, std::size_t cap,
                                      NumberCounts& c) {
  detail::ArraySink sink{out, cap};
  c = detail::number_walk_as<detail::kNumWin>(obx5, seps, sink);
  return sink.n;
}

}  // namespace hl7core
