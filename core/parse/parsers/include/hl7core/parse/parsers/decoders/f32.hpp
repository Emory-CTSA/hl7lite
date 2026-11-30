// The float32 engine decode_floats / decode_floats_marked and the token parser float_token. Split from text.hpp (ISS-087).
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
// helpers take no NumberCounts.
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
// frugal: ISS-567  a window takes at most 8 tokens (it ends at its 8th separator, found by clearing the lowest set bit 7 times: no pdep,
// which is microcoded on AMD Zen 1/2), so it is always one group; the constants are built once per run, p / j / parsed / the pause are
// kept in locals and written once, and the next window's test is the i4 case of floats_window_test alone (no dot mask, no 9-byte run).
HL7CORE_NOINLINE unsigned floats_window_i4(const char*& p, __m256i x, std::uint32_t msep, unsigned na, unsigned last, float* out, std::size_t& j, NumberCounts& c,
                                           __m256i vrep, __m256i vcomp, const char* end, std::size_t cap, unsigned* skip, unsigned* wait) {
  unsigned total = 0;
  const char* q = p;
  std::size_t jj = j;
  unsigned sk = skip ? *skip : 0;
  const __m256i cE = _mm256_setr_epi8(0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4, 5, 5, 5, 5, 6, 6, 6, 6, 7, 7, 7, 7);
  const __m256i j4 = _mm256_setr_epi8(-4, -3, -2, -1, -4, -3, -2, -1, -4, -3, -2, -1, -4, -3, -2, -1, -4, -3, -2, -1, -4, -3, -2, -1, -4, -3, -2, -1, -4, -3, -2, -1);
  const __m256i c16 = _mm256_set1_epi8(16), none = _mm256_set1_epi8(-128), c1 = _mm256_set1_epi8(1), lanes = _mm256_setr_epi32(0, 1, 2, 3, 4, 5, 6, 7);
  const __m256i cminus = _mm256_set1_epi8('-'), cplus = _mm256_set1_epi8('+'), c0 = _mm256_set1_epi8('0'), c9 = _mm256_set1_epi8(9);
  const __m256i k1 = _mm256_set1_epi16(0x010A), k2 = _mm256_set1_epi32(0x00010064);
  const __m256 sgn = _mm256_castsi256_ps(_mm256_set1_epi32(static_cast<int>(0x80000000u)));
  for (;;) {
    if (na > 8) {  // the window ends at its 8th separator
      std::uint32_t m8 = msep;
      for (unsigned i = 0; i < 7; ++i) m8 &= m8 - 1;
      last = static_cast<unsigned>(std::countr_zero(m8));
      msep &= static_cast<std::uint32_t>((std::uint64_t{2} << last) - 1);
      na = 8;
    }
    std::uint32_t m = msep;
    std::uint64_t acc = 0;
    for (unsigned i = 0; i < 8; ++i) {
      acc |= static_cast<std::uint64_t>(std::countr_zero(m)) << (8 * i);  // 32 for the padding lanes: zeroed below
      m &= m - 1;
    }
    const __m256i hi = _mm256_broadcastsi128_si256(_mm256_extracti128_si256(x, 1)), lo = _mm256_broadcastsi128_si256(_mm256_castsi256_si128(x));
    const __m128i E = _mm_cvtsi64_si128(static_cast<long long>(acc));
    const __m128i Sv = _mm_slli_si128(_mm_add_epi8(E, _mm256_castsi256_si128(c1)), 1);  // token starts: previous end + 1 (the first is 0)
    const __m256i EB = _mm256_broadcastsi128_si256(E), SB = _mm256_broadcastsi128_si256(Sv);
    const __m256i idx = _mm256_add_epi8(_mm256_shuffle_epi8(EB, cE), j4);                          // source offset of each lane byte
    const __m256i valid = _mm256_cmpgt_epi8(idx, _mm256_sub_epi8(_mm256_shuffle_epi8(SB, cE), c1));  // idx >= token start
    const __m256i lt16 = _mm256_cmpgt_epi8(c16, idx);
    const __m256i clo = _mm256_blendv_epi8(none, idx, _mm256_and_si256(valid, lt16));
    const __m256i chi = _mm256_blendv_epi8(none, _mm256_sub_epi8(idx, c16), _mm256_andnot_si256(lt16, valid));
    __m256i Z = _mm256_or_si256(_mm256_shuffle_epi8(lo, clo), _mm256_shuffle_epi8(hi, chi));
    Z = _mm256_and_si256(Z, _mm256_cmpgt_epi32(_mm256_set1_epi32(static_cast<int>(na)), lanes));
    const __m256i pos = _mm256_cmpeq_epi32(_mm256_cmpeq_epi8(Z, cminus), _mm256_setzero_si256());  // all-ones when NOT negative
    const __m256i dg = _mm256_subs_epu8(Z, c0);  // digits 0..9; sign and zero fill become 0
    const __m256i V = _mm256_madd_epi16(_mm256_maddubs_epi16(dg, k1), k2);
    _mm256_storeu_ps(out + jj, _mm256_xor_ps(_mm256_cvtepi32_ps(V), _mm256_andnot_ps(_mm256_castsi256_ps(pos), sgn)));
    jj += na;
    q += last + 1;
    total += na;
    if (!skip) break;  // one window
    if (sk) --sk;
    if (end - q < 40 || cap - jj < 16) break;
    x = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(q));
    // floats_window_test(...) == 1: separators, no empty token, only digits | separators | signs at token starts up to the last
    // separator, a digit after every sign, no token of 5+ bytes
    msep = static_cast<std::uint32_t>(_mm256_movemask_epi8(_mm256_or_si256(_mm256_cmpeq_epi8(x, vrep), _mm256_cmpeq_epi8(x, vcomp))));
    if (!msep || (msep & ((msep << 1) | 1u))) break;
    const __m256i d = _mm256_sub_epi8(x, c0);
    const std::uint32_t mdig = static_cast<std::uint32_t>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(_mm256_min_epu8(d, c9), d)));
    const std::uint32_t msg = static_cast<std::uint32_t>(_mm256_movemask_epi8(_mm256_or_si256(_mm256_cmpeq_epi8(x, cminus), _mm256_cmpeq_epi8(x, cplus))));
    last = 31u - static_cast<unsigned>(std::countl_zero(msep));
    const std::uint32_t wm = static_cast<std::uint32_t>((std::uint64_t{2} << last) - 1);
    const std::uint32_t sg = msg & ((msep << 1) | 1u);
    std::uint32_t r4 = ~msep & (~msep >> 1);
    r4 &= r4 >> 2;  // bit i: bytes i..i+3 are not separators
    if ((((~(mdig | msep | sg)) | ((sg << 1) & ~mdig) | (r4 & (~msep >> 4))) & wm) != 0) break;
    na = static_cast<unsigned>(std::popcount(msep));
    if (!sk) {  // the caller would sniff for a lock here: done here when floats_lock_sep_ok shows the sniff must fail
      if (floats_lock_sep_ok(q, end, msep, vrep, vcomp)) break;
      HL7CORE_NSTAT(floats_sniffs, 1);
      sk = *wait;
      if (*wait < 256) *wait *= 2;
    }
  }
  if (skip) *skip = sk;
  p = q;
  j = jj;
  c.parsed += total;
  return total;
}
HL7CORE_NOINLINE unsigned floats_window_ints(const char*& p, __m256i x, std::uint32_t msep, unsigned na, unsigned last, float* out, std::size_t& j, NumberCounts& c) {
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
HL7CORE_NOINLINE unsigned floats_window(const char*& p, __m256i vrep, __m256i vcomp, float* out, std::size_t& j, NumberCounts& c, const char* end = nullptr,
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
                                        NumberCounts& c) {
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
                                        NumberCounts& c) {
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
HL7CORE_HOT const char* floats_ilock_run(const char* q, const char* end, char sep, char sg, float* out, std::size_t cap, std::size_t& j, NumberCounts& c) {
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
                                         NumberCounts& c) {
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
HL7CORE_NOINLINE bool floats_lock(const char*& p, const char* end, char rep, char comp, float* out, std::size_t cap, std::size_t& j, NumberCounts& c, bool& pm_hint) {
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
// frugal: ISS-236  the default token marker of the float decoders: nothing. decode_floats_marked passes one that records the start of
// each bad token (bad) and counts the empty positions the scalar loops skip (empty: a separator where a token would start).
struct NoMark {
  void bad(const char*) const {}
  void empty() const {}
};
// frugal: REQ-050
// frugal: DES-027
template <class Mark = NoMark>
HL7CORE_HOT std::size_t floats_tiny(const char* p, const char* end, char rep, char comp, float* out, std::size_t cap, NumberCounts& c, Mark mark = {}) {
  std::size_t j = 0;
  while (p != end) {
    if (*p == rep || *p == comp) {  // empty token
      mark.empty();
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
      mark.bad(t);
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
// frugal: ISS-307
// frugal: DES-051
// The tiers of decode_floats: scalar, avx2 (lock and window kernels); kF32Tier is its default and F32's caps tier.
inline constexpr TierSet kF32Tiers = tier_bit(SimdTier::scalar) | (HL7CORE_NUMBER_WINDOW32 ? tier_bit(SimdTier::avx2) : 0u);
inline constexpr SimdTier kF32Tier = pick(kMaxTier, kF32Tiers);

// T: the tier (scalar: the token loop alone, no vector code). mark.bad(t): the start of every bad token;
// mark.empty(): every empty position but a trailing one (only the scalar tier rejects a token or skips an empty one; the window and lock
// kernels decline a window that holds either).
template <SimdTier T, class Mark = NoMark>
inline std::size_t decode_floats_impl(std::string_view obx5, const Separators& seps, float* out, std::size_t cap, NumberCounts& c, Mark mark = {}) {
  [[maybe_unused]] constexpr bool kAvx2 = run_tier<T, kF32Tiers>() == SimdTier::avx2;
  c = NumberCounts{};
  const char* p = obx5.data();
  const char* const end = p + obx5.size();
  const char rep = seps.rep, comp = seps.comp;
  std::size_t j = 0;
#if HL7CORE_NUMBER_WINDOW32
  [[maybe_unused]] const bool lockable = kAvx2 && !detail::is_number_char(rep) && !detail::is_number_char(comp);
  [[maybe_unused]] unsigned skip = 0, wait = 32;  // scalar tokens or windows before the next lock attempt; the pause after a failed attempt doubles up to 256 (1 after a lock)
  [[maybe_unused]] unsigned cool = 0, backoff = 9;  // the same for the window (9 .. 288)
  [[maybe_unused]] bool pm_hint = false;            // the last lock used a '+'/'-' per token sign
  [[maybe_unused]] const __m256i vrep = _mm256_set1_epi8(rep), vcomp = _mm256_set1_epi8(comp);
#endif
  while (p != end) {
    if (*p == rep || *p == comp) {  // empty token
      mark.empty();
      ++p;
      continue;
    }
#if HL7CORE_NUMBER_WINDOW32
    if constexpr (kAvx2) if (lockable) {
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
      // frugal: ISS-567  the field tail (under 40 bytes: no window or lock fits, so only scalar tokens are left) through the fused tiny
      // loop: the same grammar, values, counts and marks as the burst below (rep and comp are not number characters here)
      if (end - p < 40) return j + detail::floats_tiny(p, end, rep, comp, out + j, cap - j, c, mark);
    }
#endif
    // The scalar tier takes a burst of tokens before the kernels are tried again (until the lock or window pause runs out), in a
    // tight loop without the per-token pause bookkeeping (measured: the bookkeeping cost the declined regimes 4-18%).
    unsigned burst = 1;
#if HL7CORE_NUMBER_WINDOW32
    if constexpr (kAvx2) if (lockable) {
      burst = skip;
      if (cool && cool < burst) burst = cool;
      if (!burst) burst = 1;
    }
#endif
    unsigned done = 0;
    do {
      const char* const t = p;
#if HL7CORE_NUMBER_WINDOW32
      if constexpr (kAvx2) if (lockable && end - p >= 16) {  // the token end from one 16-byte compare; a longer token falls through to the byte loop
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
        mark.bad(t);
      }
      if (p != end) ++p;
      ++done;
      while (p != end && (*p == rep || *p == comp)) mark.empty(), ++p;  // empty tokens
    } while (done < burst && p != end);
#if HL7CORE_NUMBER_WINDOW32
    if constexpr (kAvx2) {
      skip -= skip < done ? skip : done;
      cool -= cool < done ? cool : done;
    }
#endif
  }
  return j;
}
}  // namespace detail

// T: the tier (default: the highest decode_floats has in this build; see detail::kF32Tiers).
template <SimdTier T = detail::kF32Tier>
inline std::size_t decode_floats(std::string_view obx5, const Separators& seps, float* out, std::size_t cap, NumberCounts& c) {
  if (obx5.size() < 16) {  // S3a: no window or lock fits
    // one short plain token (vitals, lab): no token loop and no per-status counter updates (ISS-091)
    if (obx5.size() - 1 < 8 && cap && !detail::is_number_char(seps.rep) && !detail::is_number_char(seps.comp)) {
      float v;
      if (detail::float_one(obx5.data(), obx5.size(), v)) {
        HL7CORE_NSTAT(floats_scalar_tok, 1);
        out[0] = v;
        c = NumberCounts{1, 0, 0, 0};
        return 1;
      }
    }
    c = NumberCounts{};
    return detail::floats_tiny(obx5.data(), obx5.data() + obx5.size(), seps.rep, seps.comp, out, cap, c);
  }
  return detail::decode_floats_impl<T>(obx5, seps, out, cap, c);
}

// frugal: ISS-236  decode_floats (the same values, counts and result) that also reports what a list caller needs to keep every position
// without decoding token by token again: bad_at gets the byte offset in obx5 of the start of every bad token, in text order (c.bad of
// them), and `empty` the number of empty positions (a separator at either end or two in a row; an empty text is one). Positions (the
// separators + 1) = c.parsed + c.bad + empty.
namespace detail {
struct ListMark {
  const char* base;
  std::vector<std::size_t>* bad_at;
  std::size_t* empties;
  void bad(const char* t) const { bad_at->push_back(static_cast<std::size_t>(t - base)); }
  void empty() const { ++*empties; }
};
}  // namespace detail
// T: as for decode_floats.
template <SimdTier T = detail::kF32Tier>
inline std::size_t decode_floats_marked(std::string_view obx5, const Separators& seps, float* out, std::size_t cap, NumberCounts& c,
                                        std::vector<std::size_t>& bad_at, std::size_t& empty) {
  empty = obx5.empty() || obx5.back() == seps.rep || obx5.back() == seps.comp;   // the trailing position (the loops do not see it)
  const detail::ListMark mark{obx5.data(), &bad_at, &empty};
  if (obx5.size() < 16) {
    if (obx5.size() - 1 < 8 && cap && !detail::is_number_char(seps.rep) && !detail::is_number_char(seps.comp)) {
      float v;
      if (detail::float_one(obx5.data(), obx5.size(), v)) {
        HL7CORE_NSTAT(floats_scalar_tok, 1);
        out[0] = v;
        c = NumberCounts{1, 0, 0, 0};
        return 1;
      }
    }
    c = NumberCounts{};
    return detail::floats_tiny(obx5.data(), obx5.data() + obx5.size(), seps.rep, seps.comp, out, cap, c, mark);
  }
  return detail::decode_floats_impl<T>(obx5, seps, out, cap, c, mark);
}

}  // namespace hl7core
