// The integer engine decode_ints<I> (int16/uint16/int32/uint32). Split from text.hpp (ISS-087).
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

// ---- decode_ints: typed integer decode (REQ-048, DES-028; plan velvety-petting-dream) ---------------------------------
// Tokens are split on rep and comp as in for_each_number_f64 (empty tokens are skipped). A token that is a plain integer
// ([+-]digits, any number of digits, leading zeros allowed) and fits I is stored; every other non-empty token (decimal, exponent,
// junk, sign only, out of range, negative for an unsigned I other than -0) is counted in `bad`. `parsed` counts the integers
// that fit, also those past capacity; the return value is how many were stored (min(parsed, cap)). Nothing at or past
// out + cap is written; vector stores of the locked kernels need 16 free slots and are not used when fewer are left.
using IntCount = NumberCounts;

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
// frugal: ISS-307
// frugal: DES-051
// The tiers of decode_ints: scalar, avx2 (lock and window kernels); kIntsTier is its default and IntEngine's caps tier.
inline constexpr TierSet kIntsTiers = tier_bit(SimdTier::scalar) | (HL7CORE_NUMBER_WINDOW32 ? tier_bit(SimdTier::avx2) : 0u);
inline constexpr SimdTier kIntsTier = pick(kMaxTier, kIntsTiers);

template <class I, SimdTier T = kIntsTier>
inline std::size_t decode_ints_impl(std::string_view obx5, const Separators& seps, I* out, std::size_t cap, IntCount& c) {
  [[maybe_unused]] constexpr bool kAvx2 = run_tier<T, kIntsTiers>() == SimdTier::avx2;
  c = IntCount{};
  const char* p = obx5.data();
  const char* const end = p + obx5.size();
  const char rep = seps.rep, comp = seps.comp;
  std::size_t j = 0;
#if HL7CORE_NUMBER_WINDOW32
  [[maybe_unused]] const bool lockable = kAvx2 && !detail::is_number_char(rep) && !detail::is_number_char(comp);
  [[maybe_unused]] unsigned skip = 0, wait = 1;  // scalar tokens before the next lock attempt; the pause after a failed attempt doubles up to 64
  [[maybe_unused]] unsigned cool = 0, backoff = 9;  // the same for the typed window
  [[maybe_unused]] bool pm_hint = false;            // the last lock used a '+'/'-' per token sign
  [[maybe_unused]] const __m256i vrep = _mm256_set1_epi8(rep), vcomp = _mm256_set1_epi8(comp);
#endif
  while (p != end) {
    if (*p == rep || *p == comp) {  // empty token
      ++p;
      continue;
    }
#if HL7CORE_NUMBER_WINDOW32
    if constexpr (kAvx2) if (lockable) {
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
    if constexpr (kAvx2) if (lockable && end - p >= 16) {  // the token end from one 16-byte compare; a longer token falls through to the byte loop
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

// T: the tier (default: the highest decode_ints has in this build; see detail::kIntsTiers).
template <class I, SimdTier T = detail::kIntsTier>
inline std::size_t decode_ints(std::string_view obx5, const Separators& seps, I* out, std::size_t cap, IntCount& c) {
  static_assert(detail::kIntType<I>, "decode_ints: I must be int16_t, uint16_t, int32_t or uint32_t");
  if (obx5.size() < 16) {  // S3a: no window or lock fits a field this short
    c = IntCount{};
    return detail::ints_tiny<I>(obx5.data(), obx5.data() + obx5.size(), seps.rep, seps.comp, out, cap, c);
  }
  return detail::decode_ints_impl<I, T>(obx5, seps, out, cap, c);
}

}  // namespace hl7core
