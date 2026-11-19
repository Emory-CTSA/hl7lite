// Shape-locked group primitives (AVX2) shared by the f64, int and f32 engines: geometry, layout test vectors and
// checks, digit reductions. Split from text.hpp (ISS-087).
#pragma once

#include <cstdint>

#include "hl7core/parse/parsers/kernels/simd.hpp"

#if HL7CORE_NUMBER_WINDOW32
namespace hl7core {
namespace detail {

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

}  // namespace detail
}  // namespace hl7core
#endif
