// The SIMD tier header (R14): the compiled-ISA macros (HL7CORE_HAVE_SSE2/AVX2), the number-kernel window macros
// (HL7CORE_NUMBER_WINDOW: SSE2, _WINDOW32: AVX2), SimdTier with the per-kernel tier rule, and the inlining attributes of
// the hot per-token helpers. Split from text.hpp (ISS-087). Every kernel header includes it first, so a file including
// only a kernel header sees the same macros as one including message.hpp (one definition rule).
#pragma once

#include <cstdint>
#include <type_traits>

// The vector paths compiled into this build, from the compiler's ISA macros. HL7CORE_FORCE_SCALAR (a compile definition)
// disables them; the scalar tier stays reachable as a reference either way (ISS-307: defined here, not in message.hpp).
#if !defined(HL7CORE_FORCE_SCALAR) && (defined(__SSE2__) || defined(_M_X64))
#define HL7CORE_HAVE_SSE2 1
#endif
#if !defined(HL7CORE_FORCE_SCALAR) && defined(__AVX2__)
#define HL7CORE_HAVE_AVX2 1
#endif

// Vector window in for_each_number_f64: needs SSE2 and little-endian byte order (HL7CORE_FORCE_SCALAR turns it off).
#if defined(HL7CORE_HAVE_SSE2) && defined(__BYTE_ORDER__) && __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
#define HL7CORE_NUMBER_WINDOW 1
#include <emmintrin.h>
#else
#define HL7CORE_NUMBER_WINDOW 0
#endif
// 32-byte window (and batched integer conversion) in for_each_number_f64: additionally needs AVX2.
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

// A kernel's vector tier. Each tiered kernel takes `SimdTier T` (default: its own highest compiled tier) and runs the highest
// tier of its tier set that is <= T; a forced tier the kernel lacks warns at compile time (tier_clamped).
// frugal: ISS-307
// frugal: DES-051
enum class SimdTier : std::uint8_t { scalar, sse2, avx2 };

namespace detail {
// frugal: ISS-307
// frugal: DES-051
// The highest tier compiled into this build.
inline constexpr SimdTier kMaxTier =
#if defined(HL7CORE_HAVE_AVX2)
    SimdTier::avx2;
#elif defined(HL7CORE_HAVE_SSE2)
    SimdTier::sse2;
#else
    SimdTier::scalar;
#endif

// The tiers a kernel implements in this build: bit i is SimdTier(i); scalar is always present.
using TierSet = unsigned;
constexpr TierSet tier_bit(SimdTier t) { return 1u << static_cast<unsigned>(t); }
inline constexpr TierSet kScalarOnly = tier_bit(SimdTier::scalar);

// frugal: ISS-307
// frugal: DES-051
// The highest tier of `set` that is <= t (the NumWin clamp rule).
constexpr SimdTier pick(SimdTier t, TierSet set) {
  for (unsigned i = static_cast<unsigned>(t); i > 0; --i)
    if (set & (1u << i)) return static_cast<SimdTier>(i);
  return SimdTier::scalar;
}

// Named only when a forced tier is clamped, so the clamp shows at build time (owner 2026-11-16 Q2).
template <SimdTier Forced, SimdTier Runs>
[[deprecated("SimdTier clamped: this kernel lacks the forced tier in this build and runs a lower one")]]
constexpr void tier_clamped() {}

// frugal: ISS-307
// frugal: DES-051
// The tier a kernel with tier set Set runs when asked for T: pick(T, Set), with the tier_clamped warning when that is below T.
template <SimdTier T, TierSet Set>
constexpr SimdTier run_tier() {
  constexpr SimdTier r = pick(T, Set);
  if constexpr (r != T) tier_clamped<T, r>();
  return r;
}

// Calls fn(std::integral_constant<SimdTier, t>{}) for each tier t of Set, scalar first (tier parity tests, kernel benchmarks).
template <TierSet Set, class Fn>
void for_each_tier(Fn&& fn) {
  fn(std::integral_constant<SimdTier, SimdTier::scalar>{});
  if constexpr ((Set & tier_bit(SimdTier::sse2)) != 0) fn(std::integral_constant<SimdTier, SimdTier::sse2>{});
  if constexpr ((Set & tier_bit(SimdTier::avx2)) != 0) fn(std::integral_constant<SimdTier, SimdTier::avx2>{});
}
}  // namespace detail
}  // namespace hl7core
