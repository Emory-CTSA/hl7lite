// SIMD tier macros of the number kernels (HL7CORE_NUMBER_WINDOW: SSE2, _WINDOW32: AVX2) and the inlining
// attributes of the hot per-token helpers. Split from text.hpp (ISS-087).
#pragma once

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
