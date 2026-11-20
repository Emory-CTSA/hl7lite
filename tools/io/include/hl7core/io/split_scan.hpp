// The AVX2 boundary search of RecordSplitter (the avx2 tier of find_boundary), as a header so split.cpp and the build-time calibration
// program (tools/calibrate) run the same code. Jump is kJump of the calibrated constants (docs/DESIGN.md "Build-time calibrated constants").
#pragma once

#include <cstddef>
#include <cstdint>
#include <cstring>

#include "hl7core/parse/parsers/kernels/simd.hpp"  // HL7CORE_HAVE_AVX2

#ifdef HL7CORE_HAVE_AVX2
#include <bit>
#include <immintrin.h>

namespace hl7core::detail {

// Boundary search on masks (S5-R): the first LF at k >= scan that is followed by LF or CR LF (the start of a terminator chain of at least two
// terminators), or n. LF and CR bits of two adjacent 32-byte blocks give m2 = ml & (ml >> 1 | (mc >> 1 & ml >> 2)) for the first block, so a boundary needs
// no per-LF call and no per-LF mispredict. Jump LF-free blocks in a row (a long segment, e.g. a waveform) hand the rest to memchr, which runs at 32 bytes a
// cycle; the fast loop has no call inside, so its state stays in registers (a call there doubled the time on short segments).
// Jump is measured at configure time on the build host and compiled in (HL7CORE_KJUMP); the result is the same for any Jump >= 1.
// frugal: DES-032
// frugal: ISS-410
inline constexpr std::size_t kBoundaryBlock = 32;

// frugal: REQ-016
inline void lf_cr_masks(const char* p, std::uint64_t& ml, std::uint64_t& mc) {
  const __m256i v = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(p));
  ml = static_cast<std::uint32_t>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(v, _mm256_set1_epi8('\n'))));
  mc = static_cast<std::uint32_t>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(v, _mm256_set1_epi8('\r'))));
}

// Position of a boundary LF; n + 1 asks for a memchr jump (i = the next block); n when the blocks ran out (i = where the scalar tail starts).
template <unsigned Jump>
inline std::size_t scan_blocks(const char* base, std::size_t n, std::size_t& i) {
  constexpr std::size_t kW = kBoundaryBlock;
  std::uint64_t l0, c0, l1, c1;
  lf_cr_masks(base + i, l0, c0);
  lf_cr_masks(base + i + kW, l1, c1);
  unsigned zeros = 0;
  for (;;) {
    const std::uint64_t ml = l0 | (l1 << kW), mc = c0 | (c1 << kW);
    const std::uint64_t m2 = ml & ((ml >> 1) | ((mc >> 1) & (ml >> 2))) & ((std::uint64_t{1} << kW) - 1);
    if (m2) return i + static_cast<std::size_t>(std::countr_zero(m2));
    zeros = (zeros + 1) & (0u - static_cast<unsigned>(l0 == 0));  // branch-free: the LF density of real segments is data dependent
    i += kW;
    if (i + 2 * kW > n) return n;
    // one combined test: written as `zeros >= Jump && !l1`, GCC evaluated !l1 first (a branch on the LF density of the block, mispredicted) and the time doubled
    if (static_cast<unsigned>(zeros >= Jump) & static_cast<unsigned>(l1 == 0)) return n + 1;
    l0 = l1;
    c0 = c1;
    lf_cr_masks(base + i + kW, l1, c1);
  }
}

template <unsigned Jump>
inline std::size_t boundary_search_avx2(const char* base, std::size_t n, std::size_t scan) {
  constexpr std::size_t kW = kBoundaryBlock;
  std::size_t i = scan;
  while (i + 2 * kW <= n) {
    const std::size_t r = scan_blocks<Jump>(base, n, i);
    if (r < n) return r;
    if (r == n) break;
    const void* q = std::memchr(base + i + kW, '\n', n - i - kW);
    if (!q) return n;
    i = static_cast<std::size_t>(static_cast<const char*>(q) - base);
  }
  for (; i < n; ++i) {
    if (base[i] != '\n') continue;
    if (i + 1 < n && base[i + 1] == '\n') return i;
    if (i + 2 < n && base[i + 1] == '\r' && base[i + 2] == '\n') return i;
  }
  return n;
}

}  // namespace hl7core::detail
#endif
