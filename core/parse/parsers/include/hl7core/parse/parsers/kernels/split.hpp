// Field splitters: repetitions, components, subcomponents (memchr or SIMD mask). Split from text.hpp (ISS-087).
#pragma once

#include <bit>
#include <cstddef>
#include <cstring>
#include <string_view>

#include "hl7core/parse/parsers/kernels/simd.hpp"
#include "hl7core/parse/parsers/separators.hpp"

namespace hl7core {

namespace detail {
// frugal: ISS-307
// frugal: DES-051
// The tiers of for_each_split: scalar (split_memchr), sse2 (16-byte masks), avx2 (32-byte masks, then 16).
inline constexpr TierSet kSplitTiers = tier_bit(SimdTier::scalar) | (HL7CORE_NUMBER_WINDOW ? tier_bit(SimdTier::sse2) : 0u) |
                                       (HL7CORE_NUMBER_WINDOW32 ? tier_bit(SimdTier::avx2) : 0u);
inline constexpr SimdTier kSplitTier = pick(kMaxTier, kSplitTiers);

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
// as split_memchr. W: sse2 or avx2 (the 32-byte blocks).
// frugal: DES-031
template <SimdTier W, class F>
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
  if constexpr (W == SimdTier::avx2) if (n >= 32) {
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
// T: the tier (default: the highest for_each_split has in this build; see detail::kSplitTiers).
// frugal: DES-016
template <SimdTier T = detail::kSplitTier, class F>
inline void for_each_split(std::string_view sv, char sep, F&& f) {
  [[maybe_unused]] constexpr SimdTier R = detail::run_tier<T, detail::kSplitTiers>();
#if HL7CORE_NUMBER_WINDOW
  if constexpr (R != SimdTier::scalar) {
    detail::split_mask<R>(sv, sep, f);
    return;
  }
#endif
  detail::split_memchr(sv, sep, f);
}

// The n-th piece (1-based) of sv split on sep; n = 0 gives sv whole. Absent (sv absent, or fewer than n pieces): a view whose
// data() is nullptr; a present empty piece keeps a non-null data(). One memchr per piece up to the n-th.
// frugal: REQ-077, ISS-432
inline std::string_view nth_split(std::string_view sv, char sep, std::size_t n) {
  if (n == 0 || sv.data() == nullptr) return sv;
  const char* p = sv.data();
  const char* const end = p + sv.size();
  for (;; --n) {
    const char* q = static_cast<const char*>(std::memchr(p, sep, static_cast<std::size_t>(end - p)));
    if (n == 1) return std::string_view(p, static_cast<std::size_t>((q ? q : end) - p));
    if (!q) return {};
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

}  // namespace hl7core
