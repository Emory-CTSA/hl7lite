// Message framing for tests, tools and benchmarks (not part of libhl7core, ISS-409): canonical record splitting of a corpus file
// (eval/benches/SPEC.md "Record splitting") and the whole-buffer framing modes of split_buffer. Library hl7core_split (tools/io).
#pragma once

#include <cstddef>
#include <cstdint>
#include <string_view>
#include <utility>
#include <vector>

#include "hl7core/parse/parsers/kernels/simd.hpp"  // SimdTier

namespace hl7core {

namespace detail {
// frugal: ISS-307
// frugal: DES-051
// The tiers of find_boundary: scalar (memchr per LF), avx2 (LF/CR masks of 32-byte blocks).
inline constexpr TierSet kBoundaryTiers =
#if defined(HL7CORE_HAVE_AVX2)
    tier_bit(SimdTier::scalar) | tier_bit(SimdTier::avx2);
#else
    kScalarOnly;
#endif
inline constexpr SimdTier kBoundaryTier = pick(kMaxTier, kBoundaryTiers);

// find_boundary on tier R, one of kBoundaryTiers (defined in framing.cpp for each).
template <SimdTier R>
std::size_t find_boundary_tier(const char* base, std::size_t n, std::size_t scan);

#if defined(HL7CORE_HAVE_AVX2)
// The avx2 tier with a forced kJump (instances for 1, 8 and 64 only): for the parity test of the calibrated constant (ISS-410).
template <unsigned Jump>
std::size_t find_boundary_avx2_jump(const char* base, std::size_t n, std::size_t scan);
#endif

// The first LF at k >= scan that is followed by LF or CR LF (the start of a terminator chain of at least two terminators),
// or n. T: the tier (default: the highest find_boundary has in this build).
template <SimdTier T = kBoundaryTier>
inline std::size_t find_boundary(const char* base, std::size_t n, std::size_t scan) {
  return find_boundary_tier<run_tier<T, kBoundaryTiers>()>(base, n, scan);
}
}  // namespace detail

// How many separators of each kind were seen. A separator is a run of two or more line terminators ("\n" or "\r\n").
struct SeparatorCounts {
  std::size_t lf_lf = 0;      // exactly "\n\n"
  std::size_t crlf_crlf = 0;  // exactly "\r\n\r\n"
  std::size_t other = 0;      // every other run (mixed, longer)
};

// Yields the records of one buffer as views into it (no copies): pieces between separators, trimmed of leading and
// trailing CR/LF bytes only, empty pieces dropped, a trailing partial record kept. A lone CR, CR CR or a single
// newline is not a separator. A record never spans buffers: use one splitter per file.
// frugal: REQ-016
class RecordSplitter {
 public:
  explicit RecordSplitter(std::string_view data) : data_(data) {}
  bool next(std::string_view& record);  // false when exhausted
  const SeparatorCounts& counts() const { return counts_; }  // separators passed so far

 private:
  std::string_view data_;
  std::size_t pos_ = 0;
  SeparatorCounts counts_;
};

// Framing mode of split_buffer; the values are the HL7IO_SPLIT_* constants (split.cpp checks).
// frugal: ISS-309
enum class SplitMode : std::int32_t {
  automatic = 0,  // mllp when the first non-whitespace byte is 0x0B, else msh
  blank = 1,      // RecordSplitter
  mllp = 2,       // frames 0x0B ... 0x1C [0x0D], also ended by the next 0x0B or the end of the buffer; bytes outside frames are ignored
  msh = 3,        // a new message at every "MSH" that starts the buffer or a line; CR/LF trimmed at both ends
};

// What an mllp split passed over (all 0 in the other modes).
// frugal: ISS-409
struct SplitStats {
  std::int64_t ignored_bytes = 0;        // bytes outside frames, CR and LF excluded
  std::int64_t unterminated_frames = 0;  // frames that did not end at 0x1C (next 0x0B or end of buffer)
};

// Message spans (offset, length) of a whole buffer, appended to spans. Leading whitespace and trailing blank lines are trimmed
// (mllp, msh; spaces before the last terminator stay), blank pieces dropped. stats (may be null) is overwritten.
// false: unknown mode (spans untouched).
// frugal: ISS-309
// frugal: ISS-132
// frugal: ISS-409
bool split_buffer(std::string_view buf, SplitMode mode, std::vector<std::pair<std::int64_t, std::int64_t>>& spans,
                  SplitStats* stats = nullptr);

}  // namespace hl7core
