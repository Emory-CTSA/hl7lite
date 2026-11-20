#include "hl7core/io/split.hpp"
#include "hl7core/io/split.h"

#include <bit>
#include <cstdint>

#include "hl7core/parse/parsers/kernels/simd.hpp"  // HL7CORE_HAVE_AVX2
#if defined(HL7CORE_HAVE_AVX2)
#include <immintrin.h>
#endif

#include <cstring>

namespace hl7core {

#ifdef HL7CORE_HAVE_AVX2
namespace {
// Boundary search on masks (S5-R, the avx2 tier of find_boundary): the first LF at k >= scan that is followed by LF or CR LF (the start of a terminator chain of at least two
// terminators), or n. LF and CR bits of two adjacent 32-byte blocks give m2 = ml & (ml >> 1 | (mc >> 1 & ml >> 2)) for the first block, so a boundary needs
// no per-LF call and no per-LF mispredict. kJump LF-free blocks in a row (a long segment, e.g. a waveform) hand the rest to memchr, which runs at 32 bytes a
// cycle; the fast loop has no call inside, so its state stays in registers (a call there doubled the time on short segments).
// frugal: DES-032
constexpr std::size_t kW = 32;
constexpr unsigned kJump = 8;
inline void lf_cr_masks(const char* p, std::uint64_t& ml, std::uint64_t& mc) {
  const __m256i v = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(p));
  ml = static_cast<std::uint32_t>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(v, _mm256_set1_epi8('\n'))));
  mc = static_cast<std::uint32_t>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(v, _mm256_set1_epi8('\r'))));
}
// Position of a boundary LF; n + 1 asks for a memchr jump (i = the next block); n when the blocks ran out (i = where the scalar tail starts).
inline std::size_t scan_blocks(const char* base, std::size_t n, std::size_t& i) {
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
    // one combined test: written as `zeros >= kJump && !l1`, GCC evaluated !l1 first (a branch on the LF density of the block, mispredicted) and the time doubled
    if (static_cast<unsigned>(zeros >= kJump) & static_cast<unsigned>(l1 == 0)) return n + 1;
    l0 = l1;
    c0 = c1;
    lf_cr_masks(base + i + kW, l1, c1);
  }
}
}  // namespace
#endif

namespace {
// The body of find_boundary_tier<R>, inline so RecordSplitter::next gets it inlined as before (the explicit instances are
// out of line).
// frugal: ISS-307
// frugal: REQ-016
template <SimdTier R>
inline std::size_t boundary_search(const char* base, std::size_t n, std::size_t scan) {
  if constexpr (R == SimdTier::scalar) {
    for (std::size_t i = scan; i < n;) {
      const void* q = std::memchr(base + i, '\n', n - i);
      if (!q) return n;
      const std::size_t k = static_cast<std::size_t>(static_cast<const char*>(q) - base);
      if (k + 1 < n && base[k + 1] == '\n') return k;
      if (k + 2 < n && base[k + 1] == '\r' && base[k + 2] == '\n') return k;
      i = k + 1;
    }
    return n;
  } else {
#ifdef HL7CORE_HAVE_AVX2
    static_assert(R == SimdTier::avx2);
    std::size_t i = scan;
    while (i + 2 * kW <= n) {
      const std::size_t r = scan_blocks(base, n, i);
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
#endif
  }
}
}  // namespace

namespace detail {
template <SimdTier R>
std::size_t find_boundary_tier(const char* base, std::size_t n, std::size_t scan) {
  return boundary_search<R>(base, n, scan);
}
template std::size_t find_boundary_tier<SimdTier::scalar>(const char*, std::size_t, std::size_t);
#ifdef HL7CORE_HAVE_AVX2
template std::size_t find_boundary_tier<SimdTier::avx2>(const char*, std::size_t, std::size_t);
#endif
}  // namespace detail

// frugal: REQ-016
bool RecordSplitter::next(std::string_view& rec) {
  const char* const base = data_.data();
  const std::size_t n = data_.size();
  while (pos_ < n) {
    const std::size_t start = pos_;
    std::size_t piece_end = n, resume = n;
    const std::size_t k = boundary_search<detail::kBoundaryTier>(base, n, start);
    if (k < n) {
      // chain of terminators beginning at this LF (a preceding CR belongs to it)
      const std::size_t run_start = (k > start && base[k - 1] == '\r') ? k - 1 : k;
      std::size_t e = k + 1;
      std::size_t terms = 1;
      for (;;) {
        if (e < n && base[e] == '\n') { ++e; ++terms; }
        else if (e + 1 < n && base[e] == '\r' && base[e + 1] == '\n') { e += 2; ++terms; }
        else break;
      }
      piece_end = run_start;
      resume = e;
      const std::size_t len = e - run_start;
      if (terms == 2 && len == 2) ++counts_.lf_lf;
      else if (terms == 2 && len == 4) ++counts_.crlf_crlf;
      else ++counts_.other;
    }
    pos_ = resume;
    std::size_t b = start, e = piece_end;
    while (b < e && (base[b] == '\r' || base[b] == '\n')) ++b;
    while (e > b && (base[e - 1] == '\r' || base[e - 1] == '\n')) --e;
    if (e > b) {
      rec = std::string_view(base + b, e - b);
      return true;
    }
  }
  return false;
}


static_assert(static_cast<int>(SplitMode::automatic) == HL7IO_SPLIT_AUTO && static_cast<int>(SplitMode::blank) == HL7IO_SPLIT_BLANK &&
              static_cast<int>(SplitMode::mllp) == HL7IO_SPLIT_MLLP && static_cast<int>(SplitMode::msh) == HL7IO_SPLIT_MSH);

namespace {
// The one scan of split_buffer and hl7io_split_buffer: emit(offset, length) once per message span, in order (the vector API appends,
// the C API writes below its capacity and counts above it). stats is not null. false: unknown mode.
// frugal: ISS-309
// frugal: ISS-132
// frugal: ISS-409
template <class Emit>
bool scan_buffer(std::string_view buf, SplitMode mode, SplitStats& stats, Emit&& emit) {
  // leading whitespace and trailing blank lines trimmed (spaces before the last terminator stay); blank pieces dropped
  auto push = [&](std::size_t b, std::size_t e) {
    while (b < e && (buf[b] == '\r' || buf[b] == '\n' || buf[b] == ' ' || buf[b] == '\t')) ++b;
    for (std::size_t k = e; k > b; --k) {
      const char c = buf[k - 1];
      if (c == '\r' || c == '\n') e = k - 1;
      else if (c != ' ' && c != '\t') break;
    }
    std::size_t k = b;
    while (k < e && (buf[k] == ' ' || buf[k] == '\t')) ++k;
    if (k < e) emit(static_cast<std::int64_t>(b), static_cast<std::int64_t>(e - b));
  };
  if (mode == SplitMode::automatic) {
    // mllp only when the first non-whitespace byte is the start block (a stray 0x0B later in a text file does not select it)
    std::size_t f = 0;
    while (f < buf.size() && (buf[f] == '\r' || buf[f] == '\n' || buf[f] == ' ' || buf[f] == '\t')) ++f;
    mode = f < buf.size() && buf[f] == '\x0b' ? SplitMode::mllp : SplitMode::msh;
  }
  switch (mode) {
    case SplitMode::blank: {
      RecordSplitter sp(buf);
      std::string_view r;
      while (sp.next(r)) emit(static_cast<std::int64_t>(r.data() - buf.data()), static_cast<std::int64_t>(r.size()));
      return true;
    }
    case SplitMode::mllp: {
      // D9: a frame starts at 0x0B and ends at the first 0x1C (one 0x0D after it is part of the frame end), the next 0x0B or the end of
      // the buffer; the last two are unterminated frames. Out-of-frame bytes except CR and LF are counted in ignored_bytes.
      const std::size_t n = buf.size();
      auto skip_to_start = [&](std::size_t from) {   // the next 0x0B at or after from (n: none); counts the bytes passed over
        std::size_t q = from;
        while (q < n && buf[q] != '\x0b') {
          if (buf[q] != '\r' && buf[q] != '\n') ++stats.ignored_bytes;
          ++q;
        }
        return q;
      };
      std::size_t p = skip_to_start(0);
      while (p < n) {
        const std::size_t b = p + 1;
        std::size_t e = b;
        while (e < n && buf[e] != '\x1c' && buf[e] != '\x0b') ++e;
        push(b, e);
        if (e < n && buf[e] == '\x1c') {
          std::size_t next = e + 1;
          if (next < n && buf[next] == '\r') ++next;
          p = skip_to_start(next);
        } else {
          ++stats.unterminated_frames;   // ended at the next 0x0B (p = e: the next frame) or at the end of the buffer
          p = e;
        }
      }
      return true;
    }
    case SplitMode::msh: {
      // I13: find the line ends with memchr (one cursor for the next CR, one for the next LF) and test "MSH" only right after one; an
      // MSH at offset 0 starts the first span anyway (start is 0). frugal: ISS-421
      const char* const base = buf.data();
      const std::size_t n = buf.size();
      auto next_of = [&](char c, std::size_t from) -> std::size_t {
        if (from >= n) return n;
        const void* q = std::memchr(base + from, c, n - from);
        return q ? static_cast<std::size_t>(static_cast<const char*>(q) - base) : n;
      };
      std::size_t start = 0, cr = next_of('\r', 0), lf = next_of('\n', 0);
      for (;;) {
        const std::size_t p = cr < lf ? cr : lf;
        if (p >= n || p + 4 > n) break;  // no line end left, or no room for "MSH" after it
        const std::size_t i = p + 1;
        if (base[i] == 'M' && base[i + 1] == 'S' && base[i + 2] == 'H') {
          push(start, i);
          start = i;
        }
        if (cr == p) cr = next_of('\r', i);
        if (lf == p) lf = next_of('\n', i);
      }
      push(start, n);
      return true;
    }
    default: return false;
  }
}
}  // namespace

// frugal: ISS-309
// frugal: ISS-132
// frugal: ISS-409
bool split_buffer(std::string_view buf, SplitMode mode, std::vector<std::pair<std::int64_t, std::int64_t>>& spans, SplitStats* stats) {
  SplitStats local;
  SplitStats& st = stats ? *stats : local;
  st = SplitStats{};
  return scan_buffer(buf, mode, st, [&](std::int64_t off, std::int64_t len) { spans.emplace_back(off, len); });
}

}  // namespace hl7core

// frugal: ISS-409
extern "C" int32_t hl7io_split_buffer(const char* buf, int64_t len, int32_t mode, int64_t* offsets, int64_t* lengths, int64_t cap,
                                     int64_t* n, hl7io_split_stats* stats) {
  if ((!buf && len != 0) || len < 0 || cap < 0 || (cap > 0 && (!offsets || !lengths)) || !n) return 1;
  if (mode < HL7IO_SPLIT_AUTO || mode > HL7IO_SPLIT_MSH) return 2;
  hl7core::SplitStats st;
  std::int64_t count = 0;
  // frugal: ISS-421  spans go straight into the caller's arrays below cap and are only counted above it
  hl7core::scan_buffer(std::string_view(buf ? buf : "", static_cast<std::size_t>(len)), static_cast<hl7core::SplitMode>(mode), st,
                       [&](std::int64_t off, std::int64_t ln) {
                         if (count < cap) {
                           offsets[count] = off;
                           lengths[count] = ln;
                         }
                         ++count;
                       });
  *n = count;
  if (stats) {
    stats->ignored_bytes = st.ignored_bytes;
    stats->unterminated_frames = st.unterminated_frames;
  }
  return 0;
}
