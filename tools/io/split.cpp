#include "hl7core/io/split.hpp"
#include "hl7core/io/split.h"

#include <cstdint>

#include "hl7core/io/split_scan.hpp"  // HL7CORE_HAVE_AVX2, the avx2 boundary search

#include <cstring>

namespace hl7core {

// kJump: LF-free blocks in a row before the AVX2 boundary search hands the rest of a segment to memchr. Measured at configure time on the build
// host (tools/calibrate) and compiled in as HL7CORE_KJUMP; HL7CORE_CALIBRATE=OFF uses the default 8. Any value >= 1 gives the same boundaries.
// frugal: ISS-410
#ifndef HL7CORE_KJUMP
#define HL7CORE_KJUMP 8
#endif
#ifdef HL7CORE_HAVE_AVX2
namespace {
constexpr unsigned kJump = HL7CORE_KJUMP;
static_assert(kJump >= 1, "HL7CORE_KJUMP must be at least 1");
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
    return detail::boundary_search_avx2<kJump>(base, n, scan);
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
#ifdef HL7CORE_HAVE_AVX2
// Test instances: the avx2 search with a forced Jump (parity of the calibrated constant, eval/tests/core/corpus_test.cpp).
template <unsigned Jump>
std::size_t find_boundary_avx2_jump(const char* base, std::size_t n, std::size_t scan) {
  return boundary_search_avx2<Jump>(base, n, scan);
}
template std::size_t find_boundary_avx2_jump<1>(const char*, std::size_t, std::size_t);
template std::size_t find_boundary_avx2_jump<8>(const char*, std::size_t, std::size_t);
template std::size_t find_boundary_avx2_jump<64>(const char*, std::size_t, std::size_t);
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
