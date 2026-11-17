#include "hl7core/corpus.hpp"

#include <bit>
#include <cstdint>

#include "hl7core/kernels/simd.hpp"  // HL7CORE_HAVE_AVX2
#if defined(HL7CORE_HAVE_AVX2)
#include <immintrin.h>
#endif

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cstring>
#include <utility>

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

MappedFile::MappedFile(MappedFile&& o) noexcept
    : mapped_(std::exchange(o.mapped_, nullptr)), size_(std::exchange(o.size_, 0)), fallback_(std::move(o.fallback_)) {}

MappedFile& MappedFile::operator=(MappedFile&& o) noexcept {
  if (this != &o) {
    close();
    mapped_ = std::exchange(o.mapped_, nullptr);
    size_ = std::exchange(o.size_, 0);
    fallback_ = std::move(o.fallback_);
  }
  return *this;
}

void MappedFile::close() {
  if (mapped_) munmap(const_cast<char*>(mapped_), size_);
  mapped_ = nullptr;
  size_ = 0;
  fallback_.clear();
}

bool MappedFile::open(const char* path) {
  close();
  const int fd = ::open(path, O_RDONLY | O_CLOEXEC);
  if (fd < 0) return false;
  struct stat st;
  bool ok = fstat(fd, &st) == 0;
  if (ok && S_ISREG(st.st_mode) && st.st_size > 0) {
    void* p = mmap(nullptr, static_cast<std::size_t>(st.st_size), PROT_READ, MAP_PRIVATE, fd, 0);
    if (p != MAP_FAILED) {
      mapped_ = static_cast<const char*>(p);
      size_ = static_cast<std::size_t>(st.st_size);
      ::close(fd);
      return true;
    }
  }
  if (ok) {  // empty file, pipe or failed mapping: read it
    char buf[1 << 16];
    for (;;) {
      const ssize_t r = ::read(fd, buf, sizeof buf);
      if (r < 0) { ok = false; break; }
      if (r == 0) break;
      fallback_.append(buf, static_cast<std::size_t>(r));
    }
  }
  ::close(fd);
  if (!ok) fallback_.clear();
  return ok;
}

}  // namespace hl7core
