#include "hl7core/parse/parsers/message.hpp"

#include <algorithm>
#include <bit>
#include <cstring>
#include <limits>
#include <new>

#if defined(HL7CORE_HAVE_SSE2) || defined(HL7CORE_HAVE_AVX2)
#include <immintrin.h>
#endif

namespace hl7core {

const char* status_name(Err e) {
  switch (e) {
    case Err::ok: return "ok";
    case Err::empty: return "empty";
    case Err::not_msh: return "not_msh";
    case Err::msh_too_short: return "msh_too_short";
    case Err::bad_separators: return "bad_separators";
    case Err::too_large: return "too_large";
  }
  return "unknown";
}

void Message::clear() {
  ++generation_;
  body_ = {};
  seps_ = {};
  seg_begin_.clear();
  seg_end_.clear();
  seg_term_.clear();
  seg_head_.clear();
  first_.clear();
  field_begin_.clear();
  has_escape_ = false;
  rep_any_ = rep_all_ = false;  // frugal: ISS-163
  seg_rep_.clear();
}

void Message::release_index() {
  clear();
  seg_begin_ = {};
  seg_end_ = {};
  seg_term_ = {};
  seg_head_ = {};
  first_ = {};
  field_begin_ = {};
  seg_rep_ = {};
}

// frugal: ISS-163  per-segment repetition flags of a message whose scan found the repetition separator outside MSH-2
// (ek: end of MSH-2 in segment 0); a search per segment, paid only by such messages
void Message::fill_rep(std::size_t ek) {
  const std::size_t ns = seg_begin_.size();
  seg_rep_.reserve(ns, 0);
  std::uint32_t* const r = seg_rep_.data();
  const char rep = seps_.rep;
  for (std::size_t i = 0; i < ns; ++i) {
    const std::size_t b = i == 0 ? ek : seg_begin_[i];
    const std::size_t e = seg_end_[i];
    r[i] = b < e && std::memchr(body_.data() + b, rep, e - b) != nullptr;
  }
  seg_rep_.set_size(ns);
}

static bool is_alnum(unsigned char c) {
  return (c >= '0' && c <= '9') || (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z');
}

namespace {

// Scan kernels. masks() sets bit j of mf for a field separator and bit j of mt for CR/LF at p[j]; kW bytes are read. The escape character is
// collected separately: acc_step() ORs the bytes equal to it into a vector accumulator (a compare and an or per block, one movemask at the end),
// esc_mask() gives the first block's bits (the encoding-characters field lies inside it and is masked off).
struct ScalarScan { static constexpr std::size_t kW = 0; };
#ifdef HL7CORE_HAVE_SSE2
struct Sse2Scan {
  static constexpr std::size_t kW = 16;
  static constexpr std::uint32_t kMask = 0xFFFFu;
  static void masks(const char* p, char fs, std::uint32_t& mf, std::uint32_t& mt) {
    const __m128i v = _mm_loadu_si128(reinterpret_cast<const __m128i*>(p));
    mf = static_cast<std::uint32_t>(_mm_movemask_epi8(_mm_cmpeq_epi8(v, _mm_set1_epi8(fs))));
    mt = static_cast<std::uint32_t>(_mm_movemask_epi8(
        _mm_or_si128(_mm_cmpeq_epi8(v, _mm_set1_epi8('\r')), _mm_cmpeq_epi8(v, _mm_set1_epi8('\n')))));
  }
  using Acc = __m128i;
  static Acc acc_zero() { return _mm_setzero_si128(); }
  static Acc broadcast(char c) { return _mm_set1_epi8(c); }
  static Acc acc_step(const char* p, Acc vesc, Acc a) {
    return _mm_or_si128(a, _mm_cmpeq_epi8(_mm_loadu_si128(reinterpret_cast<const __m128i*>(p)), vesc));
  }
  static bool acc_any(Acc a) { return _mm_movemask_epi8(a) != 0; }
  static std::uint32_t esc_mask(const char* p, char esc) {
    return static_cast<std::uint32_t>(_mm_movemask_epi8(_mm_cmpeq_epi8(_mm_loadu_si128(reinterpret_cast<const __m128i*>(p)), _mm_set1_epi8(esc))));
  }
};
#endif
#ifdef HL7CORE_HAVE_AVX2
struct Avx2Scan {
  static constexpr std::size_t kW = 32;
  static constexpr std::uint32_t kMask = 0xFFFFFFFFu;
  static void masks(const char* p, char fs, std::uint32_t& mf, std::uint32_t& mt) {
    const __m256i v = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(p));
    mf = static_cast<std::uint32_t>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(v, _mm256_set1_epi8(fs))));
    mt = static_cast<std::uint32_t>(_mm256_movemask_epi8(
        _mm256_or_si256(_mm256_cmpeq_epi8(v, _mm256_set1_epi8('\r')), _mm256_cmpeq_epi8(v, _mm256_set1_epi8('\n')))));
  }
  using Acc = __m256i;
  static Acc acc_zero() { return _mm256_setzero_si256(); }
  static Acc broadcast(char c) { return _mm256_set1_epi8(c); }
  static Acc acc_step(const char* p, Acc vesc, Acc a) {
    return _mm256_or_si256(a, _mm256_cmpeq_epi8(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(p)), vesc));
  }
  static bool acc_any(Acc a) { return _mm256_movemask_epi8(a) != 0; }
  static std::uint32_t esc_mask(const char* p, char esc) {
    return static_cast<std::uint32_t>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(p)), _mm256_set1_epi8(esc))));
  }
};
#endif

}  // namespace

// Indexes the body: every field separator byte starts a token (the separator is never CR/LF); segments are the maximal
// runs of non-CR/LF bytes and terminators the runs between them; the same pass reports whether the escape character occurs outside the
// encoding-characters field (has_escape(); that field lies inside the first block, whose escape bits are masked, and the scalar tail compares
// q >= ek). One pass writes through raw pointers into
// uninitialised, reused storage: capacity is checked once per vector block (a block adds at most kW tokens and kW/2
// segment entries). Vector blocks never read past the buffer; the tail is scalar. seg_term_ is filled in a short pass
// after the scan (the rest is still written in one pass).
// The first four bytes at p packed little-endian, zero past the end n (seg_head_; the bytes are not masked to the name).
// frugal: ISS-436
static inline std::uint32_t head4(const char* base, std::size_t p, std::size_t n) {
  std::uint32_t w = 0;
  if (p + 4 <= n) [[likely]] {
    std::memcpy(&w, base + p, 4);
    return w;
  }
  for (std::size_t j = 0; p + j < n; ++j) w |= static_cast<std::uint32_t>(static_cast<unsigned char>(base[p + j])) << (8 * j);
  return w;
}

// Up to one cache line of heads the body scan of find_segment costs about what filling them would.
#ifdef __cpp_lib_hardware_interference_size
constexpr std::size_t kHeadMin = std::hardware_constructive_interference_size / sizeof(std::uint32_t);
#else
constexpr std::size_t kHeadMin = 64 / sizeof(std::uint32_t);
#endif

// frugal: ISS-436  seg_head_ after the scan, one tight pass over seg_begin_ (an AVX2 gather costs more cycles than it saves instructions), for a message with more
// segments than kHeadMin; a smaller message keeps seg_head_ empty and find_segment reads the body.
void Message::fill_heads() {
  const std::size_t ns = seg_begin_.size(), n = body_.size();
  const std::uint32_t* const sb = seg_begin_.data();
  const char* const base = body_.data();
  seg_head_.reserve(ns, 0);
  std::uint32_t* const sh = seg_head_.data();
  std::size_t hc = ns;  // segments [0, hc) start at least four bytes before the end: a plain load each
  while (hc > 0 && std::size_t{sb[hc - 1]} + 4 > n) --hc;  // frugal: ISS-452  size_t sum: no uint32 wrap
  std::size_t j = 0;
  for (; j < hc; ++j) std::memcpy(sh + j, base + sb[j], 4);
  for (; j < ns; ++j) sh[j] = head4(base, sb[j], n);
  seg_head_.set_size(ns);
}

// frugal: ISS-436  find_segment's long-message scan (seg_head_ holds one head per segment): the compact head array filters 16 segments
// per step (GCC/Clang vector extension: AVX2 or SSE2 compares, whichever -march gives), is_segment() confirms a candidate. Out of line so
// the inline find_segment stays the short-message body scan.
std::size_t Message::find_segment_heads(std::uint32_t tag, std::uint32_t mask, std::size_t from) const {
  const std::size_t n = seg_head_.size();
  if (from >= n) return SIZE_MAX;
  const std::uint32_t* const h = seg_head_.data();
  typedef std::uint32_t V8 __attribute__((vector_size(32)));
  const V8 vm = {mask, mask, mask, mask, mask, mask, mask, mask}, vt = {tag, tag, tag, tag, tag, tag, tag, tag};
  // is_segment() on a head match, out of line: the scan stays a leaf (no callee-saved registers to save per call)
  const auto confirm = [this, tag](std::size_t c) __attribute__((noinline)) { return is_segment(c, tag); };
  // pointer bounds fixed before the loop: one add and one compare per 16 heads
  const std::uint32_t* p = h + from;
  const std::uint32_t* const e16 = p + ((n - from) & ~std::size_t{15});
  for (; p != e16; p += 16) {
    V8 a, b;
    std::memcpy(&a, p, sizeof a);
    std::memcpy(&b, p + 8, sizeof b);
    const auto e = ((a & vm) == vt) | ((b & vm) == vt);
    std::uint64_t q[4];
    static_assert(sizeof e == sizeof q);
    std::memcpy(q, &e, sizeof q);
    if (((q[0] | q[1]) | (q[2] | q[3])) == 0) continue;
    for (std::size_t j = 0; j < 16; ++j) {
      if ((p[j] & mask) == tag && confirm(static_cast<std::size_t>(p - h) + j)) return static_cast<std::size_t>(p - h) + j;
    }
  }
  for (const std::uint32_t* const e = h + n; p != e; ++p) {
    if ((*p & mask) == tag && confirm(static_cast<std::size_t>(p - h))) return static_cast<std::size_t>(p - h);
  }
  return SIZE_MAX;
}

// frugal: DES-019
template <class V, bool Esc>
Status Message::parse_impl(std::string_view in, Message& m) {
  m.clear();
  if (in.size() > std::numeric_limits<std::uint32_t>::max()) return {Err::too_large, 0};
  std::size_t b = 0, e = in.size();
  if (e >= 3 && std::memcmp(in.data(), "\xEF\xBB\xBF", 3) == 0) b = 3;
  if (b < e && in[b] == '\x0B') ++b;
  if (e - b >= 2 && in[e - 1] == '\x0D' && in[e - 2] == '\x1C') e -= 2;
  else if (e > b && in[e - 1] == '\x1C') --e;
  const std::string_view body = in.substr(b, e - b);
  const auto fail = [&](Err c, std::size_t at) { return Status{c, static_cast<std::uint32_t>(b + at)}; };

  if (body.empty()) return fail(Err::empty, 0);
  for (std::size_t k = 0; k < 3; ++k) {
    if (k >= body.size() || body[k] != "MSH"[k]) return fail(Err::not_msh, k);
  }
  if (body.size() == 3) return fail(Err::msh_too_short, 3);
  const char fs = body[3];
  if (fs == '\r' || fs == '\n') return fail(Err::msh_too_short, 3);
  if (is_alnum(static_cast<unsigned char>(fs))) return fail(Err::not_msh, 3);

  std::size_t ek = 4;
  while (ek < body.size() && body[ek] != fs && body[ek] != '\r' && body[ek] != '\n') ++ek;
  const std::string_view enc = body.substr(4, ek - 4);
  if (enc.size() < 3) return fail(Err::msh_too_short, ek);
  if (enc.size() > 5) return fail(Err::bad_separators, 4 + 5);
  Separators s;
  s.field = fs;
  s.comp = enc[0];
  s.rep = enc[1];
  s.esc = enc[2];
  s.sub = enc.size() >= 4 ? enc[3] : '&';
  const char chars[5] = {fs, s.comp, s.rep, s.esc, s.sub};
  for (std::size_t x = 0; x < 5; ++x) {
    // frugal: ISS-152  a non-ASCII separator byte is rejected: it would split a UTF-8 sequence, and every trusted slice
    // (append_bytes_trusted) relies on ASCII separators
    if (is_alnum(static_cast<unsigned char>(chars[x])) || static_cast<unsigned char>(chars[x]) >= 0x80 || chars[x] == '\r' || chars[x] == '\n') {
      return fail(Err::bad_separators, x ? 4 + x - 1 : 3);
    }
    for (std::size_t y = 0; y < x; ++y) {
      if (chars[x] == chars[y]) return fail(Err::bad_separators, x ? 4 + x - 1 : 3);
    }
  }

  m.body_ = body;
  m.seps_ = s;
  const char esc = s.esc;
  const char* const base = body.data();
  const std::size_t n = body.size();

  if constexpr (V::kW == 0) {  // reference implementation: one byte at a time, push_back per entry
    std::size_t p = 0;
    while (p < n) {  // p is the first byte of a segment (never CR/LF)
      m.seg_begin_.push_back(static_cast<std::uint32_t>(p));
      m.first_.push_back(static_cast<std::uint32_t>(m.field_begin_.size()));
      std::size_t q = p;
      for (; q < n; ++q) {
        const char c = base[q];
        if (c == fs) m.field_begin_.push_back(static_cast<std::uint32_t>(q + 1));
        else if (c == '\r' || c == '\n') break;
      }
      m.seg_end_.push_back(static_cast<std::uint32_t>(q));
      std::size_t r = q;
      while (r < n && (base[r] == '\r' || base[r] == '\n')) ++r;
      m.seg_term_.push_back(static_cast<std::uint32_t>(r - q));
      p = r;
    }
    m.first_.push_back(static_cast<std::uint32_t>(m.field_begin_.size()));
    m.has_escape_ = !Esc || body.find(esc, ek) != std::string_view::npos;
    m.rep_all_ = !Esc;  // frugal: ISS-163
    m.rep_any_ = Esc && body.find(s.rep, ek) != std::string_view::npos;
    if (m.rep_any_) m.fill_rep(ek);
    if (m.seg_begin_.size() > kHeadMin) m.fill_heads();  // frugal: ISS-436
    return {};
  } else {
    constexpr std::size_t kSegSlack = V::kW / 2 + 3;  // entries one block (or the tail) may add, plus fi[nseg]
    // seg_term_ is filled after the scan (st[j] = sb[j + 1] - se[j]): fewer pointers live in the block loop (ISS-382)
    std::uint32_t *sb = nullptr, *se = nullptr, *fi = nullptr, *fb = nullptr, *f = nullptr;
    std::size_t scap = 0, fcap = 0;
    std::size_t k = 0;  // current segment; segment ends written = k + carry at a block start
    // The arrays' storage after a reserve.
    struct Bufs {
      std::uint32_t *sb, *se, *fi, *fb;
      std::size_t scap, fcap;
    };
    // Makes room for `fneed` tokens (keeping `nf`) and `sneed` segment entries (keeping `keep`). Out of line (ISS-382):
    // inlined, its allocation path made GCC keep the block loop's scalars and accumulators on the stack. Not `cold`:
    // the unconditional first call would make GCC move the whole scan into .text.unlikely.
    const auto reserve_all = [](Message& mm, std::size_t fneed, std::size_t nf, std::size_t sneed,
                                std::size_t keep) __attribute__((noinline)) {
      mm.field_begin_.reserve(fneed, nf);
      // frugal: ISS-448  the four index arrays can have different capacities (geometric growth from other parses, push_back in
      // the scalar path): reserve them all to the largest, and report the smallest as the scan's capacity
      std::size_t scap_all = std::min({mm.seg_begin_.capacity(), mm.seg_end_.capacity(), mm.seg_term_.capacity(), mm.first_.capacity()});
      if (scap_all < sneed) {  // common case (all four already fit) skips the reserves
        const std::size_t target = std::max({sneed, mm.seg_begin_.capacity(), mm.seg_end_.capacity(), mm.seg_term_.capacity(), mm.first_.capacity()});
        mm.seg_begin_.reserve(target, keep);
        mm.seg_end_.reserve(target, keep);
        mm.seg_term_.reserve(target, keep);
        mm.first_.reserve(target, keep);
        scap_all = target;  // reserve gives at least target to each; all four now >= target, scan stays within target
      }
      return Bufs{mm.seg_begin_.data(), mm.seg_end_.data(), mm.first_.data(),
                  mm.field_begin_.data(), scap_all, mm.field_begin_.capacity()};
    };
    // Makes room for `fneed` tokens and `sneed` segment entries, keeping what is written so far.
    const auto grow = [&](std::size_t fneed, std::size_t sneed) {
      const std::size_t nf_now = static_cast<std::size_t>(f - fb);
      const Bufs r = reserve_all(m, fneed, nf_now, sneed, f ? k + 2 : 0);
      sb = r.sb;
      se = r.se;
      fi = r.fi;
      fb = r.fb;
      f = fb + nf_now;
      fcap = r.fcap;
      scap = r.scap;
    };
    grow(n / 16 + 2 * V::kW, n / 32 + 2 * kSegSlack);
    sb[0] = 0;
    fi[0] = 0;
    std::size_t i = 0;
    std::uint32_t carry = 0;  // previous byte was CR/LF
    const auto vesc = V::broadcast(esc);
    auto vacc = V::acc_zero();
    std::uint32_t esc_first = 0;  // escape bits of the first block outside the encoding field (ek <= 9 < kW)
    const auto vrep = V::broadcast(s.rep);  // frugal: ISS-163  the repetition separator, collected the same way
    auto racc = V::acc_zero();
    std::uint32_t rep_first = 0;
    for (; i + V::kW <= n; i += V::kW) {
      if (static_cast<std::size_t>(f - fb) + V::kW > fcap || k + kSegSlack > scap) [[unlikely]] {
        grow(static_cast<std::size_t>(f - fb) + V::kW, k + kSegSlack);
      }
      std::uint32_t mf, mt;
      V::masks(base + i, fs, mf, mt);
      if constexpr (Esc) {
        if (i == 0) {
          esc_first = V::esc_mask(base, esc) & ~((1u << ek) - 1u);
          rep_first = V::esc_mask(base, s.rep) & ~((1u << ek) - 1u);
        } else {
          vacc = V::acc_step(base + i, vesc, vacc);
          racc = V::acc_step(base + i, vrep, racc);
        }
      }
      const std::uint32_t prev = (mt << 1) | carry;
      std::uint32_t ends = mt & ~prev & V::kMask, begs = ~mt & prev & V::kMask;
      const std::size_t before = static_cast<std::size_t>(f - fb);
      std::size_t ke = k + carry;
      while (ends) {
        se[ke++] = static_cast<std::uint32_t>(i + static_cast<std::size_t>(std::countr_zero(ends)));
        ends &= ends - 1;
      }
      while (begs) {
        const unsigned bit = static_cast<unsigned>(std::countr_zero(begs));
        begs &= begs - 1;
        const std::uint32_t pos = static_cast<std::uint32_t>(i + bit);
        ++k;
        sb[k] = pos;
        fi[k] = static_cast<std::uint32_t>(before + static_cast<std::size_t>(std::popcount(mf & ((1u << bit) - 1u))));
      }
      while (mf) {
        *f++ = static_cast<std::uint32_t>(i + static_cast<std::size_t>(std::countr_zero(mf)) + 1);
        mf &= mf - 1;
      }
      carry = (mt >> (V::kW - 1)) & 1u;
    }
    if (static_cast<std::size_t>(f - fb) + V::kW > fcap || k + kSegSlack > scap) [[unlikely]] {
      grow(static_cast<std::size_t>(f - fb) + V::kW, k + kSegSlack);
    }
    bool pt = carry != 0;
    std::size_t ke = k + carry;  // ends written
    for (std::size_t q = i; q < n; ++q) {
      const char c = base[q];
      const bool t = c == '\r' || c == '\n';
      if (t && !pt) {
        se[ke++] = static_cast<std::uint32_t>(q);
      } else if (!t && pt) {
        ++k;
        sb[k] = static_cast<std::uint32_t>(q);
        fi[k] = static_cast<std::uint32_t>(f - fb);
      }
      if (c == fs) *f++ = static_cast<std::uint32_t>(q + 1);
      if (Esc && c == esc && q >= ek) esc_first = 1;
      if (Esc && c == s.rep && q >= ek) rep_first = 1;
      pt = t;
    }
    std::uint32_t* const st = m.seg_term_.data();
    for (std::size_t j = 0; j < k; ++j) st[j] = sb[j + 1] - se[j];
    if (pt) {
      st[k] = static_cast<std::uint32_t>(n) - se[k];
    } else {
      se[ke++] = static_cast<std::uint32_t>(n);
      st[k] = 0;
    }
    const std::size_t nseg = k + 1, nf = static_cast<std::size_t>(f - fb);
    fi[nseg] = static_cast<std::uint32_t>(nf);
    m.seg_begin_.set_size(nseg);
    m.seg_end_.set_size(nseg);
    m.seg_term_.set_size(nseg);
    m.first_.set_size(nseg + 1);
    m.field_begin_.set_size(nf);
    m.has_escape_ = !Esc || esc_first != 0 || V::acc_any(vacc);
    m.rep_all_ = !Esc;  // frugal: ISS-163
    m.rep_any_ = Esc && (rep_first != 0 || V::acc_any(racc));
    if (m.rep_any_) m.fill_rep(ek);
    if (nseg > kHeadMin) [[unlikely]] m.fill_heads();  // frugal: ISS-436
    return {};
  }
}

namespace detail {
Status parse_as(Scan kind, std::string_view in, Message& m, ParseOptions opts) {
  const bool esc = opts.escape_flag;
  switch (kind) {
#ifdef HL7CORE_HAVE_AVX2
    case Scan::avx2: return esc ? Message::parse_impl<Avx2Scan, true>(in, m) : Message::parse_impl<Avx2Scan, false>(in, m);
#endif
#ifdef HL7CORE_HAVE_SSE2
    case Scan::sse2: return esc ? Message::parse_impl<Sse2Scan, true>(in, m) : Message::parse_impl<Sse2Scan, false>(in, m);
#endif
    default: return esc ? Message::parse_impl<ScalarScan, true>(in, m) : Message::parse_impl<ScalarScan, false>(in, m);
  }
}
Status parse_as(Scan kind, std::string_view in, Message& m) { return parse_as(kind, in, m, ParseOptions{}); }
}  // namespace detail

// frugal: DES-017
Status parse(std::string_view in, Message& m, ParseOptions opts) {
#if defined(HL7CORE_HAVE_AVX2)
  return detail::parse_as(detail::Scan::avx2, in, m, opts);
#elif defined(HL7CORE_HAVE_SSE2)
  return detail::parse_as(detail::Scan::sse2, in, m, opts);
#else
  return detail::parse_as(detail::Scan::scalar, in, m, opts);
#endif
}
Status parse(std::string_view in, Message& m) { return parse(in, m, ParseOptions{}); }

}  // namespace hl7core
