// Field slicer (D15, REQ-055): cuts one field's text into the slices a plan (plan_routing.hpp) asks for, using the message's own separators
// (separators.hpp), including the subcomponent separator. Needs no Message: the router maps (version, tag, field) -> plan and this
// slices a string_view; the plan executor (extract layer) calls the engines on the slices. Opt-in: parse() never calls it.
//
// Output: records (rep, entry, text) to a sink `bool(uint32_t rep, uint8_t entry, std::string_view text)` (false stops the slicing) or
// into a caller-sized buffer that reports overflow (R6). rep counts the `~` repetitions from 0 and plans apply to every repetition;
// entry is the index into the plan. Comp 0 (stream) entries yield the whole field once, as rep 0, and are not split: the engine
// handles every separator itself. Component c, sub 0 is the text of component c with its subcomponents; sub s is subcomponent s of
// component c (a component without subcomponent separators has subcomponent 1 = its text). Empty slices are not emitted. Within one
// repetition records come in the order their slice ends (a whole component after its last subcomponent).
//
// Methods: A one forward pass over delimiter bit masks (16 bytes per step under SSE2), early exit once the last wanted component
// is done (a scan for the next `~` only); B component-1 prefix fast path (plans whose slices are all component 1); scalar state machine
// (the reference oracle for the tests). All three give the same records, escape characters included.
#pragma once

#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string_view>
#include <type_traits>

#include "hl7core/parse/parsers/message.hpp"   // HL7CORE_HAVE_SSE2, SimdTier
#include "hl7core/parse/dispatch/plan_routing.hpp"
#include "hl7core/parse/parsers/separators.hpp"

#if defined(HL7CORE_HAVE_SSE2)
#include <emmintrin.h>
#endif

namespace hl7core {

struct SliceRec {
  std::uint32_t rep = 0;
  std::uint8_t entry = 0;
  std::string_view text;
};

namespace detail {

// delim_mask16's scalar tier.
inline unsigned delim_mask16_scalar(const char* d, std::size_t from, std::size_t n, char a, char b, char c) {
  unsigned mask = 0;
  const std::size_t k = n - from < 16 ? n - from : 16;
  for (std::size_t i = 0; i < k; ++i) mask |= static_cast<unsigned>(d[from + i] == a || d[from + i] == b || d[from + i] == c) << i;
  return mask;
}

// frugal: ISS-307
// frugal: DES-051
// The tiers of delim_mask16: scalar, sse2 (no avx2: the mask is 16 bytes).
inline constexpr TierSet kDelimTiers =
#if defined(HL7CORE_HAVE_SSE2)
    tier_bit(SimdTier::scalar) | tier_bit(SimdTier::sse2);
#else
    kScalarOnly;
#endif
inline constexpr SimdTier kDelimTier = pick(kMaxTier, kDelimTiers);

// Bit i set when d[from + i] is one of a, b, c, for the 16 bytes at `from` (bytes past `n` read as no match).
// T: the tier (default: the highest delim_mask16 has in this build).
template <SimdTier T = kDelimTier>
inline unsigned delim_mask16(const char* d, std::size_t from, std::size_t n, char a, char b, char c) {
  if constexpr (run_tier<T, kDelimTiers>() == SimdTier::sse2) {
#if defined(HL7CORE_HAVE_SSE2)
    __m128i v;
    if (from + 16 <= n) {
      v = _mm_loadu_si128(reinterpret_cast<const __m128i*>(d + from));
    } else {
      char tmp[16] = {};
      std::memcpy(tmp, d + from, n - from);
      v = _mm_loadu_si128(reinterpret_cast<const __m128i*>(tmp));
    }
    const __m128i m = _mm_or_si128(_mm_or_si128(_mm_cmpeq_epi8(v, _mm_set1_epi8(a)), _mm_cmpeq_epi8(v, _mm_set1_epi8(b))), _mm_cmpeq_epi8(v, _mm_set1_epi8(c)));
    unsigned mask = static_cast<unsigned>(_mm_movemask_epi8(m));
    if (from + 16 > n) mask &= (1u << (n - from)) - 1;
    return mask;
#endif
  }
  return delim_mask16_scalar(d, from, n, a, b, c);
}

// Position of the first `c` at or after `from`, or n.
inline std::size_t find_char(const char* d, std::size_t from, std::size_t n, char c) {
  for (std::size_t p = from; p < n; p += 16)
    if (const unsigned mask = delim_mask16(d, p, n, c, c, c)) return p + static_cast<unsigned>(std::countr_zero(mask));
  return n;
}

// The slicing state shared by the scalar machine and method A: counters and the entry tests.
template <class Sink>
struct SliceMachine {
  const char* d;
  const ParsePlanRef& plan;
  Sink& sink;
  std::uint32_t rep = 0, comp = 1, sub = 1;
  std::size_t pstart = 0, cstart = 0;   // start of the current piece (between any two delimiters) and of the current component
  bool live = true;
  std::uint64_t want[4] = {0, 0, 0, 0};   // bit c: some entry wants component c (a delimiter inside any other component only moves the counters)

  SliceMachine(const char* data, const ParsePlanRef& p, Sink& s) : d(data), plan(p), sink(s) {
    for (unsigned i = 0; i < p.n; ++i) want[p.e[i].comp >> 6] |= std::uint64_t{1} << (p.e[i].comp & 63);
  }
  bool wanted() const { return comp < 256 && (want[comp >> 6] >> (comp & 63) & 1); }

  void emit(unsigned i, std::size_t b, std::size_t e) {
    if (e > b && live) live = sink(rep, static_cast<std::uint8_t>(i), std::string_view(d + b, e - b));
  }
  void close_piece(std::size_t p) {
    if (!wanted()) return;
    for (unsigned i = 0; i < plan.n; ++i)
      if (plan.e[i].comp == comp && plan.e[i].sub != 0 && plan.e[i].sub == sub) emit(i, pstart, p);
  }
  void close_comp(std::size_t p) {
    if (!wanted()) return;
    for (unsigned i = 0; i < plan.n; ++i)
      if (plan.e[i].comp == comp && plan.e[i].sub == 0) emit(i, cstart, p);
  }
  void delim(std::size_t p, char c, const Separators& s) {
    close_piece(p);
    if (c == s.sub) {
      ++sub;
      pstart = p + 1;
      return;
    }
    close_comp(p);
    if (c == s.comp) {
      ++comp;
    } else {   // s.rep
      ++rep;
      comp = 1;
    }
    sub = 1;
    pstart = cstart = p + 1;
  }
  void finish(std::size_t n) {
    close_piece(n);
    close_comp(n);
  }
};

// Comp 0 entries: the whole field, once. Returns the largest component any other entry wants (0: none) and whether all of them are
// component 1 as a whole.
template <class Sink>
inline unsigned slice_stream_entries(std::string_view f, const ParsePlanRef& plan, Sink& sink, bool& all_c1, bool& live) {
  unsigned maxc = 0;
  all_c1 = true;
  for (unsigned i = 0; i < plan.n; ++i) {
    const ParsePlanEntry& e = plan.e[i];
    if (e.comp == 0) {
      if (live && !f.empty()) live = sink(0u, static_cast<std::uint8_t>(i), f);
      continue;
    }
    if (e.comp > maxc) maxc = e.comp;
    all_c1 = all_c1 && e.comp == 1 && e.sub == 0;
  }
  return maxc;
}

// The reference: one character at a time.
// frugal: DES-044
// frugal: REQ-055
template <class Sink>
void slice_scalar(std::string_view f, ParsePlanRef plan, const Separators& s, Sink&& sink) {
  bool all_c1, live = true;
  if (slice_stream_entries(f, plan, sink, all_c1, live) == 0 || !live) return;
  SliceMachine<std::remove_reference_t<Sink>> m{f.data(), plan, sink};
  for (std::size_t i = 0; i < f.size() && m.live; ++i) {
    const char c = f[i];
    if (c == s.sub || c == s.comp || c == s.rep) m.delim(i, c, s);
  }
  if (m.live) m.finish(f.size());
}

// Method A: delimiter masks, early exit.
// frugal: DES-044
// frugal: REQ-055
template <class Sink>
__attribute__((noinline)) void slice_a_body(std::string_view f, ParsePlanRef plan, const Separators& s, Sink&& sink, unsigned maxc) {
  SliceMachine<std::remove_reference_t<Sink>> m{f.data(), plan, sink};
  const char* const d = f.data();
  const std::size_t n = f.size();
  std::size_t i = 0;
  while (i < n && m.live) {
    if (m.comp > maxc) {   // nothing more wanted in this repetition: jump to the next `~`, or stop
      const std::size_t p = find_char(d, i, n, s.rep);
      if (p >= n) return;
      ++m.rep;
      m.comp = m.sub = 1;
      m.pstart = m.cstart = p + 1;
      i = p + 1;
      continue;
    }
    unsigned mask = delim_mask16(d, i, n, s.comp, s.rep, s.sub);
    while (mask && m.live) {
      const std::size_t p = i + static_cast<unsigned>(std::countr_zero(mask));
      mask &= mask - 1;
      if (m.comp > maxc && d[p] != s.rep) continue;
      m.delim(p, d[p], s);
    }
    i += 16;
  }
  if (m.live && m.comp <= maxc) m.finish(n);
}

template <class Sink>
void slice_a(std::string_view f, ParsePlanRef plan, const Separators& s, Sink&& sink) {
  bool all_c1, live = true;
  const unsigned maxc = slice_stream_entries(f, plan, sink, all_c1, live);
  if (maxc == 0 || !live) return;
  slice_a_body(f, plan, s, sink, maxc);
}

// Method B: every slice is component 1 (sub 0), the text up to the first `^` or `~` of each repetition.
// frugal: DES-044
// frugal: REQ-055
template <class Sink>
__attribute__((noinline)) void slice_b_body(std::string_view f, ParsePlanRef plan, Sink&& sink, const Separators& s) {
  const char* const d = f.data();
  const std::size_t n = f.size();
  std::uint32_t rep = 0;
  std::size_t start = 0;
  bool want = true;   // inside component 1 of the repetition; false once its `^` was seen: only a `~` matters
  const auto out = [&](std::size_t e) {
    if (e > start)
      for (unsigned k = 0; k < plan.n; ++k)
        if (!sink(rep, static_cast<std::uint8_t>(k), std::string_view(d + start, e - start))) return false;
    return true;
  };
  for (std::size_t i = 0; i < n; i += 16) {
    unsigned mask = delim_mask16(d, i, n, s.comp, s.rep, s.rep);
    while (mask) {
      const std::size_t p = i + static_cast<unsigned>(std::countr_zero(mask));
      mask &= mask - 1;
      if (d[p] == s.comp) {
        if (!want) continue;
        if (!out(p)) return;
        want = false;
      } else {
        if (want && !out(p)) return;
        ++rep;
        want = true;
        start = p + 1;
      }
    }
  }
  if (want) out(n);
}

template <class Sink>
void slice_b(std::string_view f, ParsePlanRef plan, const Separators& s, Sink&& sink) {
  bool all_c1, live = true;
  slice_stream_entries(f, plan, sink, all_c1, live);
  if (!all_c1 || !live) return;
  slice_b_body(f, plan, sink, s);
}

}  // namespace detail

// Slices `field` by `plan` into `sink`. `has_escape` (Message::has_escape()) is unused: the methods cut at the separators only, and an
// escape sequence never hides one, so every message takes the same dispatch (frugal: ISS-412). The separators must be distinct (parse()
// guarantees it).
// frugal: DES-041
template <class Sink>
void slice_field(std::string_view field, ParsePlanRef plan, const Separators& seps, bool /*has_escape*/, Sink&& sink) {
  if (field.empty()) return;   // an empty field yields no record, as in the scalar machine
  if (plan.shape == kShapeC1) return detail::slice_b_body(field, plan, sink, seps);   // classified at plan build: no entry pass
  if (plan.shape == kShapeA) return detail::slice_a_body(field, plan, seps, sink, plan.maxc);
  if (plan.shape == kShapeStream) {
    if (!field.empty())
      for (unsigned i = 0; i < plan.n; ++i)
        if (!sink(0u, static_cast<std::uint8_t>(i), field)) return;
    return;
  }
  // One pass over the entries: stream the whole-field ones, find the highest component and whether the plan is only component 1.
  bool all_c1 = true, live = true;
  unsigned maxc = 0;
  for (unsigned i = 0; i < plan.n; ++i) {
    const ParsePlanEntry& e = plan.e[i];
    if (e.comp == 0) {
      all_c1 = false;
      if (live) live = sink(0u, static_cast<std::uint8_t>(i), field);
      continue;
    }
    if (e.comp > maxc) maxc = e.comp;
    all_c1 = all_c1 && e.comp == 1 && e.sub == 0;
  }
  if (maxc == 0 || !live) return;
  if (all_c1) return detail::slice_b_body(field, plan, sink, seps);
  detail::slice_a_body(field, plan, seps, sink, maxc);
}

// Into a caller-sized buffer: returns the records written; `*overflow` (if given) is set when more were produced than `cap` holds
// (the slicing stops there).
// frugal: DES-041
inline std::size_t slice_into(std::string_view field, ParsePlanRef plan, const Separators& seps, bool has_escape, SliceRec* out, std::size_t cap,
                              bool* overflow = nullptr) {
  std::size_t n = 0;
  bool over = false;
  slice_field(field, plan, seps, has_escape, [&](std::uint32_t rep, std::uint8_t entry, std::string_view text) {
    if (n == cap) {
      over = true;
      return false;
    }
    out[n++] = SliceRec{rep, entry, text};
    return true;
  });
  if (overflow) *overflow = over;
  return n;
}

}  // namespace hl7core
