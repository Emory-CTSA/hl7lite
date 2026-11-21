// HL7 v2 message index: a view over the caller's buffer plus flat uint32 offset arrays.
//
// parse() is a pure function: it fills a caller-owned Message and reuses its vector capacity, so a steady-state
// parse allocates nothing and per-thread use needs no locks. Only segments and fields are indexed; repetitions,
// components and escapes are handled on demand by text.hpp. Errors are values (Status: a code and a byte position),
// never input text. The Message holds views into the buffer passed to parse(): keep that buffer alive and unchanged
// while the Message is used.
#pragma once

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <span>

#include "hl7core/parse/report.hpp"
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "hl7core/parse/parsers/kernels/simd.hpp"  // HL7CORE_HAVE_SSE2 / HL7CORE_HAVE_AVX2, SimdTier (delimiter-scan paths)
#include "hl7core/parse/parsers/separators.hpp"

namespace hl7core {

enum class Err : std::uint8_t { ok, empty, not_msh, msh_too_short, bad_separators, too_large };

struct Status {
  Err code = Err::ok;
  std::uint32_t pos = 0;  // byte offset into the buffer given to parse() (0 when ok)
  bool ok() const { return code == Err::ok; }
};

// Fixed ASCII name of a code (static storage, never input bytes).
// frugal: REQ-036
const char* status_name(Err e);
inline const char* status_name(Status s) { return status_name(s.code); }

class Message;
// Parse options. escape_flag = false skips the escape scan (about 8% of the parse time on long, mostly numeric messages such as waveforms);
// Message::has_escape() then reports true, so a handler that guards its unescaping with it still unescapes. It skips the repetition scan
// too: Message::has_rep() then reports true for every segment (frugal: ISS-163).
struct ParseOptions {
  bool escape_flag = true;
};

namespace detail {
// Index array with uninitialised storage: capacity is grown geometrically and kept across clear(), so a parse writes
// its offsets without first zero-filling them (DES-019). Copyable (deep copy of the used prefix).
// frugal: DES-019
class IndexBuf {
 public:
  IndexBuf() = default;
  IndexBuf(const IndexBuf& o) { assign(o); }
  IndexBuf& operator=(const IndexBuf& o) {
    if (this != &o) assign(o);
    return *this;
  }
  IndexBuf(IndexBuf&& o) noexcept : p_(std::move(o.p_)), size_(o.size_), cap_(o.cap_) { o.size_ = o.cap_ = 0; }
  IndexBuf& operator=(IndexBuf&& o) noexcept {
    p_ = std::move(o.p_);
    size_ = o.size_;
    cap_ = o.cap_;
    o.size_ = o.cap_ = 0;
    return *this;
  }
  std::uint32_t* data() { return p_.get(); }
  const std::uint32_t* data() const { return p_.get(); }
  std::size_t size() const { return size_; }
  std::size_t capacity() const { return cap_; }
  std::uint32_t operator[](std::size_t i) const { return p_[i]; }
  void clear() { size_ = 0; }
  void set_size(std::size_t n) { size_ = n; }  // n <= capacity(); elements [size, n) must have been written
  // Capacity >= n, keeping the first `keep` elements (default-initialised, never zeroed, new storage).
  void reserve(std::size_t n, std::size_t keep) {
    if (n <= cap_) return;
    std::size_t c = cap_ + cap_ / 2;
    if (c < n) c = n;
    std::unique_ptr<std::uint32_t[]> q(new std::uint32_t[c]);
    if (keep) std::memcpy(q.get(), p_.get(), keep * sizeof(std::uint32_t));
    p_ = std::move(q);
    cap_ = c;
  }
  void push_back(std::uint32_t v) {
    if (size_ == cap_) reserve(size_ + 1, size_);
    p_[size_++] = v;
  }
  operator std::span<const std::uint32_t>() const { return {p_.get(), size_}; }

 private:
  void assign(const IndexBuf& o) {
    size_ = 0;
    reserve(o.size_, 0);
    if (o.size_) std::memcpy(p_.get(), o.p_.get(), o.size_ * sizeof(std::uint32_t));
    size_ = o.size_;
  }
  std::unique_ptr<std::uint32_t[]> p_;
  std::size_t size_ = 0, cap_ = 0;
};

using Scan = SimdTier;  // the delimiter-scan tier (owner 2026-11-16 Q1)
Status parse_as(Scan, std::string_view, Message&);
Status parse_as(Scan, std::string_view, Message&, ParseOptions);
// True when this build contains the given scan path (scalar always).
constexpr bool scan_available(Scan k) {
  switch (k) {
    case Scan::scalar: return true;
#ifdef HL7CORE_HAVE_SSE2
    case Scan::sse2: return true;
#endif
#ifdef HL7CORE_HAVE_AVX2
    case Scan::avx2: return true;
#endif
    default: return false;
  }
}
struct MessageAccess;
}  // namespace detail

// frugal: DES-015
class Message {
 public:
  const Separators& separators() const { return seps_; }
  std::string_view body() const { return body_; }  // the buffer after BOM / MLLP framing removal

  std::size_t segment_count() const { return seg_begin_.size(); }
  // whole segment, terminator excluded
  std::string_view segment(std::size_t i) const {
    if (i >= seg_begin_.size()) return {};
    return body_.substr(seg_begin_[i], seg_end_[i] - seg_begin_[i]);
  }
  // text before the first field separator
  std::string_view segment_name(std::size_t i) const {
    if (i >= seg_begin_.size()) return {};
    return body_.substr(seg_begin_[i], name_len(i));
  }
  // First four bytes of the segment name packed little-endian (zero padded), computed on demand with one masked load;
  // 0 when i is out of range. Compare against segment_tag("OBX"); is_segment() also checks the name length, so it is
  // exact. Call tag() once per segment when testing several names.
  // frugal: DES-019
  std::uint32_t tag(std::size_t i) const { return i < seg_begin_.size() ? tag_of(i, name_len(i)) : 0; }
  // frugal: DES-019
  bool is_segment(std::size_t i, std::uint32_t t) const {
    if (i >= seg_begin_.size()) return false;
    const std::uint32_t nl = name_len(i);
    return nl == tag_len(t) && tag_of(i, nl) == t;
  }
  // The tag of segment i when is_segment(i, tag) can hold (name of at most four bytes, no NUL byte cut off by tag_len),
  // else 0: for any t != 0, exact_tag(i) == t exactly when is_segment(i, t). One call per segment instead of one
  // is_segment() per candidate name.
  // frugal: ISS-163
  std::uint32_t exact_tag(std::size_t i) const {
    if (i >= seg_begin_.size()) return 0;
    const std::uint32_t nl = name_len(i);
    if (nl > 4) return 0;
    const std::uint32_t t = tag_of(i, nl);
    return tag_len(t) == nl ? t : 0;
  }
  // Index of the first segment at or after `from` whose exact_tag() equals `tag` (segment_tag("PV1")), or SIZE_MAX if
  // none; tag 0 never matches. A linear scan over the segments' first four bytes: from one compact array kept by the parse for a
  // message over one cache line of them (an absent name then reads 4 bytes per segment, not the body), else from the body; is_segment()
  // confirms.
  // frugal: ISS-382
  std::size_t find_segment(std::uint32_t tag, std::size_t from = 0) const {
    if (tag == 0) return SIZE_MAX;
    const std::uint32_t nl = tag_len(tag);
    const std::uint32_t mask = nl >= 4 ? ~0u : (1u << (8 * nl)) - 1u;
    // frugal: ISS-436  the compact head array filters 16 segments per step (GCC/Clang vector extension: AVX2 or SSE2 compares,
    // whichever -march gives), is_segment() confirms a candidate
    const std::size_t n = seg_begin_.size();
    std::size_t i = from;
    if (i >= n) return SIZE_MAX;
    if (seg_head_.size() != n) {  // a small message: no head array, the first four body bytes filter
      const std::uint32_t* const sb = seg_begin_.data();
      const char* const b = body_.data();
      const std::size_t bn = body_.size();
      for (; i < n; ++i) {
        const std::size_t p = sb[i];
        if (p + 4 <= bn) {
          std::uint32_t w;
          std::memcpy(&w, b + p, 4);
          if ((w & mask) != tag) continue;
        }
        if (is_segment(i, tag)) return i;
      }
      return SIZE_MAX;
    }
    const std::uint32_t* const h = seg_head_.data();
    typedef std::uint32_t V8 __attribute__((vector_size(32)));
    const V8 vm = {mask, mask, mask, mask, mask, mask, mask, mask}, vt = {tag, tag, tag, tag, tag, tag, tag, tag};
    for (; n - i >= 16; i += 16) {
      V8 a, b;
      std::memcpy(&a, h + i, sizeof a);
      std::memcpy(&b, h + i + 8, sizeof b);
      const auto e = ((a & vm) == vt) | ((b & vm) == vt);
      std::uint64_t q[4];
      static_assert(sizeof e == sizeof q);
      std::memcpy(q, &e, sizeof q);
      if (((q[0] | q[1]) | (q[2] | q[3])) == 0) continue;
      for (std::size_t c = i; c < i + 16; ++c) {
        if ((h[c] & mask) == tag && is_segment(c, tag)) return c;
      }
    }
    for (; i < n; ++i) {
      if ((h[i] & mask) == tag && is_segment(i, tag)) return i;
    }
    return SIZE_MAX;
  }
  // The repetition separator may occur in segment i outside the encoding-characters field (MSH-2 of segment 0): exact after
  // a parse with ParseOptions::escape_flag (an accumulator in the same scan, then a per-segment search only in a message
  // that has one); true for every segment after escape_flag = false; false for an out-of-range i. A field of a segment
  // without it has a single repetition.
  // frugal: ISS-163
  bool has_rep(std::size_t i) const { return i < seg_begin_.size() && (rep_all_ || (rep_any_ && seg_rep_[i] != 0)); }
  // HL7 numbering: MSH-1 is the separator byte, MSH-2 the encoding characters (whole); for every other segment field
  // 1 is the first token after the name. Out-of-range i or n gives an empty view (n = 0 is always empty).
  std::size_t field_count(std::size_t i) const {
    if (i >= seg_begin_.size()) return 0;
    const std::size_t t = tokens(i);
    return t && is_msh(i) ? t + 1 : t;
  }
  std::string_view field(std::size_t i, std::size_t n) const {
    if (i >= seg_begin_.size() || n == 0) return {};
    const std::size_t t = tokens(i);
    if (is_msh(i)) {
      if (t == 0) return {};
      if (n == 1) return body_.substr(seg_begin_[i] + 3, 1);
      return n - 2 < t ? token(i, n - 2) : std::string_view{};
    }
    return n - 1 < t ? token(i, n - 1) : std::string_view{};
  }

  // One segment's field lookup with its per-segment facts computed once: field(n) == Message::field(i, n) for every n
  // (empty cursor for an out-of-range i). A Message must outlive and not be re-parsed under its cursors.
  // frugal: ISS-234
  struct FieldCursor {
    const std::uint32_t* fb = nullptr;  // start offset of each token of the segment
    const char* base = nullptr;         // body base
    std::uint32_t seg_end = 0;          // end of the segment (terminator excluded)
    std::uint32_t t = 0;                // token count
    bool msh = false;                   // MSH numbering (token 0 is MSH-2)
    std::string_view msh1{};            // the separator byte (MSH-1)
    std::string_view field(std::size_t n) const {
      if (n == 0 || t == 0) return {};
      if (msh) {
        if (n == 1) return msh1;
        --n;
      }
      const std::size_t j = n - 1;
      if (j >= t) return {};
      const std::uint32_t b = fb[j];
      const std::uint32_t e = j + 1 < t ? fb[j + 1] - 1 : seg_end;
      return std::string_view(base + b, e - b);
    }
  };
  FieldCursor fields(std::size_t i) const {
    FieldCursor c;
    if (i >= seg_begin_.size()) return c;
    c.t = static_cast<std::uint32_t>(tokens(i));
    c.fb = field_begin_.data() + first_[i];
    c.base = body_.data();
    c.seg_end = seg_end_[i];
    c.msh = is_msh(i);
    if (c.msh && c.t) c.msh1 = body_.substr(seg_begin_[i] + 3, 1);
    return c;
  }

  // Calls f(n, view) for fields n = 1..field_count(i) in order, with the numbering of field(); one running offset instead
  // of a lookup per field. Nothing is called for an out-of-range i or a segment without a field separator.
  // frugal: DES-018
  template <class F>
  void for_each_field(std::size_t i, F&& f) const {
    if (i >= seg_begin_.size()) return;
    const std::size_t t = tokens(i);
    if (t == 0) return;
    std::size_t n = 1;
    if (is_msh(i)) {
      f(n++, body_.substr(seg_begin_[i] + 3, 1));  // MSH-1; token 0 is then MSH-2
    }
    const std::uint32_t* fb = field_begin_.data() + first_[i];
    const char* const base = body_.data();
    for (std::size_t j = 0; j < t; ++j) {
      const std::uint32_t b = fb[j];
      const std::uint32_t e = j + 1 < t ? fb[j + 1] - 1 : seg_end_[i];
      f(n++, std::string_view(base + b, e - b));
    }
  }

  // True when the escape character (separators().esc) occurs in the body outside the encoding-characters field (MSH-2, which holds it by
  // definition). Set by the parse scan, equal to a search of body() from the end of MSH-2. A handler can skip unescaping and its memchr for the
  // whole message when it is false. After a parse with ParseOptions::escape_flag = false it is always true ("may contain": nothing was scanned for).
  // frugal: REQ-046
  // frugal: DES-025
  bool has_escape() const { return has_escape_; }

  void clear();

  // frugal: ISS-397  clear() and free the index buffers (their capacity is otherwise kept for the next parse); index_bytes() is that capacity
  void release_index();
  std::size_t index_bytes() const {
    return (seg_begin_.capacity() + seg_end_.capacity() + seg_term_.capacity() + seg_head_.capacity() + first_.capacity() + field_begin_.capacity() +
            seg_rep_.capacity()) * sizeof(std::uint32_t);
  }

  // Incremented by every parse and clear(): lets a cache keyed on a Message detect a re-parse at the same address (Resolver::begin_message).
  // frugal: REQ-055
  std::uint64_t generation() const { return generation_; }

 private:
  friend Status parse(std::string_view, Message&);
  friend Status parse(std::string_view, Message&, ParseOptions);
  friend Status detail::parse_as(detail::Scan, std::string_view, Message&);
  friend Status detail::parse_as(detail::Scan, std::string_view, Message&, ParseOptions);
  friend struct detail::MessageAccess;
  template <class V, bool Esc> static Status parse_impl(std::string_view, Message&);
  std::size_t tokens(std::size_t i) const { return first_[i + 1] - first_[i]; }
  // The segment is named exactly "MSH" (any segment, not only the first): fixed at parse in the tag.
  bool is_msh(std::size_t i) const { return is_segment(i, kMshTag); }
  std::string_view token(std::size_t i, std::size_t j) const {
    const std::size_t g = first_[i] + j;
    const std::uint32_t b = field_begin_[g];
    const std::uint32_t e = j + 1 < tokens(i) ? field_begin_[g + 1] - 1 : seg_end_[i];
    return body_.substr(b, e - b);
  }
  std::uint32_t name_len(std::size_t i) const {  // bytes before the first field separator
    return (tokens(i) ? field_begin_[first_[i]] - 1 : seg_end_[i]) - seg_begin_[i];
  }
  static constexpr std::uint32_t tag_len(std::uint32_t t) { return t ? (32 - std::countl_zero(t) + 7) / 8 : 0; }
  static constexpr std::uint32_t kMshTag = 'M' | ('S' << 8) | ('H' << 16);
  // frugal: DES-019
  std::uint32_t tag_of(std::size_t i, std::uint32_t nl) const {
    static_assert(std::endian::native == std::endian::little, "tag packing assumes little endian");
    const std::uint32_t len = nl < 4 ? nl : 4;
    const std::size_t b = seg_begin_[i];
    if (b + 4 <= body_.size()) {
      std::uint32_t w;
      std::memcpy(&w, body_.data() + b, 4);
      return len >= 4 ? w : w & ((1u << (8 * len)) - 1u);
    }
    std::uint32_t t = 0;
    for (std::uint32_t j = 0; j < len; ++j) t |= static_cast<std::uint32_t>(static_cast<unsigned char>(body_[b + j])) << (8 * j);
    return t;
  }

  std::string_view body_;
  Separators seps_;
  detail::IndexBuf seg_begin_, seg_end_, seg_term_;  // start, end (terminator excluded), terminator run length
  detail::IndexBuf first_;                           // segment_count()+1 prefix into field_begin_
  detail::IndexBuf field_begin_;                     // start offset of each token (after the separator)
  std::uint64_t generation_ = 0;                     // parse/clear counter
  bool has_escape_ = false;                          // the escape character occurs outside MSH-2
  // frugal: ISS-163  the repetition separator occurs outside MSH-2 (rep_any_; seg_rep_ per segment, filled only then), or
  // was not scanned for (rep_all_)
  bool rep_any_ = false, rep_all_ = false;
  detail::IndexBuf seg_rep_;
  void fill_rep(std::size_t ek);
  // frugal: ISS-436  the first four bytes of each segment (zero past the body end), so find_segment filters without touching the body;
  // filled by fill_heads() only for a message over one cache line of heads, else empty
  detail::IndexBuf seg_head_;
  void fill_heads();
};

// Packs up to four ASCII characters the way Message::tag() does: segment_tag("OBX").
// The one tag packer (little-endian byte order); `s` holds at most four characters (the caller checks).
// frugal: DES-017
// frugal: ISS-417
constexpr std::uint32_t pack_segment_tag(std::string_view s) {
  std::uint32_t t = 0;
  for (std::size_t i = 0; i < s.size(); ++i) t |= static_cast<std::uint32_t>(static_cast<unsigned char>(s[i])) << (8 * i);
  return t;
}
template <std::size_t N>
constexpr std::uint32_t segment_tag(const char (&s)[N]) {
  static_assert(N <= 5, "a tag holds at most four characters");
  return pack_segment_tag(std::string_view(s, N - 1));
}

namespace detail {
// Read-only view of the raw index arrays, for tests that compare two scan paths.
struct MessageAccess {
  static std::span<const std::uint32_t> seg_begin(const Message& m) { return m.seg_begin_; }
  static std::span<const std::uint32_t> seg_end(const Message& m) { return m.seg_end_; }
  static std::span<const std::uint32_t> seg_term(const Message& m) { return m.seg_term_; }
  static std::span<const std::uint32_t> first(const Message& m) { return m.first_; }
  static std::span<const std::uint32_t> field_begin(const Message& m) { return m.field_begin_; }
};
}  // namespace detail

// Strips a leading UTF-8 BOM and MLLP framing, validates the MSH start and index the segments.
// On error `out` is cleared and the Status carries the code and byte position. Never throws.
// frugal: DES-015
// frugal: REQ-010
// frugal: REQ-013
// frugal: REQ-014
// frugal: REQ-036
Status parse(std::string_view buf, Message& out);
Status parse(std::string_view buf, Message& out, ParseOptions opts);

// A message that failed to parse; no input bytes are held.
// frugal: REQ-036
struct Quarantine {
  std::size_t index = 0;   // position in the batch
  std::size_t offset = 0;  // record start relative to the `base` buffer (npos when outside it)
  std::size_t length = 0;  // record length in bytes
  Status status;
};
inline constexpr std::size_t kNoOffset = static_cast<std::size_t>(-1);

// Outcome of one parse_batch. Parsing never stops for a value problem: a float32 token beyond the D2 range rules is stored as the nearest
// float, counted `too_wide`, and sets `error` (decision 2026-10-27, REQ-066); the caller decides what that means. parse() itself decodes no
// numbers, so the value counters are fed by the extract callback (on_ok with a third BatchReport& parameter calls add_values() with the
// ValueCount it got from the engine). Only integers and positions are held: no input text.
// frugal: REQ-066
struct BatchReport {
  std::size_t records = 0, parsed = 0, quarantined = 0;   // parsed = messages (NumberCounts::parsed = values: why `values` is a member)
  NumberCounts values;                              // summed over the values reported by the callbacks (frugal: ISS-222)
  std::size_t undecoded = 0;                       // plan entries / extra tokens the extract layer could not store (no column for the target, P6b)
  std::size_t escaped_names = 0;                    // segment names with invalid UTF-8 stored with `\xNN` escapes (extras child; per store call)
  std::size_t dict_full = 0;                       // dictionary fields refused because the text dictionary was full (65534 texts; frugal: ISS-099): stored whole in extras, or null without an extras column
  std::size_t bad_utf8 = 0;                        // frugal: ISS-271  string cells with invalid UTF-8 (untrusted text), stored as null / "" instead of failing the call
  FirstTooWide first_bad_utf8;                      // batch position of the first one + its field's byte offset
  bool error = false;                            // too_wide > 0
  FirstTooWide first_too_wide;                      // batch position of the first message with a too_wide value + its field's byte offset
  // frugal: ISS-234  dt values by TimeCounter index (TimeErr name of each bad token, gap_shifted / fold_second of a stored value); also
  // counted in `values` unless ParsePlanExtractor::set_time_apart(true). for_each_counter names them `time.*` (ISS-269), as the Session report.
  std::uint64_t time[kTimeCounterCount] = {};
  static constexpr std::size_t kNoIndex = FirstTooWide::kNoIndex;
  // frugal: REQ-053
  void add_values(std::size_t record_index, std::uint32_t field_pos, const NumberCounts& n) {
    values.add(n);
    if (!n.too_wide) return;
    error = true;
    first_too_wide.note(record_index, field_pos);
  }
  // Legacy shape (rounded, too_wide, bad); the engines' decode results convert via NumberCounts.
  void add_values(std::size_t record_index, std::uint32_t field_pos, std::size_t rounded_n, std::size_t too_wide_n, std::size_t bad_n) {
    NumberCounts n;
    n.rounded = rounded_n, n.too_wide = too_wide_n, n.bad = bad_n;
    add_values(record_index, field_pos, n);
  }
};

// The counters the extract layer owns, by name (frugal: ISS-222, ISS-224): undecoded, escaped_names, dict_full, then numbers.*,
// bad_utf8 and its first position, then time.* (nonzero only).
// fn(group, key, int64); group "" = no group. The extractor handle adds its own records/rows/typed/extras.
template <class F>
void for_each_counter(const BatchReport& r, F&& fn) {
  fn("", "undecoded", static_cast<std::int64_t>(r.undecoded));
  fn("", "escaped_names", static_cast<std::int64_t>(r.escaped_names));
  fn("", "dict_full", static_cast<std::int64_t>(r.dict_full));
  for_each_number_counter(r.values, r.first_too_wide, true, fn);   // frugal: ISS-211  numbers.empty: `""` and empty list tokens (Q9)
  fn("", "bad_utf8", static_cast<std::int64_t>(r.bad_utf8));   // frugal: ISS-271  appended last: earlier counter indexes unchanged
  fn("", "first_bad_utf8_index", r.first_bad_utf8.index_or_none());
  fn("", "first_bad_utf8_pos", r.first_bad_utf8.pos_or_none());
  // frugal: ISS-269  appended last: time.<name>, sparse and sorted as the Session report's time group (Q4)
  std::array<std::pair<std::string_view, std::int64_t>, kTimeCounterCount> t;
  std::size_t n = 0;
  for (int i = 0; i < kTimeCounterCount; ++i)
    if (r.time[i]) t[n++] = {time_counter_name(i), static_cast<std::int64_t>(r.time[i])};
  std::sort(t.begin(), t.begin() + static_cast<std::ptrdiff_t>(n));
  for (std::size_t i = 0; i < n; ++i) fn("time", t[i].first, t[i].second);
}

// Parses every record; on_ok(index, const Message&) per good one, on_error(const Quarantine&) per bad one. A bad
// record never stops the batch. `base` is only used to compute Quarantine::offset. on_ok may take a third
// BatchReport& parameter to report decoded-value counters (REQ-066); the report is returned. Public API (ISS-204, docs/HL7CORE_PY.md 4b): `m` is
// reused and valid only inside on_ok; callbacks run in record order on the calling thread; `base` may be empty (every offset is then kNoOffset).
// frugal: REQ-015
// frugal: REQ-066
template <class OnOk, class OnError>
BatchReport parse_batch(std::string_view base, std::span<const std::string_view> records, Message& m, OnOk&& on_ok,
                        OnError&& on_error, ParseOptions opts = {}) {
  BatchReport rep;
  rep.records = records.size();
  const auto b = reinterpret_cast<std::uintptr_t>(base.data());
  for (std::size_t i = 0; i < records.size(); ++i) {
    const Status s = parse(records[i], m, opts);
    if (s.ok()) {
      ++rep.parsed;
      if constexpr (std::is_invocable_v<OnOk&, std::size_t, const Message&, BatchReport&>)
        on_ok(i, static_cast<const Message&>(m), rep);
      else
        on_ok(i, static_cast<const Message&>(m));
      continue;
    }
    ++rep.quarantined;
    const auto r = reinterpret_cast<std::uintptr_t>(records[i].data());
    const bool inside = r >= b && r - b <= base.size();
    on_error(Quarantine{i, inside ? static_cast<std::size_t>(r - b) : kNoOffset, records[i].size(), s});
  }
  return rep;
}

}  // namespace hl7core
