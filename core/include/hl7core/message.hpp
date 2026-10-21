// HL7 v2 message index: a view over the caller's buffer plus flat uint32 offset arrays.
//
// parse() is a pure function: it fills a caller-owned Message and reuses its vector capacity, so a steady-state
// parse allocates nothing and per-thread use needs no locks. Only segments and fields are indexed; repetitions,
// components and escapes are handled on demand by text.hpp. Errors are values (Status: a code and a byte position),
// never input text. The Message holds views into the buffer passed to parse(): keep that buffer alive and unchanged
// while the Message is used.
#pragma once

#include <bit>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <vector>

// Delimiter-scan implementations. HL7CORE_FORCE_SCALAR (a compile definition) disables the vector paths; the scalar
// loop stays reachable as a reference through detail::parse_as either way.
#if !defined(HL7CORE_FORCE_SCALAR) && (defined(__SSE2__) || defined(_M_X64))
#define HL7CORE_HAVE_SSE2 1
#endif
#if !defined(HL7CORE_FORCE_SCALAR) && defined(__AVX2__)
#define HL7CORE_HAVE_AVX2 1
#endif

namespace hl7core {

struct Separators {
  char field = '|';
  char comp = '^';
  char rep = '~';
  char esc = '\\';
  char sub = '&';
};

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
namespace detail {
enum class Scan { scalar, sse2, avx2 };
Status parse_as(Scan, std::string_view, Message&);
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
  // First four bytes of the segment name packed little-endian (zero padded), computed once at parse; 0 when i is out of
  // range. Compare against segment_tag("OBX"); is_segment() also checks the name length, so it is exact.
  // frugal: DES-017
  std::uint32_t tag(std::size_t i) const { return i < tag_.size() ? tag_[i] : 0; }
  bool is_segment(std::size_t i, std::uint32_t t) const {
    return i < tag_.size() && tag_[i] == t && name_len(i) == tag_len(t);
  }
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

  // Rebuilds the body from the index alone (names, field slices joined by the field separator, recorded terminator
  // runs). Equal to body() unless the index is wrong. Appends to out.
  void emit(std::string& out) const;

  void clear();

 private:
  friend Status parse(std::string_view, Message&);
  friend Status detail::parse_as(detail::Scan, std::string_view, Message&);
  friend struct detail::MessageAccess;
  template <class V> static Status parse_impl(std::string_view, Message&);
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
  void build_tags();

  std::string_view body_;
  Separators seps_;
  std::vector<std::uint32_t> seg_begin_, seg_end_, seg_term_;  // start, end (terminator excluded), terminator run length
  std::vector<std::uint32_t> first_;                           // segment_count()+1 prefix into field_begin_
  std::vector<std::uint32_t> field_begin_;                     // start offset of each token (after the separator)
  std::vector<std::uint32_t> tag_;                             // per segment: first 4 name bytes, see tag()
};

// Packs up to four ASCII characters the way Message::tag() does: segment_tag("OBX").
// frugal: DES-017
template <std::size_t N>
constexpr std::uint32_t segment_tag(const char (&s)[N]) {
  static_assert(N <= 5, "a tag holds at most four characters");
  std::uint32_t t = 0;
  for (std::size_t i = 0; i + 1 < N; ++i) t |= static_cast<std::uint32_t>(static_cast<unsigned char>(s[i])) << (8 * i);
  return t;
}

namespace detail {
// Read-only view of the raw index arrays, for tests that compare two scan paths.
struct MessageAccess {
  static std::span<const std::uint32_t> seg_begin(const Message& m) { return m.seg_begin_; }
  static std::span<const std::uint32_t> seg_end(const Message& m) { return m.seg_end_; }
  static std::span<const std::uint32_t> seg_term(const Message& m) { return m.seg_term_; }
  static std::span<const std::uint32_t> first(const Message& m) { return m.first_; }
  static std::span<const std::uint32_t> field_begin(const Message& m) { return m.field_begin_; }
  static std::span<const std::uint32_t> tags(const Message& m) { return m.tag_; }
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

// A message that failed to parse; no input bytes are held.
// frugal: REQ-036
struct Quarantine {
  std::size_t index = 0;   // position in the batch
  std::size_t offset = 0;  // record start relative to the `base` buffer (npos when outside it)
  std::size_t length = 0;  // record length in bytes
  Status status;
};
inline constexpr std::size_t kNoOffset = static_cast<std::size_t>(-1);

// Parses every record; on_ok(index, const Message&) per good one, on_error(const Quarantine&) per bad one. A bad
// record never stops the batch. `base` is only used to compute Quarantine::offset.
// frugal: REQ-015
template <class OnOk, class OnError>
void parse_batch(std::string_view base, std::span<const std::string_view> records, Message& m, OnOk&& on_ok,
                 OnError&& on_error) {
  const auto b = reinterpret_cast<std::uintptr_t>(base.data());
  for (std::size_t i = 0; i < records.size(); ++i) {
    const Status s = parse(records[i], m);
    if (s.ok()) {
      on_ok(i, static_cast<const Message&>(m));
      continue;
    }
    const auto r = reinterpret_cast<std::uintptr_t>(records[i].data());
    const bool inside = r >= b && r - b <= base.size();
    on_error(Quarantine{i, inside ? static_cast<std::size_t>(r - b) : kNoOffset, records[i].size(), s});
  }
}

}  // namespace hl7core
