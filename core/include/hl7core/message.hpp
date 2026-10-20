// HL7 v2 message index: a view over the caller's buffer plus flat uint32 offset arrays.
//
// parse() is a pure function: it fills a caller-owned Message and reuses its vector capacity, so a steady-state
// parse allocates nothing and per-thread use needs no locks. Only segments and fields are indexed; repetitions,
// components and escapes are handled on demand by text.hpp. Errors are values (Status: a code and a byte position),
// never input text. The Message holds views into the buffer passed to parse(): keep that buffer alive and unchanged
// while the Message is used.
#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <vector>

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

// frugal: DES-015
class Message {
 public:
  const Separators& separators() const { return seps_; }
  std::string_view body() const { return body_; }  // the buffer after BOM / MLLP framing removal

  std::size_t segment_count() const { return seg_begin_.size(); }
  std::string_view segment(std::size_t i) const;       // whole segment, terminator excluded
  std::string_view segment_name(std::size_t i) const;  // text before the first field separator
  // HL7 numbering: MSH-1 is the separator byte, MSH-2 the encoding characters (whole); for every other segment field
  // 1 is the first token after the name. Out-of-range i or n gives an empty view (n = 0 is always empty).
  std::size_t field_count(std::size_t i) const;
  std::string_view field(std::size_t i, std::size_t n) const;

  // Rebuilds the body from the index alone (names, field slices joined by the field separator, recorded terminator
  // runs). Equal to body() unless the index is wrong. Appends to out.
  void emit(std::string& out) const;

  void clear();

 private:
  friend Status parse(std::string_view, Message&);
  std::size_t tokens(std::size_t i) const { return first_[i + 1] - first_[i]; }
  bool is_msh(std::size_t i) const;
  std::string_view token(std::size_t i, std::size_t j) const;

  std::string_view body_;
  Separators seps_;
  std::vector<std::uint32_t> seg_begin_, seg_end_, seg_term_;  // start, end (terminator excluded), terminator run length
  std::vector<std::uint32_t> first_;                           // segment_count()+1 prefix into field_begin_
  std::vector<std::uint32_t> field_begin_;                     // start offset of each token (after the separator)
};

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
