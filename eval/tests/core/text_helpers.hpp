// Test and bench helpers for behaviour that left the product API (R13): unescape() and Message::emit().
#pragma once

#include <cstring>
#include <string>
#include <string_view>

#include "hl7core/parse/parsers/message.hpp"
#include "hl7core/parse/parsers/text.hpp"

namespace testutil {

inline int hex_val(char c) {
  if (c >= '0' && c <= '9') return c - '0';
  if (c >= 'a' && c <= 'f') return c - 'a' + 10;
  if (c >= 'A' && c <= 'F') return c - 'A' + 10;
  return -1;
}

// Decodes HL7 escapes (\F\ \S\ \T\ \R\ \E\ \.br\ \Xhh..\). Returns false and leaves `out` untouched when the field
// has no escape character; otherwise replaces `out` with the decoded text and returns true. Unknown, invalid-hex and
// unterminated sequences are kept literally.
inline bool unescape(std::string_view s, const hl7core::Separators& seps, std::string& out) {
  if (s.empty() || !std::memchr(s.data(), seps.esc, s.size())) return false;
  out.clear();
  const char esc = seps.esc;
  std::size_t i = 0;
  const std::size_t n = s.size();
  while (i < n) {
    if (s[i] != esc) {
      const void* q = std::memchr(s.data() + i, esc, n - i);
      const std::size_t j = q ? static_cast<std::size_t>(static_cast<const char*>(q) - s.data()) : n;
      out.append(s.data() + i, j - i);
      i = j;
      continue;
    }
    const void* q = i + 1 < n ? std::memchr(s.data() + i + 1, esc, n - i - 1) : nullptr;
    if (!q) {  // unterminated: rest is literal
      out.append(s.data() + i, n - i);
      break;
    }
    const std::size_t j = static_cast<std::size_t>(static_cast<const char*>(q) - s.data());
    const std::string_view seq = s.substr(i + 1, j - i - 1);
    bool done = true;
    if (seq.size() == 1 && seq[0] == 'F') out.push_back(seps.field);
    else if (seq.size() == 1 && seq[0] == 'S') out.push_back(seps.comp);
    else if (seq.size() == 1 && seq[0] == 'T') out.push_back(seps.sub);
    else if (seq.size() == 1 && seq[0] == 'R') out.push_back(seps.rep);
    else if (seq.size() == 1 && seq[0] == 'E') out.push_back(esc);
    else if (seq == ".br") out.push_back('\r');
    else if (seq.size() >= 3 && seq[0] == 'X' && (seq.size() - 1) % 2 == 0) {
      done = true;
      for (std::size_t k = 1; k < seq.size(); ++k) {
        if (hex_val(seq[k]) < 0) { done = false; break; }
      }
      if (done) {
        for (std::size_t k = 1; k < seq.size(); k += 2) {
          out.push_back(static_cast<char>(hex_val(seq[k]) * 16 + hex_val(seq[k + 1])));
        }
      }
    } else done = false;
    if (!done) out.append(s.data() + i, j - i + 1);
    i = j + 1;
  }
  return true;
}

// Rebuilds the body from the index alone (names, field slices joined by the field separator, recorded terminator
// runs). Equal to m.body() unless the index is wrong. Appends to out.
inline void emit(const hl7core::Message& m, std::string& out) {
  using A = hl7core::detail::MessageAccess;
  const auto end = A::seg_end(m);
  const auto term = A::seg_term(m);
  const std::string_view body = m.body();
  out.reserve(out.size() + body.size());
  const auto first = A::first(m);
  const auto fb = A::field_begin(m);
  for (std::size_t i = 0; i < m.segment_count(); ++i) {
    out.append(m.segment_name(i));
    const std::size_t t = first[i + 1] - first[i];
    for (std::size_t j = 0; j < t; ++j) {
      const std::size_t g = first[i] + j;
      const std::size_t e = j + 1 < t ? fb[g + 1] - 1 : end[i];
      out.push_back(m.separators().field);
      out.append(body.substr(fb[g], e - fb[g]));
    }
    out.append(body.substr(end[i], term[i]));
  }
}

}  // namespace testutil
