#include "hl7core/message.hpp"

#include <cstring>
#include <limits>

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
  body_ = {};
  seps_ = {};
  seg_begin_.clear();
  seg_end_.clear();
  seg_term_.clear();
  first_.clear();
  field_begin_.clear();
}

bool Message::is_msh(std::size_t i) const {
  return seg_end_[i] - seg_begin_[i] >= 3 && std::memcmp(body_.data() + seg_begin_[i], "MSH", 3) == 0 &&
         (tokens(i) == 0 ? seg_end_[i] - seg_begin_[i] == 3 : field_begin_[first_[i]] - seg_begin_[i] == 4);
}

std::string_view Message::segment(std::size_t i) const {
  if (i >= seg_begin_.size()) return {};
  return body_.substr(seg_begin_[i], seg_end_[i] - seg_begin_[i]);
}

std::string_view Message::segment_name(std::size_t i) const {
  if (i >= seg_begin_.size()) return {};
  const std::uint32_t e = tokens(i) ? field_begin_[first_[i]] - 1 : seg_end_[i];
  return body_.substr(seg_begin_[i], e - seg_begin_[i]);
}

std::string_view Message::token(std::size_t i, std::size_t j) const {
  const std::size_t g = first_[i] + j;
  const std::uint32_t b = field_begin_[g];
  const std::uint32_t e = j + 1 < tokens(i) ? field_begin_[g + 1] - 1 : seg_end_[i];
  return body_.substr(b, e - b);
}

std::size_t Message::field_count(std::size_t i) const {
  if (i >= seg_begin_.size()) return 0;
  const std::size_t t = tokens(i);
  return t && is_msh(i) ? t + 1 : t;
}

std::string_view Message::field(std::size_t i, std::size_t n) const {
  if (i >= seg_begin_.size() || n == 0) return {};
  const std::size_t t = tokens(i);
  if (is_msh(i)) {
    if (t == 0) return {};
    if (n == 1) return body_.substr(seg_begin_[i] + 3, 1);
    return n - 2 < t ? token(i, n - 2) : std::string_view{};
  }
  return n - 1 < t ? token(i, n - 1) : std::string_view{};
}

void Message::emit(std::string& out) const {
  out.reserve(out.size() + body_.size());
  for (std::size_t i = 0; i < seg_begin_.size(); ++i) {
    out.append(segment_name(i));
    for (std::size_t j = 0, t = tokens(i); j < t; ++j) {
      out.push_back(seps_.field);
      out.append(token(i, j));
    }
    out.append(body_.substr(seg_end_[i], seg_term_[i]));
  }
}

static bool is_alnum(unsigned char c) {
  return (c >= '0' && c <= '9') || (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z');
}

Status parse(std::string_view in, Message& m) {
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

  std::size_t k = 4;
  while (k < body.size() && body[k] != fs && body[k] != '\r' && body[k] != '\n') ++k;
  const std::string_view enc = body.substr(4, k - 4);
  if (enc.size() < 3) return fail(Err::msh_too_short, k);
  if (enc.size() > 5) return fail(Err::bad_separators, 4 + 5);
  Separators s;
  s.field = fs;
  s.comp = enc[0];
  s.rep = enc[1];
  s.esc = enc[2];
  s.sub = enc.size() >= 4 ? enc[3] : '&';
  const char chars[5] = {fs, s.comp, s.rep, s.esc, s.sub};
  for (std::size_t x = 0; x < 5; ++x) {
    if (is_alnum(static_cast<unsigned char>(chars[x])) || chars[x] == '\r' || chars[x] == '\n') {
      return fail(Err::bad_separators, x ? 4 + x - 1 : 3);
    }
    for (std::size_t y = 0; y < x; ++y) {
      if (chars[x] == chars[y]) return fail(Err::bad_separators, x ? 4 + x - 1 : 3);
    }
  }

  m.body_ = body;
  m.seps_ = s;
  const char* base = body.data();
  const std::size_t n = body.size();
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
  return {};
}

}  // namespace hl7core
