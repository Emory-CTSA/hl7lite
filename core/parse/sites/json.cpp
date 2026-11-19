#include "hl7core/parse/sites/json.hpp"

#include <algorithm>
#include <charconv>
#include <limits>
#include <utility>

namespace hl7core::json {

const char* error_name(Err e) {
  switch (e) {
    case Err::ok: return "ok";
    case Err::empty: return "empty";
    case Err::too_large: return "too_large";
    case Err::unexpected_end: return "unexpected_end";
    case Err::unexpected_char: return "unexpected_char";
    case Err::bad_literal: return "bad_literal";
    case Err::bad_number: return "bad_number";
    case Err::bad_escape: return "bad_escape";
    case Err::bad_unicode: return "bad_unicode";
    case Err::control_char: return "control_char";
    case Err::bad_utf8: return "bad_utf8";
    case Err::duplicate_key: return "duplicate_key";
    case Err::too_deep: return "too_deep";
    case Err::trailing_content: return "trailing_content";
  }
  return "unknown";
}

namespace {

// Length of the valid UTF-8 sequence starting at p (0 when invalid): no overlongs, no surrogates, at most U+10FFFF.
int utf8_len(const unsigned char* p, const unsigned char* e) {
  const unsigned c = p[0];
  auto cont = [&](int i) { return p + i < e && (p[i] & 0xC0) == 0x80; };
  if (c < 0xC2) return 0;
  if (c < 0xE0) return cont(1) ? 2 : 0;
  if (c < 0xF0) {
    if (!cont(1) || !cont(2)) return 0;
    if (c == 0xE0 && p[1] < 0xA0) return 0;
    if (c == 0xED && p[1] >= 0xA0) return 0;
    return 3;
  }
  if (c < 0xF5) {
    if (!cont(1) || !cont(2) || !cont(3)) return 0;
    if (c == 0xF0 && p[1] < 0x90) return 0;
    if (c == 0xF4 && p[1] >= 0x90) return 0;
    return 4;
  }
  return 0;
}

void append_utf8(std::string& s, std::uint32_t cp) {
  if (cp < 0x80) {
    s.push_back(static_cast<char>(cp));
  } else if (cp < 0x800) {
    s.push_back(static_cast<char>(0xC0 | (cp >> 6)));
    s.push_back(static_cast<char>(0x80 | (cp & 0x3F)));
  } else if (cp < 0x10000) {
    s.push_back(static_cast<char>(0xE0 | (cp >> 12)));
    s.push_back(static_cast<char>(0x80 | ((cp >> 6) & 0x3F)));
    s.push_back(static_cast<char>(0x80 | (cp & 0x3F)));
  } else {
    s.push_back(static_cast<char>(0xF0 | (cp >> 18)));
    s.push_back(static_cast<char>(0x80 | ((cp >> 12) & 0x3F)));
    s.push_back(static_cast<char>(0x80 | ((cp >> 6) & 0x3F)));
    s.push_back(static_cast<char>(0x80 | (cp & 0x3F)));
  }
}

}  // namespace

class Parser {
 public:
  Parser(Document& d, std::string_view t) : d_(d), b_(t.data()), p_(t.data()), e_(t.data() + t.size()) {}

  Error run() {
    ws();
    if (p_ == e_) return {Err::empty, 0};
    if (!value(0)) return {code_, at_};
    ws();
    if (p_ != e_) return {Err::trailing_content, off(p_)};
    return {};
  }

 private:
  struct Key {
    std::uint32_t pool_off, len, in_off;
  };

  std::size_t off(const char* p) const { return static_cast<std::size_t>(p - b_); }
  bool fail(Err c, const char* at) {
    code_ = c;
    at_ = off(at);
    return false;
  }
  void ws() {
    while (p_ < e_ && (*p_ == ' ' || *p_ == '\t' || *p_ == '\n' || *p_ == '\r')) ++p_;
  }
  std::uint32_t push(Kind k) {
    d_.nodes_.push_back(Document::Node{k, 1, 0, {}});
    return static_cast<std::uint32_t>(d_.nodes_.size() - 1);
  }

  bool value(std::size_t depth) {
    if (p_ == e_) return fail(Err::unexpected_end, p_);
    switch (*p_) {
      case '{': return container(true, depth);
      case '[': return container(false, depth);
      case '"': {
        std::uint32_t o, l;
        if (!string(o, l)) return false;
        const auto n = push(Kind::string);
        d_.nodes_[n].count = l;
        d_.nodes_[n].u.off = o;
        return true;
      }
      case 't': return literal("true", Kind::boolean, true);
      case 'f': return literal("false", Kind::boolean, false);
      case 'n': return literal("null", Kind::null, false);
      default:
        if (*p_ == '-' || (*p_ >= '0' && *p_ <= '9')) return number();
        return fail(Err::unexpected_char, p_);
    }
  }

  bool literal(const char* word, Kind k, bool b) {
    const std::size_t n = std::char_traits<char>::length(word);
    if (static_cast<std::size_t>(e_ - p_) < n || std::string_view(p_, n) != word) return fail(Err::bad_literal, p_);
    p_ += n;
    const auto i = push(k);
    d_.nodes_[i].u.b = b;
    return true;
  }

  bool number() {
    const char* s = p_;
    if (*p_ == '-') ++p_;
    if (p_ == e_) return fail(Err::bad_number, p_);
    if (*p_ == '0') {
      ++p_;
    } else if (*p_ >= '1' && *p_ <= '9') {
      while (p_ < e_ && *p_ >= '0' && *p_ <= '9') ++p_;
    } else {
      return fail(Err::bad_number, p_);
    }
    bool real = false;
    if (p_ < e_ && *p_ == '.') {
      real = true;
      ++p_;
      if (p_ == e_ || *p_ < '0' || *p_ > '9') return fail(Err::bad_number, p_);
      while (p_ < e_ && *p_ >= '0' && *p_ <= '9') ++p_;
    }
    if (p_ < e_ && (*p_ == 'e' || *p_ == 'E')) {
      real = true;
      ++p_;
      if (p_ < e_ && (*p_ == '+' || *p_ == '-')) ++p_;
      if (p_ == e_ || *p_ < '0' || *p_ > '9') return fail(Err::bad_number, p_);
      while (p_ < e_ && *p_ >= '0' && *p_ <= '9') ++p_;
    }
    if (!real) {
      std::int64_t v = 0;
      const auto r = std::from_chars(s, p_, v);
      if (r.ec == std::errc{}) {
        const auto i = push(Kind::integer);
        d_.nodes_[i].u.i = v;
        return true;
      }
      // an integer beyond int64 falls through to double
    }
    double dv = 0;
    const auto r = std::from_chars(s, p_, dv);
    if (r.ec != std::errc{}) return fail(Err::bad_number, s);
    const auto i = push(Kind::real);
    d_.nodes_[i].u.d = dv;
    return true;
  }

  bool hex4(std::uint32_t& out) {
    if (e_ - p_ < 4) return fail(Err::bad_unicode, p_);
    std::uint32_t v = 0;
    for (int i = 0; i < 4; ++i) {
      const char c = p_[i];
      v <<= 4;
      if (c >= '0' && c <= '9') v |= static_cast<std::uint32_t>(c - '0');
      else if (c >= 'a' && c <= 'f') v |= static_cast<std::uint32_t>(c - 'a' + 10);
      else if (c >= 'A' && c <= 'F') v |= static_cast<std::uint32_t>(c - 'A' + 10);
      else return fail(Err::bad_unicode, p_ + i);
    }
    p_ += 4;
    out = v;
    return true;
  }

  // At the opening quote; appends the decoded text to the pool.
  bool string(std::uint32_t& o, std::uint32_t& l) {
    ++p_;
    std::string& pool = d_.pool_;
    const std::size_t start = pool.size();
    for (;;) {
      if (p_ == e_) return fail(Err::unexpected_end, p_);
      const unsigned char c = static_cast<unsigned char>(*p_);
      if (c == '"') {
        ++p_;
        break;
      }
      if (c < 0x20) return fail(Err::control_char, p_);
      if (c >= 0x80) {
        const int n = utf8_len(reinterpret_cast<const unsigned char*>(p_), reinterpret_cast<const unsigned char*>(e_));
        if (!n) return fail(Err::bad_utf8, p_);
        pool.append(p_, static_cast<std::size_t>(n));
        p_ += n;
        continue;
      }
      if (c != '\\') {
        pool.push_back(static_cast<char>(c));
        ++p_;
        continue;
      }
      ++p_;
      if (p_ == e_) return fail(Err::unexpected_end, p_);
      const char esc = *p_++;
      switch (esc) {
        case '"': pool.push_back('"'); break;
        case '\\': pool.push_back('\\'); break;
        case '/': pool.push_back('/'); break;
        case 'b': pool.push_back('\b'); break;
        case 'f': pool.push_back('\f'); break;
        case 'n': pool.push_back('\n'); break;
        case 'r': pool.push_back('\r'); break;
        case 't': pool.push_back('\t'); break;
        case 'u': {
          const char* esc_at = p_ - 2;
          std::uint32_t cp;
          if (!hex4(cp)) return false;
          if (cp >= 0xDC00 && cp <= 0xDFFF) return fail(Err::bad_unicode, esc_at);
          if (cp >= 0xD800 && cp <= 0xDBFF) {
            if (e_ - p_ < 2 || p_[0] != '\\' || p_[1] != 'u') return fail(Err::bad_unicode, esc_at);
            p_ += 2;
            std::uint32_t lo;
            if (!hex4(lo)) return false;
            if (lo < 0xDC00 || lo > 0xDFFF) return fail(Err::bad_unicode, esc_at);
            cp = 0x10000 + ((cp - 0xD800) << 10) + (lo - 0xDC00);
          }
          append_utf8(pool, cp);
          break;
        }
        default: return fail(Err::bad_escape, p_ - 1);
      }
    }
    o = static_cast<std::uint32_t>(start);
    l = static_cast<std::uint32_t>(pool.size() - start);
    return true;
  }

  bool container(bool obj, std::size_t depth) {
    if (depth + 1 > kMaxDepth) return fail(Err::too_deep, p_);
    ++p_;
    const std::uint32_t self = push(obj ? Kind::object : Kind::array);
    const std::size_t key_base = keys_.size();
    std::uint32_t count = 0;
    ws();
    const char close = obj ? '}' : ']';
    if (p_ < e_ && *p_ == close) {
      ++p_;
    } else {
      for (;;) {
        ws();
        if (obj) {
          if (p_ == e_) return fail(Err::unexpected_end, p_);
          if (*p_ != '"') return fail(Err::unexpected_char, p_);
          const char* kin = p_;
          std::uint32_t o, l;
          if (!string(o, l)) return false;
          const auto k = push(Kind::string);
          d_.nodes_[k].count = l;
          d_.nodes_[k].u.off = o;
          keys_.push_back({o, l, static_cast<std::uint32_t>(off(kin))});
          ws();
          if (p_ == e_) return fail(Err::unexpected_end, p_);
          if (*p_ != ':') return fail(Err::unexpected_char, p_);
          ++p_;
          ws();
        }
        if (!value(depth + 1)) return false;
        ++count;
        ws();
        if (p_ == e_) return fail(Err::unexpected_end, p_);
        if (*p_ == ',') {
          ++p_;
          continue;
        }
        if (*p_ == close) {
          ++p_;
          break;
        }
        return fail(Err::unexpected_char, p_);
      }
    }
    d_.nodes_[self].count = count;
    d_.nodes_[self].span = static_cast<std::uint32_t>(d_.nodes_.size() - self);
    if (obj) {
      if (!no_duplicates(key_base)) return false;
      keys_.resize(key_base);
    }
    return true;
  }

  bool no_duplicates(std::size_t base) {
    if (keys_.size() - base < 2) return true;
    const std::string& pool = d_.pool_;
    auto sv = [&](const Key& k) { return std::string_view(pool.data() + k.pool_off, k.len); };
    std::sort(keys_.begin() + static_cast<std::ptrdiff_t>(base), keys_.end(), [&](const Key& a, const Key& b) {
      const auto x = sv(a), y = sv(b);
      return x != y ? x < y : a.in_off < b.in_off;
    });
    bool dup = false;
    std::uint32_t at = 0;
    for (std::size_t i = base + 1; i < keys_.size(); ++i) {
      if (sv(keys_[i]) == sv(keys_[i - 1]) && (!dup || keys_[i].in_off < at)) {
        dup = true;
        at = keys_[i].in_off;
      }
    }
    if (!dup) return true;
    code_ = Err::duplicate_key;
    at_ = at;
    return false;
  }

  Document& d_;
  const char* b_;
  const char* p_;
  const char* e_;
  Err code_ = Err::ok;
  std::size_t at_ = 0;
  std::vector<Key> keys_;
};

Error Document::parse(std::string_view text) {
  nodes_.clear();
  pool_.clear();
  if (text.size() >= std::numeric_limits<std::uint32_t>::max()) return {Err::too_large, 0};
  nodes_.reserve(text.size() / 8 + 8);
  Parser p(*this, text);
  const Error e = p.run();
  if (!e.ok()) {
    nodes_.clear();
    pool_.clear();
  }
  return e;
}

Kind Value::kind() const { return doc_->nodes_[idx_].kind; }
bool Value::as_bool() const { return kind() == Kind::boolean && doc_->nodes_[idx_].u.b; }
std::int64_t Value::as_int() const { return kind() == Kind::integer ? doc_->nodes_[idx_].u.i : 0; }
double Value::as_double() const {
  const auto& n = doc_->nodes_[idx_];
  return n.kind == Kind::integer ? static_cast<double>(n.u.i) : n.kind == Kind::real ? n.u.d : 0.0;
}
std::string_view Value::as_string() const {
  const auto& n = doc_->nodes_[idx_];
  return n.kind == Kind::string ? std::string_view(doc_->pool_.data() + n.u.off, n.count) : std::string_view();
}
std::size_t Value::size() const {
  const auto& n = doc_->nodes_[idx_];
  return n.kind == Kind::array || n.kind == Kind::object ? n.count : 0;
}
Value Value::find(std::string_view key) const {
  Value hit;
  if (kind() != Kind::object) return hit;
  std::uint32_t c = idx_ + 1;
  for (std::uint32_t n = doc_->nodes_[idx_].count; n; --n) {
    const auto& k = doc_->nodes_[c];
    if (std::string_view(doc_->pool_.data() + k.u.off, k.count) == key) return Value(doc_, c + 1);
    c += 1 + doc_->nodes_[c + 1].span;
  }
  return hit;
}

bool equal(Value a, Value b) {
  if (!a || !b) return !a && !b;
  if (a.is_number() && b.is_number()) {
    if (a.is_int() && b.is_int()) return a.as_int() == b.as_int();
    return a.as_double() == b.as_double();
  }
  if (a.kind() != b.kind()) return false;
  switch (a.kind()) {
    case Kind::null: return true;
    case Kind::boolean: return a.as_bool() == b.as_bool();
    case Kind::string: return a.as_string() == b.as_string();
    case Kind::array: {
      if (a.size() != b.size()) return false;
      std::vector<Value> bs;
      b.each([&](Value v) { bs.push_back(v); });
      std::size_t i = 0;
      bool same = true;
      a.each([&](Value v) {
        if (same && !equal(v, bs[i])) same = false;
        ++i;
      });
      return same;
    }
    case Kind::object: {
      if (a.size() != b.size()) return false;
      bool same = true;
      a.each_member([&](std::string_view k, Value v) {
        if (same && !equal(v, b.find(k))) same = false;
      });
      return same;
    }
    default: return false;
  }
}

}  // namespace hl7core::json
