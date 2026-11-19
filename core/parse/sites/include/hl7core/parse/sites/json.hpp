// Strict JSON (RFC 8259) reader into a compact flat DOM; no third-party code, no exceptions.
//
// Document::parse() fills one vector of fixed-size nodes (document order, each node knows the size of its subtree) and
// one string pool, so a parse does a handful of allocations regardless of document size. Errors are values: a code and
// the byte offset where it was detected, never input text. Duplicate object keys, lone surrogates, invalid UTF-8, control
// characters in strings, leading zeros, trailing commas and trailing content are errors. Nesting is limited to kMaxDepth.
// Value is a cheap handle into its Document; the Document must outlive every Value taken from it.
#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace hl7core::json {

inline constexpr std::size_t kMaxDepth = 64;  // arrays/objects nested deeper than this are rejected (too_deep)

enum class Err : std::uint8_t {
  ok,
  empty,             // no value in the input
  too_large,         // input of 4 GiB or more
  unexpected_end,    // input ended inside a value
  unexpected_char,   // a byte that cannot start or continue the grammar here
  bad_literal,       // malformed true/false/null
  bad_number,        // malformed number, or one out of double range
  bad_escape,        // unknown backslash escape
  bad_unicode,       // malformed \u escape or an unpaired surrogate
  control_char,      // raw byte below 0x20 inside a string
  bad_utf8,          // invalid UTF-8 inside a string
  duplicate_key,     // an object repeats a key (offset of the second occurrence)
  too_deep,          // nesting beyond kMaxDepth
  trailing_content,  // non-whitespace after the top-level value
};

// Fixed ASCII name of a code (static storage, never input bytes).
const char* error_name(Err e);

struct Error {
  Err code = Err::ok;
  std::size_t offset = 0;  // byte offset into the parsed text
  bool ok() const { return code == Err::ok; }
};

enum class Kind : std::uint8_t { null, boolean, integer, real, string, array, object };

class Document;

class Value {
 public:
  Value() = default;  // invalid handle (operator bool false)
  explicit operator bool() const { return doc_ != nullptr; }

  Kind kind() const;
  bool is_null() const { return kind() == Kind::null; }
  bool is_bool() const { return kind() == Kind::boolean; }
  bool is_int() const { return kind() == Kind::integer; }
  bool is_number() const { return kind() == Kind::integer || kind() == Kind::real; }
  bool is_string() const { return kind() == Kind::string; }
  bool is_array() const { return kind() == Kind::array; }
  bool is_object() const { return kind() == Kind::object; }

  // Typed reads; the caller checks kind() first (a mismatch gives false / 0 / empty).
  bool as_bool() const;
  std::int64_t as_int() const;  // integer kind only
  double as_double() const;     // integer or real
  std::string_view as_string() const;

  // Elements of an array or members of an object; 0 otherwise.
  std::size_t size() const;
  // Object member by key (linear scan), or an invalid Value.
  Value find(std::string_view key) const;

  // f(Value) for every array element.
  template <class F>
  void each(F&& f) const;
  // f(std::string_view key, Value v) for every object member in document order.
  template <class F>
  void each_member(F&& f) const;

 private:
  friend class Document;
  Value(const Document* d, std::uint32_t i) : doc_(d), idx_(i) {}
  const Document* doc_ = nullptr;
  std::uint32_t idx_ = 0;
};

class Document {
 public:
  // Replaces the contents. On error the Document is empty.
  Error parse(std::string_view text);
  Value root() const { return nodes_.empty() ? Value() : Value(this, 0); }

 private:
  friend class Value;
  friend class Parser;
  struct Node {
    Kind kind;
    std::uint32_t span;   // nodes in this subtree including itself
    std::uint32_t count;  // children (array), members (object), byte length (string)
    union {
      std::int64_t i;
      double d;
      std::uint64_t off;  // string pool offset
      bool b;
    } u;
  };
  std::vector<Node> nodes_;
  std::string pool_;
};

// Structural equality: objects compare as unordered member sets, numbers by kind and value.
bool equal(Value a, Value b);

template <class F>
void Value::each(F&& f) const {
  if (kind() != Kind::array) return;
  std::uint32_t c = idx_ + 1;
  for (std::uint32_t n = doc_->nodes_[idx_].count; n; --n) {
    f(Value(doc_, c));
    c += doc_->nodes_[c].span;
  }
}

template <class F>
void Value::each_member(F&& f) const {
  if (kind() != Kind::object) return;
  std::uint32_t c = idx_ + 1;
  for (std::uint32_t n = doc_->nodes_[idx_].count; n; --n) {
    const Document::Node& k = doc_->nodes_[c];
    const std::string_view key(doc_->pool_.data() + k.u.off, k.count);
    f(key, Value(doc_, c + 1));
    c += 1 + doc_->nodes_[c + 1].span;
  }
}

}  // namespace hl7core::json
