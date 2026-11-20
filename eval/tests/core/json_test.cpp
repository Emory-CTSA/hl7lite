#include <catch2/catch_test_macros.hpp>

#include <cmath>
#include <cstdint>
#include <random>
#include <string>
#include <vector>

#include "hl7core/parse/records/batch.hpp"
#include "hl7core/parse/sites/json.hpp"

using namespace hl7core::json;
using std::string;
using std::string_view;

static Error parse_text(string_view t, Document& d) { return d.parse(t); }

// frugal: verifies DES-020
TEST_CASE("json reader parses scalars containers and whitespace") {
  Document d;
  REQUIRE(parse_text(" \t\r\n {\"a\": [1, -2, 3.5, 1e2, true, false, null, \"s\"], \"b\": {}, \"c\": []} \n", d).ok());
  Value r = d.root();
  REQUIRE(r.is_object());
  CHECK(r.size() == 3);
  Value a = r.find("a");
  REQUIRE(a.is_array());
  CHECK(a.size() == 8);
  std::vector<Kind> kinds;
  a.each([&](Value v) { kinds.push_back(v.kind()); });
  CHECK(kinds == std::vector<Kind>{Kind::integer, Kind::integer, Kind::real, Kind::real, Kind::boolean, Kind::boolean,
                                   Kind::null, Kind::string});
  std::vector<double> nums;
  a.each([&](Value v) {
    if (v.is_number()) nums.push_back(v.as_double());
  });
  CHECK(nums == std::vector<double>{1, -2, 3.5, 100});
  CHECK(r.find("b").is_object());
  CHECK(r.find("b").size() == 0);
  CHECK(r.find("c").is_array());
  CHECK(!r.find("missing"));
  for (const char* scalar : {"true", "false", "null", "0", "-0", "\"x\"", " 7 "}) {
    Document s;
    INFO(scalar);
    CHECK(parse_text(scalar, s).ok());
  }
}

// frugal: verifies DES-020
TEST_CASE("json numbers keep int64 exactly and fall back to double") {
  Document d;
  REQUIRE(parse_text("[9223372036854775807, -9223372036854775808, 9223372036854775808, 0.1, -0, 2E-2, 1e0]", d).ok());
  std::vector<Value> v;
  d.root().each([&](Value x) { v.push_back(x); });
  REQUIRE(v.size() == 7);
  CHECK(v[0].is_int());
  CHECK(v[0].as_int() == INT64_MAX);
  CHECK(v[1].is_int());
  CHECK(v[1].as_int() == INT64_MIN);
  CHECK(v[2].kind() == Kind::real);  // one past int64
  CHECK(v[2].as_double() == 9223372036854775808.0);
  CHECK(v[3].as_double() == 0.1);
  CHECK(v[4].is_int());
  CHECK(v[4].as_int() == 0);
  CHECK(v[5].as_double() == 0.02);
  CHECK(v[6].kind() == Kind::real);
}

// frugal: verifies DES-020
TEST_CASE("json strings decode escapes unicode and surrogate pairs to UTF-8") {
  Document d;
  REQUIRE(parse_text(R"(["a\"b\\c\/d\b\f\n\r\t", "\u0041\u00e9\u20ac", "\ud83d\ude00", "caf\u00e9", "é€😀", "\u0000x"])", d).ok());
  std::vector<string> s;
  d.root().each([&](Value v) { s.emplace_back(v.as_string()); });
  REQUIRE(s.size() == 6);
  CHECK(s[0] == "a\"b\\c/d\b\f\n\r\t");
  CHECK(s[1] == "A\xC3\xA9\xE2\x82\xAC");
  CHECK(s[2] == "\xF0\x9F\x98\x80");
  CHECK(s[3] == "caf\xC3\xA9");
  CHECK(s[4] == "\xC3\xA9\xE2\x82\xAC\xF0\x9F\x98\x80");
  CHECK(s[5] == string("\0x", 2));
}

namespace {
struct Bad {
  const char* text;
  Err code;
  std::size_t offset;
};
}  // namespace

// frugal: verifies DES-020
TEST_CASE("json invalid corpus is rejected with the code and byte offset") {
  const Bad corpus[] = {
      {"", Err::empty, 0},
      {"   ", Err::empty, 0},
      {"{", Err::unexpected_end, 1},
      {"[1,", Err::unexpected_end, 3},
      {"[1 2]", Err::unexpected_char, 3},
      {"[1,]", Err::unexpected_char, 3},
      {"{\"a\":1,}", Err::unexpected_char, 7},
      {"{\"a\" 1}", Err::unexpected_char, 5},
      {"{a:1}", Err::unexpected_char, 1},
      {"{\"a\":}", Err::unexpected_char, 5},
      {"[1]]", Err::trailing_content, 3},
      {"1 2", Err::trailing_content, 2},
      {"tru", Err::bad_literal, 0},
      {"nul", Err::bad_literal, 0},
      {"True", Err::unexpected_char, 0},
      {"01", Err::trailing_content, 1},
      {"-", Err::bad_number, 1},
      {"+1", Err::unexpected_char, 0},
      {"1.", Err::bad_number, 2},
      {".5", Err::unexpected_char, 0},
      {"1e", Err::bad_number, 2},
      {"1e+", Err::bad_number, 3},
      {"1e999", Err::bad_number, 0},
      {"\"abc", Err::unexpected_end, 4},
      {"\"a\nb\"", Err::control_char, 2},
      {"\"a\x01\"", Err::control_char, 2},
      {"\"\\x\"", Err::bad_escape, 2},
      {"\"\\u12\"", Err::bad_unicode, 3},
      {"\"\\u12g4\"", Err::bad_unicode, 5},
      {"\"\\ud800\"", Err::bad_unicode, 1},
      {"\"\\ud800\\u0041\"", Err::bad_unicode, 1},
      {"\"\\udc00\"", Err::bad_unicode, 1},
      {"\"\xC3\"", Err::bad_utf8, 1},
      {"\"\xC0\x80\"", Err::bad_utf8, 1},
      {"\"\xED\xA0\x80\"", Err::bad_utf8, 1},
      {"\"\xF5\x80\x80\x80\"", Err::bad_utf8, 1},
      {"[1, 2,, 3]", Err::unexpected_char, 6},
      {"'a'", Err::unexpected_char, 0},
      {"// c\n1", Err::unexpected_char, 0},
  };
  for (const auto& b : corpus) {
    Document d;
    const Error e = d.parse(string_view(b.text));
    INFO("input " << b.text);
    CHECK(error_name(e.code) == string(error_name(b.code)));
    CHECK(e.offset == b.offset);
    CHECK(!d.root());
  }
}

// frugal: verifies ISS-417
// A JSON string accepts a non-ASCII sequence exactly when valid_utf8 does: every 2- and 3-byte sequence, and every 4-byte
// sequence over the boundary bytes (overlongs, surrogates, U+10FFFF and above, bad continuations, truncation).
TEST_CASE("json string UTF-8 acceptance equals valid_utf8") {
  const auto agree = [](const string& seq) {
    const string text = "\"" + seq + "\"";
    Document d;
    const bool json_ok = d.parse(text).code == Err::ok;
    // a quote, backslash or control byte is JSON syntax, not text: those sequences are outside the comparison
    bool plain = true;
    for (const char ch : seq) plain = plain && ch != '"' && ch != '\\' && static_cast<unsigned char>(ch) >= 0x20;
    if (!plain) return true;
    const bool batch_ok = hl7core::valid_utf8(seq);
    if (json_ok != batch_ok) FAIL_CHECK("disagree on " << seq.size() << " bytes, first " << int(static_cast<unsigned char>(seq[0])));
    return json_ok == batch_ok;
  };
  bool all = true;
  for (unsigned a = 0x80; a < 0x100 && all; ++a) {
    all = agree(string(1, static_cast<char>(a)));
    for (unsigned b = 0; b < 0x100 && all; ++b) {
      all = agree(string{static_cast<char>(a), static_cast<char>(b)});
      for (unsigned c = 0; c < 0x100 && all; ++c) all = agree(string{static_cast<char>(a), static_cast<char>(b), static_cast<char>(c)});
    }
  }
  const unsigned edge[] = {0x00, 0x7F, 0x80, 0x8F, 0x90, 0x9F, 0xA0, 0xBF, 0xC0};
  for (unsigned a = 0xF0; a < 0x100 && all; ++a)
    for (unsigned b : edge)
      for (unsigned c : edge)
        for (unsigned d : edge)
          all = all && agree(string{static_cast<char>(a), static_cast<char>(b), static_cast<char>(c), static_cast<char>(d)});
  CHECK(all);
}

// frugal: verifies DES-020
TEST_CASE("json duplicate object keys are an error at the second occurrence") {
  Document d;
  Error e = d.parse(R"({"a":1,"b":2,"a":3})");
  CHECK(e.code == Err::duplicate_key);
  CHECK(e.offset == 13);
  e = d.parse(R"({"x":{"k":1,"k":2}})");
  CHECK(e.code == Err::duplicate_key);
  CHECK(e.offset == 12);
  e = d.parse(R"({"a":{"k":1},"b":{"k":2}})");  // the same key in sibling objects is fine
  CHECK(e.ok());
  e = d.parse(R"({"a":1,"\u0061":2})");  // duplicates are compared after unescaping
  CHECK(e.code == Err::duplicate_key);
}

// frugal: verifies DES-020
TEST_CASE("json nesting is limited to kMaxDepth") {
  auto nested = [](std::size_t n) { return string(n, '[') + string(n, ']'); };
  Document d;
  CHECK(d.parse(nested(kMaxDepth)).ok());
  const Error e = d.parse(nested(kMaxDepth + 1));
  CHECK(e.code == Err::too_deep);
  CHECK(e.offset == kMaxDepth);
  string objs;
  for (std::size_t i = 0; i < kMaxDepth + 1; ++i) objs += "{\"a\":";
  objs += "1";
  objs += string(kMaxDepth + 1, '}');
  CHECK(d.parse(objs).code == Err::too_deep);
  CHECK(d.parse(string(100000, '[')).code == Err::too_deep);  // no stack growth on hostile input
}

// frugal: verifies DES-020
TEST_CASE("json large documents parse and read back") {
  const std::size_t n = 200000;
  string text = "{\"items\":[";
  for (std::size_t i = 0; i < n; ++i) {
    if (i) text += ',';
    text += "{\"id\":" + std::to_string(i) + ",\"name\":\"item" + std::to_string(i) + "\"}";
  }
  text += "],\"map\":{";
  for (std::size_t i = 0; i < n; ++i) {
    if (i) text += ',';
    text += "\"k" + std::to_string(i) + "\":" + std::to_string(i * 3);
  }
  text += "}}";
  Document d;
  REQUIRE(d.parse(text).ok());
  Value items = d.root().find("items");
  CHECK(items.size() == n);
  std::int64_t sum = 0;
  std::size_t count = 0;
  items.each([&](Value v) {
    sum += v.find("id").as_int();
    ++count;
  });
  CHECK(count == n);
  CHECK(sum == static_cast<std::int64_t>(n * (n - 1) / 2));
  std::int64_t msum = 0;
  d.root().find("map").each_member([&](string_view, Value v) { msum += v.as_int(); });
  CHECK(msum == static_cast<std::int64_t>(3 * (n * (n - 1) / 2)));
}

// frugal: verifies DES-020
TEST_CASE("json equal compares objects as unordered sets and arrays in order") {
  Document a, b, c, d2;
  REQUIRE(a.parse(R"({"x":1,"y":[1,2,{"z":null}]})").ok());
  REQUIRE(b.parse(R"({"y":[1,2,{"z":null}],"x":1.0})").ok());
  REQUIRE(c.parse(R"({"x":1,"y":[2,1,{"z":null}]})").ok());
  REQUIRE(d2.parse(R"({"x":1})").ok());
  CHECK(equal(a.root(), b.root()));
  CHECK(!equal(a.root(), c.root()));
  CHECK(!equal(a.root(), d2.root()));
  CHECK(equal(Value(), Value()));
  CHECK(!equal(a.root(), Value()));
}

// frugal: verifies DES-020
TEST_CASE("json reader survives mutated documents without crashing") {
  const string base =
      R"({"a":[1,2.5e3,"x\u00e9\ud83d\ude00",{"b":null,"c":[true,false]}],"d":{"e":"f\n"},"g":-0.5})";
  std::mt19937 rng(12345);
  std::size_t accepted = 0;
  for (int i = 0; i < 20000; ++i) {
    string t = base;
    const int edits = 1 + static_cast<int>(rng() % 3);
    for (int k = 0; k < edits; ++k) {
      const std::size_t pos = rng() % t.size();
      switch (rng() % 3) {
        case 0: t[pos] = static_cast<char>(rng() & 0xFF); break;
        case 1: t.erase(pos, 1 + rng() % 3); break;
        default: t.insert(pos, 1, "{}[]\",:\\ue0-"[rng() % 12]); break;
      }
      if (t.empty()) t = "x";
    }
    Document d;
    const Error e = d.parse(t);
    if (e.ok()) {
      ++accepted;
      CHECK(static_cast<bool>(d.root()));
    } else {
      CHECK(e.offset <= t.size());
    }
  }
  CHECK(accepted < 20000);
}
