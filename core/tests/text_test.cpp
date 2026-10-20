#include <catch2/catch_test_macros.hpp>

#include <charconv>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <random>
#include <string>
#include <vector>

#include "hl7core/text.hpp"

using namespace hl7core;
using std::string;
using std::string_view;

static std::vector<string> split(string_view sv, char c) {
  std::vector<string> out;
  for_each_split(sv, c, [&](string_view p) { out.emplace_back(p); });
  return out;
}

// frugal: verifies DES-016
TEST_CASE("text repetition component and subcomponent walks") {
  Separators s;
  std::vector<string> got;
  for_each_repetition("a~b~~c", s, [&](string_view p) { got.emplace_back(p); });
  CHECK(got == std::vector<string>{"a", "b", "", "c"});
  got.clear();
  for_each_component("x^y^", s, [&](string_view p) { got.emplace_back(p); });
  CHECK(got == std::vector<string>{"x", "y", ""});
  got.clear();
  for_each_subcomponent("p&q", '&', [&](string_view p) { got.emplace_back(p); });
  CHECK(got == std::vector<string>{"p", "q"});
  CHECK(split("", '^') == std::vector<string>{""});
  CHECK(split("^", '^') == std::vector<string>{"", ""});
  CHECK(split(string_view(), '^') == std::vector<string>{""});
  // custom separators
  Separators c;
  c.comp = '#';
  c.rep = '*';
  got.clear();
  for_each_repetition("1#2*3", c, [&](string_view p) { got.emplace_back(p); });
  CHECK(got == std::vector<string>{"1#2", "3"});
}

static string unesc(string_view in, const Separators& s = Separators()) {
  string out = "UNTOUCHED";
  if (!unescape(in, s, out)) {
    REQUIRE(out == "UNTOUCHED");
    return string(in);
  }
  return out;
}

// frugal: verifies DES-016
TEST_CASE("text unescape decodes each escape sequence") {
  CHECK(unesc("a\\F\\b") == "a|b");
  CHECK(unesc("a\\S\\b") == "a^b");
  CHECK(unesc("a\\T\\b") == "a&b");
  CHECK(unesc("a\\R\\b") == "a~b");
  CHECK(unesc("a\\E\\b") == "a\\b");
  CHECK(unesc("a\\.br\\b") == "a\rb");
  CHECK(unesc("\\X41\\\\X4a42\\") == "AJB");
  CHECK(unesc("\\X0D0A\\") == "\r\n");
  CHECK(unesc("\\F\\\\F\\") == "||");
  Separators c;
  c.field = '#';
  c.esc = '!';
  c.comp = '*';
  CHECK(unesc("a!F!b!S!c\\F\\", c) == "a#b*c\\F\\");  // backslash is an ordinary byte here
}

// frugal: verifies DES-016
TEST_CASE("text unescape returns false and leaves the output untouched without an escape character") {
  string out = "keep";
  CHECK_FALSE(unescape("plain text", Separators(), out));
  CHECK(out == "keep");
  CHECK_FALSE(unescape("", Separators(), out));
  CHECK(out == "keep");
  CHECK(unescape("x\\E\\", Separators(), out));
  CHECK(out == "x\\");
}

// frugal: verifies DES-016
TEST_CASE("text unescape keeps unknown invalid and unterminated sequences literal") {
  CHECK(unesc("a\\H\\b\\N\\c") == "a\\H\\b\\N\\c");
  CHECK(unesc("a\\.sp\\b") == "a\\.sp\\b");
  CHECK(unesc("\\Xzz\\") == "\\Xzz\\");      // invalid hex
  CHECK(unesc("\\X4\\") == "\\X4\\");        // odd digit count
  CHECK(unesc("\\X\\") == "\\X\\");          // no digits
  CHECK(unesc("\\X4G\\") == "\\X4G\\");
  CHECK(unesc("abc\\F") == "abc\\F");        // unterminated
  CHECK(unesc("abc\\") == "abc\\");
  CHECK(unesc("\\\\") == "\\\\");            // empty sequence
  CHECK(unesc("\\FF\\") == "\\FF\\");        // two letters is not \F\.
  CHECK(unesc("\\H\\\\F\\") == "\\H\\|");    // an unknown pair is literal, scanning resumes after it
}

static bool ref_parse(string_view t, double& v) {
  if (t.empty()) return false;
  const char* p = t.data();
  const char* e = p + t.size();
  if (*p == '+') {
    ++p;
    if (p == e || !((*p >= '0' && *p <= '9') || *p == '.')) return false;
  }
  double r = 0;
  const auto res = std::from_chars(p, e, r);
  if (res.ec != std::errc() || res.ptr != e || !std::isfinite(r)) return false;
  v = r;
  return true;
}

static bool same(double a, double b) { return std::memcmp(&a, &b, sizeof a) == 0; }  // bitwise, so -0 vs 0 differs

static void check_token(const string& tok, std::size_t& n_ok, std::size_t& n_rej) {
  double a = 0, b = 0;
  const bool oa = parse_double(tok, a), ob = ref_parse(tok, b);
  INFO("token [" << tok << "]");
  REQUIRE(oa == ob);
  if (oa) {
    REQUIRE(same(a, b));
    ++n_ok;
  } else {
    ++n_rej;
  }
}

// frugal: verifies DES-016
TEST_CASE("text number fast path agrees with from_chars on fixed edge cases") {
  const char* toks[] = {"0", "-0", "+0", "0.0", "-0.0", "1", "-1", "+1", "1.5", ".5", "5.", "-.5", "+.5", ".", "-", "+", "",
                        "+-1", "-+1", "--1", "1.2.3", "1e5", "1E5", "1e-5", "1e+5", "1e", "e5", "1e400", "-1e400", "1e-400",
                        "123456789012345", "1234567890123456", "12345678901234567890", "0.1", "0.7", "0.30000000000000004",
                        "000123", "0.000000000000000000000001", "0.0000000000000000000001", "9007199254740993",
                        "123456789012345678", "inf", "nan", "NaN", "Infinity", "-inf", "1 ", " 1", "1,5", "12abc", "0x10",
                        "4.35", "2.675", "1.005", "99999999999999.9", "0.999999999999999"};
  std::size_t ok = 0, rej = 0;
  for (const char* t : toks) check_token(t, ok, rej);
  CHECK(ok > 20);
  CHECK(rej > 15);
  double v = 0;
  CHECK(parse_double("-0", v));
  CHECK(std::signbit(v));
}

// frugal: verifies DES-016
TEST_CASE("text number fast path agrees with from_chars on a large seeded set") {
  std::mt19937_64 rng(0x5eed1234ULL);
  constexpr int kTokens = 400000;  // named iteration count, not tuned to hardware
  std::size_t ok = 0, rej = 0;
  const char junk[] = "0123456789.+-eE ,x~^abcINFnN";
  for (int i = 0; i < kTokens; ++i) {
    string t;
    switch (rng() % 8) {
      case 0: t = std::to_string(static_cast<std::int64_t>(rng()) >> (rng() % 63)); break;
      case 1: {  // decimals with few digits
        t = std::to_string(rng() % 100000) + "." + std::to_string(rng() % 1000000);
        if (rng() % 4 == 0) t = "-" + t;
        break;
      }
      case 2: {  // decimals with up to 25 digits each side
        const int a = static_cast<int>(rng() % 26), b = static_cast<int>(rng() % 26);
        for (int k = 0; k < a; ++k) t.push_back(static_cast<char>('0' + rng() % 10));
        t.push_back('.');
        for (int k = 0; k < b; ++k) t.push_back(static_cast<char>('0' + rng() % 10));
        break;
      }
      case 3: {  // exponents
        t = std::to_string(rng() % 1000) + "." + std::to_string(rng() % 1000) + (rng() % 2 ? "e" : "E") +
            std::to_string(static_cast<int>(rng() % 700) - 350);
        break;
      }
      case 4: {  // signs and leading zeros
        t = string(1, "+-"[rng() % 2]) + string(rng() % 4, '0') + std::to_string(rng() % 1000) +
            (rng() % 2 ? "." + std::to_string(rng() % 100) : "");
        break;
      }
      case 5: {  // long mantissas of 14..18 digits with a point somewhere
        const int n = 14 + static_cast<int>(rng() % 5);
        for (int k = 0; k < n; ++k) t.push_back(static_cast<char>('0' + rng() % 10));
        t.insert(rng() % (t.size() + 1), ".");
        break;
      }
      case 6: {  // short random junk
        const int n = static_cast<int>(rng() % 8);
        for (int k = 0; k < n; ++k) t.push_back(junk[rng() % (sizeof junk - 1)]);
        break;
      }
      default: {  // leading zeros after the point
        t = "0." + string(rng() % 24, '0') + std::to_string(rng() % 100000);
        break;
      }
    }
    check_token(t, ok, rej);
  }
  CHECK(ok > kTokens / 2);
  CHECK(rej > 1000);
}

// frugal: verifies DES-016
TEST_CASE("text for_each_number walks repetitions and components and counts bad tokens separately") {
  Separators s;
  std::vector<double> got;
  auto c = for_each_number("1.5^2~~3^^abc~-4e1^+7^", s, [&](double v) { got.push_back(v); });
  CHECK(got == std::vector<double>{1.5, 2, 3, -40, 7});
  CHECK(c.parsed == 5);
  CHECK(c.bad == 1);
  got.clear();
  c = for_each_number("", s, [&](double v) { got.push_back(v); });
  CHECK(got.empty());
  CHECK(c.parsed == 0);
  CHECK(c.bad == 0);
  c = for_each_number("nan~inf~1e999~x y", s, [&](double) {});
  CHECK(c.parsed == 0);
  CHECK(c.bad == 4);
  Separators custom;
  custom.rep = '*';
  custom.comp = '#';
  got.clear();
  c = for_each_number("1#2*3", custom, [&](double v) { got.push_back(v); });
  CHECK(got == std::vector<double>{1, 2, 3});
  CHECK(c.bad == 0);
}
