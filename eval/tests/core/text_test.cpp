#include <catch2/catch_test_macros.hpp>

#include <charconv>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <memory>
#include <random>
#include <string>
#include <vector>

#include "hl7core/parse/parsers/text.hpp"
#include "text_helpers.hpp"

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
  if (!testutil::unescape(in, s, out)) {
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
  CHECK_FALSE(testutil::unescape("plain text", Separators(), out));
  CHECK(out == "keep");
  CHECK_FALSE(testutil::unescape("", Separators(), out));
  CHECK(out == "keep");
  CHECK(testutil::unescape("x\\E\\", Separators(), out));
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
  auto c = for_each_number_f64("1.5^2~~3^^abc~-4e1^+7^", s, [&](double v) { got.push_back(v); });
  CHECK(got == std::vector<double>{1.5, 2, 3, -40, 7});
  CHECK(c.parsed == 5);
  CHECK(c.bad == 1);
  got.clear();
  c = for_each_number_f64("", s, [&](double v) { got.push_back(v); });
  CHECK(got.empty());
  CHECK(c.parsed == 0);
  CHECK(c.bad == 0);
  // ISS-103: 32 bytes of padding on both sides; the 32-byte lock probes never run on 17 bytes, but the compiler cannot see that
  static const char bad_buf[96] = "                                nan~inf~1e999~x y";
  c = for_each_number_f64(std::string_view(bad_buf + 32, 17), s, [&](double) {});
  CHECK(c.parsed == 0);
  CHECK(c.bad == 4);
  Separators custom;
  custom.rep = '*';
  custom.comp = '#';
  got.clear();
  c = for_each_number_f64("1#2*3", custom, [&](double v) { got.push_back(v); });
  CHECK(got == std::vector<double>{1, 2, 3});
  CHECK(c.bad == 0);
}

// frugal: verifies DES-017
TEST_CASE("text fused number scan equals split-then-parse on seeded token streams and straddling separators") {
  std::mt19937_64 rng(0xF05EDULL);
  const char* pieces[] = {"0", "-0", "+0", "1.5", ".5", "5.", "-.5", "+.5", ".", "-", "+", "+-1", "1.2.3", "1e5", "1E-5",
                          "1e", "e5", "1e400", "123456789012345", "1234567890123456", "12345678901234567890", "000123",
                          "0.000000000000000000000001", "inf", "nan", "1 ", " 1", "12abc", "4.35", "-12.25", "99999999999999.9"};
  const Separators dflt;
  Separators weird_dot, weird_minus, weird_plus, custom;
  weird_dot.comp = '.';
  weird_minus.rep = '-';
  weird_plus.comp = '+';
  custom.rep = '*';
  custom.comp = '#';
  const Separators* seps[] = {&dflt, &weird_dot, &weird_minus, &weird_plus, &custom};
  constexpr int kStrings = 60000;
  std::size_t parsed_total = 0, bad_total = 0;
  for (int it = 0; it < kStrings; ++it) {
    const Separators& s = *seps[rng() % 5];
    string text;
    const int n = static_cast<int>(rng() % 12);
    for (int k = 0; k < n; ++k) {
      switch (rng() % 6) {
        case 0: text.push_back(s.rep); break;
        case 1: text.push_back(s.comp); break;
        case 2: text += pieces[rng() % (sizeof pieces / sizeof *pieces)]; break;
        case 3: text += std::to_string(static_cast<std::int64_t>(rng()) >> (rng() % 63)); break;
        case 4: text += std::to_string(rng() % 1000) + "." + std::to_string(rng() % 100000); break;
        default: text.push_back("0123456789.+-eE ~^*#x"[rng() % 21]); break;
      }
      if (rng() % 3 == 0) text.push_back(rng() % 2 ? s.rep : s.comp);
    }
    // exact-size copy so any over-read is an ASan error
    std::unique_ptr<char[]> exact(new char[text.size() ? text.size() : 1]);
    if (!text.empty()) std::memcpy(exact.get(), text.data(), text.size());
    const std::string_view sv(exact.get(), text.size());
    std::vector<double> a, b;
    const NumberCounts ca = for_each_number_f64(sv, s, [&](double v) { a.push_back(v); });
    const NumberCounts cb = detail::for_each_number_split(sv, s, [&](double v) { b.push_back(v); });
    REQUIRE(ca.parsed == cb.parsed);
    REQUIRE(ca.bad == cb.bad);
    REQUIRE(a.size() == b.size());
    for (std::size_t i = 0; i < a.size(); ++i) {
      REQUIRE(std::memcmp(&a[i], &b[i], sizeof(double)) == 0);  // bit-identical, including the sign of zero
    }
    parsed_total += ca.parsed;
    bad_total += ca.bad;
  }
  CHECK(parsed_total > 50000);
  CHECK(bad_total > 5000);
}

// Runs for_each_number on an exact-size heap copy (an over-read is an ASan error) and requires the same counts and
// bit-identical values as the split-then-parse reference, which itself goes through parse_double / from_chars.
static std::size_t number_scan_matches_reference(const string& text, const Separators& s) {
  std::unique_ptr<char[]> exact(new char[text.size() ? text.size() : 1]);
  if (!text.empty()) std::memcpy(exact.get(), text.data(), text.size());
  const string_view sv(exact.get(), text.size());
  std::vector<double> a, b;
  const NumberCounts ca = for_each_number_f64(sv, s, [&](double v) { a.push_back(v); });
  const NumberCounts cb = detail::for_each_number_split(sv, s, [&](double v) { b.push_back(v); });
  REQUIRE(ca.parsed == cb.parsed);
  REQUIRE(ca.bad == cb.bad);
  REQUIRE(a.size() == b.size());
  for (std::size_t i = 0; i < a.size(); ++i) REQUIRE(std::memcmp(&a[i], &b[i], sizeof(double)) == 0);
  return ca.parsed;
}

// frugal: verifies DES-018
TEST_CASE("text swar number scan equals the reference for every token length, sign, shape and buffer position") {
  const Separators s;
  std::mt19937_64 rng(0x5A12ULL);
  std::size_t parsed = 0;
  // one token alone, then padded so it sits at every offset of a 16-byte window and at the very end of the buffer
  const char* shapes[] = {"", "-", "+", ".", "-.", "5.", ".5", "-.5", "+.5", "0", "00", "000000000", "1e5", "1E+5",
                          "1e", "9e22", "inf", "nan", "12x", "x12", "1 2", "--1", "+-1", "1-", "1+1", "007", "-007"};
  for (const char* t : shapes) {
    for (std::size_t pre = 0; pre < 20; ++pre) {
      for (std::size_t post = 0; post < 20; ++post) {
        string text;
        for (std::size_t i = 0; i < pre; ++i) text += (i % 2) ? "12^" : "-7~";
        text += t;
        for (std::size_t i = 0; i < post; ++i) text += (i % 2) ? "^34" : "~5";
        parsed += number_scan_matches_reference(text, s);
      }
    }
  }
  // digit runs of length 0..24 with and without sign, fraction digits 0..24, several neighbours, ends of the buffer
  for (std::size_t len = 0; len <= 24; ++len) {
    for (const char* sign : {"", "-", "+"}) {
      string digits;
      for (std::size_t i = 0; i < len; ++i) digits.push_back(static_cast<char>('0' + rng() % 10));
      for (std::size_t frac = 0; frac <= 24; frac += (frac < 4 ? 1 : 5)) {
        string tok = sign + digits;
        if (frac) {
          tok += '.';
          for (std::size_t i = 0; i < frac; ++i) tok.push_back(static_cast<char>('0' + rng() % 10));
        }
        for (const string& text : {tok, tok + "^" + tok, "1^" + tok + "^2^3^4", string("~~") + tok + "^^", tok + "~" + tok + "~" + tok,
                                   "123^456^789^" + tok, "5^" + tok + "~" + string(20, '1')}) {
          parsed += number_scan_matches_reference(text, s);
        }
      }
    }
  }
  // 15- and 16-digit mantissas (the exact-fast-path boundary), also as part of long integer runs
  for (const char* t : {"123456789012345", "1234567890123456", "999999999999999", "9999999999999999", "0.12345678901234",
                        "0.123456789012345", "-12345678.1234567", "12345678.12345678"}) {
    parsed += number_scan_matches_reference(string(t) + "^1^2^3^4^5^6", s);
    parsed += number_scan_matches_reference("1^2^3^4^5^6^" + string(t), s);
  }
  CHECK(parsed > 20000);
}

// frugal: verifies DES-018
TEST_CASE("text swar number scan equals the reference on long seeded integer-heavy streams") {
  std::mt19937_64 rng(0xB10C5ULL);
  const Separators dflt;
  Separators custom;
  custom.rep = '*';
  custom.comp = '#';
  std::size_t parsed = 0;
  for (int it = 0; it < 30000; ++it) {
    const Separators& s = (it % 4 == 0) ? custom : dflt;
    string text;
    const int n = 1 + static_cast<int>(rng() % 40);
    for (int k = 0; k < n; ++k) {
      const unsigned r = static_cast<unsigned>(rng() % 20);
      if (r < 14) {  // plain integers of 1..9 digits, mostly signed like a waveform
        if (rng() % 3 == 0) text.push_back('-');
        else if (rng() % 20 == 0) text.push_back('+');
        for (std::size_t d = 0, nd = 1 + rng() % 9; d < nd; ++d) text.push_back(static_cast<char>('0' + rng() % 10));
      } else if (r < 16) {
        text += std::to_string(rng() % 1000) + "." + std::to_string(rng() % 1000);
      } else if (r < 18) {
        text += "1e" + std::to_string(rng() % 30);
      } else if (r == 18) {
        text.push_back("x.+-e "[rng() % 6]);
      }  // else empty token
      text.push_back(rng() % 2 ? s.rep : s.comp);
      if (rng() % 15 == 0) text.push_back(rng() % 2 ? s.rep : s.comp);
    }
    if (rng() % 3 == 0 && !text.empty()) text.pop_back();  // token (or separator) flush against the end of the buffer
    parsed += number_scan_matches_reference(text, s);
  }
  CHECK(parsed > 100000);
}

// for_each_split (REQ-016 neighbours, DES-016): the mask-walk form gives exactly the pieces of the one-memchr-per-piece form, byte for byte
// (pointer and size), for every length 0..140 and long views with few separators, in exact-size buffers (a read past the view is an ASan finding).
// frugal: verifies DES-016
TEST_CASE("text for_each_split equals the memchr form for every length, density and separator position") {
  std::mt19937_64 g(0x5917);
  for (unsigned round = 0; round < 60000; ++round) {
    const std::size_t n = round % 4 ? round % 141 : 141 + g() % 3000;
    const unsigned dens = 1 + g() % (round % 8 ? 12 : 400);  // now and then almost no separators: the memchr skip
    const auto buf = std::make_unique<char[]>(n ? n : 1);
    for (std::size_t i = 0; i < n; ++i) buf[i] = g() % dens == 0 ? '^' : 'a';
    const std::string_view sv(buf.get(), n);
    std::vector<std::pair<const char*, std::size_t>> want, got;
    detail::split_memchr(sv, '^', [&](std::string_view p) { want.emplace_back(p.data(), p.size()); });
    for_each_split(sv, '^', [&](std::string_view p) { got.emplace_back(p.data(), p.size()); });
    REQUIRE(want == got);
  }
  // all separators, no separators, empty view, a separator only at the first and at the last byte, for every length up to 100
  for (std::size_t n = 0; n <= 100; ++n)
    for (const int shape : {0, 1, 2, 3}) {
      const auto buf = std::make_unique<char[]>(n ? n : 1);
      for (std::size_t i = 0; i < n; ++i) buf[i] = shape == 0 ? '^' : shape == 1 ? 'a' : (shape == 2 ? i == 0 : i + 1 == n) ? '^' : 'a';
      const std::string_view sv(buf.get(), n);
      std::vector<std::pair<const char*, std::size_t>> want, got;
      detail::split_memchr(sv, '^', [&](std::string_view p) { want.emplace_back(p.data(), p.size()); });
      for_each_split(sv, '^', [&](std::string_view p) { got.emplace_back(p.data(), p.size()); });
      REQUIRE(want == got);
    }
}

// Every tier for_each_split has in this build (sse2 16-byte masks, avx2 32-byte masks) gives the scalar tier's pieces, byte for byte,
// for every length 0..80 (across the 8-, 16- and 32-byte block edges) and separator density, in exact-size buffers.
// frugal: verifies ISS-307
TEST_CASE("text for_each_split: every compiled tier equals the scalar tier") {
  std::mt19937_64 g(0x307);
  using Pieces = std::vector<std::pair<const char*, std::size_t>>;
  for (std::size_t n = 0; n <= 80; ++n)
    for (unsigned round = 0; round < 60; ++round) {
      const unsigned dens = 1 + round % 20;
      const auto buf = std::make_unique<char[]>(n ? n : 1);
      for (std::size_t i = 0; i < n; ++i) buf[i] = g() % dens == 0 ? '^' : 'a';
      const std::string_view sv(buf.get(), n);
      Pieces want;
      for_each_split<SimdTier::scalar>(sv, '^', [&](std::string_view p) { want.emplace_back(p.data(), p.size()); });
      detail::for_each_tier<detail::kSplitTiers>([&](auto t) {
        Pieces got;
        for_each_split<decltype(t)::value>(sv, '^', [&](std::string_view p) { got.emplace_back(p.data(), p.size()); });
        INFO("tier " << static_cast<unsigned>(decltype(t)::value) << " len " << n);
        REQUIRE(want == got);
      });
    }
}
