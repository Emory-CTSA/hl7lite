// Parity net for the number decode (plan dynamic-dazzling-rivest, S1): for_each_number must equal split-then-parse
// (detail::for_each_number_split on parse_double): same doubles in the same order (bit patterns, so -0.0 and rounding
// are compared exactly), same parsed and bad counts. Every later SIMD variant has to pass these cases unchanged.
// Each input is copied into an exact-size heap buffer, so a read past the last byte is an ASan finding.
#include <catch2/catch_test_macros.hpp>

#include <cstdint>
#include <cstdio>
#include <cstring>
#include <memory>
#include <random>
#include <string>
#include <vector>

#include "hl7core/text.hpp"

using namespace hl7core;
using std::string;
using std::string_view;

namespace {

struct Result {
  std::vector<std::uint64_t> bits;
  NumberCount c;
};

std::uint64_t bits_of(double v) {
  std::uint64_t u;
  std::memcpy(&u, &v, sizeof u);
  return u;
}

template <class Fn>
Result run(string_view s, const Separators& sp, Fn&& fn) {
  Result r;
  r.c = fn(s, sp, [&](double v) { r.bits.push_back(bits_of(v)); });
  return r;
}

struct Tally {
  std::size_t cases = 0, tokens_ok = 0, tokens_bad = 0, mismatches = 0;
  std::vector<string> samples;
};

string show(string_view s) {
  string o;
  for (const char ch : s) {
    const unsigned char c = static_cast<unsigned char>(ch);
    if (c >= 0x20 && c < 0x7F) o.push_back(ch);
    else {
      char b[8];
      std::snprintf(b, sizeof b, "\\x%02x", c);
      o += b;
    }
  }
  return o;
}

// Runs the library and the reference on `text` (copied to an exact-size heap buffer) and records any difference.
void check_case(const string& text, const Separators& sp, Tally& t) {
  const std::size_t n = text.size();
  const std::unique_ptr<char[]> buf(new char[n ? n : 1]);  // exact size: no slack for an over-read
  if (n) std::memcpy(buf.get(), text.data(), n);
  const string_view sv(buf.get(), n);
  const Result got = run(sv, sp, [](string_view s, const Separators& x, auto&& f) { return for_each_number(s, x, f); });
  const Result ref = run(sv, sp, [](string_view s, const Separators& x, auto&& f) { return detail::for_each_number_split(s, x, f); });
  ++t.cases;
  t.tokens_ok += ref.c.parsed;
  t.tokens_bad += ref.c.bad;
  if (got.bits != ref.bits || got.c.parsed != ref.c.parsed || got.c.bad != ref.c.bad) {
    ++t.mismatches;
    if (t.samples.size() < 5) {
      t.samples.push_back("text=[" + show(text) + "] rep=" + sp.rep + " comp=" + sp.comp + " got " +
                          std::to_string(got.c.parsed) + "/" + std::to_string(got.c.bad) + " ref " +
                          std::to_string(ref.c.parsed) + "/" + std::to_string(ref.c.bad));
    }
  }
}

void report(const char* name, const Tally& t) {
  for (const string& s : t.samples) UNSCOPED_INFO(s);
  CHECK(t.mismatches == 0);
  std::printf("simd_parity %-22s cases=%zu parsed=%zu bad=%zu mismatches=%zu\n", name, t.cases, t.tokens_ok, t.tokens_bad,
              t.mismatches);
}

// Separator pairs: the default, both orders of the usual characters, and a few others.
const Separators kSepPairs[] = {
    [] { Separators s; s.rep = '~'; s.comp = '^'; return s; }(),
    [] { Separators s; s.rep = '^'; s.comp = '~'; return s; }(),
    [] { Separators s; s.rep = '~'; s.comp = '&'; return s; }(),
    [] { Separators s; s.rep = '#'; s.comp = '^'; return s; }(),
};

string digits(std::mt19937_64& g, unsigned n, bool lead_nonzero = false) {
  string o;
  for (unsigned i = 0; i < n; ++i) o.push_back(static_cast<char>('0' + (i == 0 && lead_nonzero ? 1 + g() % 9 : g() % 10)));
  return o;
}

// One token of a random kind (valid, edge and junk shapes).
string random_token(std::mt19937_64& g) {
  switch (g() % 30) {
    case 0: return "";
    case 1: return digits(g, 1 + g() % 9);                     // 1-9 digits
    case 2: return digits(g, 1 + g() % 5, true);                // realistic short integers
    case 3: return "-" + digits(g, 1 + g() % 9);
    case 4: return "+" + digits(g, 1 + g() % 9);
    case 5: return string(1 + g() % 6, '0') + digits(g, 1 + g() % 6);  // leading zeros
    case 6: return digits(g, 15, true);
    case 7: return digits(g, 16, true);
    case 8: return digits(g, 17 + g() % 12, true);              // long mantissa
    case 9: return digits(g, 1 + g() % 4, true) + "." + digits(g, 1 + g() % 4);
    case 10: return "-" + digits(g, 1 + g() % 3, true) + "." + digits(g, 2);
    case 11: return digits(g, 1 + g() % 8) + "." + digits(g, 1 + g() % 8);   // up to 16 digits
    case 12: return digits(g, 1 + g() % 12) + "." + digits(g, 1 + g() % 12); // up to 24 digits
    case 13: return "." + digits(g, 1 + g() % 6);
    case 14: return digits(g, 1 + g() % 6) + ".";
    case 15: return digits(g, 1 + g() % 3) + "." + digits(g, 1 + g() % 3) + "." + digits(g, 1 + g() % 3);  // two dots
    case 16: return string(1 + g() % 3, '.');                  // ".", "..", "..."
    case 17: return digits(g, 1 + g() % 5, true) + (g() % 2 ? "e" : "E") + (g() % 2 ? "-" : "+") + digits(g, 1 + g() % 3);
    case 18: return digits(g, 1 + g() % 3, true) + "." + digits(g, 1 + g() % 3) + "e" + digits(g, 1 + g() % 2);
    case 19: return digits(g, 1 + g() % 3, true) + "e" + string(g() % 2 ? "999" : "");  // "1e", "1e999" (overflow)
    case 20: {
      static const char* junk[] = {"abc", "1a", "a1", "--1", "+-1", "-+1", "1-", "1+", " 1", "1 ", "12 34", "-", "+", "+.", "-.",
                                   "+.5", "-.5", "nan", "inf", "-inf", "0x10", "1,5", "1_0", "e5", "1e+", "++1", "\t7", "0e0"};
      return junk[g() % (sizeof junk / sizeof *junk)];
    }
    case 21: return string(1, static_cast<char>(1 + g() % 255)) + digits(g, g() % 4);  // arbitrary byte (not NUL)
    case 22: return digits(g, 1 + g() % 4) + static_cast<char>(' ' + g() % 90) + digits(g, g() % 4);  // junk inside
    case 23: return "0";
    case 24: return "-0";
    case 25: return "-0.0";
    case 26: return string(8 + g() % 8, '9');
    case 27: return digits(g, 1 + g() % 22, true) + "." + digits(g, 1 + g() % 3);  // 22+ fraction / sig edge
    case 28: return "0." + string(g() % 24, '0') + digits(g, 1 + g() % 4, true);   // tiny fractions, many zeros
    default: return digits(g, 1 + g() % 8);
  }
}

}  // namespace

// Every curated token alone and at every offset 0..40 behind a prefix of short tokens, in both separator orders and
// as the last token (ending exactly at the buffer end) or followed by more tokens: windows end mid-token.
// frugal: verifies REQ-034
// frugal: verifies DES-018
// frugal: verifies REQ-043
// frugal: verifies REQ-045
TEST_CASE("simd parity: curated tokens at every window offset") {
  std::vector<string> toks = {"",    "0",      "1",         "9",        "12",       "123",       "1234",     "12345",
                              "123456", "1234567", "12345678", "123456789", "-1",       "-12345678", "+1",      "+123",
                              "007",    "00000000", "999999999999999", "9999999999999999", "123456789012345678", ".",
                              ".5",     "5.",     "..",        "1..2",     "1.2.3",    "-.5",       "+.5",     "-",
                              "+",      "1e5",    "1E-3",      "1.5e2",    "1e999",    "abc",       "1a",      "--1",
                              "12 34",  "3.14159", "-0.000123", "123456789.123456", "0.1",   "100.25",    "99999999.99999999"};
  Tally t;
  for (const Separators& sp : kSepPairs) {
    for (const string& tok : toks) {
      check_case(tok, sp, t);
      for (unsigned pre = 0; pre <= 40; ++pre) {
        string prefix;
        while (prefix.size() < pre) prefix += (prefix.empty() ? "" : string(1, sp.comp)) + string(1 + prefix.size() % 3, '7');
        prefix.resize(pre, '1');  // exactly `pre` bytes of digits/separators (may merge into one token: also a case)
        const string sep1(1, sp.rep), sep2(1, sp.comp);
        for (const string& s : {sep1, sep2}) {
          check_case(prefix + s + tok, sp, t);                        // token last, ends at the buffer end
          check_case(prefix + s + tok + s + "42", sp, t);             // token followed by another
          check_case(prefix + s + tok + s + tok, sp, t);              // twice
          check_case(prefix + s + tok + sep1 + sep2 + "5", sp, t);    // both separators in a row
          check_case(prefix + s + tok + sep2 + sep1 + "5", sp, t);
        }
      }
    }
  }
  report("curated", t);
}

// Runs of uniform-length tokens (the regime of waveform data): length 1..20, 1..90 tokens, both separators, signs.
// frugal: verifies REQ-034
// frugal: verifies DES-018
// frugal: verifies REQ-043
// frugal: verifies REQ-045
TEST_CASE("simd parity: uniform-length runs") {
  std::mt19937_64 g(0xC0FFEE01u);
  Tally t;
  const unsigned lens[] = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 15, 16, 17, 20};
  for (const Separators& sp : kSepPairs) {
    for (const unsigned L : lens) {
      for (unsigned n = 1; n <= 90; n += (n < 12 ? 1 : 7)) {
        for (unsigned variant = 0; variant < 4; ++variant) {
          string s;
          for (unsigned i = 0; i < n; ++i) {
            if (i) s.push_back(variant & 1 ? sp.comp : sp.rep);
            if (variant & 2 && g() % 2) s.push_back('-');
            s += digits(g, L, L > 1);
          }
          check_case(s, sp, t);
        }
      }
    }
  }
  report("uniform_runs", t);
}

// Randomized fields: random token kinds joined by random separators (either one, runs of them, leading and trailing).
// frugal: verifies REQ-034
// frugal: verifies DES-018
// frugal: verifies REQ-043
// frugal: verifies REQ-045
TEST_CASE("simd parity: randomized fields") {
  std::mt19937_64 g(0x5EEDF00Du);
  Tally t;
  constexpr unsigned kFields = 120000;
  for (unsigned i = 0; i < kFields; ++i) {
    const Separators& sp = kSepPairs[g() % (sizeof kSepPairs / sizeof *kSepPairs)];
    const unsigned ntok = g() % 4 == 0 ? g() % 3 : g() % 70;  // short fields (no window) and long ones
    string s;
    if (g() % 16 == 0) s.push_back(g() % 2 ? sp.rep : sp.comp);
    for (unsigned k = 0; k < ntok; ++k) {
      if (k) {
        s.push_back(g() % 2 ? sp.rep : sp.comp);
        if (g() % 12 == 0) s.push_back(g() % 2 ? sp.rep : sp.comp);  // empty token between
      }
      s += random_token(g);
    }
    if (g() % 16 == 0) s.push_back(g() % 2 ? sp.rep : sp.comp);
    check_case(s, sp, t);
  }
  report("randomized", t);
}

// A separator that is itself a number character takes the split-first path; it must still agree.
// frugal: verifies REQ-034
// frugal: verifies DES-018
// frugal: verifies REQ-043
// frugal: verifies REQ-045
TEST_CASE("simd parity: number characters as separators") {
  std::mt19937_64 g(0xABCD0002u);
  Tally t;
  const char seps[] = {'-', '+', '.', '5'};
  for (const char a : seps) {
    for (const char b : {'~', '^', '-', '.'}) {
      Separators sp;
      sp.rep = a;
      sp.comp = b;
      for (unsigned i = 0; i < 300; ++i) {
        string s;
        for (unsigned k = g() % 40; k; --k) s += random_token(g) + string(1, g() % 2 ? a : b);
        check_case(s, sp, t);
      }
    }
  }
  report("number_char_seps", t);
}
