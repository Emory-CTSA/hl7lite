// decode_floats (REQ-051, DES-029): decimal and integer text to float against an independent reference (split on rep/comp, skip empty
// tokens, a token is [+-](digits[.digits]|.digits)[e[+-]digits] converted by strtof, non-finite = bad). Every stored value must equal
// the reference bit for bit. Inputs go into exact-size heap buffers and outputs into exact-size arrays (a read past the input or a write
// past the capacity is an ASan finding); a canary array checks that nothing past `cap` is touched with a larger buffer.
// Covered: boundaries around 2^24, junk, dots in every position, 9+ byte tokens, uniform fixed-shape arrays (every integer/fraction
// length), mixed shapes at every window offset, capacity limits, number characters as separators, and the division identity
// float(m) / 10^f == strtof(decimal) over dense and random mantissas.
#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <cerrno>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <random>
#include <string>
#include <vector>

#include "hl7core/parse/parsers/text.hpp"

using namespace hl7core;
using std::string;
using std::string_view;

namespace {

struct Ref {
  std::vector<float> v;
  NumberCounts c;
  std::vector<std::size_t> bad_at;   // start offsets of the bad tokens (decode_floats_marked, ISS-236)
};

bool is_dig(char ch) { return ch >= '0' && ch <= '9'; }

// Verdicts of ref_float (D2 range rules, REQ-059): kBad (not stored), kOk, kRounded and kWide (both stored as the nearest float).
enum RefVerdict { kBad, kOk, kRounded, kWide };

// strtof on a token that matches the grammar [+-](digits[.digits]|.digits)[e[+-]digits]; non-finite results are not numbers. Range rules
// from the significant digits (integer + fraction digits, leading zeros dropped, "0" = 1): exponent form = bad; integer beyond int32
// = wide, > 2^24 = rounded; decimal > 8 = wide, digit-string mantissa > 2^24 = rounded.
RefVerdict ref_float(string_view t, float& v) {
  std::size_t i = 0, nd = 0;
  string ds;
  bool neg = false, dot = false, ex = false;
  if (t[0] == '+' || t[0] == '-') neg = t[0] == '-', ++i;
  while (i < t.size() && is_dig(t[i])) ds += t[i++], ++nd;
  if (i < t.size() && t[i] == '.') {
    dot = true;
    ++i;
    while (i < t.size() && is_dig(t[i])) ds += t[i++], ++nd;
  }
  if (nd == 0) return kBad;
  if (i < t.size() && (t[i] == 'e' || t[i] == 'E')) {
    ex = true;
    ++i;
    if (i < t.size() && (t[i] == '+' || t[i] == '-')) ++i;
    std::size_t ne = 0;
    while (i < t.size() && is_dig(t[i])) ++i, ++ne;
    if (!ne) return kBad;
  }
  if (i != t.size()) return kBad;
  const std::size_t z0 = ds.find_first_not_of('0');
  const string sg = z0 == string::npos ? "0" : ds.substr(z0);
  const unsigned long long mag = sg.size() <= 18 ? std::stoull(sg) : ~0ull;
  if (ex) return kBad;  // exponent forms are bad (decision 8)
  bool round = false, wide = false;
  if (dot) {
    wide = sg.size() > 8;
    round = mag > (1ull << 24);
  } else {
    wide = mag > (neg ? 2147483648ull : 2147483647ull);
    round = mag > (1ull << 24);
  }
  const string z(t);
  errno = 0;
  const float f = std::strtof(z.c_str(), nullptr);
  if ((!std::isfinite(f) && !wide) || (errno == ERANGE && f == 0)) return kBad;  // overflow and underflow to zero are out of range (as from_chars)
  v = f;  // a too_wide token is stored as the nearest float (+-infinity beyond the float range)
  return wide ? kWide : round ? kRounded : kOk;
}

Ref reference(string_view s, const Separators& sp) {
  Ref r;
  std::size_t i = 0;
  while (i < s.size()) {
    if (s[i] == sp.rep || s[i] == sp.comp) {
      ++i;
      continue;
    }
    std::size_t e = i;
    while (e < s.size() && s[e] != sp.rep && s[e] != sp.comp) ++e;
    float v;
    const RefVerdict rv = ref_float(s.substr(i, e - i), v);
    if (rv == kOk || rv == kRounded) {
      r.v.push_back(v);
      ++r.c.parsed;
      r.c.rounded += rv == kRounded;
    } else if (rv == kWide) {
      r.v.push_back(v);
      ++r.c.parsed;
      ++r.c.too_wide;
    } else {
      ++r.c.bad;
      r.bad_at.push_back(i);
    }
    i = e;
  }
  return r;
}

std::uint32_t bits(float f) {
  std::uint32_t u;
  std::memcpy(&u, &f, 4);
  return u;
}

// frugal: verifies REQ-051
// frugal: verifies ISS-236
// Runs decode_floats on an exact-size copy of `s` with an exact-size output of `cap` floats and compares with the reference.
void check(string_view s, const Separators& sp, std::size_t cap, const char* what) {
  const auto in = std::make_unique<char[]>(s.size() ? s.size() : 1);
  if (!s.empty()) std::memcpy(in.get(), s.data(), s.size());
  const Ref ref = reference(string_view(in.get(), s.size()), sp);
  const auto out = std::make_unique<float[]>(cap ? cap : 1);
  NumberCounts c;
  const std::size_t n = decode_floats(string_view(in.get(), s.size()), sp, out.get(), cap, c);
  const std::size_t want = std::min(cap, ref.v.size());
  bool same = n == want && c.parsed == ref.c.parsed && c.bad == ref.c.bad && c.too_wide == ref.c.too_wide && c.rounded == ref.c.rounded;
  for (std::size_t k = 0; same && k < n; ++k) same = bits(out[k]) == bits(ref.v[k]);
  if (!same) {
    std::fprintf(stderr, "decode_floats mismatch (%s): len %zu cap %zu stored %zu/%zu parsed %zu/%zu bad %zu/%zu wide %zu/%zu rounded %zu/%zu\n", what,
                 s.size(), cap, n, want, c.parsed, ref.c.parsed, c.bad, ref.c.bad, c.too_wide, ref.c.too_wide, c.rounded, ref.c.rounded);
    for (std::size_t k = 0; k < n && k < want; ++k)
      if (bits(out[k]) != bits(ref.v[k])) {
        std::fprintf(stderr, "  value %zu: got %.9g (%08x) want %.9g (%08x)\n", k, out[k], bits(out[k]), ref.v[k], bits(ref.v[k]));
        break;
      }
    std::fprintf(stderr, "  input: %.200s\n", string(s).c_str());
  }
  REQUIRE(same);
  // decode_floats_marked: the same result, counts and values, the start of every bad token in order and the empty positions (ISS-236)
  const auto out2 = std::make_unique<float[]>(cap ? cap : 1);
  NumberCounts c2;
  std::vector<std::size_t> marks;
  std::size_t empty = 99;
  const std::size_t n2 = decode_floats_marked(string_view(in.get(), s.size()), sp, out2.get(), cap, c2, marks, empty);
  std::size_t want_empty = 0;
  for (std::size_t i = 0; i <= s.size(); ++i)   // a position that ends (at a separator or the end) where it starts
    want_empty += (i == s.size() || s[i] == sp.rep || s[i] == sp.comp) && (i == 0 || s[i - 1] == sp.rep || s[i - 1] == sp.comp);
  INFO(what);
  REQUIRE(n2 == n);
  REQUIRE(c2 == c);
  REQUIRE(marks == ref.bad_at);
  REQUIRE(empty == want_empty);
  for (std::size_t k = 0; k < n; ++k) REQUIRE(bits(out2[k]) == bits(out[k]));
}
void check(string_view s, const char* what) {
  const Separators sp;
  const std::size_t n = reference(s, sp).v.size();
  check(s, sp, n + 3, what);
  check(s, sp, n, what);
}

constexpr const char* kSeps = "~^";
std::mt19937_64 rng(0xF10A7);

// a integer digits (no leading zero unless a == 1), a '.' and b fraction digits when b > 0 (b == 0 and dot: "12.")
string number(unsigned a, unsigned b, bool dot = true) {
  string s;
  for (unsigned k = 0; k < a; ++k) s.push_back(static_cast<char>('0' + (k == 0 && a > 1 ? 1 + rng() % 9 : rng() % 10)));
  if (b || (dot && a == 0)) s.push_back('.');
  for (unsigned k = 0; k < b; ++k) s.push_back(static_cast<char>('0' + rng() % 10));
  return s;
}
// n tokens of a.b shape; sg: 0 none, '-', '+', 'P' random +/-, 'H' half '-'
string uniform(unsigned a, unsigned b, unsigned n, char sg, char sep) {
  string s;
  for (unsigned i = 0; i < n; ++i) {
    if (i) s.push_back(sep);
    if (sg == 'P') s.push_back(rng() % 2 ? '-' : '+');
    else if (sg == 'H') {
      if (rng() % 2) s.push_back('-');
    } else if (sg) {
      s.push_back(sg);
    }
    s += number(a, b);
  }
  return s;
}
// a random token of any supported family
string any_token() {
  string s;
  switch (rng() % 12) {
    case 0: case 1: case 2: s = number(1 + rng() % 5, 1 + rng() % 3); break;
    case 3: s = number(1 + rng() % 7, 0); break;
    case 4: s = number(1 + rng() % 4, 2); break;
    case 5: s = number(1 + rng() % 3, 1 + rng() % 7); break;
    case 6: s = number(1 + rng() % 12, rng() % 6); break;                       // 9+ bytes now and then
    case 7: s = number(0, 1 + rng() % 4); break;                                // ".5": the window declines, the scalar tier accepts
    case 8: s = number(1 + rng() % 4, 0) + "."; break;                          // "5."
    case 9: s = number(1, 2) + "." + number(1, 1, false); break;                // two dots
    case 10: s = "x" + number(1, 2); break;                                      // junk
    default: s = number(1 + rng() % 8, 1 + rng() % 3) + "e" + std::to_string(rng() % 7); break;  // exponent
  }
  if (rng() % 3 == 0) s.insert(s.begin(), rng() % 2 ? '-' : '+');
  return s;
}

}  // namespace

TEST_CASE("decode_floats: boundaries, junk and scalar tier", "[floats]") {
  std::vector<string> toks = {"0", "-0", "+0", "0.0", "-0.0", "+0.0", "1.5", "-1.5", "+1.5", ".5", "-.5", "+.5", "5.", "-5.", "1.", "0.", ".",
                              "-.", "+.", "-", "+", "1.2.3", "1..2", "..5", "--5", "+-5", "-+5", "5-", "5+", "1 2", "abc", "inf", "-inf", "nan",
                              "1e3", "1E3", "2.5e-3", "1e", "1e+", "e5", "1e50", "-1e50", "0x10", "007", "0.007", "-007.50",
                              "16777215", "16777216", "16777217", "16777218", "-16777217", "33554432", "1.6777215", "1.6777216", "1.6777217",
                              "0.16777216", "0.16777217", "167772.15", "167772.16", "167772.17", "99999999", "9999999.9", "99999.999",
                              "123456789", "1234567.89", "12345.6789", "0.000000001", "0.00000001", "0.0000001", "000000000000000000012.5",
                              "3.4028235e38", "3.5e38", "0.1", "0.2", "0.3", "0.7", "1.1", "2.675", "8.1", "9.995", "0.000001", "100000.5"};
  string all;
  for (const string& t : toks) {
    check(t, "single token");
    all += t + (all.size() % 2 ? '~' : '^');
  }
  check(all, "all boundary tokens");
  check("", "empty");
  check("~", "one separator");
  check("~~^^~", "only separators");
  check("1.5~~~2.5^^^3.5~", "empty tokens");
}

// frugal: verifies REQ-059
// D2 range rules with hard-coded expectations (not the reference): token -> verdict, alone (tiny field), inside a window-sized field and
// inside a long uniform run (locks); the counters add up and a too_wide token is stored as the nearest float (parsed + bad == tokens).
TEST_CASE("decode_floats: float32 range rules (too_wide / rounded)", "[floats][range]") {
  struct T {
    const char* s;
    RefVerdict want;
  };
  const T toks[] = {{"16777215", kOk},       {"16777216", kOk},        {"16777217", kRounded},   {"-16777217", kRounded},
                    {"2147483647", kRounded}, {"2147483648", kWide},    {"-2147483648", kRounded}, {"-2147483649", kWide},
                    {"99999999999999999999999", kWide}, {"0000000000000000001", kOk},
                    {"12345678.0", kWide},   {"1234567.8", kOk},       {"20.123456", kRounded},  {"0.000012345678", kOk},
                    {"0.16777216", kOk},     {"0.16777217", kRounded}, {"123456789.5", kWide},   {"1.00000001", kWide},
                    {"1.234567e5", kBad},    {"1.2345678e5", kBad},    {"1e3", kBad},            {"+5.", kOk},
                    {"123456789012345678901234567890", kWide}, {"1000000000000000000000000000000000000000", kWide},
                    {"-1000000000000000000000000000000000000000", kWide}, {"0.1234567890123456789", kWide},
                    {".5", kOk},             {"+0", kOk},              {"-0.0", kOk},            {"1.5x", kBad},
                    {"1e", kBad},            {"-", kBad},              {"1e400", kBad},
                    {"+16777217", kRounded}, {"-20.123456", kRounded}, {"+20.123456", kRounded}, {"+99999999", kRounded}, {"-.99999999", kRounded}};   // float_round: sign and '+' forms
  for (const T& t : toks) {
    float v = 0;
    REQUIRE(ref_float(t.s, v) == t.want);  // the test reference itself
    const auto run = [&](const string& s, std::size_t copies) {
      NumberCounts c;
      std::vector<float> out(copies + 64);
      const std::size_t n = decode_floats(s, Separators{}, out.data(), out.size(), c);
      CAPTURE(t.s, s.size());
      REQUIRE(c.bad == (t.want == kBad ? copies : 0));
      REQUIRE(c.too_wide == (t.want == kWide ? copies : 0));
      REQUIRE(c.rounded == (t.want == kRounded ? copies : 0));
      REQUIRE(c.parsed == (t.want != kBad ? copies : 0));
      REQUIRE(c.parsed + c.bad == copies);
      REQUIRE(n == c.parsed);
      if (t.want != kBad)
        for (std::size_t k = 0; k < n; ++k) REQUIRE(bits(out[k]) == bits(v));
    };
    run(t.s, 1);
    string many;
    for (unsigned i = 0; i < 40; ++i) many += (i ? "~" : "") + string(t.s);
    run(many, 40);
    // a mixed field: the token between decimals the kernels take, at several offsets
    for (unsigned pre = 0; pre < 20; ++pre) {
      string s;
      for (unsigned i = 0; i < pre; ++i) s += "12.5~";
      s += t.s;
      for (unsigned i = 0; i < 40; ++i) s += "~3.25";
      NumberCounts c;
      std::vector<float> out(pre + 64);
      decode_floats(s, Separators{}, out.data(), out.size(), c);
      CAPTURE(t.s, pre);
      REQUIRE(c.bad == (t.want == kBad ? 1u : 0u));
      REQUIRE(c.too_wide == (t.want == kWide ? 1u : 0u));
      REQUIRE(c.rounded == (t.want == kRounded ? 1u : 0u));
      REQUIRE(c.parsed + c.bad == pre + 41);
      check(s, "range token in a mixed field");
    }
  }
}

TEST_CASE("decode_floats: locked-style uniform arrays, every shape and tail", "[floats]") {
  for (const char sep : string(kSeps))
    for (const char sg : {'\0', '-', '+', 'P', 'H'})
      for (unsigned a = 1; a <= 7; ++a)
        for (unsigned b = 0; b <= 7; ++b)
          for (const unsigned n : {1u, 3u, 7u, 8u, 15u, 16u, 17u, 33u, 100u}) {
            const string s = uniform(a, b, n, sg, sep);
            check(s, "uniform");
            check(s + sep, "uniform, trailing separator");
          }
}

TEST_CASE("decode_floats: mixed shapes at every window offset", "[floats]") {
  for (const char sep : string(kSeps))
    for (unsigned pre = 0; pre <= 40; ++pre) {
      string s(pre, '7');
      s.push_back(sep);
      for (unsigned i = 0; i < 40; ++i) {
        if (i) s.push_back(sep);
        s += number(1 + rng() % 4, 1 + rng() % 3);
      }
      check(s, "offset");
    }
}

TEST_CASE("decode_floats: random token soup", "[floats]") {
  for (unsigned round = 0; round < 3000; ++round) {
    string s;
    const unsigned n = 1 + rng() % 90;
    for (unsigned i = 0; i < n; ++i) {
      s += any_token();
      if (i + 1 < n || rng() % 2) s.push_back(kSeps[rng() % 2]);
      if (rng() % 11 == 0) s.push_back(kSeps[rng() % 2]);  // an empty token
    }
    check(s, "soup");
  }
}

// frugal: verifies REQ-059
// Waveform-style fields (P8): a sampled sine plus noise as signed integers (runs of equal width of a few tokens, signs flipping every
// half period), '~' or '^' separated, with the odd empty token, decimal, 8-digit or junk token mixed in; every length, so the lock
// pauses, the 8-token groups, the integer-only window and the scalar tails all see these shapes. Bit-identical to the reference.
TEST_CASE("decode_floats: waveform-style sampled integers", "[floats][wave]") {
  std::normal_distribution<double> noise(0.0, 5.0);
  for (unsigned round = 0; round < 1500; ++round) {
    const double amp = 5.0 + static_cast<double>(rng() % 4000) / 10.0, ph = static_cast<double>(rng() % 6283) / 1000.0;
    const char sep = kSeps[rng() % 2];
    const unsigned n = 1 + rng() % 400;
    const unsigned oddity = rng() % 4;  // 0: none, else one token in 40 on average is odd
    string s;
    for (unsigned i = 0; i < n; ++i) {
      string t = std::to_string(static_cast<int>(amp * std::sin(ph + i * 0.05) + noise(rng)));
      if (oddity && rng() % 40 == 0) {
        switch (rng() % 5) {
          case 0: t.clear(); break;                       // empty slot
          case 1: t = "12.5"; break;                      // a decimal
          case 2: t = "12345678"; break;                  // 8 digits, above 2^24
          case 3: t = "-" + t; break;                     // doubled sign: junk
          default: t = "1e5"; break;                      // exponent form: bad
        }
      }
      s += t;
      if (i + 1 < n || rng() % 2) s.push_back(sep);
    }
    check(s, "waveform");
  }
}

TEST_CASE("decode_floats: one bad token inside a decimal run", "[floats]") {
  for (const char* bad : {"1.2.3", "x.5", "5.x", "..", "1e", "12345.6789", "123456789", ".", "-", "1,5", "16777217", "0.16777217"})
    for (unsigned at = 0; at < 70; at += 3) {
      string s;
      for (unsigned i = 0; i < 70; ++i) {
        if (i) s.push_back('~');
        s += i == at ? string(bad) : number(2, 2);
      }
      check(s, "bad token");
    }
}

TEST_CASE("decode_floats: capacity limits", "[floats]") {
  const string s = uniform(2, 2, 100, 'H', '~');
  const Separators sp;
  for (const std::size_t cap : {0u, 1u, 7u, 8u, 9u, 15u, 16u, 17u, 31u, 32u, 33u, 99u, 100u, 101u}) check(s, sp, cap, "cap");
  // nothing at or past out + cap is written even when the window could store 16
  std::vector<float> out(64, 12345.f);
  NumberCounts c;
  const std::size_t n = decode_floats(s, sp, out.data(), 20, c);
  REQUIRE(n == 20);
  REQUIRE(c.parsed == 100);
  for (std::size_t k = 20; k < out.size(); ++k) REQUIRE(out[k] == 12345.f);
}

TEST_CASE("decode_floats: number characters as separators", "[floats]") {
  for (const char c : {'.', '+', '-', '5'}) {
    Separators sp;
    sp.rep = c;
    const string s = "1.5~2.5^3" + string(1, c) + "4.25" + string(1, c) + "-1" + string(1, c) + "+2.5" + string(1, c);
    check(s, sp, 16, "number-character separator");
  }
}

TEST_CASE("decode_floats: float(m) / 10^f equals the decimal's correctly rounded float", "[floats]") {
  // m up to 2^24 with 0..7 fraction digits, as text; a block of 64 tokens so the window path converts them
  const auto run = [](const std::vector<std::uint32_t>& ms, unsigned f) {
    for (std::size_t base = 0; base < ms.size(); base += 64) {
      string s;
      for (std::size_t i = base; i < ms.size() && i < base + 64; ++i) {
        string d = std::to_string(ms[i]);
        if (f) {
          if (d.size() <= f) d.insert(0, f + 1 - d.size(), '0');
          d.insert(d.size() - f, ".");
        }
        if (d.size() > 8) d.erase(0, 0);  // longer tokens exercise the decline path; still compared bit for bit
        if (i != base) s.push_back('~');
        s += d;
      }
      check(s, Separators{}, 64, "division identity");
    }
  };
  for (unsigned f = 0; f <= 7; ++f) {
    std::vector<std::uint32_t> ms;
    for (std::uint32_t m = 0; m < 20000; ++m) ms.push_back(m);
    for (std::uint32_t m = (1u << 24) - 3000; m <= (1u << 24) + 3000; ++m) ms.push_back(m);
    for (unsigned k = 0; k < 30000; ++k) ms.push_back(static_cast<std::uint32_t>(rng() % ((1u << 24) + 1)));
    run(ms, f);
  }
}

TEST_CASE("decode_floats: corrupted tokens inside locked decimal runs", "[floats]") {
  // fixed-width runs (every dot position of widths 3..8, no sign / '-' / per-token sign) with one token replaced at a time
  const std::vector<string> bad = {"x", "", "1", "12", "1.2.3", "..", "-", "9999999.9", "1e5", "ab.cd", "0", "-0.0", "+0.0", "5.", ".5"};
  for (unsigned L = 3; L <= 8; ++L)
    for (unsigned K = 1; K + 2 <= L; ++K)
      for (const char sg : {'\0', '-', 'P'}) {
        const unsigned a = K, b = L - 1 - K;  // digits before and after the dot (sign excluded)
        const unsigned a2 = sg ? a - 1 : a;
        if (a2 < 1) continue;
        for (unsigned at : {0u, 1u, 15u, 16u, 17u, 31u, 40u, 63u, 64u}) {
          std::vector<string> toks;
          for (unsigned i = 0; i < 70; ++i) {
            string t = number(a2, b);
            if (sg == 'P') t.insert(t.begin(), rng() % 2 ? '-' : '+');
            else if (sg) t.insert(t.begin(), sg);
            toks.push_back(t);
          }
          for (const string& x : bad) {
            auto v = toks;
            v[at] = x;
            string s;
            for (std::size_t i = 0; i < v.size(); ++i) s += (i ? "~" : "") + v[i];
            check(s, "locked decimal run with a bad token");
          }
          // a different length mid-way, and a flipped sign
          auto v = toks;
          v[at] = toks[at].substr(1);
          string s;
          for (std::size_t i = 0; i < v.size(); ++i) s += (i ? "~" : "") + v[i];
          check(s, "locked decimal run, shorter token");
        }
      }
}

// frugal: verifies REQ-059
TEST_CASE("decode_floats: integer-shape locks (K = 0), every length, sign mode and tail", "[floats][lock]") {
  // fixed-width integer arrays: digits 1..8 (8 unsigned digits can exceed 2^24: the lock must not take them), no sign / '-' / '+' / per-token
  // sign, leading zeros, -0, runs long enough to lock (>= 64 bytes), ending at every tail length
  for (const char sep : string(kSeps))
    for (const char sg : {'\0', '-', '+', 'P', 'H'})
      for (unsigned a = 1; a <= 9; ++a)
        for (const unsigned n : {15u, 16u, 17u, 31u, 32u, 33u, 50u, 97u}) {
          string s;
          for (unsigned i = 0; i < n; ++i) {
            if (i) s.push_back(sep);
            if (sg == 'P') s.push_back(rng() % 2 ? '-' : '+');
            else if (sg == 'H') {
              if (rng() % 2) s.push_back('-');
            } else if (sg) {
              s.push_back(sg);
            }
            string d;
            for (unsigned k = 0; k < a; ++k) d.push_back(static_cast<char>('0' + (rng() % 5 == 0 ? 0 : rng() % 10)));
            s += d;
          }
          check(s, "integer array");
          check(s + sep, "integer array, trailing separator");
        }
  string zeros;  // "-0" and "0" arrays: the sign of zero is part of the value
  for (unsigned i = 0; i < 80; ++i) zeros += (i ? "~" : "") + string(i % 2 ? "-0" : "+0");
  check(zeros, "signed zeros");
  string big;  // 8-digit integers around 2^24
  for (unsigned i = 0; i < 80; ++i) big += (i ? "~" : "") + std::to_string(16777210 + i % 12);
  check(big, "integers around 2^24");
}

// frugal: verifies REQ-059
TEST_CASE("decode_floats: locked shapes changing mid-field (integers and decimals)", "[floats][lock]") {
  for (unsigned round = 0; round < 1500; ++round) {
    string s;
    const char sep = kSeps[rng() % 2];
    const unsigned runs = 1 + rng() % 6;
    for (unsigned r = 0; r < runs; ++r) {
      const unsigned a = 1 + rng() % 5, b = rng() % 4 == 0 ? 0 : 1 + rng() % 3;
      const char sg = "\0\0-+PH"[rng() % 6];
      const unsigned n = 1 + rng() % 50;
      if (!s.empty()) s.push_back(sep);
      s += uniform(a, b, n, sg, sep);
    }
    check(s, "shape changes");
    if (rng() % 4 == 0) {  // the same with a random capacity
      const Separators sp;
      check(s, sp, rng() % 80, "shape changes, capacity");
    }
  }
}

// frugal: verifies REQ-059
// Uniform-width runs (16+ tokens, lock) alternating with variable-width runs (sniff) at every leading offset: run-to-sniff handoff and
// the lock prefilter on both outcomes; signed tokens and one decimal run.
TEST_CASE("decode_floats: uniform runs alternating with variable-width runs at every start offset", "[floats][lock]") {
  for (const char sep : string(kSeps))
    for (unsigned pre = 0; pre <= 15; ++pre)
      for (unsigned variant = 0; variant < 6; ++variant) {
        string s(pre, '7');
        const unsigned parts = 3 + variant % 3;
        for (unsigned p = 0; p < parts; ++p) {
          if (!s.empty()) s.push_back(sep);
          const bool uni = (p + variant) % 2 == 0;
          const bool dec = variant >= 3 && p == 2;
          const char sg = variant % 2 ? 'P' : (variant == 2 ? '-' : '\0');
          if (dec) {
            s += uniform(2, 2, 16 + rng() % 8, sg, sep);
          } else if (uni) {
            s += uniform(3 + rng() % 2, 0, 16 + rng() % 20, sg, sep);
          } else {
            const unsigned n = 5 + rng() % 25;
            for (unsigned i = 0; i < n; ++i) {
              if (i) s.push_back(sep);
              if (sg == 'P') s.push_back(rng() % 2 ? '-' : '+');
              s += number(1 + rng() % 4, 0);
            }
          }
        }
        check(s, "run/sniff handoff");
        check(s + sep, "run/sniff handoff, trailing separator");
      }
}

// Every tier decode_floats has in this build equals its scalar tier, bit for bit: values, counts and stored count, and for
// decode_floats_marked also bad_at and the empty count. Seeded uniform runs (lock), mixed tokens (window), empty and junk tokens
// and empty fields, in exact-size heap buffers.
// frugal: verifies ISS-307
TEST_CASE("decode_floats: every compiled tier equals the scalar tier", "[floats][tier]") {
  struct Out {
    std::size_t n, nm, empty;
    NumberCounts c, cm;
    std::vector<std::uint32_t> v, vm;
    std::vector<std::size_t> bad_at;
    bool operator==(const Out&) const = default;
  };
  const auto run = [](auto t, string_view s, std::size_t cap) {
    constexpr SimdTier T = decltype(t)::value;
    Out o{};
    const auto out = std::make_unique<float[]>(cap ? cap : 1);
    o.n = decode_floats<T>(s, Separators{}, out.get(), cap, o.c);
    for (std::size_t k = 0; k < o.n; ++k) o.v.push_back(bits(out[k]));
    o.nm = decode_floats_marked<T>(s, Separators{}, out.get(), cap, o.cm, o.bad_at, o.empty);
    for (std::size_t k = 0; k < o.nm; ++k) o.vm.push_back(bits(out[k]));
    return o;
  };
  std::mt19937_64 r(0x307F);
  for (int round = 0; round < 900; ++round) {
    string s;
    if (round == 0) {
      // the empty field
    } else if (round % 3 == 0) {
      s = uniform(static_cast<unsigned>(r() % 6), static_cast<unsigned>(r() % 4), 1 + static_cast<unsigned>(r() % 120), "\0-+PH"[r() % 5], "~^"[r() % 2]);
    } else {
      for (unsigned i = 0, n = static_cast<unsigned>(r() % 150); i < n; ++i) {
        if (i) s.push_back("~^"[r() % 2]);
        if (round % 3 == 2 && r() % 20 == 0) continue;  // an empty token
        s += any_token();
      }
    }
    const auto in = std::make_unique<char[]>(s.size() ? s.size() : 1);
    if (!s.empty()) std::memcpy(in.get(), s.data(), s.size());
    const string_view v(in.get(), s.size());
    const std::size_t cap = s.size() / 2 + 1;
    const Out want = run(std::integral_constant<SimdTier, SimdTier::scalar>{}, v, cap);
    detail::for_each_tier<detail::kF32Tiers>([&](auto t) {
      INFO("tier " << static_cast<unsigned>(decltype(t)::value) << " len " << s.size());
      REQUIRE(run(t, v, cap) == want);
    });
  }
}

namespace {
// The reference check (check) plus every compiled tier against the scalar tier: values, counts, bad_at and the empty count.
void check_tiers(string_view s, const char* what) {
  check(s, what);
  struct Out {
    std::size_t n, nm, empty;
    NumberCounts c, cm;
    std::vector<std::uint32_t> v, vm;
    std::vector<std::size_t> bad_at;
    bool operator==(const Out&) const = default;
  };
  const auto in = std::make_unique<char[]>(s.size() ? s.size() : 1);
  if (!s.empty()) std::memcpy(in.get(), s.data(), s.size());
  const string_view sv(in.get(), s.size());
  const std::size_t cap = s.size() / 2 + 1;
  const auto run = [&](auto t) {
    constexpr SimdTier T = decltype(t)::value;
    Out o{};
    const auto out = std::make_unique<float[]>(cap);
    o.n = decode_floats<T>(sv, Separators{}, out.get(), cap, o.c);
    for (std::size_t k = 0; k < o.n; ++k) o.v.push_back(bits(out[k]));
    o.nm = decode_floats_marked<T>(sv, Separators{}, out.get(), cap, o.cm, o.bad_at, o.empty);
    for (std::size_t k = 0; k < o.nm; ++k) o.vm.push_back(bits(out[k]));
    return o;
  };
  const Out want = run(std::integral_constant<SimdTier, SimdTier::scalar>{});
  detail::for_each_tier<detail::kF32Tiers>([&](auto t) {
    INFO(what << ": tier " << static_cast<unsigned>(decltype(t)::value) << " len " << s.size());
    REQUIRE(run(t) == want);
  });
}
// An integer token of `w` bytes (1..4, the sign included), random sign when signed.
string i4_token(unsigned w, bool sign) {
  string t;
  if (sign && w > 1 && rng() % 2) t.push_back(rng() % 4 == 0 ? '+' : '-');
  while (t.size() < w) t.push_back(static_cast<char>('0' + rng() % 10));
  return t;
}
}  // namespace

// frugal: verifies ISS-567
// The i4 window run with its 8-token cap and the field tail through the fused tiny loop: windows whose 32 bytes hold exactly 7, 8, 9, 15
// or 16 tokens (so a window ends exactly at, or is cut at, its 8th separator), tails of every length 1..39 after an i4 run (empty, junk,
// '+', decimals and exponents in the tail), extreme values and signs at the 8th and 9th token, each against the reference and every tier.
TEST_CASE("decode_floats: i4 windows capped at 8 tokens and the field tail", "[floats][i4]") {
  // fixed widths: w bytes + separator; 32 / (w + 1) tokens per window (16, 10, 8, 6) and mixed widths, every token count
  for (const char sep : string(kSeps))
    for (unsigned w = 0; w <= 4; ++w)
      for (unsigned n = 1; n <= 60; ++n) {
        string s;
        for (unsigned i = 0; i < n; ++i) {
          if (i) s.push_back(sep);
          s += i4_token(w ? w : 1 + static_cast<unsigned>(rng() % 4), true);
        }
        check_tiers(s, "i4 run");
        check_tiers(s + sep, "i4 run, trailing separator");
      }
  // tails of 1..39 bytes after an i4 run of 40..120 bytes: random tokens of every family, empties included
  for (unsigned tail = 1; tail <= 39; ++tail)
    for (unsigned rep = 0; rep < 12; ++rep) {
      string s;
      const std::size_t head = 40 + rng() % 81;
      while (s.size() < head) {
        if (!s.empty()) s.push_back('^');
        s += i4_token(1 + static_cast<unsigned>(rng() % 4), true);
      }
      string t;
      while (t.size() < tail) {
        if (!t.empty() || rng() % 2) t.push_back(kSeps[rng() % 2]);
        if (rng() % 10 == 0) continue;  // an empty token
        t += rep % 3 == 0 ? any_token() : i4_token(1 + static_cast<unsigned>(rng() % 4), true);
      }
      t.resize(tail);
      check_tiers(s + "~" + t, "i4 run and a tail");
    }
  // values and signs at the cap: the 8th / 9th token extreme, at every token width before it
  for (const char* x : {"9999", "-999", "+999", "-0", "+0", "0", "-9", "+9"})
    for (unsigned at = 6; at <= 10; ++at)
      for (unsigned w = 1; w <= 3; ++w) {
        string s;
        for (unsigned i = 0; i < 40; ++i) {
          if (i) s.push_back('~');
          s += i == at || i == at + 8 ? string(x) : i4_token(w, w > 1);
        }
        check_tiers(s, "value at the cap");
      }
}
