// decode_ints (REQ-048, DES-028): typed integer decode for int16_t, uint16_t, int32_t and uint32_t against an independent
// reference (split on rep/comp, skip empty tokens, plain [+-]digits that fits the type is stored, everything else is bad).
// Inputs go into exact-size heap buffers and outputs into exact-size arrays, so a read past the input or a write past the
// capacity is an ASan finding; a canary array checks that nothing past `cap` is touched with a larger buffer.
// Covered: boundaries, junk and decimals, locked uniform arrays (every length 1..8, no sign / '-' / '+', every tail size),
// corrupted tokens inside locked arrays (a bad digit, a flipped sign, a different length, an empty token), capacity limits,
// number characters as separators, random token soup.
#include <catch2/catch_template_test_macros.hpp>
#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <bit>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <limits>
#include <memory>
#include <random>
#include <string>
#include <vector>

#include "hl7core/parse/parsers/text.hpp"

using namespace hl7core;
using std::string;
using std::string_view;

namespace {

template <class I>
struct Ref {
  std::vector<I> v;
  IntCount c;
};

// Independent reference: tokens are cut at rep or comp, empty ones skipped; a token is [+-]digits{1,} that fits I.
template <class I>
Ref<I> reference(string_view s, const Separators& sp) {
  Ref<I> r;
  std::size_t i = 0;
  while (i < s.size()) {
    if (s[i] == sp.rep || s[i] == sp.comp) {
      ++i;
      continue;
    }
    std::size_t e = i;
    while (e < s.size() && s[e] != sp.rep && s[e] != sp.comp) ++e;
    string_view t = s.substr(i, e - i);
    i = e;
    bool neg = false, ok = true;
    if (t[0] == '-' || t[0] == '+') {
      neg = t[0] == '-';
      t.remove_prefix(1);
      ok = !t.empty();
    }
    unsigned long long m = 0;
    for (const char ch : t) {
      if (ch < '0' || ch > '9') {
        ok = false;
        break;
      }
      if (m < (1ull << 50)) m = m * 10 + static_cast<unsigned>(ch - '0');  // saturates far above every supported range
    }
    if (ok) {
      const long long v = neg ? -static_cast<long long>(m) : static_cast<long long>(m);
      ok = v >= static_cast<long long>(std::numeric_limits<I>::min()) && v <= static_cast<long long>(std::numeric_limits<I>::max());
      if (ok) r.v.push_back(static_cast<I>(v));
    }
    if (ok) ++r.c.parsed;
    else ++r.c.bad;
  }
  return r;
}

// frugal: verifies REQ-048
// Runs decode_ints on an exact-size copy of `s` with an exact-size output of `cap` values and compares with the reference.
template <class I>
void check(string_view s, const Separators& sp, std::size_t cap, const char* what) {
  const auto in = std::make_unique<char[]>(s.size() ? s.size() : 1);
  if (!s.empty()) std::memcpy(in.get(), s.data(), s.size());
  const Ref<I> ref = reference<I>(string_view(in.get(), s.size()), sp);
  const auto out = std::make_unique<I[]>(cap ? cap : 1);
  IntCount c;
  const std::size_t n = decode_ints<I>(string_view(in.get(), s.size()), sp, out.get(), cap, c);
  const std::size_t want = std::min(cap, ref.v.size());
  bool same = n == want && c.parsed == ref.c.parsed && c.bad == ref.c.bad;
  for (std::size_t k = 0; same && k < n; ++k) same = out[k] == ref.v[k];
  if (!same) {
    std::fprintf(stderr, "decode_ints mismatch (%s): len %zu cap %zu stored %zu/%zu parsed %zu/%zu bad %zu/%zu\n", what, s.size(), cap, n, want,
                 c.parsed, ref.c.parsed, c.bad, ref.c.bad);
    std::fprintf(stderr, "  input: %.200s\n", string(s).c_str());
  }
  REQUIRE(same);
}
template <class I>
void check(string_view s, const char* what) {
  const Separators sp;
  check<I>(s, sp, reference<I>(s, sp).v.size() + 3, what);
  check<I>(s, sp, reference<I>(s, sp).v.size(), what);
}

constexpr const char* kSeps = "~^";
std::mt19937_64 rng(0x1D7E5);

// n tokens of digit count nd (a sign byte first when sg), values random over the digit range, separated by `sep`.
string uniform(unsigned nd, unsigned n, char sg, char sep) {
  string s;
  for (unsigned i = 0; i < n; ++i) {
    if (i) s.push_back(sep);
    if (sg) s.push_back(sg == 'P' ? (rng() % 2 ? '-' : '+') : sg);  // 'P': a '+' or '-' per token (fixed width)
    for (unsigned k = 0; k < nd; ++k) s.push_back(static_cast<char>('0' + (k == 0 && nd > 1 ? 1 + rng() % 9 : rng() % 10)));
  }
  return s;
}

}  // namespace

TEMPLATE_TEST_CASE("decode_ints: boundaries, junk and scalar tier", "[ints]", std::int16_t, std::uint16_t, std::int32_t, std::uint32_t) {
  using I = TestType;
  const long long lo = std::numeric_limits<I>::min(), hi = std::numeric_limits<I>::max();
  std::vector<string> toks = {"0", "-0", "+0", "+5", "-5", "5", "007", "-007", "000000000000000000012", "-000000000000000000012", "1.0", "1.", ".5", "-.5",
                              "1e3", "1E3", "0x10", "abc", "-", "+", "--5", "+-5", "5-", "5+", "1 2", "١٢"};
  for (const long long v : {lo, lo + 1, lo - 1, hi, hi - 1, hi + 1, hi + 100000LL, lo - 100000LL, 32767LL, 32768LL, -32768LL, -32769LL, 65535LL, 65536LL,
                            2147483647LL, 2147483648LL, -2147483648LL, -2147483649LL, 4294967295LL, 4294967296LL, 99999999999LL, -99999999999LL})
    toks.push_back(std::to_string(v));
  string all;
  for (const string& t : toks) {
    check<I>(t, "single token");
    all += t + (all.size() % 2 ? '~' : '^');
  }
  check<I>(all, "all boundary tokens");
  check<I>("", "empty");
  check<I>("~", "one separator");
  check<I>("~~^^~", "only separators");
  check<I>("1~~~2^^^3~", "empty tokens");
}

TEMPLATE_TEST_CASE("decode_ints: locked uniform arrays, every shape and tail", "[ints]", std::int16_t, std::uint16_t, std::int32_t, std::uint32_t) {
  using I = TestType;
  for (const char sep : string(kSeps))
    for (const char sg : {'\0', '-', '+', 'P'})
      for (unsigned nd = 1; nd <= 9; ++nd)
        for (const unsigned n : {1u, 3u, 7u, 8u, 15u, 16u, 17u, 31u, 32u, 33u, 47u, 48u, 49u, 100u, 257u}) {
          const string s = uniform(nd, n, sg, sep);
          check<I>(s, "uniform");
          check<I>(s + sep, "uniform, trailing separator");
        }
}

TEMPLATE_TEST_CASE("decode_ints: corrupted tokens inside locked arrays", "[ints]", std::int16_t, std::uint16_t, std::int32_t, std::uint32_t) {
  using I = TestType;
  for (int round = 0; round < 400; ++round) {
    const unsigned nd = 1 + rng() % 8, n = 20 + rng() % 120;
    const char sg = "\0-+P"[rng() % 4];
    const char sep = kSeps[rng() % 2];
    string s = uniform(nd, n, sg, sep);
    for (unsigned k = 1 + rng() % 4; k; --k) {
      const std::size_t at = rng() % s.size();
      switch (rng() % 7) {
        case 0: s[at] = 'x'; break;                                   // a bad byte
        case 1: s[at] = s[at] == '-' ? '+' : (s[at] == '+' ? '-' : s[at]); break;  // a flipped sign
        case 2: s.insert(at, 1, static_cast<char>('0' + rng() % 10)); break;        // a token one byte longer
        case 3: s.erase(at, 1); break;                                // a token one byte shorter (or a merged pair)
        case 4: s[at] = s[at] == '~' ? '^' : (s[at] == '^' ? '~' : s[at]); break;   // the other separator
        case 5: s.insert(at, 1, sep); break;                          // an empty token or a split token
        default: s[at] = '.'; break;                                  // a decimal point
      }
    }
    check<I>(s, "corrupted");
  }
}

TEMPLATE_TEST_CASE("decode_ints: out-of-range values inside locked blocks", "[ints]", std::int16_t, std::uint16_t, std::int32_t, std::uint32_t) {
  using I = TestType;
  // 5-digit and 8-digit shapes: some blocks of 16 hold values the type cannot, the stride stays valid
  for (const unsigned nd : {4u, 5u, 6u, 8u})
    for (const char sg : {'\0', '-', '+', 'P'}) {
      string s;
      for (unsigned i = 0; i < 200; ++i) {
        if (i) s.push_back('~');
        if (sg) s.push_back(sg == 'P' ? (rng() % 2 ? '-' : '+') : sg);
        const bool big = (i / 16) % 3 == 1 && i % 5 == 0;  // a few out-of-range values in some blocks only
        for (unsigned k = 0; k < nd; ++k) s.push_back(big ? '9' : static_cast<char>('0' + (k == 0 ? 1 : rng() % 3)));
      }
      check<I>(s, "range blocks");
    }
}

TEMPLATE_TEST_CASE("decode_ints: capacity limits and no write past capacity", "[ints]", std::int16_t, std::uint16_t, std::int32_t, std::uint32_t) {
  using I = TestType;
  const Separators sp;
  for (const unsigned nd : {2u, 5u, 7u}) {
    const string s = uniform(nd, 300, '\0', '~');
    const std::size_t total = reference<I>(s, sp).v.size();
    for (const std::size_t cap : {std::size_t{0}, std::size_t{1}, std::size_t{15}, std::size_t{16}, std::size_t{17}, std::size_t{31}, std::size_t{32},
                                  std::size_t{100}, total > 0 ? total - 1 : 0, total, total + 1, total + 40})
      check<I>(s, sp, cap, "capacity");
    // canary: a buffer larger than cap must be untouched past cap
    std::vector<I> buf(total + 64, static_cast<I>(0x5A5A));
    IntCount c;
    const std::size_t cap = 37;
    decode_ints<I>(s, sp, buf.data(), cap, c);
    for (std::size_t k = cap; k < buf.size(); ++k) REQUIRE(buf[k] == static_cast<I>(0x5A5A));
  }
}

TEMPLATE_TEST_CASE("decode_ints: number characters as separators and other separators", "[ints]", std::int16_t, std::uint16_t, std::int32_t, std::uint32_t) {
  using I = TestType;
  for (const char rep : {'~', '.', '-', '5', '+'})
    for (const char comp : {'^', '.', '3', '|'}) {
      if (rep == comp) continue;
      Separators sp;
      sp.rep = rep;
      sp.comp = comp;
      string s;
      for (unsigned i = 0; i < 90; ++i) {
        if (i) s.push_back(i % 2 ? rep : comp);
        s += std::to_string(rng() % 100000);
      }
      check<I>(s, sp, 200, "other separators");
    }
}

TEMPLATE_TEST_CASE("decode_ints: random token soup", "[ints]", std::int16_t, std::uint16_t, std::int32_t, std::uint32_t) {
  using I = TestType;
  static const char alphabet[] = "0123456789012345678901234567890123456789-+.eE ~^~^x";
  for (int round = 0; round < 600; ++round) {
    string s;
    const std::size_t len = rng() % 400;
    for (std::size_t k = 0; k < len; ++k) s.push_back(alphabet[rng() % (sizeof alphabet - 1)]);
    check<I>(s, "soup");
  }
}

TEMPLATE_TEST_CASE("decode_ints: mixed lengths and signs (typed window path)", "[ints]", std::int16_t, std::uint16_t, std::int32_t, std::uint32_t) {
  using I = TestType;
  static const char* edge[] = {"32767", "32768", "-32768", "-32769", "65535", "65536", "0", "-0", "+0", "9", "-9", "99999999", "-99999999", "2147483647",
                               "2147483648", "4294967295", "4294967296", "12345678", "-1234567", "100000"};
  for (int round = 0; round < 500; ++round) {
    const unsigned maxd = 1 + rng() % 8, n = 30 + rng() % 250;
    const bool tidy = round % 3 != 0;  // tidy: valid tokens only; otherwise a few empty / junk tokens
    string s;
    for (unsigned i = 0; i < n; ++i) {
      if (i) s.push_back(kSeps[rng() % 2]);
      if (!tidy && rng() % 40 == 0) continue;                            // an empty token
      if (!tidy && rng() % 40 == 1) { s += rng() % 2 ? "1.5" : "xyz"; continue; }  // junk
      if (rng() % 12 == 0) { s += edge[rng() % (sizeof edge / sizeof *edge)]; continue; }
      const unsigned nd = 1 + rng() % maxd;
      const unsigned sg = rng() % 5;
      if (sg == 0) s.push_back('-');
      else if (sg == 1) s.push_back('+');
      for (unsigned k = 0; k < nd; ++k) s.push_back(static_cast<char>('0' + (k == 0 && nd > 1 ? 1 + rng() % 9 : rng() % 10)));
    }
    check<I>(s, "mixed window");
  }
}

// Every tier decode_ints has in this build equals its scalar tier (values, counts, stored count) on seeded inputs that reach the
// lock (uniform arrays), the typed window (mixed lengths) and the token loop (soup), in exact-size heap buffers.
// frugal: verifies ISS-307
TEMPLATE_TEST_CASE("decode_ints: every compiled tier equals the scalar tier", "[ints][tier]", std::int16_t, std::uint16_t, std::int32_t,
                   std::uint32_t) {
  using I = TestType;
  std::mt19937_64 r(0x307);
  static const char alphabet[] = "0123456789012345678901234567890123456789-+.eE ~^~^x";
  std::size_t tiers = 0;
  for (int round = 0; round < 900; ++round) {
    string s;
    if (round % 3 == 0) {
      s = uniform(1 + static_cast<unsigned>(r() % 8), 1 + static_cast<unsigned>(r() % 120), "\0-+P"[r() % 4], kSeps[r() % 2]);
    } else if (round % 3 == 1) {
      for (unsigned i = 0, n = 20 + static_cast<unsigned>(r() % 200); i < n; ++i) {
        if (i) s.push_back(kSeps[r() % 2]);
        if (r() % 30 == 0) continue;
        if (r() % 5 == 0) s.push_back('-');
        for (unsigned k = 0, nd = 1 + static_cast<unsigned>(r() % 9); k < nd; ++k) s.push_back(static_cast<char>('0' + r() % 10));
      }
    } else {
      for (std::size_t k = 0, len = r() % 400; k < len; ++k) s.push_back(alphabet[r() % (sizeof alphabet - 1)]);
    }
    const auto in = std::make_unique<char[]>(s.size() ? s.size() : 1);
    if (!s.empty()) std::memcpy(in.get(), s.data(), s.size());
    const string_view v(in.get(), s.size());
    const std::size_t cap = s.size() / 2 + 1;
    const auto want = std::make_unique<I[]>(cap);
    IntCount cw;
    const std::size_t nw = decode_ints<I, SimdTier::scalar>(v, Separators{}, want.get(), cap, cw);
    tiers = 0;
    detail::for_each_tier<detail::kIntsTiers>([&](auto t) {
      ++tiers;
      const auto got = std::make_unique<I[]>(cap);
      IntCount cg;
      const std::size_t ng = decode_ints<I, decltype(t)::value>(v, Separators{}, got.get(), cap, cg);
      bool same = ng == nw && cg.parsed == cw.parsed && cg.bad == cw.bad;
      for (std::size_t k = 0; same && k < ng; ++k) same = got[k] == want[k];
      if (!same) std::fprintf(stderr, "decode_ints tier %u differs: len %zu\n", static_cast<unsigned>(decltype(t)::value), s.size());
      REQUIRE(same);
    });
  }
  CHECK(tiers == static_cast<std::size_t>(std::popcount(detail::kIntsTiers)));
}
