// Tiny fields (REQ-050, DES-027): numeric fields under 16 bytes through for_each_number_f64 / decode_numbers_f64 (double), decode_ints (int16, uint16,
// int32, uint32) and decode_floats, against independent references (split on rep/comp, skip empty tokens, per-token parse). Every input
// goes into an exact-size heap buffer, so a read past the field is an ASan finding in the asan presets. Exhaustive: every string of
// length 1..5 over a 10-character alphabet (digits, signs, dot, both separators, junk, exponent); random strings of length 6..15 over the same
// alphabet; plus typical fields (98.6, -0.85, 142, 12~34, ...) at every length from 1 to 40 with the field placed at every offset of a longer text.
#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <cerrno>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <memory>
#include <random>
#include <string>
#include <vector>

#include "hl7core/parse/dispatch/engines/registry.hpp"
#include "hl7core/parse/parsers/text.hpp"

using namespace hl7core;
using std::string;
using std::string_view;

namespace {

const Separators kSp;

std::vector<string_view> tokens(string_view s) {
  std::vector<string_view> v;
  std::size_t i = 0;
  while (i < s.size()) {
    if (s[i] == kSp.rep || s[i] == kSp.comp) {
      ++i;
      continue;
    }
    std::size_t e = i;
    while (e < s.size() && s[e] != kSp.rep && s[e] != kSp.comp) ++e;
    v.push_back(s.substr(i, e - i));
    i = e;
  }
  return v;
}

bool dig(char c) { return c >= '0' && c <= '9'; }

// [+-]digits{1,} that fits I
template <class I>
bool ref_int(string_view t, I& v) {
  bool neg = false;
  if (t[0] == '-' || t[0] == '+') {
    neg = t[0] == '-';
    t.remove_prefix(1);
    if (t.empty()) return false;
  }
  unsigned long long m = 0;
  for (const char c : t) {
    if (!dig(c)) return false;
    if (m < (1ull << 50)) m = m * 10 + static_cast<unsigned>(c - '0');
  }
  const long long x = neg ? -static_cast<long long>(m) : static_cast<long long>(m);
  if (x < static_cast<long long>(std::numeric_limits<I>::min()) || x > static_cast<long long>(std::numeric_limits<I>::max())) return false;
  v = static_cast<I>(x);
  return true;
}

std::uint64_t bits(double d) {
  std::uint64_t u;
  std::memcpy(&u, &d, 8);
  return u;
}
std::uint32_t bits(float f) {
  std::uint32_t u;
  std::memcpy(&u, &f, 4);
  return u;
}

template <class T>
void fail(const char* api, string_view s, const char* what, std::size_t got, std::size_t want, T extra = T{}) {
  std::fprintf(stderr, "tiny field mismatch (%s, %s): '%.40s' len %zu got %zu want %zu\n", api, what, string(s).c_str(), s.size(), got, want);
  (void)extra;
}

// frugal: verifies REQ-050
// One field through every API on an exact-size copy; capacities: all, and 1 (stored prefix and whole-text counts).
void check_field(string_view in) {
  const auto buf = std::make_unique<char[]>(in.size() ? in.size() : 1);   // GCC 13 -Wstringop-overflow on size 0
  if (!in.empty()) std::memcpy(buf.get(), in.data(), in.size());
  const string_view s(buf.get(), in.size());
  const std::vector<string_view> tk = tokens(s);

  for (const std::size_t cap : {std::size_t{16}, std::size_t{1}}) {
    {  // double: for_each_number_split is the reference
      std::vector<double> want;
      std::size_t bad = 0;
      for (const string_view t : tk) {
        double v;
        if (parse_double(t, v)) want.push_back(v);
        else ++bad;
      }
      std::vector<double> cb;
      const NumberCounts c1 = for_each_number_f64(s, kSp, [&](double v) { cb.push_back(v); });
      const auto out = std::make_unique<double[]>(cap);
      NumberCounts c2;
      const std::size_t n = decode_numbers_f64(s, kSp, out.get(), cap, c2);
      bool same = c1.parsed == want.size() && c1.bad == bad && cb.size() == want.size() && c2.parsed == want.size() && c2.bad == bad &&
                  n == std::min(cap, want.size());
      for (std::size_t k = 0; same && k < want.size(); ++k) same = bits(cb[k]) == bits(want[k]);
      for (std::size_t k = 0; same && k < n; ++k) same = bits(out[k]) == bits(want[k]);
      if (!same) fail<int>("double", s, "values or counts", n, want.size());
      REQUIRE(same);
    }
    {  // float
      std::vector<float> want;
      std::size_t bad = 0, wide = 0;   // D2 range rules: detail::ref_f32 is the reference (REQ-059); too_wide tokens are stored (nearest float) and counted
      for (const string_view t : tk) {
        const auto r = detail::ref_f32(t);
        if (r.verdict == Verdict::ok) want.push_back(r.value);
        else if (r.verdict == Verdict::too_wide) want.push_back(r.value), ++wide;
        else ++bad;
      }
      const auto out = std::make_unique<float[]>(cap);
      NumberCounts c;
      const std::size_t n = decode_floats(s, kSp, out.get(), cap, c);
      bool same = c.parsed == want.size() && c.bad == bad && c.too_wide == wide && n == std::min(cap, want.size());
      for (std::size_t k = 0; same && k < n; ++k) same = bits(out[k]) == bits(want[k]);
      if (!same) fail<int>("float", s, "values or counts", n, want.size());
      REQUIRE(same);
    }
  }
  const auto ints = [&](auto tag) {
    using I = decltype(tag);
    std::vector<I> want;
    std::size_t bad = 0;
    for (const string_view t : tk) {
      I v;
      if (ref_int<I>(t, v)) want.push_back(v);
      else ++bad;
    }
    for (const std::size_t cap : {std::size_t{16}, std::size_t{1}}) {
      const auto out = std::make_unique<I[]>(cap);
      IntCount c;
      const std::size_t n = decode_ints<I>(s, kSp, out.get(), cap, c);
      bool same = c.parsed == want.size() && c.bad == bad && n == std::min(cap, want.size());
      for (std::size_t k = 0; same && k < n; ++k) same = out[k] == want[k];
      if (!same) fail<int>("int", s, "values or counts", n, want.size());
      REQUIRE(same);
    }
  };
  ints(std::int16_t{});
  ints(std::uint16_t{});
  ints(std::int32_t{});
  ints(std::uint32_t{});
}

constexpr const char kAlpha[] = {'0', '1', '9', '-', '+', '.', '~', '^', 'x', 'e'};

}  // namespace

TEST_CASE("tiny fields: every string of length 1..5 over the alphabet", "[tiny]") {
  string s;
  for (unsigned len = 1; len <= 5; ++len) {
    std::size_t total = 1;
    for (unsigned i = 0; i < len; ++i) total *= sizeof kAlpha;
    for (std::size_t k = 0; k < total; ++k) {
      s.assign(len, '0');
      std::size_t x = k;
      for (unsigned i = 0; i < len; ++i, x /= sizeof kAlpha) s[i] = kAlpha[x % sizeof kAlpha];
      check_field(s);
    }
  }
}

TEST_CASE("tiny fields: random strings of length 6..15", "[tiny]") {
  std::mt19937_64 g(0x71A7F1E1D);
  for (unsigned round = 0; round < 60000; ++round) {
    const unsigned len = 6 + g() % 10;
    string s(len, '0');
    // mostly digits so that real tokens form, with separators, dots and signs sprinkled in
    for (char& c : s) c = g() % 3 ? static_cast<char>('0' + g() % 10) : kAlpha[g() % sizeof kAlpha];
    check_field(s);
  }
}

// frugal: verifies REQ-050
// The single-token fast path (ISS-091, fields of 1..8 bytes) is taken only when rep and comp are not number characters: with a sign, a dot
// or a digit as a separator, and at capacity 0, decode_floats must still equal the token loop (floats_tiny) in values and all counts.
TEST_CASE("tiny fields: single-token fast path vs the token loop, number-character separators and capacity 0", "[tiny]") {
  const char kSeps[][2] = {{'~', '^'}, {'.', '^'}, {'~', '-'}, {'+', '^'}, {'~', '5'}, {'.', '-'}};
  constexpr const char kA[] = {'0', '5', '9', '-', '+', '.', '~', '^'};
  std::vector<string> fields = {"98.6", "-0.85", "12.345", "1234567.8", "16777216", "16777217", "99999999", "+.5", "-0", "5.", "1.2.3"};
  for (unsigned len = 1; len <= 4; ++len) {
    std::size_t total = 1;
    for (unsigned i = 0; i < len; ++i) total *= sizeof kA;
    for (std::size_t k = 0; k < total; ++k) {
      string s(len, '0');
      std::size_t x = k;
      for (unsigned i = 0; i < len; ++i, x /= sizeof kA) s[i] = kA[x % sizeof kA];
      fields.push_back(s);
    }
  }
  for (const auto& sp2 : kSeps) {
    Separators sp;
    sp.rep = sp2[0];
    sp.comp = sp2[1];
    for (const string& f : fields) {
      const auto buf = std::make_unique<char[]>(f.size());
      std::memcpy(buf.get(), f.data(), f.size());
      for (const std::size_t cap : {std::size_t{4}, std::size_t{1}, std::size_t{0}}) {
        float got[4] = {}, want[4] = {};
        NumberCounts cg, cw;
        const std::size_t ng = decode_floats(string_view(buf.get(), f.size()), sp, got, cap, cg);
        const std::size_t nw = detail::floats_tiny(buf.get(), buf.get() + f.size(), sp.rep, sp.comp, want, cap, cw);
        bool same = ng == nw && cg.parsed == cw.parsed && cg.bad == cw.bad && cg.rounded == cw.rounded && cg.too_wide == cw.too_wide;
        for (std::size_t k = 0; same && k < ng; ++k) same = bits(got[k]) == bits(want[k]);
        if (!same) fail<int>("float fast path", f, "values or counts", ng, nw);
        REQUIRE(same);
      }
    }
  }
}

TEST_CASE("tiny fields: typical fields at every length and offset", "[tiny]") {
  const std::vector<string> fields = {"7", "142", "-12", "98.6", "-0.85", "12.345", "123456", "1234567.8", "16777216", "16777217", "99999999.9",
                                     "12~34", "1.5^2.5", "7~8~9", "1~2~3~4~5~6~7~8", "-1~+2~-3~+4~-5", "0.1~0.2~0.3~0.4", "abc", "1e5", "1.2.3",
                                     "12~", "~12", "~~12~~", "-", "+", ".", "0", "-0", "-0.0"};
  for (const string& f : fields) check_field(f);
  // the field as the head of a longer text at every length 1..40 (the longer text takes the window and lock paths for 16+ bytes)
  for (const string& f : fields)
    for (unsigned len = 1; len <= 40; ++len) {
      string s;
      while (s.size() < len) s += (s.empty() ? "" : "~") + f;
      s.resize(len);
      check_field(s);
    }
}
