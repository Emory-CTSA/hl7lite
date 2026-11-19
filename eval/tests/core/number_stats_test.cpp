// Shape counters of the number decode (REQ-049): built in its own executable with HL7CORE_NUMBER_STATS=1 (the
// counters change the inline code of text.hpp, so they must not share a binary with the default build). On synthetic
// fields only: every non-empty token is counted in exactly one tok_* field, so the sum equals parsed + bad, for
// for_each_number_f64, decode_numbers_f64 and every explicit window variant; uniform runs lock on AVX2 builds.
#include <catch2/catch_test_macros.hpp>

#include <cstdint>
#include <cstdio>
#include <random>
#include <string>
#include <vector>

#include "hl7core/parse/parsers/text.hpp"

using namespace hl7core;
using std::string;

namespace {

std::uint64_t token_sum(const NumberStats& s) {
  std::uint64_t n = s.tok_split + s.tok_general + s.tok_w16 + s.tok_single32 + s.tok_walk;
  for (const std::uint64_t v : s.tok_stride) n += v;
  for (const std::uint64_t v : s.tok_lock) n += v;
  for (const std::uint64_t v : s.tok_lock8) n += v;
  return n + s.tok_dlock;
}

std::uint64_t lock_sum(const NumberStats& s) {
  std::uint64_t n = 0;
  for (const std::uint64_t v : s.tok_lock) n += v;
  for (const std::uint64_t v : s.tok_lock8) n += v;
  return n;
}

string digits(std::mt19937_64& g, unsigned n) {
  string o;
  for (unsigned i = 0; i < n; ++i) o.push_back(static_cast<char>('0' + (i == 0 ? 1 + g() % 9 : g() % 10)));
  return o;
}

// Fields of several kinds: uniform runs (every L, signs), mixed lengths, decimals, junk, empty tokens, short fields.
std::vector<string> fields(std::mt19937_64& g, char sep) {
  std::vector<string> v;
  for (unsigned L = 1; L <= 8; ++L)
    for (const unsigned n : {1u, 5u, 9u, 40u, 333u}) {
      string s;
      for (unsigned i = 0; i < n; ++i) s += (i ? string(1, sep) : "") + (L > 1 && i % 2 ? "-" + digits(g, L - 1) : digits(g, L));
      v.push_back(s);
      string u;
      for (unsigned i = 0; i < n; ++i) u += (i ? string(1, sep) : "") + digits(g, L);
      v.push_back(u);
    }
  const char* junk[] = {"1.5", "abc", "", "-", "123456789012", "1e5", "+7", "-0", "0.25"};
  for (unsigned f = 0; f < 300; ++f) {
    string s;
    for (unsigned i = 0, n = g() % 120; i < n; ++i) {
      if (i) s.push_back(g() % 8 ? sep : '^');
      s += g() % 6 ? digits(g, 1 + g() % 8) : junk[g() % (sizeof junk / sizeof *junk)];
    }
    v.push_back(s);
  }
  return v;
}

template <detail::NumWin W>
NumberCounts walk(const string& s, const Separators& sp) {
  auto f = [](double) {};
  detail::CallSink<decltype(f)> sink{f};
  return detail::number_walk_as<W>(s, sp, sink);
}

}  // namespace

// frugal: verifies REQ-049
// frugal: verifies DES-026
TEST_CASE("number stats: token counts sum to parsed + bad") {
  STATIC_REQUIRE(kNumberStats);
  std::mt19937_64 g(0x57A75001u);
  Separators sp;
  std::vector<double> out(4096);
  std::uint64_t locked = 0, total = 0;
  for (const char sep : {'~', '^', '-'}) {  // '-' as a separator: the split path
    Separators x = sp;
    if (sep == '-') x.comp = '-';
    for (const string& s : fields(g, sep == '-' ? '~' : sep)) {
      const auto check = [&](NumberCounts c) {
        const NumberStats& st = number_stats();
        CHECK(token_sum(st) == c.parsed + c.bad);
        total += token_sum(st);
        locked += lock_sum(st);
        number_stats_reset();
      };
      number_stats_reset();
      check(for_each_number_f64(s, x, [](double) {}));
      NumberCounts c;
      decode_numbers_f64(s, x, out.data(), out.size(), c);
      check(c);
      check(walk<detail::NumWin::scalar>(s, x));
      check(walk<detail::NumWin::w16>(s, x));
      check(walk<detail::NumWin::w32>(s, x));
      check(walk<detail::NumWin::lock4>(s, x));
      check(walk<detail::NumWin::lock8>(s, x));
    }
  }
  if constexpr (detail::kNumWinMax == detail::NumWin::lock8) CHECK(locked > 0);  // AVX2: uniform runs lock
  std::printf("number_stats tokens=%llu locked=%llu\n", static_cast<unsigned long long>(total),
              static_cast<unsigned long long>(locked));
}

// Fixed-width decimals lock on AVX2 builds (REQ-043, DES-029): no sign, a constant '-', and a '+'/'-' per token; every token is counted once, in
// both sinks, and a run that stops (a deviating token) is taken up again.
// frugal: verifies REQ-043
// frugal: verifies REQ-049
TEST_CASE("number stats: decode_numbers locks fixed-width decimals") {
  std::mt19937_64 g(0x57A75007u);
  const Separators sp;
  std::vector<double> out(4096);
  for (const char mode : {'n', '-', 'P'}) {
    string s;
    for (unsigned i = 0; i < 600; ++i) {
      if (i) s.push_back('~');
      if (mode == '-') s.push_back('-');
      else if (mode == 'P') s.push_back(g() % 2 ? '-' : '+');
      s += i == 300 ? "7" : std::to_string(1 + g() % 9) + "." + std::to_string(100 + g() % 900);
    }
    NumberCounts c;
    number_stats_reset();
    decode_numbers_f64(s, sp, out.data(), out.size(), c);
    CHECK(c.parsed == 600);
    CHECK(token_sum(number_stats()) == c.parsed + c.bad);
#if HL7CORE_NUMBER_WINDOW32
    CHECK(number_stats().tok_dlock >= 500);
    CHECK(number_stats().locks >= 2);  // the deviating token ends the first run; the second is locked again
#endif
    number_stats_reset();
    c = for_each_number_f64(s, sp, [](double) {});
    CHECK(token_sum(number_stats()) == c.parsed + c.bad);
#if HL7CORE_NUMBER_WINDOW32
    CHECK(number_stats().tok_dlock >= 500);
#endif
  }
  number_stats_reset();
}

// decode_ints (REQ-048, REQ-049): every non-empty token is counted once, as a locked-kernel token or a scalar-tier token.
TEST_CASE("number stats: decode_ints tokens are counted once") {
  std::mt19937_64 g(0x57A75002u);
  const Separators sp;
  std::vector<std::int32_t> out32(4096);
  std::vector<std::uint16_t> out16(4096);
  std::uint64_t locked = 0, windowed = 0, total = 0;
  for (const char sep : {'~', '^'})
    for (const string& s : fields(g, sep)) {
      IntCount c;
      number_stats_reset();
      decode_ints<std::int32_t>(s, sp, out32.data(), out32.size(), c);
      CHECK(number_stats().ints_lock_tok + number_stats().ints_window_tok + number_stats().ints_scalar_tok == c.parsed + c.bad);
      locked += number_stats().ints_lock_tok;
      windowed += number_stats().ints_window_tok;
      total += c.parsed + c.bad;
      number_stats_reset();
      decode_ints<std::uint16_t>(s, sp, out16.data(), out16.size(), c);
      CHECK(number_stats().ints_lock_tok + number_stats().ints_window_tok + number_stats().ints_scalar_tok == c.parsed + c.bad);
      locked += number_stats().ints_lock_tok;
      total += c.parsed + c.bad;
    }
  number_stats_reset();
#if HL7CORE_NUMBER_WINDOW32
  CHECK(locked > 0);    // AVX2: uniform runs lock
  CHECK(windowed > 0);  // and mixed lengths take the typed window
#endif
  std::printf("decode_ints tokens=%llu locked=%llu windowed=%llu\n", static_cast<unsigned long long>(total), static_cast<unsigned long long>(locked),
              static_cast<unsigned long long>(windowed));
}

// A fixed-width field with a '+' or '-' per token locks (the per-token sign shape) on AVX2 builds, for every type.
TEST_CASE("number stats: decode_ints locks a per-token sign shape") {
  std::mt19937_64 g(0x57A75003u);
  string f;
  for (unsigned i = 0; i < 600; ++i) {
    if (i) f.push_back('~');
    f.push_back(g() % 2 ? '-' : '+');
    f += digits(g, 4);
  }
  const Separators sp;
  std::vector<std::int16_t> o16(1024);
  std::vector<std::int32_t> o32(1024);
  IntCount c;
  number_stats_reset();
  decode_ints<std::int16_t>(f, sp, o16.data(), o16.size(), c);
  CHECK(c.parsed + c.bad == 600);
#if HL7CORE_NUMBER_WINDOW32
  CHECK(number_stats().ints_lock_tok >= 500);
#endif
  number_stats_reset();
  decode_ints<std::int32_t>(f, sp, o32.data(), o32.size(), c);
  CHECK(c.parsed == 600);
#if HL7CORE_NUMBER_WINDOW32
  CHECK(number_stats().ints_lock_tok >= 500);
#endif
  number_stats_reset();
}

// decode_floats: every non-empty token is counted once, in the window or the scalar tier (frugal: verifies REQ-051)
TEST_CASE("number stats: decode_floats tokens are counted once") {
  std::mt19937_64 g(0x57A75004u);
  const Separators sp;
  std::vector<float> out(8192);
  std::uint64_t windowed = 0, total = 0;
  for (unsigned round = 0; round < 200; ++round) {
    string s;
    const unsigned n = 20 + g() % 200;
    for (unsigned i = 0; i < n; ++i) {
      if (i) s.push_back('~');
      if (g() % 5 == 0) s.push_back('-');
      s += std::to_string(g() % 1000) + "." + std::to_string(g() % 100);
      if (g() % 17 == 0) s += "x";  // a bad token now and then
    }
    NumberCounts c;
    number_stats_reset();
    decode_floats(s, sp, out.data(), out.size(), c);
    CHECK(number_stats().floats_window_tok + number_stats().floats_scalar_tok == c.parsed + c.bad);
    windowed += number_stats().floats_window_tok;
    total += c.parsed + c.bad;
  }
  number_stats_reset();
#if HL7CORE_NUMBER_WINDOW32
  CHECK(windowed > 0);
#endif
  std::printf("decode_floats tokens=%llu windowed=%llu\n", static_cast<unsigned long long>(total), static_cast<unsigned long long>(windowed));
}

// Fixed-width decimals lock on AVX2 builds: no sign, a constant '-', and a '+'/'-' per token (frugal: verifies REQ-051)
TEST_CASE("number stats: decode_floats locks fixed-width decimals") {
  std::mt19937_64 g(0x57A75005u);
  const Separators sp;
  std::vector<float> out(4096);
  for (const char mode : {'n', '-', 'P'}) {
    string s;
    for (unsigned i = 0; i < 600; ++i) {
      if (i) s.push_back('~');
      if (mode == '-') s.push_back('-');
      else if (mode == 'P') s.push_back(g() % 2 ? '-' : '+');
      s += std::to_string(1 + g() % 9) + "." + std::to_string(100 + g() % 900);
    }
    NumberCounts c;
    number_stats_reset();
    decode_floats(s, sp, out.data(), out.size(), c);
    CHECK(c.parsed == 600);
    CHECK(number_stats().floats_lock_tok + number_stats().floats_window_tok + number_stats().floats_scalar_tok == c.parsed + c.bad);
#if HL7CORE_NUMBER_WINDOW32
    CHECK(number_stats().floats_lock_tok >= 500);
#endif
  }
  number_stats_reset();
}
