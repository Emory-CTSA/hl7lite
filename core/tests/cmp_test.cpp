// cmp engine (ISS-081): the SN comparator enum, the whole-field SN decode (comparator, two float32 numbers, separator/suffix) with counters, and its
// agreement with the routing plan `sn_cmp` (SN.1 through cmp, SN.2/SN.4 through f32). The generic engine conformance (engine_test.cpp) covers the
// Engine interface for the comparator token.
#include <catch2/catch_test_macros.hpp>

#include <cmath>
#include <cstdint>
#include <cstring>
#include <random>
#include <string>
#include <vector>

#include "hl7core/engine.hpp"
#include "hl7core/router.hpp"

using namespace hl7core;
using std::string;
using std::string_view;

namespace {

struct One {
  SnCount c;
  SnValue v;
  std::size_t stored = 0;
};
One sn(string_view s) {
  One o;
  o.stored = decode_sn(s, Separators{}, &o.v, 1, o.c);
  return o;
}

}  // namespace

// frugal: verifies ISS-081
TEST_CASE("cmp: the six comparators, case by case, and the near misses") {
  const Cmp e;
  const char* ok[] = {"<", "<=", "=", ">=", ">", "<>"};
  for (int i = 0; i < 6; ++i) {
    CHECK(cmp_op(ok[i]) == i + 1);
    CHECK(cmp_op_reference(ok[i]) == i + 1);
    CHECK(e.reference(ok[i]).value == i + 1);
    CHECK(static_cast<int>(static_cast<CmpOp>(i + 1)) == i + 1);
    CHECK(string(kCmpOpText[i + 1]) == ok[i]);
  }
  for (const char* bad : {"=<", "=>", "!=", "==", "<<", ">>", "<=>", " <", "< ", "lt", "LT", "~", "5"}) {
    INFO(bad);
    CHECK(cmp_op(bad) == -1);
    CHECK(cmp_op_reference(bad) == -1);
    CHECK(e.reference(bad).verdict == Verdict::bad);
  }
  CHECK(cmp_op("") == 0);  // no comparator
  // every string of one to three bytes over a small alphabet: the switch equals the table scan
  const char alpha[] = "<>=! a5";
  for (int n = 1; n <= 3; ++n) {
    std::string s(static_cast<size_t>(n), alpha[0]);
    std::vector<int> d(static_cast<size_t>(n), 0);
    for (;;) {
      for (int k = 0; k < n; ++k) s[static_cast<size_t>(k)] = alpha[d[static_cast<size_t>(k)]];
      REQUIRE(cmp_op(s) == cmp_op_reference(s));
      int k = 0;
      while (k < n && ++d[static_cast<size_t>(k)] == 7) d[static_cast<size_t>(k++)] = 0;
      if (k == n) break;
    }
  }
  // array sink: empty tokens skipped, bad ones counted with the first position, capacity honoured
  std::uint8_t out[3] = {9, 9, 9};
  const ValueCount c = e.decode("<=~~x~>^<>~=", Separators{}, out, 3);
  CHECK((c.parsed == 4 && c.bad == 1 && c.first_bad_pos == 4));
  CHECK((out[0] == 2 && out[1] == 5 && out[2] == 6));
}

// frugal: verifies ISS-081
TEST_CASE("cmp: SN fields") {
  One o = sn("<^5");
  REQUIRE(o.c.parsed == 1);
  CHECK((o.v.op == CmpOp::lt && o.v.num1 == 5.0f && o.v.sep == SnSep::none && o.v.flags == kSnHasNum1));
  o = sn(">=^2^-^3");
  REQUIRE(o.c.parsed == 1);
  CHECK((o.v.op == CmpOp::ge && o.v.num1 == 2.0f && o.v.sep == SnSep::dash && o.v.num2 == 3.0f && o.v.flags == (kSnHasNum1 | kSnHasNum2)));
  CHECK((o.c.ops[static_cast<int>(CmpOp::ge)] == 1 && o.c.with_num2 == 1));
  o = sn("^1^/^128");   // a titer 1:128, no comparator
  CHECK((o.c.parsed == 1 && o.v.op == CmpOp::none && o.v.sep == SnSep::slash && o.v.num2 == 128.0f));
  o = sn("^100^+");     // 100 or more, no second number
  CHECK((o.c.parsed == 1 && o.v.sep == SnSep::plus && o.v.flags == kSnHasNum1));
  o = sn("=^-2.5");
  CHECK((o.c.parsed == 1 && o.v.op == CmpOp::eq && o.v.num1 == -2.5f));
  o = sn("<>^0^:^1");
  CHECK((o.c.parsed == 1 && o.v.op == CmpOp::ne && o.v.sep == SnSep::colon));
  o = sn("^1^%");
  CHECK((o.c.parsed == 1 && o.v.sep == SnSep::other && o.c.other_sep == 1));
  // errors by class, each with the position of the repetition
  struct Bad { const char* s; SnErr e; };
  for (const Bad& b : {Bad{"5", SnErr::bad_comparator}, Bad{"=<^5", SnErr::bad_comparator}, Bad{" ^5", SnErr::bad_comparator}, Bad{"<", SnErr::no_number},
                       Bad{"<^", SnErr::no_number}, Bad{"^^-^3", SnErr::no_number}, Bad{"^5^^3", SnErr::no_separator}, Bad{"^x", SnErr::bad_number},
                       Bad{"^1^-^y", SnErr::bad_number}, Bad{"^1e3", SnErr::bad_number}, Bad{"^1^-^2^9", SnErr::too_many}}) {
    INFO(b.s);
    o = sn(b.s);
    CHECK((o.c.parsed == 0 && o.c.bad == 1 && o.c.first_err == b.e && o.c.err[static_cast<int>(b.e)] == 1 && o.stored == 0 && o.c.first_bad_pos == 0));
  }
  CHECK(sn("").c.parsed + sn("").c.bad == 0);
  // repetitions: empty ones skipped, the first bad one located, capacity honoured while counting continues
  SnValue vs[2];
  SnCount c;
  CHECK(decode_sn("<^1~~bad~>^2~=^3", Separators{}, vs, 2, c) == 2);
  CHECK((c.parsed == 3 && c.bad == 1 && c.first_bad_pos == 5 && vs[0].op == CmpOp::lt && vs[1].op == CmpOp::gt && vs[1].num1 == 2.0f));
}

// frugal: verifies ISS-081
TEST_CASE("cmp: SN numbers follow the float32 rules") {
  One o = sn("^16777216");
  CHECK((o.c.parsed == 1 && o.c.rounded == 0 && o.v.num1 == 16777216.0f));
  o = sn("^16777217");   // an integer above 2^24: stored as the nearest float, counted
  CHECK((o.c.parsed == 1 && o.c.rounded == 1 && o.c.too_wide == 0 && o.v.num1 == 16777216.0f));
  o = sn("<^99999999999^-^2147483648");   // beyond int32: stored as the nearest float, counted too_wide, in parsed
  CHECK((o.c.parsed == 1 && o.c.too_wide == 2 && (o.v.flags & kSnTooWide1) && (o.v.flags & kSnTooWide2) && o.v.num1 == 99999999999.0f));
  o = sn("^1^-^1.234567891");   // more than 8 significant digits: too_wide
  CHECK((o.c.parsed == 1 && o.c.too_wide == 1 && o.v.flags == (kSnHasNum1 | kSnHasNum2 | kSnTooWide2)));
  o = sn("^1^-^0.000012345678");   // eight significant digits below 2^24: exact rules, neither
  CHECK((o.c.parsed == 1 && o.c.too_wide == 0 && o.c.rounded == 0));
  o = sn("^0.1");
  CHECK((o.c.parsed == 1 && o.v.num1 == 0.1f));
  // a bad repetition leaves no tally behind
  o = sn("^99999999999^-^x");
  CHECK((o.c.bad == 1 && o.c.too_wide == 0));
}

// frugal: verifies ISS-081
TEST_CASE("cmp: decode_sn equals the plan sn_cmp composition (SN.1 cmp, SN.2/SN.4 f32) on random SN text") {
  const Cmp cmp;
  const F32 f32;
  std::mt19937 rng(81);
  const char* const ops[] = {"", "<", "<=", "=", ">=", ">", "<>", "=<", "x"};
  const char* const nums[] = {"", "0", "5", "-2.5", "16777217", "99999999999", "1.5e3", "x", "0.000012345678", "+7", "."};
  const char* const seps[] = {"", "-", "+", "/", ".", ":", "%"};
  for (int it = 0; it < 20000; ++it) {
    const string s = string(ops[rng() % 9]) + "^" + nums[rng() % 11] + "^" + seps[rng() % 7] + "^" + nums[rng() % 11] + (it % 7 == 0 ? "^x" : "");
    SnValue v;
    SnCount c;
    const std::size_t n = decode_sn(s, Separators{}, &v, 1, c);
    // the plan composition, component by component
    std::vector<string> comp;
    size_t b = 0;
    for (size_t i = 0; i <= s.size(); ++i)
      if (i == s.size() || s[i] == '^') comp.push_back(s.substr(b, i - b)), b = i + 1;
    bool ok = comp.size() == 4;
    const auto r0 = cmp.reference(comp.empty() ? "" : comp[0]);
    ok = ok && (comp[0].empty() || r0.ok());
    EngineResult<float> r1, r2;
    if (ok) {
      r1 = f32.reference(comp[1]);
      r2 = f32.reference(comp[3]);
      ok = (comp[1].empty() || r1.verdict != Verdict::bad) && (comp[3].empty() || r2.verdict != Verdict::bad) && !comp[1].empty() && !(comp[3].size() && comp[2].empty());
    }
    INFO(s);
    REQUIRE((n == 1) == ok);
    REQUIRE(c.parsed == (ok ? 1u : 0u));
    if (!ok) continue;
    CHECK(static_cast<int>(v.op) == (comp[0].empty() ? 0 : r0.value));
    CHECK(std::memcmp(&v.num1, &r1.value, sizeof(float)) == 0);
    if (!comp[3].empty()) CHECK(std::memcmp(&v.num2, &r2.value, sizeof(float)) == 0);
    CHECK(c.rounded == static_cast<size_t>(r1.rounded) + (comp[3].empty() ? 0 : r2.rounded));
    CHECK(c.too_wide == static_cast<size_t>(r1.verdict == Verdict::too_wide) + (comp[3].empty() ? 0 : r2.verdict == Verdict::too_wide));
  }
}
