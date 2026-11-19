// i64 and dec engines (ISS-097, ISS-078; REQ-061): exact boundaries of the documented rules (dec.hpp), the fast parsers against their scalar oracles
// (exhaustive over short tokens, random over long ones), the engine decode counters, and the RecordBatch appenders / target columns. The generic
// engine conformance (engine_test.cpp) covers the Engine interface for both.
#include <catch2/catch_test_macros.hpp>

#include <cstdint>
#include <cstring>
#include <limits>
#include <random>
#include <string>
#include <vector>

#include "hl7core/parse/records/batch.hpp"
#include "hl7core/parse/dispatch/engines/registry.hpp"

using namespace hl7core;
using std::string;
using std::string_view;

namespace {

struct D {
  NumStatus st;
  std::int64_t m;
  int sc;
};
void expect_dec(string_view t, NumStatus st, std::int64_t m, int sc) {
  INFO(string(t));
  for (const DecParse& p : {dec_parse_reference(t), dec_parse(t)}) {
    CHECK(p.status == st);
    if (st != NumStatus::bad) {
      CHECK(p.value.mantissa == m);
      CHECK(p.value.scale == sc);
    }
  }
}
void expect_i64(string_view t, bool ok, std::int64_t v = 0) {
  INFO(string(t));
  for (const I64Parse& p : {i64_parse_reference(t), i64_parse(t)}) {
    CHECK((p.status == NumStatus::ok) == ok);
    if (ok) CHECK(p.value == v);
  }
}

}  // namespace

// frugal: verifies ISS-097
TEST_CASE("i64: boundaries, leading zeros, signs, junk") {
  constexpr auto lo = std::numeric_limits<std::int64_t>::min();
  constexpr auto hi = std::numeric_limits<std::int64_t>::max();
  expect_i64("0", true, 0);
  expect_i64("-0", true, 0);
  expect_i64("+7", true, 7);
  expect_i64("-12", true, -12);
  expect_i64("999999999999999999", true, 999999999999999999LL);      // 18 digits
  expect_i64("-999999999999999999", true, -999999999999999999LL);
  expect_i64("1000000000000000000", true, 1000000000000000000LL);    // 19 digits, in range
  expect_i64("9223372036854775807", true, hi);
  expect_i64("+9223372036854775807", true, hi);
  expect_i64("-9223372036854775808", true, lo);
  expect_i64("9223372036854775808", false);
  expect_i64("-9223372036854775809", false);
  expect_i64("9999999999999999999", false);
  expect_i64("18446744073709551615", false);                         // 2^64 - 1
  expect_i64("18446744073709551616", false);
  expect_i64("99999999999999999999999999", false);
  expect_i64("0000000000000000000000000042", true, 42);              // leading zeros without limit
  expect_i64("-0000000000000000000000009223372036854775808", true, lo);
  expect_i64("12345678", true, 12345678);                            // exactly one SWAR block
  expect_i64("1234567890123456", true, 1234567890123456LL);          // two blocks
  expect_i64("123456789012345678", true, 123456789012345678LL);      // two blocks and a tail of two
  for (const char* b : {"", "+", "-", "--1", "1-", "1 2", " 1", "1.", ".5", "1.5", "1e3", "0x10", "1,5", "12345678x", "x12345678", "1234567:", "1234567/"})
    expect_i64(b, false);
}

// frugal: verifies ISS-078
TEST_CASE("dec: exact values, scale as written, zeros and signs") {
  using S = NumStatus;
  expect_dec("0", S::ok, 0, 0);
  expect_dec("12", S::ok, 12, 0);
  expect_dec("-12.34", S::ok, -1234, 2);
  expect_dec("+0.5", S::ok, 5, 1);
  expect_dec(".5", S::ok, 5, 1);
  expect_dec("5.", S::ok, 5, 0);
  expect_dec("-.5", S::ok, -5, 1);
  expect_dec("1.50", S::ok, 150, 2);                // the scale keeps trailing zeros
  expect_dec("007", S::ok, 7, 0);
  expect_dec("007.250", S::ok, 7250, 3);
  expect_dec("-0.00", S::ok, 0, 2);                 // zero has no sign
  expect_dec("0.000", S::ok, 0, 3);
  expect_dec("-0", S::ok, 0, 0);
  expect_dec("000000000000000000000000.5", S::ok, 5, 1);   // leading zeros do not count as digits
  expect_dec("0.00000000000000000000000012", S::ok, 12, 26);
  expect_dec("999999999999999999", S::ok, 999999999999999999LL, 0);          // 18 significant digits
  expect_dec("-999999999999999999", S::ok, -999999999999999999LL, 0);
  expect_dec("9999999999999999.99", S::ok, 999999999999999999LL, 2);
  expect_dec("123456789012345678", S::ok, 123456789012345678LL, 0);
  expect_dec("0.123456789012345678", S::ok, 123456789012345678LL, 18);
  expect_dec("000.000123456789012345678", S::ok, 123456789012345678LL, 21);
  for (const char* b : {"", "+", "-", ".", "+.", "-.", "1e3", "1E3", "1.5e-2", "1.2.3", "..1", " 1", "1 ", "1,5", "--1", "1-", "abc", "0x1", "nan", "inf", "1.5x"})
    expect_dec(b, S::bad, 0, 0);
}

// frugal: verifies ISS-078
TEST_CASE("dec: more than 18 significant digits is too_wide, stored rounded half away from zero") {
  using S = NumStatus;
  expect_dec("1234567890123456789", S::too_wide, 123456789012345679LL, -1);       // 19 digits: ...789 -> ...79 x 10
  expect_dec("-1234567890123456789", S::too_wide, -123456789012345679LL, -1);
  expect_dec("1234567890123456784", S::too_wide, 123456789012345678LL, -1);
  expect_dec("1234567890123456785", S::too_wide, 123456789012345679LL, -1);       // half rounds away from zero
  expect_dec("-1234567890123456785", S::too_wide, -123456789012345679LL, -1);
  expect_dec("1000000000000000000", S::too_wide, 100000000000000000LL, -1);       // 19 digits, exact value but still too_wide
  expect_dec("9999999999999999999", S::too_wide, 1000000000000000000LL, -1);      // carry: 10^18 still fits int64
  expect_dec("0.1234567890123456789", S::too_wide, 123456789012345679LL, 18);
  expect_dec("12345678901234567.89", S::too_wide, 123456789012345679LL, 1);
  expect_dec("9223372036854775807", S::too_wide, 922337203685477581LL, -1);       // INT64_MAX as a dec: 19 digits
  expect_dec("-9223372036854775808", S::too_wide, -922337203685477581LL, -1);
  expect_dec("123456789012345678901234567890", S::too_wide, 123456789012345679LL, -12);
  expect_dec("0000000000000000000000123456789012345678", S::ok, 123456789012345678LL, 0);   // zeros are not digits
  // scale beyond 127: the surplus fraction digits are rounded away
  expect_dec("0." + string(127, '0'), NumStatus::ok, 0, 127);
  expect_dec("0." + string(128, '0'), S::too_wide, 0, 127);
  expect_dec("0." + string(126, '0') + "1", S::ok, 1, 127);
  expect_dec("0." + string(127, '0') + "4", S::too_wide, 0, 127);
  expect_dec("0." + string(127, '0') + "5", S::too_wide, 1, 127);
  expect_dec("0." + string(300, '0') + "9", S::too_wide, 0, 127);
  expect_dec("1." + string(130, '0'), S::too_wide, 100000000000000000LL, 17);      // 131 significant digits -> 18, scale lowered to 17 (the value 1 is exact)
  // the smallest scale is -128: 146 integer digits are fine, 147 are bad
  expect_dec(string(18, '9') + string(128, '0'), S::too_wide, 999999999999999999LL, -128);
  expect_dec("1" + string(145, '0'), S::too_wide, 100000000000000000LL, -128);
  expect_dec("1" + string(146, '0'), S::bad, 0, 0);
}

// frugal: verifies ISS-097
// frugal: verifies ISS-078
TEST_CASE("i64 and dec: fast parsers equal the oracles (exhaustive short tokens, random long ones)") {
  const char alpha[] = "0159.-+e ";
  const size_t na = sizeof alpha - 1;
  // every string of up to 5 bytes over the alphabet
  for (size_t n = 0; n <= 5; ++n) {
    std::vector<size_t> d(n, 0);
    for (;;) {
      string s(n, ' ');
      for (size_t k = 0; k < n; ++k) s[k] = alpha[d[k]];
      const I64Parse a = i64_parse_reference(s), b = i64_parse(s);
      const DecParse x = dec_parse_reference(s), y = dec_parse(s);
      REQUIRE((a.status == b.status && (a.status != NumStatus::ok || a.value == b.value)));
      REQUIRE((x.status == y.status && (x.status == NumStatus::bad || std::memcmp(&x.value, &y.value, sizeof x.value) == 0)));
      size_t k = 0;
      while (k < n && ++d[k] == na) d[k++] = 0;
      if (k == n) break;
    }
  }
  std::mt19937_64 rng(97078);
  const char dig[] = "0123456789";
  for (int it = 0; it < 200000; ++it) {
    string s;
    if (rng() % 3 == 0) s += "+-"[rng() % 2];
    const size_t nd = 1 + rng() % 40, dot = rng() % (nd + 2);
    const bool lead0 = rng() % 4 == 0;
    for (size_t k = 0; k < nd; ++k) {
      if (k == dot) s += '.';
      s += lead0 && k < 6 ? '0' : dig[rng() % 10];
    }
    if (rng() % 50 == 0) s[rng() % s.size()] = "x. e+-"[rng() % 6];
    const I64Parse a = i64_parse_reference(s), b = i64_parse(s);
    const DecParse x = dec_parse_reference(s), y = dec_parse(s);
    INFO(s);
    REQUIRE((a.status == b.status && (a.status != NumStatus::ok || a.value == b.value)));
    REQUIRE((x.status == y.status && (x.status == NumStatus::bad || std::memcmp(&x.value, &y.value, sizeof x.value) == 0)));
  }
  // integers around every power of ten and the int64 limits, both signs
  for (int e = 0; e <= 19; ++e) {
    unsigned long long p = 1;
    for (int k = 0; k < e; ++k) p *= 10;
    for (long long off = -2; off <= 2; ++off) {
      const unsigned long long v = p + static_cast<unsigned long long>(off);
      for (const char* sg : {"", "-", "+"}) {
        const string s = string(sg) + std::to_string(v);
        const I64Parse a = i64_parse_reference(s), b = i64_parse(s);
        REQUIRE((a.status == b.status && (a.status != NumStatus::ok || a.value == b.value)));
        const DecParse x = dec_parse_reference(s), y = dec_parse(s);
        REQUIRE((x.status == y.status && std::memcmp(&x.value, &y.value, sizeof x.value) == 0));
      }
    }
  }
}

// frugal: verifies ISS-097
TEST_CASE("i64: decode counters, positions, capacity") {
  const I64 e;
  std::int64_t out[4] = {-1, -1, -1, -1};
  const ValueCount c = e.decode("12~-9223372036854775808^x~9223372036854775808~7~", Separators{}, out, 3);
  CHECK((c.parsed == 3 && c.bad == 2 && c.too_wide == 0 && c.rounded == 0));
  CHECK(c.first_bad_pos == 24);
  CHECK((out[0] == 12 && out[1] == std::numeric_limits<std::int64_t>::min() && out[2] == 7 && out[3] == -1));
  CHECK(I64::kCaps.elem_bytes == 8);
  CHECK(e.reference("1.0").verdict == Verdict::bad);
  CHECK(e.reference("9223372036854775808").verdict == Verdict::bad);   // out of range is bad, not too_wide
}

// frugal: verifies ISS-078
TEST_CASE("dec: decode counters, positions, capacity, layout") {
  const Dec e;
  DecValue out[4];
  const ValueCount c = e.decode("1.50~1e3^12345678901234567890~-0.00~x", Separators{}, out, 3);
  CHECK((c.parsed == 3 && c.bad == 2 && c.too_wide == 1 && c.rounded == 0));
  CHECK(c.first_bad_pos == 5);
  CHECK((out[0].mantissa == 150 && out[0].scale == 2));
  CHECK((out[1].mantissa == 123456789012345679LL && out[1].scale == -2));
  CHECK((out[2].mantissa == 0 && out[2].scale == 2));
  // layout: 16 bytes, mantissa then scale then 7 zero bytes
  static_assert(sizeof(DecValue) == 16 && offsetof(DecValue, mantissa) == 0 && offsetof(DecValue, scale) == 8);
  const DecValue v = e.reference("-12.5").value;
  unsigned char raw[16];
  std::memcpy(raw, &v, 16);
  std::int64_t m;
  std::memcpy(&m, raw, 8);
  CHECK(m == -125);
  CHECK(static_cast<std::int8_t>(raw[8]) == 1);
  for (int k = 9; k < 16; ++k) CHECK(raw[k] == 0);
  CHECK(e.reference("12345678901234567890").verdict == Verdict::too_wide);
  CHECK(e.reference("1e3").verdict == Verdict::bad);
}

// frugal: verifies ISS-078
// frugal: verifies ISS-097
TEST_CASE("RecordBatch: append_i64 / append_dec and the int64 / dec target columns") {
  const TargetColumns d = target_columns("dec"), i = target_columns("int64");
  CHECK((d.n == 2 && d.type[0] == HL7C_T_INT64 && d.type[1] == HL7C_T_INT8));
  CHECK((i.n == 1 && i.type[0] == HL7C_T_INT64));
  const schema::ColumnDesc cols[] = {
      {"i", HL7C_T_INT64, HL7C_T_INT64, false},
      {"m", HL7C_T_INT64, HL7C_T_INT64, false},
      {"s", HL7C_T_INT8, HL7C_T_INT8, false},
      {"u", HL7C_T_UINT8, HL7C_T_UINT8, false},
  };
  RecordBatch b(std::span<const schema::ColumnDesc>(cols, 4));
  b.append_i64(0, std::numeric_limits<std::int64_t>::min());
  b.append_dec(1, -125, 1);
  b.append_u8(3, 1);
  b.end_row();
  CHECK(b.rows() == 1);
  std::int64_t v;
  std::memcpy(&v, b.column(1).data.data(), 8);
  CHECK(v == -125);
  CHECK(static_cast<std::int8_t>(b.column(2).data[0]) == 1);
  CHECK_THROWS(b.append_i64(3, 1));        // type must match exactly
  CHECK_THROWS(b.append_dec(0, 1, 1));     // c+1 is an int64 column, not int8
  CHECK_THROWS(b.append_dec(2, 1, 1));     // c is an int8 column
}
