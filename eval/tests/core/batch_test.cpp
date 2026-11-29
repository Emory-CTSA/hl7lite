#include <algorithm>
#include <bit>
#include <catch2/catch_test_macros.hpp>
#include <span>
#include <vector>
#include <cstdint>
#include <cstring>
#include <limits>
#include <stdexcept>
#include <string>

#include "hl7core/parse/records/batch.hpp"
#include "hl7core/canonical.hpp"
#include "hl7core/parse/parsers/message.hpp"

#include <iterator>
#include <memory>
#include <random>

using namespace hl7core;

namespace {

constexpr ColumnDesc kNulls[] = {
    {"v", HL7C_T_INT64, HL7C_T_INT64, true},   // nullable
    {"w", HL7C_T_INT64, HL7C_T_INT64, false},  // not nullable
};

constexpr ColumnDesc kAll[] = {
    {"b", HL7C_T_BOOL, HL7C_T_BOOL, true},
    {"i8", HL7C_T_INT8, HL7C_T_INT8, false},
    {"i16", HL7C_T_INT16, HL7C_T_INT16, true},
    {"i32", HL7C_T_INT32, HL7C_T_INT32, false},
    {"i64", HL7C_T_INT64, HL7C_T_INT64, false},
    {"f32", HL7C_T_FLOAT32, HL7C_T_FLOAT32, false},
    {"f64", HL7C_T_FLOAT64, HL7C_T_FLOAT64, true},
    {"s", HL7C_T_STRING, HL7C_T_STRING, true},
    {"by", HL7C_T_BYTES, HL7C_T_BYTES, false},
    {"ts", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true},
    {"lf", HL7C_T_LIST, HL7C_T_FLOAT64, false},
    {"ls", HL7C_T_LIST, HL7C_T_STRING, true},
    {"ex", HL7C_T_EXTRAS, HL7C_T_EXTRAS, false},
};

std::string canon(const RecordBatch& b) {
  std::string s;
  write_canonical(b, s);
  return s;
}

}  // namespace

// frugal: verifies DES-013
// frugal: verifies REQ-022
TEST_CASE("nulls are tracked by validity, never by sentinel values", "[batch][null]") {
  RecordBatch b{std::span<const ColumnDesc>(kNulls)};
  const auto lo = std::numeric_limits<std::int64_t>::min();
  const auto hi = std::numeric_limits<std::int64_t>::max();
  // INT64_MIN and 0 are legal values; the middle row is a real null.
  b.append_int(0, lo); b.append_int(1, lo); b.end_row();
  b.append_null(0);    b.append_int(1, 0);  b.end_row();
  b.append_int(0, 0);  b.append_int(1, hi); b.end_row();
  b.append_int(0, hi); b.append_int(1, -1); b.end_row();

  const Column& v = b.column(0);
  REQUIRE(v.validity.size() == 1);
  CHECK(v.validity[0] == 0b1101);      // row 1 is the only null
  CHECK(b.column(1).validity.empty()); // non-nullable column has no bitmap
  std::int64_t raw[4];
  std::memcpy(raw, v.data.data(), sizeof raw);
  CHECK(raw[0] == lo);  // present value equal to the would-be sentinel
  CHECK(raw[1] == 0);   // null slot is zero filler, not a marker
  CHECK(raw[2] == 0);   // present zero looks identical in data; only validity tells them apart
  CHECK(canon(b).find("{\"v\":-9223372036854775808,\"w\":-9223372036854775808}") == 0);
  CHECK(canon(b).find("{\"v\":null,\"w\":0}") != std::string::npos);
  CHECK(canon(b).find("{\"v\":0,\"w\":9223372036854775807}") != std::string::npos);
}

TEST_CASE("validity bitmap spans bytes", "[batch][null]") {
  RecordBatch b{std::span<const ColumnDesc>(kNulls)};
  for (int i = 0; i < 19; ++i) {
    if (i % 3 == 0) b.append_null(0); else b.append_int(0, i);
    b.append_int(1, i);
    b.end_row();
  }
  const auto& val = b.column(0).validity;
  REQUIRE(val.size() == 3);
  for (int i = 0; i < 19; ++i) CHECK(((val[static_cast<std::size_t>(i) / 8] >> (i % 8)) & 1) == (i % 3 != 0));
}

// frugal: verifies DES-012
TEST_CASE("every type and edge value has an exact canonical form", "[batch][canonical]") {
  RecordBatch b{std::span<const ColumnDesc>(kAll)};
  const double nan_payload = std::bit_cast<double>(0xfff8000000000001ULL);
  // row 0: edge values
  b.append_int(0, 1);
  b.append_int(1, -128);
  b.append_int(2, 32767);
  b.append_int(3, INT32_MIN);
  b.append_int(4, INT64_MIN);
  b.append_f32(5, -0.0f);
  b.append_f64(6, nan_payload);
  b.append_bytes(7, "A\"\\\n\xc3\xa9\xf0\x9f\x98\x80");  // quote, backslash, newline, e-acute, U+1F600
  b.append_bytes(8, std::string_view("\x00\xff", 2));
  b.append_int(9, INT64_MAX);
  b.end_list(10);                 // empty list
  b.list_push_bytes(11, "");      // list with one empty string
  b.list_push_bytes(11, "z");
  b.end_list(11);
  b.list_push_extra(12, "ZXX", 1, 2, 3, 4, 5, std::string_view("\x01\xab", 2));
  b.end_list(12);
  b.end_row();
  // row 1: nulls and infinities
  b.append_null(0);
  b.append_int(1, 127);
  b.append_null(2);
  b.append_int(3, INT32_MAX);
  b.append_int(4, 0);
  b.append_f32(5, std::numeric_limits<float>::infinity());
  b.append_null(6);
  b.append_null(7);
  b.append_bytes(8, "");
  b.append_null(9);
  b.list_push_f64(10, 1.5);
  b.list_push_f64(10, -std::numeric_limits<double>::infinity());
  b.end_list(10);
  b.append_null(11);
  b.end_list(12);
  b.end_row();

  const std::string expect =
      "{\"b\":true,\"i8\":-128,\"i16\":32767,\"i32\":-2147483648,\"i64\":-9223372036854775808,"
      "\"f32\":\"8000000000000000\",\"f64\":\"7ff8000000000000\","
      "\"s\":\"A\\\"\\\\\\u000a\\u00e9\\ud83d\\ude00\",\"by\":\"00ff\",\"ts\":9223372036854775807,"
      "\"lf\":[],\"ls\":[\"\",\"z\"],"
      "\"ex\":[{\"segment\":\"ZXX\",\"set_id\":1,\"field\":2,\"repetition\":3,\"component\":4,\"subcomponent\":5,"
      "\"raw\":\"01ab\"}]}\n"
      "{\"b\":null,\"i8\":127,\"i16\":null,\"i32\":2147483647,\"i64\":0,"
      "\"f32\":\"7ff0000000000000\",\"f64\":null,\"s\":null,\"by\":\"\",\"ts\":null,"
      "\"lf\":[\"3ff8000000000000\",\"fff0000000000000\"],\"ls\":null,\"ex\":[]}\n";
  CHECK(canon(b) == expect);

  // layout: string offsets are rows+1 into one arena; list offsets index the item column
  const Column& s = b.column(7);
  CHECK(s.offsets == BufVec<std::int64_t>{0, 10, 10});
  CHECK(b.column(10).offsets == BufVec<std::int64_t>{0, 0, 2});
  CHECK(b.column(10).children[0].length == 2);
  CHECK(b.column(11).offsets == BufVec<std::int64_t>{0, 2, 2});
  CHECK(b.column(12).offsets == BufVec<std::int64_t>{0, 1, 1});
  CHECK(b.column(12).children.size() == 7);
  CHECK(b.column(7).desc.nullable);
}

TEST_CASE("float32 values widen exactly and NaN canonicalizes", "[batch][canonical]") {
  constexpr ColumnDesc c[] = {{"f", HL7C_T_FLOAT32, HL7C_T_FLOAT32, false}};
  RecordBatch b{std::span<const ColumnDesc>(c)};
  b.append_f32(0, 1.0f); b.end_row();
  b.append_f32(0, std::numeric_limits<float>::quiet_NaN()); b.end_row();
  b.append_f32(0, std::numeric_limits<float>::infinity()); b.end_row();
  CHECK(canon(b) == "{\"f\":\"3ff0000000000000\"}\n{\"f\":\"7ff8000000000000\"}\n{\"f\":\"7ff0000000000000\"}\n");
  CHECK_THROWS_AS(b.append_f64(0, 1.0), std::logic_error);   // a narrowing is a bug (REQ-054)
}

// frugal: verifies REQ-054
// frugal: verifies REQ-062
TEST_CASE("typed appenders write the value into the column bytes", "[batch][typed]") {
  constexpr ColumnDesc cols[] = {
      {"i16", HL7C_T_INT16, HL7C_T_INT16, false},  {"u16", HL7C_T_UINT16, HL7C_T_UINT16, false},
      {"i32", HL7C_T_INT32, HL7C_T_INT32, false},  {"f32", HL7C_T_FLOAT32, HL7C_T_FLOAT32, false},
      {"dt", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, false}, {"dt_prec", HL7C_T_UINT8, HL7C_T_UINT8, false},
      {"dt_zone", HL7C_T_INT16, HL7C_T_INT16, false},
      {"tod", HL7C_T_INT64, HL7C_T_INT64, false},  {"tod_prec", HL7C_T_UINT8, HL7C_T_UINT8, false},
      {"tod_zone", HL7C_T_INT16, HL7C_T_INT16, false},
      {"code", HL7C_T_UINT8, HL7C_T_UINT8, false}, {"code_raw", HL7C_T_STRING, HL7C_T_STRING, true},
      {"tri", HL7C_T_UINT8, HL7C_T_UINT8, false},
      {"cmp", HL7C_T_UINT8, HL7C_T_UINT8, false}, {"cmp_n1", HL7C_T_FLOAT32, HL7C_T_FLOAT32, true},
      {"cmp_sep", HL7C_T_UINT8, HL7C_T_UINT8, true}, {"cmp_n2", HL7C_T_FLOAT32, HL7C_T_FLOAT32, true},
      {"lf", HL7C_T_LIST, HL7C_T_FLOAT32, false},  {"li", HL7C_T_LIST, HL7C_T_INT32, false},
  };
  RecordBatch b{std::span<const ColumnDesc>(cols)};
  b.append_i16(0, -32768); b.append_u16(1, 65535); b.append_i32(2, -2147483647 - 1); b.append_f32(3, 0.5f);
  b.append_dt(4, 1'700'000'000'000'000'000LL, 14, -300);
  b.append_tod(7, 3'600'000'000'000LL, 6, 60);
  b.append_code(10, 1, "XYZ");
  b.append_tri(12, 2);
  b.append_cmp(13, 1, 5.0f, std::nullopt, std::nullopt);
  b.list_push_f32(17, 1.5f); b.list_push_f32(17, -2.0f); b.end_list(17);
  b.list_push_i32(18, 7); b.end_list(18);
  b.end_row();
  b.append_i16(0, 1); b.append_u16(1, 0); b.append_i32(2, 0); b.append_f32(3, 0.0f);
  b.append_dt(4, 0, 4, 0);
  b.append_tod(7, 0, 2, 0);
  b.append_code(10, 7);   // table entry: no raw text
  b.append_tri(12, 0);
  b.append_cmp(13, 0, 1.0f, static_cast<std::uint8_t>(SnSep::colon), 2.0f);   // ISS-232: SN.3 code
  b.end_list(17); b.end_list(18);
  b.end_row();
  auto at = [&](std::size_t c, auto v) {
    std::memcpy(&v, b.column(c).data.data(), sizeof v);
    return v;
  };
  CHECK(at(0, std::int16_t{}) == -32768);
  CHECK(at(1, std::uint16_t{}) == 65535);
  CHECK(at(2, std::int32_t{}) == INT32_MIN);
  CHECK(at(3, float{}) == 0.5f);
  CHECK(at(4, std::int64_t{}) == 1'700'000'000'000'000'000LL);
  CHECK(at(5, std::uint8_t{}) == 14);
  CHECK(at(6, std::int16_t{}) == -300);
  CHECK(at(10, std::uint8_t{}) == 1);
  CHECK(b.column(11).offsets == BufVec<std::int64_t>{0, 3, 3});
  CHECK(b.column(11).validity[0] == 1);   // row 0 has raw text, row 1 is null
  CHECK(b.column(14).validity[0] == 3);   // cmp_n1 present in both rows; sep and n2 absent in row 0
  CHECK(b.column(15).validity[0] == 2);
  CHECK(b.column(15).data[1] == static_cast<std::uint8_t>(SnSep::colon));
  CHECK(b.column(16).validity[0] == 2);
  CHECK(b.column(17).children[0].data.size() == 8);
  // type and range misuse throws without echoing input
  CHECK_THROWS_AS(b.append_i16(1, 0), std::logic_error);          // column is uint16
  CHECK_THROWS_AS(b.append_f32(2, 0.f), std::logic_error);        // column is int32
  CHECK_THROWS_AS(b.list_push_f32(18, 0.f), std::logic_error);    // list<int32>
  CHECK_THROWS_AS(b.append_cmp(13, 0, 1.0f, std::uint8_t{6}, 2.0f), std::logic_error);   // SN.3 code outside 1..5 (ISS-232)
  CHECK_THROWS_AS(b.append_cmp(13, 7, 1.0f, std::nullopt, 2.0f), std::logic_error);      // comparator code above 6
  CHECK_THROWS_AS(b.append_dt(3, 0, 4, 0), std::logic_error);     // not a dt column group
  CHECK_THROWS_AS(b.append_dt(4, 0, 4, 1441), std::logic_error);  // zone range
  CHECK_THROWS_AS(b.append_tod(7, 86'400'000'000'000LL, 2, 0), std::logic_error);
  CHECK_THROWS_AS(b.append_code(10, 256), std::logic_error);      // uint8 column
  CHECK_THROWS_AS(b.append_tri(12, 3), std::logic_error);
  CHECK_THROWS_AS(b.append_dt(17, 0, 4, 0), std::out_of_range);   // group runs past the last column
}

// frugal: verifies REQ-062
TEST_CASE("a plan target without a column is rejected; every built plan target has one", "[batch][targets]") {
  for (const char* t : {"none", "date32", "b64", "nonsense"}) CHECK(target_columns(t).n == 0);
  for (const char* t : {"int16", "int32", "int64", "uint16", "float", "double", "dt", "tod", "code", "tristate", "cmp", "float_list", "dec", "sn_sep"})
    CHECK(target_columns(t).n > 0);
  CHECK(target_columns("dt").n == 3);
  CHECK(target_columns("cmp").n == 4);   // ISS-232: comparator, SN.2, SN.3 separator, SN.4
  CHECK(target_columns("cmp").type[2] == HL7C_T_UINT8);
  CHECK(target_columns("float_list").type[0] == HL7C_T_LIST);
  CHECK(target_columns("float_list").elem == HL7C_T_FLOAT32);
}

TEST_CASE("misuse is rejected without echoing input", "[batch][errors]") {
  RecordBatch b{std::span<const ColumnDesc>(kAll)};
  CHECK_THROWS_AS(b.append_null(1), std::logic_error);                    // non-nullable
  CHECK_THROWS_AS(b.append_bytes(7, "\xff\xfe"), std::logic_error);       // invalid UTF-8
  CHECK_THROWS_AS(b.append_bytes(7, "\xed\xa0\x80"), std::logic_error);   // surrogate
  CHECK_THROWS_AS(b.append_bytes(7, "\xc0\x80"), std::logic_error);       // overlong
  CHECK_NOTHROW(b.append_bytes(8, "\xff\xfe"));                           // bytes are not validated
  CHECK_THROWS_AS(b.append_int(1, 128), std::logic_error);                // int8 range
  CHECK_THROWS_AS(b.append_int(0, 2), std::logic_error);                  // bool range
  CHECK_THROWS_AS(b.append_f64(4, 1.0), std::logic_error);                // not a float column
  CHECK_THROWS_AS(b.append_int(7, 1), std::logic_error);                  // not an int column
  CHECK_THROWS_AS(b.list_push_f64(7, 1.0), std::logic_error);             // not a list
  CHECK_THROWS_AS(b.append_int(99, 1), std::out_of_range);
  try { b.append_int(1, 128); } catch (const std::logic_error& e) {
    CHECK(std::string(e.what()).find("column 1") != std::string::npos);
  }
  CHECK_THROWS_AS(RecordBatch(-1), std::out_of_range);
  CHECK_THROWS_AS(RecordBatch(int{HL7C_RECORD_COUNT}), std::out_of_range);

  RecordBatch c{std::span<const ColumnDesc>(kNulls)};
  c.append_int(0, 1);
  CHECK_THROWS_AS(c.end_row(), std::logic_error);  // column 1 missing
}

TEST_CASE("utf8 validation", "[batch][utf8]") {
  CHECK(valid_utf8(""));
  CHECK(valid_utf8("plain"));
  CHECK(valid_utf8("\xf4\x8f\xbf\xbf"));    // U+10FFFF
  CHECK_FALSE(valid_utf8("\xf4\x90\x80\x80"));  // above U+10FFFF
  CHECK_FALSE(valid_utf8("\xe6\x97"));      // truncated
  CHECK_FALSE(valid_utf8("\x80"));          // lone continuation
}

namespace {
// valid_utf8_as(k) == the scalar reference, on an exact-size heap copy (an overread past the end trips ASan).
int utf8_paths_agree(const std::string& s) {
  const std::size_t n = s.size();
  std::unique_ptr<char[]> buf(new char[n ? n : 1]);
  if (n) std::memcpy(buf.get(), s.data(), n);
  const std::string_view v(buf.get(), n);
  const bool ref = detail::valid_utf8_as(detail::Scan::scalar, v);
  for (detail::Scan k : {detail::Scan::sse2, detail::Scan::avx2}) {
    INFO("scan " << static_cast<int>(k) << " size " << n);
    CHECK(detail::valid_utf8_as(k, v) == ref);
  }
  CHECK(valid_utf8(v) == ref);
  return ref ? 1 : 0;
}
}  // namespace

// frugal: verifies ISS-151
TEST_CASE("valid_utf8: the vector paths agree with the scalar reference", "[batch][utf8][iss151]") {
  CHECK(detail::scan_available(detail::Scan::scalar));
  const std::string seqs[] = {
      "\xC3\xA9", "\xE6\x97\xA5", "\xF0\x9F\x98\x80", "\xF4\x8F\xBF\xBF", "\xEF\xBF\xBD",                // valid 2..4 bytes
      "\xC0\x80", "\xC1\xBF", "\xE0\x80\x80", "\xE0\x9F\xBF", "\xF0\x80\x80\x80", "\xF0\x8F\xBF\xBF",  // overlongs
      "\xED\xA0\x80", "\xED\xBF\xBF",                                                                // surrogates
      "\xF4\x90\x80\x80", "\xF5\x80\x80\x80", "\xF8\x88\x80\x80\x80", "\xFE", "\xFF",                  // above U+10FFFF, bad lead
      "\x80", "\xBF", "\xC3", "\xE6\x97", "\xF0\x9F\x98", "\xC3\x28", "\xE6\x28\xA5", "\xF0\x9F\x28\x80"};  // stray, truncated
  int valid = 0, total = 0;
  // every offset across two 32-byte blocks (a sequence straddling the 16/32-byte boundaries), with and without ASCII after
  for (const std::string& q : seqs)
    for (std::size_t pre = 0; pre <= 70; ++pre)
      for (int post : {0, 1, 3, 40}) {
        valid += utf8_paths_agree(std::string(pre, 'a') + q + std::string(static_cast<std::size_t>(post), 'b'));
        ++total;
      }
  CHECK(valid > 0);
  CHECK(valid < total);
  // known answers through the dispatched path
  CHECK(valid_utf8(std::string(31, 'x') + "\xC3\xA9" + std::string(31, 'y')));
  CHECK_FALSE(valid_utf8(std::string(31, 'x') + "\xC3"));             // truncated at the very end
  CHECK_FALSE(valid_utf8(std::string(64, 'x') + "\xED\xA0\x80"));     // surrogate after two whole blocks
  CHECK_FALSE(valid_utf8(std::string(16, 'x') + "\xF4\x90\x80\x80"));  // above U+10FFFF on a block start
  // random: mostly ASCII with spliced sequences, and raw random bytes
  std::uint32_t r = 12345;
  auto next = [&] { return r = r * 1664525u + 1013904223u; };
  for (int it = 0; it < 4000; ++it) {
    std::string s;
    const std::size_t len = next() % 200;
    const bool raw = it % 4 == 0;
    while (s.size() < len) {
      const std::uint32_t x = next() >> 8;
      if (raw) s.push_back(static_cast<char>(x & 0xFF));
      else if (x % 13 == 0) s += seqs[(x >> 4) % std::size(seqs)];
      else s.push_back(static_cast<char>(0x20 + x % 0x5F));
    }
    valid += utf8_paths_agree(s);
  }
}

// frugal: verifies ISS-151
TEST_CASE("append_bytes_trusted stores what append_bytes stores, column checks kept", "[batch][utf8][iss151]") {
  constexpr ColumnDesc cols[] = {{"s", HL7C_T_STRING, HL7C_T_STRING, true},
                                 {"b", HL7C_T_BYTES, HL7C_T_BYTES, false},
                                 {"i", HL7C_T_INT32, HL7C_T_INT32, false}};
  RecordBatch a{std::span<const ColumnDesc>(cols)}, t{std::span<const ColumnDesc>(cols)};
  const std::string bin("\xFF\x00\x80z", 4);  // bytes column: no UTF-8 rule, an embedded NUL, copied whole
  for (const std::string s : {"", "plain", "h\xC3\xA9llo \xF0\x9F\x98\x80", "x"}) {
    a.append_bytes(0, s), t.append_bytes_trusted(0, s);
    a.append_bytes(1, bin + s), t.append_bytes_trusted(1, bin + s);
    a.append_int(2, 1), t.append_int(2, 1);
    a.end_row(), t.end_row();
  }
  for (std::size_t c = 0; c < 2; ++c) {
    CHECK(a.column(c).data == t.column(c).data);
    CHECK(a.column(c).offsets == t.column(c).offsets);
    CHECK(a.column(c).validity == t.column(c).validity);
  }
  CHECK(std::memcmp(t.column(1).data.data(), bin.data(), bin.size()) == 0);
  CHECK(t.column(0).offsets.back() == static_cast<std::int64_t>(t.column(0).data.size()));
  CHECK_THROWS_AS(t.append_bytes_trusted(2, "x"), std::logic_error);   // not a string/bytes column
  CHECK_THROWS_AS(t.append_bytes_trusted(3, "x"), std::out_of_range);  // no such column
  CHECK_THROWS_AS(a.append_bytes(0, "\xC3"), std::logic_error);         // the checked appender still rejects
}

// frugal: verifies ISS-236
TEST_CASE("list_push_extra_trusted stores what list_push_extra stores; checks kept", "[batch][extras][iss236]") {
  RecordBatch a{std::span<const ColumnDesc>(kAll)}, t{std::span<const ColumnDesc>(kAll)};
  const std::string raw("\xFF\x00\x80z", 4);   // raw is bytes: no UTF-8 rule, an embedded NUL
  for (int r = 0; r < 11; ++r) {               // > 8 extras rows and a mix of empty / several extras per row
    for (RecordBatch* b : {&a, &t}) {
      b->append_null(0), b->append_int(1, 0), b->append_null(2), b->append_int(3, 0), b->append_int(4, 0);
      b->append_f32(5, 0.f), b->append_null(6), b->append_null(7), b->append_bytes(8, ""), b->append_null(9);
      b->end_list(10), b->end_list(11);
    }
    for (int k = 0; k < r % 4; ++k) {
      const std::string seg = k ? "OBX" : "Z\xC3\xA9";
      const std::string v = raw.substr(0, static_cast<std::size_t>(k + r) % 5);
      a.list_push_extra(12, seg, r, k, -1, INT32_MIN, INT32_MAX, v);
      t.list_push_extra_trusted(12, seg, r, k, -1, INT32_MIN, INT32_MAX, v);
    }
    a.end_list(12), t.end_list(12);
    a.end_row(), t.end_row();
  }
  CHECK(canon(a) == canon(t));
  const Column& ea = a.column(12);
  const Column& et = t.column(12);
  CHECK(ea.offsets == et.offsets);
  REQUIRE(ea.children.size() == 7);
  for (std::size_t k = 0; k < 7; ++k) {
    CHECK(ea.children[k].length == et.children[k].length);
    CHECK(ea.children[k].data == et.children[k].data);
    CHECK(ea.children[k].offsets == et.children[k].offsets);
    CHECK(et.children[k].validity.empty());   // children are not nullable
  }
  std::int32_t v = 0;
  std::memcpy(&v, et.children[4].data.data(), 4);
  CHECK(v == INT32_MIN);
  CHECK_THROWS_AS(a.list_push_extra(12, "\xC3", 1, 1, 1, 1, 1, ""), std::logic_error);   // checked: invalid UTF-8 name
  CHECK_THROWS_AS(t.list_push_extra_trusted(11, "ZXX", 1, 1, 1, 1, 1, ""), std::logic_error);   // not an extras column
  CHECK_THROWS_AS(t.list_push_extra_trusted(13, "ZXX", 1, 1, 1, 1, 1, ""), std::out_of_range);  // no such column
}

// frugal: verifies ISS-236
TEST_CASE("list_grow_f32 items are zero after the buffer held other values (default-init buffers)", "[batch][iss236]") {
  constexpr ColumnDesc cols[] = {{"l", HL7C_T_LIST, HL7C_T_FLOAT32, false}};
  RecordBatch b{std::span<const ColumnDesc>(cols)};
  float* p = b.list_grow_f32(0, 64);
  for (int i = 0; i < 64; ++i) p[i] = 7.5f;   // dirty the capacity, then give it back
  b.list_trim_f32(0, 64);
  p = b.list_grow_f32(0, 64);
  for (int i = 0; i < 64; ++i) CHECK(p[i] == 0.0f);
  b.end_list(0);
  b.end_row();
}

TEST_CASE("generated tables agree with the row structs and batches", "[batch][schema]") {
  // ABI 6 (R18): the five `common` records (ids 0..4) are gone; records are ordered by column group (bed_common,
  // patient_common, message_common), then by name, from 0
  REQUIRE(HL7C_RECORD_COUNT == 7);
  CHECK(HL7C_RECORD_ADT_EVENT == 0);
  CHECK(HL7C_RECORD_WAVEFORM_SEGMENT == 3);
  CHECK(HL7C_RECORD_VISIT_TO_BED == 4);
  CHECK(HL7C_RECORD_MESSAGE_ERROR == 5);
  CHECK(HL7C_RECORD_MESSAGE_UNROUTED == 6);
  CHECK(std::string(schema::kinds[HL7C_RECORD_VISIT_TO_BED].name) == "visit_to_bed");
  CHECK(std::string(schema::kinds[HL7C_RECORD_MESSAGE_UNROUTED].name) == "message_unrouted");
  for (int k = 0; k < HL7C_RECORD_COUNT; ++k) {
    RecordBatch b(k);
    CHECK(b.column_count() == schema::kinds[k].column_count);
    CHECK(b.kind() == k);
    CHECK(b.rows() == 0);
    // only the `common` group ends with extras; no record uses it since ABI 6, so none has an extras column (ISS-144)
    bool ex = false;
    for (std::size_t c = 0; c < schema::kinds[k].column_count; ++c) ex = ex || std::string(schema::kinds[k].columns[c].name) == "extras";
    CHECK_FALSE(ex);
  }
  schema::AdtEventRow row;  // row structs compile; nullable columns are optional
  row.event_code = "A01";
  row.event_time_ns = 5;
  CHECK_FALSE(row.msg_time_ns.has_value());
}

// frugal: verifies ISS-153
TEST_CASE("bulk repeat appends store what n single appends store", "[batch][iss153]") {
  constexpr ColumnDesc cols[] = {{"ni", HL7C_T_INT64, HL7C_T_INT64, true},     {"i32", HL7C_T_INT32, HL7C_T_INT32, false},
                                 {"i16", HL7C_T_INT16, HL7C_T_INT16, true},    {"ns", HL7C_T_STRING, HL7C_T_STRING, true},
                                 {"s", HL7C_T_STRING, HL7C_T_STRING, false},   {"by", HL7C_T_BYTES, HL7C_T_BYTES, true},
                                 {"ts", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true}, {"ls", HL7C_T_LIST, HL7C_T_STRING, true},
                                 {"b", HL7C_T_BOOL, HL7C_T_BOOL, true},        {"u8", HL7C_T_UINT8, HL7C_T_UINT8, false}};
  constexpr std::size_t kCols = std::size(cols);
  const std::string utf = "h\xC3\xA9llo";
  // prefix rows written one by one, then runs of n: validity runs start at and cross byte boundaries
  for (const std::size_t pre : {0u, 3u, 7u, 8u, 13u})
    for (const std::size_t n : {0u, 1u, 5u, 9u, 17u, 1000u})
      for (const int null_run : {0, 1}) {
        INFO("pre " << pre << " n " << n << " null " << null_run);
        RecordBatch a{std::span<const ColumnDesc>(cols)}, r{std::span<const ColumnDesc>(cols)};
        auto one = [&](RecordBatch& b, std::size_t k) {  // row k with single appends; nulls on odd prefix rows
          const bool nul = (k % 2) != 0;
          if (nul) b.append_null(0); else b.append_int(0, static_cast<std::int64_t>(k) - 7);
          b.append_int(1, static_cast<std::int64_t>(k));
          if (nul) b.append_null(2); else b.append_i16(2, -3);
          if (nul) b.append_null(3); else b.append_bytes(3, utf);
          b.append_bytes(4, k % 3 ? "abc" : "");
          if (nul) b.append_null(5); else b.append_bytes(5, std::string("\x00\xFF", 2));
          if (nul) b.append_null(6); else b.append_int(6, 1704182645LL * 1000000000LL);
          if (nul) b.append_null(7); else b.end_list(7);
          if (nul) b.append_null(8); else b.append_int(8, 1);
          b.append_u8(9, 200);
          b.end_row();
        };
        for (std::size_t k = 0; k < pre; ++k) one(a, k), one(r, k);
        if (null_run) {
          for (std::size_t c : {0u, 2u, 3u, 5u, 6u, 7u, 8u}) a.append_null_repeat(c, n);
          a.append_int_repeat(1, 42, n);
          a.append_bytes_repeat(4, "", n);
          a.append_int_repeat(9, 0, n);
          for (std::size_t k = 0; k < n; ++k) {
            for (std::size_t c : {0u, 2u, 3u, 5u, 6u, 7u, 8u}) r.append_null(c);
            r.append_int(1, 42), r.append_bytes(4, ""), r.append_u8(9, 0), r.end_row();
          }
        } else {
          a.append_int_repeat(0, -9, n), a.append_int_repeat(1, 42, n), a.append_int_repeat(2, -300, n);
          a.append_bytes_repeat(3, utf, n), a.append_bytes_repeat_trusted(4, "xyz", n);
          a.append_bytes_repeat(5, std::string("\x00\xFF", 2), n), a.append_int_repeat(6, 5, n);
          a.append_null_repeat(7, n), a.append_int_repeat(8, 1, n), a.append_int_repeat(9, 255, n);
          for (std::size_t k = 0; k < n; ++k) {
            r.append_int(0, -9), r.append_int(1, 42), r.append_i16(2, -300), r.append_bytes(3, utf);
            r.append_bytes(4, "xyz"), r.append_bytes(5, std::string("\x00\xFF", 2)), r.append_int(6, 5);
            r.append_null(7), r.append_int(8, 1), r.append_u8(9, 255), r.end_row();
          }
        }
        a.end_rows(n);
        REQUIRE(a.rows() == r.rows());
        for (std::size_t c = 0; c < kCols; ++c) {
          INFO("column " << cols[c].name);
          CHECK(a.column(c).length == r.column(c).length);
          CHECK(a.column(c).validity == r.column(c).validity);
          CHECK(a.column(c).data == r.column(c).data);
          CHECK(a.column(c).offsets == r.column(c).offsets);
        }
        one(a, pre + n), one(r, pre + n);  // single appends continue after a run
        for (std::size_t c = 0; c < kCols; ++c) CHECK(a.column(c).validity == r.column(c).validity);
      }
}

// frugal: verifies ISS-159  doubling copy and arithmetic offsets across run counts and piece lengths
TEST_CASE("bulk repeat doubling fill matches single appends for odd runs and lengths", "[batch][iss159]") {
  constexpr ColumnDesc cols[] = {{"b", HL7C_T_BYTES, HL7C_T_BYTES, true}, {"i", HL7C_T_INT32, HL7C_T_INT32, true},
                                 {"i8", HL7C_T_UINT8, HL7C_T_UINT8, true}};
  for (const std::size_t pre : {0u, 5u})
    for (const std::size_t n : {0u, 1u, 2u, 3u, 7u, 8u, 9u, 1000u, 100000u})
      for (const std::size_t len : {0u, 1u, 5u, 12u, 13u, 4096u}) {
        if (n * len > 2000000u) continue;
        INFO("pre " << pre << " n " << n << " len " << len);
        std::string v(len, 'a');
        for (std::size_t j = 0; j < len; ++j) v[j] = static_cast<char>('a' + j % 23);
        RecordBatch a{std::span<const ColumnDesc>(cols)}, r{std::span<const ColumnDesc>(cols)};
        for (std::size_t k = 0; k < pre; ++k)
          for (RecordBatch* b : {&a, &r}) b->append_null(0), b->append_null(1), b->append_null(2), b->end_row();
        a.append_bytes_repeat(0, v, n), a.append_int_repeat(1, -77777, n), a.append_null_repeat(2, n);
        a.end_rows(n);
        for (std::size_t k = 0; k < n; ++k) r.append_bytes(0, v), r.append_int(1, -77777), r.append_null(2), r.end_row();
        REQUIRE(a.rows() == r.rows());
        for (std::size_t c = 0; c < 3; ++c) {
          CHECK(a.column(c).validity == r.column(c).validity);
          CHECK(a.column(c).data == r.column(c).data);
          CHECK(a.column(c).offsets == r.column(c).offsets);
        }
      }
}

// frugal: verifies ISS-153
TEST_CASE("bulk repeat appends keep the type rules; end_rows and check_rows catch a missing column", "[batch][iss153]") {
  constexpr ColumnDesc cols[] = {{"v", HL7C_T_INT64, HL7C_T_INT64, true},
                                 {"w", HL7C_T_INT8, HL7C_T_INT8, false},
                                 {"s", HL7C_T_STRING, HL7C_T_STRING, true}};
  RecordBatch b{std::span<const ColumnDesc>(cols)};
  CHECK_THROWS_AS(b.append_null_repeat(1, 3), std::logic_error);         // not nullable
  CHECK_THROWS_AS(b.append_int_repeat(1, 300, 3), std::logic_error);     // does not fit int8
  CHECK_THROWS_AS(b.append_int_repeat(2, 1, 3), std::logic_error);       // not an integer column
  CHECK_THROWS_AS(b.append_bytes_repeat(0, "x", 3), std::logic_error);   // not a string column
  CHECK_THROWS_AS(b.append_bytes_repeat(2, "\xC3", 3), std::logic_error);  // invalid UTF-8, checked once
  CHECK_THROWS_AS(b.append_int_repeat(3, 1, 3), std::out_of_range);
  CHECK(b.column(0).length == 0);
  CHECK(b.column(2).length == 0);
  b.append_int_repeat(0, 1, 4);
  b.append_int_repeat(1, 2, 4);
  CHECK_THROWS_AS(b.end_rows(4), std::logic_error);  // column s has no values
  const std::uint8_t skip_s[] = {0, 0, 1};
  CHECK_NOTHROW(b.check_rows(4, skip_s));
  const std::uint8_t skip_v[] = {1, 0, 0};
  CHECK_THROWS_AS(b.check_rows(4, skip_v), std::logic_error);  // the per-row check still sees s
  b.append_bytes_repeat(2, "", 4);
  CHECK_THROWS_AS(b.end_rows(3), std::logic_error);  // more values than rows
  b.end_rows(4);
  CHECK(b.rows() == 4);
  CHECK(b.column(2).offsets == BufVec<std::int64_t>{0, 0, 0, 0, 0});
  CHECK(b.column(2).validity == BufVec<std::uint8_t>{0x0F});
  b.end_rows(0);
  CHECK(b.rows() == 4);
}

// frugal: verifies ISS-161  run writes (RunCol) store what the single appenders store: random nulls, empty and long strings,
// ints, timestamps, floats, bools and lists (lists keep the ordinary appenders), after a prefix of single-append rows, with the
// string data sized exactly, to zero bytes (every value grows it) or to half (grows mid-run)
TEST_CASE("run writes store what single appends store", "[batch][iss161]") {
  constexpr ColumnDesc cols[] = {{"ns", HL7C_T_STRING, HL7C_T_STRING, true},  {"s", HL7C_T_STRING, HL7C_T_STRING, false},
                                 {"by", HL7C_T_BYTES, HL7C_T_BYTES, true},     {"i16", HL7C_T_INT16, HL7C_T_INT16, true},
                                 {"i32", HL7C_T_INT32, HL7C_T_INT32, false},   {"i64", HL7C_T_INT64, HL7C_T_INT64, true},
                                 {"ts", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true}, {"f", HL7C_T_FLOAT32, HL7C_T_FLOAT32, true},
                                 {"u8", HL7C_T_UINT8, HL7C_T_UINT8, false},    {"b", HL7C_T_BOOL, HL7C_T_BOOL, true},
                                 {"lf", HL7C_T_LIST, HL7C_T_FLOAT32, true}};
  constexpr std::size_t kCols = std::size(cols), kList = 10;
  std::mt19937 rng(161);
  auto text = [&](std::size_t max) {
    std::string s(std::uniform_int_distribution<std::size_t>(0, max)(rng), 'x');
    for (char& ch : s) ch = static_cast<char>('a' + rng() % 26);
    return s;
  };
  struct Val {
    bool null[kCols];
    std::string s[3];
    std::int64_t i[kCols];
    float f;
    std::vector<float> items;
  };
  auto draw = [&] {
    Val v{};
    for (bool& x : v.null) x = rng() % 3 == 0;
    v.null[1] = v.null[4] = v.null[8] = false;  // not nullable
    for (std::string& s : v.s) s = text(rng() % 4 == 0 ? 300 : 6);  // empty, short and long
    v.i[3] = static_cast<std::int16_t>(rng()), v.i[4] = static_cast<std::int32_t>(rng());
    v.i[5] = static_cast<std::int64_t>(rng()) << 20, v.i[6] = 1704182645LL * 1000000000LL + rng() % 1000;
    v.i[8] = rng() % 256, v.i[9] = rng() % 2;
    v.f = static_cast<float>(rng() % 10000) / 7.0f;
    v.items.resize(rng() % 4);
    for (float& x : v.items) x = static_cast<float>(rng() % 100);
    return v;
  };
  auto single = [&](RecordBatch& b, const Val& v) {
    for (std::size_t c = 0; c < 3; ++c)
      if (v.null[c]) b.append_null(c); else b.append_bytes(c, v.s[c]);
    if (v.null[3]) b.append_null(3); else b.append_i16(3, static_cast<std::int16_t>(v.i[3]));
    b.append_i32(4, static_cast<std::int32_t>(v.i[4]));
    if (v.null[5]) b.append_null(5); else b.append_i64(5, v.i[5]);
    if (v.null[6]) b.append_null(6); else b.append_int(6, v.i[6]);
    if (v.null[7]) b.append_null(7); else b.append_f32(7, v.f);
    b.append_u8(8, static_cast<std::uint8_t>(v.i[8]));
    if (v.null[9]) b.append_null(9); else b.append_int(9, v.i[9]);
    if (v.null[kList]) {
      b.append_null(kList);
    } else {
      for (float x : v.items) b.list_push_f32(kList, x);
      b.end_list(kList);
    }
  };
  for (const std::size_t pre : {0u, 3u, 8u})
    for (const std::size_t n : {0u, 1u, 7u, 8u, 9u, 1000u})
      for (const int sizing : {0, 1, 2}) {  // exact, zero bytes, half
        INFO("pre " << pre << " n " << n << " sizing " << sizing);
        RecordBatch a{std::span<const ColumnDesc>(cols)}, r{std::span<const ColumnDesc>(cols)};
        for (std::size_t k = 0; k < pre; ++k) {
          const Val v = draw();
          single(a, v), a.end_row(), single(r, v), r.end_row();
        }
        std::vector<Val> vs;
        for (std::size_t k = 0; k < n; ++k) vs.push_back(draw());
        std::size_t bytes[3] = {};
        for (const Val& v : vs)
          for (std::size_t c = 0; c < 3; ++c) bytes[c] += v.null[c] ? 0 : v.s[c].size();
        RunCol rc[kCols];
        for (std::size_t c = 0; c < kList; ++c)
          rc[c] = a.run_open(c, n, c < 3 ? (sizing == 0 ? bytes[c] : sizing == 1 ? 0 : bytes[c] / 2) : 0);
        for (std::size_t k = 0; k < n; ++k) {
          const Val& v = vs[k];
          for (std::size_t c = 0; c < 3; ++c)
            if (!v.null[c]) rc[c].put_bytes(k, v.s[c]);
          if (!v.null[3]) rc[3].put<std::int16_t>(k, static_cast<std::int16_t>(v.i[3]));
          rc[4].put<std::int32_t>(k, static_cast<std::int32_t>(v.i[4]));
          if (!v.null[5]) rc[5].put<std::int64_t>(k, v.i[5]);
          if (!v.null[6]) rc[6].put<std::int64_t>(k, v.i[6]);
          if (!v.null[7]) rc[7].put<float>(k, v.f);
          rc[8].put<std::uint8_t>(k, static_cast<std::uint8_t>(v.i[8]));
          if (!v.null[9]) rc[9].put<std::uint8_t>(k, static_cast<std::uint8_t>(v.i[9]));
          if (v.null[kList]) {
            a.append_null(kList);
          } else {
            for (float x : v.items) a.list_push_f32(kList, x);
            a.end_list(kList);
          }
          single(r, v), r.end_row();
        }
        for (std::size_t c = 0; c < kList; ++c) a.run_close(rc[c]);
        a.end_rows(n);
        REQUIRE(a.rows() == r.rows());
        for (std::size_t c = 0; c < kCols; ++c) {
          INFO("column " << cols[c].name);
          CHECK(a.column(c).length == r.column(c).length);
          CHECK(a.column(c).validity == r.column(c).validity);  // padding bits zero
          CHECK(a.column(c).data == r.column(c).data);          // zero bytes in null slots, data trimmed
          CHECK(a.column(c).offsets == r.column(c).offsets);    // cumulative
          if (c == kList) CHECK(a.column(c).children[0].data == r.column(c).children[0].data);
        }
        const Val v = draw();  // single appends continue after a run
        single(a, v), a.end_row(), single(r, v), r.end_row();
        for (std::size_t c = 0; c < kCols; ++c) CHECK(a.column(c).validity == r.column(c).validity);
      }
}

// frugal: verifies ISS-161
TEST_CASE("run writes reject list columns and a missed non-nullable row", "[batch][iss161]") {
  constexpr ColumnDesc cols[] = {{"s", HL7C_T_STRING, HL7C_T_STRING, false}, {"lf", HL7C_T_LIST, HL7C_T_FLOAT32, true},
                                 {"v", HL7C_T_INT64, HL7C_T_INT64, true}};
  RecordBatch b{std::span<const ColumnDesc>(cols)};
  CHECK_THROWS_AS(b.run_open(1, 2), std::logic_error);
  CHECK_THROWS_AS(b.run_open(3, 2), std::out_of_range);
  RunCol s = b.run_open(0, 2, 1), v = b.run_open(2, 2);
  s.put_bytes(0, "abc");  // grows past the 1 byte given
  CHECK_THROWS_AS(b.run_close(s), std::logic_error);  // row 1 has no value
  v.put<std::int64_t>(1, 5);
  b.run_close(v);
  CHECK(b.column(2).validity == BufVec<std::uint8_t>{0x02});
  BufVec<std::uint8_t> want(16, 0);  // row 0 null: zero slot
  want[std::endian::native == std::endian::little ? 8 : 15] = 5;
  CHECK(b.column(2).data == want);
}

namespace {
bool same_col(const Column& a, const Column& b) {
  if (a.length != b.length || a.validity != b.validity || a.data != b.data || a.offsets != b.offsets || a.children.size() != b.children.size()) return false;
  for (std::size_t i = 0; i < a.children.size(); ++i)
    if (!same_col(a.children[i], b.children[i])) return false;
  return true;
}
}  // namespace

// frugal: verifies ISS-230
TEST_CASE("append_last_repeat: n copies of the last value equal n single appends (null, fixed, string, list, empty list)") {
  const ColumnDesc cols[] = {{"i", HL7C_T_INT32, HL7C_T_INT32, true},   {"f", HL7C_T_FLOAT32, HL7C_T_FLOAT32, true},
                             {"s", HL7C_T_STRING, HL7C_T_STRING, true}, {"l", HL7C_T_LIST, HL7C_T_FLOAT32, false},
                             {"t", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true}, {"ls", HL7C_T_LIST, HL7C_T_STRING, false}};
  for (const bool nul : {false, true})
    for (const std::size_t listn : {0u, 3u})
      for (const std::size_t n : {0u, 1u, 7u, 70u}) {
        RecordBatch a{std::span<const ColumnDesc>(cols)}, r{std::span<const ColumnDesc>(cols)};
        const auto put = [&](RecordBatch& x) {
          if (nul) x.append_null(0); else x.append_i32(0, -5);
          if (nul) x.append_null(1); else x.append_f32(1, 2.5f);
          if (nul) x.append_null(2); else x.append_bytes(2, "h\xC3\xA9llo, a string well over fifteen bytes");  // frugal: verifies ISS-236
          for (std::size_t k = 0; k < listn; ++k) x.list_push_f32(3, static_cast<float>(k) + 0.5f);
          x.end_list(3);
          if (nul) x.append_null(4); else x.append_int(4, 1704182645LL * 1000000000LL);
          for (std::size_t k = 0; k < listn; ++k) x.list_push_bytes(5, k == 1 ? "" : "element longer than fifteen bytes");
          x.end_list(5);
        };
        for (int k = 0; k < 3; ++k) put(a), put(r);   // earlier rows, so the repeat starts mid-byte
        for (std::size_t c = 0; c < 6; ++c) a.append_last_repeat(c, n);
        for (std::size_t k = 0; k < n; ++k) put(r);
        for (std::size_t c = 0; c < 6; ++c) CHECK(same_col(a.column(c), r.column(c)));
      }
  RecordBatch e{std::span<const ColumnDesc>(cols)};
  CHECK_THROWS_AS(e.append_last_repeat(0, 1), std::logic_error);   // no value yet
}

namespace {
// frugal: ISS-273  run columns: a nullable and a non-nullable string (runs), an int64 written by its appender in the same calls
constexpr ColumnDesc kRunCols[] = {{"ns", HL7C_T_STRING, HL7C_T_STRING, true}, {"s", HL7C_T_STRING, HL7C_T_STRING, false},
                                   {"i", HL7C_T_INT64, HL7C_T_INT64, true}};

// row g's text in column c (0 or 1); null: no value (null, or "" in the non-nullable column)
bool run_null(std::size_t c, std::size_t g) { return c == 0 ? g % 3 == 0 : g % 4 == 0; }
std::string run_text(std::size_t c, std::size_t g) { return c == 0 ? "v" + std::to_string(g * 37) : std::string(g % 7, 's'); }

// append mode: row g of every column
void append_row(RecordBatch& a, std::size_t g) {
  for (std::size_t c = 0; c < 2; ++c) {
    if (!run_null(c, g)) a.append_bytes(c, run_text(c, g));
    else if (c == 0) a.append_null(c);
    else a.append_bytes(c, {});
  }
  if (g % 5 == 1) a.append_null(2);
  else a.append_int(2, static_cast<std::int64_t>(g));
}

// run mode: rows [g, g + n) of a call at run row k0, as ParsePlanExtractor writes them (the int64 through its appender)
void run_rows(RecordBatch& r, RunCol (&rc)[2], std::size_t k0, std::size_t g, std::size_t n) {
  for (RunCol& x : rc)
    if (x.rows < k0 + n) r.grow_run(x, k0 + n);
  for (std::size_t j = 0; j < n; ++j) {
    for (std::size_t c = 0; c < 2; ++c)
      if (!run_null(c, g + j)) rc[c].put_bytes(k0 + j, run_text(c, g + j));
    if ((g + j) % 5 == 1) r.append_null(2);
    else r.append_int(2, static_cast<std::int64_t>(g + j));
  }
  for (RunCol& x : rc) RecordBatch::close_rows(x, n);
}

// the closed rows of two string columns agree (lengths, offsets, validity bits, bytes), whatever the buffers hold past them
void same_logical(const Column& x, const Column& y) {
  REQUIRE(y.length == x.length);
  const auto n = static_cast<std::size_t>(x.length);
  for (std::size_t k = 0; k <= n; ++k) CHECK(y.offsets[k] == x.offsets[k]);
  if (x.desc.nullable)
    for (std::size_t k = 0; k < n; ++k) CHECK(((y.validity[k / 8] >> (k % 8)) & 1) == ((x.validity[k / 8] >> (k % 8)) & 1));
  const auto bytes = static_cast<std::size_t>(x.offsets[n]);
  if (bytes) CHECK(std::memcmp(y.data.data(), x.data.data(), bytes) == 0);
}
}  // namespace

// frugal: verifies ISS-273
TEST_CASE("text runs: open_run and close_rows across calls equal append mode; the trim gives the append-mode buffers", "[batch][iss273]") {
  const std::size_t calls[] = {1, 5, 9, 2, 17, 3};
  for (const std::size_t pre : {0u, 3u, 8u, 13u})
    for (const bool hint : {true, false}) {
      INFO("pre " << pre << " hint " << hint);
      const ReserveHint h = hint ? ReserveHint{40, 4, 0} : ReserveHint{};
      RecordBatch a{std::span<const ColumnDesc>(kRunCols), h}, r{std::span<const ColumnDesc>(kRunCols), h};
      std::size_t g = 0;
      for (; g < pre; ++g) append_row(a, g), a.end_row(), append_row(r, g), r.end_row();
      RunCol rc[2] = {r.open_run(0, calls[0]), r.open_run(1, calls[0])};   // the first call's rows; run_rows grows
      r.set_run_token(7);
      const auto base = static_cast<std::size_t>(r.rows());
      for (const std::size_t n : calls) {
        run_rows(r, rc, static_cast<std::size_t>(r.rows()) - base, g, n);
        for (std::size_t j = 0; j < n; ++j) append_row(a, g + j);
        g += n;
        a.end_rows(n);
        r.end_rows(n);
        for (std::size_t c = 0; c < 2; ++c) same_logical(a.column(c), r.column(c));   // the closed rows, runs still open
      }
      CHECK(r.run_token() == 7);
      r.trim_runs();
      CHECK(r.run_token() == 0);
      for (std::size_t c = 0; c < std::size(kRunCols); ++c) {
        INFO("column " << c);
        CHECK(same_col(a.column(c), r.column(c)));   // every buffer: the trim leaves exactly the append-mode bytes
      }
      append_row(a, g), a.end_row(), append_row(r, g), r.end_row();   // append mode again
      for (std::size_t c = 0; c < std::size(kRunCols); ++c) CHECK(same_col(a.column(c), r.column(c)));
    }
}

// ISS-565: a failed message's cells cut by discard_open_rows leave zero bytes behind in the buffers (fixed-width data, string
// data, list children's data, a list<string> child's string data); the kept rows are unchanged.
// frugal: verifies ISS-565
TEST_CASE("discard_open_rows zeroes the cut bytes of every column and child; kept rows unchanged", "[batch][iss565]") {
  constexpr ColumnDesc cols[] = {{"i", HL7C_T_INT32, HL7C_T_INT32, true}, {"s", HL7C_T_STRING, HL7C_T_STRING, true},
                                 {"lf", HL7C_T_LIST, HL7C_T_FLOAT32, false}, {"ls", HL7C_T_LIST, HL7C_T_STRING, false}};
  const auto kept = [](RecordBatch& b) {
    b.append_i32(0, 0x01020304), b.append_bytes(1, "keep"), b.list_push_f32(2, 1.5f), b.end_list(2);
    b.list_push_bytes(3, "kk"), b.end_list(3), b.end_row();
  };
  RecordBatch ref{std::span<const ColumnDesc>(cols)}, b{std::span<const ColumnDesc>(cols)};
  kept(ref), kept(b);
  const auto data_of = [](const RecordBatch& x) {   // the data buffers: i, s, lf's items, ls's item strings
    return std::vector<const Column*>{&x.column(0), &x.column(1), &x.column(2).children[0], &x.column(3).children[0]};
  };
  for (const int how : {0, 1}) {
    INFO("how " << how);
    // the failed message: how 0 one open row (discard_open_rows), how 1 a closed row and an open one (truncate_rows: the
    // roll-back of a message that ended rows before it failed)
    if (how == 1) {
      b.append_i32(0, -1), b.append_bytes(1, "ghost value one"), b.list_push_f32(2, -7.0f), b.list_push_f32(2, -8.0f);
      b.end_list(2), b.list_push_bytes(3, "ghost item"), b.list_push_bytes(3, "ghost"), b.end_list(3), b.end_row();
    }
    b.append_i32(0, -2), b.append_bytes(1, "ghost two"), b.list_push_f32(2, -9.0f), b.end_list(2);
    b.list_push_bytes(3, "ghost three");
    std::vector<std::size_t> was;
    for (const Column* c : data_of(b)) was.push_back(c->data.size());
    if (how == 0) b.discard_open_rows();
    else b.truncate_rows(1);
    REQUIRE(b.rows() == 1);
    for (std::size_t c = 0; c < std::size(cols); ++c) {
      INFO("column " << c);
      CHECK(same_col(ref.column(c), b.column(c)));   // kept row: every buffer as if the failed cells were never written
    }
    const auto got = data_of(b);
    for (std::size_t k = 0; k < got.size(); ++k) {
      INFO("buffer " << k);
      const Column& c = *got[k];
      REQUIRE(was[k] > c.data.size());
      REQUIRE(c.data.capacity() >= was[k]);
      bool zero = true;
      for (std::size_t i = c.data.size(); i < was[k]; ++i) zero = zero && c.data.data()[i] == 0;   // the cut tail, in capacity
      CHECK(zero);
    }
  }
}

// frugal: verifies ISS-273
TEST_CASE("text runs: a call that throws is cut back by discard_open_rows (token cleared); the reopened runs store as append mode",
          "[batch][iss273]") {
  for (const std::size_t pre : {0u, 5u, 8u})
    for (const int how : {0, 1}) {
      INFO("pre " << pre << " how " << how);
      RecordBatch a{std::span<const ColumnDesc>(kRunCols)}, r{std::span<const ColumnDesc>(kRunCols)};
      std::size_t g = 0;
      for (; g < pre; ++g) append_row(a, g), a.end_row(), append_row(r, g), r.end_row();
      RunCol rc[2];
      std::size_t base = 0;
      const auto open = [&] {
        rc[0] = r.open_run(0, 0), rc[1] = r.open_run(1, 0);   // no rows yet: each call grows
        r.set_run_token(3);
        base = static_cast<std::size_t>(r.rows());
      };
      const auto good = [&](std::size_t n) {
        run_rows(r, rc, static_cast<std::size_t>(r.rows()) - base, g, n);
        for (std::size_t j = 0; j < n; ++j) append_row(a, g + j);
        g += n;
        a.end_rows(n), r.end_rows(n);
      };
      open();
      good(3);
      // a failed call of 11 rows, every text cell non-null: how 0 a throw mid-write (a ScopeFill), how 1 end_rows' check (10 int values)
      const std::size_t k0 = static_cast<std::size_t>(r.rows()) - base;
      for (RunCol& x : rc) r.grow_run(x, k0 + 11);
      try {
        for (std::size_t j = 0; j < 10; ++j) {
          rc[0].put_bytes(k0 + j, "ghost value"), rc[1].put_bytes(k0 + j, "ghost");
          r.append_int(2, 9);
        }
        if (how == 0) throw std::runtime_error("fill failed");
        for (RunCol& x : rc) RecordBatch::close_rows(x, 11);
        r.end_rows(11);
        FAIL("end_rows passed with a column short");
      } catch (const std::exception&) {
        r.discard_runs();   // the extractor's OpenRowsGuard
      }
      CHECK(r.run_token() == 0);
      CHECK(r.rows() == a.rows());
      for (std::size_t c = 0; c < std::size(kRunCols); ++c) CHECK(same_col(a.column(c), r.column(c)));   // exact again
      open();
      good(13);
      good(2);
      r.trim_runs();
      for (std::size_t c = 0; c < std::size(kRunCols); ++c) {
        INFO("column " << c);
        CHECK(same_col(a.column(c), r.column(c)));
      }
    }
}

namespace {
// frugal: ISS-300  run columns of every kind ParsePlanExtractor opens (nullable / non-nullable string, nullable float32 and
// timestamp) and one appended column (never a run column)
constexpr ColumnDesc kSized[] = {{"ns", HL7C_T_STRING, HL7C_T_STRING, true}, {"s", HL7C_T_STRING, HL7C_T_STRING, false},
                                 {"f", HL7C_T_FLOAT32, HL7C_T_FLOAT32, true}, {"t", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true},
                                 {"i", HL7C_T_INT32, HL7C_T_INT32, true}};
constexpr std::size_t kSizedRuns = 4;
bool sized_null(std::size_t c, std::size_t g) { return (g + c) % 3 == 0; }
std::string sized_text(std::size_t g) { return "value " + std::to_string(g * 31); }
void sized_append(RecordBatch& a, std::size_t g) {
  if (!sized_null(0, g)) a.append_bytes(0, sized_text(g)); else a.append_null(0);
  a.append_bytes(1, sized_null(1, g) ? std::string() : sized_text(g));
  if (!sized_null(2, g)) a.append_f32(2, static_cast<float>(g) + 0.5f); else a.append_null(2);
  if (!sized_null(3, g)) a.append_int(3, static_cast<std::int64_t>(g) * 1000); else a.append_null(3);
}
void sized_i32(RecordBatch& b, std::size_t g) {
  if (sized_null(4, g)) b.append_null(4); else b.append_i32(4, static_cast<std::int32_t>(g));
}
// rows [g, g + n) at run rows [k0, k0 + n) of r, column 4 appended
void sized_put(RecordBatch& r, RunCol (&rc)[kSizedRuns], std::size_t k0, std::size_t g, std::size_t n) {
  for (std::size_t j = 0; j < n; ++j) {
    if (!sized_null(0, g + j)) rc[0].put_bytes(k0 + j, sized_text(g + j));
    if (!sized_null(1, g + j)) rc[1].put_bytes(k0 + j, sized_text(g + j));
    if (!sized_null(2, g + j)) rc[2].put(k0 + j, static_cast<float>(g + j) + 0.5f);
    if (!sized_null(3, g + j)) rc[3].put(k0 + j, static_cast<std::int64_t>(g + j) * 1000);
    sized_i32(r, g + j);
  }
}
void sized_rows(RecordBatch& a, std::size_t g, std::size_t n) {
  for (std::size_t j = 0; j < n; ++j) sized_append(a, g + j), sized_i32(a, g + j);
  a.end_rows(n);
}
// run_capacity from the buffers: offsets (string) or fixed data, and validity for a nullable column
std::size_t want_run_capacity(const Column& c) {
  const auto len = static_cast<std::size_t>(c.length);
  const std::size_t n = is_varlen(c.desc.type) ? c.offsets.capacity() - 1 - len : c.data.capacity() / fixed_width(c.desc.type) - len;
  return c.desc.nullable ? std::min(n, c.validity.capacity() * 8 - len) : n;
}
// a run column sized to exactly `end` rows: validity, fixed-width slots, offsets (string data is not sized by rows)
void sized_to(const Column& c, std::size_t end) {
  if (c.desc.nullable) CHECK(c.validity.size() == (end + 7) / 8);
  if (is_varlen(c.desc.type)) CHECK(c.offsets.size() == end + 1);
  else CHECK(c.data.size() == end * fixed_width(c.desc.type));
}
}  // namespace

// frugal: verifies ISS-300
TEST_CASE("open runs sized to the call: a high-water batch opens, zeroes and trims only this call's rows", "[batch][iss300]") {
  const std::span<const ColumnDesc> cols(kSized);
  RecordBatch big{cols};   // the stream's high-water batch: one large call
  const std::size_t kBig = 300;
  sized_rows(big, 0, kBig);
  for (const std::size_t pre : {0u, 5u, 8u})
    for (const std::size_t n : {1u, 3u, 9u}) {
      INFO("pre " << pre << " n " << n);
      RecordBatch a{cols}, r{cols};
      r.reserve_like(big);   // a reused batch (the pool's buffers)
      sized_rows(a, 0, pre), sized_rows(r, 0, pre);
      std::size_t g = pre;
      std::size_t vcap[std::size(kSized)], dcap[std::size(kSized)], ocap[std::size(kSized)];
      for (std::size_t c = 0; c < std::size(kSized); ++c) {
        INFO("column " << c);
        CHECK(r.run_fits(c, want_run_capacity(r.column(c))));
        CHECK_FALSE(r.run_fits(c, want_run_capacity(r.column(c)) + 8));
        CHECK(r.run_fits(c, kBig - pre));
        vcap[c] = r.column(c).validity.capacity(), dcap[c] = r.column(c).data.capacity(), ocap[c] = r.column(c).offsets.capacity();
      }
      RunCol rc[kSizedRuns];
      for (std::size_t c = 0; c < kSizedRuns; ++c) r.open_run(rc[c], c, n);
      r.set_run_token(5);
      for (std::size_t c = 0; c < kSizedRuns; ++c) {
        INFO("column " << c);
        const Column& col = r.column(c);
        CHECK(rc[c].rows == n);
        sized_to(col, pre + n);   // not the capacity: nothing past this call's rows was resized or zeroed
        if (col.desc.nullable)
          for (std::size_t k = pre; k < (pre + n + 7) / 8 * 8; ++k) CHECK(((col.validity[k / 8] >> (k % 8)) & 1) == 0);
        if (!is_varlen(col.desc.type))
          for (std::size_t i = pre * fixed_width(col.desc.type); i < col.data.size(); ++i) CHECK(col.data[i] == 0);
      }
      // a second call of 2n rows: the capacity holds them, so the run grows to the capacity (zeroed once for the batch's later
      // calls), still no allocation
      sized_put(r, rc, 0, g, n);
      for (RunCol& x : rc) RecordBatch::close_rows(x, n);
      r.end_rows(n), sized_rows(a, g, n);
      g += n;
      for (RunCol& x : rc) r.grow_run(x, 3 * n);
      for (std::size_t c = 0; c < kSizedRuns; ++c) {
        INFO("column " << c);
        const Column& col = r.column(c);
        CHECK(rc[c].rows >= 3 * n);
        CHECK(rc[c].rows == want_run_capacity(col) + static_cast<std::size_t>(col.length) - pre);   // every buffer at its capacity: the least of them
        if (col.desc.nullable)
          for (std::size_t k = pre + n; k < col.validity.size() * 8; ++k) CHECK(((col.validity[k / 8] >> (k % 8)) & 1) == 0);
      }
      sized_put(r, rc, n, g, 2 * n);
      for (RunCol& x : rc) RecordBatch::close_rows(x, 2 * n);
      r.end_rows(2 * n), sized_rows(a, g, 2 * n);
      r.trim_runs();
      CHECK(r.run_token() == 0);
      for (std::size_t c = 0; c < std::size(kSized); ++c) {
        INFO("column " << c);
        CHECK(same_col(a.column(c), r.column(c)));   // exact append-mode buffers again
        CHECK(r.column(c).validity.capacity() == vcap[c]);   // the high-water buffers were reused, not reallocated
        CHECK(r.column(c).data.capacity() == dcap[c]);
        CHECK(r.column(c).offsets.capacity() == ocap[c]);
      }
    }
}

// frugal: verifies ISS-300
TEST_CASE("open runs sized to the call: a batch without capacity grows on open; a failed call is cut back", "[batch][iss300]") {
  const std::span<const ColumnDesc> cols(kSized);
  for (const std::size_t n : {0u, 1u, 17u}) {
    INFO("n " << n);
    RecordBatch a{cols}, r{cols};
    for (std::size_t c = 0; c < std::size(kSized); ++c) CHECK(r.run_fits(c, want_run_capacity(r.column(c))));
    CHECK_FALSE(r.run_fits(0, 9));   // a new batch: no room
    RunCol rc[kSizedRuns];
    for (std::size_t c = 0; c < kSizedRuns; ++c) {
      r.open_run(rc[c], c, n);   // no capacity: open_run allocates exactly n rows
      sized_to(r.column(c), n);
      CHECK(rc[c].rows == n);
    }
    r.set_run_token(9);
    sized_put(r, rc, 0, 0, n);   // a call that throws before end_rows: discard_runs cuts every column back (column 4 too)
    r.discard_runs();
    CHECK(r.run_token() == 0);
    for (std::size_t c = 0; c < std::size(kSized); ++c) CHECK(same_col(a.column(c), r.column(c)));
    for (std::size_t c = 0; c < kSizedRuns; ++c) r.open_run(rc[c], c, n);
    r.set_run_token(9);
    sized_put(r, rc, 0, 0, n);
    for (RunCol& x : rc) RecordBatch::close_rows(x, n);
    r.end_rows(n), sized_rows(a, 0, n);
    for (std::size_t c = 0; c < kSizedRuns; ++c) sized_to(r.column(c), n);
    r.trim_runs();
    for (std::size_t c = 0; c < std::size(kSized); ++c) CHECK(same_col(a.column(c), r.column(c)));
  }
}

// frugal: verifies ISS-300
// The run-column list travels with the token: a copy, a move and a move-assign of a batch with open runs each trim back to the
// append-mode buffers; a reopen under the same token (ISS-468) does not list a column twice.
TEST_CASE("open runs sized to the call: copy, move and assign carry the run columns; trim visits only them", "[batch][iss300]") {
  const std::span<const ColumnDesc> cols(kSized);
  RecordBatch a{cols}, r{cols, ReserveHint{64, 8, 0}};
  RunCol rc[kSizedRuns];
  for (std::size_t c = 0; c < kSizedRuns; ++c) r.open_run(rc[c], c, 2);
  r.set_run_token(4);
  sized_put(r, rc, 0, 0, 2);
  for (RunCol& x : rc) RecordBatch::close_rows(x, 2);
  r.end_rows(2), sized_rows(a, 0, 2);
  for (std::size_t c = 0; c < kSizedRuns; ++c) r.open_run(rc[c], c, 3);   // the same writer reopens (token still set)
  sized_put(r, rc, 0, 2, 3);
  for (RunCol& x : rc) RecordBatch::close_rows(x, 3);
  r.end_rows(3), sized_rows(a, 2, 3);
  CHECK(r.column(0).offsets.size() == 6);   // the 2 + 3 rows asked for, not the 64-row reservation
  CHECK(r.column(0).data.size() > static_cast<std::size_t>(r.column(0).offsets.back()));   // string data open to its capacity
  const auto exact = [&](const RecordBatch& x) {
    CHECK(x.run_token() == 0);
    for (std::size_t c = 0; c < std::size(kSized); ++c) {
      INFO("column " << c);
      CHECK(same_col(a.column(c), x.column(c)));
    }
  };
  RecordBatch cp{r};
  cp.trim_runs();
  exact(cp);
  RecordBatch as{cols};
  as = RecordBatch{r};
  as.trim_runs();
  exact(as);
  RecordBatch mv{std::move(r)};
  mv.trim_runs();
  exact(mv);
  mv.trim_runs();   // a second trim: nothing listed, nothing open
  exact(mv);
}
