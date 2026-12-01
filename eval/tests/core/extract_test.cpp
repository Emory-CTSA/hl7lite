// End-to-end tests of the extract layer (P6b): small hand-made HL7 2.3 and 2.6 messages (no PHI) -> router plan -> engines -> typed
// appenders -> batch columns, with the counters in BatchReport. The tests build their own column tables; the shipped kinds gain no column.
#include <catch2/catch_test_macros.hpp>
#include "hl7core/testing/source_root.hpp"

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <tuple>
#include <vector>

#include "hl7core/parse/records/batch.hpp"
#include "hl7core/canonical.hpp"
#include "hl7core/parse/extract.hpp"
#include "hl7core/parse/parsers/message.hpp"
#include "hl7core/parse/sites/site.hpp"
#include "hl7core/parse/sites/recipe.hpp"
#include "hl7core/parse/session.hpp"
#include "hl7core/parse/parsers/text.hpp"
#include "hl7core/parse/parsers/time.hpp"
#include "golden_replay.hpp"
#include "test_util.hpp"

using namespace hl7core;
using std::string;

namespace {

// A message of the given HL7 version: MSH-7 and PID-7 dates, PV1-44 admit time and PV1-47 money, then the given OBX segments.
string msg(const string& ver, const string& obx, const string& msh7 = "20240102030405", const string& pid7 = "19800203",
           const string& pv44 = "20240101120000", const string& pv47 = "1234.5") {
  string pv1 = "PV1|1|I";
  for (int i = 3; i <= 44; ++i) pv1 += '|';
  pv1 += pv44;
  pv1 += "|||";
  pv1 += pv47;
  return "MSH|^~\\&|APP|FAC|A|B|" + msh7 + "||ORU^R01|1|P|" + ver + "\rPID|1||123||N^M||" + pid7 + "|F\r" + pv1 + "\r" + obx + "\r";
}

constexpr std::uint32_t kPid = segment_tag("PID"), kPv1 = segment_tag("PV1"), kObx = segment_tag("OBX");

constexpr ColumnDesc kF32[] = {{"value", HL7C_T_FLOAT32, HL7C_T_FLOAT32, true}};
constexpr ColumnDesc kF64[] = {{"d", HL7C_T_FLOAT64, HL7C_T_FLOAT64, true}};
constexpr ColumnDesc kDec[] = {{"mant", HL7C_T_INT64, HL7C_T_INT64, true}, {"scale", HL7C_T_INT8, HL7C_T_INT8, true}};
constexpr ColumnDesc kList[] = {{"samples", HL7C_T_LIST, HL7C_T_FLOAT32, false}};
constexpr ColumnDesc kDt[] = {{"t", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true}, {"p", HL7C_T_UINT8, HL7C_T_UINT8, true},
                              {"z", HL7C_T_INT16, HL7C_T_INT16, true}};
constexpr ColumnDesc kCmp[] = {{"op", HL7C_T_UINT8, HL7C_T_UINT8, true}, {"n1", HL7C_T_FLOAT32, HL7C_T_FLOAT32, true},
                               {"sep", HL7C_T_UINT8, HL7C_T_UINT8, true}, {"n2", HL7C_T_FLOAT32, HL7C_T_FLOAT32, true}};

template <class T>
T cell(const RecordBatch& b, std::size_t col, std::size_t row) {
  T v{};
  std::memcpy(&v, b.column(col).data.data() + row * sizeof(T), sizeof(T));
  return v;
}
bool valid(const RecordBatch& b, std::size_t col, std::size_t row) {
  const Column& c = b.column(col);
  return (c.validity[row / 8] >> (row % 8) & 1) != 0;
}
std::size_t list_len(const RecordBatch& b, std::size_t col, std::size_t row) {
  const Column& c = b.column(col);
  return static_cast<std::size_t>(c.offsets[row + 1] - c.offsets[row]);
}
float list_at(const RecordBatch& b, std::size_t col, std::size_t row, std::size_t i) {
  const Column& c = b.column(col);
  float v;
  std::memcpy(&v, c.children[0].data.data() + (static_cast<std::size_t>(c.offsets[row]) + i) * 4, 4);
  return v;
}

std::shared_ptr<const Site> utc_profile() {
  const LoadResult lr = load_site(R"({"profile_format":1,"name":"t","tz":{"zone":"UTC"}})");
  REQUIRE(lr.ok());
  return lr.site;
}

struct Rig {
  explicit Rig(std::shared_ptr<const Site> p = utc_profile()) : prof(std::move(p)) {}
  std::shared_ptr<const Site> prof;
  TimeParser tp{prof->tz};
  EngineContext ctx{tp};
  ParsePlanExtractor ex{ctx};
  Message m;
  string text;
  BatchReport rep;
  void load(const string& t) {
    text = t;
    REQUIRE(parse(text, m).ok());
    ex.begin(m);
  }
  // one binding of the given columns for (segment tag, field); the segment is the first with that tag
  std::size_t put(std::uint32_t tag, unsigned field, RecordBatch& b, std::size_t ncols, ParsePlanRef forced = {}) {
    for (std::size_t i = 0; i < m.segment_count(); ++i) {
      if (!m.is_segment(i, tag)) continue;
      const ParsePlanRef p = forced.n ? forced : ex.plan(m, i, field);
      const std::size_t s = ex.put(p, m.field(i, field), m, b, 0, ncols, 0, 0, rep);
      b.end_row();
      return s;
    }
    FAIL("segment missing");
    return 0;
  }
};

}  // namespace

// frugal: verifies REQ-055
// frugal: verifies ISS-084
TEST_CASE("extract: NM scalar -> float32 column, 2.3 and 2.6; type plan from OBX.2") {
  for (const char* ver : {"2.3", "2.6"}) {
    Rig r;
    r.load(msg(ver, "OBX|1|NM|X||72.5|bpm"));
    RecordBatch b{std::span<const ColumnDesc>(kF32)};
    CHECK(r.put(kObx, 5, b, 1) == 1);
    REQUIRE(b.rows() == 1);
    CHECK(valid(b, 0, 0));
    CHECK(cell<float>(b, 0, 0) == 72.5f);
    CHECK(r.rep.undecoded == 0);
    // a type with no plan (ST) leaves the field as text: a null in the binding
    r.load(msg(ver, "OBX|1|ST|X||hello"));
    CHECK(r.put(kObx, 5, b, 1) == 0);
    CHECK_FALSE(valid(b, 0, 1));
  }
}

// frugal: verifies REQ-064
TEST_CASE("extract: NA waveform -> list<float32>, counters feed BatchReport") {
  for (const char* ver : {"2.3", "2.6"}) {
    Rig r;
    r.load(msg(ver, "OBX|1|NA|W||1^2.5^-3^16777217"));
    RecordBatch b{std::span<const ColumnDesc>(kList)};
    CHECK(r.put(kObx, 5, b, 1) == 1);
    REQUIRE(list_len(b, 0, 0) == 4);
    CHECK(list_at(b, 0, 0, 0) == 1.0f);
    CHECK(list_at(b, 0, 0, 1) == 2.5f);
    CHECK(list_at(b, 0, 0, 2) == -3.0f);
    CHECK(list_at(b, 0, 0, 3) == 16777216.0f);   // 2^24+1 rounds to the nearest float
    CHECK(r.rep.values.rounded == 1);
    CHECK(r.rep.values.too_wide == 0);
    CHECK_FALSE(r.rep.error);
  }
}

// frugal: verifies REQ-066
TEST_CASE("extract: a too_wide token is stored (nearest float), counted, and flags the batch with a position") {
  Rig r;
  r.load(msg("2.6", "OBX|1|NM|X||123456789012"));
  RecordBatch b{std::span<const ColumnDesc>(kF32)};
  BatchReport rep;
  std::size_t obx = 0;
  for (; obx < r.m.segment_count(); ++obx)
    if (r.m.is_segment(obx, kObx)) break;
  CHECK(r.ex.put(r.ex.plan(r.m, obx, 5), r.m.field(obx, 5), r.m, b, 0, 1, 7, 42, rep) == 1);
  b.end_row();
  CHECK(cell<float>(b, 0, 0) == 123456789012.0f);
  CHECK(rep.values.too_wide == 1);
  CHECK(rep.error);
  CHECK(rep.first_too_wide.index == 7);
  CHECK(rep.first_too_wide.pos == 42);
}

// frugal: verifies REQ-053
TEST_CASE("extract: float32 boundaries (int32, 2^24, 8/9 digits, 30 digits) count too_wide and set the error; exponent forms are bad for f32, accepted by f64") {
  struct Out {
    BatchReport rep;
    float f = 0;
    double d = 0;
    bool stored = false;
  };
  auto run = [](const string& tok, const char* plan_name, const ColumnDesc* cd) {
    Rig r;
    r.load(msg("2.6", "OBX|1|NM|X||" + tok));
    std::size_t obx = 0;
    for (; obx < r.m.segment_count(); ++obx)
      if (r.m.is_segment(obx, kObx)) break;
    const PlanRoutingTable& rt = PlanRoutingTable::builtin();
    ParsePlanRef p = r.ex.plan(r.m, obx, 5);
    for (std::uint8_t id = 0; id < 255; ++id)
      if (rt.plan_name(id) == plan_name) { p = rt.plan(id); break; }
    RecordBatch b{std::span<const ColumnDesc>(cd, 1)};
    Out o;
    r.ex.put(p, r.m.field(obx, 5), r.m, b, 0, 1, 3, 17, o.rep);
    b.end_row();
    o.stored = valid(b, 0, 0);
    if (o.stored) {
      if (cd->type == HL7C_T_FLOAT32) o.f = cell<float>(b, 0, 0);
      else o.d = cell<double>(b, 0, 0);
    }
    return o;
  };
  // beyond int32: too_wide + error with record index and field offset; stored as the nearest float
  Out o = run("2147483648", "nm_f32", kF32);
  CHECK(o.rep.values.too_wide == 1);
  CHECK(o.rep.error);
  CHECK(o.rep.first_too_wide.index == 3);
  CHECK(o.rep.first_too_wide.pos == 17);
  CHECK(o.stored);
  CHECK(o.f == 2147483648.0f);
  // int32 max: inside the range rules (rounded to the nearest float), no error
  o = run("2147483647", "nm_f32", kF32);
  CHECK(o.rep.values.too_wide == 0);
  CHECK_FALSE(o.rep.error);
  CHECK(o.rep.values.rounded == 1);
  // 2^24 exact; 2^24 + 1 is rounded, not an error
  o = run("16777216", "nm_f32", kF32);
  CHECK((o.rep.values.too_wide == 0 && o.rep.values.rounded == 0 && o.f == 16777216.0f));
  o = run("16777217", "nm_f32", kF32);
  CHECK((o.rep.values.too_wide == 0 && o.rep.values.rounded == 1 && o.f == 16777216.0f));
  // decimals: 8 digits pass, 9 digits are too wide
  o = run("1234567.8", "nm_f32", kF32);
  CHECK((o.rep.values.too_wide == 0 && !o.rep.error));
  o = run("1234567.89", "nm_f32", kF32);
  CHECK((o.rep.values.too_wide == 1 && o.rep.error && o.stored));
  // 30 digits, and a token beyond float range (stored as +inf), through the NA list plan
  for (const char* tok : {"123456789012345678901234567890", "1234567890123456789012345678901234567890123"}) {
    Rig r;
    r.load(msg("2.6", string("OBX|1|NA|W||1^") + tok));
    std::size_t obx = 0;
    for (; obx < r.m.segment_count(); ++obx)
      if (r.m.is_segment(obx, kObx)) break;
    RecordBatch b{std::span<const ColumnDesc>(kList)};
    BatchReport rep;
    r.ex.put(r.ex.plan(r.m, obx, 5), r.m.field(obx, 5), r.m, b, 0, 1, 5, 9, rep);
    b.end_row();
    REQUIRE(list_len(b, 0, 0) == 2);
    CHECK(rep.values.too_wide == 1);
    CHECK(rep.error);
    CHECK(rep.first_too_wide.index == 5);
    CHECK(rep.first_too_wide.pos == 9);
    CHECK(list_at(b, 0, 0, 1) == std::strtof(tok, nullptr));   // nearest float, +inf beyond range
  }
  // exponent forms: f32 counts them bad (nothing stored); f64 accepts them via parse_double
  o = run("1e3", "nm_f32", kF32);
  CHECK((o.rep.values.bad == 1 && !o.stored && !o.rep.error));
  o = run("1e3", "nm_f64", kF64);
  CHECK((o.rep.values.bad == 0 && o.stored && o.d == 1000.0));
}

// frugal: verifies REQ-053
// One token table through every path: decode_floats (alone, in a long uniform run = locked kernels, and in mixed fields at several window offsets), the int32
// engine (a plain integer that fits is stored; too wide is bad: it has no too_wide count) and the f32 extractor plan (BatchReport error and position).
TEST_CASE("REQ-053 boundary tokens classify identically in decode_floats (window, lock), decode_ints<int32_t> and the extractor") {
  enum V { ok, rounded, wide, bad };
  struct T {
    const char* s;
    V f32;
    bool i32;
  };
  const T toks[] = {{"2147483647", rounded, true},  {"2147483648", wide, false}, {"-2147483648", rounded, true}, {"-2147483649", wide, false},
                    {"16777216", ok, true},         {"16777217", rounded, true}, {"1234567.8", ok, false},      {"1234567.89", wide, false},
                    {"12345678.0", wide, false},    {"0.16777217", rounded, false},
                    {"123456789012345678901234567890", wide, false}, {"1e3", bad, false}, {"1.5e2", bad, false}};
  const Separators sp;
  for (const T& t : toks) {
    CAPTURE(t.s);
    const float want = std::strtof(t.s, nullptr);
    const auto f32 = [&](const string& s, std::size_t copies, std::size_t pre) {
      NumberCounts c;
      std::vector<float> out(pre + copies + 64);
      const std::size_t n = decode_floats(s, sp, out.data(), out.size(), c);
      const std::size_t k = t.f32 == bad ? 0 : copies;
      CHECK(c.bad == (t.f32 == bad ? copies : 0));
      CHECK(c.too_wide == (t.f32 == wide ? copies : 0));
      CHECK(c.rounded == (t.f32 == rounded ? copies : 0));
      CHECK(c.parsed == pre + k);
      REQUIRE(n == pre + k);
      for (std::size_t i = pre; i < n; ++i) CHECK(out[i] == want);   // the nearest float, +-inf beyond range (never widened)
    };
    f32(t.s, 1, 0);
    string many;
    for (unsigned i = 0; i < 40; ++i) many += (i ? "~" : "") + string(t.s);   // long uniform run: the locked kernels
    f32(many, 40, 0);
    for (const unsigned pre : {1u, 3u, 9u, 17u}) {                              // mixed fields: the token at several window offsets
      string s;
      for (unsigned i = 0; i < pre; ++i) s += "12.5~";
      f32(s + t.s, 1, pre);
    }
    for (const string& s : {string(t.s), many}) {
      IntCount c;
      std::vector<std::int32_t> out(64);
      const std::size_t copies = s.size() == string(t.s).size() ? 1 : 40;
      const std::size_t n = decode_ints<std::int32_t>(s, sp, out.data(), out.size(), c);
      CHECK(c.parsed == (t.i32 ? copies : 0));
      CHECK(c.bad == (t.i32 ? 0 : copies));
      CHECK(n == (t.i32 ? std::min<std::size_t>(copies, 64) : 0));
      if (t.i32) CHECK(out[0] == static_cast<std::int32_t>(std::strtoll(t.s, nullptr, 10)));
    }
    Rig r;
    r.load(msg("2.6", string("OBX|1|NM|X||") + t.s));
    std::size_t obx = 0;
    for (; obx < r.m.segment_count(); ++obx)
      if (r.m.is_segment(obx, kObx)) break;
    RecordBatch b{std::span<const ColumnDesc>(kF32)};
    BatchReport rep;
    r.ex.put(r.ex.plan(r.m, obx, 5), r.m.field(obx, 5), r.m, b, 0, 1, 3, 17, rep);
    b.end_row();
    CHECK(rep.values.too_wide == (t.f32 == wide ? 1u : 0u));
    CHECK(rep.values.rounded == (t.f32 == rounded ? 1u : 0u));
    CHECK(rep.values.bad == (t.f32 == bad ? 1u : 0u));
    CHECK(rep.error == (t.f32 == wide));
    if (t.f32 == wide) {
      CHECK(rep.first_too_wide.index == 3);
      CHECK(rep.first_too_wide.pos == 17);
    }
    CHECK(valid(b, 0, 0) == (t.f32 != bad));
    if (t.f32 != bad) CHECK(cell<float>(b, 0, 0) == want);
  }
}

// frugal: verifies REQ-064
TEST_CASE("extract: SN -> cmp group when the binding has one; otherwise the first number fills a float column and cmp is undecoded") {
  Rig r;
  r.load(msg("2.6", "OBX|1|SN|X||>=^2^-^3"));
  RecordBatch b{std::span<const ColumnDesc>(kCmp)};
  CHECK(r.put(kObx, 5, b, 4) == 1);
  CHECK(cell<std::uint8_t>(b, 0, 0) == static_cast<std::uint8_t>(CmpOp::ge));
  CHECK(cell<float>(b, 1, 0) == 2.0f);
  CHECK(cell<std::uint8_t>(b, 2, 0) == static_cast<std::uint8_t>(SnSep::dash));
  CHECK(cell<float>(b, 3, 0) == 3.0f);
  CHECK(r.rep.undecoded == 0);
  RecordBatch v{std::span<const ColumnDesc>(kF32)};
  CHECK(r.put(kObx, 5, v, 1) == 1);
  CHECK(cell<float>(v, 0, 0) == 2.0f);
  CHECK(r.rep.undecoded == 3);   // the comparator (no cmp group), SN.3 (no uint8 column) and SN.4 (no second float column)
}

// frugal: verifies REQ-064
TEST_CASE("extract: CQ -> float32 (CQ.1), units stay text") {
  for (const char* ver : {"2.3", "2.6"}) {
    Rig r;
    r.load(msg(ver, "OBX|1|CQ|X||12.5^mg"));
    RecordBatch b{std::span<const ColumnDesc>(kF32)};
    CHECK(r.put(kObx, 5, b, 1) == 1);
    CHECK(cell<float>(b, 0, 0) == 12.5f);
    CHECK(r.rep.undecoded == 0);
  }
}

// frugal: verifies REQ-064
TEST_CASE("extract: TS dates in MSH-7, PID-7 and PV1-44 -> dt group (UTC ns, digits given, zone), 2.3 and 2.6") {
  for (const char* ver : {"2.3", "2.6"}) {
    Rig r;
    r.load(msg(ver, "OBX|1|NM|X||1", "20240102030405", "19800203", "202401011200+0100"));
    const struct { std::uint32_t tag; unsigned field; std::int64_t ns; unsigned prec; int zone; } want[] = {
        {segment_tag("MSH"), 7, 1704164645000000000LL, 14, 0},
        {kPid, 7, 318384000000000000LL, 8, 0},
        {kPv1, 44, 1704106800000000000LL, 12, 60},
    };
    for (const auto& w : want) {
      RecordBatch b{std::span<const ColumnDesc>(kDt)};
      INFO(ver << " " << w.field);
      CHECK(r.put(w.tag, w.field, b, 3) == 1);
      CHECK(valid(b, 0, 0));
      CHECK(cell<std::int64_t>(b, 0, 0) == w.ns);
      CHECK(cell<std::uint8_t>(b, 1, 0) == w.prec);
      CHECK(cell<std::int16_t>(b, 2, 0) == w.zone);
    }
    // a bad date is counted and stored as null
    r.load(msg(ver, "OBX|1|NM|X||1", "2024XX02", "19800203", "20240101"));
    RecordBatch b{std::span<const ColumnDesc>(kDt)};
    CHECK(r.put(segment_tag("MSH"), 7, b, 3) == 0);
    CHECK_FALSE(valid(b, 0, 0));
    CHECK(r.rep.values.bad == 1);
  }
}

// ISS-119: an extractor is one fold-resolution stream; ISS-267: each store call begins the message on the extractor's own
// stream (MSH-7 anchor per sender); MSH-7 of one sender's messages across the November change.
// frugal: verifies REQ-020
// frugal: verifies ISS-267
TEST_CASE("extract: MSH-7 of a sender's messages resolves the DST fold per extractor (own stream begun per store call)") {
  const LoadResult lr = load_site(R"({"profile_format":1,"name":"t","tz":{"zone":"America/New_York"}})");
  REQUIRE(lr.ok());
  Rig r(lr.site);
  ParsePlanExtractor::StoreBinding sb;
  ParsePlanExtractor::StoreBinding::Item it{.tag = segment_tag("MSH"), .field = 7, .col = 0, .ncols = 3};
  it.first_rep = true, it.comp = 1;
  sb.items = {it};
  sb.extras_col = ParsePlanExtractor::StoreBinding::kNoExtras;
  sb.store_unbound = false;
  auto msh7 = [&](const char* ts) {
    r.load(msg("2.6", "OBX|1|NM|X||1", ts, "19800203", "20240101"));
    RecordBatch b{std::span<const ColumnDesc>(kDt)};
    r.ex.store_message(r.m, b, sb, r.rep);
    b.end_row();
    REQUIRE(b.rows() == 1);
    return std::pair{cell<std::int64_t>(b, 0, 0), static_cast<int>(cell<std::int16_t>(b, 2, 0))};
  };
  auto at = [&](const char* s) { return std::pair{r.tp.parse(s).utc_ns, r.tp.parse(s).offset_minutes}; };
  CHECK(msh7("20241103011000") == at("20241103011000-0400"));
  CHECK(msh7("20241103015800") == at("20241103015800-0400"));
  CHECK(msh7("20241103010200") == at("20241103010200-0500"));  // 56 minutes back: the fold step
  CHECK(msh7("20241103013000") == at("20241103013000-0500"));
  CHECK(msh7("20241103021000") == at("20241103021000-0500"));
  CHECK(msh7("20240310023000") == at("20240310033000-0400"));  // gap: shifted forward (a far anchor: the sender is kept)
  CHECK(msh7("20241103015000") == at("20241103015000-0500"));  // the sender is still on the second occurrence
  CHECK(msh7("20241103010000") == at("20241103010000-0500"));
  r.ex.reset_time_stream();
  CHECK(msh7("20241103010000") == at("20241103010000-0400"));
}

// frugal: verifies REQ-064
// frugal: verifies REQ-054
// frugal: verifies ISS-098
TEST_CASE("extract: money PV1-47 routes to the dec plan (exact); a double or float column is no place for it and is counted undecoded") {
  for (const char* ver : {"2.3", "2.6"}) {
    Rig r;
    r.load(msg(ver, "OBX|1|NM|X||1"));
    std::size_t pv1 = 0;
    for (; pv1 < r.m.segment_count(); ++pv1)
      if (r.m.is_segment(pv1, kPv1)) break;
    const ParsePlanRef p = r.ex.plan(r.m, pv1, 47);
    REQUIRE(p.n == 1);
    CHECK(PlanRoutingTable::builtin().plan_name(p.id) == "nm_dec");
    RecordBatch d{std::span<const ColumnDesc>(kDec)};
    CHECK(r.put(kPv1, 47, d, 2) == 1);
    CHECK(cell<std::int64_t>(d, 0, 0) == 12345);
    CHECK(cell<std::int8_t>(d, 1, 0) == 1);
    RecordBatch f{std::span<const ColumnDesc>(kF64)};   // a double column does not take a dec group
    CHECK(r.put(kPv1, 47, f, 1) == 0);
    CHECK_FALSE(valid(f, 0, 0));
    CHECK(r.rep.undecoded == 1);
  }
}

TEST_CASE("extract: a value_rules plan overrides the type plan (Resolver::plan_for), via the same put") {
  const string doc = R"j({"profile_format":1,"name":"t","value_rules":[
    {"id":"wide","plan":"nm_f64","tests":[{"field":"OBX.3","when":{"c1":"BIG"}}]}]})j";
  LoadResult lr = load_site(doc);
  REQUIRE(lr.ok());
  Resolver res(lr.site, 4);
  Rig r;
  r.load(msg("2.6", "OBX|1|NM|BIG||123456789012.25"));
  std::size_t obx = 0;
  for (; obx < r.m.segment_count(); ++obx)
    if (r.m.is_segment(obx, kObx)) break;
  const ParsePlanRef ruled = res.plan_for(r.m, obx, 5), typed = r.ex.plan(r.m, obx, 5);
  CHECK(PlanRoutingTable::builtin().plan_name(ruled.id) == "nm_f64");
  CHECK(PlanRoutingTable::builtin().plan_name(typed.id) == "nm_f32");
  RecordBatch b{std::span<const ColumnDesc>(kF64)};
  CHECK(r.put(kObx, 5, b, 1, ruled) == 1);
  CHECK(cell<double>(b, 0, 0) == 123456789012.25);   // exact in a double, which float32 would round
  CHECK(r.rep.values.too_wide == 0);
}

// frugal: verifies ISS-535
// frugal: verifies ISS-539
TEST_CASE("extract: reset_stream, reset_adt_state, site_debug_log and release_parse_index on a ParsePlanExtractor without a site do not crash") {
  Rig r;   // built from the EngineContext only: no site
  r.ex.reset_stream();
  r.ex.reset_adt_state();
  r.ex.site_debug_log(nullptr, nullptr);
  r.ex.release_parse_index();
  SUCCEED();
}

// frugal: verifies REQ-055
// frugal: verifies DES-041
TEST_CASE("extract: ParsePlanExtractor routes through profile value_rules (OBR.4 class and OBX.2); no rules leaves routing unchanged") {
  const string doc = R"j({"profile_format":1,"name":"t","tz":{"zone":"UTC"},"value_rules":[
    {"id":"wave_na","plan":"na_f32","tests":[{"field":"OBR.4","when":{"c2":{"contains":"MDC_OBS_WAVE"}}},{"field":"OBX.2","when":{"c1":"NA"}}]},
    {"id":"nm64","plan":"nm_f64","tests":[{"field":"OBX.2","when":{"c1":"NM"}}]}]})j";
  LoadResult lr = load_site(doc);
  REQUIRE(lr.ok());
  const PlanRoutingTable& rt = PlanRoutingTable::builtin();
  auto obx_of = [](const Message& m) {
    std::size_t i = 0;
    for (; i < m.segment_count(); ++i)
      if (m.is_segment(i, kObx)) break;
    return i;
  };
  const string vital = "OBR|1|||8867-4^HR\rOBX|1|NM|X||123456789012.25", wave = "OBR|1|||69121^MDC_OBS_WAVE_ECG\rOBX|1|NA|W||1^2.5^3",
               wave_nm = "OBR|1|||69121^MDC_OBS_WAVE_ECG\rOBX|1|NM|X||1.5";
  Rig r(lr.site);
  r.ex.set_value_rules(lr.site);
  REQUIRE(r.ex.has_rules());
  r.load(msg("2.6", vital));
  CHECK(rt.plan_name(r.ex.plan(r.m, obx_of(r.m), 5).id) == "nm_f64");
  RecordBatch b{std::span<const ColumnDesc>(kF64)};
  CHECK(r.put(kObx, 5, b, 1) == 1);
  CHECK(cell<double>(b, 0, 0) == 123456789012.25);   // exact: a double, not a float
  r.load(msg("2.6", wave));
  CHECK(rt.plan_name(r.ex.plan(r.m, obx_of(r.m), 5).id) == "na_f32");
  r.load(msg("2.6", wave_nm));
  CHECK(rt.plan_name(r.ex.plan(r.m, obx_of(r.m), 5).id) == "nm_f64");   // waveform class but not NA: float64
  r.load(msg("2.6", "OBX|1|NM|X||1"));   // no OBR: the OBR test fails; the NM rule still holds
  CHECK(rt.plan_name(r.ex.plan(r.m, obx_of(r.m), 5).id) == "nm_f64");
  r.load(msg("2.6", "OBX|1|ST|X||hi"));   // no rule holds: the router answer (text)
  CHECK(r.ex.plan(r.m, obx_of(r.m), 5).none());

  // a profile without value_rules builds no resolver and routes as before
  Rig q;
  q.ex.set_value_rules(q.prof);
  CHECK_FALSE(q.ex.has_rules());
  q.load(msg("2.6", vital));
  CHECK(rt.plan_name(q.ex.plan(q.m, obx_of(q.m), 5).id) == "nm_f32");
  q.load(msg("2.6", wave));
  CHECK(rt.plan_name(q.ex.plan(q.m, obx_of(q.m), 5).id) == "na_f32");
}

// frugal: verifies ISS-443
TEST_CASE("value_rules: a test on OBR reads the OBX's own (nearest preceding) OBR, not the first OBR; per parent memo") {
  const string doc = R"j({"profile_format":1,"name":"t","tz":{"zone":"UTC"},"value_rules":[
    {"id":"b64","plan":"nm_f64","tests":[{"field":"OBR.4","when":{"c1":"B"}}]}]})j";
  LoadResult lr = load_site(doc);
  REQUIRE(lr.ok());
  const PlanRoutingTable& rt = PlanRoutingTable::builtin();
  // segments: MSH OBX(no parent) OBR(A) OBX OBX OBR(B) OBX OBR(A) OBX
  const string body = "OBX|1|NM|Z||0\rOBR|1|||A\rOBX|1|NM|X||1\rOBX|2|NM|X||2\rOBR|2|||B\rOBX|1|NM|Y||3\rOBR|3|||A\rOBX|1|NM|W||4";
  // by segment index - 1; the first OBX has no OBR before it: the OBR test fails, the router answer
  const char* const want[] = {"nm_f32", "", "nm_f32", "nm_f32", "", "nm_f64", "", "nm_f32"};
  Rig r(lr.site);
  r.ex.set_value_rules(lr.site);
  r.load("MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\r" + body + "\r");
  REQUIRE(r.m.segment_count() == 9);
  for (const bool down : {false, true})   // ascending (the begun message's scan) and descending queries agree
    for (std::size_t k = 0; k < 8; ++k) {
      const std::size_t s = down ? 8 - k : k + 1;
      if (!r.m.is_segment(s, kObx)) continue;
      INFO(s);
      CHECK(rt.plan_name(r.ex.plan(r.m, s, 5).id) == want[s - 1]);
    }
  Resolver res(lr.site, 4);   // no begin_message: nothing cached, the same answers
  for (std::size_t s = 1; s < 9; ++s)
    if (r.m.is_segment(s, kObx)) CHECK(rt.plan_name(res.plan_for(r.m, s, 5).id) == want[s - 1]);
}

// ---- P6c: store everything (undecoded values go to the extras column as raw text; decoded ones are not duplicated) ----

namespace {

constexpr ColumnDesc kExtras = {"ex", HL7C_T_EXTRAS, HL7C_T_EXTRAS, false};
// OBX.5 -> f32 (col 0), PV1.47 money -> f32 (col 1, no double column), MSH.7 -> dt (cols 2..4), extras (col 5)
constexpr ColumnDesc kAll[] = {kF32[0], {"m", HL7C_T_FLOAT32, HL7C_T_FLOAT32, true}, kDt[0], kDt[1], kDt[2], kExtras};
constexpr ColumnDesc kF32X[] = {kF32[0], kExtras};
constexpr ColumnDesc kF64X[] = {kF64[0], kExtras};
constexpr ColumnDesc kDecX[] = {kDec[0], kDec[1], kExtras};
constexpr ColumnDesc kCmpX[] = {kCmp[0], kCmp[1], kCmp[2], kCmp[3], kExtras};

struct Ex {
  string seg;
  int set, field, rep, comp, sub;
  string raw;
};
std::vector<Ex> extras_of(const RecordBatch& b, std::size_t col, std::size_t row) {
  const Column& c = b.column(col);
  const auto i32 = [&](std::size_t ch, std::size_t j) {
    std::int32_t v;
    std::memcpy(&v, c.children[ch].data.data() + j * 4, 4);
    return static_cast<int>(v);
  };
  const auto str = [&](std::size_t ch, std::size_t j) {
    const Column& k = c.children[ch];
    return string(reinterpret_cast<const char*>(k.data.data()) + k.offsets[j], static_cast<std::size_t>(k.offsets[j + 1] - k.offsets[j]));
  };
  std::vector<Ex> out;
  for (auto j = static_cast<std::size_t>(c.offsets[row]); j < static_cast<std::size_t>(c.offsets[row + 1]); ++j)
    out.push_back({str(0, j), i32(1, j), i32(2, j), i32(3, j), i32(4, j), i32(5, j), str(6, j)});
  return out;
}
// the extras at (segment, set_id, field), in order
std::vector<Ex> at(const std::vector<Ex>& all, const string& seg, int set, int field) {
  std::vector<Ex> out;
  for (const Ex& e : all)
    if (e.seg == seg && e.set == set && e.field == field) out.push_back(e);
  return out;
}

struct Stored {
  ParsePlanExtractor::StoreResult res;
  std::vector<Ex> ex;
};
// One row: the message through store_message into a batch of `cols` (the last column is the extras column).
Stored store(Rig& r, const string& text, std::span<const ColumnDesc> cols, std::vector<ParsePlanExtractor::StoreBinding::Item> items, RecordBatch& b) {
  r.load(text);
  ParsePlanExtractor::StoreBinding sb;
  sb.items = std::move(items);
  sb.extras_col = cols.size() - 1;
  Stored s;
  s.res = r.ex.store_message(r.m, b, sb, r.rep);
  b.end_row();
  s.ex = extras_of(b, sb.extras_col, 0);
  return s;
}

std::size_t ntok(std::string_view f) {   // non-empty pieces between ~ ^ &
  std::size_t n = 0;
  bool in = false;
  for (const char ch : f) {
    const bool sep = ch == '~' || ch == '^' || ch == '&';
    n += !sep && !in;
    in = !sep;
  }
  return n;
}

}  // namespace

// frugal: verifies REQ-055
// frugal: verifies REQ-064
// frugal: verifies REQ-066
// frugal: verifies ISS-084
TEST_CASE("store: whole message, 2.3 and 2.6: decoded values typed and absent from extras, every other field raw, round trip") {
  for (const char* ver : {"2.3", "2.6"}) {
    INFO(ver);
    Rig r;
    const string text = msg(ver, "OBX|1|NM|X||72.5|bpm") + "OBX|2|ST|X||hello\\F\\world||\rZXY|1|a^b|c~d\r";
    RecordBatch b{std::span<const ColumnDesc>(kAll)};
    const Stored s = store(r, text, kAll, {{.tag = kObx, .field = 5, .col = 0, .ncols = 1},
                                                    {.tag = kPv1, .field = 47, .col = 1, .ncols = 1},
                                                    {.tag = segment_tag("MSH"), .field = 7, .col = 2, .ncols = 3}}, b);
    CHECK(s.res.typed == 2);   // OBX.5 and MSH.7
    CHECK(valid(b, 0, 0));
    CHECK(cell<float>(b, 0, 0) == 72.5f);
    CHECK_FALSE(valid(b, 1, 0));   // money with no double column: not decoded
    CHECK(valid(b, 2, 0));
    CHECK(cell<std::int64_t>(b, 2, 0) == 1704164645000000000LL);
    // decoded: absent from extras; undecoded: present, raw, whole field = component 0
    CHECK(at(s.ex, "OBX", 1, 5).empty());
    CHECK(at(s.ex, "MSH", 1, 7).empty());
    const auto money = at(s.ex, "PV1", 1, 47);
    REQUIRE(money.size() == 1);
    CHECK(money[0].raw == "1234.5");
    CHECK((money[0].rep == -1 && money[0].comp == -1 && money[0].sub == -1));
    REQUIRE(at(s.ex, "OBX", 1, 6).size() == 1);
    CHECK(at(s.ex, "OBX", 1, 6)[0].raw == "bpm");
    REQUIRE(at(s.ex, "OBX", 2, 5).size() == 1);
    CHECK(at(s.ex, "OBX", 2, 5)[0].raw == "hello\\F\\world");   // text field, escape stored raw
    REQUIRE(at(s.ex, "ZXY", 1, 2).size() == 1);
    CHECK(at(s.ex, "ZXY", 1, 2)[0].raw == "a^b");   // Z-segment, not split
    REQUIRE(at(s.ex, "ZXY", 1, 3).size() == 1);
    CHECK(at(s.ex, "ZXY", 1, 3)[0].raw == "c~d");
    CHECK(at(s.ex, "OBX", 2, 7).empty());   // empty fields store nothing
    // every whole-field extra is byte-identical to the message's field at that position
    for (const Ex& e : s.ex) {
      if (e.comp != -1) continue;
      int seen = 0;
      bool found = false;
      for (std::size_t i = 0; i < r.m.segment_count(); ++i) {
        if (r.m.segment_name(i) != e.seg || ++seen != e.set) continue;
        CHECK(r.m.field(i, static_cast<std::size_t>(e.field)) == e.raw);
        found = true;
      }
      CHECK(found);
    }
    // round trip: stored value count == non-empty token count (a decoded field counts its tokens, any other field counts once)
    std::size_t want = 0;
    bool obx5 = false;
    for (std::size_t i = 0; i < r.m.segment_count(); ++i)
      r.m.for_each_field(i, [&](std::size_t n, std::string_view f) {
        if (f.empty()) return;
        const bool bound = (r.m.is_segment(i, kObx) && n == 5 && !obx5 && (obx5 = true)) || (r.m.is_segment(i, kPv1) && n == 47) ||
                           (r.m.segment_name(i) == "MSH" && n == 7);
        want += bound ? ntok(f) : 1;
      });
    CHECK(s.res.typed + s.res.extras == want);
    CHECK(r.rep.undecoded == s.res.extras);
    CHECK(r.rep.values.bad == 0);
  }
}

// frugal: verifies REQ-055
TEST_CASE("store: bad token and a second repetition of a scalar target are kept as raw text at their position") {
  for (const char* ver : {"2.3", "2.6"}) {
    INFO(ver);
    Rig r;
    RecordBatch b{std::span<const ColumnDesc>(kF32X)};
    const Stored s = store(r, msg(ver, "OBX|1|NM|X||5~x~7"), kF32X, {{.tag = kObx, .field = 5, .col = 0, .ncols = 1}}, b);
    CHECK(cell<float>(b, 0, 0) == 5.0f);
    const auto e = at(s.ex, "OBX", 1, 5);
    REQUIRE(e.size() == 2);
    CHECK((e[0].raw == "x" && e[0].rep == 1 && e[0].comp == 0 && e[0].sub == -1));
    CHECK((e[1].raw == "7" && e[1].rep == 2 && e[1].comp == 0 && e[1].sub == -1));
    CHECK(r.rep.values.bad == 1);   // the counter is unchanged by keeping the text
    // a single bad token is the whole field
    RecordBatch c{std::span<const ColumnDesc>(kF32X)};
    Rig r2;
    const Stored t = store(r2, msg(ver, "OBX|1|NM|X||12abc"), kF32X, {{.tag = kObx, .field = 5, .col = 0, .ncols = 1}}, c);
    CHECK_FALSE(valid(c, 0, 0));
    const auto g = at(t.ex, "OBX", 1, 5);
    REQUIRE(g.size() == 1);
    CHECK((g[0].raw == "12abc" && g[0].rep == -1 && g[0].comp == -1 && g[0].sub == -1));
    CHECK(r2.rep.values.bad == 1);
  }
}

// frugal: verifies REQ-055
TEST_CASE("store: a segment name with an invalid UTF-8 byte is stored escaped as \\xNN; no throw, raw field text intact") {
  for (const char* ver : {"2.3", "2.6"}) {
    INFO(ver);
    Rig r;
    RecordBatch b{std::span<const ColumnDesc>(kF32X)};
    const string text = msg(ver, string("Z\xFF") + "Z|a^b|c");
    Stored s;
    REQUIRE_NOTHROW(s = store(r, text, kF32X, {{.tag = kObx, .field = 5, .col = 0, .ncols = 1}}, b));
    const auto e1 = at(s.ex, "Z\\xFFZ", 1, 1);
    REQUIRE(e1.size() == 1);
    CHECK(e1[0].raw == "a^b");
    const auto e2 = at(s.ex, "Z\\xFFZ", 1, 2);
    REQUIRE(e2.size() == 1);
    CHECK(e2[0].raw == "c");
    CHECK(r.rep.escaped_names == 1);
  }
}

// frugal: verifies ISS-469
TEST_CASE("store: an escaped segment name keeps its valid 4-byte UTF-8 sequence") {
  Rig r;
  RecordBatch b{std::span<const ColumnDesc>(kF32X)};
  const string text = msg("2.6", string("\xF0\x9F\x98\x80\xFF") + "|a");   // U+1F600 and a stray 0xFF
  Stored s;
  REQUIRE_NOTHROW(s = store(r, text, kF32X, {{.tag = kObx, .field = 5, .col = 0, .ncols = 1}}, b));
  const auto e = at(s.ex, "\xF0\x9F\x98\x80\\xFF", 1, 1);
  REQUIRE(e.size() == 1);
  CHECK(e[0].raw == "a");
  CHECK(r.rep.escaped_names == 1);
}

// frugal: verifies REQ-054
// frugal: verifies ISS-098
TEST_CASE("extract: dec is exact, signs and scale kept; 19+ digits are rounded, counted too_wide and kept as text; int64 is exact") {
  struct Case { const char* text; std::int64_t mant; int scale; };
  for (const Case& c : {Case{"0.05", 5, 2}, Case{"-12.50", -1250, 2}, Case{"100", 100, 0}, Case{"123456789012345678", 123456789012345678LL, 0}}) {
    INFO(c.text);
    Rig r;
    r.load(msg("2.6", "OBX|1|NM|X||1", "20240102030405", "19800203", "20240101120000", c.text));
    RecordBatch d{std::span<const ColumnDesc>(kDec)};
    CHECK(r.put(kPv1, 47, d, 2) == 1);
    CHECK(cell<std::int64_t>(d, 0, 0) == c.mant);
    CHECK(cell<std::int8_t>(d, 1, 0) == c.scale);
    CHECK(r.rep.values.too_wide == 0);
  }
  {   // a token that is not a number: null, counted bad
    Rig r;
    r.load(msg("2.6", "OBX|1|NM|X||1", "20240102030405", "19800203", "20240101120000", "12x"));
    RecordBatch d{std::span<const ColumnDesc>(kDec)};
    CHECK(r.put(kPv1, 47, d, 2) == 0);
    CHECK_FALSE(valid(d, 0, 0));
    CHECK_FALSE(valid(d, 1, 0));
    CHECK(r.rep.values.bad == 1);
  }
  {   // 21 digits: stored to 18 digits, counted too_wide with the batch error flag, and the exact text is kept in extras
    Rig r;
    RecordBatch d{std::span<const ColumnDesc>(kDecX)};
    const Stored s = store(r, msg("2.6", "OBX|1|NM|X||1", "20240102030405", "19800203", "20240101120000", "123456789012345678901.5"), kDecX,
                           {{.tag = kPv1, .field = 47, .col = 0, .ncols = 2}}, d);
    CHECK(cell<std::int64_t>(d, 0, 0) == 123456789012345679LL);   // 18 digits, rounded half away from zero
    CHECK(r.rep.values.too_wide == 1);
    CHECK(r.rep.error);
    const auto e = at(s.ex, "PV1", 1, 47);
    REQUIRE(e.size() == 1);
    CHECK(e[0].raw == "123456789012345678901.5");
  }
  {   // int64 through a value-rule plan: 2^53 + 1 is not a double
    Rig r;
    r.load(msg("2.6", "OBX|1|NM|X||1", "20240102030405", "19800203", "20240101120000", "9007199254740993"));
    constexpr ColumnDesc k64[] = {{"i", HL7C_T_INT64, HL7C_T_INT64, true}};
    RecordBatch b{std::span<const ColumnDesc>(k64)};
    const ParsePlanRef p = PlanRoutingTable::builtin().plan(static_cast<unsigned>(PlanRoutingTable::builtin().plan_id("nm_i64")));
    CHECK(r.put(kPv1, 47, b, 1, p) == 1);
    CHECK(cell<std::int64_t>(b, 0, 0) == 9007199254740993LL);
  }
}

// frugal: verifies REQ-064
TEST_CASE("store: money with a dec group is typed and not duplicated; SN keeps what has no column; CQ units stay text") {
  for (const char* ver : {"2.3", "2.6"}) {
    INFO(ver);
    Rig r;
    RecordBatch d{std::span<const ColumnDesc>(kDecX)};
    const Stored m = store(r, msg(ver, "OBX|1|NM|X||1"), kDecX, {{.tag = kPv1, .field = 47, .col = 0, .ncols = 2}}, d);
    CHECK(cell<std::int64_t>(d, 0, 0) == 12345);
    CHECK(cell<std::int8_t>(d, 1, 0) == 1);
    CHECK(at(m.ex, "PV1", 1, 47).empty());
    // SN with only a float32 column: SN.2 typed; the comparator, the separator and SN.4 are text
    Rig r2;
    RecordBatch f{std::span<const ColumnDesc>(kF32X)};
    const Stored sn = store(r2, msg(ver, "OBX|1|SN|X||>=^2^-^3"), kF32X, {{.tag = kObx, .field = 5, .col = 0, .ncols = 1}}, f);
    CHECK(cell<float>(f, 0, 0) == 2.0f);
    const auto e = at(sn.ex, "OBX", 1, 5);
    REQUIRE(e.size() == 3);
    for (const Ex& x : e) {   // order of appending is not part of the contract: match by component
      CHECK(x.rep == 0);
      CHECK(x.sub == -1);
      CHECK(x.raw == (x.comp == 0 ? ">=" : x.comp == 2 ? "-" : "3"));
      CHECK((x.comp == 0 || x.comp == 2 || x.comp == 3));
    }
    CHECK((e[0].comp != e[1].comp && e[1].comp != e[2].comp && e[0].comp != e[2].comp));
    // with a cmp group the same field leaves nothing for extras (SN.3 has its column, ISS-232)
    Rig r3;
    RecordBatch c{std::span<const ColumnDesc>(kCmpX)};
    const Stored sc = store(r3, msg(ver, "OBX|1|SN|X||>=^2^-^3"), kCmpX, {{.tag = kObx, .field = 5, .col = 0, .ncols = 4}}, c);
    CHECK(cell<std::uint8_t>(c, 0, 0) == static_cast<std::uint8_t>(CmpOp::ge));
    CHECK(cell<float>(c, 1, 0) == 2.0f);
    CHECK(cell<std::uint8_t>(c, 2, 0) == static_cast<std::uint8_t>(SnSep::dash));
    CHECK(cell<float>(c, 3, 0) == 3.0f);
    CHECK(at(sc.ex, "OBX", 1, 5).empty());
    // CQ.1 typed, CQ.2 (units) text
    Rig r4;
    RecordBatch q{std::span<const ColumnDesc>(kF32X)};
    const Stored cq = store(r4, msg(ver, "OBX|1|CQ|X||12.5^mg"), kF32X, {{.tag = kObx, .field = 5, .col = 0, .ncols = 1}}, q);
    CHECK(cell<float>(q, 0, 0) == 12.5f);
    const auto u = at(cq.ex, "OBX", 1, 5);
    REQUIRE(u.size() == 1);
    CHECK((u[0].raw == "mg" && u[0].rep == 0 && u[0].comp == 1 && u[0].sub == -1));
  }
}

// frugal: verifies REQ-055
// frugal: verifies REQ-066
TEST_CASE("store: position convention, repetition/component/subcomponent 0-based, -1 = whole, field and set_id 1-based") {
  for (const char* ver : {"2.3", "2.6"}) {
    INFO(ver);
    Rig r;
    // CQ in two repetitions: CQ.1 typed (first), later pieces text; "mg&x" has a subcomponent separator inside the unplanned CQ.2
    RecordBatch b{std::span<const ColumnDesc>(kF32X)};
    const Stored s = store(r, msg(ver, "OBX|1|CQ|X||12.5^mg&x~3^ml") + "ZXY|1|a^b\r", kF32X, {{.tag = kObx, .field = 5, .col = 0, .ncols = 1}}, b);
    CHECK(cell<float>(b, 0, 0) == 12.5f);
    const auto e = at(s.ex, "OBX", 1, 5);
    bool whole_comp = false, rep1 = false;
    for (const Ex& x : e) {
      CHECK(x.field == 5);
      CHECK(x.set == 1);
      if (x.raw == "mg&x") {   // repetition 0, component 1 (CQ.2), whole component
        CHECK((x.rep == 0 && x.comp == 1 && x.sub == -1));
        whole_comp = true;
      }
      if (x.raw == "ml") {   // repetition 1, component 1
        CHECK((x.rep == 1 && x.comp == 1 && x.sub == -1));
        rep1 = true;
      }
    }
    CHECK(whole_comp);
    CHECK(rep1);
    // a field with no plan is whole: (-1, -1, -1); the segment's set_id counts occurrences, the field is the 1-based HL7 number
    const auto z = at(s.ex, "ZXY", 1, 2);
    REQUIRE(z.size() == 1);
    CHECK((z[0].rep == -1 && z[0].comp == -1 && z[0].sub == -1));
    const auto z1 = at(s.ex, "ZXY", 1, 1);
    CHECK(z1.size() == 1);   // ZXY-1 = "1" (the set id field)
  }
}

// frugal: verifies REQ-055
// frugal: verifies REQ-066
TEST_CASE("store_rows: one row per OBX, typed OBX.5 per row, message-level typed repeated, extras per row, nothing dropped") {
  for (const char* ver : {"2.3", "2.6"}) {
    INFO(ver);
    Rig r;
    const string text = msg(ver, "OBX|1|NM|X||72.5|bpm") + "OBX|2|ST|X||hello||\rOBX|3|NM|Y||80|mg~x\rZXY|1|a\r";
    r.load(text);
    RecordBatch b{std::span<const ColumnDesc>(kAll)};
    ParsePlanExtractor::StoreBinding sb;
    sb.items = {{.tag = kObx, .field = 5, .col = 0, .ncols = 1},
                {.tag = kPv1, .field = 47, .col = 1, .ncols = 1},
                {.tag = segment_tag("MSH"), .field = 7, .col = 2, .ncols = 3}};
    sb.extras_col = 5;
    const auto res = r.ex.store_rows(r.m, b, sb, kObx, r.rep);
    // frugal: verifies ISS-272  one row per OBX, in message order (the per-row OBX.5 values and set ids of the extras below show the order)
    REQUIRE(b.rows() == 3);
    // typed OBX.5 per row (ST has no plan: null, its text is in that row's extras)
    CHECK((valid(b, 0, 0) && cell<float>(b, 0, 0) == 72.5f));
    CHECK_FALSE(valid(b, 0, 1));
    CHECK((valid(b, 0, 2) && cell<float>(b, 0, 2) == 80.0f));
    // message-level MSH.7 is repeated in every row
    for (std::size_t row = 0; row < 3; ++row) {
      CHECK(valid(b, 2, row));
      CHECK(cell<std::int64_t>(b, 2, row) == 1704164645000000000LL);
    }
    CHECK(res.typed == 2 + 1);   // OBX 1, OBX 3 and MSH.7 once (the repeats are not counted)
    const auto e0 = extras_of(b, 5, 0), e1 = extras_of(b, 5, 1), e2 = extras_of(b, 5, 2);
    // row 0: message-level extras (unbound segments, money text) plus its own OBX; OBX 2 / 3 do not appear here
    CHECK(at(e0, "PV1", 1, 47).size() == 1);
    CHECK(at(e0, "ZXY", 1, 1).size() == 1);
    REQUIRE(at(e0, "OBX", 1, 6).size() == 1);
    CHECK(at(e0, "OBX", 2, 5).empty());
    CHECK(at(e0, "OBX", 3, 6).empty());
    // row 1: only OBX 2 (set_id 2): the text value
    REQUIRE(at(e1, "OBX", 2, 5).size() == 1);
    CHECK(at(e1, "OBX", 2, 5)[0].raw == "hello");
    CHECK(at(e1, "PV1", 1, 47).empty());
    for (const Ex& x : e1) CHECK((x.seg == "OBX" && x.set == 2));
    // row 2: OBX 3, units "mg~x" whole (OBX.6 has no plan)
    REQUIRE(at(e2, "OBX", 3, 6).size() == 1);
    CHECK(at(e2, "OBX", 3, 6)[0].raw == "mg~x");
    for (const Ex& x : e2) CHECK((x.seg == "OBX" && x.set == 3));
    CHECK(r.rep.undecoded == res.extras);
    // nothing dropped: every non-empty field of the message is in a typed cell or in some row's extras
    std::size_t want = 0;
    for (std::size_t i = 0, o = 0; i < r.m.segment_count(); ++i) {
      const bool is_obx = r.m.is_segment(i, kObx);
      o += is_obx;
      r.m.for_each_field(i, [&](std::size_t n, std::string_view f) {
        if (f.empty()) return;
        const bool typed = (is_obx && n == 5 && o != 2) || (r.m.segment_name(i) == "MSH" && n == 7);   // OBX 2 is ST: text
        want += typed ? ntok(f) : 1;
      });
    }
    CHECK(res.typed + res.extras == want);
  }
}

// frugal: verifies REQ-055
TEST_CASE("store_rows: a message without the row segment gives one row; bindings stay null") {
  Rig r;
  r.load("MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\rPID|1||123\r");
  RecordBatch b{std::span<const ColumnDesc>(kF32X)};
  ParsePlanExtractor::StoreBinding sb;
  sb.items = {{.tag = kObx, .field = 5, .col = 0, .ncols = 1}};
  sb.extras_col = 1;
  r.ex.store_rows(r.m, b, sb, kObx, r.rep);
  // frugal: verifies ISS-272  the segment-less row is stored: rows() advanced to 1, its bound cell null, the message's fields in extras
  REQUIRE(b.rows() == 1);
  CHECK_FALSE(valid(b, 0, 0));
  CHECK_FALSE(extras_of(b, 1, 0).empty());
}

// ---- ISS-099: code / tri-state columns, MSH-9 partition key, opt-in text dictionaries ----

namespace {
constexpr ColumnDesc kCode[] = {{"c", HL7C_T_UINT8, HL7C_T_UINT8, true}, {"r", HL7C_T_STRING, HL7C_T_STRING, true}};
constexpr ColumnDesc kCode16[] = {{"c", HL7C_T_UINT16, HL7C_T_UINT16, true}, {"r", HL7C_T_STRING, HL7C_T_STRING, true}};
constexpr ColumnDesc kTri = {"t", HL7C_T_UINT8, HL7C_T_UINT8, true};
constexpr ColumnDesc kU16 = {"d", HL7C_T_UINT16, HL7C_T_UINT16, true};
string scell(const RecordBatch& b, std::size_t col, std::size_t row) {
  const Column& k = b.column(col);
  return string(reinterpret_cast<const char*>(k.data.data()) + k.offsets[row], static_cast<std::size_t>(k.offsets[row + 1] - k.offsets[row]));
}
// MSH with the given MSH-3/9/15 (0155 accept ack type), PID-24 (a 0136 Y/N field), then OBX segments
string msg99(const string& ack, const string& multi, const string& msh9 = "ORU^R01", const string& app = "APP", const string& obx = "") {
  string pid = "PID|1||123||N^M||19800203|F";
  for (int i = 9; i <= 23; ++i) pid += '|';
  pid += "|" + multi;
  return "MSH|^~\\&|" + app + "|FAC|A|B|20240102030405||" + msh9 + "|1|P|2.6|||" + ack + "\r" + pid + "\r" + obx;
}
}  // namespace

// frugal: verifies REQ-055
// frugal: verifies ISS-099
TEST_CASE("store: a closed-table field fills a code group (index, raw only when not in the table), a 0136 field the tri-state column") {
  const std::uint32_t kMshTag = segment_tag("MSH"), kPidTag = segment_tag("PID");
  const CodeTableView ack = code_table(code_version_index("v26"), 155);
  REQUIRE_FALSE(ack.empty());
  constexpr ColumnDesc cols[] = {kCode[0], kCode[1], kTri, kExtras};
  Rig r;
  RecordBatch b{std::span<const ColumnDesc>(cols)};
  const Stored a = store(r, msg99("AL", "Y"), cols, {{.tag = kMshTag, .field = 15, .col = 0, .ncols = 2}, {.tag = kPidTag, .field = 24, .col = 2, .ncols = 1}}, b);
  CHECK(a.res.typed == 2);
  CHECK(cell<std::uint8_t>(b, 0, 0) == code_index_reference(ack, "AL"));
  CHECK_FALSE(valid(b, 1, 0));   // a code in the table keeps no raw text
  CHECK(cell<std::uint8_t>(b, 2, 0) == 1);
  CHECK(at(a.ex, "MSH", 1, 15).empty());
  CHECK(at(a.ex, "PID", 1, 24).empty());
  // second row: not in the table (index 1 + raw text), tri-state token outside {N, Y}: unknown + exact text kept in extras
  r.load(msg99("QQ", "X"));
  ParsePlanExtractor::StoreBinding sb;
  sb.items = {{.tag = kMshTag, .field = 15, .col = 0, .ncols = 2}, {.tag = kPidTag, .field = 24, .col = 2, .ncols = 1}};
  sb.extras_col = 3;
  r.ex.store_message(r.m, b, sb, r.rep);
  b.end_row();
  CHECK(cell<std::uint8_t>(b, 0, 1) == 1);
  CHECK(scell(b, 1, 1) == "QQ");
  CHECK(cell<std::uint8_t>(b, 2, 1) == 2);
  const auto e = at(extras_of(b, 3, 1), "PID", 1, 24);
  REQUIRE(e.size() == 1);
  CHECK(e[0].raw == "X");
  // "N" reads false (0)
  r.load(msg99("NE", "N"));
  r.ex.store_message(r.m, b, sb, r.rep);
  b.end_row();
  CHECK(cell<std::uint8_t>(b, 2, 2) == 0);
  // a u8 index column cannot hold a table of 300+ codes (0003): the field is text, nothing typed
  constexpr ColumnDesc narrow[] = {kCode[0], kCode[1], kExtras};
  RecordBatch nb{std::span<const ColumnDesc>(narrow)};
  Rig r2;
  const Stored n = store(r2, msg99("AL", "Y", "ADT^A01"), narrow, {{.tag = kMshTag, .field = 9, .col = 0, .ncols = 2}}, nb);
  CHECK(n.res.typed == 0);
  CHECK_FALSE(valid(nb, 0, 0));
}

// frugal: verifies ISS-464
TEST_CASE("store: a code token outside its table with invalid UTF-8 stores a null code cell and counts bad_utf8 (plan item, partition key)") {
  const std::uint32_t kMshTag = segment_tag("MSH");
  constexpr ColumnDesc cols[] = {kCode[0], kCode[1], kCode[0], kCode[1], kCode16[0], kCode16[1], kExtras};
  for (const bool ex : {true, false}) {
    INFO(ex);
    Rig r;
    RecordBatch b{std::span<const ColumnDesc>(cols, ex ? 7 : 6)};
    ParsePlanExtractor::StoreBinding sb;
    sb.items = {{.tag = kMshTag, .field = 15, .col = 0, .ncols = 2},
                {.tag = 0, .field = 0, .col = 2, .ncols = 4, .kind = ParsePlanExtractor::StoreBinding::partition_key}};
    sb.extras_col = ex ? 6 : ParsePlanExtractor::StoreBinding::kNoExtras;
    r.load(msg99("Q\xff", "Y", "\xfe" "AD^A01"));
    BatchReport rep;
    REQUIRE_NOTHROW(r.ex.store_message(r.m, b, sb, rep));
    b.end_row();
    REQUIRE(b.rows() == 1);
    CHECK(rep.bad_utf8 == 2);
    CHECK_FALSE(valid(b, 0, 0));
    CHECK_FALSE(valid(b, 1, 0));
    CHECK_FALSE(valid(b, 2, 0));   // MSH-9.1
    CHECK_FALSE(valid(b, 3, 0));
    CHECK(valid(b, 4, 0));         // MSH-9.2 stays
    // trusted text: the caller's promise, nothing checked here
    r.load(msg99("QQ", "Y", "XX^A01"));
    r.ex.set_trusted_text(true);
    r.ex.store_message(r.m, b, sb, rep);
    b.end_row();
    CHECK(scell(b, 1, 1) == "QQ");
    CHECK(rep.bad_utf8 == 2);
  }
}

// frugal: verifies REQ-055
// frugal: verifies ISS-099
TEST_CASE("store: MSH-9 partition key fills two code groups (0076, 0003); later components are text; a repeated MSH-9 stays whole") {
  constexpr ColumnDesc cols[] = {kCode[0], kCode[1], kCode16[0], kCode16[1], kExtras};   // 0076 has 128 codes (u8), 0003 has 307 (u16)
  const unsigned v = code_version_index("v26");
  const CodeTableView t76 = code_table(v, 76), t3 = code_table(v, 3);
  const auto want = [](const CodeTableView& t, std::string_view s) { return t.empty() ? std::size_t{1} : code_index_reference(t, s); };
  Rig r;
  RecordBatch b{std::span<const ColumnDesc>(cols)};
  const Stored a = store(r, msg99("AL", "Y", "ADT^A01^ADT_A01"), cols, {{.tag = 0, .field = 0, .col = 0, .ncols = 4, .kind = ParsePlanExtractor::StoreBinding::partition_key}}, b);
  CHECK(cell<std::uint8_t>(b, 0, 0) == want(t76, "ADT"));
  CHECK(cell<std::uint16_t>(b, 2, 0) == want(t3, "A01"));
  CHECK(scell(b, 1, 0) == (want(t76, "ADT") == 1 ? "ADT" : ""));
  const auto e = at(a.ex, "MSH", 1, 9);
  REQUIRE(e.size() == 1);   // only the structure component is text
  CHECK((e[0].raw == "ADT_A01" && e[0].rep == 0 && e[0].comp == 2 && e[0].sub == -1));
  // a repeated MSH-9 is not a key: null group, the field whole in extras
  r.load(msg99("AL", "Y", "ADT^A01~ORU^R01"));
  ParsePlanExtractor::StoreBinding sb;
  sb.items = {{.tag = 0, .field = 0, .col = 0, .ncols = 4, .kind = ParsePlanExtractor::StoreBinding::partition_key}};
  sb.extras_col = 4;
  r.ex.store_message(r.m, b, sb, r.rep);
  b.end_row();
  CHECK_FALSE(valid(b, 0, 1));
  const auto w = at(extras_of(b, 4, 1), "MSH", 1, 9);
  REQUIRE(w.size() == 1);
  CHECK(w[0].raw == "ADT^A01~ORU^R01");
}

// frugal: verifies ISS-410
TEST_CASE("store: MSH-9 partition key on 2.3.1 reads 0076 (closed there) and leaves 0003 (not closed there) unknown") {
  constexpr ColumnDesc cols[] = {kCode[0], kCode[1], kCode16[0], kCode16[1], kExtras};
  string text = msg99("AL", "Y", "ADT^A01");
  text.replace(text.find("|2.6|"), 5, "|2.3.1|");
  Rig r;
  RecordBatch b{std::span<const ColumnDesc>(cols)};
  ParsePlanExtractor::StoreBinding sb;
  sb.items = {{.tag = 0, .field = 0, .col = 0, .ncols = 4, .kind = ParsePlanExtractor::StoreBinding::partition_key}};
  sb.extras_col = 4;
  r.load(text);
  r.ex.store_message(r.m, b, sb, r.rep);
  b.end_row();
  const CodeTableView t76 = code_table(code_version_index("v231"), 76);
  REQUIRE(!t76.empty());
  CHECK(cell<std::uint8_t>(b, 0, 0) == code_index_reference(t76, "ADT"));
  CHECK(scell(b, 1, 0) == "");
  CHECK(cell<std::uint16_t>(b, 2, 0) == kCodeUnknown);
  CHECK(scell(b, 3, 0) == "A01");
}

// frugal: verifies REQ-055
// frugal: verifies ISS-099
TEST_CASE("store: dictionaries (MSH-3/4, OBX-3/6) are off by default (text in extras); on, one index per distinct text and the text is recoverable") {
  constexpr ColumnDesc cols[] = {kU16, kU16, kExtras};
  constexpr ColumnDesc one[] = {kU16, kExtras};
  using K = ParsePlanExtractor::StoreBinding;
  const string obx = "OBX|1|NM|8867-4^HR^LN||60|bpm\rOBX|2|NM|8867-4^HR^LN||61|bpm\rOBX|3|NM|9279-1^RR^LN||15|/min\r";
  // default: nothing dictionary-encoded, the fields are whole extras and the columns are null
  {
    Rig r;
    RecordBatch b{std::span<const ColumnDesc>(one)};
    const Stored s = store(r, msg99("AL", "Y", "ORU^R01", "APP"), one, {{.tag = 0, .field = 0, .col = 0, .ncols = 1, .kind = K::dict_msh3}}, b);
    CHECK_FALSE(valid(b, 0, 0));
    REQUIRE(at(s.ex, "MSH", 1, 3).size() == 1);
    CHECK(at(s.ex, "MSH", 1, 3)[0].raw == "APP");
    CHECK(r.ex.dictionary(K::dict_msh3).size() == 0);
  }
  // on: MSH-3 across two messages, OBX-3 / OBX-6 per row
  Rig r;
  r.ex.set_dictionaries({true, true, true, false});
  RecordBatch b{std::span<const ColumnDesc>(one)};
  const Stored s1 = store(r, msg99("AL", "Y", "ORU^R01", "APP"), one, {{.tag = 0, .field = 0, .col = 0, .ncols = 1, .kind = K::dict_msh3}}, b);
  CHECK(at(s1.ex, "MSH", 1, 3).empty());
  const auto i1 = cell<std::uint16_t>(b, 0, 0);
  CHECK(r.ex.dictionary(K::dict_msh3).text(i1) == "APP");
  r.load(msg99("AL", "Y", "ORU^R01", "OTHER"));
  K sb;
  sb.items = {{.tag = 0, .field = 0, .col = 0, .ncols = 1, .kind = K::dict_msh3}};
  sb.extras_col = 1;
  r.ex.store_message(r.m, b, sb, r.rep);
  b.end_row();
  r.load(msg99("AL", "Y", "ORU^R01", "APP"));
  r.ex.store_message(r.m, b, sb, r.rep);
  b.end_row();
  CHECK(cell<std::uint16_t>(b, 0, 2) == i1);
  CHECK(cell<std::uint16_t>(b, 0, 1) != i1);
  CHECK(r.ex.dictionary(K::dict_msh3).text(cell<std::uint16_t>(b, 0, 1)) == "OTHER");
  CHECK(r.ex.dictionary(K::dict_msh3).size() == 2);
  // rows: OBX-3 in col 0, OBX-6 in col 1
  RecordBatch rb{std::span<const ColumnDesc>(cols)};
  r.load(msg99("AL", "Y", "ORU^R01", "APP", obx));
  K rs;
  rs.items = {{.tag = kObx, .field = 0, .col = 0, .ncols = 1, .kind = K::dict_obx3},
              {.tag = kObx, .field = 0, .col = 1, .ncols = 1, .kind = K::dict_obx6}};
  rs.extras_col = 2;
  const auto res = r.ex.store_rows(r.m, rb, rs, kObx, r.rep);
  REQUIRE(rb.rows() == 3);
  CHECK(res.typed == 6);
  CHECK(cell<std::uint16_t>(rb, 0, 0) == cell<std::uint16_t>(rb, 0, 1));
  CHECK(cell<std::uint16_t>(rb, 0, 0) != cell<std::uint16_t>(rb, 0, 2));
  CHECK(r.ex.dictionary(K::dict_obx3).text(cell<std::uint16_t>(rb, 0, 2)) == "9279-1^RR^LN");
  CHECK(r.ex.dictionary(K::dict_obx6).text(cell<std::uint16_t>(rb, 1, 2)) == "/min");
  for (std::size_t j = 0; j < 3; ++j) {
    const auto e = extras_of(rb, 2, j);
    CHECK(at(e, "OBX", static_cast<int>(j) + 1, 3).empty());
    CHECK(at(e, "OBX", static_cast<int>(j) + 1, 6).empty());
    CHECK_FALSE(at(e, "OBX", static_cast<int>(j) + 1, 5).empty());   // OBX-5 has no binding here: text
  }
  // option off for OBX-6 only: that column stays null and the units are text
  r.ex.set_dictionaries({true, false, false, false});
  RecordBatch rb2{std::span<const ColumnDesc>(cols)};
  r.ex.store_rows(r.m, rb2, rs, kObx, r.rep);
  CHECK(valid(rb2, 0, 0));
  CHECK_FALSE(valid(rb2, 1, 0));
  CHECK(at(extras_of(rb2, 2, 0), "OBX", 1, 6).size() == 1);
}

// frugal: verifies REQ-055
// frugal: verifies ISS-099
TEST_CASE("store_rows: a full text dictionary counts dict_full; the field goes whole to extras, or the cell stays null without an extras column") {
  using K = ParsePlanExtractor::StoreBinding;
  for (const bool with_extras : {true, false}) {
    INFO(with_extras);
    constexpr ColumnDesc cols[] = {kU16, kExtras};
    constexpr ColumnDesc one[] = {kU16};
    Rig r;
    r.ex.set_dictionaries({true, false, false, false});
    for (std::uint32_t i = 0; i + TextDictionary::kFirst <= TextDictionary::kMaxIndex; ++i) r.ex.dictionary(K::dict_obx3).intern("t" + std::to_string(i));
    REQUIRE(r.ex.dictionary(K::dict_obx3).intern("overflow") == TextDictionary::kFull);
    r.load(msg99("AL", "Y", "ORU^R01", "APP", "OBX|1|NM|8867-4^HR^LN||60|bpm\r"));
    RecordBatch b{with_extras ? std::span<const ColumnDesc>(cols) : std::span<const ColumnDesc>(one)};
    K sb;
    sb.items = {{.tag = 0, .field = 0, .col = 0, .ncols = 1, .kind = K::dict_obx3}};
    sb.extras_col = with_extras ? 1 : K::kNoExtras;
    r.ex.store_rows(r.m, b, sb, kObx, r.rep);
    REQUIRE(b.rows() == 1);
    CHECK_FALSE(valid(b, 0, 0));
    CHECK(r.rep.dict_full == 1);
    if (with_extras) {
      REQUIRE(at(extras_of(b, 1, 0), "OBX", 1, 3).size() == 1);
      CHECK(at(extras_of(b, 1, 0), "OBX", 1, 3)[0].raw == "8867-4^HR^LN");
    }
  }
}

// frugal: verifies REQ-067
TEST_CASE("store_rows: a dict_obx3 item with tag 0 (kind fixes the tag) is filled per OBX row") {
  constexpr ColumnDesc cols[] = {kU16, kExtras};
  using K = ParsePlanExtractor::StoreBinding;
  Rig r;
  r.ex.set_dictionaries({true, false, false, false});
  r.load(msg99("AL", "Y", "ORU^R01", "APP", "OBX|1|NM|8867-4^HR^LN||60|bpm\rOBX|2|NM|9279-1^RR^LN||15|/min\r"));
  RecordBatch b{std::span<const ColumnDesc>(cols)};
  K sb;
  sb.items = {{.tag = 0, .field = 0, .col = 0, .ncols = 1, .kind = K::dict_obx3}};
  sb.extras_col = 1;
  r.ex.store_rows(r.m, b, sb, kObx, r.rep);
  REQUIRE(b.rows() == 2);
  REQUIRE((valid(b, 0, 0) && valid(b, 0, 1)));
  CHECK(cell<std::uint16_t>(b, 0, 0) != cell<std::uint16_t>(b, 0, 1));
  CHECK(r.ex.dictionary(K::dict_obx3).text(cell<std::uint16_t>(b, 0, 0)) == "8867-4^HR^LN");
  CHECK(r.ex.dictionary(K::dict_obx3).text(cell<std::uint16_t>(b, 0, 1)) == "9279-1^RR^LN");
}

// ---- ISS-229: text items (a single nullable string column takes the field text, no plan lookup) ----

namespace {
constexpr ColumnDesc kTextX[] = {{"s", HL7C_T_STRING, HL7C_T_STRING, true}, kExtras};
using SBk = ParsePlanExtractor::StoreBinding;
// One text item (PID, `field`) into column 0 of kTextX; the message is stored as one row. Returns the cell (nullopt = null).
struct TextOut {
  bool null = true;
  string text;
  std::vector<Ex> ex;
  ParsePlanExtractor::StoreResult res;
};
TextOut text_store(const string& pid, unsigned field, bool first_rep, unsigned comp, bool trusted = false) {
  Rig r;
  r.ex.set_trusted_text(trusted);
  RecordBatch b{std::span<const ColumnDesc>(kTextX)};
  const string text = "MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\r" + pid + "\r";
  SBk::Item it{.tag = kPid, .field = field, .col = 0, .ncols = 1, .kind = SBk::text, .first_rep = first_rep, .comp = static_cast<std::uint8_t>(comp)};
  TextOut o;
  Stored s = store(r, text, kTextX, {it}, b);
  o.res = s.res;
  o.ex = s.ex;
  o.null = !valid(b, 0, 0);
  if (!o.null) {
    const Column& k = b.column(0);
    o.text = string(reinterpret_cast<const char*>(k.data.data()) + k.offsets[0], static_cast<std::size_t>(k.offsets[1] - k.offsets[0]));
  }
  return o;
}
}  // namespace

// frugal: verifies ISS-229
TEST_CASE("text items: whole field keeps every repetition; typed, not in extras, no plan lookup") {
  const TextOut o = text_store("PID|1||123^AB~456^CD||N^M", 3, false, 0);
  CHECK_FALSE(o.null);
  CHECK(o.text == "123^AB~456^CD");
  CHECK(o.res.typed == 1);
  CHECK(at(o.ex, "PID", 1, 3).empty());
  // PID-5 has an XPN plan: the text item still stores the raw field (no plan)
  const TextOut n = text_store("PID|1||123||Doe^Jo^Q", 5, false, 0);
  CHECK(n.text == "Doe^Jo^Q");
  CHECK(at(n.ex, "PID", 1, 5).empty());
}

// frugal: verifies ISS-229
TEST_CASE("text items: first repetition; later repetitions go to extras with their 0-based position") {
  const TextOut o = text_store("PID|1||123^AB~456^CD~789", 3, true, 0);
  CHECK(o.text == "123^AB");
  const auto e = at(o.ex, "PID", 1, 3);
  REQUIRE(e.size() == 2);
  CHECK((e[0].rep == 1 && e[0].comp == -1 && e[0].raw == "456^CD"));
  CHECK((e[1].rep == 2 && e[1].raw == "789"));
}

// frugal: verifies ISS-229
TEST_CASE("text items: component c of the first repetition; the rest goes to extras; a missing component is null") {
  const TextOut o = text_store("PID|1||123^AB^x&y~456^CD", 3, false, 2);
  CHECK(o.text == "AB");
  const auto e = at(o.ex, "PID", 1, 3);
  REQUIRE(e.size() == 3);
  CHECK((e[0].rep == 0 && e[0].comp == 0 && e[0].raw == "123"));
  CHECK((e[1].rep == 0 && e[1].comp == 2 && e[1].raw == "x&y"));
  CHECK((e[2].rep == 1 && e[2].comp == -1 && e[2].raw == "456^CD"));
  const TextOut sub = text_store("PID|1||123^AB^x&y", 3, true, 3);   // subcomponents stay in the text
  CHECK(sub.text == "x&y");
  const TextOut miss = text_store("PID|1||123^AB", 3, false, 5);
  CHECK(miss.null);
  const TextOut empty = text_store("PID|1||123^^C", 3, false, 2);
  CHECK(empty.null);
}

// frugal: verifies ISS-229
TEST_CASE("text items: \"\" (HL7 null), an empty and an absent field are null; a null component too") {
  CHECK(text_store("PID|1|\"\"|123", 2, false, 0).null);
  CHECK(text_store("PID|1||123", 2, false, 0).null);          // empty
  CHECK(text_store("PID|1||123", 30, false, 0).null);         // absent
  CHECK(text_store("PID|1||123^\"\"^x", 3, false, 2).null);   // "" component
  CHECK(text_store("PID|1||\"\"~x", 3, true, 0).null);        // "" first repetition
  CHECK_FALSE(text_store("PID|1|\"\"x|123", 2, false, 0).null);   // only the whole token is the null
  // a null field leaves nothing typed and nothing extra
  const TextOut o = text_store("PID|1|\"\"|123", 2, false, 0);
  CHECK(at(o.ex, "PID", 1, 2).empty());
}

// frugal: verifies ISS-229
TEST_CASE("text items: UTF-8 is validated unless the caller trusts the message") {
  CHECK(text_store("PID|1||h\xC3\xA9llo", 3, false, 0).text == "h\xC3\xA9llo");
  CHECK(text_store("PID|1||h\xC3\xA9llo", 3, false, 0, true).text == "h\xC3\xA9llo");
  // frugal: ISS-271  untrusted invalid text is still validated: it no longer throws, the cell is null (counted; see the ISS-271 test)
  CHECK(text_store("PID|1||a\xFF" "b", 3, false, 0).null);}

// frugal: verifies ISS-229
TEST_CASE("text items: a column that is not a nullable string leaves the field to extras; store_rows repeats a message item per row") {
  Rig r;
  RecordBatch b{std::span<const ColumnDesc>(kF32X)};
  const Stored s = store(r, msg("2.6", "OBX|1|NM|X||5"), kF32X, {{.tag = kPid, .field = 3, .col = 0, .ncols = 1, .kind = SBk::text}}, b);
  CHECK_FALSE(valid(b, 0, 0));
  CHECK(s.res.typed == 0);
  CHECK(at(s.ex, "PID", 1, 3).size() == 1);

  constexpr ColumnDesc cols[] = {{"id", HL7C_T_STRING, HL7C_T_STRING, true}, {"ty", HL7C_T_STRING, HL7C_T_STRING, true}, kExtras};
  Rig r2;
  r2.load(msg("2.6", "OBX|1|NM|X||5\rOBX|2|ST|X||hi"));
  RecordBatch b2{std::span<const ColumnDesc>(cols)};
  SBk sb;
  sb.items = {{.tag = kPid, .field = 3, .col = 0, .ncols = 1, .kind = SBk::text},
              {.tag = kObx, .field = 2, .col = 1, .ncols = 1, .kind = SBk::text}};
  sb.extras_col = 2;
  r2.ex.store_rows(r2.m, b2, sb, kObx, r2.rep);
  REQUIRE(b2.rows() == 2);
  const auto cs = [&](std::size_t c, std::size_t row) {
    const Column& k = b2.column(c);
    return string(reinterpret_cast<const char*>(k.data.data()) + k.offsets[row], static_cast<std::size_t>(k.offsets[row + 1] - k.offsets[row]));
  };
  CHECK((cs(0, 0) == "123" && cs(0, 1) == "123"));
  CHECK((cs(1, 0) == "NM" && cs(1, 1) == "ST"));
  CHECK(at(extras_of(b2, 2, 1), "PID", 1, 3).empty());
}

// frugal: verifies ISS-234
TEST_CASE("kNoExtras binding: no extras column, non-nullable text columns, two text items on one field") {
  Rig r;
  r.load(msg("2.6", "OBX|1|NM|X^Y~Z||5\rOBX|2|NM|||6"));
  constexpr ColumnDesc cols[] = {{"id", HL7C_T_STRING, HL7C_T_STRING, false}, {"obx3", HL7C_T_STRING, HL7C_T_STRING, true},
                                 {"obx3_1", HL7C_T_STRING, HL7C_T_STRING, true}, {"must", HL7C_T_STRING, HL7C_T_STRING, false}, kF32[0]};
  RecordBatch b{std::span<const ColumnDesc>(cols)};
  SBk sb;
  sb.items = {{.tag = kPid, .field = 3, .col = 0, .ncols = 1, .kind = SBk::text},
              {.tag = kObx, .field = 3, .col = 1, .ncols = 1, .kind = SBk::text},
              {.tag = kObx, .field = 3, .col = 2, .ncols = 1, .kind = SBk::text, .first_rep = false, .comp = 1},
              {.tag = kObx, .field = 3, .col = 3, .ncols = 1, .kind = SBk::text},
              {.tag = kObx, .field = 5, .col = 4, .ncols = 1}};
  sb.items[0].scope = SBk::message;
  sb.extras_col = SBk::kNoExtras;
  sb.store_unbound = false;
  r.ex.store_rows(r.m, b, sb, kObx, r.rep);
  REQUIRE(b.rows() == 2);
  const auto cs = [&](std::size_t c, std::size_t row) {
    const Column& k = b.column(c);
    return string(reinterpret_cast<const char*>(k.data.data()) + k.offsets[row], static_cast<std::size_t>(k.offsets[row + 1] - k.offsets[row]));
  };
  CHECK((cs(0, 0) == "123" && cs(0, 1) == "123"));    // a non-nullable text column (message scope, repeated)
  CHECK(cs(1, 0) == "X^Y~Z");                           // both text items of OBX-3 store their part
  CHECK(cs(2, 0) == "X");
  CHECK(cs(3, 0) == "X^Y~Z");
  CHECK_FALSE(valid(b, 1, 1));                          // absent OBX-3: null in a nullable column ...
  CHECK(cs(3, 1).empty());                              // ... and "" in a non-nullable one (no validity bitmap)
  CHECK((cell<float>(b, 4, 0) == 5.0f && cell<float>(b, 4, 1) == 6.0f));
}

namespace {
// two columns hold the same cells (length, validity, fixed-width data / string offsets and bytes)
bool same_cells(const Column& a, const Column& b) {
  if (a.length != b.length || a.desc.type != b.desc.type) return false;
  const auto n = static_cast<std::size_t>(a.length);
  for (std::size_t r = 0; r < n; ++r) {
    const bool va = !a.desc.nullable || ((a.validity[r / 8] >> (r % 8)) & 1), vb = !b.desc.nullable || ((b.validity[r / 8] >> (r % 8)) & 1);
    if (va != vb) return false;
    if (!va) continue;
    if (a.desc.type == HL7C_T_STRING) {
      const auto sa = string(reinterpret_cast<const char*>(a.data.data()) + a.offsets[r], static_cast<std::size_t>(a.offsets[r + 1] - a.offsets[r]));
      const auto sb = string(reinterpret_cast<const char*>(b.data.data()) + b.offsets[r], static_cast<std::size_t>(b.offsets[r + 1] - b.offsets[r]));
      if (sa != sb) return false;
    } else {
      const std::size_t w = a.data.size() / n;
      if (w != 0 && std::memcmp(a.data.data() + r * w, b.data.data() + r * w, w) != 0) return false;  // empty data: null data()
    }
  }
  return true;
}
}  // namespace

// frugal: verifies ISS-234
// A kNoExtras binding runs each tag's field program (text ops, one-plan ops with the plan cached per router version, the item scan for a
// sibling group); a binding with an extras column runs the item scan. Their typed columns are the same, message after message, also
// when MSH-12 alternates (the cached plans are rebuilt) and a text item binds a column of another type (left null either way).
TEST_CASE("kNoExtras field program: the same typed cells as the item scan of an extras binding, across version changes") {
  constexpr std::uint32_t kObrT = segment_tag("OBR");
  constexpr ColumnDesc cols[] = {{"pid3", HL7C_T_STRING, HL7C_T_STRING, true},       {"obr4", HL7C_T_STRING, HL7C_T_STRING, true},
                                 {"obr4_1", HL7C_T_STRING, HL7C_T_STRING, true},     {"obr7", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true},
                                 {"obx3_1", HL7C_T_STRING, HL7C_T_STRING, true},     {"obx3", HL7C_T_STRING, HL7C_T_STRING, true},
                                 kF32[0],                                            {"raw5", HL7C_T_STRING, HL7C_T_STRING, true},
                                 {"obx14", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true}, {"pid7", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true},
                                 {"obx6_int", HL7C_T_INT32, HL7C_T_INT32, true},     kExtras};
  constexpr std::size_t kTyped = std::size(cols) - 1;
  SBk sb;
  sb.items = {{.tag = kPid, .field = 3, .col = 0, .ncols = 1, .kind = SBk::text, .scope = SBk::message},
              {.tag = kObrT, .field = 4, .col = 1, .ncols = 1, .kind = SBk::text, .scope = SBk::parent},
              {.tag = kObrT, .field = 4, .col = 2, .ncols = 1, .kind = SBk::text, .first_rep = true, .comp = 1, .scope = SBk::parent},
              {.tag = kObrT, .field = 7, .col = 3, .ncols = 1, .scope = SBk::parent},
              {.tag = kObx, .field = 3, .col = 4, .ncols = 1, .kind = SBk::text, .first_rep = true, .comp = 1},
              {.tag = kObx, .field = 3, .col = 5, .ncols = 1, .kind = SBk::text},
              {.tag = kObx, .field = 5, .col = 6, .ncols = 1},
              {.tag = kObx, .field = 5, .col = 7, .ncols = 1, .kind = SBk::text, .when = SBk::inexact},
              {.tag = kObx, .field = 14, .col = 8, .ncols = 1},
              {.tag = kPid, .field = 7, .col = 9, .ncols = 1, .scope = SBk::message},
              {.tag = kObx, .field = 6, .col = 10, .ncols = 1, .kind = SBk::text}};
  sb.store_unbound = false;
  SBk nx = sb;
  nx.extras_col = SBk::kNoExtras;
  sb.extras_col = kTyped;
  const auto text = [](const string& ver, int i) {
    return "MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|" + std::to_string(i) + "|P|" + ver + "\rPID|1||" + (i % 2 ? "\"\"" : "12" + std::to_string(i)) +
           "||N^M||19800203|F\rOBR|1|||P^X~Q|||2024010300000" + std::to_string(i) + "\rOBX|1|NM|HR^Heart~X||6" + std::to_string(i) +
           "|bpm||||||||20240103000001\rOBX|2|NM|||1.5^mg|u||||||||bad\rOBR|2|||\"\"|||\rOBX|1|NM|SP^O2||x|%||||||||20240103000002";
  };
  const auto prof = utc_profile();
  TimeParser tp{prof->tz};
  ParsePlanExtractor ea{EngineContext(tp)}, eb{EngineContext(tp)};
  RecordBatch ba{std::span<const ColumnDesc>(cols)}, bb{std::span<const ColumnDesc>(cols, kTyped)};
  BatchReport ra, rb;
  const std::vector<ParsePlanExtractor::RowRef> rows = {{3, 2}, {4, 2}, {6, 5}};
  int i = 0;
  for (const char* ver : {"2.3", "2.6", "2.6", "2.3", "2.5"}) {
    const string t = text(ver, i++);
    Message m;
    REQUIRE(parse(t, m).ok());
    ea.store_rows(m, ba, sb, std::span<const ParsePlanExtractor::RowRef>(rows), ra);
    eb.store_rows(m, bb, nx, std::span<const ParsePlanExtractor::RowRef>(rows), rb);
  }
  REQUIRE(ba.rows() == 15);
  REQUIRE(bb.rows() == 15);
  for (std::size_t c = 0; c < kTyped; ++c) {
    INFO(cols[c].name);
    CHECK(same_cells(ba.column(c), bb.column(c)));
  }
  CHECK(ea.decodes() == eb.decodes());
  CHECK(eb.prepares() == 1);
  CHECK_FALSE(valid(bb, 10, 0));   // OBX-6 text into an int32 column: null
  CHECK(valid(bb, 2, 0));          // OBR-4.1 "P"
  CHECK_FALSE(valid(bb, 0, 3));    // PID-3 `""` (message 1): null on every row
  CHECK(valid(bb, 7, 1));          // OBX-5 "1.5^mg": the raw sibling keeps the text
  CHECK(cell<float>(bb, 6, 0) == 60.0f);
}

// frugal: verifies ISS-569
// An extras binding's item scan reads each field's plan from its op's cache (no site rules, not OBX-5). Over repeated OBR / OBX
// segments, MSH-12 changing mid-run and site value_rules set and removed mid-run, every message's batch equals the one of an extractor
// that never uses the cache (value_rules that match nothing: every plan is looked up per field), with the same counts.
TEST_CASE("extras item scan: the cached field plans equal the uncached lookup across repeats, version and rule changes") {
  constexpr std::uint32_t kObrT = segment_tag("OBR"), kMsh = segment_tag("MSH");
  constexpr ColumnDesc cols[] = {kDt[0], kDt[1], kDt[2],
                                 {"msh11", HL7C_T_UINT8, HL7C_T_UINT8, true}, {"msh11s", HL7C_T_STRING, HL7C_T_STRING, true},
                                 {"obr7", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true}, {"obr8", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true},
                                 {"obx3", HL7C_T_STRING, HL7C_T_STRING, true}, kF32[0], {"raw5", HL7C_T_STRING, HL7C_T_STRING, true},
                                 {"obx11", HL7C_T_UINT8, HL7C_T_UINT8, true}, {"obx11s", HL7C_T_STRING, HL7C_T_STRING, true},
                                 {"obx14", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true}, {"obx6", HL7C_T_STRING, HL7C_T_STRING, true},
                                 {"msh15", HL7C_T_UINT8, HL7C_T_UINT8, true}, {"msh15s", HL7C_T_STRING, HL7C_T_STRING, true},
                                 {"obr11", HL7C_T_UINT8, HL7C_T_UINT8, true}, {"obr11s", HL7C_T_STRING, HL7C_T_STRING, true},
                                 kList[0], kExtras};
  SBk sb;
  sb.items = {{.tag = kMsh, .field = 7, .col = 0, .ncols = 3, .scope = SBk::message},
              {.tag = kMsh, .field = 11, .col = 3, .ncols = 2, .scope = SBk::message},
              {.tag = kObrT, .field = 7, .col = 5, .ncols = 1, .scope = SBk::parent},
              {.tag = kObrT, .field = 8, .col = 6, .ncols = 1, .scope = SBk::parent},
              {.tag = kObx, .field = 3, .col = 7, .ncols = 1, .kind = SBk::text},
              {.tag = kObx, .field = 5, .col = 8, .ncols = 1},
              {.tag = kObx, .field = 5, .col = 9, .ncols = 1, .kind = SBk::text, .when = SBk::inexact},
              {.tag = kObx, .field = 11, .col = 10, .ncols = 2},
              {.tag = kObx, .field = 14, .col = 12, .ncols = 1},
              {.tag = kObx, .field = 6, .col = 13, .ncols = 1},   // OBX-6: a plan item with no plan (kept whole in extras)
              // plans that differ by version (2.3: none, kept whole in extras; 2.5 / 2.6: code_hl7), so a stale cache shows
              {.tag = kMsh, .field = 15, .col = 14, .ncols = 2, .scope = SBk::message},
              {.tag = kObrT, .field = 11, .col = 16, .ncols = 2, .scope = SBk::parent},
              {.tag = kObx, .field = 5, .col = 18, .ncols = 1}};   // OBX-5: two plan siblings and the raw one (an op_general field)
  sb.extras_col = std::size(cols) - 1;
  // OBR-7: dt_whole in 2.3 and 2.6, ts_c1 in 2.5 (a component part decodes only there)
  const auto text = [](const string& ver, int i) {
    const string d = std::to_string(i % 10);
    return "MSH|^~\\&|APP|FAC|A|B|2024010203040" + d + "||ORU^R01|" + std::to_string(i) + "|P|" + ver + "|||AL\rPID|1||12\rOBR|1||||||2024010300000" + d +
           "^X|2024010300100" + d + "|||A\rOBX|1|NM|HR^Heart||6" + d + "|bpm||||F|||2024010300000" + d + "\rOBX|2|NM|X||1.5^mg|u||||R|||bad" +
           "\rOBR|2||||||\"\"|20240103|||L\rOBX|1|NM|SP^O2||x|%||||C|||2024010300000" + d + "\rOBX|2|ST|T||hi||||||||";
  };
  const auto load = [](const char* doc) {
    LoadResult lr = load_site(doc);
    REQUIRE(lr.ok());
    return lr.site;
  };
  const auto none = load(R"j({"profile_format":1,"name":"t","tz":{"zone":"UTC"},"value_rules":[
    {"id":"none","plan":"nm_f64","tests":[{"field":"OBX.2","when":{"c1":"ZZ"}}]}]})j");
  const auto nm64 = load(R"j({"profile_format":1,"name":"t","tz":{"zone":"UTC"},"value_rules":[
    {"id":"nm64","plan":"nm_f64","tests":[{"field":"OBX.2","when":{"c1":"NM"}}]},
    {"id":"obr11","plan":"nm_f64","fields":["OBR.11"],"tests":[{"field":"OBR.11","when":{"c1":"A"}}]}]})j");
  const std::vector<ParsePlanExtractor::RowRef> rows = {{3, 2}, {4, 2}, {6, 5}, {7, 5}};
  for (const bool unbound : {true, false}) {
    INFO("store_unbound " << unbound);
    sb.store_unbound = unbound;
    TimeParser tp{none->tz};
    ParsePlanExtractor ea{EngineContext(tp)}, er{EngineContext(tp)};
    er.set_value_rules(none);
    REQUIRE(er.has_rules());
    BatchReport ra, rr;
    int i = 0;
    // MSH-12 changes mid-run; rules on for messages 4..6 (both sides the same rules), off again from message 7
    for (const char* ver : {"2.3", "2.3", "2.6", "2.6", "2.3", "2.5", "2.5", "2.3", "2.6"}) {
      if (i == 4) ea.set_value_rules(nm64), er.set_value_rules(nm64);
      if (i == 7) ea.set_value_rules(nullptr), er.set_value_rules(none);
      INFO("message " << i << " " << ver);
      const string t = text(ver, i++);
      Message m;
      REQUIRE(parse(t, m).ok());
      RecordBatch ba{std::span<const ColumnDesc>(cols)}, br{std::span<const ColumnDesc>(cols)};
      const auto sa = ea.store_rows(m, ba, sb, std::span<const ParsePlanExtractor::RowRef>(rows), ra);
      const auto sr = er.store_rows(m, br, sb, std::span<const ParsePlanExtractor::RowRef>(rows), rr);
      REQUIRE(ba.rows() == 4);
      string ca, cr;
      write_canonical(ba, ca);
      write_canonical(br, cr);
      CHECK(ca == cr);
      // OBR-11 "A" (the first OBR's rows): the rule's nm_f64 fits no code column while rules are on (null); else the router's code
      // (2.5 / 2.6) or no plan (2.3). OBR-11 "L" (the second OBR's rows) never meets the rule.
      const bool coded = string(ver) != "2.3";
      CHECK(valid(ba, 16, 0) == (coded && ea.has_rules() == false));
      CHECK(valid(ba, 16, 2) == coded);
      CHECK(sa.typed == sr.typed);
      CHECK(sa.extras == sr.extras);
    }
    CHECK_FALSE(ea.has_rules());
    CHECK(ea.decodes() == er.decodes());
    CHECK(ra.undecoded == rr.undecoded);
    CHECK(ea.prepares() == 1);
  }
}

// frugal: verifies ISS-234
// The prepare key is every member of every item: a binding changed in place (`when`, `comp`) is prepared again. Two text items of OBX-5,
// both when = always, are one text op (each stores the field); the second flipped to inexact makes it a raw sibling of a field a text
// item took (null). A plan item's comp set in place on an extras binding is validated again (rejected).
// frugal: verifies ISS-266
TEST_CASE("core: prepare key: a prepare that throws leaves nothing prepared; the same binding throws again") {
  constexpr ColumnDesc xcols[] = {kF32[0], kExtras};
  SBk xb;   // a comp plan item with an extras column: index_items rejects it
  xb.items = {{.tag = kObx, .field = 5, .col = 0, .ncols = 1, .comp = 1}};
  xb.extras_col = 1;
  Rig r;
  r.load(msg("2.6", "OBX|1|NM|HR||72|bpm"));
  RecordBatch x{std::span<const ColumnDesc>(xcols)};
  CHECK_THROWS_AS(r.ex.store_message(r.m, x, xb, r.rep), std::invalid_argument);
  CHECK_THROWS_AS(r.ex.store_message(r.m, x, xb, r.rep), std::invalid_argument);   // before the fix: "prepared", stored with half-built state
  const std::vector<ParsePlanExtractor::RowRef> rows = {{1, ParsePlanExtractor::kNoSegment}};
  CHECK_THROWS_AS(r.ex.store_rows(r.m, x, xb, std::span<const ParsePlanExtractor::RowRef>(rows), r.rep), std::invalid_argument);
  CHECK_THROWS_AS(r.ex.store_rows(r.m, x, xb, std::span<const ParsePlanExtractor::RowRef>(rows), r.rep), std::invalid_argument);
}

TEST_CASE("prepare key: a binding changed in place (when, comp) is prepared again") {
  constexpr ColumnDesc cols[] = {{"t5", HL7C_T_STRING, HL7C_T_STRING, true}, {"raw5", HL7C_T_STRING, HL7C_T_STRING, true}};
  SBk sb;
  sb.items = {{.tag = kObx, .field = 5, .col = 0, .ncols = 1, .kind = SBk::text}, {.tag = kObx, .field = 5, .col = 1, .ncols = 1, .kind = SBk::text}};
  sb.extras_col = SBk::kNoExtras;
  sb.store_unbound = false;
  Rig r;
  r.load(msg("2.6", "OBX|1|NM|HR||72|bpm"));
  RecordBatch b{std::span<const ColumnDesc>(cols)};
  r.ex.store_message(r.m, b, sb, r.rep);
  b.end_row();
  sb.items[1].when = SBk::inexact;
  r.ex.store_message(r.m, b, sb, r.rep);
  b.end_row();
  REQUIRE(b.rows() == 2);
  CHECK(valid(b, 1, 0));         // when = always: the second text item stores the field too
  CHECK_FALSE(valid(b, 1, 1));   // inexact: a raw sibling of a field a text item took stays null
  CHECK(valid(b, 0, 1));
  CHECK(r.ex.prepares() == 2);

  SBk xb;
  xb.items = {{.tag = kObx, .field = 5, .col = 0, .ncols = 1}};
  xb.extras_col = 1;
  constexpr ColumnDesc xcols[] = {kF32[0], kExtras};
  RecordBatch x{std::span<const ColumnDesc>(xcols)};
  r.ex.store_message(r.m, x, xb, r.rep);
  x.end_row();
  xb.items[0].comp = 1;
  CHECK_THROWS_AS(r.ex.store_message(r.m, x, xb, r.rep), std::invalid_argument);

  // a versioned binding (StoreBinding::version): reused without a compare at the same version, prepared again once bumped
  Rig v;
  v.load(msg("2.6", "OBX|1|NM|HR||72|bpm"));
  SBk vb = sb;
  vb.items[1].when = SBk::always;
  vb.version = 7;
  RecordBatch c{std::span<const ColumnDesc>(cols)};
  for (int k = 0; k < 2; ++k) {
    v.ex.store_message(v.m, c, vb, v.rep);
    c.end_row();
  }
  CHECK(v.ex.prepares() == 1);
  vb.items[1].when = SBk::inexact;
  ++vb.version;
  v.ex.store_message(v.m, c, vb, v.rep);
  c.end_row();
  CHECK(v.ex.prepares() == 2);
  CHECK(valid(c, 1, 1));
  CHECK_FALSE(valid(c, 1, 2));
}

// ISS-357: store_message of a text-and-row-metadata binding (no extras column) gives the general path's cells: the first non-empty
// occurrence (a second PID fills PID-5), parts, "" vs null by nullability, row metadata; store_message with the caller's fields gives the
// same row; a field count that does not match throws and writes nothing.
// frugal: verifies ISS-357
TEST_CASE("store_message: a text-only binding, searched or with the caller's fields, gives the general path's cells") {
  constexpr ColumnDesc cols[] = {{"id", HL7C_T_STRING, HL7C_T_STRING, false},    {"name", HL7C_T_STRING, HL7C_T_STRING, true},
                                 {"cls", HL7C_T_STRING, HL7C_T_STRING, true},    {"none", HL7C_T_STRING, HL7C_T_STRING, false},
                                 {"seq", HL7C_T_INT32, HL7C_T_INT32, false},     {"off", HL7C_T_INT64, HL7C_T_INT64, false}};
  const std::uint32_t kMsh = segment_tag("MSH");
  SBk sb;
  sb.items = {{.tag = kMsh, .field = 10, .col = 0, .ncols = 1, .kind = SBk::text, .first_rep = true},
              {.tag = kPid, .field = 5, .col = 1, .ncols = 1, .kind = SBk::text},
              {.tag = kPv1, .field = 2, .col = 2, .ncols = 1, .kind = SBk::text, .comp = 1},
              {.tag = kPv1, .field = 60, .col = 3, .ncols = 1, .kind = SBk::text},
              {.col = 4, .ncols = 1, .kind = SBk::row_ordinal},
              {.col = 5, .ncols = 1, .kind = SBk::record_offset}};
  sb.extras_col = SBk::kNoExtras;
  sb.store_unbound = false;
  Rig r;
  r.load("MSH|^~\\&|A|B|C|D|20240102030405||ADT^A01|X1~X2|P|2.6\rPID|1||9||\rPID|1||8||DOE^J\rPV1|1|I^W\r");
  ParsePlanExtractor::RowMeta meta;
  meta.ordinal = 3;
  meta.offset = 40;
  RecordBatch a{std::span<const ColumnDesc>(cols)}, b{std::span<const ColumnDesc>(cols)};
  r.ex.store_message(r.m, a, sb, r.rep, 0, meta);
  a.end_row();
  const std::array<std::string_view, 4> given = {r.m.field(0, 10), r.m.field(2, 5), r.m.field(3, 2), {}};
  r.ex.store_message(r.m, b, sb, r.rep, 0, meta, std::span<const std::string_view>(given));
  b.end_row();
  for (const RecordBatch* x : {&a, &b}) {
    REQUIRE(x->rows() == 1);
    const auto txt = [&](std::size_t col) {
      const Column& k = x->column(col);
      return string(reinterpret_cast<const char*>(k.data.data()) + k.offsets[0], static_cast<std::size_t>(k.offsets[1] - k.offsets[0]));
    };
    CHECK(txt(0) == "X1");
    CHECK(txt(1) == "DOE^J");   // the first PID's PID-5 is empty: the second one's
    CHECK(txt(2) == "I");
    CHECK(txt(3).empty());      // absent, non-nullable: ""
    CHECK(cell<std::int32_t>(*x, 4, 0) == 3);
    CHECK(cell<std::int64_t>(*x, 5, 0) == 40);
  }
  RecordBatch d{std::span<const ColumnDesc>(cols)};
  CHECK_THROWS_AS(r.ex.store_message(r.m, d, sb, r.rep, 0, meta, std::span<const std::string_view>(given.data(), 3)),
                  std::invalid_argument);
  CHECK(d.column(0).length == 0);
}

// frugal: verifies ISS-234
// The field program caches put_fast's shape of an op_plan item per router version and column table: one binding stored into batches of
// alternating column types (a dt group, a timestamp alone, a string column it cannot type) decodes into each as put() would, with the
// precision of each time text (digits given, fraction and offset excluded).
TEST_CASE("field program: the cached fast shape follows the batch's column table") {
  constexpr ColumnDesc dt3[] = {kDt[0], kDt[1], kDt[2]};
  constexpr ColumnDesc ts1[] = {{"t", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true}, {"p", HL7C_T_UINT8, HL7C_T_UINT8, true},
                                {"x", HL7C_T_STRING, HL7C_T_STRING, true}};
  constexpr ColumnDesc str[] = {{"s", HL7C_T_STRING, HL7C_T_STRING, true}, {"p", HL7C_T_UINT8, HL7C_T_UINT8, true},
                                {"x", HL7C_T_STRING, HL7C_T_STRING, true}};
  SBk sb;
  sb.items = {{.tag = kObx, .field = 14, .col = 0, .ncols = 3, .first_rep = true, .comp = 1}};
  sb.extras_col = SBk::kNoExtras;
  sb.store_unbound = false;
  Rig r;
  RecordBatch a{std::span<const ColumnDesc>(dt3)}, t{std::span<const ColumnDesc>(ts1)}, s{std::span<const ColumnDesc>(str)};
  const struct {
    const char* ts;
    int prec;
  } cases[] = {{"20240103000001", 14}, {"20240103000001.25-0500", 16}, {"202401030000+0100", 12}, {"20240103~x", 8}};
  std::size_t row = 0;
  for (const auto& c : cases) {
    INFO(c.ts);
    r.load(msg("2.6", string("OBX|1|NM|HR||72|bpm||||||||") + c.ts));
    for (RecordBatch* b : {&a, &t, &s}) {
      r.ex.store_message(r.m, *b, sb, r.rep);
      b->end_row();
    }
    CHECK(valid(a, 0, row));
    CHECK(cell<std::uint8_t>(a, 1, row) == c.prec);
    CHECK(valid(t, 0, row));
    CHECK(cell<std::uint8_t>(t, 1, row) == c.prec);
    CHECK(cell<std::int64_t>(t, 0, row) == cell<std::int64_t>(a, 0, row));
    CHECK_FALSE(valid(s, 0, row));
    ++row;
  }
  CHECK(r.ex.prepares() == 1);
}

// frugal: verifies ISS-234
// op_sib: a whole-field plan item and its raw text sibling (Session's OBX-5) in a kNoExtras binding store the cells the item scan of an
// extras binding stores, row after row as the OBX-2 type (and so the cached fit) changes: exact numbers (raw null), inexact ones (CQ
// unit, a repetition, a bad number: raw text), a type with no fitting column (value null, raw text), `""`, a non-string raw column.
TEST_CASE("op_sib: the OBX-5 sibling pair equals the item scan across OBX-2 types") {
  constexpr ColumnDesc cols[] = {kF32[0], {"raw5", HL7C_T_STRING, HL7C_T_STRING, true}, kF32[0], {"raw_i", HL7C_T_INT32, HL7C_T_INT32, true},
                                 kExtras};
  constexpr std::size_t kTyped = std::size(cols) - 1;
  SBk sb;
  sb.items = {{.tag = kObx, .field = 5, .col = 0, .ncols = 1}, {.tag = kObx, .field = 5, .col = 1, .ncols = 1, .kind = SBk::text, .when = SBk::inexact},
              {.tag = kObx, .field = 3, .col = 3, .ncols = 1, .kind = SBk::text, .when = SBk::inexact},
              {.tag = kObx, .field = 3, .col = 2, .ncols = 1}};
  sb.store_unbound = false;
  SBk nx = sb;
  nx.extras_col = SBk::kNoExtras;
  sb.extras_col = kTyped;
  const auto prof = utc_profile();
  TimeParser tp{prof->tz};
  ParsePlanExtractor ea{EngineContext(tp)}, eb{EngineContext(tp)};
  RecordBatch ba{std::span<const ColumnDesc>(cols)}, bb{std::span<const ColumnDesc>(cols, kTyped)};
  BatchReport ra, rb;
  const string obx = "\rOBX|1|NM|A||61|bpm\rOBX|2|NM|B||1.5^mg\rOBX|3|ST|C||text\rOBX|4|NM|D||\"\"\rOBX|5|NM|E||7~8\rOBX|6|NM|F||x1"
                     "\rOBX|7|SN|G||>^5\rOBX|8|NM|H||16777217\rOBX|9|CE|I||C^D\rOBX|10|NM|J||62";
  for (const char* ver : {"2.6", "2.3"}) {
    const string t = string("MSH|^~\\&|A|F|R|F|20240102030405||ORU^R01|1|P|") + ver + obx;
    Message m;
    REQUIRE(parse(t, m).ok());
    ea.store_rows(m, ba, sb, kObx, ra);
    eb.store_rows(m, bb, nx, kObx, rb);
  }
  REQUIRE(bb.rows() == 20);
  for (std::size_t c = 0; c < kTyped; ++c) {
    INFO(cols[c].name);
    CHECK(same_cells(ba.column(c), bb.column(c)));
  }
  CHECK(ea.decodes() == eb.decodes());
  CHECK(ra.values == rb.values);
  CHECK(ra.undecoded == rb.undecoded);
  CHECK(cell<float>(bb, 0, 0) == 61.0f);
  CHECK_FALSE(valid(bb, 1, 0));   // exact: no raw text
  CHECK(valid(bb, 1, 1));         // the CQ unit: raw text
  CHECK(valid(bb, 1, 2));         // ST: no fitting column, raw text
}

// frugal: verifies ISS-234
// B1: store_rows visits only the segments whose tag has items of the scopes in hand: the OBR / OBX of a group outside the row list
// (row and parent items only) cost no decode and change no cell; the same holds with an extras column when unbound fields are not kept.
// More bound tags than the tag map holds (find_tag's scan) give the same cells.
TEST_CASE("store_rows: segments outside the row list with no eligible item are not decoded; many bound tags") {
  constexpr std::uint32_t kObrT = segment_tag("OBR");
  constexpr ColumnDesc cols[] = {{"pid3", HL7C_T_STRING, HL7C_T_STRING, true}, {"obr4", HL7C_T_STRING, HL7C_T_STRING, true},
                                 {"obr7", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true}, kF32[0],
                                 {"obx3", HL7C_T_STRING, HL7C_T_STRING, true}, kExtras};
  constexpr std::size_t kTyped = std::size(cols) - 1;
  SBk base;
  base.items = {{.tag = kPid, .field = 3, .col = 0, .ncols = 1, .kind = SBk::text, .scope = SBk::message},
                {.tag = kObrT, .field = 4, .col = 1, .ncols = 1, .kind = SBk::text, .scope = SBk::parent},
                {.tag = kObrT, .field = 7, .col = 2, .ncols = 1, .scope = SBk::parent},
                {.tag = kObx, .field = 5, .col = 3, .ncols = 1},
                {.tag = kObx, .field = 3, .col = 4, .ncols = 1, .kind = SBk::text}};
  base.store_unbound = false;
  const string g1 = "MSH|^~\\&|A|F|R|F|20240102030405||ORU^R01|1|P|2.6\rPID|1||M1\rOBR|1|||P^X|||20240103000001\rOBX|1|NM|HR||61\rOBX|2|NM|RR||12";
  const string g2 = "\rOBR|2|||Q^Y|||20240103000002\rOBX|1|NM|SP||97";
  const std::vector<ParsePlanExtractor::RowRef> rows = {{3, 2}, {4, 2}};
  for (const bool extras : {false, true}) {
    INFO("extras " << extras);
    SBk sb = base;
    sb.extras_col = extras ? kTyped : SBk::kNoExtras;
    const std::span<const ColumnDesc> cs(cols, extras ? std::size(cols) : kTyped);
    const auto prof = utc_profile();
    TimeParser tp{prof->tz};
    ParsePlanExtractor e1{EngineContext(tp)}, e2{EngineContext(tp)};
    e1.set_trusted_text(true), e2.set_trusted_text(true);
    RecordBatch b1{cs}, b2{cs};
    BatchReport r1, r2;
    Message m1, m2;
    const string t1 = g1, t2 = g1 + g2;
    REQUIRE(parse(t1, m1).ok());
    REQUIRE(parse(t2, m2).ok());
    e1.store_rows(m1, b1, sb, std::span<const ParsePlanExtractor::RowRef>(rows), r1);
    e2.store_rows(m2, b2, sb, std::span<const ParsePlanExtractor::RowRef>(rows), r2);
    CHECK(e1.decodes() == e2.decodes());
    REQUIRE(b2.rows() == 2);
    for (std::size_t c = 0; c < cs.size(); ++c) {
      INFO(cols[c].name);
      CHECK(same_cells(b1.column(c), b2.column(c)));
    }
    CHECK(cell<float>(b2, 3, 1) == 12.0f);
  }
  // 20 bound tags (Z00..Z19, text items) and the OBX-5 item: more tags than the tag map takes (find_tag scans)
  std::vector<ColumnDesc> tcols = {kF32[0]};
  SBk many;
  many.extras_col = SBk::kNoExtras;
  many.store_unbound = false;
  for (std::size_t z = 0; z < 20; ++z) {
    const std::uint32_t tag = 'Z' | static_cast<std::uint32_t>('0' + z / 10) << 8 | static_cast<std::uint32_t>('0' + z % 10) << 16;   // "Zdd"
    tcols.push_back({"z", HL7C_T_STRING, HL7C_T_STRING, true});
    many.items.push_back({.tag = tag, .field = 1, .col = 1 + z, .ncols = 1, .kind = SBk::text, .scope = SBk::message});
  }
  many.items.push_back({.tag = kObx, .field = 5, .col = 0, .ncols = 1});
  Rig r;
  r.load("MSH|^~\\&|A|F|R|F|20240102030405||ORU^R01|1|P|2.6\rZ17|zz\rOBX|1|NM|HR||61");
  RecordBatch tb{std::span<const ColumnDesc>(tcols)};
  r.ex.store_rows(r.m, tb, many, kObx, r.rep);
  REQUIRE(tb.rows() == 1);
  CHECK(cell<float>(tb, 0, 0) == 61.0f);
  CHECK(valid(tb, 1 + 17, 0));
  CHECK_FALSE(valid(tb, 1 + 3, 0));
}

// frugal: verifies ISS-234
// kNoExtras store_rows writes a message / parent text cell once with its row count, and a ScopeFill may do the same (fill_rows()): the
// cells equal those of a ScopeFill that appends one value (repeated by the extractor).
TEST_CASE("kNoExtras scope cells: written once with the row count; a ScopeFill of fill_rows() values equals one repeated value") {
  constexpr std::uint32_t kObrT = segment_tag("OBR");
  constexpr ColumnDesc cols[] = {{"pid3", HL7C_T_STRING, HL7C_T_STRING, true}, {"pid5", HL7C_T_STRING, HL7C_T_STRING, true},
                                 {"obr4", HL7C_T_STRING, HL7C_T_STRING, true}, {"obx3", HL7C_T_STRING, HL7C_T_STRING, true},
                                 {"msg_fill", HL7C_T_INT64, HL7C_T_INT64, true}, {"obr_fill", HL7C_T_STRING, HL7C_T_STRING, true},
                                 {"row_fill", HL7C_T_INT32, HL7C_T_INT32, true}};
  SBk sb;
  sb.items = {{.tag = kPid, .field = 3, .col = 0, .ncols = 1, .kind = SBk::text, .scope = SBk::message},
              {.tag = kPid, .field = 5, .col = 1, .ncols = 1, .kind = SBk::text, .scope = SBk::message},
              {.tag = kObrT, .field = 4, .col = 2, .ncols = 1, .kind = SBk::text, .scope = SBk::parent},
              {.tag = kObx, .field = 3, .col = 3, .ncols = 1, .kind = SBk::text},
              {.col = 4, .ncols = 1, .kind = SBk::fill, .scope = SBk::message},
              {.col = 5, .ncols = 1, .kind = SBk::fill, .scope = SBk::parent},
              {.col = 6, .ncols = 1, .kind = SBk::fill}};
  sb.extras_col = SBk::kNoExtras;
  sb.store_unbound = false;
  const string text = "MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\rPID|1||123||\"\"\r"
                      "OBR|1|||P^X\rOBX|1|NM|A||1\rOBX|2|NM|B||2\rOBR|2|||\"\"\rOBX|1|NM|C||3\rOBX|2|NM|D||4\rOBX|3|NM|E||5";
  Message m;
  REQUIRE(parse(text, m).ok());
  const std::vector<ParsePlanExtractor::RowRef> rows = {{3, 2}, {4, 2}, {6, 5}, {7, 5}, {8, 5}};
  const auto prof = utc_profile();
  TimeParser tp{prof->tz};
  RecordBatch one{std::span<const ColumnDesc>(cols)}, all{std::span<const ColumnDesc>(cols)};
  std::vector<std::size_t> seen;
  for (const bool bulk : {false, true}) {
    ParsePlanExtractor ex{EngineContext(tp)};
    RecordBatch& b = bulk ? all : one;
    const ParsePlanExtractor::ScopeFill sf = [&](std::size_t item, std::size_t seg) {
      const std::size_t n = bulk ? ex.fill_rows() : 1;
      if (bulk) seen.push_back(ex.fill_rows());
      if (item == 4) b.append_int_repeat(4, 77, n);
      else if (item == 5) b.append_bytes_repeat(5, seg == 2 ? "first" : "second", n);
      else b.append_int_repeat(6, static_cast<std::int64_t>(seg), n);
    };
    BatchReport rep;
    ex.store_rows(m, b, sb, std::span<const ParsePlanExtractor::RowRef>(rows), rep, 0,sf);
    REQUIRE(b.rows() == 5);
  }
  CHECK(seen == std::vector<std::size_t>{2, 1, 1, 3, 1, 1, 1, 5});   // parent 1, its rows, parent 2, its rows, the message
  for (std::size_t c = 0; c < std::size(cols); ++c) {
    INFO(cols[c].name);
    CHECK(same_cells(one.column(c), all.column(c)));
  }
  const auto cs = [&](std::size_t c, std::size_t row) {
    const Column& k = all.column(c);
    return string(reinterpret_cast<const char*>(k.data.data()) + k.offsets[row], static_cast<std::size_t>(k.offsets[row + 1] - k.offsets[row]));
  };
  for (std::size_t r = 0; r < 5; ++r) {
    CHECK(cs(0, r) == "123");
    CHECK_FALSE(valid(all, 1, r));   // `""`: null, every row
    CHECK(cell<std::int64_t>(all, 4, r) == 77);
    CHECK(cs(5, r) == (r < 2 ? "first" : "second"));
  }
  CHECK((cs(2, 0) == "P^X" && cs(2, 1) == "P^X"));
  for (std::size_t r = 2; r < 5; ++r) CHECK_FALSE(valid(all, 2, r));
  CHECK((cs(3, 0) == "A" && cs(3, 4) == "E"));
  CHECK(cell<std::int32_t>(all, 6, 4) == 8);
  CHECK(all.column(0).data.size() == 15);   // "123" five times
}

// frugal: verifies ISS-234
TEST_CASE("raw-text sibling: text in a component no plan entry names (CQ unit) makes the value inexact; a `\"\"` one does not") {
  for (const auto& [v5, text] : {std::pair<string, bool>{"12.5^bpm", true}, {"12.5^\"\"", false}, {"12.5", false}}) {
    Rig r;
    r.load(msg("2.6", "OBX|1|CQ|X||" + v5));
    constexpr ColumnDesc cols[] = {kF32[0], {"value_text", HL7C_T_STRING, HL7C_T_STRING, true}};
    RecordBatch b{std::span<const ColumnDesc>(cols)};
    SBk sb;
    sb.items = {{.tag = kObx, .field = 5, .col = 0, .ncols = 1},
                {.tag = kObx, .field = 5, .col = 1, .ncols = 1, .kind = SBk::text, .first_rep = false, .comp = 0, .scope = SBk::row,
                 .when = SBk::inexact}};
    sb.extras_col = SBk::kNoExtras;
    sb.store_unbound = false;
    r.ex.store_rows(r.m, b, sb, kObx, r.rep);
    REQUIRE(b.rows() == 1);
    INFO(v5);
    CHECK(cell<float>(b, 0, 0) == 12.5f);
    CHECK(valid(b, 1, 0) == text);
  }
}

// frugal: verifies ISS-229
TEST_CASE("store_unbound: default keeps every unbound field in extras; false skips them, bound and text items unchanged") {
  const string text = msg("2.6", "OBX|1|NM|X||5~x");
  std::size_t extras_n[2] = {0, 0};
  for (const bool unbound : {true, false}) {
    Rig r;
    r.load(text);
    constexpr ColumnDesc cols[] = {kF32[0], {"id", HL7C_T_STRING, HL7C_T_STRING, true}, kExtras};
    RecordBatch b{std::span<const ColumnDesc>(cols)};
    SBk sb;
    sb.items = {{.tag = kObx, .field = 5, .col = 0, .ncols = 1}, {.tag = kPid, .field = 3, .col = 1, .ncols = 1, .kind = SBk::text}};
    sb.extras_col = 2;
    sb.store_unbound = unbound;
    const auto res = r.ex.store_message(r.m, b, sb, r.rep);
    b.end_row();
    const auto ex = extras_of(b, 2, 0);
    extras_n[unbound ? 0 : 1] = ex.size();
    CHECK(res.typed == 2);                                 // bound items identical
    CHECK(cell<float>(b, 0, 0) == 5.0f);
    CHECK(valid(b, 1, 0));
    CHECK(at(ex, "OBX", 1, 5).size() == 1);               // the undecoded repeat of a BOUND field stays in extras
    CHECK(at(ex, "PID", 1, 1).size() == (unbound ? 1u : 0u));   // PID-1 is unbound
    CHECK(at(ex, "MSH", 1, 3).size() == (unbound ? 1u : 0u));
  }
  CHECK(extras_n[0] > extras_n[1]);
  CHECK(extras_n[1] == 1);
}

// frugal: verifies ISS-231
TEST_CASE("store_unbound: a bound field whose value is not stored (OBX-5 ST on a lone f32 item) goes whole to extras either way") {
  for (const bool unbound : {true, false}) {
    Rig r;
    r.load(msg("2.6", "OBX|1|ST|X||abc"));
    RecordBatch b{std::span<const ColumnDesc>(kF32X)};
    SBk sb;
    sb.items = {{.tag = kObx, .field = 5, .col = 0, .ncols = 1}};
    sb.extras_col = 1;
    sb.store_unbound = unbound;
    r.ex.store_message(r.m, b, sb, r.rep);
    b.end_row();
    CHECK_FALSE(valid(b, 0, 0));
    const auto e = at(extras_of(b, 1, 0), "OBX", 1, 5);
    REQUIRE(e.size() == 1);
    CHECK((e[0].rep == -1 && e[0].comp == -1 && e[0].raw == "abc"));
  }
}

// frugal: verifies ISS-229
TEST_CASE("store_rows: a message-level text item over N rows does not grow extras (its leftover repetitions are stored once)") {
  const string obx = "OBX|1|NM|X||5\rOBX|2|NM|X||6\rOBX|3|NM|X||7";
  for (const bool unbound : {true, false}) {
    Rig r;
    r.load(msg("2.6", obx));
    // PID-3 is "123"; use a message with a repeated PID-3 instead
    string t = r.text;
    const auto p = t.find("PID|1||123");
    REQUIRE(p != string::npos);
    t.replace(p, 10, "PID|1||123~456");
    Rig r2;
    r2.load(t);
    constexpr ColumnDesc cols[] = {{"id", HL7C_T_STRING, HL7C_T_STRING, true}, kExtras};
    RecordBatch b{std::span<const ColumnDesc>(cols)};
    SBk sb;
    sb.items = {{.tag = kPid, .field = 3, .col = 0, .ncols = 1, .kind = SBk::text, .first_rep = true}};
    sb.extras_col = 1;
    sb.store_unbound = unbound;
    r2.ex.store_rows(r2.m, b, sb, kObx, r2.rep);
    REQUIRE(b.rows() == 3);
    std::size_t n = 0;
    for (std::size_t row = 0; row < 3; ++row) n += at(extras_of(b, 1, row), "PID", 1, 3).size();
    CHECK(n == 1);   // "456", once, in the first row
  }
}

// ---- ISS-230: scopes (message / parent / row), explicit row list, fill items ----

namespace {
constexpr std::uint32_t kObr = segment_tag("OBR");
// 0-2 MSH-7 dt (message) | 3 PID-3 text (message) | 4-6 OBR-7 dt (parent) | 7 OBR-4 text (parent) | 8 OBX-5 f32 (row) | 9-11 OBX-14 dt (row)
// 12 fill (message) | 13 fill (parent) | 14 fill (row, per row) | 15 extras
constexpr ColumnDesc kScoped[] = {
    {"mt", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true}, {"mp", HL7C_T_UINT8, HL7C_T_UINT8, true}, {"mz", HL7C_T_INT16, HL7C_T_INT16, true},
    {"pid", HL7C_T_STRING, HL7C_T_STRING, true},
    {"ot", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true}, {"op", HL7C_T_UINT8, HL7C_T_UINT8, true}, {"oz", HL7C_T_INT16, HL7C_T_INT16, true},
    {"obr4", HL7C_T_STRING, HL7C_T_STRING, true},
    {"v", HL7C_T_FLOAT32, HL7C_T_FLOAT32, true},
    {"xt", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true}, {"xp", HL7C_T_UINT8, HL7C_T_UINT8, true}, {"xz", HL7C_T_INT16, HL7C_T_INT16, true},
    {"fm", HL7C_T_STRING, HL7C_T_STRING, true}, {"fp", HL7C_T_STRING, HL7C_T_STRING, true}, {"fr", HL7C_T_STRING, HL7C_T_STRING, true},
    kExtras};
std::string str_at(const RecordBatch& b, std::size_t col, std::size_t row) {
  const Column& k = b.column(col);
  return string(reinterpret_cast<const char*>(k.data.data()) + k.offsets[row], static_cast<std::size_t>(k.offsets[row + 1] - k.offsets[row]));
}
SBk scoped_binding(std::uint8_t msg_scope, std::uint8_t parent_scope) {
  SBk sb;
  SBk::Item msh7{.tag = segment_tag("MSH"), .field = 7, .col = 0, .ncols = 3};
  SBk::Item pid3{.tag = kPid, .field = 3, .col = 3, .ncols = 1, .kind = SBk::text};
  SBk::Item obr7{.tag = kObr, .field = 7, .col = 4, .ncols = 3};
  SBk::Item obr4{.tag = kObr, .field = 4, .col = 7, .ncols = 1, .kind = SBk::text, .first_rep = false, .comp = 1};
  SBk::Item obx5{.tag = kObx, .field = 5, .col = 8, .ncols = 1};
  SBk::Item obx14{.tag = kObx, .field = 14, .col = 9, .ncols = 3};
  msh7.scope = pid3.scope = msg_scope;
  obr7.scope = obr4.scope = parent_scope;
  SBk::Item fm{.tag = 0, .field = 0, .col = 12, .ncols = 1, .kind = SBk::fill}, fp{.tag = 0, .field = 0, .col = 13, .ncols = 1, .kind = SBk::fill},
      fr{.tag = 0, .field = 0, .col = 14, .ncols = 1, .kind = SBk::fill};   // null unless a ScopeFill is given
  fm.scope = SBk::message;
  fp.scope = SBk::parent;
  sb.items = {msh7, pid3, obr7, obr4, obx5, obx14, fm, fp, fr};
  sb.extras_col = 15;
  return sb;
}
// MSH, PID, then groups of (OBR, n OBX): returns the text; row/parent segment indexes follow the order written
struct Oru {
  string text;
  std::vector<ParsePlanExtractor::RowRef> rows;
};
Oru oru(const std::vector<int>& groups, const string& msh7 = "20240102030405") {
  Oru o;
  o.text = "MSH|^~\\&|APP|FAC|A|B|" + msh7 + "||ORU^R01|1|P|2.6\rPID|1||123~456||N^M\r";
  std::size_t seg = 2;
  int g = 0;
  for (const int n : groups) {
    const std::size_t parent = seg++;
    o.text += "OBR|" + std::to_string(g + 1) + "|||PANEL" + std::to_string(g) + "^X|||2024010" + std::to_string(g + 3) + "0000\r";
    for (int k = 0; k < n; ++k) {
      o.text += "OBX|" + std::to_string(k + 1) + "|NM|X||" + std::to_string(k + 1) + "|u||||||||2024020" + std::to_string(g + 1) + "1200" + std::to_string(10 + k) + "\r";
      o.rows.push_back({seg++, parent});
    }
    ++g;
  }
  return o;
}
struct Scoped {
  RecordBatch b{std::span<const ColumnDesc>(kScoped)};
  BatchReport rep;
  ParsePlanExtractor::StoreResult res;
  std::size_t decodes = 0;
};
Scoped scoped_store(const Oru& o, const SBk& sb, const ParsePlanExtractor::ScopeFill& sf = {}) {
  Rig r;
  r.load(o.text);
  Scoped s;
  const std::size_t d0 = r.ex.decodes();
  s.res = r.ex.store_rows(r.m, s.b, sb, std::span<const ParsePlanExtractor::RowRef>(o.rows), s.rep, 0,sf);
  s.decodes = r.ex.decodes() - d0;
  return s;
}
}  // namespace

// frugal: verifies ISS-230
TEST_CASE("store_rows scopes: message and parent items are decoded once; an N-row message costs N-1 extra rows of row items only") {
  const SBk sb = scoped_binding(SBk::message, SBk::parent);
  const Scoped one = scoped_store(oru({1}), sb), many = scoped_store(oru({20}), sb);
  REQUIRE(one.b.rows() == 1);
  REQUIRE(many.b.rows() == 20);
  // decodes: MSH-7 + OBR-7 (once each) + OBX-5 and OBX-14 per row
  CHECK(one.decodes == 2 + 2 * 1);
  CHECK(many.decodes == 2 + 2 * 20);
  CHECK(many.decodes - one.decodes == 2 * 19);
  // counters and typed/extras totals of the scoped items do not depend on N
  CHECK(many.rep.values.bad == one.rep.values.bad);
  CHECK(many.rep.values.rounded == one.rep.values.rounded);
  CHECK(many.res.typed == one.res.typed + 2 * 19);
  // values repeated down every row
  for (std::size_t row = 0; row < 20; ++row) {
    for (const std::size_t c : {0u, 1u, 2u, 4u, 5u, 6u}) CHECK(valid(many.b, c, row) == valid(one.b, c, 0));
    CHECK(cell<std::int64_t>(many.b, 0, row) == cell<std::int64_t>(one.b, 0, 0));
    CHECK(cell<std::int64_t>(many.b, 4, row) == cell<std::int64_t>(one.b, 4, 0));
    CHECK(str_at(many.b, 3, row) == "123~456");
    CHECK(str_at(many.b, 7, row) == "PANEL0");
    CHECK(cell<float>(many.b, 8, row) == static_cast<float>(row + 1));
    CHECK(valid(many.b, 9, row));
    CHECK(cell<std::int64_t>(many.b, 9, row) != cell<std::int64_t>(many.b, 9, (row + 1) % 20));   // OBX-14 differs per row
  }
}

// frugal: verifies ISS-230
TEST_CASE("store_rows scopes: a bad message timestamp counts once whatever the row count, and its null is repeated") {
  const SBk sb = scoped_binding(SBk::message, SBk::parent);
  const Scoped one = scoped_store(oru({1}, "2024xx"), sb), many = scoped_store(oru({20}, "2024xx"), sb);
  CHECK(one.rep.values.bad >= 1);
  CHECK(many.rep.values.bad == one.rep.values.bad);
  for (std::size_t row = 0; row < 20; ++row) CHECK_FALSE(valid(many.b, 0, row));
}

// frugal: verifies ISS-230
TEST_CASE("store_rows scopes: parent scope follows the OBR boundaries of a 2-OBR message; unselected OBX and extras stay in row 0") {
  const SBk sb = scoped_binding(SBk::message, SBk::parent);
  Oru o = oru({3, 2});
  o.rows.erase(o.rows.begin() + 1);   // OBX segment 4 is not a row: its fields go to extras of row 0
  const Scoped s = scoped_store(o, sb);
  REQUIRE(s.b.rows() == 4);
  const char* want[] = {"PANEL0", "PANEL0", "PANEL1", "PANEL1"};
  for (std::size_t row = 0; row < 4; ++row) CHECK(str_at(s.b, 7, row) == want[row]);
  CHECK(cell<std::int64_t>(s.b, 4, 0) == cell<std::int64_t>(s.b, 4, 1));
  CHECK(cell<std::int64_t>(s.b, 4, 2) == cell<std::int64_t>(s.b, 4, 3));
  CHECK(cell<std::int64_t>(s.b, 4, 1) != cell<std::int64_t>(s.b, 4, 2));   // OBR-7 of the second OBR
  // decodes: MSH-7 once, OBR-7 once per OBR, two per row
  CHECK(s.decodes == 1 + 2 + 2 * 4);
  CHECK(cell<float>(s.b, 8, 0) == 1.0f);
  CHECK(cell<float>(s.b, 8, 1) == 3.0f);   // the OBX 2 segment was skipped
  const auto e0 = extras_of(s.b, 15, 0);
  CHECK_FALSE(at(e0, "OBX", 2, 5).empty());
  CHECK_FALSE(at(e0, "MSH", 1, 3).empty());
  for (std::size_t row = 1; row < 4; ++row) {   // message-level extras are stored once, in row 0
    const auto e = extras_of(s.b, 15, row);
    CHECK(at(e, "MSH", 1, 3).empty());
    CHECK(at(e, "OBX", 2, 5).empty());
  }
}

// frugal: verifies ISS-230
TEST_CASE("store_rows scopes: default scope keeps today's behaviour (message-level item once per call, row items per row); rows without a parent are null") {
  const SBk sb = scoped_binding(SBk::row, SBk::row);   // default scopes: non-row tags are message level
  const Scoped s = scoped_store(oru({4}), sb);
  CHECK(s.decodes == 2 + 2 * 4);   // MSH-7, OBR-7 (message level: first OBR), then per row
  for (std::size_t row = 0; row < 4; ++row) {
    CHECK(str_at(s.b, 7, row) == "PANEL0");
    CHECK(str_at(s.b, 3, row) == "123~456");
  }
  // explicit parent scope with rows that name no parent: the cells are null
  Oru o = oru({3});
  for (auto& w : o.rows) w.parent = ParsePlanExtractor::kNoSegment;
  const Scoped np = scoped_store(o, scoped_binding(SBk::message, SBk::parent));
  for (std::size_t row = 0; row < 3; ++row) {
    CHECK_FALSE(valid(np.b, 7, row));
    CHECK_FALSE(valid(np.b, 4, row));
    CHECK(valid(np.b, 3, row));
  }
  // the legacy overload (row_tag) gives the same rows as the list of every OBX
  Rig r;
  r.load(oru({3}).text);
  RecordBatch b{std::span<const ColumnDesc>(kScoped)};
  BatchReport rep;
  r.ex.store_rows(r.m, b, scoped_binding(SBk::message, SBk::row), kObx, rep);
  REQUIRE(b.rows() == 3);
  CHECK(str_at(b, 3, 2) == "123~456");
  CHECK(cell<float>(b, 8, 2) == 3.0f);
}

// frugal: verifies ISS-440
TEST_CASE("store_rows(row_tag OBX): default-scope OBR items take the row's own OBR (parent scope), as an explicit parent row list") {
  const SBk def = scoped_binding(SBk::message, SBk::row), par = scoped_binding(SBk::message, SBk::parent);
  const Oru o = oru({2, 1});   // MSH PID OBR(t1) OBX OBX OBR(t2) OBX
  const Scoped list = scoped_store(o, par);
  Rig r;
  r.load(o.text);
  Scoped s;
  r.ex.store_rows(r.m, s.b, def, kObx, s.rep);
  REQUIRE(s.b.rows() == 3);
  const char* want[] = {"PANEL0", "PANEL0", "PANEL1"};
  for (std::size_t row = 0; row < 3; ++row) {
    CHECK(str_at(s.b, 7, row) == want[row]);
    CHECK(cell<std::int64_t>(s.b, 4, row) == cell<std::int64_t>(list.b, 4, row));
    CHECK(extras_of(s.b, 15, row).size() == extras_of(list.b, 15, row).size());
  }
  CHECK(cell<std::int64_t>(s.b, 4, 1) != cell<std::int64_t>(s.b, 4, 2));   // OBR-7 of the second OBR, not the first one repeated
  CHECK(at(extras_of(s.b, 15, 0), "OBR", 2, 7).empty());                    // ... and not in row 0's extras
  // no OBX: the one row takes the first OBR; no OBR: null
  Rig q;
  q.load("MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\rOBR|1|||P0^X|||20240103000000\rOBR|2|||P1^X\r");
  RecordBatch b{std::span<const ColumnDesc>(kScoped)};
  BatchReport rep;
  q.ex.store_rows(q.m, b, def, kObx, rep);
  q.load("MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\rOBX|1|NM|X||1\r");
  q.ex.store_rows(q.m, b, def, kObx, rep);
  REQUIRE(b.rows() == 2);
  CHECK(str_at(b, 7, 0) == "P0");
  CHECK(valid(b, 4, 0));
  CHECK_FALSE(valid(b, 7, 1));
  CHECK_FALSE(valid(b, 4, 1));
}

// frugal: verifies ISS-442
TEST_CASE("store_rows(row_tag OBX): NTE after an OBX belongs to that row (typed per row, extras in the row); NTE before any OBX: row 0") {
  // MSH OBR NTE(set 1, before any OBX) OBX NTE(2) NTE(3) OBX NTE(4): synthetic
  const string text = "MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\rOBR|1|||P0\rNTE|1||pre\rOBX|1|NM|X||1\rNTE|1||a\r"
                      "NTE|2||b\rOBX|2|NM|X||2\rNTE|1||c\r";
  constexpr ColumnDesc cols[] = {kF32[0], {"n", HL7C_T_STRING, HL7C_T_STRING, true}, kExtras};
  SBk typed;
  typed.items = {{.tag = kObx, .field = 5, .col = 0, .ncols = 1}, {.tag = segment_tag("NTE"), .field = 3, .col = 1, .ncols = 1, .kind = SBk::text}};
  typed.extras_col = 2;
  SBk unbound;
  unbound.items = {{.tag = kObx, .field = 5, .col = 0, .ncols = 1}, {.tag = 0, .field = 0, .col = 1, .ncols = 1, .kind = SBk::fill}};
  unbound.extras_col = 2;
  for (const bool bound : {true, false}) {
    INFO(bound);
    Rig r;
    r.load(text);
    RecordBatch b{std::span<const ColumnDesc>(cols)};
    BatchReport rep;
    r.ex.store_rows(r.m, b, bound ? typed : unbound, kObx, rep);
    REQUIRE(b.rows() == 2);
    const std::vector<Ex> x0 = extras_of(b, 2, 0), x1 = extras_of(b, 2, 1);
    CHECK(at(x0, "NTE", 1, 3).size() == 1);   // before any OBX: row 0, as before (bound: outside its row scope)
    CHECK(at(x0, "NTE", 3, 1).size() == 1);   // NTE-1 of row 0's second NTE
    CHECK(at(x1, "NTE", 4, 1).size() == 1);   // row 1's NTE in row 1, not row 0
    CHECK(at(x0, "NTE", 4, 1).empty());
    CHECK(at(x0, "NTE", 3, 3).size() == 1);   // row 0's second NTE-3: typed takes the first only
    if (bound) {
      CHECK(str_at(b, 1, 0) == "a");
      CHECK(str_at(b, 1, 1) == "c");
      CHECK(at(x0, "NTE", 2, 3).empty());
      CHECK(at(x1, "NTE", 4, 3).empty());
    } else {
      CHECK(at(x0, "NTE", 2, 3).size() == 1);
      CHECK(at(x1, "NTE", 4, 3).size() == 1);
    }
  }
  // no extras column: the NTE item typed per row all the same
  SBk lean = typed;
  lean.extras_col = SBk::kNoExtras;
  constexpr ColumnDesc lcols[] = {kF32[0], {"n", HL7C_T_STRING, HL7C_T_STRING, true}};
  Rig r;
  r.load(text);
  RecordBatch b{std::span<const ColumnDesc>(lcols)};
  BatchReport rep;
  r.ex.store_rows(r.m, b, lean, kObx, rep);
  REQUIRE(b.rows() == 2);
  CHECK(str_at(b, 1, 0) == "a");
  CHECK(str_at(b, 1, 1) == "c");
  // no NTE: the same rows as before (row 0 keeps the message's other extras)
  Rig q;
  q.load("MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\rOBR|1|||P0\rOBX|1|NM|X||1\rOBX|2|NM|X||2\r");
  RecordBatch c{std::span<const ColumnDesc>(cols)};
  q.ex.store_rows(q.m, c, typed, kObx, rep);
  REQUIRE(c.rows() == 2);
  CHECK_FALSE(valid(c, 1, 0));
  CHECK_FALSE(valid(c, 1, 1));
  CHECK(at(extras_of(c, 2, 0), "OBR", 1, 4).size() == 1);
}

// frugal: verifies ISS-459
TEST_CASE("store_rows(row_tag OBX): NTE right after an OBR is that OBR's (parent item, extras in its first row); after PID: row 0") {
  // MSH PID NTE(a, set 1) OBR(1) OBX NTE(b, set 2) OBR(2) NTE(c, set 3) OBX [ZZZ: a non-row segment after the rows, rows buffered]
  constexpr std::uint32_t kNte = segment_tag("NTE");
  const string head = "MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\rPID|1||123\rNTE|1||a\rOBR|1|||P0\rOBX|1|NM|X||1\r"
                      "NTE|2||b\rOBR|2|||P1\rNTE|3||c\rOBX|2|NM|X||2\r";
  constexpr ColumnDesc cols[] = {kF32[0], {"n", HL7C_T_STRING, HL7C_T_STRING, true}, {"pn", HL7C_T_STRING, HL7C_T_STRING, true}, kExtras};
  SBk sb;
  sb.items = {{.tag = kObx, .field = 5, .col = 0, .ncols = 1},
              {.tag = kNte, .field = 3, .col = 1, .ncols = 1, .kind = SBk::text},
              {.tag = kNte, .field = 3, .col = 2, .ncols = 1, .kind = SBk::text, .scope = SBk::parent}};
  sb.extras_col = 3;
  for (const bool tail : {false, true}) {
    INFO(tail);
    Rig r;
    r.load(tail ? head + "ZZZ|z\r" : head);
    RecordBatch b{std::span<const ColumnDesc>(cols)};
    BatchReport rep;
    r.ex.store_rows(r.m, b, sb, kObx, rep);
    REQUIRE(b.rows() == 2);
    CHECK(str_at(b, 1, 0) == "b");   // default scope: row level (ISS-442), NTE(c) is no row's child
    CHECK_FALSE(valid(b, 1, 1));
    CHECK_FALSE(valid(b, 2, 0));     // parent scope: order 1 has no NTE of its own
    CHECK(str_at(b, 2, 1) == "c");
    const std::vector<Ex> x0 = extras_of(b, 3, 0), x1 = extras_of(b, 3, 1);
    CHECK(at(x0, "NTE", 1, 3).size() == 1);   // after PID: message level, row 0
    CHECK(at(x0, "NTE", 2, 1).size() == 1);   // OBX 1's child
    CHECK(at(x1, "NTE", 3, 1).size() == 1);   // order 2's note: its first row
    CHECK(at(x0, "NTE", 3, 1).empty());
    CHECK(at(x0, "OBR", 2, 1).size() == 1);   // narrow: the OBR's own fields stay in row 0
    REQUIRE_FALSE(x1.empty());
    CHECK(x1.front().seg == "NTE");           // before the row's own extras
    if (tail) CHECK(at(x0, "ZZZ", 1, 1).size() == 1);
  }
  // no NTE item: NTE(c) whole in row 1
  SBk ub;
  ub.items = {{.tag = kObx, .field = 5, .col = 0, .ncols = 1}, {.col = 1, .ncols = 2, .kind = SBk::fill}};
  ub.extras_col = 3;
  Rig u;
  u.load(head);
  RecordBatch ubat{std::span<const ColumnDesc>(cols)};
  BatchReport urep;
  u.ex.store_rows(u.m, ubat, ub, kObx, urep);
  REQUIRE(ubat.rows() == 2);
  CHECK(at(extras_of(ubat, 3, 1), "NTE", 3, 3).size() == 1);
  CHECK(at(extras_of(ubat, 3, 0), "NTE", 3, 3).empty());
  // no extras column, the parent-scope item alone; and a message with no OBX (the one row's parent is the OBR)
  SBk pn;
  pn.items = {{.tag = kObx, .field = 5, .col = 0, .ncols = 1}, {.tag = kNte, .field = 3, .col = 1, .ncols = 1, .kind = SBk::text, .scope = SBk::parent}};
  pn.extras_col = SBk::kNoExtras;
  constexpr ColumnDesc pcols[] = {kF32[0], {"pn", HL7C_T_STRING, HL7C_T_STRING, true}};
  Rig p;
  RecordBatch pb{std::span<const ColumnDesc>(pcols)};
  BatchReport prep;
  for (int k = 0; k < 2; ++k) {   // the second call writes through the runs
    p.load(head);
    p.ex.store_rows(p.m, pb, pn, kObx, prep);
  }
  p.load("MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\rOBR|1|||P0\rNTE|1||d\r");
  p.ex.store_rows(p.m, pb, pn, kObx, prep);
  pb.trim_runs();
  REQUIRE(pb.rows() == 5);
  for (std::size_t row : {0u, 2u}) CHECK_FALSE(valid(pb, 1, row));
  for (std::size_t row : {1u, 3u}) CHECK(str_at(pb, 1, row) == "c");
  CHECK(str_at(pb, 1, 4) == "d");
}

// frugal: verifies ISS-466
TEST_CASE("store_rows(row_tag OBX): an explicit message-scope item of the row tag takes the first OBX's field for every row") {
  const string text = "MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\rOBR|1|||P0\rOBX|1|NM|first||1\rOBX|2|NM|second||2\r";
  for (const bool ex : {false, true}) {
    INFO(ex);
    constexpr ColumnDesc cols[] = {kF32[0], {"m", HL7C_T_STRING, HL7C_T_STRING, true}, kExtras};
    SBk sb;
    sb.items = {{.tag = kObx, .field = 5, .col = 0, .ncols = 1},
                {.tag = kObx, .field = 3, .col = 1, .ncols = 1, .kind = SBk::text, .scope = SBk::message}};
    sb.extras_col = ex ? 2 : SBk::kNoExtras;
    Rig r;
    RecordBatch b{std::span<const ColumnDesc>(cols, ex ? 3 : 2)};
    BatchReport rep;
    for (int k = 0; k < 2; ++k) {   // the second call writes through the runs (kNoExtras)
      r.load(text);
      r.ex.store_rows(r.m, b, sb, kObx, rep);
    }
    b.trim_runs();
    REQUIRE(b.rows() == 4);
    for (std::size_t row = 0; row < 4; ++row) CHECK(str_at(b, 1, row) == "first");
    CHECK(cell<float>(b, 0, 3) == 2.0f);
  }
}

// frugal: verifies ISS-230
TEST_CASE("store_rows scopes: fill items run once per scope instance and their cell is repeated; no callback gives null") {
  const SBk sb = scoped_binding(SBk::message, SBk::parent);
  const std::size_t im = sb.items.size() - 3;
  std::vector<std::size_t> calls;   // item * 1000 + segment (kNoSegment as 999)
  const Oru o = oru({2, 3});
  RecordBatch* bp = nullptr;
  const auto sf = [&](std::size_t item, std::size_t seg) {
    calls.push_back(item * 1000 + (seg == ParsePlanExtractor::kNoSegment ? 999 : seg));
    const std::size_t col = sb.items[item].col;
    bp->append_bytes(col, item == im ? "M" : "S" + std::to_string(seg));
  };
  Rig r;
  r.load(o.text);
  RecordBatch b{std::span<const ColumnDesc>(kScoped)};
  bp = &b;
  BatchReport rep;
  r.ex.store_rows(r.m, b, sb, std::span<const ParsePlanExtractor::RowRef>(o.rows), rep, 0,sf);
  REQUIRE(b.rows() == 5);
  // message fill once, parent fill once per OBR (segments 2 and 5), row fill once per row
  std::size_t nm = 0, np = 0, nr = 0;
  for (const std::size_t c : calls) (c / 1000 == im ? nm : c / 1000 == im + 1 ? np : nr)++;
  CHECK(nm == 1);
  CHECK(np == 2);
  CHECK(nr == 5);
  for (std::size_t row = 0; row < 5; ++row) {
    CHECK(str_at(b, 12, row) == "M");
    CHECK(str_at(b, 13, row) == (row < 2 ? "S2" : "S5"));
    CHECK(str_at(b, 14, row) == "S" + std::to_string(o.rows[row].seg));
  }
  // without a callback every fill column is null
  Rig r2;
  r2.load(o.text);
  RecordBatch b2{std::span<const ColumnDesc>(kScoped)};
  BatchReport rep2;
  r2.ex.store_rows(r2.m, b2, sb, std::span<const ParsePlanExtractor::RowRef>(o.rows), rep2);
  for (std::size_t row = 0; row < 5; ++row)
    for (const std::size_t c : {12u, 13u, 14u}) CHECK_FALSE(valid(b2, c, row));
}

// frugal: verifies ISS-230
TEST_CASE("store_rows row list: an invalid list throws before anything is written; an empty list gives one row") {
  const SBk sb = scoped_binding(SBk::message, SBk::parent);
  Rig r;
  r.load(oru({2, 2}).text);   // segments: MSH PID OBR OBX OBX OBR OBX OBX
  using RR = ParsePlanExtractor::RowRef;
  const std::vector<std::vector<RR>> bad = {
      {{4, 2}, {3, 2}},             // not ascending
      {{3, 3}},                     // parent not before the row
      {{3, 2}, {4, 3}},             // parent is a row
      {{99, 2}},                    // out of range
      {{6, 5}, {7, 2}},             // parents descend
      {{3, 2}, {4, ParsePlanExtractor::kNoSegment}},   // rows without a parent come first
  };
  for (const auto& rows : bad) {
    RecordBatch b{std::span<const ColumnDesc>(kScoped)};
    BatchReport rep;
    CHECK_THROWS_AS(r.ex.store_rows(r.m, b, sb, std::span<const RR>(rows), rep), std::invalid_argument);
    CHECK(b.rows() == 0);
    for (std::size_t c = 0; c < b.column_count(); ++c) CHECK(b.column(c).length == 0);
  }
  RecordBatch b{std::span<const ColumnDesc>(kScoped)};
  BatchReport rep;
  r.ex.store_rows(r.m, b, sb, std::span<const RR>{}, rep);
  REQUIRE(b.rows() == 1);
  CHECK(str_at(b, 3, 0) == "123~456");
  CHECK(valid(b, 8, 0));         // no row tag is known: the default-scope OBX-5 item is message level (first OBX)
  CHECK_FALSE(valid(b, 7, 0));   // a parent item has no parent: null
}

// frugal: verifies ISS-230
TEST_CASE("store_rows: scratch members are reused across messages (an N-row message after a 1-row one gives the same rows as a fresh extractor)") {
  const SBk sb = scoped_binding(SBk::message, SBk::parent);
  Rig shared;
  for (const std::vector<int>& groups : {std::vector<int>{3, 2}, std::vector<int>{1}, std::vector<int>{4}, std::vector<int>{2, 2, 2}}) {
    const Oru o = oru(groups);
    shared.load(o.text);
    RecordBatch a{std::span<const ColumnDesc>(kScoped)};
    BatchReport rep;
    shared.ex.store_rows(shared.m, a, sb, std::span<const ParsePlanExtractor::RowRef>(o.rows), rep);
    const Scoped f = scoped_store(o, sb);
    REQUIRE(a.rows() == f.b.rows());
    for (std::size_t c = 0; c < a.column_count(); ++c) CHECK(a.column(c).data == f.b.column(c).data);
    for (std::size_t c = 0; c < a.column_count(); ++c) CHECK(a.column(c).validity == f.b.column(c).validity);
    CHECK(rep.values.bad == f.rep.values.bad);
  }
}

namespace {
// OBX-5 sibling group: 0 value f32 | 1 samples list<f32> | 2 raw text (when = inexact) | 3 extras
constexpr ColumnDesc kSib[] = {kF32[0], kList[0], {"raw", HL7C_T_STRING, HL7C_T_STRING, true}, kExtras};
constexpr ColumnDesc kSibN[] = {kF32[0], kList[0], kExtras};   // no raw sibling: 2 extras
SBk sib_binding(bool raw = true) {
  SBk sb;
  sb.items = {{.tag = kObx, .field = 5, .col = 0, .ncols = 1}, {.tag = kObx, .field = 5, .col = 1, .ncols = 1}};
  if (raw)
    sb.items.push_back({.tag = kObx, .field = 5, .col = 2, .ncols = 1, .kind = SBk::text, .first_rep = false, .comp = 0, .scope = SBk::row,
                        .when = SBk::inexact});
  sb.extras_col = raw ? 3 : 2;
  return sb;
}
struct Sib {
  explicit Sib(bool raw = true) : b(raw ? std::span<const ColumnDesc>(kSib) : std::span<const ColumnDesc>(kSibN)) {}
  RecordBatch b;
  BatchReport rep;
};
// one row per OBX (OBX-2 type, OBX-5 value)
void sib_store(Sib& s, const std::vector<std::pair<string, string>>& obx, const SBk& sb) {
  Rig r;
  string text = "MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\r";
  int k = 0;
  for (const auto& [ty, v] : obx) text += "OBX|" + std::to_string(++k) + "|" + ty + "|X||" + v + "\r";
  r.load(text);
  r.ex.store_rows(r.m, s.b, sb, kObx, s.rep);
}
}  // namespace

// frugal: verifies ISS-231
TEST_CASE("siblings: the OBX-2 plan picks value (NM) or samples (NA) in one message; the other sibling is null; exact values leave the raw text null") {
  Sib s;
  sib_store(s, {{"NM", "12.5"}, {"NA", "1^2^3"}, {"NM", ""}}, sib_binding());
  REQUIRE(s.b.rows() == 3);
  CHECK(valid(s.b, 0, 0));
  CHECK(cell<float>(s.b, 0, 0) == 12.5f);
  CHECK(list_len(s.b, 1, 0) == 0);
  CHECK_FALSE(valid(s.b, 2, 0));
  CHECK_FALSE(valid(s.b, 0, 1));
  REQUIRE(list_len(s.b, 1, 1) == 3);
  CHECK(list_at(s.b, 1, 1, 2) == 3.0f);
  CHECK_FALSE(valid(s.b, 2, 1));
  CHECK_FALSE(valid(s.b, 0, 2));   // an empty field: every sibling null
  CHECK(list_len(s.b, 1, 2) == 0);
  CHECK_FALSE(valid(s.b, 2, 2));
  for (std::size_t row = 0; row < 3; ++row) CHECK(at(extras_of(s.b, 3, row), "OBX", static_cast<int>(row) + 1, 5).empty());
  // without a raw sibling the same holds for the typed siblings
  Sib n(false);
  sib_store(n, {{"NM", "12.5"}, {"NA", "1^2^3"}}, sib_binding(false));
  CHECK(cell<float>(n.b, 0, 0) == 12.5f);
  CHECK(list_len(n.b, 1, 1) == 3);
  CHECK_FALSE(valid(n.b, 0, 1));
}

// frugal: verifies ISS-231
TEST_CASE("siblings: the raw text sibling holds the field whole when the value is bad, rounded, partly undecoded or has no column") {
  Sib s;
  sib_store(s, {{"NM", "x"}, {"NM", "16777217"}, {"NM", "1^2"}, {"ST", "abc"}, {"NA", "1^x^3"}, {"NM", "\"\""}}, sib_binding());
  REQUIRE(s.b.rows() == 6);
  CHECK_FALSE(valid(s.b, 0, 0));   // bad: null value, raw text
  CHECK(str_at(s.b, 2, 0) == "x");
  CHECK(valid(s.b, 0, 1));         // rounded: the nearest float, raw text
  CHECK(cell<float>(s.b, 0, 1) == 16777216.0f);
  CHECK(str_at(s.b, 2, 1) == "16777217");
  CHECK(cell<float>(s.b, 0, 2) == 1.0f);   // a second token: partly undecoded
  CHECK(str_at(s.b, 2, 2) == "1^2");
  CHECK_FALSE(valid(s.b, 0, 3));   // ST: no sibling fits, the raw text keeps it
  CHECK(list_len(s.b, 1, 3) == 0);
  CHECK(str_at(s.b, 2, 3) == "abc");
  REQUIRE(list_len(s.b, 1, 4) == 3);   // NA with a bad token: its position kept as NaN (ISS-233, 5d)
  CHECK(std::isnan(list_at(s.b, 1, 4, 1)));
  CHECK(str_at(s.b, 2, 4) == "1^x^3");
  CHECK_FALSE(valid(s.b, 2, 5));   // "" (HL7 null): the raw text is null too
  CHECK(s.rep.values.rounded == 1);
  // the raw text keeps what is undecoded: nothing of OBX-5 in extras
  for (std::size_t row = 0; row < 6; ++row) CHECK(at(extras_of(s.b, 3, row), "OBX", static_cast<int>(row) + 1, 5).empty());
  // no raw sibling: the undecoded parts go to extras, an ST field whole (a bound field is kept)
  Sib n(false);
  sib_store(n, {{"NM", "1^2"}, {"ST", "abc"}}, sib_binding(false));
  CHECK(at(extras_of(n.b, 2, 0), "OBX", 1, 5).size() == 1);
  const auto st = at(extras_of(n.b, 2, 1), "OBX", 2, 5);
  REQUIRE(st.size() == 1);
  CHECK(st[0].raw == "abc");
}

// frugal: verifies ISS-231
TEST_CASE("siblings: an integer value converts into the float column; an inexact conversion counts rounded and keeps the value; a single item is unchanged") {
  Sib s;
  sib_store(s, {{"SI", "3"}}, sib_binding());
  REQUIRE(valid(s.b, 0, 0));   // SI -> si_u16, stored into the f32 sibling
  CHECK(cell<float>(s.b, 0, 0) == 3.0f);
  CHECK_FALSE(valid(s.b, 2, 0));   // exact: no raw text
  CHECK(s.rep.values.rounded == 0);
  // a double (INV-7, nm_f64) into a float32 sibling: 0.1 is inexact (rounded, raw text kept), 0.5 is exact
  constexpr ColumnDesc kInv[] = {kF32[0], {"raw", HL7C_T_STRING, HL7C_T_STRING, true}, kExtras};
  const std::uint32_t inv = segment_tag("INV");
  const std::vector<SBk::Item> items = {
      {.tag = inv, .field = 7, .col = 0, .ncols = 1},
      {.tag = inv, .field = 7, .col = 1, .ncols = 1, .kind = SBk::text, .first_rep = false, .comp = 0, .scope = SBk::row, .when = SBk::inexact}};
  for (const auto& [v, exact] : {std::pair<string, bool>{"0.1", false}, {"0.5", true}}) {
    Rig r;
    RecordBatch b{std::span<const ColumnDesc>(kInv)};
    store(r, "MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\rINV|1||||||" + v + "\r", kInv, items, b);
    REQUIRE(valid(b, 0, 0));
    CHECK(cell<float>(b, 0, 0) == std::stof(v));
    CHECK(r.rep.values.rounded == (exact ? 0u : 1u));
    CHECK(valid(b, 1, 0) == !exact);
  }
  // one plan item (no sibling, no raw sibling): Q3 everywhere (ISS-232, owner 2026-11-08), SI converts into the float column too
  Rig r;
  RecordBatch b{std::span<const ColumnDesc>(kF32X)};
  const Stored one = store(r, "MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\rOBX|1|SI|X||3\r", kF32X, {{.tag = kObx, .field = 5, .col = 0, .ncols = 1}}, b);
  REQUIRE(valid(b, 0, 0));
  CHECK(cell<float>(b, 0, 0) == 3.0f);
  CHECK(at(one.ex, "OBX", 1, 5).empty());
}

// ---- step 5d (ISS-232): R25 rules in the shared store path ----

namespace {
string obx_msg(const string& obx) { return "MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\r" + obx + "\r"; }
}  // namespace

// frugal: verifies ISS-211
TEST_CASE("5d: \"\" is the HL7 null at every level (field, repetition, component), typed and counted empty, nothing to extras") {
  struct Case { const char* obx5; bool have; float v; std::size_t empty; };
  for (const Case& c : {Case{"\"\"", false, 0, 1}, Case{"\"\"~73", true, 73, 1}, Case{"74~\"\"", true, 74, 1}, Case{"75^\"\"", true, 75, 1}}) {
    INFO(c.obx5);
    for (const bool extras : {true, false}) {
      Rig r;
      RecordBatch b{std::span<const ColumnDesc>(kF32X)};
      if (extras) {
        const Stored s = store(r, obx_msg(string("OBX|1|NM|X||") + c.obx5), kF32X, {{.tag = kObx, .field = 5, .col = 0, .ncols = 1}}, b);
        CHECK(at(s.ex, "OBX", 1, 5).empty());
      } else {
        r.load(obx_msg(string("OBX|1|NM|X||") + c.obx5));
        RecordBatch v{std::span<const ColumnDesc>(kF32)};
        r.put(kObx, 5, v, 1);
        b = std::move(v);
      }
      REQUIRE(valid(b, 0, 0) == c.have);
      if (c.have) CHECK(cell<float>(b, 0, 0) == c.v);
      CHECK(r.rep.values.bad == 0);
      CHECK(r.rep.values.empty == c.empty);
    }
  }
  // a dt and a code target too; a field no column takes stays text (extras), as a field with no plan does
  Rig r;
  RecordBatch d{std::span<const ColumnDesc>(kDt)};
  r.load(obx_msg("OBX|1|DTM|X||\"\""));
  CHECK(r.put(kObx, 5, d, 3) == 0);
  CHECK_FALSE(valid(d, 0, 0));
  CHECK(r.rep.values.bad == 0);
  Rig q;
  RecordBatch b{std::span<const ColumnDesc>(kF32X)};
  const Stored s = store(q, obx_msg("OBX|1|NA|X||\"\""), kF32X, {{.tag = kObx, .field = 5, .col = 0, .ncols = 1}}, b);   // NA: no list column here
  REQUIRE(at(s.ex, "OBX", 1, 5).size() == 1);
  CHECK(at(s.ex, "OBX", 1, 5)[0].raw == "\"\"");
}

// frugal: verifies ISS-233
TEST_CASE("5d: a float list keeps every position; a bad, empty or \"\" token is NaN, counted; the bad token's text goes to extras") {
  constexpr ColumnDesc kListX[] = {kList[0], kExtras};
  struct Case { const char* obx5; std::vector<float> want; std::size_t bad, empty; std::vector<string> ex; };
  const float nan = std::numeric_limits<float>::quiet_NaN();
  for (const Case& c : {Case{"1^2^x^-4^5", {1, 2, nan, -4, 5}, 1, 0, {"x"}}, Case{"1^^3", {1, nan, 3}, 0, 1, {}},
                        Case{"1^\"\"^3^", {1, nan, 3, nan}, 0, 2, {}}, Case{"1~2^3", {1, 2, 3}, 0, 0, {}}, Case{"\"\"", {}, 0, 1, {}}}) {
    INFO(c.obx5);
    Rig r;
    RecordBatch b{std::span<const ColumnDesc>(kListX)};
    const Stored s = store(r, obx_msg(string("OBX|1|NA|X||") + c.obx5), kListX, {{.tag = kObx, .field = 5, .col = 0, .ncols = 1}}, b);
    REQUIRE(list_len(b, 0, 0) == c.want.size());
    for (std::size_t i = 0; i < c.want.size(); ++i) {
      INFO(i);
      if (std::isnan(c.want[i])) CHECK(std::isnan(list_at(b, 0, 0, i)));
      else CHECK(list_at(b, 0, 0, i) == c.want[i]);
    }
    CHECK(r.rep.values.bad == c.bad);
    CHECK(r.rep.values.empty == c.empty);
    const auto ex = at(s.ex, "OBX", 1, 5);
    REQUIRE(ex.size() == c.ex.size());
    for (std::size_t i = 0; i < ex.size(); ++i) CHECK(ex[i].raw == c.ex[i]);
    // without extras (put alone, the raw-text sibling form): the same list
    Rig q;
    q.load(obx_msg(string("OBX|1|NA|X||") + c.obx5));
    RecordBatch l{std::span<const ColumnDesc>(kList)};
    q.put(kObx, 5, l, 1);
    REQUIRE(list_len(l, 0, 0) == c.want.size());
    if (c.want.size() == 5) CHECK(std::isnan(list_at(l, 0, 0, 2)));
  }
}

// frugal: verifies ISS-236
// Long float lists: the one-pass decode with its gaps placed afterwards equals a token-by-token reference (each position decoded on its
// own, NaN for empty / `""` / bad, the bad token's text to extras at its repetition / component) in every value bit, every counter and
// every extras entry; gaps at the start, the end, the middle, adjacent, everywhere and nowhere, behind runs the lock and window kernels take.
TEST_CASE("5d: long float lists with gaps equal the per-token reference (values, counters, extras)") {
  constexpr ColumnDesc kListX[] = {kList[0], kExtras};
  const Separators sp;
  const auto bits = [](float f) {
    std::uint32_t u;
    std::memcpy(&u, &f, 4);
    return u;
  };
  struct Want {
    std::vector<float> v;
    NumberCounts c;
    std::vector<std::tuple<int, int, string>> ex;   // rep, comp, raw
  };
  const auto reference = [&](const string& t) {
    Want w;
    int reps = 0, comps = 0;
    std::size_t i = 0;
    for (;;) {
      std::size_t e = i;
      while (e < t.size() && t[e] != '~' && t[e] != '^') ++e;
      const string tok = t.substr(i, e - i);
      float v = std::numeric_limits<float>::quiet_NaN();
      if (tok.empty() || tok == "\"\"") {
        ++w.c.empty;
      } else {
        float one[1];
        NumberCounts c;
        if (decode_floats(tok, sp, one, 1, c) == 1) v = one[0];
        else if (tok.size() == t.size()) w.ex.emplace_back(-1, -1, tok);
        else w.ex.emplace_back(reps, comps, tok);
        w.c.add(c);
      }
      w.v.push_back(v);
      if (e >= t.size()) break;
      if (t[e] == '~') ++reps, comps = 0;
      else ++comps;
      i = e + 1;
    }
    return w;
  };
  // the lists: n tokens, token i from `tok(i)`, separators mostly '~' with '^' now and then
  std::vector<std::pair<string, string>> cases;
  const auto list = [&](const char* name, std::size_t n, auto tok) {
    string s;
    for (std::size_t i = 0; i < n; ++i) {
      if (i) s += (i % 37 == 0) ? '^' : '~';
      s += tok(i);
    }
    cases.emplace_back(name, s);
  };
  const auto good = [](std::size_t i) { return (i / 1000) % 2 ? std::to_string(static_cast<int>(i % 2000) - 1000) : std::to_string(i % 100) + "." + std::to_string(i % 10); };
  constexpr std::size_t kN = 10000;
  list("none bad", kN, good);
  list("bad first", kN, [&](std::size_t i) { return i == 0 ? string("x") : good(i); });
  list("bad last", kN, [&](std::size_t i) { return i == kN - 1 ? string("1e5") : good(i); });
  list("bad middle", kN, [&](std::size_t i) { return i == kN / 2 ? string("1.2.3") : good(i); });
  list("adjacent bad, empty and \"\"", kN, [&](std::size_t i) {
    const std::size_t r = i % 1500;
    return r == 700 ? string("abc") : r == 701 ? string() : r == 702 ? string("\"\"") : r == 703 ? string("-") : r == 704 ? string("--5") : good(i);
  });
  list("all bad", kN, [](std::size_t i) { return i % 3 ? string("x") + std::to_string(i) : string("NaN"); });
  list("all empty", kN, [](std::size_t) { return string(); });
  list("all \"\"", kN, [](std::size_t) { return string("\"\""); });
  list("empty ends", kN, [&](std::size_t i) { return i == 0 || i == kN - 1 || i == 17 ? string() : good(i); });
  list("\"\" ends", kN, [&](std::size_t i) { return i == 0 || i == kN - 1 ? string("\"\"") : good(i); });
  list("wide and rounded", kN, [&](std::size_t i) {
    return i % 501 == 0 ? string("99999999999999999999999999999999999999999") : i % 333 == 0 ? string("16777217") : i % 777 == 0 ? string("x") : good(i);
  });
  std::uint64_t seed = 0x236;
  list("random mix", kN, [&](std::size_t i) {
    seed = seed * 6364136223846793005ull + 1442695040888963407ull;
    switch ((seed >> 33) % 23) {
      case 0: return string();
      case 1: return string("\"\"");
      case 2: return string("x");
      case 3: return string("2e3");
      default: return good(i);
    }
  });
  for (const char* t : {"x", "\"\"~", "~", "^^", "1~x", "x^1", "~1", "1~", "1^\"\"^x^", "12345678901234567890~a~b~c"}) cases.emplace_back(t, t);
  for (const auto& [name, text] : cases) {
    INFO(name);
    const Want w = reference(text);
    for (const bool with_extras : {true, false}) {
      INFO(with_extras);
      Rig r;
      RecordBatch b{with_extras ? std::span<const ColumnDesc>(kListX) : std::span<const ColumnDesc>(kList)};
      std::vector<Ex> ex;
      if (with_extras) {
        ex = at(store(r, obx_msg("OBX|1|NA|X||" + text), kListX, {{.tag = kObx, .field = 5, .col = 0, .ncols = 1}}, b).ex, "OBX", 1, 5);
      } else {
        r.load(obx_msg("OBX|1|NA|X||" + text));
        r.put(kObx, 5, b, 1);
      }
      REQUIRE(list_len(b, 0, 0) == w.v.size());
      std::size_t diff = 0;
      for (std::size_t i = 0; i < w.v.size(); ++i) diff += bits(list_at(b, 0, 0, i)) != bits(w.v[i]);
      CHECK(diff == 0);
      CHECK(r.rep.values == w.c);
      if (!with_extras) continue;
      REQUIRE(ex.size() == w.ex.size());
      for (std::size_t i = 0; i < ex.size(); ++i) {
        INFO(i);
        CHECK(ex[i].rep == std::get<0>(w.ex[i]));
        CHECK(ex[i].comp == std::get<1>(w.ex[i]));
        CHECK(ex[i].sub == -1);
        CHECK(ex[i].raw == std::get<2>(w.ex[i]));
      }
    }
  }
}

// frugal: verifies ISS-215
// frugal: verifies ISS-232
// frugal: verifies ISS-232
TEST_CASE("5d: SN through the sn_cmp plan: comparator, num1, separator/suffix code, num2 typed; codes round-trip through the tables") {
  struct Case { const char* obx5; CmpOp op; bool h1; float n1; SnSep sep; bool h2; float n2; };
  for (const Case& c : {Case{">=^2^-^3", CmpOp::ge, true, 2, SnSep::dash, true, 3}, Case{"^1^/^128", CmpOp::none, true, 1, SnSep::slash, true, 128},
                        Case{"^100^+", CmpOp::none, true, 100, SnSep::plus, false, 0}, Case{"<>^0^:^1", CmpOp::ne, true, 0, SnSep::colon, true, 1},
                        Case{"^1^.^5", CmpOp::none, true, 1, SnSep::dot, true, 5}, Case{"<=^4", CmpOp::le, true, 4, SnSep::none, false, 0},
                        Case{"<^5", CmpOp::lt, true, 5, SnSep::none, false, 0}, Case{"=^-2.5", CmpOp::eq, true, -2.5f, SnSep::none, false, 0},
                        Case{">^7^^8", CmpOp::gt, true, 7, SnSep::none, true, 8}}) {   // empty SN.3: null
    INFO(c.obx5);
    Rig r;
    RecordBatch b{std::span<const ColumnDesc>(kCmpX)};
    const Stored s = store(r, obx_msg(string("OBX|1|SN|X||") + c.obx5), kCmpX, {{.tag = kObx, .field = 5, .col = 0, .ncols = 4}}, b);
    REQUIRE(valid(b, 0, 0));
    CHECK(cell<std::uint8_t>(b, 0, 0) == static_cast<std::uint8_t>(c.op));
    CHECK(valid(b, 1, 0) == c.h1);
    if (c.h1) CHECK(cell<float>(b, 1, 0) == c.n1);
    CHECK(valid(b, 2, 0) == (c.sep != SnSep::none));
    if (c.sep != SnSep::none) CHECK(cell<std::uint8_t>(b, 2, 0) == static_cast<std::uint8_t>(c.sep));
    CHECK(valid(b, 3, 0) == c.h2);
    if (c.h2) CHECK(cell<float>(b, 3, 0) == c.n2);
    CHECK(at(s.ex, "OBX", 1, 5).empty());   // every part typed
    CHECK(r.rep.values.bad == 0);
    // code -> text through the generated tables (the C ABI names the same: HL7C_ENUM_SN_COMPARATOR / _SEPARATOR) gives the SN back
    std::vector<std::string> comp(4);
    for (std::size_t i = 0, j = 0; c.obx5[i]; ++i) (c.obx5[i] == '^') ? void(++j) : void(comp[j] += c.obx5[i]);
    CHECK(kCmpOpText[cell<std::uint8_t>(b, 0, 0)] == comp[0]);
    CHECK((valid(b, 2, 0) ? kSnSepText[cell<std::uint8_t>(b, 2, 0)] : "") == comp[2]);
  }
  // each code decodes from its own text (table round trip, every entry)
  for (std::size_t i = 1; i < kCmpOpCount; ++i) CHECK(cmp_op(kCmpOpText[i]) == static_cast<int>(i));
  for (std::size_t i = 1; i < kSnSepCount; ++i) CHECK(sn_sep(kSnSepText[i]) == static_cast<int>(i));
  // a bad comparator or number is counted bad and kept as text; "" is null
  Rig r;
  RecordBatch b{std::span<const ColumnDesc>(kCmpX)};
  const Stored s = store(r, obx_msg("OBX|1|SN|X||=<^x"), kCmpX, {{.tag = kObx, .field = 5, .col = 0, .ncols = 4}}, b);
  CHECK(r.rep.values.bad == 2);
  CHECK(at(s.ex, "OBX", 1, 5).size() == 2);
  Rig q;
  RecordBatch n{std::span<const ColumnDesc>(kCmpX)};
  store(q, obx_msg("OBX|1|SN|X||\"\""), kCmpX, {{.tag = kObx, .field = 5, .col = 0, .ncols = 4}}, n);
  for (std::size_t c = 0; c < 4; ++c) CHECK_FALSE(valid(n, c, 0));
  CHECK(q.rep.values.empty == 1);
  // a bad SN.3: null, counted bad, its text kept in extras at SN.3; the rest typed
  for (const char* bad : {"x", "--", "="}) {
    INFO(bad);
    Rig w;
    RecordBatch t{std::span<const ColumnDesc>(kCmpX)};
    const Stored sw = store(w, obx_msg(string("OBX|1|SN|X||^1^") + bad + "^2"), kCmpX, {{.tag = kObx, .field = 5, .col = 0, .ncols = 4}}, t);
    CHECK(cell<float>(t, 1, 0) == 1.0f);
    CHECK_FALSE(valid(t, 2, 0));
    CHECK(cell<float>(t, 3, 0) == 2.0f);
    CHECK(w.rep.values.bad == 1);
    const auto ex = at(sw.ex, "OBX", 1, 5);
    REQUIRE(ex.size() == 1);
    CHECK((ex[0].rep == 0 && ex[0].comp == 2 && ex[0].raw == bad));
  }
  // SN.3 alone (a uint8 column, no cmp group): the sn_sep target's own column
  constexpr ColumnDesc kSep[] = {{"n1", HL7C_T_FLOAT32, HL7C_T_FLOAT32, true}, {"sep", HL7C_T_UINT8, HL7C_T_UINT8, true}};
  Rig a;
  a.load(msg("2.6", "OBX|1|SN|X||^3^+"));
  RecordBatch o{std::span<const ColumnDesc>(kSep)};
  CHECK(a.put(kObx, 5, o, 2) == 2);
  CHECK(cell<float>(o, 0, 0) == 3.0f);
  CHECK(cell<std::uint8_t>(o, 1, 0) == static_cast<std::uint8_t>(SnSep::plus));
}

namespace {
constexpr ColumnDesc kU32 = {"n", HL7C_T_UINT32, HL7C_T_UINT32, true};
constexpr ColumnDesc kU16X[] = {kU16, kExtras};
constexpr ColumnDesc kU32X[] = {kU32, kExtras};
// a 2.6 message whose PID-25 (birth order, NM 2: nm_u16) and SPM-13 (grouped specimen count, NM 6: nm_u32) hold the given text
string int_nm_msg(const string& pid25, const string& spm13) {
  return "MSH|^~\\&|A|B|C|D|20240102030405||OUL^R22|1|P|2.6\rPID" + string(25, '|') + pid25 + "\rSPM" + string(13, '|') + spm13 + "\r";
}
}  // namespace

// frugal: verifies ISS-212
TEST_CASE("store: integer NM overrides are unsigned: PID-25 -> uint16 (nm_u16), SPM-13 -> uint32 (nm_u32); negative or too large is bad, raw kept") {
  constexpr std::uint32_t kSpm = segment_tag("SPM");
  {
    Rig r;
    r.load(int_nm_msg("3", "1"));
    for (const auto& [tag, field, eng] : {std::tuple{kPid, 25u, EngineId::u16}, std::tuple{kSpm, 13u, EngineId::u32}}) {
      for (std::size_t i = 0; i < r.m.segment_count(); ++i) {
        if (!r.m.is_segment(i, tag)) continue;
        const ParsePlanRef p = r.ex.plan(r.m, i, field);
        REQUIRE(p.n == 1);
        CHECK(p.e[0].engine == static_cast<std::uint8_t>(eng));
        CHECK(p.e[0].target == (eng == EngineId::u16 ? t_u16 : t_u32));
      }
    }
  }
  struct Case {
    string pid25, spm13;
    bool ok16, ok32;
    std::uint64_t v16, v32;
  };
  for (const Case& c : {Case{"0", "0", true, true, 0, 0}, Case{"65535", "4294967295", true, true, 65535, 4294967295ull},
                        Case{"+07", "000123456", true, true, 7, 123456}, Case{"-1", "-1", false, false, 0, 0},
                        Case{"65536", "4294967296", false, false, 0, 0}, Case{"1.5", "2.0", false, false, 0, 0}}) {
    INFO(c.pid25 << " / " << c.spm13);
    const string text = int_nm_msg(c.pid25, c.spm13);
    Rig r16, r32;
    RecordBatch b16{std::span<const ColumnDesc>(kU16X)}, b32{std::span<const ColumnDesc>(kU32X)};
    const Stored s16 = store(r16, text, kU16X, {{.tag = kPid, .field = 25, .col = 0, .ncols = 1}}, b16);
    const Stored s32 = store(r32, text, kU32X, {{.tag = kSpm, .field = 13, .col = 0, .ncols = 1}}, b32);
    CHECK(valid(b16, 0, 0) == c.ok16);
    CHECK(valid(b32, 0, 0) == c.ok32);
    if (c.ok16) CHECK(cell<std::uint16_t>(b16, 0, 0) == c.v16);
    if (c.ok32) CHECK(cell<std::uint32_t>(b32, 0, 0) == c.v32);
    CHECK(r16.rep.values.bad == (c.ok16 ? 0u : 1u));
    CHECK(r32.rep.values.bad == (c.ok32 ? 0u : 1u));
    const auto x16 = at(s16.ex, "PID", 1, 25);
    const auto x32 = at(s32.ex, "SPM", 1, 13);
    CHECK(x16.size() == (c.ok16 ? 0u : 1u));   // a bad value: null, its text in extras
    CHECK(x32.size() == (c.ok32 ? 0u : 1u));
    if (!c.ok16 && !x16.empty()) CHECK(x16[0].raw == c.pid25);
    if (!c.ok32 && !x32.empty()) CHECK(x32[0].raw == c.spm13);
  }
  // Q3: a uint32 value bound to a float32 column converts; 2^24 + 1 is inexact and counted rounded
  Rig r;
  RecordBatch b{std::span<const ColumnDesc>(kF32X)};
  store(r, int_nm_msg("", "16777217"), kF32X, {{.tag = kSpm, .field = 13, .col = 0, .ncols = 1}}, b);
  CHECK(cell<float>(b, 0, 0) == 16777216.0f);
  CHECK(r.rep.values.rounded == 1);
}

namespace {
constexpr std::uint32_t kMsh = segment_tag("MSH");
constexpr ColumnDesc kTimes[] = {{"msh7", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true}, {"msh7_zone", HL7C_T_INT16, HL7C_T_INT16, true},
                                 {"obr7", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true}, {"obr8", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true},
                                 {"obx14", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true}};
// Session's time items (ISS-234): component 1 of the first repetition, an empty OBR-8 is OBR-7; MSH-7 whole into [timestamp, zone]
SBk time_binding(bool msh7_item = true, std::size_t base = 0) {
  SBk sb;
  SBk::Item msh7{.tag = kMsh, .field = 7, .col = 0, .ncols = 2}, obr7{.tag = kObr, .field = 7, .col = 2 - base, .ncols = 1},
      obr8{.tag = kObr, .field = 8, .col = 3 - base, .ncols = 1}, obx14{.tag = kObx, .field = 14, .col = 4 - base, .ncols = 1};
  msh7.scope = SBk::message;
  obr7.scope = obr8.scope = SBk::parent;
  for (SBk::Item* it : {&obr7, &obr8, &obx14}) it->first_rep = true, it->comp = 1;
  if (msh7_item) {
    obr8.empty_from = 2;   // item 1 (OBR-7)
    sb.items = {msh7, obr7, obr8, obx14};
  } else {
    obr8.empty_from = 1;   // item 0 (OBR-7)
    sb.items = {obr7, obr8, obx14};
  }
  sb.extras_col = SBk::kNoExtras;
  sb.store_unbound = false;
  return sb;
}
std::int64_t ns_of(const TimeParser& tp, const char* t) { return tp.parse(t).utc_ns; }
// frugal: verifies ISS-267  a store call of a message of sender (app, FAC) with MSH-7 `msh7` only: it advances the extractor's own
// fold stream (the sender's previous message)
void prior_message(ParsePlanExtractor& e, const char* msh7, const char* app = "APP") {
  const string t = string("MSH|^~\\&|") + app + "|FAC|A|B|" + msh7 + "||ORU^R01|0|P|2.6";
  Message m0;
  REQUIRE(parse(t, m0).ok());
  SBk sb0;
  sb0.items = {{.tag = kMsh, .field = 7, .col = 0, .ncols = 2}};
  sb0.extras_col = SBk::kNoExtras;
  sb0.store_unbound = false;
  constexpr ColumnDesc c0[] = {kTimes[0], kTimes[1]};
  RecordBatch b0{std::span<const ColumnDesc>(c0)};
  BatchReport r0;
  e.store_message(m0, b0, sb0, r0);
}
}  // namespace

// frugal: verifies ISS-234
// frugal: verifies REQ-055
TEST_CASE("dt path for Session: timestamp-only and timestamp+zone groups, first_rep/comp items, empty_from, time counters apart") {
  const string text = "MSH|^~\\&|APP|FAC|A|B|20240102030405-0500||ORU^R01|1|P|2.6\r"
                      "OBR|1|||P^X|||20240103000000|^x\rOBX|1|NM|X||1|u||||||||20240104000000~bad\r"
                      "OBR|2|||P^X|||20240105000000|\"\"\rOBX|1|NM|X||2|u||||||||20241301\r"
                      "OBR|3|||P^X|||20240106000000|20240107000000\rOBX|1|NM|X||3|u||||||||\"\"";
  const std::vector<ParsePlanExtractor::RowRef> rows = {{2, 1}, {4, 3}, {6, 5}};
  for (const bool apart : {true, false}) {
    INFO(apart);
    Rig r;
    r.load(text);
    r.ex.set_time_apart(apart);
    RecordBatch b{std::span<const ColumnDesc>(kTimes)};
    r.ex.store_rows(r.m, b, time_binding(), std::span<const ParsePlanExtractor::RowRef>(rows), r.rep);
    REQUIRE(b.rows() == 3);
    const auto t = [&](const char* s) { return ns_of(r.tp, s); };
    for (std::size_t row = 0; row < 3; ++row) {   // MSH-7: instant and zone (no precision column), repeated
      CHECK(cell<std::int64_t>(b, 0, row) == t("20240102030405-0500"));
      CHECK(cell<std::int16_t>(b, 1, row) == -300);
    }
    CHECK(cell<std::int64_t>(b, 2, 0) == t("20240103000000"));
    CHECK(cell<std::int64_t>(b, 3, 0) == t("20240103000000"));   // OBR-8 "^x": empty component 1 -> OBR-7
    CHECK(cell<std::int64_t>(b, 4, 0) == t("20240104000000"));   // the first repetition only
    CHECK(cell<std::int64_t>(b, 3, 1) == t("20240105000000"));   // OBR-8 `""` -> OBR-7
    CHECK_FALSE(valid(b, 4, 1));                                  // a bad date: null, counted
    CHECK(cell<std::int64_t>(b, 3, 2) == t("20240107000000"));
    CHECK_FALSE(valid(b, 4, 2));                                  // `""`: null, not counted
    std::uint64_t errs = 0;
    for (int i = 1; i < 10; ++i) errs += r.rep.time[i];
    CHECK(errs == 1);
    CHECK(r.rep.time[static_cast<int>(TimeErr::bad_date)] == 1);
    CHECK(r.rep.values.bad == (apart ? 0u : 1u));
    CHECK(r.rep.values.parsed == (apart ? 0u : 6u));   // MSH-7, 3 x OBR-7, OBR-8 of OBR 3, OBX-14 of row 0
  }
  // the bindings these rules need are checked
  {
    Rig r;
    r.load(text);
    RecordBatch b{std::span<const ColumnDesc>(kTimes)};
    SBk sb = time_binding();
    sb.items[2].empty_from = 4;   // a later item
    CHECK_THROWS_AS(r.ex.store_rows(r.m, b, sb, std::span<const ParsePlanExtractor::RowRef>(rows), r.rep), std::invalid_argument);
  }
  {
    Rig r;
    r.load(text);
    RecordBatch b{std::span<const ColumnDesc>(kTimes)};
    SBk sb = time_binding();
    sb.extras_col = 0;   // a narrowed plan item needs a binding without extras
    CHECK_THROWS_AS(r.ex.store_rows(r.m, b, sb, std::span<const ParsePlanExtractor::RowRef>(rows), r.rep), std::invalid_argument);
  }
  RecordBatch c{std::span<const ColumnDesc>(kTimes)};
  c.append_int(0, 5);
  CHECK_THROWS(c.append_copy_last(1, 0, 1));   // another type
}

// frugal: verifies ISS-234
// frugal: verifies REQ-020
// frugal: verifies ISS-199
// frugal: verifies ISS-267
TEST_CASE("dt fold stream: extractors and decode_time share one stream begun by its owner; cells resolve by the MSH-7 anchor") {
  const LoadResult lr = load_site(R"({"profile_format":1,"name":"t","tz":{"zone":"America/New_York"}})");
  REQUIRE(lr.ok());
  TimeParser tp{lr.site->tz};
  TimeResolver shared{tp, PlanRoutingTable::builtin().time_roles()};
  ParsePlanExtractor a{EngineContext(tp)}, x{EngineContext(tp)};
  for (ParsePlanExtractor* e : {&a, &x}) e->set_time_stream(&shared), e->set_time_apart(true);
  // 2020-11-01 01:00-02:00 local happens twice. The sender's previous MSH-7 is 01:59, so this MSH-7 01:02 is 01:02 EST (the
  // fold step) and (A - 55 min, A + 5 min] = (01:07 EDT, 01:07 EST]: OBR 2's 01:05 is the second occurrence, the others the first
  const string text = "MSH|^~\\&|APP|FAC|A|B|202011010102||ORU^R01|1|P|2.6\r"
                      "OBR|1|||P^X|||202011010150\rOBX|1|NM|X||1|u||||||||202011010155\r"
                      "OBR|2|||P^X|||202011010105\rOBX|1|NM|X||2|u||||||||202011010156";
  Message m;
  REQUIRE(parse(text, m).ok());
  shared.begin_message("202011010159", "APP", "FAC");
  REQUIRE(shared.begin_message(m) == TimeResolver::Anchor::fold_step);   // the owner begins the message, not the extractors
  a.begin(m);
  BatchReport ra, rx;
  const std::optional<TimeValue> msh7 = a.decode_time(m, 0, 7, m.field(0, 7), ra);
  REQUIRE(msh7);
  CHECK(msh7->utc_ns == tp.parse("202011010102-0500").utc_ns);
  CHECK(ra.time[static_cast<int>(TimeCounter::fold_second)] == 1);
  CHECK(!a.decode_time(m, 0, 7, "\"\"", ra));   // `""`: no value, not counted
  CHECK(!a.decode_time(m, 0, 10, "1", ra));     // MSH-10 (ST): no dt entry
  constexpr ColumnDesc cols[] = {kTimes[2], kTimes[3], kTimes[4]};
  RecordBatch b{std::span<const ColumnDesc>(cols)};
  const std::vector<ParsePlanExtractor::RowRef> rows = {{2, 1}, {4, 3}};
  x.store_rows(m, b, time_binding(false, 2), std::span<const ParsePlanExtractor::RowRef>(rows), rx);
  REQUIRE(b.rows() == 2);
  const auto first = [&](const char* s) { return tp.parse(s).utc_ns; };
  const auto second = [&](const char* s) { const TimeValue v = tp.parse(s); return v.utc_ns + std::int64_t{v.fold_seconds} * 1000000000; };
  CHECK(cell<std::int64_t>(b, 0, 0) == first("202011010150"));
  CHECK(cell<std::int64_t>(b, 2, 0) == first("202011010155"));
  CHECK(cell<std::int64_t>(b, 0, 1) == second("202011010105"));
  CHECK(cell<std::int64_t>(b, 2, 1) == first("202011010156"));   // after OBR 2: still by the anchor, not by visit order
  CHECK(rx.time[static_cast<int>(TimeCounter::fold_second)] == 1);
  CHECK(rx.values.parsed == 0);
  // gap_shifted and a TimeErr name through decode_time
  CHECK(a.decode_time(m, 0, 7, "202003080230", ra));
  CHECK(ra.time[static_cast<int>(TimeCounter::gap_shifted)] == 1);
  CHECK(!a.decode_time(m, 0, 7, "2020130101", ra));
  CHECK(ra.time[static_cast<int>(TimeErr::bad_date)] == 1);
}

// frugal: verifies ISS-234
// frugal: verifies REQ-020
// frugal: verifies ISS-199
// frugal: verifies ISS-267
// A repeated dt text (OBX-14 of the rows of one OBR, an OBR-7 equal to MSH-7) is resolved and counted per value: every repeat counts
// fold_second / gap_shifted / its error, also the one whose parse is MSH-7's (parsed once per message, ISS-267).
TEST_CASE("dt repeated token: resolved and counted per value (fold by the anchor, gap, bad token)") {
  const LoadResult lr = load_site(R"({"profile_format":1,"name":"t","tz":{"zone":"America/New_York"}})");
  REQUIRE(lr.ok());
  TimeParser tp{lr.site->tz};
  ParsePlanExtractor x{EngineContext(tp)};
  x.set_time_apart(true);
  prior_message(x, "202011010159");   // so this MSH-7 01:02 is 01:02 EST: (A - 55, A + 5] = (01:07 EDT, 01:07 EST]
  const string text = "MSH|^~\\&|APP|FAC|A|B|202011010102||ORU^R01|1|P|2.6\r"
                      "OBR|1|||P^X|||202011010140\rOBX|1|NM|X||1|u||||||||202011010155\rOBX|2|NM|X||1|u||||||||202011010155\r"
                      "OBR|2|||P^X|||202011010102\rOBX|1|NM|X||2|u||||||||202011010105\rOBX|2|NM|X||2|u||||||||202011010105\r"
                      "OBR|3|||P^X|||202003080230\rOBX|1|NM|X||3|u||||||||202003080230\rOBX|2|NM|X||3|u||||||||202003080230\r"
                      "OBX|3|NM|X||3|u||||||||bad\rOBX|4|NM|X||3|u||||||||bad";
  Message m;
  REQUIRE(parse(text, m).ok());
  constexpr ColumnDesc cols[] = {kTimes[2], kTimes[3], kTimes[4]};
  RecordBatch b{std::span<const ColumnDesc>(cols)};
  const std::vector<ParsePlanExtractor::RowRef> rows = {{2, 1}, {3, 1}, {5, 4}, {6, 4}, {8, 7}, {9, 7}, {10, 7}, {11, 7}};
  BatchReport rx;
  x.store_rows(m, b, time_binding(false, 2), std::span<const ParsePlanExtractor::RowRef>(rows), rx);
  REQUIRE(b.rows() == 8);
  const auto first = [&](const char* s) { return tp.parse(s).utc_ns; };
  const auto second = [&](const char* s) { const TimeValue v = tp.parse(s); return v.utc_ns + std::int64_t{v.fold_seconds} * 1000000000; };
  CHECK(cell<std::int64_t>(b, 2, 0) == first("202011010155"));
  CHECK(cell<std::int64_t>(b, 2, 1) == first("202011010155"));
  CHECK(cell<std::int64_t>(b, 0, 2) == second("202011010102"));   // MSH-7's text (its parse reused): MSH-7's occurrence
  CHECK(cell<std::int64_t>(b, 2, 2) == second("202011010105"));
  CHECK(cell<std::int64_t>(b, 2, 3) == second("202011010105"));
  CHECK(cell<std::int64_t>(b, 2, 4) == first("202003080230"));    // in the spring gap: moved, counted per value
  CHECK(cell<std::int64_t>(b, 2, 5) == first("202003080230"));
  CHECK_FALSE(valid(b, 2, 6));
  CHECK_FALSE(valid(b, 2, 7));
  CHECK(rx.time[static_cast<int>(TimeCounter::fold_second)] == 3);   // OBR 2's OBR-7 and both of its rows
  CHECK(rx.time[static_cast<int>(TimeCounter::gap_shifted)] == 3);   // OBR 3's OBR-7 and both of its rows
  std::uint64_t errs = 0;
  for (int i = 1; i < 10; ++i) errs += rx.time[i];
  CHECK(errs == 2);   // each `bad`
}

// frugal: verifies ISS-234
// frugal: verifies REQ-020
// frugal: verifies REQ-066
// frugal: verifies ISS-267
// With an extras column the fold times resolve by the anchor as well, and every non-row extra still
// lands in row 0, before row 0's own extras, also from a non-row segment after the rows (NTE): rows stored before it are buffered.
TEST_CASE("dt fold stream with extras: store_rows resolves by the anchor; non-row extras stay in row 0, before its own") {
  const LoadResult lr = load_site(R"({"profile_format":1,"name":"t","tz":{"zone":"America/New_York"}})");
  REQUIRE(lr.ok());
  TimeParser tp{lr.site->tz};
  TimeResolver shared{tp, PlanRoutingTable::builtin().time_roles()};
  ParsePlanExtractor y{EngineContext(tp)};
  y.set_time_stream(&shared);
  const string text = "MSH|^~\\&|APP|FAC|A|B|202011010102||ORU^R01|1|P|2.6\r"
                      "OBR|1|||P^X|||202011010150\rOBX|1|NM|X||1|u||||||||202011010155\r"
                      "OBR|2|||P^X|||202011010105\rOBX|1|NM|X||2|u||||||||202011010156\rNTE|1||note";
  Message m;
  REQUIRE(parse(text, m).ok());
  constexpr ColumnDesc cols[] = {kTimes[2], kTimes[4], kExtras};
  for (const bool unbound : {true, false}) {
    INFO(unbound);
    RecordBatch b{std::span<const ColumnDesc>(cols)};
    SBk sb;
    sb.items = {{.tag = kObr, .field = 7, .col = 0, .ncols = 1, .scope = SBk::parent}, {.tag = kObx, .field = 14, .col = 1, .ncols = 1}};
    sb.extras_col = 2;
    sb.store_unbound = unbound;
    const std::vector<ParsePlanExtractor::RowRef> rows = {{2, 1}, {4, 3}};
    shared = TimeResolver{tp, PlanRoutingTable::builtin().time_roles()};
    shared.begin_message("202011010159", "APP", "FAC");   // ISS-267: the owner begins; MSH-7 01:02 is then 01:02 EST
    shared.begin_message(m);
    BatchReport rx;
    y.store_rows(m, b, sb, std::span<const ParsePlanExtractor::RowRef>(rows), rx);
    REQUIRE(b.rows() == 2);
    const auto first = [&](const char* s) { return tp.parse(s).utc_ns; };
    const auto second = [&](const char* s) { const TimeValue v = tp.parse(s); return v.utc_ns + std::int64_t{v.fold_seconds} * 1000000000; };
    CHECK(cell<std::int64_t>(b, 0, 0) == first("202011010150"));
    CHECK(cell<std::int64_t>(b, 1, 0) == first("202011010155"));
    CHECK(cell<std::int64_t>(b, 0, 1) == second("202011010105"));
    CHECK(cell<std::int64_t>(b, 1, 1) == first("202011010156"));   // by the anchor (01:07 EST at most), not by segment order
    const auto e0 = extras_of(b, 2, 0), e1 = extras_of(b, 2, 1);
    if (!unbound) {   // bound fields decode whole: no extras anywhere
      CHECK(e0.empty());
      CHECK(e1.empty());
      continue;
    }
    // row 0: MSH, OBR 1, OBR 2, NTE (segment order), then OBX 1; row 1: OBX 2 only
    std::vector<string> segs;
    for (const Ex& e : e0)
      if (segs.empty() || segs.back() != e.seg + std::to_string(e.set)) segs.push_back(e.seg + std::to_string(e.set));
    CHECK(segs == std::vector<string>{"MSH1", "OBR1", "OBR2", "NTE1", "OBX1"});
    CHECK(at(e0, "NTE", 1, 3).size() == 1);
    CHECK(at(e0, "OBX", 1, 5).size() == 1);
    REQUIRE_FALSE(e1.empty());
    for (const Ex& e : e1) CHECK((e.seg == "OBX" && e.set == 2));
  }
}

// frugal: verifies ISS-236
// Message- and parent-scope text and typed cells with an extras column cover every row of their scope (one null parent cell included);
// the extras list column keeps its row-0 order.
TEST_CASE("core: store_rows with extras: message/parent scalar and text cells repeat over their rows") {
  Rig r;
  constexpr ColumnDesc cols[] = {{"mt", HL7C_T_STRING, HL7C_T_STRING, true}, {"pt", HL7C_T_STRING, HL7C_T_STRING, true}, kTimes[4], kTimes[4], kTimes[4],
                                 kExtras};
  const string text = "MSH|^~\\&|APP|FAC|A|B|202011010140||ORU^R01|1|P|2.6\r"
                      "PID|1||123\r"
                      "PV1|1" + string(43, '|') + "202011010100\r"
                      "OBR|1|||P1^X|||202011010150\r"
                      "OBX|1|NM|X||1|u||||||||202011010151\rOBX|2|NM|X||2|u||||||||202011010152\rOBX|3|NM|X||3|u||||||||202011010153\r"
                      "OBR|2|||P2\r"
                      "OBX|1|NM|X||4|u||||||||202011010154\rOBX|2|NM|X||5|u||||||||202011010155\r";
  Message m;
  REQUIRE(parse(text, m).ok());
  SBk sb;
  sb.items = {{.tag = kPid, .field = 3, .col = 0, .ncols = 1, .kind = SBk::text, .scope = SBk::message},
              {.tag = kObr, .field = 4, .col = 1, .ncols = 1, .kind = SBk::text, .first_rep = false, .comp = 1, .scope = SBk::parent},
              {.tag = kPv1, .field = 44, .col = 2, .ncols = 1, .scope = SBk::message},
              {.tag = kObr, .field = 7, .col = 3, .ncols = 1, .scope = SBk::parent},
              {.tag = kObx, .field = 14, .col = 4, .ncols = 1}};
  sb.extras_col = 5;
  sb.store_unbound = true;
  const std::vector<ParsePlanExtractor::RowRef> rows = {{4, 3}, {5, 3}, {6, 3}, {8, 7}, {9, 7}};
  RecordBatch b{std::span<const ColumnDesc>(cols)};
  BatchReport rx;
  r.ex.store_rows(m, b, sb, std::span<const ParsePlanExtractor::RowRef>(rows), rx);
  REQUIRE(b.rows() == 5);
  const auto t = [&](const char* s) { return r.tp.parse(s).utc_ns; };
  const char* const ptext[] = {"P1", "P1", "P1", "P2", "P2"};
  const char* const ptime[] = {"202011010150", "202011010150", "202011010150", nullptr, nullptr};
  const char* const rtime[] = {"202011010151", "202011010152", "202011010153", "202011010154", "202011010155"};
  for (std::size_t i = 0; i < 5; ++i) {
    INFO(i);
    REQUIRE(valid(b, 0, i));
    CHECK(str_at(b, 0, i) == "123");
    REQUIRE(valid(b, 1, i));
    CHECK(str_at(b, 1, i) == ptext[i]);
    REQUIRE(valid(b, 2, i));
    CHECK(cell<std::int64_t>(b, 2, i) == t("202011010100"));
    CHECK(valid(b, 3, i) == (ptime[i] != nullptr));
    if (ptime[i]) CHECK(cell<std::int64_t>(b, 3, i) == t(ptime[i]));
    REQUIRE(valid(b, 4, i));
    CHECK(cell<std::int64_t>(b, 4, i) == t(rtime[i]));
  }
  // extras: row 0 holds every non-row segment (segment order) before its own OBX; every other row only its OBX (fields 1, 2, 3, 5, 6)
  std::vector<string> segs;
  for (const Ex& e : extras_of(b, 5, 0))
    if (segs.empty() || segs.back() != e.seg + std::to_string(e.set)) segs.push_back(e.seg + std::to_string(e.set));
  CHECK(segs == std::vector<string>{"MSH1", "PID1", "PV11", "OBR1", "OBR2", "OBX1"});
  for (std::size_t i = 1; i < 5; ++i) {
    INFO(i);
    const auto e = extras_of(b, 5, i);
    REQUIRE(e.size() == 5);
    const int set = static_cast<int>(i) + 1;   // the set id counts the OBX of the whole message
    const int fields[] = {1, 2, 3, 5, 6};
    for (std::size_t q = 0; q < 5; ++q) {
      CHECK(e[q].seg == "OBX");
      CHECK(e[q].set == set);
      CHECK(e[q].field == fields[q]);
    }
  }
}

// frugal: verifies ISS-236
// The bench runner keeps one extractor per binding: a shared extractor alternating bindings rebuilds its prepare cache on every call.
// Both must store the same batches; one extractor per binding prepares once per binding.
TEST_CASE("store_rows: one extractor alternating two bindings equals one extractor per binding; one prepare per binding") {
  constexpr ColumnDesc kVit[] = {kTimes[2], kTimes[4], kF32[0], {"code", HL7C_T_STRING, HL7C_T_STRING, true}};
  constexpr ColumnDesc kWav[] = {kTimes[4], kList[0], kExtras};
  SBk vit;   // vitals-like: OBR-7 (parent), OBX-14, OBX-5 value, OBX-3.1 text
  vit.items = {{.tag = kObr, .field = 7, .col = 0, .ncols = 1, .scope = SBk::parent},
               {.tag = kObx, .field = 14, .col = 1, .ncols = 1},
               {.tag = kObx, .field = 5, .col = 2, .ncols = 1},
               {.tag = kObx, .field = 3, .col = 3, .ncols = 1, .kind = SBk::text, .first_rep = true, .comp = 1}};
  vit.extras_col = SBk::kNoExtras;
  vit.store_unbound = false;
  SBk wav;   // waveform-like: OBX-14, OBX-5 samples, extras
  wav.items = {{.tag = kObx, .field = 14, .col = 0, .ncols = 1}, {.tag = kObx, .field = 5, .col = 1, .ncols = 1}};
  wav.extras_col = 2;
  const auto msg = [](int i) {
    string t = "MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|" + std::to_string(i) + "|P|2.6\rOBR|1|||P^X|||2024010203" +
               std::to_string(10 + i) + "\r";
    for (int k = 1; k <= 3; ++k)
      t += i % 2 ? "OBX|" + std::to_string(k) + "|NA|WAVE" + std::to_string(k) + "^W||1.5^2^" + (k == 2 ? "x" : "3") + "^4|mV||||||||20240102030" +
                       std::to_string(k) + "\r"
                 : "OBX|" + std::to_string(k) + "|NM|HR" + std::to_string(k) + "^Heart||" + std::to_string(60 + i + k) + "|bpm||||||||20240102030" +
                       std::to_string(k) + "\r";
    return t;
  };
  const auto prof = utc_profile();
  TimeParser tp{prof->tz};
  ParsePlanExtractor shared{EngineContext(tp)}, ev{EngineContext(tp)}, ew{EngineContext(tp)};
  RecordBatch sv{std::span<const ColumnDesc>(kVit)}, sw{std::span<const ColumnDesc>(kWav)}, dv{std::span<const ColumnDesc>(kVit)},
      dw{std::span<const ColumnDesc>(kWav)};
  BatchReport rsv, rsw, rdv, rdw;
  constexpr int kMsgs = 6;
  for (int i = 0; i < kMsgs; ++i) {
    const string text = msg(i);   // the Message views its text: keep it alive (a temporary here was a use after free)
    Message m;
    REQUIRE(parse(text, m).ok());
    shared.store_rows(m, sv, vit, kObx, rsv);   // alternating: a prepare-cache miss each call
    shared.store_rows(m, sw, wav, kObx, rsw);
    ev.store_rows(m, dv, vit, kObx, rdv);
    ew.store_rows(m, dw, wav, kObx, rdw);
  }
  const auto same = [](const auto& self, const Column& a, const Column& b) -> void {
    CHECK(a.length == b.length);
    CHECK(a.data == b.data);
    CHECK(a.validity == b.validity);
    CHECK(a.offsets == b.offsets);
    REQUIRE(a.children.size() == b.children.size());
    for (std::size_t c = 0; c < a.children.size(); ++c) self(self, a.children[c], b.children[c]);
  };
  for (const auto& [a, b] : {std::pair<RecordBatch*, RecordBatch*>{&sv, &dv}, {&sw, &dw}}) {
    a->trim_runs(), b->trim_runs();   // frugal: ISS-273  whole buffers compared: exact buffers first
    REQUIRE(a->rows() == b->rows());
    REQUIRE(a->rows() == 3 * kMsgs);
    for (std::size_t c = 0; c < a->column_count(); ++c) {
      INFO(c);
      same(same, a->column(c), b->column(c));
    }
  }
  CHECK(rsv.values == rdv.values);
  CHECK(rsw.values == rdw.values);
  CHECK(rsw.undecoded == rdw.undecoded);
  CHECK(rsw.values.bad > 0);   // the waveform `x` tokens reached the comparison
  CHECK(shared.decodes() == ev.decodes() + ew.decodes());
  CHECK(ev.prepares() == 1);
  CHECK(ew.prepares() == 1);
  CHECK(shared.prepares() == 2 * kMsgs);
}

// frugal: verifies ISS-258
TEST_CASE("core: OBX-5 plan memo and direct float decode: mixed OBX-2 types and a version change equal a fresh extractor per message") {
  constexpr ColumnDesc kVit[] = {kTimes[4], kF32[0], {"code", HL7C_T_STRING, HL7C_T_STRING, true}};
  constexpr ColumnDesc kWav[] = {kF32[0], kExtras};
  SBk vit;   // kNoExtras: the op_sib / op_plan program
  vit.items = {{.tag = kObx, .field = 14, .col = 0, .ncols = 1},
               {.tag = kObx, .field = 5, .col = 1, .ncols = 1},
               {.tag = kObx, .field = 3, .col = 2, .ncols = 1, .kind = SBk::text, .first_rep = true, .comp = 1}};
  vit.extras_col = SBk::kNoExtras;
  vit.store_unbound = false;
  SBk ext;   // with extras: the item scan
  ext.items = {{.tag = kObx, .field = 5, .col = 0, .ncols = 1}};
  ext.extras_col = 1;
  const char* const types[] = {"NM", "ST", "NM", "SN", "NA", "TX", "FT", "NM", "CE"};   // 7 distinct: more than the 4 a memo holds
  const char* const vals[] = {"61.5", "abc", "62", "^12.5", "1^2^3", "text", "note", "63.25", "x^y"};
  const auto msg = [&](int i) {
    string t = "MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|" + std::to_string(i) + "|P|" + (i % 2 ? "2.3" : "2.6") + "\r";
    for (int k = 0; k < 9; ++k) {
      const int j = (k + i) % 9;
      t += "OBX|" + std::to_string(k + 1) + "|" + types[j] + "|C" + std::to_string(k) + "^N||" + vals[j] + "|u||||||||20240102030" +
           std::to_string(k) + "\r";
    }
    return t;
  };
  const auto prof = utc_profile();
  TimeParser tp{prof->tz};
  ParsePlanExtractor shared_v{EngineContext(tp)}, shared_x{EngineContext(tp)};
  RecordBatch sv{std::span<const ColumnDesc>(kVit)}, sx{std::span<const ColumnDesc>(kWav)}, dv{std::span<const ColumnDesc>(kVit)},
      dx{std::span<const ColumnDesc>(kWav)};
  BatchReport rsv, rsx, rdv, rdx;
  long dec_v = 0, dec_x = 0;
  constexpr int kMsgs = 8;
  for (int i = 0; i < kMsgs; ++i) {
    const string text = msg(i);
    Message m;
    REQUIRE(parse(text, m).ok());
    shared_v.store_rows(m, sv, vit, kObx, rsv);
    shared_x.store_rows(m, sx, ext, kObx, rsx);
    ParsePlanExtractor fv{EngineContext(tp)}, fx{EngineContext(tp)};   // fresh: nothing cached
    fv.store_rows(m, dv, vit, kObx, rdv);
    fx.store_rows(m, dx, ext, kObx, rdx);
    dec_v += static_cast<long>(fv.decodes());
    dec_x += static_cast<long>(fx.decodes());
  }
  const auto same = [](const auto& self, const Column& a, const Column& b) -> void {
    CHECK(a.length == b.length);
    CHECK(a.data == b.data);
    CHECK(a.validity == b.validity);
    CHECK(a.offsets == b.offsets);
    REQUIRE(a.children.size() == b.children.size());
    for (std::size_t c = 0; c < a.children.size(); ++c) self(self, a.children[c], b.children[c]);
  };
  for (const auto& [a, b] : {std::pair<RecordBatch*, RecordBatch*>{&sv, &dv}, {&sx, &dx}}) {
    a->trim_runs(), b->trim_runs();   // frugal: ISS-273  whole buffers compared: exact buffers first
    REQUIRE(a->rows() == b->rows());
    REQUIRE(a->rows() == 9 * kMsgs);
    for (std::size_t c = 0; c < a->column_count(); ++c) {
      INFO(c);
      same(same, a->column(c), b->column(c));
    }
  }
  CHECK(rsv.values == rdv.values);
  CHECK(rsx.values == rdx.values);
  CHECK(rsv.undecoded == rdv.undecoded);
  CHECK(rsx.undecoded == rdx.undecoded);
  CHECK(static_cast<long>(shared_v.decodes()) == dec_v);
  CHECK(static_cast<long>(shared_x.decodes()) == dec_x);
  CHECK(dec_v > 0);
}

// ---------------------------------------------------------------------------------------------------------------------------------
// extract/4 equal-work checksum per eval/tests/fixtures file against a committed table (eval/tests/core/extract_oracle.txt), the fast per-change
// check of the core extract route without the bench: the same walk and plan route as the bench runner's process_eq (benchmark profile
// eval/benches/profiles/extract4.profile.json value_rules, ParsePlanExtractor::plan, f32/f64 engines, one sequential double sum).
namespace {
std::string eq_checksum(const std::vector<std::string>& recs, long& errors) {
  const LoadResult lr = load_site(testutil::read_text(string(HL7CORE_BENCH_PROFILES_DIR) + "/extract4.profile.json"));
  REQUIRE(lr.ok());
  REQUIRE(!lr.site->value_rules.empty());
  ParsePlanExtractor ex{EngineContext{}};
  ex.set_value_rules(lr.site);
  constexpr std::uint32_t kObx = segment_tag("OBX"), kPid = segment_tag("PID"), kPv1 = segment_tag("PV1"), kObr = segment_tag("OBR");
  double sum = 0;
  std::uint64_t numeric = 0, touched = 0;
  std::vector<float> f32buf;
  Message m;
  errors = 0;
  for (const string& rec : recs) {
    if (!parse(rec, m).ok()) { ++errors; continue; }
    const Separators& sp = m.separators();
    double s = sum;
    std::uint64_t n = 0, t = 0;
    ex.begin(m);
    for (std::size_t i = 0; i < m.segment_count(); ++i) {
      const std::uint32_t tg = m.tag(i);
      if (tg == kObx && m.is_segment(i, kObx)) {
        const std::string_view v = m.field(i, 5), ty = m.field(i, 2);
        if (v.empty() || (ty != "NM" && ty != "NA")) continue;
        const ParsePlanRef& plan = ex.plan(m, i, 5);
        if (plan.n != 1 || plan.e[0].comp != 0) continue;
        if (plan.e[0].engine == static_cast<std::uint8_t>(EngineId::f32)) {
          f32buf.assign(v.size() + 1, 0.0f);
          NumberCounts nc;
          const std::size_t k = decode_numbers(v, sp, f32buf.data(), f32buf.size(), nc);
          for (std::size_t j = 0; j < k; ++j) s += static_cast<double>(f32buf[j]);
          n += k;
        } else if (plan.e[0].engine == static_cast<std::uint8_t>(EngineId::f64)) {
          for_each_number_f64(v, sp, [&](double d) { s += d; ++n; });
        }
      } else if ((tg == kPid || tg == kPv1 || tg == kObr) && m.is_segment(i, tg)) {
        m.for_each_field(i, [&](std::size_t, std::string_view f) { t += f.size(); });
      }
    }
    sum = s;
    numeric += n;
    touched += t;
  }
  std::uint64_t bits;
  std::memcpy(&bits, &sum, 8);
  char b[96];
  std::snprintf(b, sizeof b, "%llu:%llu:%016llx", static_cast<unsigned long long>(numeric), static_cast<unsigned long long>(touched),
                static_cast<unsigned long long>(bits));
  return b;
}
}  // namespace

// frugal: verifies REQ-074, ISS-206
TEST_CASE("extract/4: the plan route reproduces the pinned numeric:touched:sum_bits of every tests/fixtures file") {   // the name is a ctest id: kept across the move
  std::ifstream tf(HL7CORE_EXTRACT_ORACLE_FILE);
  REQUIRE(tf.good());
  int checked = 0;
  for (string line; std::getline(tf, line);) {
    if (line.empty() || line[0] == '#') continue;
    const auto sp = line.find(' ');
    REQUIRE(sp != string::npos);
    const string name = line.substr(0, sp), want = line.substr(sp + 1);
    // extract4_edge is committed with LF segment ends (extract4_lf_edge.hl7); the parser wants CR
    const bool lf = name == "extract4_edge";
    std::vector<string> recs = testutil::fixture_records((lf ? "extract4_lf_edge.hl7" : (name + ".hl7").c_str()));
    if (lf) for (string& r : recs) std::replace(r.begin(), r.end(), '\n', '\r');
    long errors = 0;
    INFO(name);
    CHECK(eq_checksum(recs, errors) == want);
    CHECK(errors == 0);
    ++checked;
  }
  CHECK(checked == 11);
}

// frugal: verifies ISS-267
// Every permutation of OBR-7 / OBR-8 / OBX-14 around the rollback gives identical cells: they resolve by the MSH-7 anchor (01:02
// EST after the sender's 01:59), not by visit order; the message spans the rollback and resolves per time.
TEST_CASE("dt fold by anchor: any permutation of OBR-7, OBR-8 and OBX-14 gives the same cells") {
  const LoadResult lr = load_site(R"({"profile_format":1,"name":"t","tz":{"zone":"America/New_York"}})");
  REQUIRE(lr.ok());
  TimeParser tp{lr.site->tz};
  ParsePlanExtractor x{EngineContext(tp)};
  x.set_time_apart(true);
  // (A - 55, A + 5] = (01:07 EDT, 01:07 EST]
  std::vector<std::pair<string, string>> cells = {
      {"202011010105", "-0500"}, {"202011010100", "-0500"}, {"202011010158", "-0400"}, {"202011010107", "-0500"}, {"202011010108", "-0400"}};
  std::sort(cells.begin(), cells.end());
  constexpr ColumnDesc cols[] = {kTimes[2], kTimes[3], kTimes[4]};
  const std::vector<ParsePlanExtractor::RowRef> rows = {{2, 1}, {3, 1}, {4, 1}};
  std::size_t n = 0;
  do {
    x.reset_time_stream();
    prior_message(x, "202011010159");
    const auto& c = cells;
    const string text = "MSH|^~\\&|APP|FAC|A|B|202011010102||ORU^R01|1|P|2.6\rOBR|1|||P^X|||" + c[0].first + "|" + c[1].first +
                        "\rOBX|1|NM|X||1|u||||||||" + c[2].first + "\rOBX|2|NM|X||1|u||||||||" + c[3].first +
                        "\rOBX|3|NM|X||1|u||||||||" + c[4].first;
    Message m;
    REQUIRE(parse(text, m).ok());
    RecordBatch b{std::span<const ColumnDesc>(cols)};
    BatchReport rx;
    x.store_rows(m, b, time_binding(false, 2), std::span<const ParsePlanExtractor::RowRef>(rows), rx);
    REQUIRE(b.rows() == 3);
    INFO(text);
    const auto at = [&](const std::pair<string, string>& p) { return tp.parse(p.first + p.second).utc_ns; };
    CHECK(cell<std::int64_t>(b, 0, 0) == at(c[0]));
    CHECK(cell<std::int64_t>(b, 1, 0) == at(c[1]));
    for (std::size_t r = 0; r < 3; ++r) CHECK(cell<std::int64_t>(b, 2, r) == at(c[2 + r]));
    ++n;
  } while (std::next_permutation(cells.begin(), cells.end()));
  CHECK(n == 120);
}

// frugal: verifies ISS-267
// ISS-205: the sender's fold flag belongs to the extractor's stream, not to a batch: a batch per message gives the cells of one batch.
TEST_CASE("dt fold by anchor: the sender's flag survives a new batch per store call") {
  const LoadResult lr = load_site(R"({"profile_format":1,"name":"t","tz":{"zone":"America/New_York"}})");
  REQUIRE(lr.ok());
  TimeParser tp{lr.site->tz};
  const char* const ts[] = {"202011010030", "202011010150", "202011010158", "202011010102", "202011010130", "202011010210", "202011010120"};
  const auto run = [&](bool batch_each) {
    ParsePlanExtractor x{EngineContext(tp)};
    constexpr ColumnDesc cols[] = {kTimes[0], kTimes[1]};
    SBk sb;
    sb.items = {{.tag = kMsh, .field = 7, .col = 0, .ncols = 2}};
    sb.extras_col = SBk::kNoExtras;
    sb.store_unbound = false;
    std::vector<std::int64_t> out;
    auto one = std::make_unique<RecordBatch>(std::span<const ColumnDesc>(cols));
    for (const char* t : ts) {
      Message m;
      const string text = string("MSH|^~\\&|APP|FAC|A|B|") + t + "||ORU^R01|1|P|2.6";
      REQUIRE(parse(text, m).ok());
      if (batch_each) one = std::make_unique<RecordBatch>(std::span<const ColumnDesc>(cols));
      BatchReport rx;
      x.store_message(m, *one, sb, rx);
      one->end_row();
      out.push_back(cell<std::int64_t>(*one, 0, static_cast<std::size_t>(one->rows() - 1)));
    }
    return out;
  };
  const std::vector<std::int64_t> a = run(false), b = run(true);
  CHECK(a == b);
  REQUIRE(a.size() == 7);
  CHECK(a[3] == tp.parse("202011010102-0500").utc_ns);   // the fold step, across batches
  CHECK(a[4] == tp.parse("202011010130-0500").utc_ns);
  CHECK(a[6] == tp.parse("202011010120-0500").utc_ns);   // 02:10 EST was outside the window: the sender stays sticky
}

// frugal: verifies ISS-267
// An extractor that owns its stream begins the message in begin(m): put() and decode_time() outside a store call use this message's
// anchor.
TEST_CASE("dt fold by anchor: put() and decode_time() after begin(m) use that message's anchor (own stream)") {
  const LoadResult lr = load_site(R"({"profile_format":1,"name":"t","tz":{"zone":"America/New_York"}})");
  REQUIRE(lr.ok());
  Rig r(lr.site);   // load() calls ex.begin(m)
  const auto dec = [&](const char* t) {
    const std::optional<TimeValue> v = r.ex.decode_time(r.m, 0, 7, t, r.rep);
    REQUIRE(v);
    return v->utc_ns;
  };
  const auto at = [&](const char* s) { return r.tp.parse(s).utc_ns; };
  r.load(msg("2.6", "OBX|1|NM|X||1", "202011010159"));
  r.load(msg("2.6", "OBX|1|NM|X||1", "202011010102"));   // the fold step: A = 01:02 EST, (01:07 EDT, 01:07 EST]
  CHECK(dec("202011010102") == at("202011010102-0500"));
  CHECK(dec("202011010152") == at("202011010152-0400"));
  RecordBatch b{std::span<const ColumnDesc>(kDt)};
  REQUIRE(r.put(segment_tag("MSH"), 7, b, 3) == 1);
  CHECK(cell<std::int64_t>(b, 0, 0) == at("202011010102-0500"));
  r.load(msg("2.6", "OBX|1|NM|X||1", "202011010150"));   // sticky: A = 01:50 EST, (01:55 EDT, 01:55 EST]
  CHECK(dec("202011010152") == at("202011010152-0500"));
  REQUIRE(r.put(segment_tag("MSH"), 7, b, 3) == 1);
  CHECK(cell<std::int64_t>(b, 0, 1) == at("202011010150-0500"));
}

namespace {
// frugal: verifies ISS-267  a message of sender APP/FAC with MSH-7 `ts`, a PID and one OBX
string fold_msg(const char* ts) {
  return string("MSH|^~\\&|APP|FAC|A|B|") + ts + "||ORU^R01|1|P|2.6\rPID|1||123||Doe\rOBX|1|NM|A||1|u||||||||" + ts;
}
// store_message of MSH-7 alone; the MSH-7 cell
std::int64_t store_msh7(ParsePlanExtractor& x, const char* ts, bool begin_first = false) {
  const string t = fold_msg(ts);
  Message m;
  REQUIRE(parse(t, m).ok());
  if (begin_first) x.begin(m);
  SBk sb;
  sb.items = {{.tag = kMsh, .field = 7, .col = 0, .ncols = 2}};
  sb.extras_col = SBk::kNoExtras;
  sb.store_unbound = false;
  constexpr ColumnDesc c0[] = {kTimes[0], kTimes[1]};
  RecordBatch b{std::span<const ColumnDesc>(c0)};
  BatchReport rep;
  x.store_message(m, b, sb, rep);
  b.end_row();
  return cell<std::int64_t>(b, 0, 0);
}
}  // namespace

// frugal: verifies ISS-267
// A caller's begin(m) before a store call (which begins the message itself) changes nothing: the same times and sender state as the
// store call alone, also for a cold start taken as `second` (a rerun would make that sender sticky).
TEST_CASE("dt fold by anchor: begin(m) before a store call is the same as the store call alone") {
  const LoadResult lr = load_site(R"({"profile_format":1,"name":"t","tz":{"zone":"America/New_York","ambiguous_default":"second"}})");
  REQUIRE(lr.ok());
  TimeParser tp{lr.site->tz};
  ParsePlanExtractor a{EngineContext(tp)}, b{EngineContext(tp)};
  for (const char* t : {"202011010130", "202011010135", "202011010059", "202011010001", "202011010159", "202011010102", "202011010140"}) {
    INFO(t);
    CHECK(store_msh7(a, t) == store_msh7(b, t, true));
  }
  // the cold start 01:30 is 01:30 EST (second) and stays not sticky: then 01:40 (d = 50 < L - G) is out of order, the first
  ParsePlanExtractor c{EngineContext(tp)};
  CHECK(store_msh7(c, "202011010130", true) == tp.parse("202011010130-0500").utc_ns);
  CHECK(store_msh7(c, "202011010140", true) == tp.parse("202011010140-0400").utc_ns);
}

// frugal: verifies ISS-267
// Acceptance (throw half): a store call that throws after begin(m) (prepare, a fill callback, a column check) leaves the anchor and the
// sender (statistics included) as before the call. The thrown message 00:01 would teach a 58-minute delay; with it, 01:02 after 01:59
// is ambiguous (d = 57 <= delay, >= L - G: first), without it a fold step (second).
TEST_CASE("dt fold by anchor: a store call that throws rolls the sender back (fill, column check, prepare)") {
  const LoadResult lr =
      load_site(R"({"profile_format":1,"name":"t","tz":{"zone":"America/New_York","sender_stats_half_life_hours":8760}})");
  REQUIRE(lr.ok());
  TimeParser tp{lr.site->tz};
  const auto at = [&](const char* s) { return tp.parse(s).utc_ns; };
  const auto bad = [&](ParsePlanExtractor& x, const char* ts, int kind) {
    const string t = fold_msg(ts);
    Message m;
    REQUIRE(parse(t, m).ok());
    BatchReport rep;
    SBk sb;
    sb.store_unbound = true;
    if (kind == 0) {   // store_rows: the fill callback throws
      constexpr ColumnDesc cols[] = {kTimes[0], kTimes[1], {"f", HL7C_T_INT32, HL7C_T_INT32, true}};
      sb.items = {{.tag = kMsh, .field = 7, .col = 0, .ncols = 2, .scope = SBk::message}, {.col = 2, .ncols = 1, .kind = SBk::fill}};
      sb.extras_col = SBk::kNoExtras;
      sb.store_unbound = false;
      RecordBatch b{std::span<const ColumnDesc>(cols)};
      const std::vector<ParsePlanExtractor::RowRef> rows = {{2}};
      const ParsePlanExtractor::ScopeFill boom = [](std::size_t, std::size_t) { throw std::runtime_error("fill failed"); };
      CHECK_THROWS_AS(x.store_rows(m, b, sb, std::span<const ParsePlanExtractor::RowRef>(rows), rep, 0, boom), std::runtime_error);
    } else if (kind == 1) {   // store_message: a non-nullable column gets no value: the column check throws
      constexpr ColumnDesc cols[] = {kTimes[0], kTimes[1], {"i", HL7C_T_INT32, HL7C_T_INT32, false}, kExtras};
      sb.items = {{.tag = kMsh, .field = 7, .col = 0, .ncols = 2}, {.tag = kMsh, .field = 10, .col = 2, .ncols = 1, .kind = SBk::text}};
      sb.extras_col = 3;
      RecordBatch b{std::span<const ColumnDesc>(cols)};
      x.set_trusted_text(false);   // as the ISS-270 test (the default)
      CHECK_THROWS(x.store_message(m, b, sb, rep));
    } else {   // prepare: a first_rep plan item with extras
      constexpr ColumnDesc cols[] = {kTimes[0], kTimes[1], kExtras};
      SBk::Item it{.tag = kMsh, .field = 7, .col = 0, .ncols = 2};
      it.first_rep = true, it.comp = 1;
      sb.items = {it};
      sb.extras_col = 2;
      RecordBatch b{std::span<const ColumnDesc>(cols)};
      CHECK_THROWS_AS(x.store_message(m, b, sb, rep), std::invalid_argument);
    }
  };
  ParsePlanExtractor clean{EngineContext(tp)};
  for (const char* t : {"202011010059", "202011010001", "202011010159"}) store_msh7(clean, t);
  CHECK(store_msh7(clean, "202011010102") == at("202011010102-0400"));   // ambiguous: first
  for (int kind = 0; kind < 3; ++kind) {
    INFO("kind " << kind);
    ParsePlanExtractor x{EngineContext(tp)};
    store_msh7(x, "202011010059");
    bad(x, "202011010001", kind);   // rolled back: the delay is not learned
    store_msh7(x, "202011010159");
    CHECK(store_msh7(x, "202011010102") == at("202011010102-0500"));   // the fold step
    ParsePlanExtractor y{EngineContext(tp)};
    store_msh7(y, "202011010059");
    bad(y, "202011010001", kind);
    store_msh7(y, "202011010001");  // re-stored: as the clean run
    store_msh7(y, "202011010159");
    CHECK(store_msh7(y, "202011010102") == at("202011010102-0400"));
    // a caller's begin(m) then a throwing store call: the message stays begun (as the caller left it), the store call adds nothing
    ParsePlanExtractor z{EngineContext(tp)};
    store_msh7(z, "202011010059");
    {
      const string t = fold_msg("202011010001");
      Message m;
      REQUIRE(parse(t, m).ok());
      z.begin(m);
    }
    bad(z, "202011010001", kind);
    store_msh7(z, "202011010159");
    CHECK(store_msh7(z, "202011010102") == at("202011010102-0400"));
  }
}

// frugal: verifies ISS-259
// The slim dt cell path (resolve in place, digits only for a group with the digits column, one null test, counts added once): dt groups
// [ts,prec,zone], [ts], [ts,zone] and [ts,prec,zone,tail] over null / "" / malformed / zoned / unzoned / fold / gap timestamps, two per
// message (MSH-7, OBX-14 on one fold stream), equal to the plain TimeParser::parse + TimeResolver::resolve reference: cells and counters.
TEST_CASE("core: dt cell path equals the parse + resolve reference across group shapes (cells, time and number counters)") {
  constexpr ColumnDesc kTs{"t", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true}, kPrec{"p", HL7C_T_UINT8, HL7C_T_UINT8, true},
      kZone{"z", HL7C_T_INT16, HL7C_T_INT16, true}, kTail{"x", HL7C_T_STRING, HL7C_T_STRING, true};
  constexpr ColumnDesc full[] = {kTs, kPrec, kZone, kTs, kPrec, kZone}, ts_only[] = {kTs, kTs}, ts_zone[] = {kTs, kZone, kTs, kZone},
                       tailed[] = {kTs, kPrec, kZone, kTail, kTs, kPrec, kZone, kTail};
  const struct {
    std::span<const ColumnDesc> cols;
    std::size_t w;
    bool prec, zone;
  } shapes[] = {{full, 3, true, true}, {ts_only, 1, false, false}, {ts_zone, 2, false, true}, {tailed, 4, true, true}};
  const std::pair<const char*, const char*> msgs[] = {
      {"20240102030405", "20240103000001.25-0500"}, {"202401030000+0100", "2024"},   {"20241103011000", "20241103015000"},
      {"20241103010500", "20241103013000"},         {"20240310023000", "2024XX02"}, {"20241301", ""},
      {"\"\"", "20240101"},                         {"20241103011500", "20241103011000-0400"}};
  const LoadResult lr = load_site(R"({"profile_format":1,"name":"t","tz":{"zone":"America/New_York"}})");
  REQUIRE(lr.ok());
  for (const auto& sh : shapes) {
    for (const bool apart : {false, true}) {
      INFO("w=" << sh.w << " apart=" << apart);
      Rig r(lr.site);
      r.ex.set_time_apart(apart);
      SBk sb;
      for (const std::size_t i : {std::size_t{0}, std::size_t{1}}) {
        SBk::Item it{.tag = i == 0 ? kMsh : kObx, .field = i == 0 ? 7u : 14u, .col = i * sh.w, .ncols = sh.w};
        it.first_rep = true, it.comp = 1;
        sb.items.push_back(it);
      }
      sb.extras_col = SBk::kNoExtras;
      sb.store_unbound = false;
      RecordBatch b{sh.cols};
      TimeResolver ref{r.tp, PlanRoutingTable::builtin().time_roles()};
      std::uint64_t etime[kTimeCounterCount] = {};
      std::size_t eparsed = 0, ebad = 0;
      std::size_t row = 0;
      for (const auto& [t0, t1] : msgs) {
        r.load(string("MSH|^~\\&|APP|FAC|A|B|") + t0 + "||ORU^R01|1|P|2.6\rOBX|1|NM|HR||72|bpm||||||||" + t1);
        r.ex.store_message(r.m, b, sb, r.rep);
        b.end_row();
        ref.begin_message(t0, "APP", "FAC");   // ISS-267: the reference stream begun as the store call begins the extractor's
        std::size_t g = 0;
        for (const char* t : {t0, t1}) {
          const std::size_t col = g++ * sh.w;
          const string s = t;
          bool want = false;
          TimeValue v;
          if (!s.empty() && s != "\"\"") {
            v = r.tp.parse(t);
            if (!v.ok() || v.offset_minutes < -1440 || v.offset_minutes > 1440) {
              ++etime[v.ok() ? static_cast<int>(TimeErr::bad_offset) : static_cast<int>(v.err)];
              ++ebad;
            } else {
              if (v.gap_seconds > 0) ++etime[static_cast<int>(TimeCounter::gap_shifted)];
              const std::int64_t first = v.utc_ns;
              v = ref.resolve(v);
              if (v.utc_ns != first) ++etime[static_cast<int>(TimeCounter::fold_second)];
              ++eparsed;
              want = true;
            }
          }
          INFO(t << " row " << row);
          CHECK(valid(b, col, row) == want);
          if (!want) continue;
          CHECK(cell<std::int64_t>(b, col, row) == v.utc_ns);
          std::size_t at = col + 1;
          if (sh.prec) {
            const std::size_t n = s.size(), body = n >= 5 && (s[n - 5] == '+' || s[n - 5] == '-') ? n - 5 : n;
            CHECK(cell<std::uint8_t>(b, at++, row) == (body > 14 ? body - 1 : body));
          }
          if (sh.zone) CHECK(cell<std::int16_t>(b, at, row) == v.offset_minutes);
        }
        ++row;
      }
      // the reference models the per-value counters; the fold anomaly counters (ISS-269) are checked by the [iss269] cases
      for (int i = 0; i < static_cast<int>(TimeCounter::fold_out_of_order); ++i) CHECK(r.rep.time[i] == etime[i]);
      CHECK(r.rep.values.parsed == (apart ? 0u : eparsed));
      CHECK(r.rep.values.bad == (apart ? 0u : ebad));
      CHECK(r.rep.values.too_wide == 0);
      CHECK(r.rep.values.rounded == 0);
      CHECK(r.rep.undecoded == 0);
    }
  }
}

namespace {
// frugal: ISS-270  every column holds exactly rows() values and its buffers agree with that length
void check_closed(const RecordBatch& b) {
  const auto n = b.rows();
  for (std::size_t c = 0; c < b.column_count(); ++c) {
    INFO("column " << c);
    const Column& k = b.column(c);
    const auto un = static_cast<std::size_t>(n);
    REQUIRE(k.length == n);
    if (k.desc.nullable) CHECK(k.validity.size() == (un + 7) / 8);
    if (k.desc.type == HL7C_T_LIST || k.desc.type == HL7C_T_EXTRAS) {
      REQUIRE(k.offsets.size() == un + 1);
      for (const Column& ch : k.children) {
        CHECK(ch.length == k.offsets.back());
        if (is_varlen(ch.desc.type)) CHECK(ch.offsets.size() == static_cast<std::size_t>(ch.length) + 1);
      }
    } else if (is_varlen(k.desc.type)) {
      REQUIRE(k.offsets.size() == un + 1);
      CHECK(static_cast<std::int64_t>(k.data.size()) == k.offsets.back());
    } else {
      CHECK(k.data.size() == un * fixed_width(k.desc.type));
    }
  }
}
}  // namespace

// frugal: verifies ISS-270
TEST_CASE("store_rows / store_message: a throw mid-write leaves every column at rows(); the next message stores correctly") {
  constexpr ColumnDesc cols[] = {{"pid3", HL7C_T_STRING, HL7C_T_STRING, true}, {"pid5", HL7C_T_STRING, HL7C_T_STRING, true},
                                 {"obx3", HL7C_T_STRING, HL7C_T_STRING, true}, {"row_fill", HL7C_T_INT32, HL7C_T_INT32, true},
                                 {"extras", HL7C_T_EXTRAS, HL7C_T_EXTRAS, true}};
  SBk sb;
  sb.items = {{.tag = kPid, .field = 3, .col = 0, .ncols = 1, .kind = SBk::text, .scope = SBk::message},
              {.tag = kPid, .field = 5, .col = 1, .ncols = 1, .kind = SBk::text, .scope = SBk::message},
              {.tag = kObx, .field = 3, .col = 2, .ncols = 1, .kind = SBk::text},
              {.col = 3, .ncols = 1, .kind = SBk::fill}};
  sb.extras_col = 4;
  sb.store_unbound = true;
  const string head = "MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\rPID|1||123||Doe\r";
  const string text = head + "OBX|1|NM|A||1\rOBX|2|NM|B||2\rOBX|3|NM|C||3";
  const auto prof = utc_profile();
  TimeParser tp{prof->tz};
  ParsePlanExtractor ex{EngineContext(tp)};
  RecordBatch b{std::span<const ColumnDesc>(cols)};
  Message m;
  BatchReport rep;

  SECTION("store_rows: a fill callback throws on the second row") {
    REQUIRE(parse(text, m).ok());
    const std::vector<ParsePlanExtractor::RowRef> rows = {{2}, {3}, {4}};
    std::size_t calls = 0;
    const ParsePlanExtractor::ScopeFill boom = [&](std::size_t, std::size_t seg) {
      if (++calls == 2) throw std::runtime_error("fill failed");
      b.append_int(3, static_cast<std::int64_t>(seg));
    };
    CHECK_THROWS_AS(ex.store_rows(m, b, sb, std::span<const ParsePlanExtractor::RowRef>(rows), rep, 0,boom), std::runtime_error);
    CHECK(b.rows() == 0);
    check_closed(b);
    // a first complete message, then a failing one: the cut goes back to rows() == 3, not 0
    calls = 100;
    const ParsePlanExtractor::ScopeFill good = [&](std::size_t, std::size_t seg) { b.append_int(3, static_cast<std::int64_t>(seg)); };
    ex.store_rows(m, b, sb, std::span<const ParsePlanExtractor::RowRef>(rows), rep, 0,good);
    REQUIRE(b.rows() == 3);
    calls = 0;
    CHECK_THROWS_AS(ex.store_rows(m, b, sb, std::span<const ParsePlanExtractor::RowRef>(rows), rep, 0,boom), std::runtime_error);
    CHECK(b.rows() == 3);
    check_closed(b);
    ex.store_rows(m, b, sb, std::span<const ParsePlanExtractor::RowRef>(rows), rep, 0,good);
    REQUIRE(b.rows() == 6);
    check_closed(b);
    for (std::size_t r = 0; r < 6; ++r) {
      CHECK(cell<std::int32_t>(b, 3, r) == static_cast<std::int32_t>(2 + r % 3));
      const Column& k = b.column(0);
      CHECK(string(reinterpret_cast<const char*>(k.data.data()) + k.offsets[r], static_cast<std::size_t>(k.offsets[r + 1] - k.offsets[r])) == "123");
    }
  }

  SECTION("store_message: a column write throws after earlier columns were written") {
    // (ISS-271: invalid UTF-8 no longer throws.) Column 2 is a non-nullable int32: the text item bound to it stores nothing (not a string
    // column), so finish_row appends a null there and the column check throws after columns 0 and 1 were written.
    REQUIRE(parse(head, m).ok());
    ParsePlanExtractor::StoreBinding mb = sb;
    mb.items.pop_back();   // no fill item: store_message has no callback
    mb.extras_col = 3;
    constexpr ColumnDesc mcols[] = {cols[0], cols[1], {"i", HL7C_T_INT32, HL7C_T_INT32, false}, cols[4]};
    RecordBatch b{std::span<const ColumnDesc>(mcols)};
    ex.set_trusted_text(false);
    bool threw = false;
    try {
      (void)ex.store_message(m, b, mb, rep);
    } catch (const std::exception&) {
      threw = true;
    }
    REQUIRE(threw);
    CHECK(b.rows() == 0);
    check_closed(b);
    // the extractor still works: a batch with a string column 2 takes the message
    constexpr ColumnDesc gcols[] = {cols[0], cols[1], cols[2], cols[4]};
    RecordBatch g{std::span<const ColumnDesc>(gcols)};
    (void)ex.store_message(m, g, mb, rep);
    g.end_row();
    REQUIRE(g.rows() == 1);
    check_closed(g);
    const Column& k = g.column(0);
    CHECK(string(reinterpret_cast<const char*>(k.data.data()), static_cast<std::size_t>(k.offsets[1])) == "123");
  }
}

// frugal: verifies ISS-414
TEST_CASE("store_lean: a throw mid-row leaves every column at rows(); the next store works") {
  constexpr ColumnDesc cols[] = {{"pid3", HL7C_T_STRING, HL7C_T_STRING, true}, {"pid5", HL7C_T_STRING, HL7C_T_STRING, true}};
  SBk bad;   // lean: a text item, then row_segment into a string column: append_i32 throws after column 0 was written
  bad.items = {{.tag = kPid, .field = 3, .col = 0, .ncols = 1, .kind = SBk::text, .scope = SBk::message},
               {.col = 1, .ncols = 1, .kind = SBk::row_segment}};
  SBk good;
  good.items = {{.tag = kPid, .field = 3, .col = 0, .ncols = 1, .kind = SBk::text, .scope = SBk::message},
                {.tag = kPid, .field = 5, .col = 1, .ncols = 1, .kind = SBk::text, .scope = SBk::message}};
  bad.extras_col = good.extras_col = SBk::kNoExtras;   // the lean path
  const string text = "MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\rPID|1||123||Doe\r";
  const auto prof = utc_profile();
  TimeParser tp{prof->tz};
  ParsePlanExtractor ex{EngineContext(tp)};
  RecordBatch b{std::span<const ColumnDesc>(cols)};
  Message m;
  BatchReport rep;
  REQUIRE(parse(text, m).ok());
  (void)ex.store_message(m, b, good, rep);
  b.end_row();
  REQUIRE(b.rows() == 1);
  CHECK_THROWS(ex.store_message(m, b, bad, rep));
  CHECK(b.rows() == 1);
  check_closed(b);
  (void)ex.store_message(m, b, good, rep);
  b.end_row();
  REQUIRE(b.rows() == 2);
  check_closed(b);
}

// frugal: verifies ISS-570
TEST_CASE("store: an OBX-5 of type ED or RP is not decoded, stored as before and counted undecoded_type per OBX") {
  const string text = "MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\rPID|1||123\r"
                      "OBX|1|ED|A||^AP^octet-stream^Base64^QUJD\rOBX|2|NM|B||7\rOBX|3|RP|C||http://img/1^IMG\r"
                      "OBX|4|ED|D||^TEXT^^Base64^REVG\rOBX|5|ST|E||abc";
  const auto names = [](const BatchReport& rep) {
    std::vector<std::pair<string, std::int64_t>> v;
    for_each_counter(rep, [&](const char*, std::string_view k, std::int64_t n) {
      if (k == "ed_value" || k == "rp_value") v.emplace_back(string(k), n);
    });
    return v;
  };
  SECTION("with an extras column: the field whole in extras, as any value with no plan") {
    Rig r;
    r.load(text);
    ParsePlanExtractor::StoreBinding sb;
    sb.items = {{.tag = kObx, .field = 5, .col = 0, .ncols = 1}};
    sb.extras_col = 1;
    RecordBatch b{std::span<const ColumnDesc>(kF32X)};
    REQUIRE_NOTHROW(r.ex.store_rows(r.m, b, sb, kObx, r.rep, 0));
    REQUIRE(b.rows() == 5);
    CHECK_FALSE(valid(b, 0, 0));
    CHECK(cell<float>(b, 0, 1) == 7.0f);
    CHECK_FALSE(valid(b, 0, 2));
    std::vector<string> obx5;   // the row's OBX-5 extras (the message's unbound fields are there too)
    for (const Ex& x : extras_of(b, 1, 0))
      if (x.seg == "OBX" && x.field == 5) obx5.push_back(x.raw);
    CHECK(obx5 == std::vector<string>{"^AP^octet-stream^Base64^QUJD"});
    CHECK(r.rep.undecoded_type[0] == 2);   // ED
    CHECK(r.rep.undecoded_type[1] == 1);   // RP
    CHECK(names(r.rep) == std::vector<std::pair<string, std::int64_t>>{{"ed_value", 2}, {"rp_value", 1}});
  }
  SECTION("no extras column (the field program): the cell null, counted") {
    Rig r;
    r.load(text);
    ParsePlanExtractor::StoreBinding sb;
    sb.items = {{.tag = kObx, .field = 5, .col = 0, .ncols = 1}};
    sb.extras_col = ParsePlanExtractor::StoreBinding::kNoExtras;
    RecordBatch b{std::span<const ColumnDesc>(kF32)};
    REQUIRE_NOTHROW(r.ex.store_rows(r.m, b, sb, kObx, r.rep, 0));
    REQUIRE(b.rows() == 5);
    CHECK_FALSE(valid(b, 0, 3));
    CHECK(cell<float>(b, 0, 1) == 7.0f);
    CHECK(r.rep.undecoded_type[0] == 2);
    CHECK(r.rep.undecoded_type[1] == 1);
  }
  SECTION("no ED / RP: zero counts") {
    Rig r;
    r.load("MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\rOBX|1|NM|B||7\rOBX|2|ST|E||abc");
    ParsePlanExtractor::StoreBinding sb;
    sb.items = {{.tag = kObx, .field = 5, .col = 0, .ncols = 1}};
    sb.extras_col = 1;
    RecordBatch b{std::span<const ColumnDesc>(kF32X)};
    REQUIRE_NOTHROW(r.ex.store_rows(r.m, b, sb, kObx, r.rep, 0));
    CHECK(names(r.rep) == std::vector<std::pair<string, std::int64_t>>{{"ed_value", 0}, {"rp_value", 0}});
  }
}

namespace {
// ISS-570 rules fixtures: OBX-5 rules on OBX-3 (one overrides an ED value), a rule on another field (OBX.7), a parent (OBR) test,
// and a default_version so an empty / unknown MSH-12 takes the site's table
const string kIss570Rules = R"j({"profile_format":1,"name":"t","tz":{"zone":"UTC"},"options":{"default_version":"2.3"},"value_rules":[
    {"id":"big","plan":"nm_f64","tests":[{"field":"OBX.3","when":{"c1":"BIG"}}]},
    {"id":"edx","plan":"nm_f64","tests":[{"field":"OBX.3","when":{"c1":"EDX"}}]},
    {"id":"wave","plan":"na_f32","tests":[{"field":"OBR.4","when":{"c1":"W"}},{"field":"OBX.2","when":{"c1":"NA"}}]},
    {"id":"o7","plan":"nm_f64","fields":["OBX.7"],"tests":[{"field":"OBX.3","when":{"c1":"R"}}]}]})j";
const string kIss570Body = "OBR|1|||W\rOBX|1|NM|BIG||123456789012.25|u|R\rOBX|2|NM|X||7\rOBX|3|ED|EDX||^AP^octet-stream^Base64^QUJD\r"
                           "OBX|4|ED|A||^TEXT^^Base64^REVG\rOBX|5|RP|R||http://img/1^IMG|u|R\rOBX|6|NA|W||1^2\rOBX|7|ST|X||abc\r"
                           "OBX|8|ABCDE|X||1\rOBX|9||X||2\rOBR|2|||V\rOBX|1|NA|W||1^2\rOBX|2|RP|BIG||x";
}  // namespace

// frugal: verifies ISS-570
TEST_CASE("value_rules: plan() and plan_at() equal Resolver::plan_for for every field (memo default, rules override)") {
  LoadResult lr = load_site(kIss570Rules);
  REQUIRE(lr.ok());
  Resolver res(lr.site, 0);
  Rig r(lr.site);
  r.ex.set_value_rules(lr.site);
  REQUIRE(r.ex.has_rules());
  const auto same = [](const ParsePlanRef& a, const ParsePlanRef& b) { return a.e == b.e && a.n == b.n && a.id == b.id; };
  std::size_t ruled = 0, checked = 0;
  for (const char* ver : {"2.6", "", "2.5.1", "9.9", "2.3", "2.6"})   // version changes flush the caches
    for (int pass = 0; pass < 2; ++pass) {   // the second pass reads the warm caches
      r.load(string("MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|") + ver + "\rPID|1||123\r" + kIss570Body + "\r");
      for (std::size_t s = 0; s < r.m.segment_count(); ++s)
        for (unsigned f = 1; f <= 30; ++f) {
          INFO(ver << " seg " << s << " field " << f);
          const ParsePlanRef want = res.plan_for(r.m, s, f);
          const ParsePlanRef got = r.ex.plan(r.m, s, f);
          const ParsePlanRef got_at = r.ex.plan_at(r.m, s, r.m.tag(s), r.m.fields(s), f);
          CHECK(same(got, want));
          CHECK(same(got_at, want));
          ruled += res.rule_plan_for(r.m, s, f).has_value();
          ++checked;
        }
    }
  CHECK(ruled == 6 * 2 * 5);   // per message: big (OBX 1), edx (OBX 3, ED), o7 (OBX 5's OBX-7), wave (OBX 6), big (RP|BIG)
  CHECK(checked > 1000);
}

// frugal: verifies ISS-570
TEST_CASE("value_rules memo: the key holds every tested field (own segment, parent, first of its tag) and the separator") {
  // two OBX with the same OBX-2 / OBX-3 differ only by their parent OBR, MSH-9, a PV1 field or the component separator: a key
  // that left out any tested field would answer the second from the first one's slot
  const string doc = R"j({"profile_format":1,"name":"t","tz":{"zone":"UTC"},"value_rules":[
    {"id":"par","plan":"nm_f64","tests":[{"field":"OBR.4","when":{"c1":"B"}},{"field":"OBX.3","when":{"c1":"X"}}]},
    {"id":"msg","plan":"na_f32","tests":[{"field":"MSH.9","when":{"c2":"R30"}},{"field":"OBX.2","when":{"c1":"NA"}}]},
    {"id":"pv1","plan":"nm_f64","tests":[{"field":"PV1.3","when":{"c2":"ICU"}},{"field":"OBX.2","when":{"c1":"NM"}}]},
    {"id":"sep","plan":"nm_f64","tests":[{"field":"OBX.3","when":{"c2":"S"}}]}]})j";
  LoadResult lr = load_site(doc);
  REQUIRE(lr.ok());
  Resolver res(lr.site, 0);
  Rig r(lr.site);
  r.ex.set_value_rules(lr.site);
  REQUIRE(r.ex.rule_memo());
  const auto same = [](const ParsePlanRef& a, const ParsePlanRef& b) { return a.e == b.e && a.n == b.n && a.id == b.id; };
  const string msgs[] = {
      "MSH|^~\\&|A|F|R|R|20240102030405||ORU^R01|1|P|2.6\rOBR|1|||A\rOBX|1|NM|X||1\rOBR|2|||B\rOBX|1|NM|X||1\rOBX|2|NA|X||1",
      "MSH|^~\\&|A|F|R|R|20240102030405||ORU^R30|1|P|2.6\rOBR|1|||A\rOBX|1|NM|X||1\rOBR|2|||B\rOBX|1|NM|X||1\rOBX|2|NA|X||1",
      "MSH|^~\\&|A|F|R|R|20240102030405||ORU^R01|1|P|2.6\rPV1|1|I|W^ICU\rOBR|1|||A\rOBX|1|NM|X||1\rOBX|2|NA|X||1",
      "MSH|^~\\&|A|F|R|R|20240102030405||ORU^R01|1|P|2.6\rPV1|1|I|W^WARD\rOBR|1|||A\rOBX|1|NM|X||1\rOBX|2|NA|X^S||1",
      "MSH|#~\\&|A|F|R|R|20240102030405||ORU#R01|1|P|2.6\rOBR|1|||A\rOBX|1|NM|X^S||1\rOBX|2|NA|X#S||1",
      "MSH|^~\\&|A|F|R|R|20240102030405||ORU^R01|1|P|2.6\rOBX|1|NM|X||1\rOBX|2|NA|X^S||1",
      "MSH|^~\\&|A|F|R|R|20240102030405||ORU|1|P|2.6\rOBX|1|NA|X^S||1",   // the same tested texts, only the separator differs
      "MSH|#~\\&|A|F|R|R|20240102030405||ORU|1|P|2.6\rOBX|1|NA|X^S||1"};
  std::size_t f64 = 0;
  for (int pass = 0; pass < 3; ++pass)
    for (const string& t : msgs) {
      r.load(t + "\r");
      for (std::size_t s = 0; s < r.m.segment_count(); ++s)
        for (unsigned f = 1; f <= 8; ++f) {
          INFO(t << " seg " << s << " field " << f);
          const ParsePlanRef got = r.ex.plan(r.m, s, f);
          CHECK(same(got, res.plan_for(r.m, s, f)));
          f64 += f == 5 && PlanRoutingTable::builtin().plan_name(got.id) == "nm_f64";
        }
    }
  CHECK(f64 == 3 * 9);   // per pass: par (msgs 0, 1: both OBX under OBR B), pv1 (msg 2, the NM OBX), sep (msgs 3, 4 by '#', 5, 6)
  // the same pairs back to back, OBX-5 only (no other query between them can take the slot): each answer is the message's own
  for (const auto& [a, b] : {std::pair{0, 2}, std::pair{1, 0}, std::pair{2, 3}, std::pair{6, 7}, std::pair{7, 6}})
    for (const int i : {a, b, a, b}) {
      r.load(msgs[i] + "\r");
      for (std::size_t s = 0; s < r.m.segment_count(); ++s)
        if (r.m.is_segment(s, kObx)) {
          INFO(msgs[i] << " seg " << s);
          CHECK(same(r.ex.plan(r.m, s, 5), res.plan_for(r.m, s, 5)));
        }
    }
  // a test whose subject is not its field's text (an expression) turns the memo off; the answers stay plan_for's
  LoadResult ex = load_site(R"j({"profile_format":1,"name":"t","tz":{"zone":"UTC"},"value_rules":[
    {"id":"e","plan":"nm_f64","tests":[{"field":"OBX.3","when":{"test":{"of":"x","starts_with":"x"}}}]}]})j");
  REQUIRE(ex.ok());
  {
    Rig q(ex.site);
    q.ex.set_value_rules(ex.site);
    CHECK_FALSE(q.ex.rule_memo());
  }
}

// frugal: verifies ISS-570
TEST_CASE("value_rules: an ED / RP OBX-5 is counted on the rules path too, also when a rule overrides its plan") {
  LoadResult lr = load_site(kIss570Rules);
  REQUIRE(lr.ok());
  Rig r(lr.site);
  r.ex.set_value_rules(lr.site);
  r.load("MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\rPID|1||123\r" + kIss570Body + "\r");
  const PlanRoutingTable& rt = PlanRoutingTable::builtin();
  std::size_t edx = 0;
  for (; edx < r.m.segment_count(); ++edx)
    if (r.m.is_segment(edx, kObx) && r.m.field(edx, 3) == "EDX") break;
  CHECK(rt.plan_name(r.ex.plan(r.m, edx, 5).id) == "nm_f64");   // the rule overrides the ED default (none)
  ParsePlanExtractor::StoreBinding sb;
  sb.items = {{.tag = kObx, .field = 5, .col = 0, .ncols = 1}};
  sb.extras_col = 1;
  RecordBatch b{std::span<const ColumnDesc>(kF64X)};
  REQUIRE_NOTHROW(r.ex.store_rows(r.m, b, sb, kObx, r.rep, 0));
  REQUIRE(b.rows() == 11);
  CHECK(cell<double>(b, 0, 0) == 123456789012.25);   // the BIG rule: a double
  CHECK(r.rep.undecoded_type[0] == 2);   // ED: EDX (rule overridden) and A (default)
  CHECK(r.rep.undecoded_type[1] == 2);   // RP: R (default) and BIG (rule overridden)
}

// frugal: verifies ISS-271
TEST_CASE("untrusted text: an invalid UTF-8 cell is counted and stored null (or empty), the rest of the message stores") {
  const string bad = "\xff\xfe";
  const string head = "MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\rPID|1||123||" + bad + "\r";
  const auto prof = utc_profile();
  TimeParser tp{prof->tz};
  ParsePlanExtractor ex{EngineContext(tp)};
  ex.set_trusted_text(false);
  Message m;
  BatchReport rep;
  const auto pos5 = static_cast<std::uint32_t>(head.find(bad));

  SECTION("store_message, nullable columns") {
    constexpr ColumnDesc cols[] = {{"pid3", HL7C_T_STRING, HL7C_T_STRING, true}, {"pid5", HL7C_T_STRING, HL7C_T_STRING, true},
                                   {"obx3", HL7C_T_STRING, HL7C_T_STRING, true}, {"extras", HL7C_T_EXTRAS, HL7C_T_EXTRAS, true}};
    SBk sb;
    sb.items = {{.tag = kPid, .field = 3, .col = 0, .ncols = 1, .kind = SBk::text, .scope = SBk::message},
                {.tag = kPid, .field = 5, .col = 1, .ncols = 1, .kind = SBk::text, .scope = SBk::message},
                {.tag = kObx, .field = 3, .col = 2, .ncols = 1, .kind = SBk::text}};
    sb.extras_col = 3;
    sb.store_unbound = true;
    const string text = head + "OBX|1|NM|A||1";
    REQUIRE(parse(text, m).ok());
    RecordBatch b{std::span<const ColumnDesc>(cols)};
    REQUIRE_NOTHROW(ex.store_message(m, b, sb, rep, 4));
    b.end_row();
    REQUIRE(b.rows() == 1);
    check_closed(b);
    CHECK(str_at(b, 0, 0) == "123");
    CHECK(!valid(b, 1, 0));
    CHECK(str_at(b, 2, 0) == "A");
    CHECK(rep.bad_utf8 == 1);
    CHECK(rep.first_bad_utf8.index == 4);
    CHECK(rep.first_bad_utf8.pos == pos5);
  }

  SECTION("store_message, non-nullable column: empty") {
    constexpr ColumnDesc cols[] = {{"pid3", HL7C_T_STRING, HL7C_T_STRING, false}, {"pid5", HL7C_T_STRING, HL7C_T_STRING, false}};
    SBk sb;
    sb.items = {{.tag = kPid, .field = 3, .col = 0, .ncols = 1, .kind = SBk::text, .scope = SBk::message},
                {.tag = kPid, .field = 5, .col = 1, .ncols = 1, .kind = SBk::text, .scope = SBk::message}};
    sb.extras_col = SBk::kNoExtras;
    REQUIRE(parse(head, m).ok());
    RecordBatch b{std::span<const ColumnDesc>(cols)};
    REQUIRE_NOTHROW(ex.store_message(m, b, sb, rep));
    b.end_row();
    REQUIRE(b.rows() == 1);
    CHECK(str_at(b, 0, 0) == "123");
    CHECK(str_at(b, 1, 0).empty());
    CHECK(rep.bad_utf8 == 1);
    CHECK(rep.first_bad_utf8.pos == pos5);
  }

  SECTION("store_rows: a message cell (all rows) and one row cell") {
    constexpr ColumnDesc cols[] = {{"pid3", HL7C_T_STRING, HL7C_T_STRING, true}, {"pid5", HL7C_T_STRING, HL7C_T_STRING, true},
                                   {"obx3", HL7C_T_STRING, HL7C_T_STRING, true}, {"extras", HL7C_T_EXTRAS, HL7C_T_EXTRAS, true}};
    SBk sb;
    sb.items = {{.tag = kPid, .field = 3, .col = 0, .ncols = 1, .kind = SBk::text, .scope = SBk::message},
                {.tag = kPid, .field = 5, .col = 1, .ncols = 1, .kind = SBk::text, .scope = SBk::message},
                {.tag = kObx, .field = 3, .col = 2, .ncols = 1, .kind = SBk::text}};
    sb.extras_col = 3;
    sb.store_unbound = true;
    const string text = head + "OBX|1|NM|A||1\rOBX|2|NM|" + bad + "||2\rOBX|3|NM|C||3";
    REQUIRE(parse(text, m).ok());
    RecordBatch b{std::span<const ColumnDesc>(cols)};
    REQUIRE_NOTHROW(ex.store_rows(m, b, sb, kObx, rep, 7));
    REQUIRE(b.rows() == 3);
    check_closed(b);
    for (std::size_t r = 0; r < 3; ++r) {
      CHECK(str_at(b, 0, r) == "123");
      CHECK(!valid(b, 1, r));
    }
    CHECK(str_at(b, 2, 0) == "A");
    CHECK(!valid(b, 2, 1));
    CHECK(str_at(b, 2, 2) == "C");
    CHECK(rep.bad_utf8 == 2);   // the PID-5 cell once (not once per row), the OBX-3 cell
    CHECK(rep.first_bad_utf8.index == 7);
    CHECK(rep.first_bad_utf8.pos == pos5);
    std::int64_t seen = -2;
    for_each_counter(rep, [&](const char*, std::string_view k, std::int64_t v) {
      if (k == "bad_utf8") seen = v;
    });
    CHECK(seen == 2);
  }
}

// frugal: verifies ISS-273
// The same binding with and without an extras column (store_unbound false, nullable text columns): without one the text items are run
// items (message / parent / row text, two text items of one field, a raw OBX-5 sibling) written at open runs across calls; with one
// every cell is appended. The bound columns hold the same cells after every call, a call that throws mid-write included, and the trimmed
// buffers equal the appended ones byte for byte.
TEST_CASE("text runs: a kNoExtras binding stores the cells of the same binding with an extras column, call after call") {
  constexpr std::uint32_t kObrT = segment_tag("OBR");
  constexpr ColumnDesc cols[] = {{"pid3", HL7C_T_STRING, HL7C_T_STRING, true},   {"pid5", HL7C_T_STRING, HL7C_T_STRING, true},
                                 {"obr4", HL7C_T_STRING, HL7C_T_STRING, true},   {"obx3", HL7C_T_STRING, HL7C_T_STRING, true},
                                 {"obx3_1", HL7C_T_STRING, HL7C_T_STRING, true}, {"value", HL7C_T_FLOAT32, HL7C_T_FLOAT32, true},
                                 {"raw", HL7C_T_STRING, HL7C_T_STRING, true},    {"row_fill", HL7C_T_INT32, HL7C_T_INT32, true},
                                 {"extras", HL7C_T_EXTRAS, HL7C_T_EXTRAS, true}};
  constexpr std::size_t kBound = std::size(cols) - 1;
  SBk sx;
  sx.items = {{.tag = kPid, .field = 3, .col = 0, .ncols = 1, .kind = SBk::text, .scope = SBk::message},
              {.tag = kPid, .field = 5, .col = 1, .ncols = 1, .kind = SBk::text, .scope = SBk::message},
              {.tag = kObrT, .field = 4, .col = 2, .ncols = 1, .kind = SBk::text, .scope = SBk::parent},
              {.tag = kObx, .field = 3, .col = 3, .ncols = 1, .kind = SBk::text},
              {.tag = kObx, .field = 3, .col = 4, .ncols = 1, .kind = SBk::text, .comp = 1},
              {.tag = kObx, .field = 5, .col = 5, .ncols = 1},
              {.tag = kObx, .field = 5, .col = 6, .ncols = 1, .kind = SBk::text, .when = SBk::inexact},
              {.col = 7, .ncols = 1, .kind = SBk::fill}};
  sx.extras_col = kBound;
  sx.store_unbound = false;
  SBk sn = sx;
  sn.extras_col = SBk::kNoExtras;
  const string msh = "MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\r";
  const string t1 = msh + "PID|1||123||Doe^J\rOBR|1|||P^X\rOBX|1|NM|A^a~b||1\rOBX|2|NM|B||\rOBR|2|||\"\"\rOBX|1|NM|C||3\r"
                          "OBX|2|NM|\"\"||4\rOBX|3|NM|E||5.5^x\rOBX|4|NM|F||abc";
  const string t2 = msh + "PID|1||\"\"||\rOBR|1|||\xff\rOBX|1|NM|\xfe^q||1\rOBX|2|NM|||\xff\xfe";
  const string t3 = msh + "PID|1||777||Smith";
  Message m1, m2, m3;
  REQUIRE(parse(t1, m1).ok());
  REQUIRE(parse(t2, m2).ok());
  REQUIRE(parse(t3, m3).ok());
  using RR = ParsePlanExtractor::RowRef;
  const std::vector<RR> rows1 = {{3, 2}, {4, 2}, {6, 5}, {7, 5}, {8, 5}, {9, 5}}, rows2 = {{3, 2}, {4, 2}}, rows3 = {};
  const auto prof = utc_profile();
  TimeParser tp{prof->tz};
  RecordBatch bx{std::span<const ColumnDesc>(cols)}, bn{std::span<const ColumnDesc>(cols, kBound)};
  ParsePlanExtractor ex{EngineContext(tp)}, en{EngineContext(tp)};
  BatchReport rx, rn;
  int fills = 0, fail_at = -1;
  const auto fill = [&](RecordBatch& b) {
    return ParsePlanExtractor::ScopeFill([&fills, &fail_at, &b](std::size_t, std::size_t seg) {
      if (++fills == fail_at) throw std::runtime_error("fill failed");
      b.append_i32(7, static_cast<std::int32_t>(seg));
    });
  };
  const ParsePlanExtractor::ScopeFill fx = fill(bx), fn = fill(bn);
  const Message* ms[] = {&m1, &m2, &m3};
  const std::vector<RR>* rs[] = {&rows1, &rows2, &rows3};
  std::size_t failed = 0;
  for (int call = 0; call < 60; ++call) {
    INFO("call " << call);
    const int w = call % 7 == 3 ? 1 : call % 11 == 5 ? 2 : 0;   // mostly t1; t2 (invalid UTF-8) and t3 (no row segment) now and then
    const bool trusted = w != 1 && call % 2 == 0;
    const bool fail = call == 15 || call == 43;   // t1: a throw in the third row's fill, run cells of rows 0..2 already written
    ex.set_trusted_text(trusted), en.set_trusted_text(trusted);
    const std::span<const RR> rows(*rs[w]);
    for (int side = 0; side < 2; ++side) {
      fills = 0, fail_at = fail ? 3 : -1;
      ParsePlanExtractor& e = side ? en : ex;
      RecordBatch& b = side ? bn : bx;
      if (fail) {
        CHECK_THROWS_AS(e.store_rows(*ms[w], b, side ? sn : sx, rows, side ? rn : rx, 0, side ? fn : fx), std::runtime_error);
      } else {
        e.store_rows(*ms[w], b, side ? sn : sx, rows, side ? rn : rx, 0, side ? fn : fx);
      }
    }
    failed += fail;
    REQUIRE(bn.rows() == bx.rows());
    for (std::size_t c = 0; c < kBound; ++c) {
      INFO(cols[c].name);
      CHECK(same_cells(bx.column(c), bn.column(c)));
    }
  }
  CHECK(failed == 2);
  CHECK(bn.run_token() != 0);   // the text runs were open across the calls
  CHECK(rx.bad_utf8 == rn.bad_utf8);
  CHECK(rn.bad_utf8 > 0);
  bn.trim_runs();
  check_closed(bn);
  for (std::size_t c = 0; c < kBound; ++c) {
    INFO(cols[c].name);
    const Column& x = bx.column(c);
    const Column& y = bn.column(c);
    CHECK(x.length == y.length);
    CHECK(x.validity == y.validity);
    CHECK(x.offsets == y.offsets);
    CHECK(x.data == y.data);
  }
}

// frugal: verifies ISS-461
TEST_CASE("text runs: a store_rows call that appends (store_unbound flipped: the append view) trims the batch's open runs first") {
  constexpr ColumnDesc cols[] = {{"pid3", HL7C_T_STRING, HL7C_T_STRING, true}, {"obx3", HL7C_T_STRING, HL7C_T_STRING, true}};
  SBk sb;
  sb.items = {{.tag = kPid, .field = 3, .col = 0, .ncols = 1, .kind = SBk::text, .scope = SBk::message},
              {.tag = kObx, .field = 3, .col = 1, .ncols = 1, .kind = SBk::text}};
  sb.extras_col = SBk::kNoExtras;
  sb.store_unbound = false;
  SBk counted = sb;
  counted.store_unbound = true;
  const string text = "MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\rPID|1||123\rOBR|1\rOBX|1|NM|A||1\rOBX|2|NM|B||2\r";
  Rig r, q;
  RecordBatch b{std::span<const ColumnDesc>(cols)}, ref{std::span<const ColumnDesc>(cols)};
  BatchReport rep, qrep;
  for (int call = 0; call < 3; ++call) {
    r.load(text);
    r.ex.store_rows(r.m, b, call < 2 ? sb : counted, kObx, rep);   // calls 0, 1 open the runs; call 2 appends
    if (call == 1) CHECK(b.run_token() != 0);
    q.load(text);
    q.ex.store_rows(q.m, ref, counted, kObx, qrep);
  }
  CHECK(b.run_token() == 0);   // trimmed by the appending call
  check_closed(b);
  REQUIRE(b.rows() == 6);
  for (std::size_t c = 0; c < 2; ++c) CHECK(same_cells(b.column(c), ref.column(c)));
  CHECK(str_at(b, 0, 5) == "123");
  CHECK(str_at(b, 1, 5) == "B");
}

// frugal: verifies ISS-468
TEST_CASE("text runs: one extractor alternating between two batches keeps both batches' runs; cells and trimmed buffers equal one extractor each") {
  constexpr ColumnDesc cols[] = {{"pid3", HL7C_T_STRING, HL7C_T_STRING, true}, {"obx3", HL7C_T_STRING, HL7C_T_STRING, true}, kF32[0]};
  SBk sb;
  sb.items = {{.tag = kPid, .field = 3, .col = 0, .ncols = 1, .kind = SBk::text, .scope = SBk::message},
              {.tag = kObx, .field = 3, .col = 1, .ncols = 1, .kind = SBk::text},
              {.tag = kObx, .field = 5, .col = 2, .ncols = 1}};
  sb.extras_col = SBk::kNoExtras;
  sb.store_unbound = false;
  const string msh = "MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\r";
  const string t[] = {msh + "PID|1||123\rOBR|1\rOBX|1|NM|A||1\rOBX|2|NM|B||2.5\r", msh + "PID|1||\xff\rOBR|1\rOBX|1|NM|C\xfe||\rOBX|2|NM|||7\r",
                      msh + "PID|1||9\rOBR|1\rOBX|1|NM|D||x\r"};
  Rig shared, own[2];
  RecordBatch b[2] = {RecordBatch{std::span<const ColumnDesc>(cols)}, RecordBatch{std::span<const ColumnDesc>(cols)}};
  RecordBatch ref[2] = {RecordBatch{std::span<const ColumnDesc>(cols)}, RecordBatch{std::span<const ColumnDesc>(cols)}};
  BatchReport rep, orep;
  for (int call = 0; call < 200; ++call) {
    INFO("call " << call);
    const int w = call % 3 == 1 && call % 7 == 3 ? 1 - call % 2 : call % 2;   // mostly alternating, now and then twice in a row
    const string& text = t[call % 5 == 4 ? 1 : call % 11 == 6 ? 2 : 0];
    shared.load(text);
    shared.ex.store_rows(shared.m, b[w], sb, kObx, rep);
    own[w].load(text);
    own[w].ex.store_rows(own[w].m, ref[w], sb, kObx, orep);
    if (call > 2) CHECK(b[1 - w].run_token() != 0);   // the other batch's runs stay open
    for (std::size_t c = 0; c < std::size(cols); ++c) CHECK(same_cells(b[w].column(c), ref[w].column(c)));
  }
  CHECK(rep.bad_utf8 == orep.bad_utf8);
  for (int w = 0; w < 2; ++w) {
    b[w].trim_runs();
    ref[w].trim_runs();
    check_closed(b[w]);
    for (std::size_t c = 0; c < std::size(cols); ++c) {
      const Column& x = b[w].column(c);
      const Column& y = ref[w].column(c);
      CHECK(x.length == y.length);
      CHECK(x.validity == y.validity);
      CHECK(x.offsets == y.offsets);
      CHECK(x.data == y.data);
    }
  }
}

// frugal: verifies ISS-404
// The runs an extractor holds open on a batch are valid only for that batch's epoch: a batch move-assigned from another batch the same
// extractor wrote (same row count, the extractor's run token copied along) reopens its runs instead of writing through the old buffers.
TEST_CASE("text runs: a batch move-assigned from another batch of the same extractor reopens its runs", "[iss404]") {
  constexpr ColumnDesc cols[] = {{"obx3", HL7C_T_STRING, HL7C_T_STRING, true}, {"extras", HL7C_T_EXTRAS, HL7C_T_EXTRAS, true}};
  SBk sx;
  sx.items = {{.tag = kObx, .field = 3, .col = 0, .ncols = 1, .kind = SBk::text}};
  sx.extras_col = 1;
  sx.store_unbound = false;
  SBk sn = sx;
  sn.extras_col = SBk::kNoExtras;
  const string msg = "MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\rPID|1||1\rOBX|1|NM|A||1\rOBX|2|NM|B||2\rOBX|3|NM|C||3\r";
  Message m;
  REQUIRE(parse(msg, m).ok());
  using RR = ParsePlanExtractor::RowRef;
  const std::vector<RR> rows = {{2, 1}, {3, 1}, {4, 1}};
  const auto prof = utc_profile();
  TimeParser tp{prof->tz};
  ParsePlanExtractor e{EngineContext(tp)}, er{EngineContext(tp)};
  BatchReport rep, rrep;
  RecordBatch a{std::span<const ColumnDesc>(cols, 1)}, b{std::span<const ColumnDesc>(cols, 1)}, ref{std::span<const ColumnDesc>(cols)};
  for (int i = 0; i < 2; ++i) e.store_rows(m, b, sn, rows, rep, 0);   // runs open on b
  for (int i = 0; i < 2; ++i) e.store_rows(m, a, sn, rows, rep, 0);   // then on a (the extractor's last batch): same rows as b
  REQUIRE(a.rows() == b.rows());
  const std::uint64_t before = a.epoch();
  a = std::move(b);
  CHECK(a.epoch() != before);
  e.store_rows(m, a, sn, rows, rep, 0);
  for (int i = 0; i < 3; ++i) er.store_rows(m, ref, sx, rows, rrep, 0);
  REQUIRE(a.rows() == ref.rows());
  CHECK(same_cells(a.column(0), ref.column(0)));
  a.trim_runs();
  check_closed(a);
}

// frugal: verifies ISS-274
// Fixed-width run items (a timestamp at message / parent scope, an OBR-8 that copies OBR-7 when empty, a three-column timestamp group and
// a float32 per row): the same binding with and without an extras column holds the same cells after every call, a throwing call
// included, and the trimmed buffers (validity, zeroed slots) equal the appended ones byte for byte.
TEST_CASE("fixed-width runs: dt and f32 plan items, repeats and empty_from copies equal the append path, call after call") {
  constexpr std::uint32_t kObrT = segment_tag("OBR");
  constexpr ColumnDesc cols[] = {{"pid7", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true}, {"obr7", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true},
                                 {"obr8", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true}, {"x14", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true},
                                 {"x14p", HL7C_T_UINT8, HL7C_T_UINT8, true},              {"x14z", HL7C_T_INT16, HL7C_T_INT16, true},
                                 {"value", HL7C_T_FLOAT32, HL7C_T_FLOAT32, true},          {"row_fill", HL7C_T_INT32, HL7C_T_INT32, true},
                                 {"extras", HL7C_T_EXTRAS, HL7C_T_EXTRAS, true}};
  constexpr std::size_t kBound = std::size(cols) - 1;
  SBk sx;
  sx.items = {{.tag = kPid, .field = 7, .col = 0, .ncols = 1, .scope = SBk::message},
              {.tag = kObrT, .field = 7, .col = 1, .ncols = 1, .scope = SBk::parent},
              {.tag = kObrT, .field = 8, .col = 2, .ncols = 1, .scope = SBk::parent, .empty_from = 2},
              {.tag = kObx, .field = 14, .col = 3, .ncols = 3},
              {.tag = kObx, .field = 5, .col = 6, .ncols = 1},
              {.col = 7, .ncols = 1, .kind = SBk::fill}};
  sx.extras_col = kBound;
  sx.store_unbound = false;
  SBk sn = sx;
  sn.extras_col = SBk::kNoExtras;
  const string msh = "MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\r";
  const string t1 = msh + "PID|1||1||x|19800101\rOBR|1|||P|||20240103000000|\rOBX|1|NM|A||1.5||||||||20240104000102+0100\rOBX|2|NM|B||2||||||||\r"
                          "OBR|2|||P|||20240105000000|20240106000000\rOBX|1|NM|C||x||||||||bad\rOBX|2|NM|D||4||||||||20240107\r"
                          "OBR|3|||P|||\"\"|\"\"\rOBX|1|NM|E||5";
  const string t2 = msh + "PID|1||1||x|\"\"\rOBR|1|||P|||20240108000000|\rOBX|1|NM|F||6||||||||2024010900";
  const string t3 = msh + "PID|1||1||x|19900202";
  Message m1, m2, m3;
  REQUIRE(parse(t1, m1).ok());
  REQUIRE(parse(t2, m2).ok());
  REQUIRE(parse(t3, m3).ok());
  using RR = ParsePlanExtractor::RowRef;
  const std::vector<RR> rows1 = {{3, 2}, {4, 2}, {6, 5}, {7, 5}, {9, 8}}, rows2 = {{3, 2}}, rows3 = {};
  const auto prof = utc_profile();
  TimeParser tp{prof->tz};
  RecordBatch bx{std::span<const ColumnDesc>(cols)}, bn{std::span<const ColumnDesc>(cols, kBound)};
  ParsePlanExtractor ex{EngineContext(tp)}, en{EngineContext(tp)};
  BatchReport rx, rn;
  int fills = 0, fail_at = -1;
  const auto fill = [&](RecordBatch& b) {
    return ParsePlanExtractor::ScopeFill([&fills, &fail_at, &b](std::size_t, std::size_t seg) {
      if (++fills == fail_at) throw std::runtime_error("fill failed");
      b.append_i32(7, static_cast<std::int32_t>(seg));
    });
  };
  const ParsePlanExtractor::ScopeFill fx = fill(bx), fn = fill(bn);
  const Message* ms[] = {&m1, &m2, &m3};
  const std::vector<RR>* rs[] = {&rows1, &rows2, &rows3};
  for (int call = 0; call < 50; ++call) {
    INFO("call " << call);
    const int w = call % 7 == 3 ? 1 : call % 11 == 5 ? 2 : 0;
    const bool fail = call == 14 || call == 36;   // t1: a throw in the third row's fill, run cells already written
    const std::span<const RR> rows(*rs[w]);
    for (int side = 0; side < 2; ++side) {
      fills = 0, fail_at = fail ? 3 : -1;
      ParsePlanExtractor& e = side ? en : ex;
      RecordBatch& b = side ? bn : bx;
      if (fail) {
        CHECK_THROWS_AS(e.store_rows(*ms[w], b, side ? sn : sx, rows, side ? rn : rx, 0, side ? fn : fx), std::runtime_error);
      } else {
        e.store_rows(*ms[w], b, side ? sn : sx, rows, side ? rn : rx, 0, side ? fn : fx);
      }
    }
    REQUIRE(bn.rows() == bx.rows());
    for (std::size_t c = 0; c < kBound; ++c) {
      INFO(cols[c].name);
      CHECK(same_cells(bx.column(c), bn.column(c)));
    }
  }
  CHECK(bn.run_token() != 0);
  bn.trim_runs();
  check_closed(bn);
  for (std::size_t c = 0; c < kBound; ++c) {
    INFO(cols[c].name);
    const Column& x = bx.column(c);
    const Column& y = bn.column(c);
    CHECK(x.length == y.length);
    CHECK(x.validity == y.validity);
    CHECK(x.data == y.data);
  }
}

// frugal: verifies ISS-304
// The row program (DES-050) against the field program and the item scan: one Session-shaped binding stored three ways, the row program
// (kNoExtras, runs), the same binding plus a row text item into an int32 column (no run item: the field program) and the same binding
// with an extras column (the item scan), a new batch every `g` messages (g1: a new batch, append view, or a reused one, runs; g100:
// runs). Synthetic corpus: OBX-2 mix,
// "" and empty values, components, repetitions, escapes, invalid UTF-8 (untrusted), OBX-14 around the New York fall-back fold.
// Same cells everywhere; the two kNoExtras sides have the same counters, decodes and (trimmed) buffers byte for byte.
TEST_CASE("row program: the same cells, counters and buffers as the field program and the item scan, g1 and g100") {
  constexpr std::uint32_t kObrT = segment_tag("OBR");
  constexpr ColumnDesc kCols[] = {{"pid3", HL7C_T_STRING, HL7C_T_STRING, true},         {"obr4", HL7C_T_STRING, HL7C_T_STRING, true},
                                  {"obr7", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true}, {"obx3", HL7C_T_STRING, HL7C_T_STRING, true},
                                  {"obx3_1", HL7C_T_STRING, HL7C_T_STRING, true},       kF32[0],
                                  {"raw5", HL7C_T_STRING, HL7C_T_STRING, true},         {"obx14", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true},
                                  {"obx14p", HL7C_T_UINT8, HL7C_T_UINT8, true},         {"obx14z", HL7C_T_INT16, HL7C_T_INT16, true},
                                  {"obx6_1", HL7C_T_STRING, HL7C_T_STRING, true},       {"obx9", HL7C_T_FLOAT32, HL7C_T_FLOAT32, true},
                                  {"row_fill", HL7C_T_INT32, HL7C_T_INT32, true},       {"x4", HL7C_T_INT32, HL7C_T_INT32, true},
                                  kExtras};
  constexpr std::size_t kBound = std::size(kCols) - 2;   // compared columns; x4: the fallback side only; extras: the oracle only
  const std::span<const ColumnDesc> cn(kCols, kBound), cf(kCols, kBound + 1);
  std::vector<ColumnDesc> xv(kCols, kCols + kBound);
  xv.push_back(kExtras);
  const std::span<const ColumnDesc> cx(xv);
  SBk sn;
  sn.items = {{.tag = kPid, .field = 3, .col = 0, .ncols = 1, .kind = SBk::text, .scope = SBk::message},
              {.tag = kObrT, .field = 4, .col = 1, .ncols = 1, .kind = SBk::text, .scope = SBk::parent},
              {.tag = kObrT, .field = 7, .col = 2, .ncols = 1, .scope = SBk::parent},
              {.tag = kObx, .field = 3, .col = 3, .ncols = 1, .kind = SBk::text},
              {.tag = kObx, .field = 3, .col = 4, .ncols = 1, .kind = SBk::text, .first_rep = true, .comp = 1},
              {.tag = kObx, .field = 5, .col = 5, .ncols = 1},
              {.tag = kObx, .field = 5, .col = 6, .ncols = 1, .kind = SBk::text, .when = SBk::inexact},
              {.tag = kObx, .field = 14, .col = 7, .ncols = 3},
              {.tag = kObx, .field = 6, .col = 10, .ncols = 1, .kind = SBk::text, .comp = 1},
              {.tag = kObx, .field = 9, .col = 11, .ncols = 1},
              {.col = 12, .ncols = 1, .kind = SBk::fill}};
  sn.extras_col = SBk::kNoExtras;
  sn.store_unbound = false;
  SBk sf = sn, sx = sn;
  sf.items.push_back({.tag = kObx, .field = 4, .col = kBound, .ncols = 1, .kind = SBk::text});   // a text item of no string column
  sx.extras_col = kBound;
  // the corpus: entry (i * step + salt) of each list; a message is untrusted when any of its texts is invalid UTF-8
  const char* const types[] = {"NM", "ST", "TS", "SN", "CE", "NM", "NM", "NA"};
  const char* const values[] = {"6.5", "", "\"\"", "1.5^mg", "abc", "7~8", "1\\S\\2", "20241103013000", "^5.5", "-0.25", "\xff\xfe", "3e2"};
  const char* const obx3[] = {"HR^Heart~X^Y", "", "\"\"", "A\\T\\B^x", "SP^O2", "\xc3\xa9^\xff", "^only2"};
  const char* const obx6[] = {"bpm^beats", "", "\"\"", "%", "mm\\S\\Hg^p~q", "\xe2\x82"};
  const char* const obx9[] = {"", "1.5", "\"\"", "0.25^x", "2~3", "x", "1\\T\\2"};
  const char* const obx14[] = {"202411030130", "202411030110-0500", "20241103013000-0400", "202411030145", "", "\"\"", "bad",
                               "202411030115~202411030116", "2024110301", "202411030159-0400", "202411030105"};
  const auto pick = [](const auto& list, int i, int salt) { return string(list[static_cast<std::size_t>(i * 13 + salt * 5) % std::size(list)]); };
  const auto message = [&](int i) {
    string t = "MSH|^~\\&|APP|FAC|A|B|2024110301" + string(i % 3 ? "20" : "50") + "||ORU^R01|" + std::to_string(i) + "|P|2.6\rPID|1||" +
               (i % 4 ? "P" + std::to_string(i) : "\"\"");
    const int groups = 1 + i % 3;
    for (int g = 0; g < groups; ++g) {
      t += "\rOBR|" + std::to_string(g + 1) + "|||" + pick(obx3, i + g, 1) + "|||" + pick(obx14, i + g, 3);
      const int obxs = (i + g) % 4;   // a group with no row now and then
      for (int k = 0; k < obxs; ++k) {
        const int s = i * 3 + g * 5 + k;
        t += "\rOBX|" + std::to_string(k + 1) + "|" + pick(types, s, 0) + "|" + pick(obx3, s, 2) + "||" + pick(values, s, 4) + "|" +
             pick(obx6, s, 5) + "|60-100||" + pick(obx9, s, 6) + "|||||" + pick(obx14, s, 7);
      }
    }
    return t;
  };
  const LoadResult lr = load_site(R"({"profile_format":1,"name":"t","tz":{"zone":"America/New_York"}})");
  REQUIRE(lr.ok());
  TimeParser tp{lr.site->tz};
  constexpr int kMessages = 300;
  for (const int g : {1, 100}) {
    INFO("g" << g);
    ParsePlanExtractor en{EngineContext(tp)}, ef{EngineContext(tp)}, ex{EngineContext(tp)};
    BatchReport rn, rf, rx;
    std::optional<RecordBatch> bn, bf, bx;
    bool used = false;
    std::size_t valid_cells[kBound] = {};   // per column: non-null cells seen (the corpus is not vacuous)
    const auto compare = [&] {
      REQUIRE(bn->rows() == bx->rows());
      REQUIRE(bf->rows() == bx->rows());
      bn->trim_runs(), bf->trim_runs();
      check_closed(*bn);
      check_closed(*bf);
      for (std::size_t c = 0; c < kBound; ++c) {
        INFO(kCols[c].name);
        CHECK(same_cells(bx->column(c), bn->column(c)));
        CHECK(same_cells(bf->column(c), bn->column(c)));
        CHECK(bf->column(c).validity == bn->column(c).validity);
        CHECK(bf->column(c).offsets == bn->column(c).offsets);
        CHECK(bf->column(c).data == bn->column(c).data);
        for (std::int64_t r = 0; r < bn->rows(); ++r) valid_cells[c] += valid(*bn, c, static_cast<std::size_t>(r));
      }
    };
    for (int i = 0; i < kMessages; ++i) {
      const string t = message(i);
      INFO("message " << i);
      Message m;
      REQUIRE(parse(t, m).ok());
      const bool trusted = valid_utf8(t) && i % 2 == 0;
      std::vector<ParsePlanExtractor::RowRef> rows;
      std::size_t parent = ParsePlanExtractor::kNoSegment;
      for (std::size_t s = 0; s < m.segment_count(); ++s) {
        if (m.tag(s) == kObrT) parent = s;
        else if (m.tag(s) == kObx) rows.push_back({s, parent});
      }
      // frugal: verifies ISS-300  g1: two of three batches are reused ones (room for this call's rows, as the pool's): runs open on
      // the empty batch and the row program runs; the third is new (no room: append view)
      const bool reuse = g == 1 && i % 3 != 0;
      if (i % g == 0) {
        if (i) compare();
        const ReserveHint h = reuse ? ReserveHint{static_cast<std::int64_t>(rows.size()) + 1, 8, 0} : ReserveHint{};
        bn.emplace(cn, h), bf.emplace(cf, h), bx.emplace(cx, h);
      }
      const auto store = [&](ParsePlanExtractor& e, RecordBatch& b, const SBk& sb, BatchReport& r) {
        e.set_trusted_text(trusted);
        const ParsePlanExtractor::ScopeFill fill = [&b](std::size_t, std::size_t seg) { b.append_i32(12, static_cast<std::int32_t>(seg)); };
        e.store_rows(m, b, sb, std::span<const ParsePlanExtractor::RowRef>(rows), r, static_cast<std::size_t>(i), fill);
      };
      store(en, *bn, sn, rn);
      store(ef, *bf, sf, rf);
      store(ex, *bx, sx, rx);
      used = used || en.row_program_used();
      CHECK_FALSE(ef.row_program_used());
      CHECK_FALSE(ex.row_program_used());
      if (g == 1 && !rows.empty()) CHECK(en.row_program_used() == reuse);   // an empty batch: runs when it has room, else append view
    }
    compare();
    CHECK(used);
    for (std::size_t c = 0; c < kBound; ++c) {
      INFO(kCols[c].name << " " << valid_cells[c]);
      CHECK(valid_cells[c] > 0);
    }
    CHECK(en.decodes() == ef.decodes());
    std::vector<std::pair<string, std::int64_t>> kn, kf;
    for_each_counter(rn, [&](std::string_view grp, std::string_view key, std::int64_t v) { kn.emplace_back(string(grp) + "." + string(key), v); });
    for_each_counter(rf, [&](std::string_view grp, std::string_view key, std::int64_t v) { kf.emplace_back(string(grp) + "." + string(key), v); });
    CHECK(kn == kf);
    CHECK(rn.bad_utf8 == rx.bad_utf8);
    CHECK(rn.bad_utf8 > 0);
    std::uint64_t times = 0;
    for (const std::uint64_t v : rn.time) times += v;
    CHECK(times > 0);   // bad dt tokens and fold resolutions were counted
  }
}

// frugal: ISS-275  verifies the row-metadata kinds
// row_ordinal, row_segment, record_offset, record_length: written by the extractor, as runs without an extras column and appended with
// one, call after call (message with rows, a one-row call, an empty row list), a call that throws mid-write included.
TEST_CASE("row metadata kinds: ordinal, segment, offset and length per call; runs equal appends; a throw cuts back") {
  constexpr ColumnDesc cols[] = {{"ord", HL7C_T_INT32, HL7C_T_INT32, false},  {"seg", HL7C_T_INT32, HL7C_T_INT32, false},
                                 {"off", HL7C_T_INT64, HL7C_T_INT64, false},  {"len", HL7C_T_INT32, HL7C_T_INT32, false},
                                 {"value", HL7C_T_FLOAT32, HL7C_T_FLOAT32, true}, {"fill", HL7C_T_INT32, HL7C_T_INT32, true},
                                 {"extras", HL7C_T_EXTRAS, HL7C_T_EXTRAS, true}};
  constexpr std::size_t kBound = std::size(cols) - 1;
  SBk sx;
  sx.items = {{.col = 0, .ncols = 1, .kind = SBk::row_ordinal},  {.col = 1, .ncols = 1, .kind = SBk::row_segment},
              {.col = 2, .ncols = 1, .kind = SBk::record_offset}, {.col = 3, .ncols = 1, .kind = SBk::record_length},
              {.tag = kObx, .field = 5, .col = 4, .ncols = 1},    {.col = 5, .ncols = 1, .kind = SBk::fill}};
  sx.extras_col = kBound;
  sx.store_unbound = false;
  SBk sn = sx;
  sn.extras_col = SBk::kNoExtras;
  const string msh = "MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\r";
  const string t1 = msh + "PID|1\rOBR|1\rOBX|1|NM|A||1\rOBX|2|NM|B||2\rOBR|2\rOBX|1|NM|C||3";
  const string t2 = msh + "PID|1\rOBR|1\rOBX|1|NM|F||6";
  const string t3 = msh + "PID|1";
  Message m1, m2, m3;
  REQUIRE(parse(t1, m1).ok());
  REQUIRE(parse(t2, m2).ok());
  REQUIRE(parse(t3, m3).ok());
  using RR = ParsePlanExtractor::RowRef;
  const std::vector<RR> rows1 = {{3, 2}, {4, 2}, {6, 5}}, rows2 = {{3, 2}}, rows3 = {};
  const auto prof = utc_profile();
  TimeParser tp{prof->tz};
  RecordBatch bx{std::span<const ColumnDesc>(cols)}, bn{std::span<const ColumnDesc>(cols, kBound)};
  ParsePlanExtractor ex{EngineContext(tp)}, en{EngineContext(tp)};
  BatchReport rx, rn;
  int fills = 0, fail_at = -1;
  const auto fill = [&](RecordBatch& b) {
    return ParsePlanExtractor::ScopeFill([&fills, &fail_at, &b](std::size_t, std::size_t) {
      if (++fills == fail_at) throw std::runtime_error("fill failed");
      b.append_null(5);
    });
  };
  const ParsePlanExtractor::ScopeFill fx = fill(bx), fn = fill(bn);
  const Message* ms[] = {&m1, &m2, &m3};
  const std::vector<RR>* rs[] = {&rows1, &rows2, &rows3};
  std::vector<std::int32_t> eord, eseg, elen;
  std::vector<std::int64_t> eoff;
  const auto cell = [](const Column& c, std::size_t i, auto& out) { std::memcpy(&out, c.data.data() + i * sizeof(out), sizeof(out)); };
  for (int call = 0; call < 40; ++call) {
    INFO("call " << call);
    const int w = call % 5 == 3 ? 1 : call % 7 == 4 ? 2 : 0;
    const bool fail = call == 12 || call == 29;   // a throw in the second row's fill: the meta cells of every row already written
    const std::span<const RR> rows(*rs[w]);
    ParsePlanExtractor::RowMeta meta;
    meta.ordinal = 100 * call;   // a base per call, not a running count
    meta.offset = 1000000007LL * (call + 1);
    meta.length = 50 + call;
    for (int side = 0; side < 2; ++side) {
      fills = 0, fail_at = fail ? 2 : -1;
      ParsePlanExtractor& e = side ? en : ex;
      RecordBatch& b = side ? bn : bx;
      if (fail) {
        CHECK_THROWS_AS(e.store_rows(*ms[w], b, side ? sn : sx, rows, side ? rn : rx, 0, side ? fn : fx, meta), std::runtime_error);
      } else {
        e.store_rows(*ms[w], b, side ? sn : sx, rows, side ? rn : rx, 0, side ? fn : fx, meta);
      }
    }
    REQUIRE(bn.rows() == bx.rows());
    if (!fail) {
      const std::size_t n = rows.empty() ? 1 : rows.size();
      for (std::size_t j = 0; j < n; ++j) {
        eord.push_back(meta.ordinal + static_cast<std::int32_t>(j));
        eseg.push_back(rows.empty() ? -1 : static_cast<std::int32_t>(rows[j].seg));
        eoff.push_back(meta.offset);
        elen.push_back(meta.length);
      }
    }
    for (std::size_t c = 0; c < kBound; ++c) {
      INFO(cols[c].name);
      CHECK(same_cells(bx.column(c), bn.column(c)));
    }
  }
  CHECK(bn.run_token() != 0);   // the meta cells were runs
  bn.trim_runs();
  check_closed(bn);
  check_closed(bx);
  REQUIRE(bx.rows() == static_cast<std::int64_t>(eord.size()));
  REQUIRE(bn.rows() == bx.rows());
  for (RecordBatch* b : {&bx, &bn})
    for (std::size_t i = 0; i < eord.size(); ++i) {
      std::int32_t o = 0, s = 0, l = 0;
      std::int64_t f = 0;
      cell(b->column(0), i, o), cell(b->column(1), i, s), cell(b->column(2), i, f), cell(b->column(3), i, l);
      CHECK(o == eord[i]);
      CHECK(s == eseg[i]);
      CHECK(f == eoff[i]);
      CHECK(l == elen[i]);
    }

  // the message path (store_message: one open row, closed by the caller) gets the same meta cells; row_segment is -1
  RecordBatch mx{std::span<const ColumnDesc>(cols)}, mn{std::span<const ColumnDesc>(cols, kBound)};
  for (int call = 0; call < 3; ++call) {
    ParsePlanExtractor::RowMeta meta;
    meta.ordinal = 7 + call;
    meta.offset = 5000000000LL + call;
    meta.length = 90 + call;
    ex.store_message(m1, mx, sx, rx, 0, meta);
    mx.end_row();
    en.store_message(m1, mn, sn, rn, 0, meta);
    mn.end_row();
  }
  REQUIRE(mx.rows() == 3);
  REQUIRE(mn.rows() == 3);
  for (RecordBatch* b : {&mx, &mn})
    for (std::size_t i = 0; i < 3; ++i) {
      std::int32_t o = 0, s = 0, l = 0;
      std::int64_t f = 0;
      cell(b->column(0), i, o), cell(b->column(1), i, s), cell(b->column(2), i, f), cell(b->column(3), i, l);
      CHECK(o == 7 + static_cast<int>(i));
      CHECK(s == -1);
      CHECK(f == 5000000000LL + static_cast<std::int64_t>(i));
      CHECK(l == 90 + static_cast<int>(i));
    }
  for (std::size_t c = 0; c < kBound; ++c) CHECK(same_cells(mx.column(c), mn.column(c)));
}

// ---- DES-049 rule 5 (ISS-268) through the dt engine: a fold message without a usable anchor resolves from its content ----
namespace {
// A message spanning the rollback: OBR-7 / OBR-8 (end more than K before the start) and OBX-14 x[0..3] (two before the rollback, two
// after it); the first and second occurrence offsets of the zone's fold
struct FoldCase {
  const char *zone, *far, *obr7, *obr8, *x[4], *first_off, *second_off;
};
constexpr FoldCase kFold[] = {
    {"America/New_York", "202011010330", "202011010150", "202011010110",
     {"202011010158", "202011010159", "202011010100", "202011010101"}, "-0400", "-0500"},   // L 60, K 5, D_eff 55
    {"Australia/Lord_Howe", "20240407033000", "202404070150", "202404070135",
     {"202404070158", "202404070159", "202404070130", "202404070131"}, "+1100", "+1030"}};   // L 30
std::shared_ptr<const Site> zone_profile(const char* zone) {
  const LoadResult lr = load_site(string(R"({"profile_format":1,"name":"t","tz":{"zone":")") + zone + "\"}}");
  REQUIRE(lr.ok());
  return lr.site;
}
string fold_text(const FoldCase& c, const char* msh7, const char* app = "APP", const char* ctl = "1") {
  string s = string("MSH|^~\\&|") + app + "|FAC|A|B|" + msh7 + "||ORU^R01|" + ctl + "|P|2.6\rOBR|1|||P^X|||" + c.obr7 + "|" + c.obr8;
  for (const char* t : c.x) s += string("\rOBX|1|NM|X||1|u||||||||") + t;
  return s;
}
std::int64_t at_off(const TimeParser& tp, const char* local, const char* off) { return tp.parse(string(local) + off).utc_ns; }
const std::vector<ParsePlanExtractor::RowRef> kFoldRows = {{2, 1}, {3, 1}, {4, 1}, {5, 1}};
// rows r0.. of [obr7, obr8, obx14] hold the picks of fold_text: OBR F / S, OBX F, F, S, S
void check_fold_rows(const RecordBatch& b, std::size_t r0, const TimeParser& tp, const FoldCase& c) {
  const char* off[4] = {c.first_off, c.first_off, c.second_off, c.second_off};
  for (std::size_t i = 0; i < 4; ++i) {
    INFO("row " << i);
    CHECK(cell<std::int64_t>(b, 0, r0 + i) == at_off(tp, c.obr7, c.first_off));
    CHECK(cell<std::int64_t>(b, 1, r0 + i) == at_off(tp, c.obr8, c.second_off));
    CHECK(cell<std::int64_t>(b, 2, r0 + i) == at_off(tp, c.x[i], off[i]));
  }
}
}  // namespace

// frugal: verifies ISS-268
TEST_CASE("dt rule 5: a message spanning the rollback without a usable anchor, append and run modes", "[extract][fold][iss268]") {
  constexpr ColumnDesc cols[] = {kTimes[2], kTimes[3], kTimes[4]};
  for (const FoldCase& c : kFold) {
    const auto prof = zone_profile(c.zone);
    const TimeParser tp{prof->tz};
    for (const char* msh7 : {c.far, ""})
      for (const bool run : {false, true}) {
        INFO(c.zone << " MSH-7 [" << msh7 << "] run " << run);
        ParsePlanExtractor x{EngineContext(tp)};
        x.set_time_apart(true);
        RecordBatch b{std::span<const ColumnDesc>(cols)};
        if (run) {   // a batch with rows: the dt items are run items (ISS-274); another sender, no fold
          Message p;
          REQUIRE(parse("MSH|^~\\&|PRE|FAC|A|B|20200601120000||ORU^R01|0|P|2.6\rOBR|1|||P^X|||20200601115000|20200601115500\r"
                        "OBX|1|NM|X||1|u||||||||20200601115800", p).ok());
          const std::vector<ParsePlanExtractor::RowRef> pr = {{2, 1}};
          BatchReport rp;
          x.store_rows(p, b, time_binding(false, 2), std::span<const ParsePlanExtractor::RowRef>(pr), rp);
          REQUIRE(b.rows() == 1);
        }
        const auto r0 = b.rows();
        const string text = fold_text(c, msh7);
        Message m;
        REQUIRE(parse(text, m).ok());
        BatchReport rx;
        x.store_rows(m, b, time_binding(false, 2), std::span<const ParsePlanExtractor::RowRef>(kFoldRows), rx);
        REQUIRE(b.rows() == r0 + 4);
        if (run) CHECK(b.run_token() != 0);
        b.trim_runs();
        check_fold_rows(b, r0, tp, c);
        CHECK(rx.time[static_cast<int>(TimeCounter::fold_second)] == 3);   // OBR-8, OBX 3 and 4 (each value once)
      }
  }
}

// frugal: verifies ISS-268
TEST_CASE("dt rule 5: two extractors on one stream and decode_time give the same picks in any order", "[extract][fold][iss268]") {
  constexpr ColumnDesc ca[] = {kTimes[4]}, cx[] = {kTimes[2], kTimes[3]};
  SBk sa = time_binding(false, 4), sx = time_binding(false, 2);
  sa.items = {sa.items[2]};   // OBX-14 into column 0
  sx.items.pop_back();        // OBR-7, OBR-8 into columns 0, 1
  for (const FoldCase& c : kFold) {
    const auto prof = zone_profile(c.zone);
    const TimeParser tp{prof->tz};
    const string text = fold_text(c, "");
    Message m;
    REQUIRE(parse(text, m).ok());
    for (const bool a_first : {true, false})
      for (const bool dt_first : {true, false}) {
        INFO(c.zone << " a first " << a_first << " decode_time first " << dt_first);
        TimeResolver shared{tp, PlanRoutingTable::builtin().time_roles()};
        ParsePlanExtractor a{EngineContext(tp)}, x{EngineContext(tp)}, h{EngineContext(tp)};
        for (ParsePlanExtractor* e : {&a, &x, &h}) e->set_time_stream(&shared), e->set_time_apart(true);
        shared.begin_message(m);   // the owner begins the message
        h.begin(m);
        std::optional<TimeValue> d4, d8;
        BatchReport rh, ra, rx;
        const auto dec = [&] {
          d4 = h.decode_time(m, 4, 14, m.field(4, 14), rh);   // OBX 3: S
          d8 = h.decode_time(m, 1, 8, m.field(1, 8), rh);     // OBR-8: S
        };
        RecordBatch ba{std::span<const ColumnDesc>(ca)}, bx{std::span<const ColumnDesc>(cx)};
        if (dt_first) dec();
        for (int k = 0; k < 2; ++k) {
          if ((k == 0) == a_first) a.store_rows(m, ba, sa, std::span<const ParsePlanExtractor::RowRef>(kFoldRows), ra);
          else x.store_rows(m, bx, sx, std::span<const ParsePlanExtractor::RowRef>(kFoldRows), rx);
        }
        if (!dt_first) dec();
        REQUIRE(ba.rows() == 4);
        REQUIRE(bx.rows() == 4);
        const char* off[4] = {c.first_off, c.first_off, c.second_off, c.second_off};
        for (std::size_t i = 0; i < 4; ++i) {
          INFO("row " << i);
          CHECK(cell<std::int64_t>(ba, 0, i) == at_off(tp, c.x[i], off[i]));
          CHECK(cell<std::int64_t>(bx, 0, i) == at_off(tp, c.obr7, c.first_off));
          CHECK(cell<std::int64_t>(bx, 1, i) == at_off(tp, c.obr8, c.second_off));
        }
        REQUIRE(d4);
        REQUIRE(d8);
        CHECK(d4->utc_ns == at_off(tp, c.x[2], c.second_off));
        CHECK(d8->utc_ns == at_off(tp, c.obr8, c.second_off));
      }
  }
}

// frugal: verifies ISS-268
// A store call that throws after the scan rolls its own fold stream back: the scan's content flag is not committed, so a later
// single-sided message of the sender is rule 6 (F), as on a fresh extractor; after a call that completes it follows the flag (S).
TEST_CASE("dt rule 5: a store call throwing after the scan rolls the scan back", "[extract][fold][iss268]") {
  constexpr ColumnDesc cols[] = {kTimes[2], kTimes[3], kTimes[4], {"fill", HL7C_T_INT32, HL7C_T_INT32, true}};
  SBk sb = time_binding(false, 2);
  sb.items.push_back({.col = 3, .ncols = 1, .kind = SBk::fill});
  const FoldCase& c = kFold[0];
  const auto prof = zone_profile(c.zone);
  const TimeParser tp{prof->tz};
  const string t1 = fold_text(c, ""), t2 = "MSH|^~\\&|APP|FAC|A|B|||ORU^R01|2|P|2.6\rOBR|1|||P^X|||202011010105\rOBX|1|NM|X||1|u||||||||202011010105";
  Message m1, m2;
  REQUIRE(parse(t1, m1).ok());
  REQUIRE(parse(t2, m2).ok());
  const std::vector<ParsePlanExtractor::RowRef> r2 = {{2, 1}};
  for (const bool fail : {true, false}) {
    INFO("fail " << fail);
    ParsePlanExtractor x{EngineContext(tp)};
    x.set_time_apart(true);
    RecordBatch b{std::span<const ColumnDesc>(cols)};
    int fills = 0;
    const ParsePlanExtractor::ScopeFill fill = [&](std::size_t, std::size_t seg) {
      if (fail && ++fills == 4) throw std::runtime_error("fill failed");   // the last row: the fold cells before it are resolved
      b.append_i32(3, static_cast<std::int32_t>(seg));
    };
    BatchReport rx;
    if (fail) {
      CHECK_THROWS_AS(x.store_rows(m1, b, sb, std::span<const ParsePlanExtractor::RowRef>(kFoldRows), rx, 0, fill), std::runtime_error);
      CHECK(rx.time[static_cast<int>(TimeCounter::fold_second)] > 0);   // a rule 5 pick (the scan) came before the throw
      CHECK(b.rows() == 0);
    } else {
      x.store_rows(m1, b, sb, std::span<const ParsePlanExtractor::RowRef>(kFoldRows), rx, 0, fill);
    }
    const auto r0 = b.rows();
    BatchReport r;
    x.store_rows(m2, b, sb, std::span<const ParsePlanExtractor::RowRef>(r2), r, 0, fill);
    REQUIRE(b.rows() == r0 + 1);
    const char* off = fail ? c.first_off : c.second_off;
    CHECK(cell<std::int64_t>(b, 0, r0) == at_off(tp, "202011010105", off));
    CHECK(cell<std::int64_t>(b, 2, r0) == at_off(tp, "202011010105", off));
  }
}

// ---- ISS-269: fold anomaly counters through the dt engine and the stream owners ----
namespace {
// the five fold counters in TimeCounter order: out_of_order, ambiguous, delay_not_learned, end_before_start, unresolved
using F5 = std::array<std::uint64_t, 5>;
F5 f5(const std::uint64_t* t) {
  F5 f{};
  for (std::size_t i = 0; i < f.size(); ++i) f[i] = t[static_cast<std::size_t>(TimeCounter::fold_out_of_order) + i];
  return f;
}
// MSH (sender app, MSH-7, MSH-10), OBR (OBR-7, OBR-8), one OBX per OBX-14 time; rows: the OBX segments under the OBR
string anomaly_text(const char* app, const char* msh7, const char* ctl, const char* obr7, const char* obr8, std::vector<const char*> x14) {
  string s = string("MSH|^~\\&|") + app + "|FAC|A|B|" + msh7 + "||ORU^R01|" + ctl + "|P|2.6\rOBR|1|||P^X|||" + obr7 + "|" + obr8;
  for (const char* t : x14) s += string("\rOBX|1|NM|X||1|u||||||||") + t;
  return s;
}
std::vector<ParsePlanExtractor::RowRef> obx_rows(const Message& m) {
  std::vector<ParsePlanExtractor::RowRef> r;
  for (std::size_t i = 2; i < m.segment_count(); ++i) r.push_back({i, 1});
  return r;
}
struct AnomalyStep {
  const char *app, *msh7, *obr7, *obr8;
  std::vector<const char*> x14;
  F5 want;
};
struct AnomalyCase {
  const char* zone;
  std::vector<AnomalyStep> steps;
};
// each kind once (rule 3b, delay not learned, rule 5d (content rule 6), rule 5c out of order, 5c ambiguous, rule 5 end before start)
const std::vector<AnomalyCase>& anomaly_cases() {
  static const std::vector<AnomalyCase> c = {
      {"America/New_York",
       {{"A", "202011010150", "", "", {"202011010030"}, {0, 0, 0, 0, 1}},   // MSH-7 first seen in the window: rule 6
        {"A", "202011010140", "", "", {"202011010030"}, {1, 0, 0, 0, 0}},   // rule 3b
        {"N", "20200601120000", "", "", {"20200601115000"}, {0, 0, 0, 0, 0}},
        {"N", "20200601110000", "", "", {"20200601105000"}, {0, 0, 1, 0, 0}},   // a step back of L outside the windows
        {"Z", "", "", "", {"202011010158"}, {0, 0, 0, 0, 1}},                   // rule 5d: content rule 6
        {"Z", "", "", "", {"202011010130", "202011010125"}, {1, 0, 0, 0, 0}},   // rule 5c out of order
        {"Y", "", "", "", {"202011010158"}, {0, 0, 0, 0, 1}},
        {"Y", "", "", "", {"202011010103"}, {0, 1, 0, 0, 1}},                   // rule 5c ambiguous (d = L - G): rule 6
        {"E", "", "202011010150", "202011010147", {""}, {0, 0, 0, 1, 1}}}},     // OBR-7 rule 6 F, OBR-8 rule 5 F: end before start
      {"Australia/Lord_Howe",
       {{"A", "202404070150", "", "", {"202404070030"}, {0, 0, 0, 0, 1}},
        {"A", "202404070140", "", "", {"202404070030"}, {1, 0, 0, 0, 0}},
        {"N", "20240601120000", "", "", {"20240601115000"}, {0, 0, 0, 0, 0}},
        {"N", "20240601113000", "", "", {"20240601112000"}, {0, 0, 1, 0, 0}},
        {"Z", "", "", "", {"202404070158"}, {0, 0, 0, 0, 1}},
        {"Z", "", "", "", {"202404070145", "202404070140"}, {1, 0, 0, 0, 0}},
        {"Y", "", "", "", {"202404070158"}, {0, 0, 0, 0, 1}},
        {"Y", "", "", "", {"202404070133"}, {0, 1, 0, 0, 1}},
        {"E", "", "202404070150", "202404070147", {""}, {0, 0, 0, 1, 1}}}}};
  return c;
}
}  // namespace

// frugal: verifies ISS-269
TEST_CASE("dt fold counters: each kind counted once per message by a store call on the own stream, append and run modes",
          "[extract][fold][iss269]") {
  constexpr ColumnDesc cols[] = {kTimes[2], kTimes[3], kTimes[4]};
  const SBk sb = time_binding(false, 2);
  for (const AnomalyCase& c : anomaly_cases()) {
    const auto prof = zone_profile(c.zone);
    const TimeParser tp{prof->tz};
    for (const bool run : {false, true}) {
      ParsePlanExtractor x{EngineContext(tp)};
      x.set_time_apart(true);
      RecordBatch one{std::span<const ColumnDesc>(cols)};
      int i = 0;
      for (const AnomalyStep& st : c.steps) {
        INFO(c.zone << " run " << run << " step " << i << " " << st.app);
        const string text = anomaly_text(st.app, st.msh7, ("C" + std::to_string(++i)).c_str(), st.obr7, st.obr8, st.x14);
        Message m;
        REQUIRE(parse(text, m).ok());
        RecordBatch fresh{std::span<const ColumnDesc>(cols)};
        const auto rows = obx_rows(m);
        BatchReport rep;
        x.store_rows(m, run ? one : fresh, sb, std::span<const ParsePlanExtractor::RowRef>(rows), rep, static_cast<std::size_t>(i));
        CHECK(f5(rep.time) == st.want);
      }
    }
  }
}

// frugal: verifies ISS-269
TEST_CASE("dt fold counters: an in-order stream through the fall-back counts zero", "[extract][fold][iss269]") {
  constexpr ColumnDesc cols[] = {kTimes[2], kTimes[3], kTimes[4]};
  const SBk sb = time_binding(false, 2);
  const std::pair<const char*, std::vector<const char*>> zones[] = {
      {"America/New_York", {"20201101004500", "20201101011000", "20201101014000", "20201101015900", "20201101010030", "20201101013000",
                            "20201101015500", "20201101021000"}},
      {"Australia/Lord_Howe", {"20240407004500", "20240407013500", "20240407015900", "20240407013030", "20240407014500",
                               "20240407015500", "20240407021000"}}};
  for (const auto& [zone, ts] : zones) {
    const auto prof = zone_profile(zone);
    const TimeParser tp{prof->tz};
    ParsePlanExtractor x{EngineContext(tp)};
    x.set_time_apart(true);
    RecordBatch b{std::span<const ColumnDesc>(cols)};
    int i = 0;
    for (const char* t : ts) {
      INFO(zone << " " << t);
      const string text = anomaly_text("APP", t, ("C" + std::to_string(++i)).c_str(), t, t, {t});
      Message m;
      REQUIRE(parse(text, m).ok());
      const auto rows = obx_rows(m);
      BatchReport rep;
      x.store_rows(m, b, sb, std::span<const ParsePlanExtractor::RowRef>(rows), rep);
      CHECK(f5(rep.time) == F5{});
    }
  }
}

// frugal: verifies ISS-269
// A store call that throws is rolled back by its FoldGuard: it counts nothing; the message stored again counts once; a second store
// call of a counted message that throws adds nothing.
TEST_CASE("dt fold counters: a store call that throws adds nothing", "[extract][fold][iss269]") {
  constexpr ColumnDesc cols[] = {kTimes[2], kTimes[3], kTimes[4], {"fill", HL7C_T_INT32, HL7C_T_INT32, true}};
  SBk sb = time_binding(false, 2);
  sb.items.push_back({.col = 3, .ncols = 1, .kind = SBk::fill});
  const auto prof = zone_profile("America/New_York");
  const TimeParser tp{prof->tz};
  const string t1 = anomaly_text("A", "202011010150", "C1", "", "", {"202011010030"}),
               t2 = anomaly_text("A", "202011010140", "C2", "", "", {"202011010030"});
  Message m1, m2;   // views into t1, t2
  REQUIRE(parse(t1, m1).ok());
  REQUIRE(parse(t2, m2).ok());
  ParsePlanExtractor x{EngineContext(tp)};
  x.set_time_apart(true);
  RecordBatch b{std::span<const ColumnDesc>(cols)};
  bool fail = false;
  const ParsePlanExtractor::ScopeFill fill = [&](std::size_t, std::size_t seg) {
    if (fail) throw std::runtime_error("fill failed");
    b.append_i32(3, static_cast<std::int32_t>(seg));
  };
  const auto rows = obx_rows(m1);
  const std::span<const ParsePlanExtractor::RowRef> rr(rows);
  BatchReport rep;
  x.store_rows(m1, b, sb, rr, rep, 0, fill);
  CHECK(f5(rep.time) == F5{0, 0, 0, 0, 1});
  fail = true;
  CHECK_THROWS_AS(x.store_rows(m2, b, sb, rr, rep, 1, fill), std::runtime_error);   // rolled back: nothing
  CHECK(f5(rep.time) == F5{0, 0, 0, 0, 1});
  fail = false;
  x.store_rows(m2, b, sb, rr, rep, 1, fill);   // stored again: counted once
  CHECK(f5(rep.time) == F5{1, 0, 0, 0, 1});
  fail = true;
  CHECK_THROWS_AS(x.store_rows(m2, b, sb, rr, rep, 1, fill), std::runtime_error);   // a second call that throws: nothing
  fail = false;
  x.store_rows(m2, b, sb, rr, rep, 1, fill);   // the same message again (begin is idempotent): nothing
  CHECK(f5(rep.time) == F5{1, 0, 0, 0, 1});
}

// frugal: verifies ISS-269
// The end check runs once per message, at its first count after a fold cell was resolved. On the own stream a decode_time() before
// the store call does not count (the store call's cells are not resolved yet); the store call counts at the message's end; a
// decode_time() after it counts nothing twice. The same stream through Session counts the same.
TEST_CASE("dt fold counters: decode_time before or after the store call; the end check runs at the message's end", "[extract][fold][iss269]") {
  const auto prof = load_site(golden::slurp(string(HL7CORE_PROFILES_DIR) + "/sites/emory.profile.json")).site;
  REQUIRE(prof);
  const TimeParser tp{prof->tz};
  const string pid = "PID|1||MRN7^^^^MR||DOE^JANE^Q^^^^L||19800101|F||||||||||V77\rPV1|1|I|EUH-4TN-T434||||||||||||||||VPV1\r";
  const auto bed = [&](const char* ctl, const char* obr7, const char* obr8, const char* x14) {
    return string("MSH|^~\\&|APP|FAC|R|R|||ORU^R01|") + ctl + "|P|2.6\r" + pid + "OBR|1||X|182777000^monitoring of patient^SCT|||" + obr7 +
           "|" + obr8 + string(13, '|') + "DEV_1\rOBX|1|NM|147842^MDC_ECG_HEART_RATE^MDC||72|bpm||||||||" + x14 + "\r";
  };
  // rule 5 (no MSH-7): OBR-7 01:50 F (rule 6), OBR-8 01:47 F, OBX-14 01:48 F: the end before its start
  const std::vector<string> stream = {bed("C1", "202011010150", "202011010147", "202011010148"),
                                      bed("C2", "202011010030", "202011010035", "202011010032")};
  // the owners
  Session ss(prof);
  for (const string& t : stream) REQUIRE(ss.add(t).err == SessionErr::ok);
  const std::uint64_t want = ss.report().time[static_cast<std::size_t>(TimeCounter::fold_end_before_start)];
  CHECK(want == 1);
  // the extractor on its own stream: OBR-7, OBR-8, OBX-14 of each OBX row (segments: MSH, PID, PV1, OBR, OBX)
  constexpr ColumnDesc cols[] = {kTimes[2], kTimes[3], kTimes[4]};
  SBk sb = time_binding(false, 2);
  const std::vector<ParsePlanExtractor::RowRef> rows = {{4, 3}};
  for (const bool dt_first : {true, false})
    for (const unsigned dt_field : {7u, 8u}) {
      INFO("decode_time first " << dt_first << " OBR-" << dt_field);
      ParsePlanExtractor x{EngineContext(tp)};
      x.set_time_apart(true);
      RecordBatch b{std::span<const ColumnDesc>(cols)};
      BatchReport rep;
      std::size_t k = 0;
      for (const string& t : stream) {
        Message m;
        REQUIRE(parse(t, m).ok());
        const auto dec = [&] { x.decode_time(m, 3, dt_field, m.field(3, dt_field), rep); };
        if (dt_first) {
          x.begin(m);
          dec();
          if (k == 0) CHECK(rep.time[static_cast<std::size_t>(TimeCounter::fold_end_before_start)] == 0);   // not counted yet
        }
        x.store_rows(m, b, sb, std::span<const ParsePlanExtractor::RowRef>(rows), rep, k++);
        if (!dt_first) dec();
      }
      CHECK(rep.time[static_cast<std::size_t>(TimeCounter::fold_end_before_start)] == want);
    }
}

// frugal: verifies ISS-269
// One message stored in two calls on the own stream: the first call's cells settle by rule 4, the second call's open pair triggers the
// scan; the end check judges the final values once, as Session does for the same stream.
TEST_CASE("dt fold counters: one message in two store calls: the end check sees the second call's open pair", "[extract][fold][iss269]") {
  const auto prof = load_site(golden::slurp(string(HL7CORE_PROFILES_DIR) + "/sites/emory.profile.json")).site;
  REQUIRE(prof);
  const TimeParser tp{prof->tz};
  const string pid = "PID|1||MRN7^^^^MR||DOE^JANE^Q^^^^L||19800101|F||||||||||V77\rPV1|1|I|EUH-4TN-T434||||||||||||||||VPV1\r";
  const auto grp = [&](const char* obr7, const char* obr8, const char* x14) {
    return string("OBR|1||X|182777000^monitoring of patient^SCT|||") + obr7 + "|" + obr8 + string(13, '|') + "DEV_1\rOBX|1|NM|147842^MDC_ECG_HEART_RATE^MDC||72|bpm||||||||" + x14 + "\r";
  };
  const auto msg = [&](const char* ctl, const char* msh7, const string& groups) {
    return string("MSH|^~\\&|APP|FAC|R|R|") + msh7 + "||ORU^R01|" + ctl + "|P|2.6\r" + pid + groups;
  };
  // C2: MSH-7 01:05 EDT in order. Group 1 (rule 4): OBR-8 01:03 before OBR-7 01:04. Group 2 (open): OBR-8 01:20 is the second 01:20, not before 01:50
  const std::vector<string> stream = {msg("C1", "202011010045", grp("202011010030", "202011010035", "202011010032")),
                                      msg("C2", "202011010105", grp("202011010104", "202011010103", "202011010103") + grp("202011010150", "202011010120", "202011010150"))};
  Session rb(prof);
  for (const string& t : stream) REQUIRE(rb.add(t).err == SessionErr::ok);
  const std::uint64_t want = rb.report().time[static_cast<std::size_t>(TimeCounter::fold_end_before_start)];
  CHECK(want == 1);
  constexpr ColumnDesc cols[] = {kTimes[2], kTimes[3], kTimes[4]};
  SBk sb = time_binding(false, 2);
  ParsePlanExtractor x{EngineContext(tp)};
  x.set_time_apart(true);
  RecordBatch b{std::span<const ColumnDesc>(cols)};
  BatchReport rep;
  std::size_t k = 0;
  for (const string& t : stream) {
    Message m;
    REQUIRE(parse(t, m).ok());
    const std::vector<ParsePlanExtractor::RowRef> first = {{4, 3}}, second = {{6, 5}};
    x.store_rows(m, b, sb, std::span<const ParsePlanExtractor::RowRef>(first), rep, k);
    if (m.segment_count() > 5) x.store_rows(m, b, sb, std::span<const ParsePlanExtractor::RowRef>(second), rep, k);
    ++k;
  }
  CHECK(rep.time[static_cast<std::size_t>(TimeCounter::fold_end_before_start)] == want);
}

// frugal: verifies ISS-269
TEST_CASE("dt fold counters: the own stream's debug sink gets one line per counted anomaly; a shared stream's owner sets it",
          "[extract][fold][iss269]") {
  constexpr ColumnDesc cols[] = {kTimes[2], kTimes[3], kTimes[4]};
  const SBk sb = time_binding(false, 2);
  const auto prof = zone_profile("America/New_York");
  const TimeParser tp{prof->tz};
  std::vector<string> lines;
  const auto sink = [](void* user, const char* line) { static_cast<std::vector<string>*>(user)->emplace_back(line); };
  const auto feed = [&](ParsePlanExtractor& x) {
    RecordBatch b{std::span<const ColumnDesc>(cols)};
    std::size_t i = 40;
    for (const auto& [msh7, x14] : {std::pair<const char*, const char*>{"202011010150", "202011010030"}, {"202011010140", "202011010030"}}) {
      const string t = anomaly_text("A", msh7, ("C" + std::to_string(i)).c_str(), "", "", {x14});
      Message m;
      REQUIRE(parse(t, m).ok());
      const auto rows = obx_rows(m);
      BatchReport rep;
      x.store_rows(m, b, sb, std::span<const ParsePlanExtractor::RowRef>(rows), rep, i++);
    }
  };
  ParsePlanExtractor x{EngineContext(tp)};
  x.set_debug_log(sink, &lines);
  feed(x);
  CHECK(lines == std::vector<string>{"hl7core: fold_unresolved message 40 MSH[1]-7 (rule 6)",
                                     "hl7core: fold_out_of_order message 41 MSH[1]-7 (rule 3b)"});
  for (const string& l : lines) CHECK(l.find("2020") == string::npos);
  // off again: no lines
  lines.clear();
  ParsePlanExtractor y{EngineContext(tp)};
  y.set_debug_log(sink, &lines);
  y.set_debug_log(nullptr, nullptr);
  feed(y);
  CHECK(lines.empty());
  // a shared stream: the extractor's sink is its own stream's, not the shared one's; the owner counts and logs
  TimeResolver shared{tp, PlanRoutingTable::builtin().time_roles()};
  ParsePlanExtractor z{EngineContext(tp)};
  z.set_time_stream(&shared);
  z.set_debug_log(sink, &lines);
  const string t = anomaly_text("A", "202011010150", "C1", "", "", {"202011010030"});
  Message m;
  REQUIRE(parse(t, m).ok());
  shared.begin_message(m);
  const auto rows = obx_rows(m);
  RecordBatch b{std::span<const ColumnDesc>(cols)};
  BatchReport rep;
  z.store_rows(m, b, sb, std::span<const ParsePlanExtractor::RowRef>(rows), rep);
  CHECK(f5(rep.time) == F5{});   // a shared stream is counted by its owner only
  CHECK(lines.empty());
}

// frugal: verifies ISS-465
// A store_record call that throws (here: the debug sink, at the message's end, after its values were counted) leaves the report as it
// was; the next record counts as usual.
TEST_CASE("store_record: a store that throws leaves the BatchReport unchanged", "[extract][fold]") {
  constexpr ColumnDesc cols[] = {kTimes[2], kTimes[3], kTimes[4]};
  SBk sb = time_binding(false, 2);
  const auto prof = zone_profile("America/New_York");
  const TimeParser tp{prof->tz};
  const auto all = [](const BatchReport& r) {
    std::vector<std::int64_t> v;
    for_each_counter(r, [&](std::string_view, std::string_view, std::int64_t x) { v.push_back(x); });
    return v;
  };
  ParsePlanExtractor x{EngineContext(tp)}, y{EngineContext(tp)};
  RecordBatch b{std::span<const ColumnDesc>(cols)}, c{std::span<const ColumnDesc>(cols)};
  BatchReport rep;
  ParsePlanExtractor::StoreCounts n;
  Message m;
  const string ok = anomaly_text("A", "202011010030", "C0", "202011010031", "", {"202011010032"});
  REQUIRE(y.store_record(ok, m, c, sb, kObx, rep, n).error == ParsePlanExtractor::StoreError::none);   // the report holds counts
  const auto before = all(rep);
  const auto parsed = rep.values.parsed;
  REQUIRE(parsed > 0);
  // x's first message: MSH-7 01:50 then OBX-14 01:30 (fold_unresolved, rule 6): the sink throws at the message's end
  x.set_debug_log([](void*, const char*) { throw std::runtime_error("injected"); }, nullptr);
  const string bad = anomaly_text("A", "202011010150", "C1", "", "", {"202011010030"});
  CHECK_THROWS_AS(x.store_record(bad, m, b, sb, kObx, rep, n), std::runtime_error);
  CHECK(all(rep) == before);
  CHECK(b.rows() == 0);   // the record's rows cut back too
  x.set_debug_log(nullptr, nullptr);
  REQUIRE(x.store_record(ok, m, b, sb, kObx, rep, n).error == ParsePlanExtractor::StoreError::none);
  CHECK(rep.values.parsed > parsed);   // counted again
}

// frugal: verifies ISS-416
TEST_CASE("store_record: a versioned binding is checked once per (version, batch_id); a bind or batch change is re-checked") {
  using SB = ParsePlanExtractor::StoreBinding;
  using SE = ParsePlanExtractor::StoreError;
  const string text = msg("2.6", "OBX|1|NM|X^Y||12.5");
  const ColumnDesc cols[] = {kF32[0], kExtras};
  const ColumnDesc wide[] = {kF32[0], kF32[0], kExtras};
  SB sb;
  sb.items = {{kObx, 5, 0, 1}};
  sb.extras_col = 1;
  sb.version = 1;
  sb.batch_id = 1;
  Rig r;
  RecordBatch b{cols}, w{wide};
  ParsePlanExtractor::StoreCounts n;
  const auto put = [&](RecordBatch& x) { return r.ex.store_record(text, r.m, x, sb, ParsePlanExtractor::kNoRowTag, r.rep, n).error; };
  CHECK(put(b) == SE::none);
  CHECK(put(b) == SE::none);   // cached
  // another batch (new id) with a column no item covers: re-checked
  sb.batch_id = 2;
  CHECK(put(w) == SE::binding);
  CHECK(put(w) == SE::binding);   // a failure leaves nothing cached
  sb.batch_id = 1;
  CHECK(put(b) == SE::none);
  // a bind change with a version bump on the cached batch: re-checked (column 1 is covered twice)
  sb.items.push_back({kObx, 5, 1, 1});
  ++sb.version;
  CHECK(put(b) == SE::binding);
  sb.items.pop_back();
  ++sb.version;
  CHECK(put(b) == SE::none);
  CHECK(b.rows() == 4);
}

// frugal: verifies ISS-555
TEST_CASE("store_record: a versioned binding passed with another batch is a new version (core owns the ISS-416 rule)") {
  using SB = ParsePlanExtractor::StoreBinding;
  using SE = ParsePlanExtractor::StoreError;
  const string text = msg("2.6", "OBX|1|NM|X^Y||12.5");
  constexpr ColumnDesc kStr = {"s", HL7C_T_STRING, HL7C_T_STRING, true};
  const ColumnDesc as_text[] = {kStr, kExtras};       // a nullable string column: the item is a text item for this batch
  const ColumnDesc as_plan[] = {kF32[0], kExtras};    // a float column: the same item is a plan item
  const ColumnDesc wide[] = {kF32[0], kF32[0], kExtras};
  SB sb;
  sb.items = {{kObx, 5, 0, 1}};
  sb.extras_col = 1;
  sb.version = 1;
  Rig r;
  RecordBatch t{as_text}, p{as_plan}, w{wide};
  ParsePlanExtractor::StoreCounts n;
  const auto put = [&](RecordBatch& x, std::uint64_t id) {
    sb.batch_id = id;   // the owner names the batch; it does not touch version
    return r.ex.store_record(text, r.m, x, sb, ParsePlanExtractor::kNoRowTag, r.rep, n).error;
  };
  REQUIRE(put(t, 1) == SE::none);
  const std::uint64_t v1 = sb.version;
  REQUIRE(put(t, 1) == SE::none);
  CHECK(sb.version == v1);   // the same batch: the same version (the check is skipped)
  REQUIRE(put(p, 2) == SE::none);   // a second batch: a new version, the binding re-checked and the item re-resolved
  CHECK(sb.version == v1 + 1);
  CHECK(sb.items[0].kind == SB::plan);
  CHECK(cell<float>(p, 0, 0) == 12.5f);   // stored as a number, not through the text item the first batch prepared
  CHECK(put(w, 3) == SE::binding);   // a third batch with an uncovered column: re-checked
  CHECK(sb.version == v1 + 2);
  REQUIRE(put(t, 1) == SE::none);
  CHECK(sb.items[0].kind == SB::text);
  CHECK(t.rows() == 3);
  SB plain = sb;   // version 0: compared every call, never bumped
  plain.version = 0;
  plain.batch_id = 9;
  REQUIRE(r.ex.store_record(text, r.m, p, plain, ParsePlanExtractor::kNoRowTag, r.rep, n).error == SE::none);
  CHECK(plain.version == 0);
}

// frugal: verifies ISS-462
TEST_CASE("store_record: the bind check rejects an item with no column and one whose column range wraps") {
  using SB = ParsePlanExtractor::StoreBinding;
  using SE = ParsePlanExtractor::StoreError;
  constexpr ColumnDesc kI32 = {"i", HL7C_T_INT32, HL7C_T_INT32, false};
  const ColumnDesc cols[] = {kF32[0], kI32, kI32, kI32, kExtras};
  const string text = msg("2.6", "OBX|1|NM|X^Y||12.5");
  for (const auto& [col, ncols] : {std::pair<std::size_t, std::size_t>{1000, 0}, {1, 0}, {2, SIZE_MAX}}) {
    INFO(col << " " << ncols);
    SB sb;
    sb.items = {{kObx, 5, 0, 1}, {0, 0, 1, 1, SB::row_ordinal}, {0, 0, 2, 1, SB::row_ordinal}, {0, 0, 3, 1, SB::row_ordinal}};
    sb.items.push_back({0, 0, col, ncols, SB::row_ordinal});
    sb.extras_col = 4;
    Rig r;
    RecordBatch b{std::span<const ColumnDesc>(cols)};
    ParsePlanExtractor::StoreCounts n;
    const auto s = r.ex.store_record(text, r.m, b, sb, ParsePlanExtractor::kNoRowTag, r.rep, n);
    CHECK(s.error == SE::binding);
    CHECK(b.rows() == 0);
  }
}

// frugal: verifies ISS-310
// frugal: verifies ISS-405
TEST_CASE("store_record: the bind check (gap, overlap, extras, row-metadata type, record_length range) and text-item resolution") {
  using SB = ParsePlanExtractor::StoreBinding;
  using SE = ParsePlanExtractor::StoreError;
  constexpr ColumnDesc kI32 = {"i", HL7C_T_INT32, HL7C_T_INT32, false}, kI64 = {"o", HL7C_T_INT64, HL7C_T_INT64, false};
  constexpr ColumnDesc kStr = {"s", HL7C_T_STRING, HL7C_T_STRING, true};
  const string text = msg("2.6", "OBX|1|NM|X^Y||12.5");
  // value float32 | row_ordinal int32 | record_offset int64 | record_length int32 | extras
  const ColumnDesc cols[] = {kF32[0], kI32, kI64, kI32, kExtras};
  const auto binding = [] {
    SB sb;
    sb.items = {{kObx, 5, 0, 1}, {0, 0, 1, 1, SB::row_ordinal}, {0, 0, 2, 1, SB::record_offset}, {0, 0, 3, 1, SB::record_length}};
    sb.extras_col = 4;
    return sb;
  };
  const auto run = [&](SB sb, std::span<const ColumnDesc> cd, std::string_view t, ParsePlanExtractor::StoreCounts& n) {
    Rig r;
    RecordBatch b{cd};
    const auto s = r.ex.store_record(t, r.m, b, sb, ParsePlanExtractor::kNoRowTag, r.rep, n);
    if (s.error != SE::none) CHECK(b.rows() == 0);
    return s;
  };
  ParsePlanExtractor::StoreCounts n;
  SECTION("ok: one row, counted") {
    const auto s = run(binding(), cols, text, n);
    CHECK(s.error == SE::none);
    CHECK(n.records == 1);
    CHECK(n.rows == 1);
    CHECK(n.typed == 1);
  }
  SECTION("column gap") {
    SB sb = binding();
    sb.items.erase(sb.items.begin() + 1);   // column 1 uncovered
    const auto s = run(sb, cols, text, n);
    CHECK(s.error == SE::binding);
    CHECK(s.pos == 1);
  }
  SECTION("overlap") {
    SB sb = binding();
    sb.items[0].ncols = 2;   // columns 0..1, and row_ordinal binds 1 again
    const auto s = run(sb, cols, text, n);
    CHECK(s.error == SE::binding);
    CHECK(s.pos == 1);
  }
  SECTION("out of range") {
    SB sb = binding();
    sb.items[3].col = 7;
    CHECK(run(sb, cols, text, n).pos == 7);
  }
  // kNoExtras (ISS-405): every column must be an item's; the batch without an extras column stores
  SECTION("no extras column, or one of another type") {
    SB sb = binding();
    sb.extras_col = SB::kNoExtras;
    auto s = run(sb, cols, text, n);
    CHECK(s.error == SE::binding);
    CHECK(s.pos == 4);   // the extras-typed column is then a gap
    const ColumnDesc no_extras[] = {kF32[0], kI32, kI64, kI32};
    s = run(sb, no_extras, text, n);
    CHECK(s.error == SE::none);
    CHECK(n.rows == 1);
    sb = binding();
    sb.extras_col = 3;
    s = run(sb, cols, text, n);
    CHECK(s.error == SE::binding);
    CHECK(s.pos == 3);
  }
  SECTION("wrong row-metadata type") {
    const ColumnDesc ord64[] = {kF32[0], kI64, kI64, kI32, kExtras};
    auto s = run(binding(), ord64, text, n);
    CHECK(s.error == SE::binding);
    CHECK(s.pos == 1);
    const ColumnDesc off32[] = {kF32[0], kI32, kI32, kI32, kExtras};
    s = run(binding(), off32, text, n);
    CHECK(s.error == SE::binding);
    CHECK(s.pos == 2);
  }
  SECTION("record_length range: text above INT32_MAX with record_length bound, before the text is read") {
    const std::size_t big = static_cast<std::size_t>(std::numeric_limits<std::int32_t>::max()) + 1;
    const auto s = run(binding(), cols, std::string_view(text.data(), big), n);   // never dereferenced past text: the check comes first
    CHECK(s.error == SE::length_range);
    CHECK(n.records == 0);
  }
  SECTION("parse error: its byte offset, nothing counted") {
    const auto s = run(binding(), cols, "not hl7", n);
    CHECK(s.error == SE::parse);
    CHECK(n.records == 0);
  }
  SECTION("text-item resolution: a plan item (ncols 1) on a nullable string column becomes text, back to plan on another column") {
    Rig r;
    SB sb;
    sb.items = {{kObx, 3, 0, 1}};
    sb.extras_col = 1;
    const ColumnDesc sx[] = {kStr, kExtras};
    RecordBatch b{std::span<const ColumnDesc>(sx)};
    REQUIRE(r.ex.store_record(text, r.m, b, sb, ParsePlanExtractor::kNoRowTag, r.rep, n).error == SE::none);
    CHECK(sb.items[0].kind == SB::text);
    CHECK(b.column(0).offsets[1] - b.column(0).offsets[0] == 3);   // "X^Y" whole
    RecordBatch f{std::span<const ColumnDesc>(kF32X)};
    REQUIRE(r.ex.store_record(text, r.m, f, sb, ParsePlanExtractor::kNoRowTag, r.rep, n).error == SE::none);
    CHECK(sb.items[0].kind == SB::plan);
  }
  SECTION("row mode: one row per row_tag segment") {
    const string two = msg("2.6", "OBX|1|NM|X^Y||12.5\rOBX|2|NM|X^Y||3");
    CHECK(run(binding(), cols, two, n).error == SE::none);
    CHECK(n.rows == 1);
    Rig r;
    SB sb = binding();
    RecordBatch b{std::span<const ColumnDesc>(cols)};
    ParsePlanExtractor::StoreCounts m;
    REQUIRE(r.ex.store_record(two, r.m, b, sb, kObx, r.rep, m).error == SE::none);
    CHECK(m.rows == 2);
    CHECK(b.rows() == 2);
  }
}

namespace {
std::vector<string> site_msgs() {
  std::vector<string> v;
  for (const char* f : {"vitals", "alarm", "waveform", "adt"}) v.push_back(golden::slurp(string(HL7CORE_FIXTURES_DIR) + "/" + f + ".hl7"));
  v.push_back("XYZ|nope");   // message_error (parse)
  v.push_back("MSH|^~\\&|A|F|R|R|20240102030405-0500||ORM^O01|C2|P|2.6\rPV1|1|I|EUH-4TN-T434\r"
              "OBR|1||X|182777000^monitoring of patient^SCT\rOBX|1|NM|1^HR^MDC||72\r");   // message_unrouted
  v.push_back("MSH|^~\\&|A|F|R|R|20240102030405-0500||ORU^R01|C3|P|2.6\rPV1|1|I|EUH-4TN-T434\r"
              "OBR|1||X|182777000^monitoring of patient^SCT\rOBX|1|NM|1^HR^MDC||72\r");   // no PID: dropped_no_pid
  return v;
}
string counters_text(const SessionReport& r, const Site& p) {
  string s;
  for_each_counter(r, p, [&s](const char* g, std::string_view k, std::int64_t v) { s += string(g) + "." + string(k) + "=" + std::to_string(v) + ";"; });
  return s;
}
}  // namespace

// frugal: verifies ISS-358
TEST_CASE("site extractor: named outputs resolve (the error carries the index), write only those, and count as a Session",
          "[extract][site][iss358]") {
  const LoadResult lr = load_site(golden::slurp(string(HL7CORE_PROFILES_DIR) + "/sites/emory.profile.json"));
  REQUIRE(lr.ok());
  const auto idx_of = [&](std::vector<string> names) -> std::size_t {
    ParsePlanExtractor x{EngineContext()};
    try {
      x.open_site(lr.site, names);
    } catch (const ParsePlanExtractor::SiteOutputError& e) {
      return e.index;
    }
    return 999;
  };
  CHECK(idx_of({"vitals", "nope"}) == 1);
  CHECK(idx_of({"vitals", "alarm", "vitals"}) == 2);
  CHECK(idx_of({"adt"}) == 0);   // the adt kind is not an output name: adt_event is

  {  // no names: every output in take() order, with its record
    ParsePlanExtractor x{EngineContext()};
    x.open_site(lr.site, std::span<const string>());
    std::vector<string> want = x.site_bed_names();
    for (const SessionFixedOutput& f : SessionOutputs::fixed()) want.emplace_back(f.name);
    const auto& outs = x.site_outputs();
    REQUIRE(outs.size() == want.size());
    for (std::size_t i = 0; i < want.size(); ++i) CHECK(outs[i].name == want[i]);
    CHECK(outs.back().record == static_cast<int>(HL7C_RECORD_MESSAGE_ERROR));
    CHECK(outs[outs.size() - 4].record == static_cast<int>(HL7C_RECORD_ADT_EVENT));
  }

  struct Case {
    std::vector<string> names;
    SessionOptions opt;   // the Session the extractor must match
  };
  std::vector<Case> cases;
  cases.push_back({{"visit_to_bed", "vitals", "message_error"}, [] { SessionOptions o; o.kinds = {"vitals"}; o.adt = false; return o; }()});
  cases.push_back({{"adt_event"}, [] { SessionOptions o; o.no_bed = true; o.visit_to_bed = false; return o; }()});   // no bed kind
  cases.push_back({{"message_unrouted", "alarm", "waveform", "adt_event", "visit_to_bed"},
                   [] { SessionOptions o; o.kinds = {"alarm", "waveform"}; return o; }()});
  for (const Case& c : cases) {
    INFO(c.names[0]);
    const auto msgs = site_msgs();
    Session ref(lr.site, c.opt);
    ParsePlanExtractor x{EngineContext()};
    x.open_site(lr.site, c.names);
    std::vector<RecordBatch> mine;
    for (const auto& o : x.site_outputs()) mine.emplace_back(o.record);
    std::vector<RecordBatch*> ptrs;
    for (RecordBatch& b : mine) ptrs.push_back(&b);
    std::int64_t off = 0;
    for (const string& m : msgs) {
      const Session::Outcome a = ref.add(m, off), b = x.store_named_outputs(m, off, ptrs);
      CHECK((a.kind == b.kind && a.err == b.err && a.rows == b.rows && a.control_id == b.control_id && a.visit_to_bed == b.visit_to_bed &&
             a.warn == b.warn));
      off += 100;
    }
    CHECK(counters_text(ref.report(), ref.site()) == counters_text(x.site_report(), x.site()));
    const SessionOutputs& ro = ref.outputs();
    for (std::size_t i = 0; i < mine.size(); ++i) {   // each named output equals the Session's batch of that name
      const string& name = x.site_outputs()[i].name;
      const RecordBatch* want = nullptr;
      for (std::size_t k = 0; k < ro.bed_kinds.size(); ++k)
        if (ro.bed_kinds[k] == name) want = &ro.bed[k];
      for (const SessionFixedOutput& f : SessionOutputs::fixed())
        if (name == f.name) want = &(ro.*f.batch);
      REQUIRE(want);
      string a, b;
      write_canonical(*want, a);
      write_canonical(mine[i], b);
      CHECK(a == b);
    }
    // a wrong count or record
    std::vector<RecordBatch*> fewer(ptrs.begin(), ptrs.end() - 1);
    CHECK_THROWS_AS(x.store_named_outputs(msgs[0], 0, fewer), std::invalid_argument);
    RecordBatch other(static_cast<int>(mine[0].kind() == HL7C_RECORD_ALARM ? HL7C_RECORD_ADT_EVENT : HL7C_RECORD_ALARM));
    std::vector<RecordBatch*> wrong = ptrs;
    wrong[0] = &other;
    CHECK_THROWS_AS(x.store_named_outputs(msgs[0], 0, wrong), std::invalid_argument);
  }
}

// frugal: verifies ISS-468
// Every site output batch the extractor wrote (runs open on the last one, the others parked) is destroyed, then new batches (on the heap,
// or in the same storage, so at the same addresses) are written by the same extractor: the destroyed batches are never read (ASan), and
// the new batches equal those of an extractor that wrote the same messages into batches that stayed alive.
TEST_CASE("site extractor: batches freed while runs are open on them (last or parked) are never read; new batches reopen", "[extract][site][iss468]") {
  const LoadResult lr = load_site(golden::slurp(string(HL7CORE_PROFILES_DIR) + "/sites/emory.profile.json"));
  REQUIRE(lr.ok());
  const auto msgs = site_msgs();
  const auto round = [&](ParsePlanExtractor& x, const std::vector<RecordBatch*>& ptrs) {
    std::int64_t off = 0;
    for (int r = 0; r < 3; ++r)   // a batch's first call appends; the later ones open, park and reopen runs
      for (const string& m : msgs) (void)x.store_named_outputs(m, off += 100, ptrs);
  };
  for (const bool same_addr : {false, true}) {
    INFO("same address " << same_addr);
    ParsePlanExtractor x{EngineContext()}, y{EngineContext()};
    x.open_site(lr.site, std::span<const string>());
    y.open_site(lr.site, std::span<const string>());
    const auto& outs = x.site_outputs();
    std::vector<std::unique_ptr<RecordBatch>> heap;
    std::vector<std::optional<RecordBatch>> slots(outs.size());
    std::vector<RecordBatch*> ptrs;
    const auto make = [&] {
      heap.clear();   // the old batches (if any) are freed here, or destroyed in place below
      ptrs.clear();
      for (std::size_t i = 0; i < outs.size(); ++i) {
        if (same_addr) {
          slots[i].reset();
          slots[i].emplace(outs[i].record);
          ptrs.push_back(&*slots[i]);
        } else {
          heap.push_back(std::make_unique<RecordBatch>(outs[i].record));
          ptrs.push_back(heap.back().get());
        }
      }
    };
    make();
    const std::vector<RecordBatch*> old = ptrs;
    round(x, ptrs);
    make();
    if (same_addr) REQUIRE(ptrs == old);
    round(x, ptrs);
    std::vector<RecordBatch> ra, rb;   // y: the same calls, its batches alive throughout
    for (const auto& o : y.site_outputs()) ra.emplace_back(o.record), rb.emplace_back(o.record);
    std::vector<RecordBatch*> pa, pb;
    for (std::size_t i = 0; i < ra.size(); ++i) pa.push_back(&ra[i]), pb.push_back(&rb[i]);
    round(y, pa);
    round(y, pb);
    std::size_t rows = 0;
    for (std::size_t i = 0; i < outs.size(); ++i) {
      INFO(outs[i].name);
      string a, b;
      write_canonical(rb[i], a);
      write_canonical(*ptrs[i], b);
      CHECK(a == b);
      rows += static_cast<std::size_t>(rb[i].rows());
    }
    CHECK(rows > 0);
  }
}

// ---- ISS-438: the extras write path keeps every byte ----
namespace {

// A synthetic ORU of n OBR / OBX / NTE groups (the shape of the hl7-2-large benchmark message): many extras per message.
string large_oru(int n) {
  string t = "MSH|^~\\&|LAB|FAC|APP|FAC|20240102030405||ORU^R01^ORU_R01|C1|P|2.6\rPID|1||ID1^^^FAC^MR||DOE^J||19800203|F\r";
  for (int i = 1; i <= n; ++i) {
    const string k = std::to_string(i);
    t += "OBR|" + k + "|P" + k + "|F" + k + "|CODE" + k + "^Test " + k + "^L|||20240102030405|||||||||||||||20240102030500||LAB|F\r";
    t += "OBX|" + k + "|NM|C" + k + "^Name^L|1|" + std::to_string(i * 7 % 500) + "." + std::to_string(i % 10) + "|mg/dL^mg/dL|1-9|N|||F|||20240102030405\r";
    t += "NTE|" + k + "|L|comment " + k + "~second " + k + "\r";
  }
  return t;
}

// The extras column rebuilt entry by entry through list_push_extra (the appender) equals the stored column byte for byte.
void same_as_appender(const RecordBatch& b, std::size_t col) {
  const ColumnDesc d[] = {kExtras};
  RecordBatch ref{std::span<const ColumnDesc>(d)};
  for (std::size_t row = 0; row < static_cast<std::size_t>(b.rows()); ++row) {
    for (const Ex& e : extras_of(b, col, row)) ref.list_push_extra(0, e.seg, e.set, e.field, e.rep, e.comp, e.sub, e.raw);
    ref.end_list(0);
    ref.end_row();
  }
  const Column &x = b.column(col), &y = ref.column(0);
  CHECK(x.length == y.length);
  CHECK(x.offsets == y.offsets);
  REQUIRE(x.children.size() == y.children.size());
  for (std::size_t k = 0; k < x.children.size(); ++k) {
    INFO("child " << k);
    CHECK(x.children[k].length == y.children[k].length);
    CHECK(x.children[k].data == y.children[k].data);
    CHECK(x.children[k].offsets == y.children[k].offsets);
    CHECK(x.children[k].validity == y.children[k].validity);
  }
}

// Every record through store_message (one row each) and store_rows (OBX rows), untrusted and trusted text, each mode into one batch
// (the buffers grow across records); the bench --c-store binding (OBX-5 float, MSH-7 dt, extras). The digest of all four canonical batches.
std::uint64_t extras_digest(const std::vector<string>& recs) {
  constexpr ColumnDesc cols[] = {kF32[0], kDt[0], kDt[1], kDt[2], kExtras};
  ParsePlanExtractor::StoreBinding sb;
  sb.items = {{kObx, 5, 0, 1}, {segment_tag("MSH"), 7, 1, 3}};
  sb.extras_col = 4;
  string canon;
  for (const bool trusted : {false, true})
    for (const bool rows : {false, true}) {
      Rig r;
      r.ex.set_trusted_text(trusted);
      RecordBatch b{std::span<const ColumnDesc>(cols)};
      for (const string& t : recs) {
        if (!parse(t, r.m).ok()) continue;
        r.ex.begin(r.m);
        if (rows) {
          r.ex.store_rows(r.m, b, sb, kObx, r.rep);
        } else {
          r.ex.store_message(r.m, b, sb, r.rep);
          b.end_row();
        }
      }
      same_as_appender(b, 4);
      write_canonical(b, canon);
    }
  return fnv1a64(canon);
}

// The same stores without an extras column (kNoExtras: the field program).
std::uint64_t noextras_digest(const std::vector<string>& recs) {
  constexpr ColumnDesc cols[] = {kF32[0], kDt[0], kDt[1], kDt[2]};
  ParsePlanExtractor::StoreBinding sb;
  sb.items = {{kObx, 5, 0, 1}, {segment_tag("MSH"), 7, 1, 3}};
  sb.extras_col = ParsePlanExtractor::StoreBinding::kNoExtras;
  string canon;
  for (const bool rows : {false, true}) {
    Rig r;
    RecordBatch b{std::span<const ColumnDesc>(cols)};
    for (const string& t : recs) {
      if (!parse(t, r.m).ok()) continue;
      r.ex.begin(r.m);
      if (rows) {
        r.ex.store_rows(r.m, b, sb, kObx, r.rep);
      } else {
        r.ex.store_message(r.m, b, sb, r.rep);
        b.end_row();
      }
    }
    write_canonical(b, canon);
  }
  return fnv1a64(canon);
}

}  // namespace

// frugal: verifies ISS-438
// frugal: verifies ISS-481  large: each NTE is a buffered OBX row's child with nothing bound; its fields go straight into the row
// buffer (unbound_buffered), not through store_segment: the digest is unchanged
TEST_CASE("store: extras of the fixtures equal the appender path and the digests before the inline extras writer") {
  struct Gold {
    const char* name;
    std::uint64_t digest;
  };
  // fnv1a64 of the canonical batches, recorded at 944f12d (before ISS-438): the store output must not change
  constexpr Gold kGold[] = {{"adt.hl7", 0x418ca36e7ae87dfdull},      {"alarm.hl7", 0xb2c2bd1ccd6cf75dull},
                            {"corpus_crlf.hl7", 0xf9604eb2b8e1d1d5ull}, {"corpus_lf.hl7", 0xf9604eb2b8e1d1d5ull},
                            {"lab.hl7", 0x2d443df22194897dull},      {"repeats.hl7", 0xbe9db75f4a9dc429ull},
                            {"vitals.hl7", 0xc7f926839dc8ab2dull},   {"waveform.hl7", 0x5fd27eb3fc79a95dull},
                            {"large", 0x234f2c5d65239a11ull}};   // ISS-442: large's NTEs now in their OBX's row (was 0x11fedff6a1e223ed)
  for (const Gold& g : kGold) {
    INFO(g.name);
    const std::vector<string> recs = string(g.name) == "large" ? std::vector<string>{large_oru(200), large_oru(3), large_oru(200)}
                                                                : testutil::fixture_records(g.name);
    CHECK(extras_digest(recs) == g.digest);
  }
}

// frugal: verifies ISS-438
TEST_CASE("store: no extras column, the fixtures' cells equal the digests before the inline extras writer") {
  struct Gold {
    const char* name;
    std::uint64_t digest;
  };
  // fnv1a64 of the canonical batches, recorded at 944f12d (before ISS-438)
  constexpr Gold kGold[] = {{"adt.hl7", 0x330dce518a442279ull},      {"alarm.hl7", 0x330dce518a442279ull},
                            {"corpus_crlf.hl7", 0x28b72ea244510736ull}, {"corpus_lf.hl7", 0x28b72ea244510736ull},
                            {"lab.hl7", 0x3d1192e9d49ad0aaull},      {"repeats.hl7", 0x746b6fb0ca6218daull},
                            {"vitals.hl7", 0xc61b7ba18859e565ull},   {"waveform.hl7", 0x330dce518a442279ull},
                            {"large", 0x86932ce599062c18ull}};
  for (const Gold& g : kGold) {
    INFO(g.name);
    const std::vector<string> recs = string(g.name) == "large" ? std::vector<string>{large_oru(200), large_oru(3), large_oru(200)}
                                                                : testutil::fixture_records(g.name);
    CHECK(noextras_digest(recs) == g.digest);
  }
}

// frugal: verifies ISS-300
// A g1 stream after a large call: each one-message batch reuses the large batch's buffers (reserve_like, as the pool does), so the
// store opens runs on the empty batch, sized to this call's rows: after the call every run column holds exactly its rows (validity,
// fixed slots, offsets), no buffer was reallocated, and the cells and trimmed buffers equal append mode. A batch without room for
// the call's rows stays in append mode.
TEST_CASE("open runs sized to the call: a g1 stream after a large call opens, zeroes and trims only each call's rows", "[extract][iss300]") {
  constexpr std::uint32_t kObrT = segment_tag("OBR");
  constexpr ColumnDesc cols[] = {{"pid3", HL7C_T_STRING, HL7C_T_STRING, true}, {"obr4", HL7C_T_STRING, HL7C_T_STRING, true},
                                 {"obx3", HL7C_T_STRING, HL7C_T_STRING, true}, {"value", HL7C_T_FLOAT32, HL7C_T_FLOAT32, true},
                                 {"row_fill", HL7C_T_INT32, HL7C_T_INT32, true}};
  const std::span<const ColumnDesc> cs(cols);
  SBk sb;
  sb.items = {{.tag = kPid, .field = 3, .col = 0, .ncols = 1, .kind = SBk::text, .scope = SBk::message},
              {.tag = kObrT, .field = 4, .col = 1, .ncols = 1, .kind = SBk::text, .scope = SBk::parent},
              {.tag = kObx, .field = 3, .col = 2, .ncols = 1, .kind = SBk::text},
              {.tag = kObx, .field = 5, .col = 3, .ncols = 1},
              {.col = 4, .ncols = 1, .kind = SBk::fill}};
  sb.extras_col = SBk::kNoExtras;
  sb.store_unbound = false;
  // message i: obxs OBX rows in two groups
  const auto message = [](int i, int obxs) {
    string t = "MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|" + std::to_string(i) + "|P|2.6\rPID|1||P" + std::to_string(i) +
               "||Doe^J\rOBR|1|||P^X";
    for (int k = 0; k < obxs; ++k) {
      if (k == obxs / 2) t += "\rOBR|2|||\"\"";
      t += "\rOBX|" + std::to_string(k + 1) + "|NM|" + (k % 3 ? "C" + std::to_string(k) : "\"\"") + "||" + (k % 4 ? std::to_string(k) + ".5" : "");
    }
    return t;
  };
  const auto prof = utc_profile();
  TimeParser tp{prof->tz};
  using RR = ParsePlanExtractor::RowRef;
  const auto store = [&](ParsePlanExtractor& e, RecordBatch& b, const string& t, BatchReport& rep) {
    Message m;
    REQUIRE(parse(t, m).ok());
    std::vector<RR> rows;
    std::size_t parent = ParsePlanExtractor::kNoSegment;
    for (std::size_t s = 0; s < m.segment_count(); ++s) {
      if (m.tag(s) == kObrT) parent = s;
      else if (m.tag(s) == kObx) rows.push_back({s, parent});
    }
    e.store_rows(m, b, sb, rows, rep, 0, ParsePlanExtractor::ScopeFill([&b](std::size_t, std::size_t seg) {
      b.append_i32(4, static_cast<std::int32_t>(seg));
    }));
    return rows.size();
  };
  ParsePlanExtractor er{EngineContext(tp)}, ea{EngineContext(tp)};
  BatchReport rr, ra;
  RecordBatch big{cs};   // the stream's large call: its buffers are the high-water mark
  store(er, big, message(0, 200), rr);
  store(er, big, message(0, 200), rr);   // a second call: runs open (the first went to the append view)
  big.trim_runs();
  for (int i = 1; i < 12; ++i) {
    INFO("message " << i);
    const string t = message(i, 1 + i % 4);
    RecordBatch a{cs}, r{cs};
    r.reserve_like(big);
    std::size_t vcap[std::size(cols)], dcap[std::size(cols)], ocap[std::size(cols)];
    for (std::size_t c = 0; c < std::size(cols); ++c)
      vcap[c] = r.column(c).validity.capacity(), dcap[c] = r.column(c).data.capacity(), ocap[c] = r.column(c).offsets.capacity();
    const std::size_t n = store(er, r, t, rr);
    store(ea, a, t, ra);
    CHECK(a.run_token() == 0);   // a new batch without room: append mode
    CHECK(r.run_token() != 0);   // with room: runs open from the first call, left open
    CHECK(er.row_program_used());
    REQUIRE(r.rows() == static_cast<std::int64_t>(n));
    for (std::size_t c = 0; c < 4; ++c) {   // the run columns (row_fill is appended)
      INFO(cols[c].name);
      const Column& col = r.column(c);
      CHECK(col.validity.size() == (n + 7) / 8);   // this call's rows, not the high-water capacity
      if (is_varlen(col.desc.type)) CHECK(col.offsets.size() == n + 1);
      else CHECK(col.data.size() == n * fixed_width(col.desc.type));
    }
    for (std::size_t c = 0; c < std::size(cols); ++c) CHECK(same_cells(a.column(c), r.column(c)));
    r.trim_runs();
    check_closed(r);
    for (std::size_t c = 0; c < std::size(cols); ++c) {
      INFO(cols[c].name);
      CHECK(a.column(c).validity == r.column(c).validity);
      CHECK(a.column(c).offsets == r.column(c).offsets);
      CHECK(a.column(c).data == r.column(c).data);
      CHECK(r.column(c).validity.capacity() == vcap[c]);   // reused, never reallocated
      CHECK(r.column(c).data.capacity() == dcap[c]);
      CHECK(r.column(c).offsets.capacity() == ocap[c]);
    }
  }
  RecordBatch s{cs, ReserveHint{2, 8, 0}};   // room for 2 rows, the call has 4: append mode
  store(er, s, message(3, 4), rr);
  CHECK(s.run_token() == 0);
  CHECK_FALSE(er.row_program_used());
}
