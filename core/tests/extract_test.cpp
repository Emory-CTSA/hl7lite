// End-to-end tests of the extract layer (P6b): small hand-made HL7 2.3 and 2.6 messages (no PHI) -> router plan -> engines -> typed
// appenders -> batch columns, with the counters in BatchReport. The tests build their own column tables; the shipped kinds gain no column.
#include <catch2/catch_test_macros.hpp>

#include <cmath>
#include <cstring>
#include <limits>
#include <string>
#include <vector>

#include "hl7core/batch.hpp"
#include "hl7core/extract.hpp"
#include "hl7core/message.hpp"
#include "hl7core/profile.hpp"
#include "hl7core/recipe.hpp"
#include "hl7core/time.hpp"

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
constexpr ColumnDesc kList[] = {{"samples", HL7C_T_LIST, HL7C_T_FLOAT32, false}};
constexpr ColumnDesc kDt[] = {{"t", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true}, {"p", HL7C_T_UINT8, HL7C_T_UINT8, true},
                              {"z", HL7C_T_INT16, HL7C_T_INT16, true}};
constexpr ColumnDesc kCmp[] = {{"op", HL7C_T_UINT8, HL7C_T_UINT8, true}, {"n1", HL7C_T_FLOAT32, HL7C_T_FLOAT32, true},
                               {"n2", HL7C_T_FLOAT32, HL7C_T_FLOAT32, true}};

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

std::shared_ptr<const Profile> utc_profile() {
  const LoadResult lr = load_profile(R"({"profile_format":1,"name":"t","tz":{"zone":"UTC"}})");
  REQUIRE(lr.ok());
  return lr.profile;
}

struct Rig {
  std::shared_ptr<const Profile> prof = utc_profile();
  TimeParser tp{*prof};
  EngineContext ctx{tp};
  PlanExtractor ex{ctx};
  Message m;
  string text;
  BatchReport rep;
  void load(const string& t) {
    text = t;
    REQUIRE(parse(text, m).ok());
    ex.begin(m);
  }
  // one binding of the given columns for (segment tag, field); the segment is the first with that tag
  std::size_t put(std::uint32_t tag, unsigned field, RecordBatch& b, std::size_t ncols, PlanRef forced = {}) {
    for (std::size_t i = 0; i < m.segment_count(); ++i) {
      if (!m.is_segment(i, tag)) continue;
      const PlanRef p = forced.n ? forced : ex.plan(m, i, field);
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
    CHECK(r.rep.rounded == 1);
    CHECK(r.rep.too_wide == 0);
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
  CHECK(rep.too_wide == 1);
  CHECK(rep.error);
  CHECK(rep.first_too_wide_index == 7);
  CHECK(rep.first_too_wide_pos == 42);
}

// frugal: verifies REQ-064
TEST_CASE("extract: SN -> cmp group when the binding has one; otherwise the first number fills a float column and cmp is undecoded") {
  Rig r;
  r.load(msg("2.6", "OBX|1|SN|X||>=^2^-^3"));
  RecordBatch b{std::span<const ColumnDesc>(kCmp)};
  CHECK(r.put(kObx, 5, b, 3) == 1);
  CHECK(cell<std::uint8_t>(b, 0, 0) == static_cast<std::uint8_t>(CmpOp::ge));
  CHECK(cell<float>(b, 1, 0) == 2.0f);
  CHECK(cell<float>(b, 2, 0) == 3.0f);
  CHECK(r.rep.undecoded == 0);
  RecordBatch v{std::span<const ColumnDesc>(kF32)};
  CHECK(r.put(kObx, 5, v, 1) == 1);
  CHECK(cell<float>(v, 0, 0) == 2.0f);
  CHECK(r.rep.undecoded == 2);   // the comparator (no cmp group) and SN.4 (no second float column)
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
    CHECK(r.rep.bad == 1);
  }
}

// frugal: verifies REQ-064
TEST_CASE("extract: money PV1-47 routes to the double plan; without a float64 column it is counted undecoded and not stored") {
  for (const char* ver : {"2.3", "2.6"}) {
    Rig r;
    r.load(msg(ver, "OBX|1|NM|X||1"));
    std::size_t pv1 = 0;
    for (; pv1 < r.m.segment_count(); ++pv1)
      if (r.m.is_segment(pv1, kPv1)) break;
    const PlanRef p = r.ex.plan(r.m, pv1, 47);
    REQUIRE(p.n == 1);
    CHECK(RoutingTable::builtin().plan_name(p.id) == "nm_f64");
    RecordBatch d{std::span<const ColumnDesc>(kF64)};
    CHECK(r.put(kPv1, 47, d, 1) == 1);
    CHECK(cell<double>(d, 0, 0) == 1234.5);
    RecordBatch f{std::span<const ColumnDesc>(kF32)};   // a float32 column must not take a double
    CHECK(r.put(kPv1, 47, f, 1) == 0);
    CHECK_FALSE(valid(f, 0, 0));
    CHECK(r.rep.undecoded == 1);
  }
}

// frugal: verifies REQ-055
TEST_CASE("extract: a value_rules plan overrides the type plan (Resolver::plan_for), via the same put") {
  const string doc = R"j({"profile_format":1,"name":"t","value_rules":[
    {"id":"wide","plan":"nm_f64","tests":[{"field":"OBX.3","when":{"c1":"BIG"}}]}]})j";
  LoadResult lr = load_profile(doc);
  REQUIRE(lr.ok());
  HookRegistry hooks;
  Resolver res(lr.profile, hooks, 4);
  Rig r;
  r.load(msg("2.6", "OBX|1|NM|BIG||123456789012.25"));
  std::size_t obx = 0;
  for (; obx < r.m.segment_count(); ++obx)
    if (r.m.is_segment(obx, kObx)) break;
  const PlanRef ruled = res.plan_for(r.m, obx, 5), typed = r.ex.plan(r.m, obx, 5);
  CHECK(RoutingTable::builtin().plan_name(ruled.id) == "nm_f64");
  CHECK(RoutingTable::builtin().plan_name(typed.id) == "nm_f32");
  RecordBatch b{std::span<const ColumnDesc>(kF64)};
  CHECK(r.put(kObx, 5, b, 1, ruled) == 1);
  CHECK(cell<double>(b, 0, 0) == 123456789012.25);   // exact in a double, which float32 would round
  CHECK(r.rep.too_wide == 0);
}

// ---- P6c: store everything (undecoded values go to the extras column as raw text; decoded ones are not duplicated) ----

namespace {

constexpr ColumnDesc kExtras = {"ex", HL7C_T_EXTRAS, HL7C_T_EXTRAS, false};
// OBX.5 -> f32 (col 0), PV1.47 money -> f32 (col 1, no double column), MSH.7 -> dt (cols 2..4), extras (col 5)
constexpr ColumnDesc kAll[] = {kF32[0], {"m", HL7C_T_FLOAT32, HL7C_T_FLOAT32, true}, kDt[0], kDt[1], kDt[2], kExtras};
constexpr ColumnDesc kF32X[] = {kF32[0], kExtras};
constexpr ColumnDesc kF64X[] = {kF64[0], kExtras};
constexpr ColumnDesc kCmpX[] = {kCmp[0], kCmp[1], kCmp[2], kExtras};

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
  PlanExtractor::StoreResult res;
  std::vector<Ex> ex;
};
// One row: the message through store_message into a batch of `cols` (the last column is the extras column).
Stored store(Rig& r, const string& text, std::span<const ColumnDesc> cols, std::vector<PlanExtractor::StoreBinding::Item> items, RecordBatch& b) {
  r.load(text);
  PlanExtractor::StoreBinding sb;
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
    const Stored s = store(r, text, kAll, {{kObx, 5, 0, 1}, {kPv1, 47, 1, 1}, {segment_tag("MSH"), 7, 2, 3}}, b);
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
    CHECK(r.rep.bad == 0);
  }
}

// frugal: verifies REQ-055
TEST_CASE("store: bad token and a second repetition of a scalar target are kept as raw text at their position") {
  for (const char* ver : {"2.3", "2.6"}) {
    INFO(ver);
    Rig r;
    RecordBatch b{std::span<const ColumnDesc>(kF32X)};
    const Stored s = store(r, msg(ver, "OBX|1|NM|X||5~x~7"), kF32X, {{kObx, 5, 0, 1}}, b);
    CHECK(cell<float>(b, 0, 0) == 5.0f);
    const auto e = at(s.ex, "OBX", 1, 5);
    REQUIRE(e.size() == 2);
    CHECK((e[0].raw == "x" && e[0].rep == 1 && e[0].comp == 0 && e[0].sub == -1));
    CHECK((e[1].raw == "7" && e[1].rep == 2 && e[1].comp == 0 && e[1].sub == -1));
    CHECK(r.rep.bad == 1);   // the counter is unchanged by keeping the text
    // a single bad token is the whole field
    RecordBatch c{std::span<const ColumnDesc>(kF32X)};
    Rig r2;
    const Stored t = store(r2, msg(ver, "OBX|1|NM|X||12abc"), kF32X, {{kObx, 5, 0, 1}}, c);
    CHECK_FALSE(valid(c, 0, 0));
    const auto g = at(t.ex, "OBX", 1, 5);
    REQUIRE(g.size() == 1);
    CHECK((g[0].raw == "12abc" && g[0].rep == -1 && g[0].comp == -1 && g[0].sub == -1));
    CHECK(r2.rep.bad == 1);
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
    REQUIRE_NOTHROW(s = store(r, text, kF32X, {{kObx, 5, 0, 1}}, b));
    const auto e1 = at(s.ex, "Z\\xFFZ", 1, 1);
    REQUIRE(e1.size() == 1);
    CHECK(e1[0].raw == "a^b");
    const auto e2 = at(s.ex, "Z\\xFFZ", 1, 2);
    REQUIRE(e2.size() == 1);
    CHECK(e2[0].raw == "c");
    CHECK(r.rep.escaped_names == 1);
  }
}

// frugal: verifies REQ-064
TEST_CASE("store: money with a double column is typed and not duplicated; SN keeps what has no column; CQ units stay text") {
  for (const char* ver : {"2.3", "2.6"}) {
    INFO(ver);
    Rig r;
    RecordBatch d{std::span<const ColumnDesc>(kF64X)};
    const Stored m = store(r, msg(ver, "OBX|1|NM|X||1"), kF64X, {{kPv1, 47, 0, 1}}, d);
    CHECK(cell<double>(d, 0, 0) == 1234.5);
    CHECK(at(m.ex, "PV1", 1, 47).empty());
    // SN with only a float32 column: SN.2 typed; the comparator, the separator and SN.4 are text
    Rig r2;
    RecordBatch f{std::span<const ColumnDesc>(kF32X)};
    const Stored sn = store(r2, msg(ver, "OBX|1|SN|X||>=^2^-^3"), kF32X, {{kObx, 5, 0, 1}}, f);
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
    // with a cmp group the same field leaves nothing for extras except the separator
    Rig r3;
    RecordBatch c{std::span<const ColumnDesc>(kCmpX)};
    const Stored sc = store(r3, msg(ver, "OBX|1|SN|X||>=^2^-^3"), kCmpX, {{kObx, 5, 0, 3}}, c);
    CHECK(cell<std::uint8_t>(c, 0, 0) == static_cast<std::uint8_t>(CmpOp::ge));
    CHECK(cell<float>(c, 1, 0) == 2.0f);
    CHECK(cell<float>(c, 2, 0) == 3.0f);
    const auto k = at(sc.ex, "OBX", 1, 5);
    REQUIRE(k.size() == 1);
    CHECK((k[0].raw == "-" && k[0].rep == 0 && k[0].comp == 2 && k[0].sub == -1));
    // CQ.1 typed, CQ.2 (units) text
    Rig r4;
    RecordBatch q{std::span<const ColumnDesc>(kF32X)};
    const Stored cq = store(r4, msg(ver, "OBX|1|CQ|X||12.5^mg"), kF32X, {{kObx, 5, 0, 1}}, q);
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
    const Stored s = store(r, msg(ver, "OBX|1|CQ|X||12.5^mg&x~3^ml") + "ZXY|1|a^b\r", kF32X, {{kObx, 5, 0, 1}}, b);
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
    PlanExtractor::StoreBinding sb;
    sb.items = {{kObx, 5, 0, 1}, {kPv1, 47, 1, 1}, {segment_tag("MSH"), 7, 2, 3}};
    sb.extras_col = 5;
    std::vector<std::size_t> segs;
    const auto res = r.ex.store_rows(r.m, b, sb, kObx, r.rep, 0, [&](std::size_t row, std::size_t seg) {
      CHECK(row == segs.size());
      segs.push_back(seg);
    });
    REQUIRE(b.rows() == 3);
    REQUIRE(segs.size() == 3);
    for (const std::size_t sg : segs) CHECK(r.m.is_segment(sg, kObx));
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
  PlanExtractor::StoreBinding sb;
  sb.items = {{kObx, 5, 0, 1}};
  sb.extras_col = 1;
  std::size_t called = 99;
  r.ex.store_rows(r.m, b, sb, kObx, r.rep, 0, [&](std::size_t, std::size_t seg) { called = seg; });
  REQUIRE(b.rows() == 1);
  CHECK(called == PlanExtractor::kNoSegment);
  CHECK_FALSE(valid(b, 0, 0));
  CHECK_FALSE(extras_of(b, 1, 0).empty());
}
