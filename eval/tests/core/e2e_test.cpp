// End-to-end tests (REQ-070, ISS-095): hand-made HL7 2.3 and 2.6 messages (no PHI) -> parse -> router plan -> extract -> batch
// columns -> BatchReport counters -> canonical text. Expected values are reasoned from the HL7 spec by hand (see the comments), not
// copied from program output. The same messages are run from Python in eval/tests/bindings/python/test_e2e.py.
#include <catch2/catch_test_macros.hpp>

#include <cstring>
#include <initializer_list>
#include <string>
#include <utility>
#include <vector>

#include "hl7core/parse/records/batch.hpp"
#include "hl7core/canonical.hpp"
#include "hl7core/parse/dispatch/engines/cmp.hpp"
#include "hl7core/parse/extract.hpp"
#include "hl7core/parse/parse_batch.hpp"
#include "hl7core/parse/parsers/message.hpp"
#include "hl7core/parse/sites/site.hpp"
#include "hl7core/parse/sites/recipe.hpp"
#include "hl7core/parse/parsers/time.hpp"

using namespace hl7core;
using std::string;

namespace {

// A segment with the given 1-based fields set, the rest empty (so every position below is explicit).
string seg(const char* name, std::initializer_list<std::pair<int, string>> f) {
  int top = 0;
  for (const auto& p : f) top = p.first > top ? p.first : top;
  std::vector<string> v(static_cast<std::size_t>(top));
  for (const auto& p : f) v[static_cast<std::size_t>(p.first - 1)] = p.second;
  string s = name;
  for (const string& x : v) s += "|" + x;
  return s + "\r";
}
// MSH: field 1 is the separator itself, so the numbering is written out: 3 sending app, 4 facility, 7 time, 9 type, 10 id, 11 P, 12 version.
string msh(const string& type, const string& id, const string& ver) {
  return "MSH|^~\\&|LAB|HOSP|||20240315083000||" + type + "|" + id + "|P|" + ver + "\r";
}

// ORU with the per-version differences: CE (2.3) vs CWE (2.6) for a coded value.
string oru(const string& ver) {
  const string coded = ver == "2.3" ? "CE" : "CWE";
  return msh("ORU^R01", "C001", ver) + seg("PID", {{1, "1"}, {3, "MRN9^^^HOSP^MR"}, {5, "DOE^JANE"}, {7, "19800203"}}) +
         seg("OBR", {{1, "1"}, {4, "PANEL^Panel"}, {7, "20240315080000"}}) +
         seg("OBX", {{1, "1"}, {2, "NM"}, {3, "HR^Heart Rate"}, {5, "72.5"}, {6, "bpm"}, {11, "F"}, {14, "20240315083000"}}) +
         seg("OBX", {{1, "2"}, {2, "ST"}, {3, "NOTE^Nursing note"}, {5, "bed\\F\\rail up"}, {11, "F"}}) +
         seg("OBX", {{1, "3"}, {2, "NM"}, {3, "R1^Repeat"}, {5, "1~2~3"}, {11, "F"}}) +
         seg("OBX", {{1, "4"}, {2, "NM"}, {3, "E1^Empty"}, {6, "mg"}, {11, "F"}}) +
         seg("OBX", {{1, "5"}, {2, coded}, {3, "GLU^Glucose^L"}, {5, "G1^Glucose^L"}, {11, "F"}}) +
         seg("OBX", {{1, "6"}, {2, "SN"}, {3, "S1^Titer"}, {5, "<^5"}, {11, "F"}});
}

// ADT^A01 with PID/PV1. 2.6 adds PID-33 (Last Update Date/Time, TS, introduced in 2.5); 2.3 stops at PID-30.
string adt(const string& ver, const string& dob = "19800203") {
  string pid = seg("PID", {{1, "1"},
                           {3, "MRN123^^^HOSP^MR"},
                           {5, "DOE^JANE^Q"},
                           {7, dob},
                           {8, "F"},
                           {11, "1 MAIN\\T\\2 ST^^TOWN^ST^12345"},
                           {13, "555-0100~555-0101"},
                           {29, "20231225"},
                           {30, "Y"}});
  if (ver == "2.6") pid = seg("PID", {{1, "1"},
                                      {3, "MRN123^^^HOSP^MR"},
                                      {5, "DOE^JANE^Q"},
                                      {7, dob},
                                      {8, "F"},
                                      {11, "1 MAIN\\T\\2 ST^^TOWN^ST^12345"},
                                      {13, "555-0100~555-0101"},
                                      {29, "20231225"},
                                      {30, "Y"},
                                      {33, "20240301120000"}});
  return msh("ADT^A01", "A001", ver) + seg("EVN", {{1, "A01"}, {2, "20240315083000"}}) + pid +
         seg("PV1", {{1, "1"}, {2, "I"}, {3, "ICU^12^B"}, {44, "20240314101500"}, {47, "1234.5"}});
}

constexpr std::uint32_t kMsh = segment_tag("MSH"), kPid = segment_tag("PID"), kPv1 = segment_tag("PV1"), kObx = segment_tag("OBX");

constexpr ColumnDesc kDt[] = {{"t", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true}, {"p", HL7C_T_UINT8, HL7C_T_UINT8, true},
                              {"z", HL7C_T_INT16, HL7C_T_INT16, true}};
constexpr ColumnDesc kF32 = {"value", HL7C_T_FLOAT32, HL7C_T_FLOAT32, true};
constexpr ColumnDesc kDec[] = {{"mant", HL7C_T_INT64, HL7C_T_INT64, true}, {"scale", HL7C_T_INT8, HL7C_T_INT8, true}};
constexpr ColumnDesc kEx = {"ex", HL7C_T_EXTRAS, HL7C_T_EXTRAS, false};

template <class T>
T cell(const RecordBatch& b, std::size_t col, std::size_t row) {
  T v{};
  std::memcpy(&v, b.column(col).data.data() + row * sizeof(T), sizeof(T));
  return v;
}
bool valid(const RecordBatch& b, std::size_t col, std::size_t row) {
  return (b.column(col).validity[row / 8] >> (row % 8) & 1) != 0;
}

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
std::vector<Ex> at(const std::vector<Ex>& all, const string& sg, int set, int field) {
  std::vector<Ex> out;
  for (const Ex& e : all)
    if (e.seg == sg && e.set == set && e.field == field) out.push_back(e);
  return out;
}
bool whole(const Ex& e) { return e.rep == -1 && e.comp == -1 && e.sub == -1; }

string canon(const RecordBatch& b) {
  string s;
  write_canonical(b, s);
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

struct Rig {
  LoadResult lr = load_site(R"({"profile_format":1,"name":"t","tz":{"zone":"UTC"}})");
  TimeParser tp{lr.site->tz};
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
  std::size_t first(std::uint32_t tag) {
    for (std::size_t i = 0; i < m.segment_count(); ++i)
      if (m.is_segment(i, tag)) return i;
    FAIL("segment missing");
    return 0;
  }
  // nth (0-based) occurrence of a segment
  std::size_t nth(std::uint32_t tag, int n) {
    for (std::size_t i = 0; i < m.segment_count(); ++i)
      if (m.is_segment(i, tag) && n-- == 0) return i;
    FAIL("segment missing");
    return 0;
  }
  // decode (segment i, field) into the columns of b as one row; returns plan entries stored
  std::size_t put(std::size_t i, unsigned field, RecordBatch& b, std::size_t ncols) {
    const std::size_t s = ex.put(ex.plan(m, i, field), m.field(i, field), m, b, 0, ncols, 0, 0, rep);
    b.end_row();
    return s;
  }
  // round trip: stored values == non-empty tokens (a field with a plan counts its tokens, any other field once)
  // `bound`: the (segment tag, field) bindings; only a bound field with a plan is split into tokens, every other field is stored whole.
  std::size_t want_values(const std::vector<std::pair<std::uint32_t, unsigned>>& bound) {
    std::size_t want = 0;
    for (std::size_t i = 0; i < m.segment_count(); ++i)
      m.for_each_field(i, [&](std::size_t n, std::string_view f) {
        if (f.empty()) return;
        bool b = false;
        for (const auto& p : bound) b = b || (m.is_segment(i, p.first) && p.second == n);
        want += b && !ex.plan(m, i, static_cast<unsigned>(n)).none() ? ntok(f) : 1;
      });
    return want;
  }
};

}  // namespace

// ---- typed OBX.5 per HL7 data type, each version ----

// frugal: verifies REQ-070
TEST_CASE("e2e: OBX.5 typed values per data type, 2.3 and 2.6") {
  for (const char* ver : {"2.3", "2.6"}) {
    INFO(ver);
    Rig r;
    r.load(oru(ver));
    // NM 72.5 -> float32 (OBX 1); the type comes from OBX.2
    RecordBatch nm{std::span<const ColumnDesc>(&kF32, 1)};
    CHECK(r.put(r.nth(kObx, 0), 5, nm, 1) == 1);
    CHECK((valid(nm, 0, 0) && cell<float>(nm, 0, 0) == 72.5f));
    // ST has no numeric target; CE (2.3) / CWE (2.6) is coded text: both stay text
    for (int k : {1, 4}) {
      RecordBatch t{std::span<const ColumnDesc>(&kF32, 1)};
      CHECK(r.put(r.nth(kObx, k), 5, t, 1) == 0);
      CHECK_FALSE(valid(t, 0, 0));
    }
    CHECK(r.rep.undecoded == 0);
    CHECK(r.rep.values.bad == 0);
    // SN "<^5": comparator "<" (op lt), num1 5, no num2 -> null
    constexpr ColumnDesc kCmp[] = {{"op", HL7C_T_UINT8, HL7C_T_UINT8, true}, {"n1", HL7C_T_FLOAT32, HL7C_T_FLOAT32, true},
                                   {"sep", HL7C_T_UINT8, HL7C_T_UINT8, true}, {"n2", HL7C_T_FLOAT32, HL7C_T_FLOAT32, true}};
    RecordBatch sn{std::span<const ColumnDesc>(kCmp)};
    CHECK(r.put(r.nth(kObx, 5), 5, sn, 4) == 1);   // one cmp-group entry
    CHECK(cell<std::uint8_t>(sn, 0, 0) == static_cast<std::uint8_t>(CmpOp::lt));
    CHECK(cell<float>(sn, 1, 0) == 5.0f);
    CHECK_FALSE(valid(sn, 2, 0));   // no SN.3 (ISS-232)
    CHECK_FALSE(valid(sn, 3, 0));
    // TS in OBX.5: 20240315083000+0100 = 2024-03-15 07:30:00 UTC = 1710487800 s, 14 digits, zone +60 min
    r.load(msh("ORU^R01", "C2", ver) + seg("OBX", {{1, "1"}, {2, "TS"}, {3, "T1^Onset"}, {5, "20240315083000+0100"}}));
    RecordBatch ts{std::span<const ColumnDesc>(kDt)};
    CHECK(r.put(r.first(kObx), 5, ts, 3) == 1);
    CHECK(cell<std::int64_t>(ts, 0, 0) == 1710487800000000000LL);
    CHECK(cell<std::uint8_t>(ts, 1, 0) == 14);
    CHECK(cell<std::int16_t>(ts, 2, 0) == 60);
  }
}

// ---- whole ORU through store_rows ----

namespace {
constexpr ColumnDesc kOruCols[] = {kF32, kDt[0], kDt[1], kDt[2], kDt[0], kDt[1], kDt[2], kEx};   // OBX.5 | OBX.14 dt | MSH.7 dt | extras
}

// frugal: verifies REQ-070
TEST_CASE("e2e: ORU store_rows, 2.3 and 2.6: typed columns, extras positions, counters, round trip") {
  for (const char* ver : {"2.3", "2.6"}) {
    INFO(ver);
    Rig r;
    r.load(oru(ver));
    RecordBatch b{std::span<const ColumnDesc>(kOruCols)};
    ParsePlanExtractor::StoreBinding sb;
    sb.items = {{.tag = kObx, .field = 5, .col = 0, .ncols = 1},
                {.tag = kObx, .field = 14, .col = 1, .ncols = 3},
                {.tag = kMsh, .field = 7, .col = 4, .ncols = 3}};
    sb.extras_col = 7;
    const auto res = r.ex.store_rows(r.m, b, sb, kObx, r.rep);
    REQUIRE(b.rows() == 6);   // one row per OBX
    // OBX.5: 72.5; ST null; "1~2~3" -> first repetition; empty -> null; coded -> null; SN "<^5" -> its number
    const bool v[] = {true, false, true, false, false, true};
    const float f[] = {72.5f, 0, 1.0f, 0, 0, 5.0f};
    for (std::size_t i = 0; i < 6; ++i) {
      CHECK(valid(b, 0, i) == v[i]);
      if (v[i]) CHECK(cell<float>(b, 0, i) == f[i]);
    }
    // OBX.14 only on OBX 1: 20240315083000 UTC = 2024-01-01 + 74 d (31 + 29 + 14) + 08:30 = 1710491400 s
    CHECK((valid(b, 1, 0) && cell<std::int64_t>(b, 1, 0) == 1710491400000000000LL && cell<std::uint8_t>(b, 2, 0) == 14));
    for (std::size_t i = 1; i < 6; ++i) CHECK_FALSE(valid(b, 1, i));
    // MSH.7 is message-level: repeated in every row
    for (std::size_t i = 0; i < 6; ++i) CHECK((valid(b, 4, i) && cell<std::int64_t>(b, 4, i) == 1710491400000000000LL));
    // counters: typed = OBX1.5, OBX1.14, MSH.7, OBX3.5 (first repetition), OBX6.5 (SN number)
    CHECK(res.typed == 5);
    CHECK(r.rep.undecoded == res.extras);
    CHECK(r.rep.values.bad == 0);
    CHECK(r.rep.values.rounded == 0);
    CHECK(r.rep.values.too_wide == 0);
    CHECK_FALSE(r.rep.error);
    CHECK(res.typed + res.extras == r.want_values({{kObx, 5}, {kObx, 14}, {kMsh, 7}}));
    // extras, per row. Row 0: message-level extras plus OBX 1's own undecoded fields (1 id, 2 type, 3 identifier, 6 units, 11 status)
    const auto e0 = extras_of(b, 7, 0);
    for (int fld : {1, 2, 3, 6, 11}) CHECK(at(e0, "OBX", 1, fld).size() == 1);
    CHECK(at(e0, "OBX", 1, 5).empty());    // decoded: not duplicated
    CHECK(at(e0, "OBX", 1, 14).empty());
    CHECK(at(e0, "OBX", 1, 7).empty());    // empty fields store nothing
    CHECK(at(e0, "OBX", 1, 6)[0].raw == "bpm");
    REQUIRE(at(e0, "PID", 1, 5).size() == 1);
    CHECK((at(e0, "PID", 1, 5)[0].raw == "DOE^JANE" && whole(at(e0, "PID", 1, 5)[0])));
    CHECK((at(e0, "OBR", 1, 7).size() == 1 && at(e0, "OBR", 1, 7)[0].raw == "20240315080000"));
    CHECK((at(e0, "MSH", 1, 12).size() == 1 && at(e0, "MSH", 1, 12)[0].raw == ver));
    CHECK(at(e0, "MSH", 1, 7).empty());
    // row 1: ST with the escape sequence kept raw (\F\ is not unescaped on storage), whole field
    const auto e1 = extras_of(b, 7, 1);
    REQUIRE(at(e1, "OBX", 2, 5).size() == 1);
    CHECK((at(e1, "OBX", 2, 5)[0].raw == "bed\\F\\rail up" && whole(at(e1, "OBX", 2, 5)[0])));
    for (const Ex& x : e1) CHECK((x.seg == "OBX" && x.set == 2));
    CHECK(e1.size() == 5);   // OBX-1, 2, 3, 5, 11
    // row 2: repetitions of a scalar target: 2nd and 3rd kept raw, 0-based repetition 1 and 2, component 0
    const auto e2 = extras_of(b, 7, 2);
    const auto reps = at(e2, "OBX", 3, 5);
    REQUIRE(reps.size() == 2);
    CHECK((reps[0].raw == "2" && reps[0].rep == 1 && reps[0].comp == 0 && reps[0].sub == -1));
    CHECK((reps[1].raw == "3" && reps[1].rep == 2 && reps[1].comp == 0 && reps[1].sub == -1));
    // row 3: empty OBX.5 stores nothing; units "mg" present
    const auto e3 = extras_of(b, 7, 3);
    CHECK(at(e3, "OBX", 4, 5).empty());
    CHECK((at(e3, "OBX", 4, 6).size() == 1 && at(e3, "OBX", 4, 6)[0].raw == "mg"));
    // row 4: coded value (CE in 2.3, CWE in 2.6) is text: whole field, components not split
    const auto e4 = extras_of(b, 7, 4);
    REQUIRE(at(e4, "OBX", 5, 5).size() == 1);
    CHECK((at(e4, "OBX", 5, 5)[0].raw == "G1^Glucose^L" && whole(at(e4, "OBX", 5, 5)[0])));
    CHECK(at(e4, "OBX", 5, 2)[0].raw == (string(ver) == "2.3" ? "CE" : "CWE"));
    // row 5: SN comparator has no column: kept raw at component 0
    const auto e5 = extras_of(b, 7, 5);
    REQUIRE(at(e5, "OBX", 6, 5).size() == 1);
    CHECK((at(e5, "OBX", 6, 5)[0].raw == "<" && at(e5, "OBX", 6, 5)[0].comp == 0));
  }
}

// ---- ADT with PID/PV1: version-specific plan tables ----

namespace {
// cols: MSH.7 dt | PID.7 dt | PID.29 dt | PID.33 dt | PV1.44 dt | PV1.47 dec (2 cols) | extras
std::vector<ColumnDesc> adt_cols() {
  std::vector<ColumnDesc> c;
  for (int g = 0; g < 5; ++g) c.insert(c.end(), std::begin(kDt), std::end(kDt));
  c.insert(c.end(), std::begin(kDec), std::end(kDec));
  c.push_back(kEx);
  return c;
}
ParsePlanExtractor::StoreBinding adt_binding() {
  ParsePlanExtractor::StoreBinding sb;
  sb.items = {{.tag = kMsh, .field = 7, .col = 0, .ncols = 3},   {.tag = kPid, .field = 7, .col = 3, .ncols = 3},
              {.tag = kPid, .field = 29, .col = 6, .ncols = 3},  {.tag = kPid, .field = 33, .col = 9, .ncols = 3},
              {.tag = kPv1, .field = 44, .col = 12, .ncols = 3}, {.tag = kPv1, .field = 47, .col = 15, .ncols = 2}};
  sb.extras_col = 17;
  return sb;
}
}  // namespace

// frugal: verifies REQ-070
TEST_CASE("e2e: ADT PID/PV1, 2.3 and 2.6: TS and money columns, version-specific PID-33") {
  // seconds since the epoch, by hand: 2024-01-01 = 1704067200; +74 d = 03-15; +60 d = 03-01; 2023-12-25 = -7 d; 1980-02-03 = 318384000
  const std::int64_t N = 1000000000LL;
  for (const char* ver : {"2.3", "2.6"}) {
    INFO(ver);
    const bool v26 = string(ver) == "2.6";
    Rig r;
    r.load(adt(ver));
    const auto cols = adt_cols();
    RecordBatch b{std::span<const ColumnDesc>(cols)};
    const auto res = r.ex.store_message(r.m, b, adt_binding(), r.rep);
    b.end_row();
    // MSH-7, PID-7 (date only), PID-29 (death date), PV1-44 (10:15), as TS with digits given
    const struct { std::size_t col; std::int64_t s; unsigned prec; } want[] = {{0, 1710491400, 14},
                                                                              {3, 318384000, 8},
                                                                              {6, 1703462400, 8},
                                                                              {12, 1710411300, 14}};
    for (const auto& w : want) {
      INFO(w.col);
      CHECK(valid(b, w.col, 0));
      CHECK(cell<std::int64_t>(b, w.col, 0) == w.s * N);
      CHECK(cell<std::uint8_t>(b, w.col + 1, 0) == w.prec);
      CHECK(cell<std::int16_t>(b, w.col + 2, 0) == 0);
    }
    CHECK((valid(b, 15, 0) && cell<std::int64_t>(b, 15, 0) == 12345 && cell<std::int8_t>(b, 16, 0) == 1));   // PV1-47 total charges 1234.5, exact dec
    // PID-33 exists only from 2.5: typed in 2.6 (2024-03-01 12:00:00), absent (null) in a 2.3 message
    CHECK(valid(b, 9, 0) == v26);
    if (v26) CHECK(cell<std::int64_t>(b, 9, 0) == 1709294400LL * N);
    CHECK(res.typed == (v26 ? 6u : 5u));
    const auto e = extras_of(b, 17, 0);
    // everything else is raw at its 1-based field: the escape sequence, the repeats and the multi-component fields stay whole
    CHECK(at(e, "PID", 1, 33).empty());
    REQUIRE(at(e, "PID", 1, 11).size() == 1);
    CHECK((at(e, "PID", 1, 11)[0].raw == "1 MAIN\\T\\2 ST^^TOWN^ST^12345" && whole(at(e, "PID", 1, 11)[0])));
    REQUIRE(at(e, "PID", 1, 13).size() == 1);
    CHECK((at(e, "PID", 1, 13)[0].raw == "555-0100~555-0101" && whole(at(e, "PID", 1, 13)[0])));
    CHECK((at(e, "PID", 1, 5).size() == 1 && at(e, "PID", 1, 5)[0].raw == "DOE^JANE^Q"));
    CHECK((at(e, "PID", 1, 30).size() == 1 && at(e, "PID", 1, 30)[0].raw == "Y"));
    CHECK((at(e, "PV1", 1, 3).size() == 1 && at(e, "PV1", 1, 3)[0].raw == "ICU^12^B"));
    CHECK(at(e, "PID", 1, 4).empty());   // empty
    CHECK((at(e, "EVN", 1, 2).size() == 1 && at(e, "EVN", 1, 2)[0].raw == "20240315083000"));   // EVN-2 is unbound: raw
    CHECK(at(e, "PID", 1, 7).empty());
    CHECK(at(e, "PV1", 1, 44).empty());
    CHECK(at(e, "PV1", 1, 47).empty());
    CHECK(r.rep.undecoded == res.extras);
    CHECK(res.typed + res.extras == r.want_values({{kMsh, 7}, {kPid, 7}, {kPid, 29}, {kPid, 33}, {kPv1, 44}, {kPv1, 47}}));
    CHECK(r.rep.values.bad == 0);
    // the router tables differ by version: XPN (PID-5) has a date plan only from 2.5 (its components 12-13 are new there)
    if (v26) CHECK(PlanRoutingTable::builtin().plan_name(r.ex.plan(r.m, r.first(kPid), 5).id) == "xpn_dates");
    CHECK(r.ex.plan(r.m, r.first(kPid), 5).none() == !v26);

    // a 2.3 message that carries a PID-33 anyway: the 2.3 table has no field 33, so it is not decoded; kept raw
    if (!v26) {
      Rig q;
      q.load(msh("ADT^A01", "A002", ver) + seg("PID", {{1, "1"}, {3, "MRN123"}, {33, "20240301120000"}}));
      RecordBatch c{std::span<const ColumnDesc>(cols)};
      const auto sb = adt_binding();
      const auto rq = q.ex.store_message(q.m, c, sb, q.rep);
      c.end_row();
      CHECK(rq.typed == 1);   // MSH-7 only
      CHECK_FALSE(valid(c, 9, 0));
      const auto eq = extras_of(c, 17, 0);
      REQUIRE(at(eq, "PID", 1, 33).size() == 1);
      CHECK(at(eq, "PID", 1, 33)[0].raw == "20240301120000");
    }
  }
}

// ---- batch: BatchReport counters over parse_batch ----

// frugal: verifies REQ-070
TEST_CASE("e2e: parse_batch of ADT 2.3, 2.6, garbage and a bad date: BatchReport counters") {
  const string recs[] = {adt("2.3"), adt("2.6"), "not hl7", adt("2.6", "1980XX03")};
  string all;
  std::vector<std::size_t> off;
  for (const string& s : recs) {
    off.push_back(all.size());
    all += s;
  }
  std::vector<std::string_view> views;
  for (std::size_t i = 0; i < 4; ++i) views.emplace_back(all.data() + off[i], recs[i].size());
  Rig r;
  const auto cols = adt_cols();
  RecordBatch b{std::span<const ColumnDesc>(cols)};
  const auto sb = adt_binding();
  std::vector<std::size_t> typed, idx;
  std::size_t extras = 0;
  std::vector<Quarantine> quarantined;
  const BatchReport rep = parse_batch(
      all, views, r.m,
      [&](std::size_t i, const Message& m, BatchReport& rp) {
        r.ex.begin(m);
        const auto sr = r.ex.store_message(m, b, sb, rp, i);
        typed.push_back(sr.typed);
        extras += sr.extras;
        b.end_row();
        idx.push_back(i);
      },
      [&](const Quarantine& q) { quarantined.push_back(q); });
  CHECK(rep.records == 4);
  CHECK(rep.parsed == 3);
  CHECK(rep.quarantined == 1);
  REQUIRE(quarantined.size() == 1);
  CHECK(quarantined[0].index == 2);
  CHECK(quarantined[0].offset == off[2]);
  CHECK(quarantined[0].length == recs[2].size());
  CHECK(idx == std::vector<std::size_t>{0, 1, 3});
  CHECK(b.rows() == 3);
  // the "1980XX03" PID-7 is one bad token (not a decoded value): counted once, row 2's PID-7 is null and kept raw
  CHECK(rep.values.bad == 1);
  CHECK(rep.values.rounded == 0);
  CHECK(rep.values.too_wide == 0);
  CHECK_FALSE(rep.error);
  CHECK(rep.undecoded + rep.values.bad == extras);   // the bad token is kept as an extra but counted as bad, not undecoded
  CHECK(typed == std::vector<std::size_t>{5, 6, 5});   // 2.3 has no PID-33; the bad date is not typed
  CHECK((valid(b, 3, 0) && valid(b, 3, 1) && !valid(b, 3, 2)));
  const auto e2 = extras_of(b, 17, 2);
  REQUIRE(at(e2, "PID", 1, 7).size() == 1);
  CHECK((at(e2, "PID", 1, 7)[0].raw == "1980XX03" && whole(at(e2, "PID", 1, 7)[0])));
  CHECK(valid(b, 9, 1));    // PID-33 typed in the 2.6 row
  CHECK_FALSE(valid(b, 9, 0));   // and absent in the 2.3 row
}

// ---- canonical form ----

// frugal: verifies REQ-070
TEST_CASE("e2e: canonical text of a small ORU, 2.3 and 2.6") {
  for (const char* ver : {"2.3", "2.6"}) {
    INFO(ver);
    Rig r;
    r.load(msh("ORU^R01", "C1", ver) + seg("OBX", {{1, "1"}, {2, "NM"}, {3, "HR"}, {5, "72.5"}, {6, "bpm"}}));
    constexpr ColumnDesc cols[] = {kF32, kEx};
    RecordBatch b{std::span<const ColumnDesc>(cols)};
    ParsePlanExtractor::StoreBinding sb;
    sb.items = {{.tag = kObx, .field = 5, .col = 0, .ncols = 1}};
    sb.extras_col = 1;
    r.ex.store_message(r.m, b, sb, r.rep);
    b.end_row();
    // 72.5 = 1.0010001b * 2^6: sign 0, exponent 1023 + 6 = 0x405, mantissa 0x2200000000000 -> 0x4052200000000000.
    // Extras in segment then field order (MSH-1 "|" and MSH-2 are fields too); raw bytes as lowercase hex.
    const auto x = [](const char* sg, int set, int field, const string& text) {
      string raw;   // DES-012: the raw bytes column is a JSON string of lowercase hex
      for (const unsigned char ch : text) raw += string(1, "0123456789abcdef"[ch >> 4]) + "0123456789abcdef"[ch & 15];
      return string("{\"segment\":\"") + sg + "\",\"set_id\":" + std::to_string(set) + ",\"field\":" + std::to_string(field) +
             ",\"repetition\":-1,\"component\":-1,\"subcomponent\":-1,\"raw\":\"" + raw + "\"}";
    };
    const string want = "{\"value\":\"4052200000000000\",\"ex\":[" + x("MSH", 1, 1, "|") + "," + x("MSH", 1, 2, "^~\\&") + "," +
                        x("MSH", 1, 3, "LAB") + "," + x("MSH", 1, 4, "HOSP") + "," + x("MSH", 1, 7, "20240315083000") + "," +
                        x("MSH", 1, 9, "ORU^R01") + "," + x("MSH", 1, 10, "C1") + "," + x("MSH", 1, 11, "P") + "," +
                        x("MSH", 1, 12, ver) + "," + x("OBX", 1, 1, "1") + "," + x("OBX", 1, 2, "NM") + "," + x("OBX", 1, 3, "HR") + "," +
                        x("OBX", 1, 6, "bpm") + "]}\n";
    CHECK(canon(b) == want);
    CHECK(digest_hex(fnv1a64(canon(b))).size() == 16);
  }
}
