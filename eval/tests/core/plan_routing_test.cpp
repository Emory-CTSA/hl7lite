#include <catch2/catch_test_macros.hpp>
#include "hl7core/testing/source_root.hpp"

#include <string>

#include "hl7core/parse/records/batch.hpp"
#include "hl7core/generated/hl7/routing_tables.hpp"
#include "hl7core/parse/parsers/message.hpp"
#include "hl7core/parse/sites/site.hpp"
#include "hl7core/parse/sites/recipe.hpp"
#include "hl7core/parse/dispatch/plan_routing.hpp"
#include "hl7core/parse/dispatch/sha256.hpp"

using namespace hl7core;
using std::string;

namespace {
std::shared_ptr<const Site> load(const string& value_rules) {
  const string doc = R"j({"profile_format":1,"name":"t","value_rules":)j" + value_rules + "}";
  LoadResult r = load_site(doc);
  INFO(site_err_name(r.error.code) << " " << r.error.path);
  REQUIRE(r.ok());
  return r.site;
}

SiteErr load_err(const string& value_rules) {
  const string doc = R"j({"profile_format":1,"name":"t","value_rules":)j" + value_rules + "}";
  return load_site(doc).error.code;
}

string oru(const string& version, const string& obx2, const string& obx3 = "X", const string& msh9 = "ORU^R01") {
  return "MSH|^~\\&|APP|FAC|A|B|20240101120000||" + msh9 + "|1|P|" + version + "\rPID|1||123||N^M||20000101|F\r" +
         "PV1|1|I|||||||||||||||||V1|||||||||||||||||||||||||20240101120000||||||||||47\r" + "OBX|1|" + obx2 + "|" + obx3 + "||1.5~2\r";
}
}  // namespace

// frugal: verifies REQ-055
// frugal: verifies ISS-411
TEST_CASE("router: a default-constructed table has an empty spec") {
  const PlanRoutingSpec s = PlanRoutingTable().spec();
  CHECK(s.plans.empty());
  CHECK(s.versions.empty());
  CHECK(s.roles.empty());
}

TEST_CASE("router: a declared version resolves to its own table (2.3, 2.5, 2.5.1, 2.6); unknown reads as the latest version (ISS-410)") {
  const PlanRoutingTable& t = PlanRoutingTable::builtin();
  const auto at = [&](const char* v) { return std::string_view(generated::kPlanRoutingVersions[t.version_index(v)]); };
  CHECK(at("2.3") == "v23");
  CHECK(at("2.5") == "v25");
  CHECK(at("2.5.1") == "v251");
  CHECK(at("2.5.1^x") == "v251");
  CHECK(at("2.6") == "v26");
  CHECK(at("2.3.1") == "v231");
  const std::string_view latest = generated::kPlanRoutingVersions[t.latest_version()];   // frugal: verifies ISS-410
  CHECK(at("") == latest);
  CHECK(at("9.9") == latest);
  CHECK(at("2.1") == latest);   // dropped version
  CHECK(std::string_view(generated::kPlanRoutingVersions[t.version_index("", static_cast<unsigned>(t.version_find("2.5.1")))]) == "v251");
  CHECK(plan_routing_version_index("2.5") == t.version_index("2.5"));
}

// frugal: verifies REQ-055
TEST_CASE("plan_for single engine: no rules means the level-1 answer, per OBX.2 code") {
  const auto p = load("[]");
  Resolver r(p, 4);
  Message m;
  string text;
  text = oru("2.5.1", "NM");
  REQUIRE(parse(text, m).ok());
  CHECK(r.plan_for(m, 3, 5).single_engine() == EngineId::f32);
  CHECK(r.plan_for(m, 0, 7).single_engine() == EngineId::dt);
  CHECK(r.plan_for(m, 1, 7).single_engine() == EngineId::dt);
  for (const char* t : {"ST", "CWE", "", "QQ"}) {
    text = oru("2.5.1", t);
  REQUIRE(parse(text, m).ok());
    CHECK(r.plan_for(m, 3, 5).single_engine() == EngineId::none);
  }
  text = oru("2.5.1", "DTM");
  REQUIRE(parse(text, m).ok());
  CHECK(r.plan_for(m, 3, 5).single_engine() == EngineId::dt);
}

// frugal: verifies REQ-055
TEST_CASE("plan_for single engine: value_rules by MSH.9 and OBX.3, first match wins") {
  const auto p = load(R"j([
    {"id":"wide","engine":"f64","tests":[{"field":"MSH.9","when":{"c1":"ORU"}},{"field":"OBX.3","when":{"c1":"BIG"}}]},
    {"id":"adt_i","engine":"i32","fields":["OBX.5"],"tests":[{"field":"MSH.9","when":{"c1":"ADT"}}]},
    {"id":"any","engine":"i16","tests":[{"field":"OBX.3","when":{"c1":"BIG"}}]}])j");
  Resolver r(p, 4);
  Message m;
  string text;
  text = oru("2.5.1", "NM", "BIG");
  REQUIRE(parse(text, m).ok());
  CHECK(r.plan_for(m, 3, 5).single_engine() == EngineId::f64);
  text = oru("2.5.1", "NM", "SMALL");
  REQUIRE(parse(text, m).ok());
  CHECK(r.plan_for(m, 3, 5).single_engine() == EngineId::f32);
  text = oru("2.5.1", "NM", "SMALL", "ADT^A01");
  REQUIRE(parse(text, m).ok());
  CHECK(r.plan_for(m, 3, 5).single_engine() == EngineId::i32);
  text = oru("2.5.1", "NM", "BIG", "ADT^A01");
  REQUIRE(parse(text, m).ok());
  CHECK(r.plan_for(m, 3, 5).single_engine() == EngineId::i32);   // rule order: adt_i before any
  CHECK(r.plan_for(m, 1, 7).single_engine() == EngineId::dt);    // rules name OBX.5 only
}

// frugal: verifies REQ-055
TEST_CASE("begin_message cache: plans equal the uncached resolver, also when OBR.4 / MSH.9 change on the same Message object") {
  const auto p = load(R"j([
    {"id":"lab","engine":"f64","fields":["OBX.5"],"tests":[{"field":"MSH.9","when":{"c1":"ORU"}},{"field":"OBR.4","when":{"c1":"GLU"}},{"field":"OBX.3","when":{"c1":"BIG"}}]},
    {"id":"adt","engine":"i32","fields":["OBX.5"],"tests":[{"field":"MSH.9","when":{"c1":"ADT"}}]},
    {"id":"nobr","engine":"i16","fields":["OBX.5"],"tests":[{"field":"OBR.4","when":{"c1":"NOPE"}}]}])j");
  Resolver cached(p, 4), plain(p, 4);
  Message m;
  string text;
  const char* obr4[] = {"GLU", "NA", "GLU", "GLU"};
  const char* msh9[] = {"ORU^R01", "ORU^R01", "ADT^A01", "ORU^R01"};
  for (int i = 0; i < 4; ++i) {
    text = string("MSH|^~\\&|A|F|A|B|20240101||") + msh9[i] + "|1|P|2.5.1\rPID|1||123\rOBR|1|||" + obr4[i] +
           "\rOBX|1|NM|BIG||1\rOBX|2|NM|SMALL||2\rOBX|3|NM|BIG||3\r";
    REQUIRE(parse(text, m).ok());
    cached.begin_message(m);
    for (std::size_t seg = 3; seg < m.segment_count(); ++seg)
      for (std::uint32_t f : {3u, 5u}) {
        const ParsePlanRef a = cached.plan_for(m, seg, f), b = plain.plan_for(m, seg, f);
        INFO("msg " << i << " seg " << seg << " field " << f);
        CHECK(a.n == b.n);
        CHECK(a.single_engine() == b.single_engine());
      }
  }
  text = string("MSH|^~\\&|A|F|A|B|20240101||ORU^R01|1|P|2.5.1\rPID|1||123\rOBR|1|||GLU\rOBX|1|NM|BIG||1\r");
  REQUIRE(parse(text, m).ok());
  cached.begin_message(m);
  CHECK(cached.plan_for(m, 3, 5).single_engine() == EngineId::f64);
  text = string("MSH|^~\\&|A|F|A|B|20240101||ORU^R01|1|P|2.5.1\rPID|1||123\rOBR|1|||NA\rOBX|1|NM|BIG||1\r");
  REQUIRE(parse(text, m).ok());
  cached.begin_message(m);
  CHECK(cached.plan_for(m, 3, 5).single_engine() == EngineId::f32);
  // same object re-parsed, NO begin_message: the generation counter drops the cache
  const char* obr[] = {"GLU", "NA", "GLU", "NA"};
  const char* mh[] = {"ORU^R01", "ORU^R01", "ADT^A01", "ORU^R01"};
  cached.begin_message(m);
  for (int i = 0; i < 4; ++i) {
    text = string("MSH|^~\\&|A|F|A|B|20240101||") + mh[i] + "|1|P|2.5.1\rPID|1||123\rOBR|1|||" + obr[i] + "\rOBX|1|NM|BIG||1\r";
    REQUIRE(parse(text, m).ok());
    const ParsePlanRef a = cached.plan_for(m, 3, 5), b = plain.plan_for(m, 3, 5);
    INFO("reparse " << i);
    CHECK(a.n == b.n);
    CHECK(a.single_engine() == b.single_engine());
  }
}

// frugal: verifies REQ-055
TEST_CASE("value_rules load errors: unknown or uninstantiated engine, duplicate id, empty tests") {
  const string t = R"j("tests":[{"field":"MSH.9","when":{"c1":"X"}}])j";
  CHECK(load_err("[{\"id\":\"a\",\"engine\":\"f32\"," + t + "}]") == SiteErr::ok);
  CHECK(load_err("[{\"id\":\"a\",\"engine\":\"i64\"," + t + "}]") == SiteErr::ok);          // i64 and dec are built (ISS-097, ISS-078)
  CHECK(load_err("[{\"id\":\"a\",\"engine\":\"dec\"," + t + "}]") == SiteErr::ok);
  CHECK(load_err("[{\"id\":\"a\",\"engine\":\"date32\"," + t + "}]") == SiteErr::bad_value);   // not an engine id yet
  CHECK(load_err("[{\"id\":\"a\",\"engine\":\"none\"," + t + "}]") == SiteErr::bad_value);
  CHECK(load_err("[{\"id\":\"a\",\"engine\":\"zz\"," + t + "}]") == SiteErr::bad_value);
  CHECK(load_err("[{\"id\":\"a\",\"engine\":\"f32\"," + t + "},{\"id\":\"a\",\"engine\":\"f64\"," + t + "}]") == SiteErr::duplicate_id);
  CHECK(load_err("[{\"id\":\"a\",\"engine\":\"f32\",\"tests\":[]}]") == SiteErr::bad_value);
  CHECK(load_err("[{\"id\":\"a\",\"engine\":\"f32\"}]") == SiteErr::missing_key);
  CHECK(load_err("[{\"id\":\"a\",\"engine\":\"f32\",\"zz\":1," + t + "}]") == SiteErr::unknown_key);
}

// ===== D14/D15 plan tables (REQ-064, DES-044) =========================================================================================
#include <cstring>
#include <fstream>
#include <iterator>
#include <map>

#include "hl7core/generated/hl7/routing_tables.hpp"

namespace {
std::vector<std::uint8_t> read_h7fe() {
  std::ifstream f(string(HL7CORE_CORE_DIR) + "/generated/hl7/field_engines.v2.h7fe", std::ios::binary);
  return std::vector<std::uint8_t>(std::istreambuf_iterator<char>(f), std::istreambuf_iterator<char>());
}
std::span<const std::uint8_t> builtin_bytes() { return {generated::kPlanRoutingFile, generated::kPlanRoutingFileSize}; }

template <class T>
T rdle(const std::uint8_t* p) {
  T v;
  std::memcpy(&v, p, sizeof v);
  return v;
}

// Independent reader: linear scans over the slot arrays, no hash, rank by counting bits one at a time.
struct NaiveFile {
  const std::uint8_t* b;
  unsigned nver;
  NaiveFile(std::span<const std::uint8_t> s) : b(s.data()), nver(rdle<std::uint16_t>(s.data() + 8)) {}
  string plan_name(unsigned id) const { return string(reinterpret_cast<const char*>(b + rdle<std::uint32_t>(b + 16) + 20 * id)).substr(0, 16); }
  const std::uint8_t* ver(unsigned v) const { return b + rdle<std::uint32_t>(b + 32) + 32 * v; }
  string vname(unsigned v) const { return string(reinterpret_cast<const char*>(ver(v))); }
  std::vector<std::uint32_t> tags(unsigned v) const {
    std::vector<std::uint32_t> t;
    for (unsigned i = 0; i < rdle<std::uint16_t>(ver(v) + 20); ++i)
      if (const auto k = rdle<std::uint32_t>(b + rdle<std::uint32_t>(ver(v) + 16) + 20 * i)) t.push_back(k);
    return t;
  }
  unsigned field(unsigned v, std::uint32_t tag, unsigned n) const {
    for (unsigned i = 0; i < rdle<std::uint16_t>(ver(v) + 20); ++i) {
      const std::uint8_t* e = b + rdle<std::uint32_t>(ver(v) + 16) + 20 * i;
      if (rdle<std::uint32_t>(e) != tag) continue;
      unsigned rank = 0;
      bool present = false;
      for (unsigned f = 1; f <= n; ++f) {
        const bool set = f <= 64 ? (rdle<std::uint64_t>(e + 8) >> (f - 1) & 1) : (rdle<std::uint32_t>(e + 16) >> (f - 65) & 1);
        if (f == n) present = set;
        else rank += set;
      }
      return present ? b[rdle<std::uint32_t>(b + 24) + rdle<std::uint16_t>(e + 4) + rank] : 0;
    }
    return 0;
  }
  unsigned type(unsigned v, std::uint32_t key) const {
    for (unsigned i = 0; i < rdle<std::uint16_t>(ver(v) + 28); ++i) {
      const std::uint8_t* e = b + rdle<std::uint32_t>(ver(v) + 24) + 5 * i;
      if (rdle<std::uint32_t>(e) == key) return e[4];
    }
    return 0;
  }
};
}  // namespace

// frugal: verifies REQ-064
TEST_CASE("routing file: the committed .h7fe equals the compiled-in bytes and loads") {
  const auto file = read_h7fe();
  REQUIRE(file.size() == generated::kPlanRoutingFileSize);
  CHECK(std::memcmp(file.data(), generated::kPlanRoutingFile, file.size()) == 0);
  PlanRoutingTable t;
  REQUIRE(PlanRoutingTable::load(file, t) == PlanRoutingErr::ok);
  CHECK(t.version_count() == generated::kPlanRoutingVersionCount);
  CHECK(t.plan_count() == generated::kPlanRoutingPlanCount);
  for (unsigned i = 0; i < t.plan_count(); ++i) CHECK(t.plan_name(i) == generated::kPlanRoutingPlanNames[i]);
}

// frugal: verifies REQ-064
TEST_CASE("routing: loader and built-in view answer like an independent linear reader for every version, segment, field and type") {
  const auto file = read_h7fe();
  PlanRoutingTable loaded;
  REQUIRE(PlanRoutingTable::load(file, loaded) == PlanRoutingErr::ok);
  const PlanRoutingTable& bi = PlanRoutingTable::builtin();
  REQUIRE(!bi.empty());
  const NaiveFile nf(builtin_bytes());
  REQUIRE(nf.nver == bi.version_count());
  static const char* const kTypes[] = {"NM", "NA", "MA", "NR", "SN", "CQ", "MO", "CP", "TS", "DT", "DTM", "DR", "TM", "SI", "XCN", "XPN", "XAD", "ST", "CWE", "ED", "ZZ", ""};
  std::size_t checked = 0;
  for (unsigned v = 0; v < nf.nver; ++v) {
    CHECK(nf.vname(v) == generated::kPlanRoutingVersions[v]);
    const auto tags = nf.tags(v);
    CHECK(!tags.empty());
    for (const std::uint32_t tag : tags)
      for (unsigned f = 0; f <= kPlanRoutingMaxField + 2; ++f) {
        const unsigned want = f >= 1 && f <= kPlanRoutingMaxField ? nf.field(v, tag, f) : 0;
        REQUIRE(bi.field_plan_id(v, tag, f) == want);
        REQUIRE(loaded.field_plan_id(v, tag, f) == want);
        ++checked;
      }
    for (const char* t : kTypes) {
      REQUIRE(bi.type_plan_id(v, t) == nf.type(v, plan_routing_key(t)));
      REQUIRE(loaded.type_plan_id(v, t) == nf.type(v, plan_routing_key(t)));
    }
    // tags that no version table holds
    for (const char* t : {"QQQ", "Z", "ZZZZ", "pid"}) CHECK(bi.field_plan_id(v, plan_routing_key(t), 3) == 0);
    CHECK(bi.field_plan_id(v, 0, 3) == 0);
  }
  CHECK(checked > 10000);
  CHECK(bi.field_plan_id(99, segment_tag("PID"), 3) == 0);
}

// frugal: verifies REQ-064
TEST_CASE("routing: golden plans, unbuilt engines resolve to none, OBX.2 through the type hash") {
  const PlanRoutingTable& t = PlanRoutingTable::builtin();
  const unsigned v25 = t.version_index("2.5"), v251 = t.version_index("2.5.1");
  const auto name = [&](ParsePlanRef p) { return p.none() ? string("none") : string(t.plan_name(p.id)); };
  CHECK(name(t.engine_parse_plan(v251, segment_tag("PID"), 7)) == "ts_c1");   // TS composite: component 1
  CHECK(name(t.engine_parse_plan(v251, segment_tag("PV1"), 47)) == "nm_dec");   // money in an NM field: exact dec (ISS-098)
  CHECK(name(t.engine_parse_plan(v251, segment_tag("OBX"), 1)) == "si_u16");
  // 2.5, 2.3 and 2.6 are tables of their own (real data holds 2.3 and 2.6); 2.6 types its timestamps DTM
  const unsigned v23 = t.version_index("2.3"), v26 = t.version_index("2.6");
  CHECK((v23 != v251 && v26 != v251 && v25 != v251 && v23 != v26));
  for (const unsigned v : {v23, v25, v251, v26}) {
    CHECK(name(t.engine_parse_plan(v, segment_tag("PV1"), 47)) == "nm_dec");
    CHECK(name(t.engine_parse_plan(v, segment_tag("OBX"), 9)) == "nm_f32");
    CHECK(name(t.engine_parse_plan(v, segment_tag("OBX"), 2)) == (v == v23 ? "none" : "code_hl7"));   // 2.3 spec: table 0125 has no kind (reported)
    for (const std::uint32_t seg : {segment_tag("MSH"), segment_tag("PID"), segment_tag("OBR")}) CHECK(name(t.engine_parse_plan(v, seg, 7)) == (v == v25 || v == v251 ? "ts_c1" : "dt_whole"));
    CHECK(name(t.engine_parse_plan(v, segment_tag("PV1"), 44)) == (v == v25 || v == v251 ? "ts_c1" : "dt_whole"));
    CHECK(name(obx5_parse_plan(v, "NM")) == "nm_f32");
  }
  CHECK(name(t.engine_parse_plan(v251, segment_tag("OBX"), 5)) == "none");     // typed by OBX.2
  CHECK(name(t.engine_parse_plan(v251, segment_tag("OBX"), 4)) == "none");     // an identifier typed ST
  CHECK(name(t.engine_parse_plan(v251, segment_tag("ZZZ"), 1)) == "none");
  CHECK(name(obx5_parse_plan(v251, "NM")) == "nm_f32");
  CHECK(name(obx5_parse_plan(v251, "NA")) == "na_f32");
  CHECK(name(obx5_parse_plan(v251, "CQ")) == "cq_f32");
  CHECK(name(obx5_parse_plan(v251, "MO")) == "mo_dec");
  CHECK(name(obx5_parse_plan(v251, "ST")) == "none");
  CHECK(name(obx5_parse_plan(v251, "TOOLONG")) == "none");
  CHECK(name(obx5_parse_plan(v25, "TS")) == "ts_c1");
  // plans of unbuilt engines (date32, b64) are flagged and resolve to the empty plan, id kept; i64 and dec are built (ISS-097, ISS-078)
  for (const char* u : {"date32_whole", "b64_whole"}) {
    const int id = t.plan_id(u);
    REQUIRE(id > 0);
    CHECK(t.plan(static_cast<unsigned>(id)).none());
  }
  CHECK(name(obx5_parse_plan(v251, "SN")) == "sn_cmp");   // cmp is built (ISS-081): comparator, then the numbers through f32
  CHECK(name(obx5_parse_plan(v251, "TM")) == "tod_whole");   // tod is built (ISS-079)
  for (const char* b : {"nm_i64", "nm_dec", "sn_cmp", "tod_whole", "code_hl7", "code_c1", "tristate", "nm_f32", "nm_f64", "nm_i16", "nm_i32", "si_u16", "dt_whole", "ts_c1", "dr_dates", "cq_f32", "mo_f64", "cp_f64", "xcn_dates"}) {
    const int id = t.plan_id(b);
    REQUIRE(id > 0);
    CHECK(!t.plan(static_cast<unsigned>(id)).none());
  }
  const ParsePlanRef cp = t.plan(static_cast<unsigned>(t.plan_id("cp_f64")));
  REQUIRE(cp.n == 3);
  CHECK((cp.e[0].comp == 1 && cp.e[0].sub == 1 && cp.e[0].engine == static_cast<std::uint8_t>(EngineId::f64)));
  CHECK(t.plan_id("nope") == -1);
  CHECK(t.version_index("") == t.latest_version());   // frugal: verifies ISS-410
  CHECK(t.version_index("9.9") == t.latest_version());
  CHECK(t.version_index("2.5.1^x") == t.version_index("2.5.1"));
  CHECK(t.version_index("2.3.1") != t.version_index("2.3"));
  CHECK(plan_routing_version_index("2.8.2") == t.version_index("2.8.2"));
}

// frugal: verifies DES-044
TEST_CASE("routing builder: spec of the built-in table rebuilds the same bytes, and a site table extends it") {
  const PlanRoutingTable& bi = PlanRoutingTable::builtin();
  PlanRoutingSpec spec = bi.spec();
  std::vector<std::uint8_t> out;
  REQUIRE(build_plan_routing(spec, out) == PlanRoutingErr::ok);
  REQUIRE(out.size() == generated::kPlanRoutingFileSize);
  CHECK(std::memcmp(out.data(), generated::kPlanRoutingFile, out.size()) == 0);   // same dedup, same hash search, same SHA as the generator

  // site table: a Z-segment with a float field and a site type, plus a field of PID moved to another plan
  const std::uint8_t f32 = static_cast<std::uint8_t>(bi.plan_id("nm_f32")), f64 = static_cast<std::uint8_t>(bi.plan_id("nm_f64"));
  const unsigned v = bi.version_index("2.5.1");
  spec.versions[v].segs.push_back({plan_routing_key("ZPX"), {{3, f32}, {70, f64}, {96, f32}}});
  spec.versions[v].types.emplace_back(plan_routing_key("ZNM"), f64);
  for (auto& s : spec.versions[v].segs)
    if (s.tag == segment_tag("PID")) s.fields.emplace_back(2, f64);
  REQUIRE(build_plan_routing(spec, out) == PlanRoutingErr::ok);
  PlanRoutingTable site;
  REQUIRE(PlanRoutingTable::load(out, site) == PlanRoutingErr::ok);
  CHECK(site.field_plan_id(v, plan_routing_key("ZPX"), 3) == f32);
  CHECK(site.field_plan_id(v, plan_routing_key("ZPX"), 70) == f64);   // across the 64-bit boundary
  CHECK(site.field_plan_id(v, plan_routing_key("ZPX"), 96) == f32);
  CHECK(site.field_plan_id(v, plan_routing_key("ZPX"), 4) == 0);
  CHECK(site.field_plan_id(v, plan_routing_key("ZPX"), 97) == 0);
  CHECK(site.type_plan_id(v, "ZNM") == f64);
  CHECK(site.field_plan_id(v, segment_tag("PID"), 2) == f64);
  CHECK(site.engine_parse_plan(v, segment_tag("PID"), 7).id == bi.field_plan_id(v, segment_tag("PID"), 7));   // the rest unchanged
  CHECK(bi.field_plan_id(v, plan_routing_key("ZPX"), 3) == 0);                                              // the built-in is untouched
  for (unsigned o = 0; o < bi.version_count(); ++o)
    if (o != v) CHECK(site.field_plan_id(o, plan_routing_key("ZPX"), 3) == 0);
}

// frugal: verifies ISS-268
TEST_CASE("routing roles: the built-in table carries OBR-7/OBX-14 start and OBR-8 end; the byte round trip keeps them; a role-less file reads empty") {
  const PlanRoutingTable& bi = PlanRoutingTable::builtin();
  const auto roles = bi.time_roles();
  REQUIRE(roles.size() == 3);
  const auto has = [&](const char* seg, unsigned f, TimeRoleKind k) {
    for (const TimeRole& r : roles)
      if (r.tag == plan_routing_key(seg) && r.field == f && r.role == k) return true;
    return false;
  };
  CHECK(has("OBR", 7, TimeRoleKind::start));
  CHECK(has("OBR", 8, TimeRoleKind::end));
  CHECK(has("OBX", 14, TimeRoleKind::start));
  CHECK(bi.spec().roles.size() == 3);

  // load of a copy, and build_plan_routing(spec()) reproduces the bytes (checked against the compiled-in file above too)
  std::vector<std::uint8_t> out;
  REQUIRE(build_plan_routing(bi.spec(), out) == PlanRoutingErr::ok);
  CHECK(out.size() == generated::kPlanRoutingFileSize);
  PlanRoutingTable t;
  REQUIRE(PlanRoutingTable::load(out, t) == PlanRoutingErr::ok);
  REQUIRE(t.time_roles().size() == 3);
  CHECK(t.time_roles()[1].field == 8);

  // no roles: header count and offset 0, empty span, same lookups
  PlanRoutingSpec none = bi.spec();
  none.roles.clear();
  REQUIRE(build_plan_routing(none, out) == PlanRoutingErr::ok);
  PlanRoutingTable t0;
  REQUIRE(PlanRoutingTable::load(out, t0) == PlanRoutingErr::ok);
  CHECK(t0.time_roles().empty());
  CHECK(t0.field_plan_id(0, segment_tag("PID"), 7) == bi.field_plan_id(0, segment_tag("PID"), 7));

  // a consistent file (valid hash) whose role block lies out of bounds, or holds a bad record: bad_layout
  const auto rehash = [](std::vector<std::uint8_t>& b) {
    Sha256 h;
    h.update(b.data(), b.size() - 32);
    h.final(b.data() + b.size() - 32);
  };
  REQUIRE(build_plan_routing(bi.spec(), out) == PlanRoutingErr::ok);
  const auto good = out;
  const auto put32 = [](std::vector<std::uint8_t>& b, std::size_t at, std::uint32_t v) { std::memcpy(b.data() + at, &v, 4); };
  auto bad = good;
  put32(bad, 44, static_cast<std::uint32_t>(good.size() - 32 - 8));   // block runs past the body
  rehash(bad);
  CHECK(PlanRoutingTable::load(bad, t) == PlanRoutingErr::bad_layout);
  bad = good;
  put32(bad, 44, 16);   // inside the header area
  rehash(bad);
  CHECK(PlanRoutingTable::load(bad, t) == PlanRoutingErr::bad_layout);
  bad = good;
  bad[14] = 0xFF;   // count too large for the file
  bad[15] = 0x7F;
  rehash(bad);
  CHECK(PlanRoutingTable::load(bad, t) == PlanRoutingErr::bad_layout);
  bad = good;
  bad[14] = 0;   // count 0 with a non-zero offset
  bad[15] = 0;
  rehash(bad);
  CHECK(PlanRoutingTable::load(bad, t) == PlanRoutingErr::bad_layout);
  bad = good;
  bad[good.size() - 32 - 8 * 3 + 5] = 3;   // role value neither start nor end
  rehash(bad);
  CHECK(PlanRoutingTable::load(bad, t) == PlanRoutingErr::bad_layout);
}

// frugal: verifies REQ-064
TEST_CASE("routing loader rejects a damaged or inconsistent file") {
  const auto good = read_h7fe();
  PlanRoutingTable t;
  CHECK(PlanRoutingTable::load(std::span<const std::uint8_t>(good.data(), 40), t) == PlanRoutingErr::truncated);
  auto bad = good;
  bad[0] = 'X';
  CHECK(PlanRoutingTable::load(bad, t) == PlanRoutingErr::bad_magic);
  for (const std::size_t at : {std::size_t{60}, good.size() / 2, good.size() - 40, good.size() - 1}) {
    bad = good;
    bad[at] ^= 0x40;
    CHECK(PlanRoutingTable::load(bad, t) == PlanRoutingErr::bad_hash);
  }
  bad = good;
  bad.pop_back();
  CHECK(PlanRoutingTable::load(bad, t) != PlanRoutingErr::ok);
  // a consistent file (valid hash) with an impossible structure: build_plan_routing refuses the inputs that would make one
  PlanRoutingSpec s = PlanRoutingTable::builtin().spec();
  std::vector<std::uint8_t> out;
  auto s1 = s;
  s1.versions[0].segs[0].fields.emplace_back(5, 250);   // plan id out of range
  CHECK(build_plan_routing(s1, out) == PlanRoutingErr::bad_layout);
  auto s2 = s;
  s2.versions[0].segs[0].fields.emplace_back(97, 1);
  CHECK(build_plan_routing(s2, out) == PlanRoutingErr::bad_layout);
  auto s3 = s;
  s3.versions[0].segs.push_back(s3.versions[0].segs[0]);   // repeated tag
  CHECK(build_plan_routing(s3, out) == PlanRoutingErr::bad_layout);
  auto s4 = s;
  s4.plans[1].name = "a_name_longer_than_16_bytes";
  CHECK(build_plan_routing(s4, out) == PlanRoutingErr::bad_layout);
  auto s5 = s;
  s5.plans[0].entries.push_back(ParsePlanEntry{});
  CHECK(build_plan_routing(s5, out) == PlanRoutingErr::bad_layout);
}

// frugal: verifies ISS-418
TEST_CASE("routing tables hold at most 255 plans: a 256th is refused by the builder and the loader") {
  PlanRoutingSpec s = PlanRoutingTable::builtin().spec();
  REQUIRE(s.plans.size() <= 255);
  while (s.plans.size() < 255) s.plans.push_back({"x" + std::to_string(s.plans.size()), {}, false, false});
  std::vector<std::uint8_t> out;
  REQUIRE(build_plan_routing(s, out) == PlanRoutingErr::ok);
  PlanRoutingTable t;
  CHECK(PlanRoutingTable::load(out, t) == PlanRoutingErr::ok);
  CHECK(t.plan_count() == 255);
  // the same bytes with a header count of 256 (hash fixed up): bad_layout
  auto bad = out;
  bad[10] = 0;
  bad[11] = 1;
  Sha256 h;
  h.update(bad.data(), bad.size() - 32);
  h.final(bad.data() + bad.size() - 32);
  CHECK(PlanRoutingTable::load(bad, t) == PlanRoutingErr::bad_layout);
  s.plans.push_back({"x_256th", {}, false, false});
  CHECK(build_plan_routing(s, out) == PlanRoutingErr::bad_layout);
}

// frugal: verifies ISS-408
TEST_CASE("routing loader: corrupted built-in bytes are refused, never loaded as an empty table") {
  std::vector<std::uint8_t> bad(generated::kPlanRoutingFile, generated::kPlanRoutingFile + generated::kPlanRoutingFileSize);
  PlanRoutingTable t;
  REQUIRE(PlanRoutingTable::load(bad, t) == PlanRoutingErr::ok);
  bad[bad.size() / 2] ^= 0x01;
  CHECK(PlanRoutingTable::load(bad, t) == PlanRoutingErr::bad_hash);
  bad[bad.size() / 2] ^= 0x01;
  bad.back() ^= 0x01;   // the trailer itself
  CHECK(PlanRoutingTable::load(bad, t) == PlanRoutingErr::bad_hash);
  // the checksum is not authentication: a re-hashed edit loads (a structural check is all that stands behind it)
  bad.back() ^= 0x01;
  bad[60] ^= 0x01;
  Sha256 h;
  h.update(bad.data(), bad.size() - 32);
  h.final(bad.data() + bad.size() - 32);
  CHECK(PlanRoutingTable::load(bad, t) != PlanRoutingErr::bad_hash);
}

// frugal: verifies REQ-055
// frugal: verifies DES-041
TEST_CASE("value_rules name a whole plan; the engine key stays a single-stream plan; plan_for follows rules, OBX.2, then the version table") {
  const string t = R"j("tests":[{"field":"OBX.3","when":{"c1":"BIG"}}])j";
  CHECK(load_err("[{\"id\":\"a\",\"plan\":\"nm_f64\"," + t + "}]") == SiteErr::ok);
  CHECK(load_err("[{\"id\":\"a\",\"plan\":\"cq_f32\"," + t + "}]") == SiteErr::ok);
  CHECK(load_err("[{\"id\":\"a\",\"plan\":\"nm_i64\"," + t + "}]") == SiteErr::ok);          // i64 is built (ISS-097)
  CHECK(load_err("[{\"id\":\"a\",\"plan\":\"sn_cmp\"," + t + "}]") == SiteErr::ok);          // cmp is built (ISS-081)
  CHECK(load_err("[{\"id\":\"a\",\"plan\":\"nm_dec\"," + t + "}]") == SiteErr::ok);          // dec is built (ISS-078)
  CHECK(load_err("[{\"id\":\"a\",\"plan\":\"date32_whole\"," + t + "}]") == SiteErr::bad_value);   // date32 is not built
  CHECK(load_err("[{\"id\":\"a\",\"plan\":\"none\"," + t + "}]") == SiteErr::bad_value);
  CHECK(load_err("[{\"id\":\"a\",\"plan\":\"nm_f65\"," + t + "}]") == SiteErr::bad_value);
  CHECK(load_err("[{\"id\":\"a\",\"plan\":\"nm_f64\",\"engine\":\"f64\"," + t + "}]") == SiteErr::bad_value);
  CHECK(load_err("[{\"id\":\"a\"," + t + "}]") == SiteErr::missing_key);

  const auto p = load(R"j([
    {"id":"wide","plan":"nm_f64","tests":[{"field":"OBX.3","when":{"c1":"BIG"}}]},
    {"id":"cq","plan":"cq_f32","fields":["OBX.5"],"tests":[{"field":"OBX.3","when":{"c1":"CQX"}}]},
    {"id":"old","engine":"i32","tests":[{"field":"OBX.3","when":{"c1":"OLD"}}]}])j");
  Resolver r(p, 4);
  Message m;
  string text = oru("2.5.1", "NM", "BIG");
  REQUIRE(parse(text, m).ok());
  ParsePlanRef pl = r.plan_for(m, 3, 5);
  REQUIRE(pl.n == 1);
  CHECK((pl.e[0].comp == 0 && pl.e[0].engine == static_cast<std::uint8_t>(EngineId::f64)));
  CHECK(PlanRoutingTable::builtin().plan_name(pl.id) == "nm_f64");
  CHECK(r.plan_for(m, 3, 5).single_engine() == EngineId::f64);
  text = oru("2.5.1", "NM", "CQX");
  REQUIRE(parse(text, m).ok());
  pl = r.plan_for(m, 3, 5);
  REQUIRE(pl.n == 1);
  CHECK((pl.e[0].comp == 1 && pl.e[0].engine == static_cast<std::uint8_t>(EngineId::f32)));
  text = oru("2.5.1", "NM", "OLD");
  REQUIRE(parse(text, m).ok());
  pl = r.plan_for(m, 3, 5);
  REQUIRE(pl.n == 1);
  CHECK((pl.id == 255 && pl.e[0].comp == 0 && pl.e[0].engine == static_cast<std::uint8_t>(EngineId::i32) && pl.e[0].target == 2));
  // no rule: OBX.2 types OBX.5 through the version's type hash, other fields through the field table
  text = oru("2.5.1", "NM", "SMALL");
  REQUIRE(parse(text, m).ok());
  CHECK(PlanRoutingTable::builtin().plan_name(r.plan_for(m, 3, 5).id) == "nm_f32");
  CHECK(PlanRoutingTable::builtin().plan_name(r.plan_for(m, 2, 47).id) == "nm_dec");   // PV1.47 money
  CHECK(r.plan_for(m, 1, 3).none());                                                 // PID.3 is text
  text = oru("2.5.1", "SN", "SMALL");
  REQUIRE(parse(text, m).ok());
  CHECK(PlanRoutingTable::builtin().plan_name(r.plan_for(m, 3, 5).id) == "sn_cmp");      // SN: comparator through cmp, the numbers through f32
  CHECK(r.plan_for(m, 3, 5).single_engine() == EngineId::none);                                    // a three-entry plan has no single engine
}

// frugal: verifies REQ-062
TEST_CASE("every built plan's targets have a schema column, so a value_rule can name any of them") {
  const PlanRoutingTable& t = PlanRoutingTable::builtin();
  const string when = R"j("tests":[{"field":"OBX.3","when":{"c1":"BIG"}}])j";
  int built = 0;
  for (unsigned id = 1; id < t.plan_count(); ++id) {
    const ParsePlanRef p = t.plan(id);
    const SiteErr e = load_err("[{\"id\":\"a\",\"plan\":\"" + string(t.plan_name(id)) + "\"," + when + "}]");
    if (p.none()) {   // unbuilt: rejected for its engine
      CHECK(e == SiteErr::bad_value);
      continue;
    }
    ++built;
    for (const ParsePlanEntry& pe : p) CHECK(target_columns(generated::kPlanRoutingTargets[pe.target]).n > 0);
    CHECK(e == SiteErr::ok);
  }
  CHECK(built > 10);
}
