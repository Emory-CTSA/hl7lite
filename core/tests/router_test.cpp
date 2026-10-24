#include <catch2/catch_test_macros.hpp>

#include <string>

#include "hl7core/message.hpp"
#include "hl7core/profile.hpp"
#include "hl7core/recipe.hpp"
#include "hl7core/router.hpp"

using namespace hl7core;
using std::string;

namespace {
std::shared_ptr<const Profile> load(const string& value_rules) {
  const string doc = R"j({"profile_format":1,"name":"t","value_rules":)j" + value_rules + "}";
  LoadResult r = load_profile(doc);
  INFO(profile_err_name(r.error.code) << " " << r.error.path);
  REQUIRE(r.ok());
  return r.profile;
}

ProfileErr load_err(const string& value_rules) {
  const string doc = R"j({"profile_format":1,"name":"t","value_rules":)j" + value_rules + "}";
  return load_profile(doc).error.code;
}

string oru(const string& version, const string& obx2, const string& obx3 = "X", const string& msh9 = "ORU^R01") {
  return "MSH|^~\\&|APP|FAC|A|B|20240101120000||" + msh9 + "|1|P|" + version + "\rPID|1||123||N^M||20000101|F\r" +
         "PV1|1|I|||||||||||||||||V1|||||||||||||||||||||||||20240101120000||||||||||47\r" + "OBX|1|" + obx2 + "|" + obx3 + "||1.5~2\r";
}
}  // namespace

// frugal: verifies REQ-055
TEST_CASE("router level 1: OBX.2 types OBX.5, never the content") {
  CHECK(obx_engine("NM") == EngineId::f32);
  CHECK(obx_engine("NA") == EngineId::f32);
  for (const char* t : {"SN", "NR", "MA", "CQ"}) CHECK(obx_engine(t) == EngineId::f32);
  for (const char* t : {"DT", "DTM", "TS"}) CHECK(obx_engine(t) == EngineId::dt);
  for (const char* t : {"ST", "CWE", "CE", "TX", "FT", "ED", "MO", "CP", "", "ZZ", "nm"}) CHECK(obx_engine(t) == EngineId::none);
}

// frugal: verifies REQ-055
TEST_CASE("router level 1: generated tables by version, segment and field") {
  const unsigned v25 = router_version_index("2.5");
  const unsigned v23 = router_version_index("2.3");
  CHECK(field_engine(v25, segment_tag("PID"), 7) == EngineId::dt);
  CHECK(field_engine(v25, segment_tag("PV1"), 44) == EngineId::dt);
  CHECK(field_engine(v25, segment_tag("PV1"), 47) == EngineId::f32);
  CHECK(field_engine(v25, segment_tag("OBX"), 5) == EngineId::none);   // typed by OBX.2
  CHECK(field_engine(v25, segment_tag("OBX"), 2) == EngineId::none);
  CHECK(field_engine(v23, segment_tag("MSH"), 7) == EngineId::dt);
  CHECK(field_engine(v25, segment_tag("OBX"), 1) == EngineId::i32);   // SI
  unsigned comp = 9;
  CHECK(field_engine(v25, segment_tag("PID"), 7, &comp) == EngineId::dt);
  CHECK(comp == 1);
  CHECK(router_version_index("") == router_version_index("2.5.1"));
  CHECK(router_version_index("9.9") == router_version_index("2.5.1"));
  CHECK(router_version_index("2.5.1^x") == router_version_index("2.5.1"));
  CHECK(router_version_index("2.3.1") != router_version_index("2.3"));
}

// frugal: verifies REQ-055
TEST_CASE("engine_for: no rules means the level-1 answer, per OBX.2 code") {
  const auto p = load("[]");
  HookRegistry h;
  Resolver r(p, h, 4);
  Message m;
  string text;
  text = oru("2.5.1", "NM");
  REQUIRE(parse(text, m).ok());
  CHECK(r.engine_for(m, 3, 5) == EngineId::f32);
  CHECK(r.engine_for(m, 0, 7) == EngineId::dt);
  CHECK(r.engine_for(m, 1, 7) == EngineId::dt);
  for (const char* t : {"ST", "CWE", "", "QQ"}) {
    text = oru("2.5.1", t);
  REQUIRE(parse(text, m).ok());
    CHECK(r.engine_for(m, 3, 5) == EngineId::none);
  }
  text = oru("2.5.1", "DTM");
  REQUIRE(parse(text, m).ok());
  CHECK(r.engine_for(m, 3, 5) == EngineId::dt);
}

// frugal: verifies REQ-055
TEST_CASE("engine_for: value_rules by MSH.9 and OBX.3, first match wins") {
  const auto p = load(R"j([
    {"id":"wide","engine":"f64","tests":[{"field":"MSH.9","when":{"c1":"ORU"}},{"field":"OBX.3","when":{"c1":"BIG"}}]},
    {"id":"adt_i","engine":"i32","fields":["OBX.5"],"tests":[{"field":"MSH.9","when":{"c1":"ADT"}}]},
    {"id":"any","engine":"i16","tests":[{"field":"OBX.3","when":{"c1":"BIG"}}]}])j");
  HookRegistry h;
  Resolver r(p, h, 4);
  Message m;
  string text;
  text = oru("2.5.1", "NM", "BIG");
  REQUIRE(parse(text, m).ok());
  CHECK(r.engine_for(m, 3, 5) == EngineId::f64);
  text = oru("2.5.1", "NM", "SMALL");
  REQUIRE(parse(text, m).ok());
  CHECK(r.engine_for(m, 3, 5) == EngineId::f32);
  text = oru("2.5.1", "NM", "SMALL", "ADT^A01");
  REQUIRE(parse(text, m).ok());
  CHECK(r.engine_for(m, 3, 5) == EngineId::i32);
  text = oru("2.5.1", "NM", "BIG", "ADT^A01");
  REQUIRE(parse(text, m).ok());
  CHECK(r.engine_for(m, 3, 5) == EngineId::i32);   // rule order: adt_i before any
  CHECK(r.engine_for(m, 1, 7) == EngineId::dt);    // rules name OBX.5 only
}

// frugal: verifies REQ-055
TEST_CASE("value_rules load errors: unknown or uninstantiated engine, duplicate id, empty tests") {
  const string t = R"j("tests":[{"field":"MSH.9","when":{"c1":"X"}}])j";
  CHECK(load_err("[{\"id\":\"a\",\"engine\":\"f32\"," + t + "}]") == ProfileErr::ok);
  CHECK(load_err("[{\"id\":\"a\",\"engine\":\"i64\"," + t + "}]") == ProfileErr::bad_value);
  CHECK(load_err("[{\"id\":\"a\",\"engine\":\"none\"," + t + "}]") == ProfileErr::bad_value);
  CHECK(load_err("[{\"id\":\"a\",\"engine\":\"zz\"," + t + "}]") == ProfileErr::bad_value);
  CHECK(load_err("[{\"id\":\"a\",\"engine\":\"f32\"," + t + "},{\"id\":\"a\",\"engine\":\"f64\"," + t + "}]") == ProfileErr::duplicate_id);
  CHECK(load_err("[{\"id\":\"a\",\"engine\":\"f32\",\"tests\":[]}]") == ProfileErr::bad_value);
  CHECK(load_err("[{\"id\":\"a\",\"engine\":\"f32\"}]") == ProfileErr::missing_key);
  CHECK(load_err("[{\"id\":\"a\",\"engine\":\"f32\",\"zz\":1," + t + "}]") == ProfileErr::unknown_key);
}
