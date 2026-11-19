#include <catch2/catch_test_macros.hpp>

#include <fstream>
#include <iterator>
#include <string>
#include <utility>
#include <vector>

#include "hl7core/parse/sites/profile.hpp"

using namespace hl7core;
using std::string;

namespace {

string read_profile_fixture(const char* name) {
  std::ifstream f(string(HL7CORE_PROFILE_FIXTURES_DIR) + "/" + name, std::ios::binary);
  return string(std::istreambuf_iterator<char>(f), {});
}

// One recipe set `r` (output o by default) with the given rules; extra is appended at top level (starts with ',').
string rules_doc(const string& rules, const string& outputs = R"(["o"])", const string& extra = "") {
  return R"({"profile_format":1,"name":"t","tables":{"t":{"k":["v","w"]}},"recipes":{"r":{"outputs":)" + outputs +
         R"(,"rules":[)" + rules + "]}}" + extra + "}";
}
string top(const string& extra) { return R"({"profile_format":1,"name":"t")" + extra + "}"; }

string take(const string& tmpl) { return R"({"id":"a","take":{"o":")" + tmpl + R"("}})"; }

}  // namespace

// frugal: verifies DES-020
// frugal: verifies REQ-018
TEST_CASE("profile loads the valid fixture and exposes its compiled content") {
  const string text = read_profile_fixture("site_a.json");
  REQUIRE(!text.empty());
  const LoadResult r = load_profile(text);
  INFO(profile_err_name(r.error.code) << " " << r.error.path);
  REQUIRE(r.ok());
  const Profile& p = *r.profile;
  CHECK(p.format == kProfileFormat);
  CHECK(p.name == "site_a");
  CHECK(p.layers == std::vector<string>{"base", "vendor/alpha", "site/a"});
  REQUIRE(p.has_tz);
  CHECK(p.tz.zone == "America/New_York");
  CHECK(!p.tz.fixed);
  REQUIRE(p.tz.repair.size() == 1);
  CHECK(p.tz.repair[0].snap_offset_minutes == 1);
  CHECK(p.tables.size() == 4);
  REQUIRE(p.table("units") != nullptr);
  const auto* row = p.table("units")->find("4TN");
  REQUIRE(row != nullptr);
  CHECK(*row == std::vector<string>{"NORTH", "NORTH-4TN"});
  CHECK(p.table("units")->find("nope") == nullptr);
  CHECK(p.recipes.size() == 8);
  const RecipeSet* pv = p.recipe("pv1_3");
  REQUIRE(pv != nullptr);
  CHECK(pv->outputs == std::vector<string>{"hospital", "unit", "bed", "adt"});
  CHECK(pv->max_components == 11);
  CHECK(pv->rules.front().id == "empty");
  CHECK(pv->rules.back().id == "bad_shape");
  CHECK(pv->rules.back().fail);
  CHECK(pv->post.size() == 5);
  CHECK(pv->call_depth == 1);
  CHECK(p.recipe("bed_wildcard")->call_depth == 0);
  CHECK(p.max_call_depth() == 1);
  CHECK(p.vendors.size() == 3);
  CHECK(p.vendors[0].code("mrn") == "SCH:101");
  CHECK(p.vendors[0].code("nothing").empty());
  CHECK(p.vendors[2].is_default);
  CHECK(p.dispatch.size() == 4);
  CHECK(p.dispatch[0].kind == "waveform");
  REQUIRE(p.coding.size() == 1);
  CHECK(p.coding[0].id == "hl7-values");
}

namespace {
struct FixtureCase {
  const char* file;
  ProfileErr code;
  const char* path;
};
}  // namespace

// frugal: verifies REQ-019
// frugal: verifies REQ-020
TEST_CASE("profile validator fixtures each fail with their own code and path") {
  const FixtureCase cases[] = {
      {"err_unknown_table.json", ProfileErr::unknown_table, "/recipes/[0]/rules/0/take/[0]"},
      {"err_duplicate_id.json", ProfileErr::duplicate_id, "/recipes/[0]/rules/1/id"},
      {"err_shadowed_rule.json", ProfileErr::shadowed_rule, "/recipes/[0]/rules/1"},
      {"err_bad_regex.json", ProfileErr::bad_regex, "/recipes/[0]/rules/0/when/c1/regex"},
      {"err_unknown_transform.json", ProfileErr::unknown_transform, "/recipes/[0]/rules/0/take/[0]"},
      {"err_undefined_output.json", ProfileErr::undefined_output, "/recipes/[0]/rules/0/take/[0]"},
      {"err_component_range.json", ProfileErr::component_range, "/recipes/[0]/rules/0/take/[0]"},
      {"err_wrong_type.json", ProfileErr::wrong_type, "/recipes/[0]/max_components"},
      {"err_unknown_key.json", ProfileErr::unknown_key, "/recipes/[0]/rules/0/[2]"},
      {"err_bad_format.json", ProfileErr::bad_format, "/profile_format"},
      {"err_bad_capture.json", ProfileErr::bad_capture, "/recipes/[0]/rules/0/take/[0]"},
      {"err_recipe_cycle.json", ProfileErr::recipe_cycle, "/recipes/[1]"},
      {"err_unknown_recipe.json", ProfileErr::unknown_recipe, "/recipes/[0]/rules/0/take/[0]"},
      {"err_bad_template.json", ProfileErr::bad_template, "/recipes/[0]/rules/0/take/[0]"},
      {"err_bad_predicate.json", ProfileErr::bad_predicate, "/recipes/[0]/rules/0/when/all"},
      {"err_reserved_name.json", ProfileErr::reserved_name, "/recipes/[0]/outputs/0"},
      {"err_bad_snap.json", ProfileErr::bad_value, "/tz/repair/0/snap_offset_minutes"},
  };
  for (const auto& c : cases) {
    const string text = read_profile_fixture(c.file);
    INFO(c.file);
    REQUIRE(!text.empty());
    const LoadResult r = load_profile(text);
    CHECK(!r.ok());
    CHECK(string(profile_err_name(r.error.code)) == profile_err_name(c.code));
    CHECK(r.error.path == c.path);
  }
}

namespace {
struct DocCase {
  string doc;
  ProfileErr code;
};
}  // namespace

// frugal: verifies REQ-019
TEST_CASE("profile validator classifies template transform and predicate defects") {
  const string wild = R"({"id":"a","when":{"c1":{"regex":"^(x)(y)$"}},"take":{"o":"%2"}})";
  const std::vector<DocCase> cases = {
      // templates
      {rules_doc(take("$")), ProfileErr::bad_template},
      {rules_doc(take("{abc")), ProfileErr::bad_template},
      {rules_doc(take("{a b}")), ProfileErr::bad_template},
      {rules_doc(take("}")), ProfileErr::bad_template},
      {rules_doc(take("%")), ProfileErr::bad_template},
      {rules_doc(take("%1")), ProfileErr::bad_capture},
      {rules_doc(wild), ProfileErr::ok},
      {rules_doc(R"({"id":"a","when":{"c1":{"regex":"^(x)$"}},"take":{"o":"%2"}})"), ProfileErr::bad_capture},
      {rules_doc(take("$65")), ProfileErr::component_range},
      {rules_doc(take("{o}")), ProfileErr::undefined_output},
      {rules_doc(R"({"id":"a","take":{"zz":"x"}})"), ProfileErr::undefined_output},
      {rules_doc(take("$1 | take_before('a', 'b')")), ProfileErr::bad_template},
      {rules_doc(take("$1 | ")), ProfileErr::bad_template},
      {rules_doc(take("$1 | take_before(")), ProfileErr::bad_template},
      {rules_doc(take("$1 | take_before('x)")), ProfileErr::bad_template},
      {rules_doc(take("$1 | nope")), ProfileErr::unknown_transform},
      // R7: steps outside the fixed vocabulary are unknown transforms
      {rules_doc(take("$1 | trim")), ProfileErr::unknown_transform},
      {rules_doc(take("$1 | upper")), ProfileErr::unknown_transform},
      {rules_doc(take("$1 | lower")), ProfileErr::unknown_transform},
      {rules_doc(take("$1 | prefix('x')")), ProfileErr::unknown_transform},
      {rules_doc(take("$1 | suffix('x')")), ProfileErr::unknown_transform},
      {rules_doc(take("$1 | replace('a', 'b')")), ProfileErr::unknown_transform},
      {rules_doc(take("$1 | zero_pad(3)")), ProfileErr::unknown_transform},
      {rules_doc(take("$1 | int_pad(3)")), ProfileErr::unknown_transform},
      {rules_doc(take("$1 | take_after('-')")), ProfileErr::unknown_transform},
      {rules_doc(take("$1 | take_before('')")), ProfileErr::bad_value},
      {rules_doc(take("$1 | table_lookup('t', '', 5000)")), ProfileErr::bad_value},
      {rules_doc(take("$1 | table_lookup('t', '', '1')")), ProfileErr::bad_template},
      {rules_doc(take("$1 | table_lookup('t', '', x)")), ProfileErr::bad_template},
      {rules_doc(take("$1 | table_lookup('t', '', 1) | take_before('-')")), ProfileErr::ok},
      {rules_doc(take("$1 | regex_rewrite('(', 'x')")), ProfileErr::bad_regex},
      {rules_doc(take("$1 | table_lookup('t', '{nope}')")), ProfileErr::undefined_output},
      // regex subset
      {rules_doc(R"j({"id":"a","when":{"c1":{"regex":"(?=a)"}},"take":{"o":"x"}})j"), ProfileErr::bad_regex},
      {rules_doc(R"j({"id":"a","when":{"c1":{"regex":"(?!a)"}},"take":{"o":"x"}})j"), ProfileErr::bad_regex},
      {rules_doc(R"({"id":"a","when":{"c1":{"regex":"(?<=a)b"}},"take":{"o":"x"}})"), ProfileErr::bad_regex},
      {rules_doc(R"({"id":"a","when":{"c1":{"regex":"(?<!a)b"}},"take":{"o":"x"}})"), ProfileErr::bad_regex},
      {rules_doc(R"j({"id":"a","when":{"c1":{"regex":"(?<n>a)"}},"take":{"o":"x"}})j"), ProfileErr::bad_regex},
      {rules_doc(R"({"id":"a","when":{"c1":{"regex":"(a)\\1"}},"take":{"o":"x"}})"), ProfileErr::bad_regex},
      {rules_doc(R"({"id":"a","when":{"c1":{"regex":"(a"}},"take":{"o":"x"}})"), ProfileErr::bad_regex},
      {rules_doc(R"({"id":"a","when":{"c1":{"regex":"[a"}},"take":{"o":"x"}})"), ProfileErr::bad_regex},
      {rules_doc(R"({"id":"a","when":{"c1":{"regex":"^[A-Z]\\d{3}(?:-01)?$"}},"take":{"o":"x"}})"), ProfileErr::ok},
      // predicates
      {rules_doc(R"({"id":"a","when":{"c0":"x"},"take":{"o":"x"}})"), ProfileErr::bad_predicate},
      {rules_doc(R"({"id":"a","when":{"c65":"x"},"take":{"o":"x"}})"), ProfileErr::bad_predicate},
      {rules_doc(R"({"id":"a","when":{"components":0},"take":{"o":"x"}})"), ProfileErr::bad_value},
      {rules_doc(R"({"id":"a","when":{"components":65},"take":{"o":"x"}})"), ProfileErr::bad_value},
      {rules_doc(R"({"id":"a","when":{"components":[]},"take":{"o":"x"}})"), ProfileErr::bad_value},
      {rules_doc(R"({"id":"a","when":{"components":"2"},"take":{"o":"x"}})"), ProfileErr::wrong_type},
      {rules_doc(R"({"id":"a","when":{"c1":{}},"take":{"o":"x"}})"), ProfileErr::bad_predicate},
      {rules_doc(R"({"id":"a","when":{"c1":{"bogus":"x"}},"take":{"o":"x"}})"), ProfileErr::unknown_key},
      {rules_doc(R"({"id":"a","when":{"c1":5},"take":{"o":"x"}})"), ProfileErr::wrong_type},
      {rules_doc(R"({"id":"a","when":{"c1":{"icase":"yes","equals":"a"}},"take":{"o":"x"}})"), ProfileErr::wrong_type},
      {rules_doc(R"({"id":"a","when":{"c1":{"in_table":"nope"}},"take":{"o":"x"}})"), ProfileErr::unknown_table},
      {rules_doc(R"({"id":"a","when":{"c1":{"in_table":"t"}},"take":{"o":"x"}})"), ProfileErr::ok},
      {rules_doc(R"({"id":"a","when":{"c1":{"one_of":[1]}},"take":{"o":"x"}})"), ProfileErr::wrong_type},
      {rules_doc(R"({"id":"a","when":{"zzz":"x"},"take":{"o":"x"}})"), ProfileErr::undefined_output},
      {rules_doc(R"({"id":"a","when":{"o":"x"},"take":{"o":"x"}})"), ProfileErr::undefined_output},  // not yet produced
      {rules_doc(R"({"id":"a","when":{"not":[]},"take":{"o":"x"}})"), ProfileErr::wrong_type},
      {rules_doc(R"({"id":"a","when":{"any":{}},"take":{"o":"x"}})"), ProfileErr::wrong_type},
      {rules_doc(R"({"id":"a","when":{"any":[]},"take":{"o":"x"}})"), ProfileErr::bad_predicate},
      {rules_doc(R"({"id":"a","when":{"test":{"equals":"a"}},"take":{"o":"x"}})"), ProfileErr::missing_key},
      {rules_doc(R"({"id":"a","when":{"test":{"of":"{o}","equals":"a"}},"take":{"o":"x"}})"), ProfileErr::undefined_output},
      // rules
      {rules_doc(R"({"id":"a"})"), ProfileErr::bad_value},
      {rules_doc(R"({"id":"a","fail":true,"take":{"o":"x"}})"), ProfileErr::bad_value},
      {rules_doc(R"({"id":"","take":{"o":"x"}})"), ProfileErr::bad_value},
      {rules_doc(R"({"take":{"o":"x"}})"), ProfileErr::missing_key},
      {rules_doc(R"({"id":["a"],"take":{"o":"x"}})"), ProfileErr::wrong_type},
      {rules_doc(R"({"id":"a","take":{"o":"x"},"hook":"h"})"), ProfileErr::unknown_key},   // hooks were removed (R13)
      {rules_doc(R"({"id":"a","take":{"o":"x"},"then":[{"when":{"o":"x"}}]})"), ProfileErr::missing_key},
      {rules_doc(R"({"id":"a","take":{"o":"x"},"then":[{"set":{}}]})"), ProfileErr::bad_value},
      {rules_doc(R"({"id":"a","take":{"o":"x"},"then":[{"set":{"o":"{o}!"},"bogus":1}]})"), ProfileErr::unknown_key},
      {rules_doc(R"({"id":"a","take":{"o":"x"},"then":[{"when":{"o":"x"},"set":{"o":"{o}!"}}]})"), ProfileErr::ok},
      // recipe sets
      {rules_doc(take("x"), "[]"), ProfileErr::bad_value},
      {rules_doc(take("x"), R"(["o","o"])"), ProfileErr::duplicate_id},
      {rules_doc(take("x"), R"(["o","c3"])"), ProfileErr::reserved_name},
      {rules_doc(take("x"), R"(["o","not"])"), ProfileErr::reserved_name},
      {rules_doc(take("x"), R"(["a-b"])"), ProfileErr::bad_value},
      {top(R"(,"recipes":{"r":{"outputs":["o"],"max_components":0,"rules":[]}})"), ProfileErr::bad_value},
      {top(R"(,"recipes":{"r":{"outputs":["o"],"max_components":65,"rules":[]}})"), ProfileErr::bad_value},
      {top(R"(,"recipes":{"r":{"rules":[]}})"), ProfileErr::missing_key},
      {top(R"(,"recipes":{"":{"outputs":["o"],"rules":[]}})"), ProfileErr::bad_value},
      // tz
      {top(R"(,"tz":{"zone":"X/Y","fixed_offset_minutes":0})"), ProfileErr::bad_value},
      {top(R"(,"tz":{})"), ProfileErr::bad_value},
      {top(R"(,"tz":{"fixed_offset_minutes":1440})"), ProfileErr::bad_value},
      {top(R"(,"tz":{"fixed_offset_minutes":-300})"), ProfileErr::ok},
      {top(R"(,"tz":{"zone":"X/Y","repair":[{"snap_offset_minutes":60}]})"), ProfileErr::bad_value},
      {top(R"(,"tz":{"zone":"X/Y","repair":[{"snap_offset_minutes":0}]})"), ProfileErr::bad_value},
      {top(R"(,"tz":{"zone":"X/Y","repair":[{"snap_offset_minutes":8}]})"), ProfileErr::bad_value},
      {top(R"(,"tz":{"zone":"X/Y","repair":[{"snap_offset_minutes":7}]})"), ProfileErr::ok},
      {top(R"(,"tz":{"zone":"X/Y","repair":[{}]})"), ProfileErr::missing_key},
      // vendors, dispatch, examples, coding, tables
      {top(R"(,"vendors":[{"id":"v","default":true},{"id":"v","default":true}])"), ProfileErr::duplicate_id},
      {top(R"(,"vendors":[{"id":"v","match":{"starts_with":"x"}}])"), ProfileErr::missing_key},
      {top(R"(,"vendors":[{"id":"v","match":{"field":"OBR21","starts_with":"x"}}])"), ProfileErr::bad_value},
      {top(R"(,"vendors":[{"id":"v","match":{"field":"obr.1","starts_with":"x"}}])"), ProfileErr::bad_value},
      {top(R"(,"vendors":[{"id":"v","match":{"field":"OBR.21"}}])"), ProfileErr::bad_predicate},
      {top(R"(,"vendors":[{"id":"v"}])"), ProfileErr::missing_key},
      {top(R"(,"vendors":[{"id":"v","match":{"field":"OBR.21","starts_with":"x"},"codes":{"r":1}}])"), ProfileErr::wrong_type},
      {top(R"(,"dispatch":[{"id":"d","field":"OBR.4","when":{"o":"x"},"kind":"k"}])"), ProfileErr::undefined_output},
      {top(R"(,"dispatch":[{"id":"d","field":"OBR","kind":"k"}])"), ProfileErr::bad_value},
      {top(R"(,"dispatch":[{"id":"d","field":"OBR.4","kind":"k"},{"id":"d","field":"OBR.4","kind":"k"}])"),
       ProfileErr::duplicate_id},
      // dispatch `requires` and `kinds` (REQ-068)
      {top(R"(,"dispatch":[{"id":"d","field":"OBR.4","kind":"k","requires":{"field":"MSH.9","when":{"c1":"ORU"}}}])"),
       ProfileErr::ok},
      {top(R"(,"dispatch":[{"id":"d","field":"OBR.4","kind":"k","requires":{"when":{"c1":"ORU"}}}])"), ProfileErr::missing_key},
      {top(R"(,"dispatch":[{"id":"d","field":"OBR.4","kind":"k","requires":{"field":"MSH9"}}])"), ProfileErr::bad_value},
      {top(R"(,"dispatch":[{"id":"d","field":"OBR.4","kind":"k","requires":{"field":"MSH.9","x":1}}])"), ProfileErr::unknown_key},
      {top(R"(,"dispatch":[{"id":"d","field":"OBR.4","kind":"k","requires":"MSH.9"}])"), ProfileErr::wrong_type},
      {top(R"(,"kinds":{})"), ProfileErr::ok},
      {top(R"(,"kinds":[])"), ProfileErr::wrong_type},
      {top(R"(,"kinds":{"v":{}})"), ProfileErr::missing_key},
      {top(R"(,"kinds":{"v":{"record":"nope"}})"), ProfileErr::bad_value},
      {top(R"(,"kinds":{"v":{"output":"numeric_sample"}})"), ProfileErr::unknown_key},   // ABI 6 (R22): the key is `record`
      {top(R"(,"kinds":{"v":{"record":"numeric_sample","x":1}})"), ProfileErr::unknown_key},
      {top(R"(,"kinds":{"v":{"record":"numeric_sample","rows":"per_sample_obx"}})"), ProfileErr::bad_value},
      {top(R"(,"kinds":{"v":{"record":"numeric_sample","family":"adt"}})"), ProfileErr::bad_value},
      {top(R"(,"kinds":{"v":{"record":"numeric_sample","map":["header","pid"]}})"), ProfileErr::bad_value},
      {top(R"(,"kinds":{"a":{"record":"adt_event","map":["obx_codes"]}})"), ProfileErr::bad_value},
      {top(R"(,"kinds":{"v":{"record":"numeric_sample","channel_type":{"table":"none"}}})"), ProfileErr::unknown_table},
      {top(R"(,"kinds":{"v":{"record":"numeric_sample","sample_value_type":"NA"}})"), ProfileErr::unknown_key},
      {top(R"(,"kinds":{"w":{"record":"waveform_segment","sample_period":{"name_contains":"P","unit":"s"}}})"),
       ProfileErr::bad_value},
      {top(R"(,"kinds":{"w":{"record":"waveform_segment","sample_period":{}}})"), ProfileErr::missing_key},
      {top(R"(,"tables":{"c":{}},"kinds":{"w":{"record":"waveform_segment","rows":"per_sample_obx","map":"header",)"
           R"("channel_type":{"table":"c","default":"x"},"sample_value_type":"NA","sample_period":{"name_contains":"P"}},)"
           R"("l":{"record":"lab_result","family":"patient"}})"),
       ProfileErr::ok},
      {top(R"(,"coding":[{"id":"c","version":"1","sha256":"abc"}])"), ProfileErr::bad_value},
      {top(R"(,"tables":{"t":{"k":"v"}})"), ProfileErr::wrong_type},
      {top(R"(,"tables":{"t":{"k":[1]}})"), ProfileErr::wrong_type},
      {top(R"(,"tables":{"t":{"k":[]}})"), ProfileErr::ok},
      // document
      {R"({"name":"t"})", ProfileErr::missing_key},
      {R"({"profile_format":"1","name":"t"})", ProfileErr::wrong_type},
      {R"({"profile_format":1})", ProfileErr::missing_key},
      {R"({"profile_format":1,"name":""})", ProfileErr::bad_value},
      {R"([])", ProfileErr::wrong_type},
      {top(R"(,"extra":1)"), ProfileErr::unknown_key},
      {top(R"(,"layers":[""])"), ProfileErr::bad_value},
      {top(R"(,"hooks":["swap_hook"])"), ProfileErr::unknown_key},
  };
  for (const auto& c : cases) {
    const LoadResult r = load_profile(c.doc);
    INFO(c.doc);
    INFO("got " << profile_err_name(r.error.code) << " at " << r.error.path);
    CHECK(string(profile_err_name(r.error.code)) == profile_err_name(c.code));
    CHECK(r.ok() == (c.code == ProfileErr::ok));
  }
}

// frugal: verifies REQ-019
TEST_CASE("profile loader reports JSON syntax errors with the reader code and offset") {
  const LoadResult r = load_profile(R"({"profile_format": 1, "name": })");
  CHECK(!r.ok());
  CHECK(r.error.code == ProfileErr::json_syntax);
  CHECK(string(r.error.json_error) == "unexpected_char");
  CHECK(r.error.offset == 30);
  CHECK(r.error.path.empty());
  const LoadResult dup = load_profile(R"({"profile_format":1,"profile_format":1})");
  CHECK(dup.error.code == ProfileErr::json_syntax);
  CHECK(string(dup.error.json_error) == "duplicate_key");
}

// Profile text reaches the outputs unchecked (append_bytes_trusted, ISS-151): the loader must reject invalid UTF-8 anywhere.
// frugal: verifies ISS-151
TEST_CASE("profile loader rejects invalid UTF-8 in any string, keys included", "[profile][utf8][iss151]") {
  const string head = R"({"profile_format":1,"name":")";
  CHECK(load_profile(head + "t\xC3\xA9\"}").ok());
  CHECK(load_profile(head + "\\u00e9 \\ud83d\\ude00\"}").ok());
  struct Case { string json; std::size_t offset; };
  const Case cases[] = {
      {head + "t\xC3\"}", head.size() + 1},                                   // truncated sequence
      {head + "\xC0\x80\"}", head.size()},                                    // overlong NUL
      {head + "\xED\xA0\x80\"}", head.size()},                                // surrogate
      {head + "\xF4\x90\x80\x80\"}", head.size()},                            // above U+10FFFF
      {head + "t\",\"tables\":{\"k\x80\":[]}}", head.size() + 15},            // a key
      {head + "t\",\"tables\":{\"k\":[[\"a\",\"\xFF\"]]}}", head.size() + 24},  // a table cell
  };
  for (const Case& c : cases) {
    const LoadResult r = load_profile(c.json);
    INFO(c.json);
    CHECK(!r.ok());
    CHECK(r.error.code == ProfileErr::json_syntax);
    CHECK(string(r.error.json_error) == "bad_utf8");
    CHECK(r.error.offset == c.offset);
  }
  CHECK(load_profile(head + "\\ud83d\"}").error.json_error == string("bad_unicode"));  // lone surrogate escape
}

// frugal: verifies REQ-019
TEST_CASE("profile regex subset rejects backreferences lookaround named groups and flags") {
  for (const char* ok : {"^[A-Z]\\d{3}(-01)?$", "(?:a|b)+", "[\\1]", "\\d\\w\\s\\b", "a{1,2}?", "^$", "\\\\1"})
    CHECK(regex_in_subset(ok));
  for (const char* bad : {"(a)\\1", "(a)\\k<n>", "(?=x)", "(?!x)", "(?<=x)", "(?<!x)", "(?<n>x)", "(?P<n>x)", "(?i)x",
                          "a\\"})
    CHECK(!regex_in_subset(bad));
}

// frugal: verifies REQ-036
TEST_CASE("profile errors never carry text from the profile") {
  const string canary = "ZQ9canary7PHI";
  const string c = canary;
  const std::vector<string> docs = {
      rules_doc(take("$1 | table_lookup('" + c + "', '')")),
      rules_doc(take("$1 | " + c + "()")),
      rules_doc(R"({"id":"a","take":{"o":"x"},"hook":")" + c + R"("})"),
      rules_doc(take("{" + c + "}")),
      rules_doc(R"({"id":"a","when":{"c1":{"regex":"(()" + c + R"("}},"take":{"o":"x"}})"),
      rules_doc(R"({"id":"a","take":{"o":"x"},")" + c + R"(":1})"),
      rules_doc(R"({"id":")" + c + R"(","take":{"o":"x"}},{"id":")" + c + R"(","when":{"components":2},"take":{"o":"x"}})"),
      rules_doc(take("$1 | recipe('" + c + "', 'o')")),
      rules_doc(take("x"), R"(["bad )" + c + R"( name"])"),
      rules_doc(R"({"id":[")" + c + R"("],"take":{"o":"x"}})"),
      rules_doc(R"({"id":"a","when":{")" + c + R"(":"x"},"take":{"o":"x"}})"),
      rules_doc(R"({"id":"a","when":{"c1":{")" + c + R"(":"x"}},"take":{"o":"x"}})"),
      top(R"(,")" + c + R"(":1)"),
      top(R"(,"tables":{")" + c + R"(":{"k":"v"}})"),
      top(R"(,"vendors":[{"id":"v","match":{"field":")" + c + R"(","starts_with":"x"}}])"),
      top(R"(,"coding":[{"id":"c","version":"1","sha256":")" + c + R"("}])"),
      R"({"profile_format":1,"name":)" + c + "}",
      R"({"profile_format":1,"name":")" + c + R"(","name":"dup"})",
      R"({"profile_format":")" + c + R"(","name":"t"})",
  };
  for (const auto& d : docs) {
    const LoadResult r = load_profile(d);
    INFO(d);
    REQUIRE(!r.ok());
    CHECK(r.error.path.find(canary) == string::npos);
    CHECK(string(profile_err_name(r.error.code)).find(canary) == string::npos);
    CHECK(string(r.error.json_error).find(canary) == string::npos);
  }
}

// frugal: verifies ISS-286
TEST_CASE("the loader ignores the examples key, whatever its shape") {
  for (const char* ex : {R"(,"examples":[{"set":"nope","in":"x","code":"bogus"}])", R"(,"examples":[{"id":"a"},{"id":"a"}])",
                         R"(,"examples":[1,"x",null])", R"(,"examples":{})", R"(,"examples":5)"}) {
    const LoadResult r = load_profile(rules_doc(take("x"), R"(["o"])", ex));
    INFO(ex);
    CHECK(r.ok());
  }
}

// frugal: verifies ISS-288
TEST_CASE("check_site_profile: missing_key at /kinds without a kinds block, ok with one", "[profile][iss288]") {
  const LoadResult bare = load_profile(R"({"profile_format":1,"name":"t"})");
  REQUIRE(bare.ok());
  const ProfileError e = check_site_profile(*bare.profile);
  CHECK(e.code == ProfileErr::missing_key);
  CHECK(e.path == "/kinds");
  const LoadResult with = load_profile(R"({"profile_format":1,"name":"t","kinds":{}})");
  REQUIRE(with.ok());
  CHECK(check_site_profile(*with.profile).ok());
}

// frugal: verifies DES-056
TEST_CASE("header and rejects default to the compiled-in table and all four codes", "[profile][des056]") {
  const LoadResult r = load_profile(top(""));
  REQUIRE(r.ok());
  const Profile& p = *r.profile;
  const char* want[4][5] = {{"pv1_3", "hospital", "unit", "bed", ""},
                            {"pid_3", "mrn", "", "", ""},
                            {"pid_5", "last_name", "first_name", "middle_initial", ""},
                            {"pid_18", "visit", "", "", ""}};
  const std::uint32_t fld[4] = {3, 3, 5, 18};
  for (int i = 0; i < 4; ++i) {
    CHECK(p.header[i].name == want[i][0]);
    CHECK(p.header[i].recipe == want[i][0]);
    CHECK(p.header[i].field.field == fld[i]);
    for (int j = 0; j < 3; ++j) CHECK(p.header[i].outputs[j] == want[i][j + 1]);
  }
  CHECK(p.header[0].field.tag == (0x50u | 0x56u << 8 | 0x31u << 16));  // "PV1"
  CHECK(p.header[1].field.tag == (0x50u | 0x49u << 8 | 0x44u << 16));  // "PID"
  CHECK(p.rejects == kRejectsAll);
  for (Reject c : {Reject::utf8, Reject::parse, Reject::multiple_msh, Reject::missing_pid}) CHECK(p.rejects_on(c));
}

// frugal: verifies DES-056
TEST_CASE("header override and rejects subset load", "[profile][des056]") {
  const string rec = R"("recipes":{"q":{"outputs":["a","b"],"rules":[{"id":"x","take":{"a":"1","b":"2"}}]}})";
  const LoadResult r = load_profile(top(
      "," + rec + R"(,"header":{"pid_3":{"field":"PID.4","recipe":"q","outputs":["b"]}},"rejects":["utf8","parse","multiple_msh"])"));
  REQUIRE(r.ok());
  const Profile& p = *r.profile;
  CHECK(p.header[1].field.field == 4);
  CHECK(p.header[1].recipe == "q");
  CHECK(p.header[1].outputs[0] == "b");
  CHECK(p.header[1].outputs[1].empty());
  CHECK(p.header[0].recipe == "pv1_3");  // untouched slot keeps its default
  CHECK(p.rejects_on(Reject::multiple_msh));
  CHECK_FALSE(p.rejects_on(Reject::missing_pid));
  const LoadResult none = load_profile(top(R"(,"rejects":["parse","utf8"])"));
  REQUIRE(none.ok());
  CHECK(none.profile->rejects == kRejectsMandatory);
}

// frugal: verifies DES-056
TEST_CASE("header and rejects defects name the failing key", "[profile][des056]") {
  const string rec = R"("recipes":{"q":{"outputs":["a"],"rules":[{"id":"x","take":{"a":"1"}}]}},)";
  struct C { string extra; ProfileErr code; const char* path; };
  const C cases[] = {
      {R"("rejects":["parse"])", ProfileErr::missing_key, "/rejects"},
      {R"("rejects":["utf8"])", ProfileErr::missing_key, "/rejects"},
      {R"("rejects":["utf8","parse","bogus"])", ProfileErr::bad_value, "/rejects/2"},
      {R"("rejects":["utf8","parse","utf8"])", ProfileErr::bad_value, "/rejects/2"},
      {R"("rejects":"utf8")", ProfileErr::wrong_type, "/rejects"},
      {R"("header":{"pid_9":{}})", ProfileErr::unknown_key, "/header/[0]"},
      {rec + R"("header":{"pid_3":{"field":"PID.4","recipe":"q","outputs":["a"],"x":1}})", ProfileErr::unknown_key, "/header/pid_3/[3]"},
      {rec + R"("header":{"pid_3":{"field":"PID4","recipe":"q","outputs":["a"]}})", ProfileErr::bad_value, "/header/pid_3/field"},
      {rec + R"("header":{"pid_3":{"field":"PID.4","recipe":"nope","outputs":["a"]}})", ProfileErr::unknown_recipe, "/header/pid_3/recipe"},
      {rec + R"("header":{"pid_3":{"field":"PID.4","recipe":"q","outputs":["zz"]}})", ProfileErr::undefined_output, "/header/pid_3/outputs/0"},
      {rec + R"("header":{"pid_3":{"field":"PID.4","recipe":"q","outputs":[]}})", ProfileErr::bad_value, "/header/pid_3/outputs"},
      {rec + R"("header":{"pid_3":{"field":"PID.4","recipe":"q"}})", ProfileErr::missing_key, "/header/pid_3/outputs"},
  };
  for (const C& c : cases) {
    INFO(c.extra);
    const LoadResult r = load_profile(top("," + c.extra));
    REQUIRE_FALSE(r.ok());
    CHECK(r.error.code == c.code);
    CHECK(r.error.path == c.path);
  }
}
