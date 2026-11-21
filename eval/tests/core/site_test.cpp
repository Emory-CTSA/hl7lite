#include <catch2/catch_test_macros.hpp>
#include "hl7core/testing/source_root.hpp"

#include <fstream>
#include <iterator>
#include <string>
#include <utility>
#include <vector>

#include "hl7core/parse/dispatch/plan_routing.hpp"
#include "hl7core/parse/extract.hpp"
#include "hl7core/parse/sites/site.hpp"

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
  const LoadResult r = load_site(text);
  INFO(site_err_name(r.error.code) << " " << r.error.path);
  REQUIRE(r.ok());
  const Site& p = *r.site;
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
  SiteErr code;
  const char* path;
};
}  // namespace

// frugal: verifies REQ-019
// frugal: verifies REQ-020
TEST_CASE("profile validator fixtures each fail with their own code and path") {
  const FixtureCase cases[] = {
      {"err_unknown_table.json", SiteErr::unknown_table, "/recipes/[0]/rules/0/take/[0]"},
      {"err_duplicate_id.json", SiteErr::duplicate_id, "/recipes/[0]/rules/1/id"},
      {"err_shadowed_rule.json", SiteErr::shadowed_rule, "/recipes/[0]/rules/1"},
      {"err_bad_regex.json", SiteErr::bad_regex, "/recipes/[0]/rules/0/when/c1/regex"},
      {"err_unknown_transform.json", SiteErr::unknown_transform, "/recipes/[0]/rules/0/take/[0]"},
      {"err_undefined_output.json", SiteErr::undefined_output, "/recipes/[0]/rules/0/take/[0]"},
      {"err_component_range.json", SiteErr::component_range, "/recipes/[0]/rules/0/take/[0]"},
      {"err_wrong_type.json", SiteErr::wrong_type, "/recipes/[0]/max_components"},
      {"err_unknown_key.json", SiteErr::unknown_key, "/recipes/[0]/rules/0/[2]"},
      {"err_bad_format.json", SiteErr::bad_format, "/profile_format"},
      {"err_bad_capture.json", SiteErr::bad_capture, "/recipes/[0]/rules/0/take/[0]"},
      {"err_recipe_cycle.json", SiteErr::recipe_cycle, "/recipes/[1]"},
      {"err_unknown_recipe.json", SiteErr::unknown_recipe, "/recipes/[0]/rules/0/take/[0]"},
      {"err_bad_template.json", SiteErr::bad_template, "/recipes/[0]/rules/0/take/[0]"},
      {"err_bad_predicate.json", SiteErr::bad_predicate, "/recipes/[0]/rules/0/when/all"},
      {"err_reserved_name.json", SiteErr::reserved_name, "/recipes/[0]/outputs/0"},
      {"err_bad_snap.json", SiteErr::bad_value, "/tz/repair/0/snap_offset_minutes"},
  };
  for (const auto& c : cases) {
    const string text = read_profile_fixture(c.file);
    INFO(c.file);
    REQUIRE(!text.empty());
    const LoadResult r = load_site(text);
    CHECK(!r.ok());
    CHECK(string(site_err_name(r.error.code)) == site_err_name(c.code));
    CHECK(r.error.path == c.path);
  }
}

namespace {
struct DocCase {
  string doc;
  SiteErr code;
};
}  // namespace

// frugal: verifies REQ-019
TEST_CASE("profile validator classifies template transform and predicate defects") {
  const string wild = R"({"id":"a","when":{"c1":{"regex":"^(x)(y)$"}},"take":{"o":"%2"}})";
  const std::vector<DocCase> cases = {
      // templates
      {rules_doc(take("$")), SiteErr::bad_template},
      {rules_doc(take("{abc")), SiteErr::bad_template},
      {rules_doc(take("{a b}")), SiteErr::bad_template},
      {rules_doc(take("}")), SiteErr::bad_template},
      {rules_doc(take("%")), SiteErr::bad_template},
      {rules_doc(take("%1")), SiteErr::bad_capture},
      {rules_doc(wild), SiteErr::ok},
      {rules_doc(R"({"id":"a","when":{"c1":{"regex":"^(x)$"}},"take":{"o":"%2"}})"), SiteErr::bad_capture},
      {rules_doc(take("$65")), SiteErr::component_range},
      {rules_doc(take("{o}")), SiteErr::undefined_output},
      {rules_doc(R"({"id":"a","take":{"zz":"x"}})"), SiteErr::undefined_output},
      {rules_doc(take("$1 | take_before('a', 'b')")), SiteErr::bad_template},
      {rules_doc(take("$1 | ")), SiteErr::bad_template},
      {rules_doc(take("$1 | take_before(")), SiteErr::bad_template},
      {rules_doc(take("$1 | take_before('x)")), SiteErr::bad_template},
      {rules_doc(take("$1 | nope")), SiteErr::unknown_transform},
      // R7: steps outside the fixed vocabulary are unknown transforms
      {rules_doc(take("$1 | trim")), SiteErr::unknown_transform},
      {rules_doc(take("$1 | upper")), SiteErr::unknown_transform},
      {rules_doc(take("$1 | lower")), SiteErr::unknown_transform},
      {rules_doc(take("$1 | prefix('x')")), SiteErr::unknown_transform},
      {rules_doc(take("$1 | suffix('x')")), SiteErr::unknown_transform},
      {rules_doc(take("$1 | replace('a', 'b')")), SiteErr::unknown_transform},
      {rules_doc(take("$1 | zero_pad(3)")), SiteErr::unknown_transform},
      {rules_doc(take("$1 | int_pad(3)")), SiteErr::unknown_transform},
      {rules_doc(take("$1 | take_after('-')")), SiteErr::unknown_transform},
      {rules_doc(take("$1 | take_before('')")), SiteErr::bad_value},
      {rules_doc(take("$1 | table_lookup('t', '', 5000)")), SiteErr::bad_value},
      {rules_doc(take("$1 | table_lookup('t', '', '1')")), SiteErr::bad_template},
      {rules_doc(take("$1 | table_lookup('t', '', x)")), SiteErr::bad_template},
      {rules_doc(take("$1 | table_lookup('t', '', 1) | take_before('-')")), SiteErr::ok},
      {rules_doc(take("$1 | regex_rewrite('(', 'x')")), SiteErr::bad_regex},
      {rules_doc(take("$1 | table_lookup('t', '{nope}')")), SiteErr::undefined_output},
      // regex subset
      {rules_doc(R"j({"id":"a","when":{"c1":{"regex":"(?=a)"}},"take":{"o":"x"}})j"), SiteErr::bad_regex},
      {rules_doc(R"j({"id":"a","when":{"c1":{"regex":"(?!a)"}},"take":{"o":"x"}})j"), SiteErr::bad_regex},
      {rules_doc(R"({"id":"a","when":{"c1":{"regex":"(?<=a)b"}},"take":{"o":"x"}})"), SiteErr::bad_regex},
      {rules_doc(R"({"id":"a","when":{"c1":{"regex":"(?<!a)b"}},"take":{"o":"x"}})"), SiteErr::bad_regex},
      {rules_doc(R"j({"id":"a","when":{"c1":{"regex":"(?<n>a)"}},"take":{"o":"x"}})j"), SiteErr::bad_regex},
      {rules_doc(R"({"id":"a","when":{"c1":{"regex":"(a)\\1"}},"take":{"o":"x"}})"), SiteErr::bad_regex},
      {rules_doc(R"({"id":"a","when":{"c1":{"regex":"(a"}},"take":{"o":"x"}})"), SiteErr::bad_regex},
      {rules_doc(R"({"id":"a","when":{"c1":{"regex":"[a"}},"take":{"o":"x"}})"), SiteErr::bad_regex},
      {rules_doc(R"({"id":"a","when":{"c1":{"regex":"^[A-Z]\\d{3}(?:-01)?$"}},"take":{"o":"x"}})"), SiteErr::ok},
      // predicates
      {rules_doc(R"({"id":"a","when":{"c0":"x"},"take":{"o":"x"}})"), SiteErr::bad_predicate},
      {rules_doc(R"({"id":"a","when":{"c65":"x"},"take":{"o":"x"}})"), SiteErr::bad_predicate},
      {rules_doc(R"({"id":"a","when":{"components":0},"take":{"o":"x"}})"), SiteErr::bad_value},
      {rules_doc(R"({"id":"a","when":{"components":65},"take":{"o":"x"}})"), SiteErr::bad_value},
      {rules_doc(R"({"id":"a","when":{"components":[]},"take":{"o":"x"}})"), SiteErr::bad_value},
      {rules_doc(R"({"id":"a","when":{"components":"2"},"take":{"o":"x"}})"), SiteErr::wrong_type},
      {rules_doc(R"({"id":"a","when":{"c1":{}},"take":{"o":"x"}})"), SiteErr::bad_predicate},
      {rules_doc(R"({"id":"a","when":{"c1":{"bogus":"x"}},"take":{"o":"x"}})"), SiteErr::unknown_key},
      {rules_doc(R"({"id":"a","when":{"c1":5},"take":{"o":"x"}})"), SiteErr::wrong_type},
      {rules_doc(R"({"id":"a","when":{"c1":{"icase":"yes","equals":"a"}},"take":{"o":"x"}})"), SiteErr::wrong_type},
      {rules_doc(R"({"id":"a","when":{"c1":{"in_table":"nope"}},"take":{"o":"x"}})"), SiteErr::unknown_table},
      {rules_doc(R"({"id":"a","when":{"c1":{"in_table":"t"}},"take":{"o":"x"}})"), SiteErr::ok},
      {rules_doc(R"({"id":"a","when":{"c1":{"one_of":[1]}},"take":{"o":"x"}})"), SiteErr::wrong_type},
      {rules_doc(R"({"id":"a","when":{"zzz":"x"},"take":{"o":"x"}})"), SiteErr::undefined_output},
      {rules_doc(R"({"id":"a","when":{"o":"x"},"take":{"o":"x"}})"), SiteErr::undefined_output},  // not yet produced
      {rules_doc(R"({"id":"a","when":{"not":[]},"take":{"o":"x"}})"), SiteErr::wrong_type},
      {rules_doc(R"({"id":"a","when":{"any":{}},"take":{"o":"x"}})"), SiteErr::wrong_type},
      {rules_doc(R"({"id":"a","when":{"any":[]},"take":{"o":"x"}})"), SiteErr::bad_predicate},
      {rules_doc(R"({"id":"a","when":{"test":{"equals":"a"}},"take":{"o":"x"}})"), SiteErr::missing_key},
      {rules_doc(R"({"id":"a","when":{"test":{"of":"{o}","equals":"a"}},"take":{"o":"x"}})"), SiteErr::undefined_output},
      // rules
      {rules_doc(R"({"id":"a"})"), SiteErr::bad_value},
      {rules_doc(R"({"id":"a","fail":true,"take":{"o":"x"}})"), SiteErr::bad_value},
      {rules_doc(R"({"id":"","take":{"o":"x"}})"), SiteErr::bad_value},
      {rules_doc(R"({"take":{"o":"x"}})"), SiteErr::missing_key},
      {rules_doc(R"({"id":["a"],"take":{"o":"x"}})"), SiteErr::wrong_type},
      {rules_doc(R"({"id":"a","take":{"o":"x"},"hook":"h"})"), SiteErr::unknown_key},   // hooks were removed (R13)
      {rules_doc(R"({"id":"a","take":{"o":"x"},"then":[{"when":{"o":"x"}}]})"), SiteErr::missing_key},
      {rules_doc(R"({"id":"a","take":{"o":"x"},"then":[{"set":{}}]})"), SiteErr::bad_value},
      {rules_doc(R"({"id":"a","take":{"o":"x"},"then":[{"set":{"o":"{o}!"},"bogus":1}]})"), SiteErr::unknown_key},
      {rules_doc(R"({"id":"a","take":{"o":"x"},"then":[{"when":{"o":"x"},"set":{"o":"{o}!"}}]})"), SiteErr::ok},
      // recipe sets
      {rules_doc(take("x"), "[]"), SiteErr::bad_value},
      {rules_doc(take("x"), R"(["o","o"])"), SiteErr::duplicate_id},
      {rules_doc(take("x"), R"(["o","c3"])"), SiteErr::reserved_name},
      {rules_doc(take("x"), R"(["o","not"])"), SiteErr::reserved_name},
      {rules_doc(take("x"), R"(["a-b"])"), SiteErr::bad_value},
      {top(R"(,"recipes":{"r":{"outputs":["o"],"max_components":0,"rules":[]}})"), SiteErr::bad_value},
      {top(R"(,"recipes":{"r":{"outputs":["o"],"max_components":65,"rules":[]}})"), SiteErr::bad_value},
      {top(R"(,"recipes":{"r":{"rules":[]}})"), SiteErr::missing_key},
      {top(R"(,"recipes":{"":{"outputs":["o"],"rules":[]}})"), SiteErr::bad_value},
      // tz
      {top(R"(,"tz":{"zone":"X/Y","fixed_offset_minutes":0})"), SiteErr::bad_value},
      {top(R"(,"tz":{})"), SiteErr::bad_value},
      {top(R"(,"tz":{"fixed_offset_minutes":1440})"), SiteErr::bad_value},
      {top(R"(,"tz":{"fixed_offset_minutes":-300})"), SiteErr::ok},
      {top(R"(,"tz":{"zone":"X/Y","repair":[{"snap_offset_minutes":60}]})"), SiteErr::bad_value},
      {top(R"(,"tz":{"zone":"X/Y","repair":[{"snap_offset_minutes":0}]})"), SiteErr::bad_value},
      {top(R"(,"tz":{"zone":"X/Y","repair":[{"snap_offset_minutes":8}]})"), SiteErr::bad_value},
      {top(R"(,"tz":{"zone":"X/Y","repair":[{"snap_offset_minutes":7}]})"), SiteErr::ok},
      {top(R"(,"tz":{"zone":"X/Y","repair":[{}]})"), SiteErr::missing_key},
      // vendors, dispatch, examples, coding, tables
      {top(R"(,"vendors":[{"id":"v","default":true},{"id":"v","default":true}])"), SiteErr::duplicate_id},
      {top(R"(,"vendors":[{"id":"v","match":{"starts_with":"x"}}])"), SiteErr::missing_key},
      {top(R"(,"vendors":[{"id":"v","match":{"field":"OBR21","starts_with":"x"}}])"), SiteErr::bad_value},
      {top(R"(,"vendors":[{"id":"v","match":{"field":"obr.1","starts_with":"x"}}])"), SiteErr::bad_value},
      {top(R"(,"vendors":[{"id":"v","match":{"field":"OBR.21"}}])"), SiteErr::bad_predicate},
      {top(R"(,"vendors":[{"id":"v"}])"), SiteErr::missing_key},
      {top(R"(,"vendors":[{"id":"v","match":{"field":"OBR.21","starts_with":"x"},"codes":{"r":1}}])"), SiteErr::wrong_type},
      {top(R"(,"dispatch":[{"id":"d","field":"OBR.4","when":{"o":"x"},"kind":"k"}])"), SiteErr::undefined_output},
      {top(R"(,"dispatch":[{"id":"d","field":"OBR","kind":"k"}])"), SiteErr::bad_value},
      {top(R"(,"dispatch":[{"id":"d","field":"OBR.4","kind":"k"},{"id":"d","field":"OBR.4","kind":"k"}])"),
       SiteErr::duplicate_id},
      // dispatch `requires` and `kinds` (REQ-068)
      {top(R"(,"dispatch":[{"id":"d","field":"OBR.4","kind":"k","requires":{"field":"MSH.9","when":{"c1":"ORU"}}}])"),
       SiteErr::ok},
      {top(R"(,"dispatch":[{"id":"d","field":"OBR.4","kind":"k","requires":{"when":{"c1":"ORU"}}}])"), SiteErr::missing_key},
      {top(R"(,"dispatch":[{"id":"d","field":"OBR.4","kind":"k","requires":{"field":"MSH9"}}])"), SiteErr::bad_value},
      {top(R"(,"dispatch":[{"id":"d","field":"OBR.4","kind":"k","requires":{"field":"MSH.9","x":1}}])"), SiteErr::unknown_key},
      {top(R"(,"dispatch":[{"id":"d","field":"OBR.4","kind":"k","requires":"MSH.9"}])"), SiteErr::wrong_type},
      {top(R"(,"kinds":{})"), SiteErr::ok},
      {top(R"(,"kinds":[])"), SiteErr::wrong_type},
      {top(R"(,"kinds":{"v":{}})"), SiteErr::missing_key},
      {top(R"(,"kinds":{"v":{"record":"nope"}})"), SiteErr::bad_value},
      {top(R"(,"kinds":{"v":{"output":"numeric_sample"}})"), SiteErr::unknown_key},   // ABI 6 (R22): the key is `record`
      {top(R"(,"kinds":{"v":{"record":"numeric_sample","x":1}})"), SiteErr::unknown_key},
      {top(R"(,"kinds":{"v":{"record":"numeric_sample","rows":"per_sample_obx"}})"), SiteErr::bad_value},
      {top(R"(,"kinds":{"v":{"record":"numeric_sample","family":"adt"}})"), SiteErr::bad_value},
      {top(R"(,"kinds":{"v":{"record":"numeric_sample","map":["header","pid"]}})"), SiteErr::bad_value},
      {top(R"(,"kinds":{"a":{"record":"adt_event","map":["obx_codes"]}})"), SiteErr::bad_value},
      {top(R"(,"kinds":{"v":{"record":"numeric_sample","channel_type":{"table":"none"}}})"), SiteErr::unknown_table},
      {top(R"(,"kinds":{"v":{"record":"numeric_sample","sample_value_type":"NA"}})"), SiteErr::unknown_key},
      {top(R"(,"kinds":{"w":{"record":"waveform_segment","sample_period":{"name_contains":"P","unit":"furlong"}}})"),   // frugal: verifies ISS-410  a unit outside the table (was: not ms)
       SiteErr::bad_value},
      {top(R"(,"kinds":{"w":{"record":"waveform_segment","sample_period":{}}})"), SiteErr::missing_key},
      {top(R"(,"tables":{"c":{}},"kinds":{"w":{"record":"waveform_segment","rows":"per_sample_obx","map":"header",)"
           R"("channel_type":{"table":"c","default":"x"},"sample_value_type":"NA","sample_period":{"name_contains":"P"}},)"
           R"("l":{"record":"lab_result","family":"patient"}})"),
       SiteErr::ok},
      {top(R"(,"coding":[{"id":"c","version":"1","sha256":"abc"}])"), SiteErr::bad_value},
      {top(R"(,"tables":{"t":{"k":"v"}})"), SiteErr::wrong_type},
      {top(R"(,"tables":{"t":{"k":[1]}})"), SiteErr::wrong_type},
      {top(R"(,"tables":{"t":{"k":[]}})"), SiteErr::ok},
      // document
      {R"({"name":"t"})", SiteErr::missing_key},
      {R"({"profile_format":"1","name":"t"})", SiteErr::wrong_type},
      {R"({"profile_format":1})", SiteErr::missing_key},
      {R"({"profile_format":1,"name":""})", SiteErr::bad_value},
      {R"([])", SiteErr::wrong_type},
      {top(R"(,"extra":1)"), SiteErr::unknown_key},
      {top(R"(,"layers":[""])"), SiteErr::bad_value},
      {top(R"(,"hooks":["swap_hook"])"), SiteErr::unknown_key},
  };
  for (const auto& c : cases) {
    const LoadResult r = load_site(c.doc);
    INFO(c.doc);
    INFO("got " << site_err_name(r.error.code) << " at " << r.error.path);
    CHECK(string(site_err_name(r.error.code)) == site_err_name(c.code));
    CHECK(r.ok() == (c.code == SiteErr::ok));
  }
}

// frugal: verifies REQ-019
TEST_CASE("profile loader reports JSON syntax errors with the reader code and offset") {
  const LoadResult r = load_site(R"({"profile_format": 1, "name": })");
  CHECK(!r.ok());
  CHECK(r.error.code == SiteErr::json_syntax);
  CHECK(string(r.error.json_error) == "unexpected_char");
  CHECK(r.error.offset == 30);
  CHECK(r.error.path.empty());
  const LoadResult dup = load_site(R"({"profile_format":1,"profile_format":1})");
  CHECK(dup.error.code == SiteErr::json_syntax);
  CHECK(string(dup.error.json_error) == "duplicate_key");
}

// Site text reaches the outputs unchecked (append_bytes_trusted, ISS-151): the loader must reject invalid UTF-8 anywhere.
// frugal: verifies ISS-151
TEST_CASE("profile loader rejects invalid UTF-8 in any string, keys included", "[profile][utf8][iss151]") {
  const string head = R"({"profile_format":1,"name":")";
  CHECK(load_site(head + "t\xC3\xA9\"}").ok());
  CHECK(load_site(head + "\\u00e9 \\ud83d\\ude00\"}").ok());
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
    const LoadResult r = load_site(c.json);
    INFO(c.json);
    CHECK(!r.ok());
    CHECK(r.error.code == SiteErr::json_syntax);
    CHECK(string(r.error.json_error) == "bad_utf8");
    CHECK(r.error.offset == c.offset);
  }
  CHECK(load_site(head + "\\ud83d\"}").error.json_error == string("bad_unicode"));  // lone surrogate escape
}

// frugal: verifies REQ-019
TEST_CASE("profile regex subset rejects backreferences lookaround named groups and flags") {
  for (const char* ok : {"^[A-Z]\\d{3}(-01)?$", "(?:a|b)+", "\\d\\w\\s\\b", "a{1,2}?", "^$", "\\\\1"})
    CHECK(regex_in_subset(ok));
  for (const char* bad : {"(a)\\1", "(a)\\k<n>", "(?=x)", "(?!x)", "(?<=x)", "(?<!x)", "(?<n>x)", "(?P<n>x)", "(?i)x",
                          "a\\", "[\\1]"})
    CHECK(!regex_in_subset(bad));
}

// frugal: verifies REQ-019
TEST_CASE("profile loader rejects the regex forms outside the explicit grammar with bad_regex at their path", "[iss392]") {
  // matcher_test.cpp checks the grammar itself; here each class of new reject reaches the loader's error path
  for (const string re : {"\\\\0", "\\\\cA", "\\\\u0041", "\\\\q", "[[:alpha:]]", "[]", "[^]", "a{", "}", "]", "a**", "^*",
                          "[z-a]", "[\\\\d-z]", "a{1001}", "(?:a{100}){11}", "(a*)*", "(?:a|)+", "[\\\\x80]"}) {
    INFO(re);
    const LoadResult r = load_site(rules_doc(R"({"id":"a","when":{"c1":{"regex":")" + re + R"("}},"take":{"o":"x"}})"));
    CHECK(r.error.code == SiteErr::bad_regex);
    CHECK(r.error.path == "/recipes/[0]/rules/0/when/c1/regex");
  }
  const LoadResult rw = load_site(rules_doc(take("$1 | regex_rewrite('(?:x?)*', 'y')")));
  CHECK(rw.error.code == SiteErr::bad_regex);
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
    const LoadResult r = load_site(d);
    INFO(d);
    REQUIRE(!r.ok());
    CHECK(r.error.path.find(canary) == string::npos);
    CHECK(string(site_err_name(r.error.code)).find(canary) == string::npos);
    CHECK(string(r.error.json_error).find(canary) == string::npos);
  }
}

// frugal: verifies ISS-286
TEST_CASE("the loader ignores the examples key, whatever its shape") {
  for (const char* ex : {R"(,"examples":[{"set":"nope","in":"x","code":"bogus"}])", R"(,"examples":[{"id":"a"},{"id":"a"}])",
                         R"(,"examples":[1,"x",null])", R"(,"examples":{})", R"(,"examples":5)"}) {
    const LoadResult r = load_site(rules_doc(take("x"), R"(["o"])", ex));
    INFO(ex);
    CHECK(r.ok());
  }
}

// frugal: verifies ISS-288
TEST_CASE("check_site: missing_key at /kinds without a kinds block, ok with one", "[profile][iss288]") {
  const LoadResult bare = load_site(R"({"profile_format":1,"name":"t"})");
  REQUIRE(bare.ok());
  const SiteError e = check_site(*bare.site);
  CHECK(e.code == SiteErr::missing_key);
  CHECK(e.path == "/kinds");
  const LoadResult with = load_site(R"({"profile_format":1,"name":"t","kinds":{}})");
  REQUIRE(with.ok());
  CHECK(check_site(*with.site).ok());
}

// frugal: verifies DES-056
TEST_CASE("header and rejects default to the compiled-in table and all four codes", "[profile][des056]") {
  const LoadResult r = load_site(top(""));
  REQUIRE(r.ok());
  const Site& p = *r.site;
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
  const LoadResult r = load_site(top(
      "," + rec + R"(,"header":{"pid_3":{"field":"PID.4","recipe":"q","outputs":["b"]}},"rejects":["utf8","parse","multiple_msh"])"));
  REQUIRE(r.ok());
  const Site& p = *r.site;
  CHECK(p.header[1].field.field == 4);
  CHECK(p.header[1].recipe == "q");
  CHECK(p.header[1].outputs[0] == "b");
  CHECK(p.header[1].outputs[1].empty());
  CHECK(p.header[0].recipe == "pv1_3");  // untouched slot keeps its default
  CHECK(p.rejects_on(Reject::multiple_msh));
  CHECK_FALSE(p.rejects_on(Reject::missing_pid));
  const LoadResult none = load_site(top(R"(,"rejects":["parse","utf8"])"));
  REQUIRE(none.ok());
  CHECK(none.site->rejects == kRejectsMandatory);
}

// frugal: verifies DES-056
TEST_CASE("header and rejects defects name the failing key", "[profile][des056]") {
  const string rec = R"("recipes":{"q":{"outputs":["a"],"rules":[{"id":"x","take":{"a":"1"}}]}},)";
  struct C { string extra; SiteErr code; const char* path; };
  const C cases[] = {
      {R"("rejects":["parse"])", SiteErr::missing_key, "/rejects"},
      {R"("rejects":["utf8"])", SiteErr::missing_key, "/rejects"},
      {R"("rejects":["utf8","parse","bogus"])", SiteErr::bad_value, "/rejects/2"},
      {R"("rejects":["utf8","parse","utf8"])", SiteErr::bad_value, "/rejects/2"},
      {R"("rejects":"utf8")", SiteErr::wrong_type, "/rejects"},
      {R"("header":{"pid_9":{}})", SiteErr::unknown_key, "/header/[0]"},
      {rec + R"("header":{"pid_3":{"field":"PID.4","recipe":"q","outputs":["a"],"x":1}})", SiteErr::unknown_key, "/header/pid_3/[3]"},
      {rec + R"("header":{"pid_3":{"field":"PID4","recipe":"q","outputs":["a"]}})", SiteErr::bad_value, "/header/pid_3/field"},
      {rec + R"("header":{"pid_3":{"field":"PID.4","recipe":"nope","outputs":["a"]}})", SiteErr::unknown_recipe, "/header/pid_3/recipe"},
      {rec + R"("header":{"pid_3":{"field":"PID.4","recipe":"q","outputs":["zz"]}})", SiteErr::undefined_output, "/header/pid_3/outputs/0"},
      {rec + R"("header":{"pid_3":{"field":"PID.4","recipe":"q","outputs":[]}})", SiteErr::bad_value, "/header/pid_3/outputs"},
      {rec + R"("header":{"pid_3":{"field":"PID.4","recipe":"q"}})", SiteErr::missing_key, "/header/pid_3/outputs"},
  };
  for (const C& c : cases) {
    INFO(c.extra);
    const LoadResult r = load_site(top("," + c.extra));
    REQUIRE_FALSE(r.ok());
    CHECK(r.error.code == c.code);
    CHECK(r.error.path == c.path);
  }
}

// ISS-410 (L5): options.default_version names the table of an empty or unknown MSH-12; absent: the latest generated version.
// frugal: verifies ISS-410
TEST_CASE("site: options.default_version", "[site][iss410]") {
  const PlanRoutingTable& rt = PlanRoutingTable::builtin();
  const unsigned latest = rt.latest_version();
  const unsigned v251 = static_cast<unsigned>(rt.version_find("2.5.1"));
  REQUIRE(rt.version_find("2.5.1") >= 0);
  REQUIRE(v251 != latest);
  CHECK(rt.version_find("9.9") == -1);
  CHECK(rt.version_index("", 3) == 3);
  CHECK(rt.version_index("") == latest);
  const LoadResult none = load_site(top(""));
  REQUIRE(none.ok());
  CHECK(none.site->default_version_index() == latest);
  const LoadResult set = load_site(top(R"(,"options":{"default_version":"2.5.1"})"));
  REQUIRE(set.ok());
  CHECK(set.site->default_version_index() == v251);
  const LoadResult bad = load_site(top(R"(,"options":{"default_version":"9.9"})"));
  REQUIRE_FALSE(bad.ok());
  CHECK(bad.error.code == SiteErr::bad_value);
  CHECK(bad.error.path == "/options/default_version");
  CHECK(load_site(top(R"(,"options":{"default_version":5})")).error.code == SiteErr::wrong_type);
  // the extractor takes the profile's version for an empty or unknown MSH-12, and the named one otherwise
  ParsePlanExtractor ex{EngineContext()};
  Message m, k;
  REQUIRE(parse("MSH|^~\\&|a|b|c|d|20240101||ADT^A01|1|P|\rPID|1\r", m).ok());
  REQUIRE(parse("MSH|^~\\&|a|b|c|d|20240101||ADT^A01|1|P|2.3\rPID|1\r", k).ok());
  ex.set_value_rules(set.site);
  ex.begin(m);
  CHECK(ex.version() == v251);
  ex.begin(k);
  CHECK(ex.version() == static_cast<unsigned>(rt.version_find("2.3")));
  ex.set_value_rules(none.site);
  ex.begin(m);
  CHECK(ex.version() == latest);
}
