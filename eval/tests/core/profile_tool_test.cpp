// hl7core-profile library and CLI: YAML authoring, layer merge, coding tables, examples (REQ-018, 019, 038, 039).
#include <catch2/catch_test_macros.hpp>
#include "hl7core/testing/source_root.hpp"

#include <unistd.h>

#include <filesystem>
#include <fstream>
#include <iterator>
#include <sstream>
#include <string>
#include <vector>

#include "golden_replay.hpp"
#include "coding_compile.hpp"
#include "coding.hpp"
#include "hl7core/parse/dispatch/engines/registry.hpp"
#include "hl7core/parse/sites/json.hpp"
#include "hl7core/parse/sites/site.hpp"
#include "hl7core/parse/sites/recipe.hpp"
#include "profile_yaml.hpp"

using namespace hl7core;
using namespace hl7core::profile_tool;
using std::string;
namespace fs = std::filesystem;

namespace {

const string kFix = HL7CORE_PROFILE_FIXTURES_DIR;
const string kProfiles = HL7CORE_PROFILES_DIR;
const string kGolden = HL7CORE_GOLDEN_DIR;

struct TmpDir {
  fs::path dir;
  TmpDir() {
    static int n = 0;
    dir = fs::temp_directory_path() / ("hl7core_ptool_" + std::to_string(::getpid()) + "_" + std::to_string(n++));
    fs::create_directories(dir);
  }
  ~TmpDir() {
    std::error_code ec;
    fs::remove_all(dir, ec);
  }
  string path(const string& name) const { return (dir / name).string(); }
  string write(const string& name, const string& text) const {
    const fs::path p = dir / name;
    fs::create_directories(p.parent_path());
    std::ofstream(p, std::ios::binary) << text;
    return p.string();
  }
};

string slurp(const string& path) {
  std::ifstream f(path, std::ios::binary);
  return string(std::istreambuf_iterator<char>(f), {});
}

struct Run {
  int rc;
  string out, err;
};
Run cli(std::vector<string> args) {
  std::vector<const char*> argv = {"hl7core-profile"};
  for (const string& a : args) argv.push_back(a.c_str());
  std::ostringstream o, e;
  const int rc = cli_main(static_cast<int>(argv.size()), argv.data(), o, e);
  return {rc, o.str(), e.str()};
}

// A single-file profile with one recipe set `r` whose rules are `rules_yaml` (indented list items).
string mini(const string& rules_yaml) {
  return "name: t\nrecipes:\n  r:\n    outputs: [o]\n    rules:\n" + rules_yaml;
}

std::vector<string> rule_ids(const Site& p, const char* set = "r") {
  std::vector<string> ids;
  for (const Rule& r : p.recipe(set)->rules) ids.push_back(r.id);
  return ids;
}

}  // namespace

// frugal: verifies REQ-019
TEST_CASE("profile tool: yaml_coercible flags what a YAML reader would coerce", "[profile_tool]") {
  for (const char* s : {"yes", "No", "NO", "on", "OFF", "true", "False", "null", "NULL", "~", "", "y", "N", "0", "0123",
                        "10001", "-5", "+7", "1e3", "1E3", "1.5", ".5", "1.", "1_000", "0x1F", "0o17", "0b101", ".inf",
                        ".NaN", "1:30", "2001-12-14", "1,000"})
    CHECK(yaml_coercible(s));
  for (const char* s : {"4G", "T4?\?-01", "EUH-4G", "41ICU", "4107-01", "NORTH", "a1", "1e", "0x", "10-20", "x:y", "e3",
                        "Hospital", "none", "nope", "1.2.3", "MDC_ECG"})
    CHECK_FALSE(yaml_coercible(s));
}

// frugal: verifies REQ-019
// frugal: verifies DES-020
TEST_CASE("profile tool: site_a.yaml compiles to the site_a.json profile", "[profile_tool]") {
  Options opt;
  Compiled c;
  const ToolError e = check_yaml(kFix + "/site_a.yaml", opt, c);
  INFO(e.code << " " << e.path << " " << e.file);
  REQUIRE(e.ok());
  REQUIRE(c.profile);
  CHECK(c.layers == std::vector<string>{"base", "vendor/alpha", "site_a"});
  CHECK(c.examples_run == c.examples.size());
  CHECK(c.examples_run == 21);
  CHECK(c.json.find("\"examples\"") == string::npos);  // frugal: verifies ISS-286 (the compiled JSON carries none)

  // semantic equality with the hand-written compiled fixture; the only difference is the recorded layer name
  string mine = c.json;
  const string from = "[\"base\",\"vendor/alpha\",\"site_a\"]";
  const auto at = mine.find(from);
  REQUIRE(at != string::npos);
  mine.replace(at, from.size(), "[\"base\",\"vendor/alpha\",\"site/a\"]");
  json::Document a, b;
  REQUIRE(a.parse(mine).ok());
  REQUIRE(b.parse(slurp(kFix + "/site_a.json")).ok());
  // (the hand-written fixture also carries `examples`, which the compiled form does not)
  std::size_t shared = 0;
  b.root().each_member([&](std::string_view key, json::Value v) {
    if (key == "examples") return;
    ++shared;
    const json::Value m = a.root().find(key);
    INFO(key);
    REQUIRE(m);
    CHECK(json::equal(m, v));
  });
  CHECK(shared == a.root().size());

  // order that carries meaning survives: take assigns in key order
  CHECK(c.json.find("\"take\":{\"hospital\":\"$4\",\"unit\":\"$9\",\"bed\":\"$3\"}") != string::npos);
  // canonical: compiling again gives the same bytes
  Compiled again;
  REQUIRE(check_yaml(kFix + "/site_a.yaml", opt, again).ok());
  CHECK(again.json == c.json);

  // through the loader the two profiles behave the same: same examples pass, same sizes
  LoadResult ref = load_site(slurp(kFix + "/site_a.json"));
  REQUIRE(ref.ok());
  CHECK(ref.site->recipes.size() == c.profile->recipes.size());
  CHECK(ref.site->tables.size() == c.profile->tables.size());
  CHECK(ref.site->vendors.size() == c.profile->vendors.size());
  CHECK(ref.site->dispatch.size() == c.profile->dispatch.size());
  std::vector<Example> ref_examples;
  REQUIRE(parse_examples(*ref.site, slurp(kFix + "/site_a.json"), ref_examples).ok());
  CHECK(ref_examples.size() == 21);
  CHECK(check_examples(ref.site, ref_examples).empty());   // frugal: verifies REQ-021 (the fixture examples cover every legacy construct)
  CHECK(check_examples(c.profile, c.examples).empty());
}

// frugal: verifies REQ-018
TEST_CASE("profile tool: layer merge ops", "[profile_tool]") {
  TmpDir t;
  t.write("base.yaml",
          "name: base\ntz: {zone: UTC}\n"
          "tables:\n  u: {a: [1x], b: [2x]}\n  v: {k: [one]}\n"
          "recipes:\n  r:\n    outputs: [o]\n    max_components: 3\n    rules:\n"
          "      - {id: a, when: {components: 1}, take: {o: \"$1\"}}\n"
          "      - {id: b, when: {components: 2}, take: {o: \"$2\"}}\n"
          "      - {id: c, take: {o: \"c\"}}\n"
          "vendors:\n  - {id: v1, match: {field: OBR.21, starts_with: A}, codes: {mrn: \"1\"}}\n"
          "  - {id: v2, default: true, codes: {mrn: \"2\"}}\n"
          "dispatch:\n  - {id: d1, field: OBR.4, when: {c2: W}, kind: waveform}\n"
          "value_rules:\n  - {id: w1, engine: f64, tests: [{field: MSH.9, when: {c1: ORU}}, {field: OBX.3, when: {c1: BIG}}]}\n"
          "  - {id: w2, engine: i16, fields: [OBX.5, PV1.2], tests: [{field: MSH.4, when: {c1: X}}]}\n");
  t.write("mid.yaml",
          "name: mid\nextends: [base]\ntables:\n  u: {b: [2y], c: [3y]}\n"
          "recipes:\n  r:\n    rules:\n"
          "      - {op: insert_before, before: b, id: a2, when: {components: 3}, take: {o: \"$3\"}}\n"
          "      - {op: disable, id: c}\n");
  t.write("site.yaml",
          "name: site\nextends: [base, mid]\ntz: {zone: America/New_York}\n"
          "tables:\n  u: {a: [1z]}\n"
          "recipes:\n  r:\n"
          "    rules:\n"
          "      - {op: replace, id: a, when: {components: 1}, take: {o: \"X\"}}\n"
          "      - {id: z, take: {o: \"z\"}}\n"
          "      - {op: append, id: last, when: {components: 5}, take: {o: \"y\"}}\n"
          "      - {op: insert_before, before: z, id: pre_z, when: {components: 4}, take: {o: \"p\"}}\n"
          "vendors:\n  - {id: v2, default: true, codes: {mrn: \"22\"}}\n  - {id: v3, match: {field: PID.1, equals: \"B\"}, codes: {mrn: \"3\"}}\n"
          "  - {op: insert_before, before: v1, id: v0, match: {field: OBR.21, starts_with: Z}, codes: {mrn: \"0\"}}\n"
          "dispatch:\n  - {id: d1, field: OBR.4, when: {c2: W2}, kind: wave2}\n  - {op: disable, id: d1}\n"
          "value_rules:\n  - {id: w1, engine: i32, tests: [{field: MSH.9, when: {c1: ADT}}]}\n  - {op: disable, id: w2}\n");
  Options opt;
  Compiled c;
  const ToolError e = check_yaml(t.path("site.yaml"), opt, c);
  INFO(e.code << " " << e.path << " " << e.file);
  REQUIRE(e.ok());
  const Site& p = *c.profile;
  // base applied once although both mid and site extend it; layer names recorded in application order
  CHECK(c.layers == std::vector<string>{"base", "mid", "site"});
  // rules: base a,b,c -> mid: a, a2, b (c gone) -> site: a replaced in place, then z, y appended, pre_z before z
  CHECK(rule_ids(p) == std::vector<string>{"a", "a2", "b", "pre_z", "z", "last"});
  CHECK(p.recipe("r")->max_components == 3);  // later layers that do not say keep the earlier value
  // tz: the later layer wins as a whole
  CHECK(p.tz.zone == "America/New_York");
  // tables merge by key, later wins
  const Table* u = p.table("u");
  REQUIRE(u);
  CHECK((*u->find("a"))[0] == "1z");
  CHECK((*u->find("b"))[0] == "2y");
  CHECK((*u->find("c"))[0] == "3y");
  CHECK(p.table("v") != nullptr);
  // vendors merge by id (v2 replaced in place), v3 appended, v0 inserted before v1
  REQUIRE(p.vendors.size() == 4);
  CHECK(p.vendors[0].id == "v0");
  CHECK(p.vendors[1].id == "v1");
  CHECK(p.vendors[2].id == "v2");
  CHECK(p.vendors[2].code("mrn") == "22");
  CHECK(p.vendors[3].id == "v3");
  CHECK(p.dispatch.empty());  // d1 replaced then disabled
  REQUIRE(p.value_rules.size() == 1);   // w1 replaced by the site layer, w2 disabled
  CHECK(p.value_rules[0].engine == static_cast<std::uint8_t>(EngineId::i32));
  CHECK(p.value_rules[0].tests.size() == 1);
}

// frugal: verifies REQ-018
TEST_CASE("profile tool: merge op defects", "[profile_tool]") {
  TmpDir t;
  t.write("base.yaml", mini("      - {id: a, when: {components: 1}, take: {o: \"1\"}}\n      - {id: b, when: {components: 2}, take: {o: \"2\"}}\n").replace(0, 7, "name: base"));
  auto with = [&](const string& items) {
    t.write("x.yaml", "name: x\nextends: [base]\ntz: {zone: UTC}\nrecipes:\n  r:\n    rules:\n" + items);
    Compiled c;
    return check_yaml(t.path("x.yaml"), Options{}, c);
  };
  ToolError e = with("      - {op: replace, id: nope, take: {o: \"3\"}}\n");
  CHECK(e.code == "missing_rule_target");
  CHECK(e.path == "/recipes/[0]/rules/0");
  CHECK(e.file == t.path("x.yaml"));
  CHECK(with("      - {op: disable, id: nope}\n").code == "missing_rule_target");
  CHECK(with("      - {op: insert_before, before: nope, id: newr, take: {o: \"3\"}}\n").code == "missing_rule_target");
  CHECK(with("      - {op: insert_before, id: newr, take: {o: \"3\"}}\n").code == "bad_merge_op");
  CHECK(with("      - {op: frobnicate, id: a}\n").code == "bad_merge_op");
  CHECK(with("      - {op: disable, id: a, take: {o: \"3\"}}\n").code == "bad_merge_op");
  CHECK(with("      - {op: replace, take: {o: \"3\"}}\n").code == "bad_merge_op");
  // a plain rule that reuses an id is a duplicate, found by the loader
  CHECK(with("      - {id: a, when: {components: 3}, take: {o: \"3\"}}\n").code == "duplicate_id");
  // a fine one passes
  CHECK(with("      - {op: replace, id: a, take: {o: \"3\"}}\n").ok());
}

// ISS-119: the root layer over base layers is a site profile and names its own tz; inheriting the base's does not count.
// frugal: verifies REQ-020
TEST_CASE("profile tool: a site layer without tz is rejected", "[profile_tool]") {
  TmpDir t;
  t.write("base.yaml", "name: base\ntz: {zone: UTC}\n");
  t.write("mid.yaml", "name: mid\nextends: [base]\n");  // an extended layer may omit it
  t.write("site.yaml", "name: site\nextends: [mid]\n");
  Compiled c;
  const ToolError e = check_yaml(t.path("site.yaml"), Options{}, c);
  CHECK(e.code == "missing_key");
  CHECK(e.path == "/tz");
  CHECK(e.file == t.path("site.yaml"));
  t.write("site2.yaml", "name: site2\nextends: [mid]\ntz: {zone: America/New_York, ambiguous_walkback_minutes: 10}\n");
  Compiled c2;
  REQUIRE(check_yaml(t.path("site2.yaml"), Options{}, c2).ok());
  CHECK(c2.profile->tz.ambiguous_walkback_minutes == 10);
  Compiled c3;
  CHECK(check_yaml(t.path("base.yaml"), Options{}, c3).ok());  // a base layer compiled on its own
}

// frugal: verifies ISS-267
TEST_CASE("profile tool: fold anchor tz keys in YAML", "[profile_tool]") {
  TmpDir t;
  t.write("ok.yaml",
          "name: ok\ntz: {zone: America/New_York, max_message_delay_minutes: 20, fold_anchor_window_minutes: 90, "
          "ambiguous_default: second, sender_stats_half_life_hours: 48}\n");
  Compiled c;
  REQUIRE(check_yaml(t.path("ok.yaml"), Options{}, c).ok());
  CHECK(c.profile->tz.max_message_delay_minutes == 20);
  CHECK(c.profile->tz.fold_anchor_window_minutes == 90);
  CHECK(c.profile->tz.ambiguous_second);
  CHECK(c.profile->tz.sender_stats_half_life_hours == 48);
  const char* bad[][2] = {{"max_message_delay_minutes: 61", "bad_value"},
                          {"sender_stats_half_life_hours: 0", "bad_value"},
                          {"sender_stats_half_life_hours: 8761", "bad_value"},
                          {"sender_stats_half_life_hours: x", "bad_scalar_type"},
                          {"fold_anchor_window_minutes: 1441", "bad_value"},
                          {"ambiguous_default: third", "bad_value"},
                          {"max_message_delay_minutes: x", "bad_scalar_type"}};
  for (const auto& b : bad) {
    t.write("bad.yaml", std::string("name: bad\ntz: {zone: UTC, ") + b[0] + "}\n");
    Compiled cb;
    const ToolError e = check_yaml(t.path("bad.yaml"), Options{}, cb);
    INFO(b[0] << " -> " << e.code << " " << e.path);
    CHECK(e.code == b[1]);
  }
}

// frugal: verifies REQ-068
TEST_CASE("profile tool: kinds merge by name then key, requires compiles", "[profile_tool]") {
  TmpDir t;
  t.write("vendor.yaml",
          "name: vendor\ntz: {zone: UTC}\ntables:\n  ct: {}\n"
          "dispatch:\n  - {id: v, field: OBR.4, when: {c1: \"1\"}, kind: vitals, requires: {field: MSH.9, when: {c1: ORU}}}\n"
          "kinds:\n  vitals: {record: numeric_sample, map: [header, obx_codes], channel_type: {table: ct, default: other}}\n"
          "  wave: {record: waveform_segment, sample_value_type: NA}\n");
  t.write("site.yaml",
          "name: site\nextends: [vendor]\ntz: {zone: UTC}\ntables:\n  ct: {HR: [NUM]}\n"
          "dispatch:\n  - {op: insert_before, before: v, id: neuro, field: OBR.4, when: {c1: \"9\"}, kind: neuro}\n"
          "kinds:\n  vitals: {map: header}\n  neuro: {record: numeric_sample}\n");
  Compiled c;
  const ToolError e = check_yaml(t.path("site.yaml"), Options{}, c);
  INFO(e.code << " " << e.path << " " << e.file);
  REQUIRE(e.ok());
  const Site& p = *c.profile;
  REQUIRE(p.dispatch.size() == 2);
  CHECK(p.dispatch[0].id == "neuro");
  CHECK(p.dispatch[1].has_requires);
  CHECK(p.dispatch[1].req_field.field == 9);
  CHECK(p.has_kinds);
  REQUIRE(p.kind("vitals"));
  CHECK(p.kind("vitals")->map_header);
  CHECK_FALSE(p.kind("vitals")->map_obx_codes);  // the site's `map` replaced the vendor's
  CHECK(p.kind("vitals")->channel_type_default == "other");  // keys the site does not name stay
  CHECK(p.kind("wave")->rows == KindSpec::Rows::per_sample_obx);
  REQUIRE(p.kind("neuro"));
  CHECK((*p.table("ct")->find("HR"))[0] == "NUM");
}

// frugal: verifies ISS-146
TEST_CASE("profile tool: options compile, a later layer's key wins, the default stays without one", "[profile_tool]") {
  TmpDir t;
  t.write("base.yaml", "name: base\ntz: {zone: UTC}\nkinds: {}\noptions: {error_text_max_bytes: 100}\n");
  t.write("site.yaml", "name: site\nextends: [base]\ntz: {zone: UTC}\noptions: {error_text_max_bytes: 7}\n");
  t.write("plain.yaml", "name: plain\ntz: {zone: UTC}\nkinds: {}\n");
  t.write("bad.yaml", "name: bad\ntz: {zone: UTC}\nkinds: {}\noptions: {error_text_max_bytes: \"7\"}\n");
  Compiled c;
  REQUIRE(check_yaml(t.path("site.yaml"), Options{}, c).ok());
  CHECK(c.profile->error_text_max_bytes == 7);
  Compiled d;
  REQUIRE(check_yaml(t.path("plain.yaml"), Options{}, d).ok());
  CHECK(d.profile->error_text_max_bytes == 1048576);
  Compiled b;
  CHECK_FALSE(check_yaml(t.path("bad.yaml"), Options{}, b).ok());
}

// frugal: verifies REQ-019
TEST_CASE("profile tool: each defect class has its own code", "[profile_tool]") {
  struct Case {
    const char* file;
    const char* code;
  };
  const Case cases[] = {
      {"err_unquoted_no.yaml", "unquoted_coercible_scalar"},
      {"err_unquoted_zero.yaml", "unquoted_coercible_scalar"},
      {"err_unquoted_exp.yaml", "unquoted_coercible_scalar"},
      {"err_unquoted_example.yaml", "unquoted_coercible_scalar"},
      {"err_unknown_extends.yaml", "unknown_extends"},
      {"err_extends_cycle_a.yaml", "extends_cycle"},
      {"err_missing_target.yaml", "missing_rule_target"},
      {"err_shadowed_rule.yaml", "shadowed_rule"},
      {"err_bad_regex.yaml", "bad_regex"},
      {"err_unknown_table.yaml", "unknown_table"},
      {"err_removed_step.yaml", "unknown_transform"},
      {"err_duplicate_id.yaml", "duplicate_id"},
      {"err_wrong_example.yaml", "example_mismatch"},
  };
  for (const Case& cs : cases) {
    INFO(cs.file);
    Compiled c;
    const ToolError e = check_yaml(kFix + "/yaml/" + cs.file, Options{}, c);
    CHECK(e.code == cs.code);
    // errors carry a class, an index path and the file, never the author's text
    CHECK(e.path.find("nope") == string::npos);
    CHECK(e.path.find("no_such") == string::npos);
  }
  // and the CLI exits 1 with the same code
  const Run r = cli({"check", kFix + "/yaml/err_shadowed_rule.yaml"});
  CHECK(r.rc == 1);
  CHECK(r.err.find("shadowed_rule") != string::npos);
  CHECK(r.err.find("/recipes/[0]/rules/1") != string::npos);
}

// frugal: verifies REQ-019
TEST_CASE("profile tool: yaml layer defects", "[profile_tool]") {
  TmpDir t;
  auto code = [&](const string& text) {
    t.write("p.yaml", text);
    Compiled c;
    return check_yaml(t.path("p.yaml"), Options{}, c);
  };
  CHECK(code("name: [unclosed\n").code == "yaml_syntax");
  CHECK(code("name: t\nname: u\n").code == "duplicate_key");
  CHECK(code("- a\n- b\n").code == "wrong_type");
  // an unquoted bool where a table key is expected; quoting makes it a legal code
  CHECK(code("name: t\ntables:\n  x: {yes: [a]}\n").code == "unquoted_coercible_scalar");
  CHECK(code("name: t\ntables:\n  x: {\"yes\": [a]}\n").ok());
  CHECK(code("name: t\ntables:\n  x: {a: [\"NO\", '0123', \"1e3\"]}\n").ok());
  // typed positions: an integer where an integer belongs, true/false for booleans
  CHECK(code(mini("      - {id: a, when: {components: 011}, take: {o: x}}\n")).code == "bad_scalar_type");
  CHECK(code(mini("      - {id: a, when: {components: \"1\"}, take: {o: x}}\n")).code == "wrong_type");
  CHECK(code(mini("      - {id: a, fail: yes}\n")).code == "bad_scalar_type");
  CHECK(code(mini("      - {id: a, fail: true}\n")).ok());
  // an unknown key is passed on and caught by the loader
  CHECK(code("name: t\nbogus: x\n").code == "unknown_key");
  CHECK(code("name: t\nextends: [\"../x\"]\n").code == "unknown_extends");
  CHECK(code("name: t\ntables: {x: {a: [!!int 3]}}\n").code == "unsupported_tag");
  // missing name is reported by the loader
  CHECK(code("recipes: {}\n").code == "missing_key");
  // unreadable root
  Compiled c;
  CHECK(check_yaml(t.path("absent.yaml"), Options{}, c).code == "unreadable_file");
}

// frugal: verifies REQ-039
TEST_CASE("profile tool: a wrong example fails and names only its id", "[profile_tool]") {
  const string f = kFix + "/yaml/err_wrong_example.yaml";
  Options opt;
  opt.run_examples = false;
  Compiled c;
  REQUIRE(check_yaml(f, opt, c).ok());
  std::vector<ExampleFailure> fails;
  REQUIRE(run_examples(c, opt, fails).ok());
  REQUIRE(fails.size() == 1);
  CHECK(c.examples[fails[0].index].id == "wrong");
  CHECK(fails[0].what == ExampleFailure::What::output);

  const Run r = cli({"examples", f});
  CHECK(r.rc == 1);
  CHECK(r.err.find("FAIL example wrong: output differs") != string::npos);
  CHECK(r.err.find("p^q") == string::npos);  // never the input text
  CHECK(r.out.find("2 examples, 1 failed") != string::npos);
  CHECK(cli({"check", f}).rc == 1);  // check runs them too
  CHECK(cli({"compile", f, "-o", "/nonexistent_dir_xyz/out.json"}).rc == 1);

  // a JSON profile with the same examples key gives the same result (compile_yaml hands them over in examples_doc)
  TmpDir t;
  Options o2;
  o2.run_examples = false;
  Compiled c2;
  REQUIRE(compile_yaml(f, o2, c2).ok());
  CHECK(c2.json.find("\"examples\"") == string::npos);
  string withx = c2.json;
  REQUIRE(withx.size() > 2);
  withx.insert(withx.size() - 2, "," + c2.examples_doc.substr(1, c2.examples_doc.size() - 2));  // before the closing "}\n"
  const string j = t.write("w.json", withx);
  CHECK(cli({"examples", j}).rc == 1);
  CHECK(cli({"check", j}).rc == 1);
  CHECK(cli({"examples", kFix + "/yaml/base_ok.yaml"}).rc == 0);  // 0 examples is not a failure
}

// frugal: verifies REQ-019
TEST_CASE("profile tool: compile writes canonical json the loader accepts", "[profile_tool]") {
  TmpDir t;
  const string out = t.path("site.json");
  const Run r = cli({"compile", kFix + "/site_a.yaml", "-o", out});
  INFO(r.err);
  REQUIRE(r.rc == 0);
  CHECK(r.out.find("ok: site_a, layers 3, examples 21") != string::npos);
  const string js = slurp(out);
  CHECK(load_site(js).ok());
  // a failing compile leaves no file
  const string bad = t.path("bad.json");
  CHECK(cli({"compile", kFix + "/yaml/err_bad_regex.yaml", "-o", bad}).rc == 1);
  CHECK_FALSE(fs::exists(bad));
  // the compiled file also feeds `examples`
  CHECK(cli({"examples", out}).rc == 0);
  CHECK(cli({"nonsense"}).rc == 2);
  CHECK(cli({"check"}).rc == 2);
}

// frugal: verifies REQ-018
TEST_CASE("profile tool: resolve prints counts and positions, values only on request", "[profile_tool]") {
  TmpDir t;
  const string prof = t.write("p.yaml",
                              "name: t\nrecipes:\n  pv:\n    outputs: [unit, bed]\n    rules:\n"
                              "      - {id: two, when: {components: 2}, take: {unit: \"$1\", bed: \"$2\"}}\n"
                              "      - {id: bad, when: {components: 3}, fail: true}\n");
  const string list = t.write("list.txt", "ICU^B1\nWARD^B2\r\nx^y^z\nsolo\nICU^B9\n^\n");
  Run r = cli({"resolve", prof, "--set", "pv", list});
  INFO(r.err);
  REQUIRE(r.rc == 0);
  CHECK(r.out.find("lines=6 resolved=4 no_match=1 error=1") != string::npos);
  CHECK(r.out.find("first no_match lines: 4") != string::npos);
  CHECK(r.out.find("first error lines: 3") != string::npos);
  CHECK(r.out.find("ICU") == string::npos);  // no values or inputs by default
  CHECK(r.out.find("WARD") == string::npos);
  r = cli({"resolve", prof, "--set", "pv", list, "--first", "0"});
  CHECK(r.out.find("first") == string::npos);

  r = cli({"resolve", prof, "--set", "pv", list, "--show"});
  CHECK(r.out.find("1\tok\ttwo\tICU\tB1\tICU^B1") != string::npos);
  CHECK(r.out.find("2\tok\ttwo\tWARD\tB2\tWARD^B2") != string::npos);  // CR stripped

  const string csv = t.path("o.csv");
  r = cli({"resolve", prof, "--set", "pv", list, "--out", csv});
  CHECK(r.out.find("ICU") == string::npos);  // the file has values, the console does not
  const string body = slurp(csv);
  CHECK(body.find("line,code,rule,unit,bed\n") == 0);
  CHECK(body.find("1,ok,two,ICU,B1\n") != string::npos);
  CHECK(body.find("3,rule_failed,bad,,\n") != string::npos);
  CHECK(body.find("4,no_match,,,\n") != string::npos);

  CHECK(cli({"resolve", prof, "--set", "nope", list}).rc == 2);
  CHECK(cli({"resolve", prof, list}).rc == 2);
}

// frugal: verifies REQ-038
TEST_CASE("profile tool: table compile, verify and immutability", "[profile_tool]") {
  TmpDir t;
  const string src = t.write("t.csv", "system*,code*,name\nA,1,one\nA,2,\"two, too\"\nB,1,three\n");
  const string out = t.path("t.v1.h7ct");
  Run r = cli({"table", "compile", src, "-o", out, "--version", "4"});
  INFO(r.err);
  REQUIRE(r.rc == 0);
  CHECK(r.out.find("ok: version 4, rows 3, sha256 ") == 0);
  CHECK((fs::status(out).permissions() & fs::perms::owner_write) == fs::perms::none);  // read-only file

  // a table is never overwritten: a new release is a new file
  r = cli({"table", "compile", src, "-o", out});
  CHECK(r.rc == 2);
  CHECK(r.err.find("immutable") != string::npos);
  CHECK(cli({"table", "overlay-compile", src, "-o", t.path("o.h7ct")}).rc == 0);
  CHECK(cli({"table", "compile", src, "-o", out, "--version", "4", "--force"}).rc == 0);

  r = cli({"table", "verify", out});
  CHECK(r.rc == 0);
  CHECK(r.out.find("version 4, rows 3, columns 3, keys 2") != string::npos);
  CodingTable tab;
  REQUIRE(tab.open(out.c_str()) == CodingErr::ok);
  CHECK(cli({"table", "verify", out, "--expect-sha256", tab.body_sha256(), "--expect-version", "4"}).rc == 0);
  CHECK(cli({"table", "verify", out, "--expect-version", "5"}).rc == 1);
  CHECK(cli({"table", "verify", out, "--expect-sha256", string(64, '0')}).rc == 1);
  CHECK(cli({"table", "verify", t.path("missing.h7ct")}).rc == 2);

  // a flipped byte: verify reports hash_mismatch
  string bytes = slurp(out);
  bytes[bytes.size() - 2] ^= 0x20;
  const string dmg = t.write("dmg.h7ct", bytes);
  r = cli({"table", "verify", dmg});
  CHECK(r.rc == 1);
  CHECK(r.err.find("hash_mismatch") != string::npos);

  // source defects name the row number, never content
  r = cli({"table", "compile", t.write("u.csv", "k*,v\nb,secretvalue\na,2\n"), "-o", t.path("u.h7ct")});
  CHECK(r.rc == 1);
  CHECK(r.err.find("unsorted row=3") != string::npos);
  CHECK(r.err.find("secretvalue") == string::npos);
  r = cli({"table", "compile", t.write("d.csv", "k*,v\na,1\na,2\n"), "-o", t.path("d.h7ct")});
  CHECK(r.err.find("duplicate_key row=3") != string::npos);
  CHECK_FALSE(fs::exists(t.path("d.h7ct")));
  CHECK(cli({"table", "compile", src}).rc == 2);
}

// frugal: verifies REQ-038
TEST_CASE("profile tool: coding pin in a profile is checked against the file", "[profile_tool]") {
  TmpDir t;
  const string src = t.write("c.csv", "k*,v\na,1\n");
  t.write("coding/.keep", "");
  REQUIRE(cli({"table", "compile", src, "-o", t.path("coding/c.v1.h7ct"), "--version", "1"}).rc == 0);
  CodingTable tab;
  REQUIRE(tab.open(t.path("coding/c.v1.h7ct").c_str()) == CodingErr::ok);
  auto profile = [&](const string& ver, const string& sha, const string& file) {
    t.write("p.yaml", "name: p\ncoding:\n  - {id: c, version: \"" + ver + "\", sha256: \"" + sha + "\", file: " + file + "}\n");
    Compiled c;
    return check_yaml(t.path("p.yaml"), Options{}, c);
  };
  CHECK(profile("1", tab.body_sha256(), "coding/c.v1.h7ct").ok());
  CHECK(profile("1", tab.body_sha256(), "coding/c.v1.h7ct").code.empty());
  CHECK(profile("1", string(64, 'b'), "coding/c.v1.h7ct").code == "coding_hash_mismatch");
  CHECK(profile("2", tab.body_sha256(), "coding/c.v1.h7ct").code == "coding_version_mismatch");
  CHECK(profile("1", tab.body_sha256(), "coding/gone.h7ct").code == "coding_missing");
  CHECK(profile("1", tab.body_sha256(), "coding/c.v1.h7ct").path.empty());
  const ToolError e = profile("1", string(64, 'b'), "coding/c.v1.h7ct");
  CHECK(e.path == "/coding/0");
  // an unquoted version or hash that YAML would turn into a number is refused at authoring time
  t.write("q.yaml", "name: p\ncoding:\n  - {id: c, version: 1, sha256: \"" + tab.body_sha256() + "\"}\n");
  Compiled c;
  CHECK(check_yaml(t.path("q.yaml"), Options{}, c).code == "unquoted_coercible_scalar");
}

// frugal: verifies REQ-038
// frugal: verifies REQ-019
TEST_CASE("profile tool: shipped base profile and its empty coding table", "[profile_tool]") {
  Compiled c;
  const ToolError e = check_yaml(kProfiles + "/base.yaml", Options{}, c);
  INFO(e.code << " " << e.path << " " << e.file << " " << e.detail);
  REQUIRE(e.ok());
  REQUIRE(c.profile->coding.size() == 1);
  CHECK(c.profile->coding[0].id == "hl7_value_coding");
  const std::vector<string> dirs = {kProfiles};
  LoadedCoding lc;
  REQUIRE(load_pinned_coding(*c.profile, dirs, lc).ok());
  const CodingSet* set = lc.find("hl7_value_coding");
  REQUIRE(set);
  CHECK(set->base().size() == 0);
  CHECK(set->base().column_name(0) == "system");
  CHECK_FALSE(set->lookup({"MDC", "0001"}));
  const string h7ct = kProfiles + "/../core/generated/hl7/hl7_value_coding.v1.h7ct";
  CHECK(cli({"table", "verify", h7ct}).rc == 0);

  // the shipped compiled file is exactly what the shipped source compiles to
  string csv = slurp(kProfiles + "/coding/hl7_value_coding.csv"), bytes;
  REQUIRE(compile_coding_csv(csv, 1, bytes).ok());
  CHECK(bytes == slurp(h7ct));
  CHECK(csv.find("system*,code*,standard_code,name,type,unit") == 0);
}

// ---- the Emory profile (REQ-021, REQ-039) -------------------------------------------------------------------------

// frugal: verifies REQ-021
// frugal: verifies REQ-039
TEST_CASE("profile tool: emory.yaml runs its examples and replays every legacy golden exactly", "[profile_tool][emory]") {
  Compiled c;
  const ToolError e = check_yaml(kProfiles + "/sites/emory.yaml", Options{}, c);
  INFO(e.code << " " << e.path << " " << e.file << " " << e.detail);
  REQUIRE(e.ok());
  REQUIRE(c.profile);
  CHECK(c.examples_run >= 30);
  CHECK(c.examples_run == c.examples.size());

  std::size_t total = 0, ok = 0, err = 0;
  for (const char* f : {"location.json", "wildcard.json", "pid.json", "obx.json"}) {
    const golden::Replay r = golden::replay(c.profile, slurp(kGolden + "/" + f));
    INFO(f);
    for (const string& s : r.samples) INFO(s);
    CHECK(r.total > 0);
    CHECK(r.bad == 0);
    total += r.total;
    ok += r.expect_ok;
    err += r.expect_err;
  }
  std::vector<string> fails;
  const std::size_t nv = golden::check_vendors(c.profile, slurp(kGolden + "/vendor.json"), fails);
  for (const string& s : fails) INFO(s);
  CHECK(fails.empty());
  std::printf("emory goldens (YAML): %zu cases, %zu values, %zu errors, %zu vendor cases, %zu examples; all equal\n", total,
              ok, err, nv, c.examples_run);
  CHECK(total > 30000);
}

// frugal: verifies REQ-021
// frugal: verifies DES-020
TEST_CASE("profile tool: recompiling emory.yaml gives the committed emory.profile.json", "[profile_tool][emory]") {
  Compiled c;
  const ToolError e = check_yaml(kProfiles + "/sites/emory.yaml", Options{}, c);
  INFO(e.code << " " << e.path << " " << e.file);
  REQUIRE(e.ok());
  const string committed = slurp(kProfiles + "/sites/emory.profile.json");
  REQUIRE(!committed.empty());
  INFO("regenerate: hl7core-profile compile profiles/sites/emory.yaml -o profiles/sites/emory.profile.json");
  CHECK(c.json == committed);
  CHECK(c.layers.front() == "base");
  CHECK(c.layers.back() == "emory");

  // the layers that make the profile are the committed ones: vendor layers and the converter's table fragment
  string joined;
  for (const string& l : c.layers) joined += l + " ";
  for (const char* want : {"vendors/default", "vendors/ge_carescape", "vendors/ge_unity", "vendors/philips_iic", "emory_tables"})
    CHECK(joined.find(want) != string::npos);
}

// ---- examples parsing (moved from the runtime loader, ISS-286) ----------------------------------------------------

namespace {
// One recipe set `r` with output `o`; `extra` (starting with ',') is appended at the top level.
string ex_doc(const string& extra) {
  return R"({"profile_format":1,"name":"t","recipes":{"r":{"outputs":["o"],"rules":[{"id":"a","take":{"o":"x"}}]}})" + extra +
         "}";
}
ToolError parse_ex(const string& examples, std::vector<Example>* out = nullptr) {
  const string doc = ex_doc(R"(,"examples":)" + examples);
  const LoadResult lr = load_site(doc);
  REQUIRE(lr.ok());
  std::vector<Example> tmp;
  return parse_examples(*lr.site, doc, out ? *out : tmp);
}
}  // namespace

// frugal: verifies REQ-019
// frugal: verifies ISS-286
TEST_CASE("profile tool: example defects give the loader's codes and /examples/i paths", "[profile_tool]") {
  struct Case {
    const char* examples;
    const char* code;
    const char* path;
  };
  const Case cases[] = {
      {R"([{"set":"nope","in":"x"}])", "unknown_recipe", "/examples/0/set"},
      {R"([{"set":"r","in":"x","out":{"zz":"x"}}])", "undefined_output", "/examples/0/out/[0]"},
      {R"([{"set":"r","in":"x","out":{"o":1}}])", "wrong_type", "/examples/0/out/[0]"},
      {R"([{"set":"r","in":"x","code":"bogus"}])", "bad_value", "/examples/0/code"},
      {R"([{"set":"r","in":"x","id":""}])", "bad_value", "/examples/0/id"},
      {R"([{"set":"r"}])", "missing_key", "/examples/0/in"},
      {R"([{"in":"x"}])", "missing_key", "/examples/0/set"},
      {R"([{"set":"r","in":"x","zz":1}])", "unknown_key", "/examples/0/[2]"},
      {R"([{"set":"r","in":"x"},5])", "wrong_type", "/examples/1"},
      {R"({})", "wrong_type", "/examples"},
      {R"([{"id":"a","set":"r","in":"x"},{"id":"b","set":"r","in":"x"},{"id":"a","set":"r","in":"x"}])", "duplicate_id",
       "/examples/2/id"},
  };
  for (const Case& c : cases) {
    const ToolError e = parse_ex(c.examples);
    INFO(c.examples);
    CHECK(e.code == c.code);
    CHECK(e.path == c.path);
  }
  std::vector<Example> ok;
  CHECK(parse_ex(R"([{"set":"r","in":"","out":{"o":"x"}}])", &ok).ok());  // empty `in` is the empty-field case
  REQUIRE(ok.size() == 1);
  CHECK(ok[0].expect_code == "ok");
  CHECK(ok[0].out.size() == 1);
}

// frugal: verifies REQ-036
// frugal: verifies ISS-286
TEST_CASE("profile tool: example errors never carry text from the profile", "[profile_tool]") {
  const string canary = "ZQ9canary7PHI";
  for (const string& ex : {R"([{"set":")" + canary + R"(","in":"x"}])", R"([{"set":"r","in":"x","code":")" + canary + R"("}])",
                           R"([{"set":"r","in":"x","out":{")" + canary + R"(":"x"}}])",
                           R"([{"id":")" + canary + R"(","set":"r","in":"x"},{"id":")" + canary + R"(","set":"r","in":"x"}])"}) {
    const ToolError e = parse_ex(ex);
    INFO(ex);
    REQUIRE_FALSE(e.ok());
    CHECK(e.path.find(canary) == string::npos);
    CHECK(e.code.find(canary) == string::npos);
    CHECK(e.detail.find(canary) == string::npos);
  }
}

// frugal: verifies REQ-039
// frugal: verifies ISS-286
TEST_CASE("profile tool: check and examples run the examples of a JSON profile", "[profile_tool]") {
  const Run r = cli({"check", kFix + "/site_a.json"});
  INFO(r.err);
  CHECK(r.rc == 0);
  CHECK(r.out.find("examples 21") != string::npos);
  const Run e = cli({"examples", kFix + "/site_a.json"});
  CHECK(e.rc == 0);
  CHECK(e.out.find("21 examples, 0 failed") != string::npos);
}
