#include <catch2/catch_test_macros.hpp>
#include "hl7core/testing/source_root.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <iterator>
#include <memory>
#include <new>
#include <random>
#include <string>
#include <thread>
#include <utility>
#include <vector>
#if defined(__linux__)
#include <linux/perf_event.h>
#include <sys/ioctl.h>
#include <sys/syscall.h>
#include <unistd.h>
#endif

#include "hl7core/parse/parsers/message.hpp"
#include "hl7core/parse/sites/site.hpp"
#include "hl7core/parse/sites/recipe.hpp"
#include "matcher.hpp"

using namespace hl7core;
using std::string;

// ---- heap allocation counter (this test binary only) -----------------------------------------------------------------
thread_local std::uint64_t g_allocs = 0;
std::uint64_t test_alloc_count() { return g_allocs; }  // used by coding_test.cpp
// frugal: ISS-465  allocation failure injection (session_test.cpp): n >= 0 lets n more throwing allocations through, then fails one
// with bad_alloc and disarms (-1); left() >= 0 after a call: it made fewer than n + 1 allocations
thread_local std::int64_t g_fail_in = -1;
void test_fail_alloc_after(std::int64_t n) { g_fail_in = n; }
std::int64_t test_fail_alloc_left() { return g_fail_in; }
void* operator new(std::size_t n) {
  ++g_allocs;
  if (g_fail_in >= 0 && g_fail_in-- == 0) throw std::bad_alloc();
  if (void* p = std::malloc(n ? n : 1)) return p;
  throw std::bad_alloc();
}
void* operator new[](std::size_t n) {
  ++g_allocs;
  if (g_fail_in >= 0 && g_fail_in-- == 0) throw std::bad_alloc();
  if (void* p = std::malloc(n ? n : 1)) return p;
  throw std::bad_alloc();
}
// libstdc++'s tzdb (time_test.cpp) allocates with nothrow new and frees with delete: replace those too, or the pair
// would be ASan's new with this file's free.
void* operator new(std::size_t n, const std::nothrow_t&) noexcept {
  ++g_allocs;
  return std::malloc(n ? n : 1);
}
void* operator new[](std::size_t n, const std::nothrow_t&) noexcept {
  ++g_allocs;
  return std::malloc(n ? n : 1);
}
// The replaced new pairs with these deletes (malloc/free); GCC's mismatch warning cannot see that across inlining.
#if defined(__GNUC__) && !defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wmismatched-new-delete"
#endif
void operator delete(void* p) noexcept { std::free(p); }
void operator delete[](void* p) noexcept { std::free(p); }
void operator delete(void* p, std::size_t) noexcept { std::free(p); }
void operator delete[](void* p, std::size_t) noexcept { std::free(p); }
#if defined(__GNUC__) && !defined(__clang__)
#pragma GCC diagnostic pop
#endif

namespace {

// ---- helpers -----------------------------------------------------------------------------------------------------

string read_profile_fixture(const char* name) {
  std::ifstream f(string(HL7CORE_PROFILE_FIXTURES_DIR) + "/" + name, std::ios::binary);
  return string(std::istreambuf_iterator<char>(f), {});
}

std::shared_ptr<const Site> must_load(const string& doc) {
  LoadResult r = load_site(doc);
  INFO(site_err_name(r.error.code) << " " << r.error.path << "\n" << doc);
  REQUIRE(r.ok());
  return r.site;
}

std::shared_ptr<const Site> site_a() { return must_load(read_profile_fixture("site_a.json")); }

// One recipe set `r` with outputs and rules (and optionally more sets or tables).
string set_doc(const string& outputs, const string& rules, const string& post = "[]",
               const string& tables = R"j({"t":{"k":["v","w"],"a":["A"]}})j", const string& more_sets = "") {
  return R"j({"profile_format":1,"name":"t","tables":)j" + tables + R"j(,"recipes":{"r":{"outputs":)j" + outputs +
         R"j(,"rules":[)j" + rules + R"j(],"post":)j" + post + "}" + more_sets + "}}";
}

// Result summary used to compare two resolutions.
string sig(const Result& r) {
  string s = string(code_name(r.code)) + "|" + string(r.rule_id);
  for (const auto& o : r.outputs) s += "|" + o;
  return s;
}

// First output, or "!code" when the rule did not complete.
string run(Resolver& r, const string& set, const string& in, const char* out = "o") {
  const Result& res = r.resolve(set, in);
  return res.ok() ? string(res.get(out)) : string("!") + code_name(res.code);
}

string tpl_doc(const string& when_json, const string& tmpl_json_body) {
  return set_doc(R"(["o","p"])",
                 string(R"j({"id":"a","when":)j") + (when_json.empty() ? "{}" : when_json) + R"j(,"take":{"o":")j" +
                     tmpl_json_body + R"j("}})j");
}

}  // namespace

// frugal: verifies REQ-021
TEST_CASE("recipe wildcard rewrite family maps bed ids to wildcard forms") {
  const auto p = site_a();
  Resolver r(p, 16);
  const std::pair<const char*, const char*> cases[] = {
      {"T434-01", "T4?" "?-01"}, {"T434", "T4??"},   {"PA05-01", "PA?" "?-01"}, {"ER12-01", "ER?" "?-01"},
      {"ER1201", "ER??01"},   {"NICU1-02", "NICU1-??"}, {"NICU1-01", "NICU1-??"}, {"NICU21A", "NICU2??"},
      {"NICU41B", "NICU4??"}, {"EMS3", "EMS?"},   {"ICU 17", "ICU ??"},   {"EDMOB05", "EDMOB??"},
      {"N28", "N??"},         {"A1", "A??"},      {"4107-01", "4107-??"}, {"", ""},
  };
  for (const auto& [in, want] : cases) {
    INFO(in);
    CHECK(run(r, "bed_wildcard", in, "wild") == want);
  }
  for (const char* bad : {"ER12", "PA7", "A123B", "R1234X"}) {
    INFO(bad);
    const Result& res = r.resolve("bed_wildcard", bad);
    CHECK(res.code == Code::rule_failed);
    CHECK(!res.rule_id.empty());
  }
}

// frugal: verifies REQ-021
TEST_CASE("recipe location shapes dispatch by component count and legacy rewrites") {
  const auto p = site_a();
  Resolver r(p, 64);
  auto loc = [&](const string& in) {
    const Result& res = r.resolve("pv1_3", in);
    return res.ok() ? string(res.get("hospital")) + "/" + string(res.get("unit")) + "/" + string(res.get("bed"))
                    : string("!") + code_name(res.code);
  };
  CHECK(loc("10001021^NORTH B471^B471-01^10001^R^^^^NORTH 4G^^DEPID") == "NORTH/NORTH 4G/B471-01");  // 11 comps
  CHECK(loc("10001021^NORTH B471^B471-01^10001^R^^^^NORTH 4G^^XXXX") == "!rule_failed");            // 11, no DEPID
  CHECK(loc("10001217^NORTH T444^T444-01^NORTH^^^^^MON") == "NORTH/NORTH-4TN/T444-01");  // 9 comps, 100 prefix
  CHECK(loc("ICU^^ICU 7^Alpha General Hospital") == "AGH/AGH-ICU/ICU 7");                // 4 comps, ends_with Hospital
  CHECK(loc("ICU^^ICU231^Alpha General Hospital^X") == "AGH/AGH-ICU/231-01");             // 5 comps
  CHECK(loc("PACU^^7^Beta Saint Hospital") == "AGH/AGH-PACU/BS7");                       // PACU prefix by hospital
  CHECK(loc("ICU^ICU 17^17^1") == "AGH/AGH-ICU/ICU 17");                                 // 4 comps, no hospital
  CHECK(loc("SOUTHM^4108-3") == "SOUTHM/SOUTHM-41ICU/4108-03");                                         // zero padded int
  CHECK(loc("SOUTHM^4108-12") == "SOUTHM/SOUTHM-41ICU/4108-12");
  CHECK(loc("SOUTHM^PICU L5") == "SOUTHM/SOUTHM-PICU/MHPICUL5");
  CHECK(loc("POHA^11") == "//EHPOHA11");  // rewritten, then no unit table row: unit and hospital stay empty
  CHECK(loc("WH-TEST") == "//WH-TEST");
  CHECK(loc("") == "!rule_failed");
  CHECK(loc("a^b^c") == "!rule_failed");
  CHECK(loc("^^^^^^^^^^^^") == "!rule_failed");
}

// ---- predicates -------------------------------------------------------------------------------------------------

namespace {
struct PredCase {
  string when;
  string input;
  bool match;
};
}  // namespace

// frugal: verifies DES-021
TEST_CASE("recipe predicates cover counts equality affixes regex and combinators") {
  const std::vector<PredCase> cases = {
      {R"j({"components":3})j", "a^b^c", true},
      {R"j({"components":3})j", "a^b", false},
      {R"j({"components":[2,3]})j", "a^b", true},
      {R"j({"components":[2,3]})j", "a", false},
      {R"j({"components":1})j", "", true},
      {R"j({"c2":"b"})j", "a^b", true},
      {R"j({"c2":"b"})j", "a^c", false},
      {R"j({"c3":""})j", "a^b", true},  // a missing component reads as empty
      {R"j({"c3":"x"})j", "a^b", false},
      {R"j({"c1":{"starts_with":"ab"}})j", "abc", true},
      {R"j({"c1":{"starts_with":"ab"}})j", "bc", false},
      {R"j({"c1":{"ends_with":"bc"}})j", "abc", true},
      {R"j({"c1":{"ends_with":"bc"}})j", "bca", false},
      {R"j({"c1":{"contains":"ab"}})j", "xaby", true},
      {R"j({"c1":{"contains":"ab"}})j", "xay", false},
      {R"j({"c1":{"equals":"abc","icase":true}})j", "ABC", true},
      {R"j({"c1":{"equals":"abc"}})j", "ABC", false},
      {R"j({"c1":{"starts_with":"abc","icase":true}})j", "ABCD", true},
      {R"j({"c1":{"ends_with":"cd","icase":true}})j", "abCD", true},
      {R"j({"c1":{"contains":"BC","icase":true}})j", "aBcd", true},
      {R"j({"c1":{"one_of":["x","y"]}})j", "y", true},
      {R"j({"c1":{"one_of":["x","y"]}})j", "z", false},
      {R"j({"c1":{"one_of":["x","Y"],"icase":true}})j", "y", true},
      {R"j({"c1":{"regex":"^a.c$"}})j", "abc", true},
      {R"j({"c1":{"regex":"^a.c$"}})j", "abbc", false},
      {R"j({"c1":{"regex":"b"}})j", "abc", true},  // search semantics: anchor explicitly
      {R"j({"c1":{"regex":"^B","icase":true}})j", "bcd", true},
      {R"j({"text":{"regex":"^a\\^b$"}})j", "a^b", true},
      {R"j({"text":"a^b"})j", "a^b", true},
      {R"j({"text":{"starts_with":"a^"}})j", "a^b^c", true},
      {R"j({"c1":{"starts_with":"a","ends_with":"c"}})j", "abc", true},
      {R"j({"c1":{"starts_with":"a","ends_with":"c"}})j", "abd", false},
      {R"j({"not":{"c1":"a"}})j", "b", true},
      {R"j({"not":{"c1":"a"}})j", "a", false},
      {R"j({"any":[{"c1":"x"},{"c2":"b"}]})j", "a^b", true},
      {R"j({"any":[{"c1":"x"},{"c2":"b"}]})j", "a^c", false},
      {R"j({"all":[{"c1":"a"},{"c2":"b"}]})j", "a^b", true},
      {R"j({"all":[{"c1":"a"},{"c2":"b"}]})j", "a^c", false},
      {R"j({"c1":"a","c2":"b"})j", "a^b", true},  // keys combine as all-of
      {R"j({"c1":"a","c2":"b"})j", "a^c", false},
      {R"j({"any":[{"all":[{"c1":"a"},{"not":{"c2":"b"}}]},{"components":3}]})j", "a^c", true},
      {R"j({"any":[{"all":[{"c1":"a"},{"not":{"c2":"b"}}]},{"components":3}]})j", "a^b", false},
      {R"j({"c1":{"in_table":"t"}})j", "k", true},
      {R"j({"c1":{"in_table":"t"}})j", "z", false},
      {R"j({"test":[{"of":"$1","starts_with":"a"},{"of":"$2","equals":"b"}]})j", "a^b", true},
      {R"j({"test":[{"of":"$1","starts_with":"a"},{"of":"$2","equals":"b"}]})j", "a^c", false},
      {R"j({"test":{"of":"$1 | take_before('-')","in_table":"t"}})j", "k-3", true},
      {"{}", "anything", true},
  };
  for (const auto& c : cases) {
    const auto p = must_load(set_doc(R"(["o"])", R"j({"id":"a","when":)j" + c.when + R"j(,"take":{"o":"Y"}})j"));
    Resolver r(p, 0);
    INFO(c.when << " on '" << c.input << "'");
    const Result& res = r.resolve("r", c.input);
    CHECK(res.ok() == c.match);
    CHECK(res.code == (c.match ? Code::ok : Code::no_match));
  }
}

// ---- templates and transforms ------------------------------------------------------------------------------------

namespace {
struct TplCase {
  string when, tmpl, input, want;
};
}  // namespace

// frugal: verifies DES-021
TEST_CASE("recipe templates substitute components outputs captures and literals") {
  const std::vector<TplCase> cases = {
      {"", "$1", "abc^d", "abc"},
      {"", "$2", "abc^d", "d"},
      {"", "$0", "a^b", "a^b"},
      {"", "$3", "a^b", ""},
      {"", "$1-$2", "a^b", "a-b"},
      {"", "[$1]", "x", "[x]"},
      {"", "$10", "a^b", ""},
      {"", "$$1 {{x}} 100%% a||b", "q", "$1 {x} 100% a|b"},
      {"", "plain", "q", "plain"},
      {"", "", "q", ""},
      {R"j({"c1":{"regex":"^(\\d+)-(\\w+)$"}})j", "%2:%1", "12-ab", "ab:12"},
      {R"j({"c1":{"regex":"^(\\d+)-(\\w+)$"}})j", "%0", "12-ab", "12-ab"},
      {R"j({"c1":{"regex":"^(a)(b)?$"}})j", "%1[%2]", "a", "a[]"},
      {R"j({"c1":{"starts_with":"x"},"c2":{"regex":"^(.)(.)$"}})j", "%2%1", "xy^pq", "qp"},  // last regex wins
  };
  for (const auto& c : cases) {
    const auto p = must_load(tpl_doc(c.when, c.tmpl));
    Resolver r(p, 0);
    INFO(c.tmpl << " on '" << c.input << "'");
    CHECK(run(r, "r", c.input) == c.want);
  }
  // {name} reads an earlier output of the same take
  const auto p = must_load(set_doc(R"(["o","p"])", R"j({"id":"a","take":{"o":"$1","p":"{o}-{o}"}})j"));
  Resolver r(p, 0);
  CHECK(run(r, "r", "a", "p") == "a-a");
}

namespace {
struct TfCase {
  string tmpl, input, want;
};
}  // namespace

// frugal: verifies DES-021
TEST_CASE("recipe transforms compose left to right") {
  const std::vector<TfCase> cases = {
      {"$1 | regex_rewrite('(\\\\d+)-(\\\\d+)', '$2:$1')", "12-34", "34:12"},
      {"$1 | regex_rewrite('\\\\d+', '#')", "a1b22", "a#b#"},
      {"$1 | regex_rewrite('\\\\d+', '#')", "abc", "abc"},
      {"$1 | take_before('-')", "a-b-c", "a"},
      {"$1 | take_before('-')", "abc", "abc"},
      {"$1 | take_before('--')", "a--b", "a"},
      {"$1 | table_lookup('t', 'dflt')", "k", "v"},
      {"$1 | table_lookup('t', 'dflt')", "z", "dflt"},
      {"$1 | table_lookup('t')", "z", ""},
      {"$1 | table_lookup('t', 'dflt', 1)", "k", "w"},
      {"$1 | table_lookup('t', 'dflt', 1)", "a", "dflt"},  // column beyond the row falls to the default
      {"$1 | table_lookup('t', '$2')", "z^dd", "dd"},
      {"$1 | table_lookup('t', 'it\\\\'s')", "z", "it's"},
      {"$1 | take_before('^')", "ab", "ab"},
      {"$1 | take_before('-') | table_lookup('t', 'miss')", "k-1", "v"},
      {"$1 | table_lookup('t', 'miss') | take_before('s')", "z", "mi"},
  };
  for (const auto& c : cases) {
    const auto p = must_load(tpl_doc("", c.tmpl));
    Resolver r(p, 0);
    INFO(c.tmpl << " on '" << c.input << "'");
    CHECK(run(r, "r", c.input) == c.want);
  }
}

// ---- rule order, then, post, nested recipes -----------------------------------------------------------------

// frugal: verifies DES-021
TEST_CASE("recipe first matching rule wins and no match is a code not an exception") {
  const auto p = must_load(
      set_doc(R"(["o"])", R"j({"id":"r1","when":{"c1":{"starts_with":"a"}},"take":{"o":"first"}},
                           {"id":"r2","when":{"c1":{"starts_with":"ab"}},"take":{"o":"second"}},
                           {"id":"boom","when":{"c1":"zz"},"fail":true},
                           {"id":"r3","when":{"c1":"never"},"take":{"o":"third"}})j"));
  Resolver r(p, 0);
  const Result& a = r.resolve("r", "abc");
  CHECK(a.ok());
  CHECK(a.rule_id == "r1");  // r2 also matches but comes later
  CHECK(a.get("o") == "first");
  const Result& n = r.resolve("r", "xyz");
  CHECK(n.code == Code::no_match);
  CHECK(n.rule_id.empty());
  CHECK(n.get("o").empty());
  const Result& f = r.resolve("r", "zz");
  CHECK(f.code == Code::rule_failed);
  CHECK(f.rule_id == "boom");
  CHECK(string(code_name(f.code)) == "rule_failed");
  CHECK(r.resolve(999, "x").code == Code::unknown_recipe);
  CHECK(r.resolve("nope", "x").code == Code::unknown_recipe);
  string wide;
  for (std::size_t i = 0; i <= kMaxComponents; ++i) wide += "x^";
  CHECK(r.resolve("r", wide).code == Code::input_too_wide);
}

// frugal: verifies DES-021
TEST_CASE("recipe then steps apply in order each seeing the earlier rewrites") {
  const auto p = must_load(set_doc(
      R"(["o","p"])", R"j({"id":"a","take":{"o":"a"},"then":[
          {"when":{"o":"a"},"set":{"o":"b"}},
          {"when":{"o":"b"},"set":{"p":"saw-b"}},
          {"when":{"o":"a"},"set":{"p":"saw-a"}}]})j"));
  Resolver r(p, 0);
  const Result& a = r.resolve("r", "q");
  CHECK(a.get("o") == "b");
  CHECK(a.get("p") == "saw-b");
  // a capture survives the assignment of the output it was taken from
  const auto p2 = must_load(set_doc(
      R"(["o","p"])", R"j({"id":"cap","take":{"o":"xy"},"then":[
          {"when":{"o":{"regex":"^(\\w)(\\w)$"}},"set":{"o":"%2%1","p":"%1"}}]})j"));
  Resolver r2(p2, 0);
  const Result& c = r2.resolve("r", "q");
  CHECK(c.get("o") == "yx");
  CHECK(c.get("p") == "x");
}

// frugal: verifies DES-021
TEST_CASE("recipe post steps run after the winning rule only and not on failure") {
  const auto p = must_load(set_doc(
      R"(["o","p"])",
      R"j({"id":"a","when":{"c1":"a"},"take":{"o":"A"},"then":[{"set":{"p":"then"}}]},
         {"id":"f","when":{"c1":"f"},"fail":true})j",
      R"j([{"when":{"o":"A"},"set":{"p":"{p}+post"}},{"when":{"o":""},"set":{"p":"post-on-empty"}}])j"));
  Resolver r(p, 0);
  CHECK(r.resolve("r", "a").get("p") == "then+post");
  const Result& f = r.resolve("r", "f");
  CHECK(f.code == Code::rule_failed);
  CHECK(f.get("p").empty());
  CHECK(r.resolve("r", "none").code == Code::no_match);
}

// frugal: verifies DES-021
TEST_CASE("recipe nested recipe calls are strict without a default and lenient with one") {
  const string more = R"j(,"w":{"outputs":["x"],"rules":[
      {"id":"bad","when":{"c1":"boom"},"fail":true},
      {"id":"ok","take":{"x":"<$1>"}}]},
    "deep":{"outputs":["x"],"rules":[{"id":"d","take":{"x":"$1 | recipe('w', 'x') | take_before('>')"}}]})j";
  const string rules = R"j({"id":"s","when":{"c2":"strict"},"take":{"o":"$1 | recipe('w', 'x')"}},
      {"id":"l","when":{"c2":"lenient"},"take":{"o":"$1 | recipe('w', 'x', 'dflt-$2')"}},
      {"id":"n","when":{"c2":"deep"},"take":{"o":"$1 | recipe('deep', 'x')"}})j";
  // more_sets starts with a comma that set_doc places after the "r" set
  const auto p = must_load(set_doc(R"(["o"])", rules, "[]", R"j({"t":{}})j", more));
  Resolver r(p, 0);
  CHECK(run(r, "r", "v^strict") == "<v>");
  CHECK(run(r, "r", "boom^strict") == "!rule_failed");
  CHECK(run(r, "r", "boom^lenient") == "dflt-lenient");
  CHECK(run(r, "r", "v^lenient") == "<v>");
  CHECK(run(r, "r", "v^deep") == "<v");
  CHECK(run(r, "r", "boom^deep") == "!rule_failed");
  CHECK(p->recipe("deep")->call_depth == 1);
  CHECK(p->recipe("r")->call_depth == 2);
}

// frugal: verifies DES-021
TEST_CASE("recipe components follow the message separators and the memo respects them") {
  const auto p = must_load(set_doc(R"(["o"])", R"j({"id":"two","when":{"components":2},"take":{"o":"2:$2"}},
                                                  {"id":"one","when":{"components":1},"take":{"o":"1:$1"}})j"));
  Resolver r(p, 8);
  Separators caret;
  Separators hash;
  hash.comp = '#';
  CHECK(string(r.resolve("r", "a#b", caret).get("o")) == "1:a#b");
  CHECK(string(r.resolve("r", "a#b", hash).get("o")) == "2:b");  // same text, other separator: no stale memo
  CHECK(string(r.resolve("r", "a#b", caret).get("o")) == "1:a#b");
}

// ---- memo ------------------------------------------------------------------------------------------------------------

namespace {
std::vector<string> random_locations(std::size_t n, std::uint64_t seed) {
  static const char* const pool[] = {
      "",           "DEPID",      "NORTH",          "SOUTHM",    "Alpha General Hospital", "Beta Saint Hospital",
      "PACU",       "ED",         "ICU7",           "CV12",      "100123",                 "10007004",
      "4107-6",     "4107-01",    "PICU L10",       "PICU L5",   "NLIC",                   "POHA",
      "NLPACU",     "T434-01",    "PA05-01",        "NICU1-02",  "NORTH-4TN-T434",         "WH-TEST",
      "ER12",       "NORTH B462", "B462-01",        "10001",     "R",                      "NORTH 4G",
      "4G",         "G505",       "ICU 17",         "EDH2",      "NORTH-ANES-CART-AD",     "SOUTHM-4107-01",
  };
  const std::size_t np = sizeof(pool) / sizeof(pool[0]);
  static const std::size_t shapes[] = {1, 2, 4, 5, 9, 11, 11, 3, 6, 12};
  std::mt19937_64 rng(seed);
  std::vector<string> out;
  out.reserve(n);
  for (std::size_t i = 0; i < n; ++i) {
    const std::size_t comps = shapes[rng() % (sizeof(shapes) / sizeof(shapes[0]))];
    string s;
    for (std::size_t c = 0; c < comps; ++c) {
      if (c) s += '^';
      switch (rng() % 8) {
        case 0: s += string(1 + rng() % 4, static_cast<char>('A' + rng() % 26)) + std::to_string(rng() % 3000); break;
        case 1: break;  // empty component
        default: s += pool[rng() % np]; break;
      }
    }
    if (comps == 11 && rng() % 2) s += "^DEPID";  // sometimes 12; also keeps DEPID endings common
    if (comps == 11 && rng() % 2) s.replace(s.rfind('^') + 1, string::npos, "DEPID");
    out.push_back(std::move(s));
  }
  return out;
}
}  // namespace

// frugal: verifies DES-021
TEST_CASE("recipe memoized results equal unmemoized results over random inputs") {
  const auto p = site_a();
  Resolver plain(p, 0);
  Resolver tiny(p, 7);  // evicts constantly
  Resolver big(p, 4096);
  const auto inputs = random_locations(6000, 20260421);
  std::size_t ok = 0, failed = 0, nomatch = 0;
  const std::uint32_t id = plain.find("pv1_3");
  for (int pass = 0; pass < 2; ++pass) {  // the second pass is mostly memo hits
    for (const auto& in : inputs) {
      const string want = sig(plain.resolve(id, in));
      const string a = sig(tiny.resolve(id, in));
      const string b = sig(big.resolve(id, in));
      if (a != want || b != want) {
        INFO("input " << in);
        CHECK(a == want);
        CHECK(b == want);
        return;
      }
      if (pass == 0) {
        const Code c = plain.resolve(id, in).code;
        ok += c == Code::ok;
        failed += c == Code::rule_failed || c == Code::input_too_wide;
        nomatch += c == Code::no_match;
      }
    }
  }
  CHECK(ok > 500);  // the generator reaches successes and failures, not only one
  CHECK(failed > 500);
  CHECK(big.memo_hits() > 0);
  CHECK(tiny.memo_hits() > 0);
  CHECK(plain.memo_hits() == 0);
  (void)nomatch;
}

// frugal: verifies DES-021
// frugal: verifies CON-009
TEST_CASE("recipe memo hit path allocates nothing") {
  const auto p = site_a();
  Resolver r(p, 1024);
  const auto inputs = random_locations(200, 99);
  const std::uint32_t id = r.find("pv1_3");
  for (const auto& in : inputs) r.resolve(id, in);  // warm: misses allocate
  const std::uint64_t misses = r.memo_misses();
  std::uint64_t sink = 0;
  const std::uint64_t before = g_allocs;
  for (int rep = 0; rep < 20; ++rep)
    for (const auto& in : inputs) sink += r.resolve(id, in).outputs.size();
  const std::uint64_t after = g_allocs;
  CHECK(after - before == 0);
  CHECK(r.memo_misses() == misses);  // every repeat was a hit
  CHECK(sink > 0);
}

// frugal: verifies ISS-264
TEST_CASE("recipe memo keeps a held result through memo_entries - 1 later misses; a hit renews it") {
  const auto p = site_a();
  constexpr std::size_t kCap = 8;
  Resolver r(p, kCap), plain(p, 0);
  const std::uint32_t id = r.find("pv1_3");
  std::vector<string> d;
  for (const auto& s : random_locations(400, 5))
    if (std::find(d.begin(), d.end(), s) == d.end()) d.push_back(s);
  REQUIRE(d.size() >= 3 * kCap);
  const string want = sig(plain.resolve(id, d[0]));
  const Result* held = &r.resolve(id, d[0]);
  for (std::size_t i = 1; i < kCap; ++i) {  // fills the memo; d[0] is now the least recently used
    r.resolve(id, d[i]);
    CHECK(sig(*held) == want);
  }
  CHECK(&r.resolve(id, d[0]) == held);  // a hit: same entry, renewed
  for (std::size_t i = kCap; i < 2 * kCap - 1; ++i) {
    r.resolve(id, d[i]);
    CHECK(sig(*held) == want);
  }
  const std::uint64_t misses = r.memo_misses();
  CHECK(&r.resolve(id, d[0]) == held);
  CHECK(r.memo_misses() == misses);
  for (std::size_t i = 2 * kCap - 1; i < 3 * kCap - 1; ++i) r.resolve(id, d[i]);  // kCap misses evict d[0]
  CHECK(sig(r.resolve(id, d[0])) == want);
  CHECK(r.memo_misses() == misses + kCap + 1);
}

// frugal: verifies REQ-033
TEST_CASE("recipe one shared profile serves several threads each with its own resolver") {
  const auto p = site_a();
  const auto inputs = random_locations(1500, 7);
  std::vector<string> want;
  {
    Resolver ref(p, 0);
    for (const auto& in : inputs) want.push_back(sig(ref.resolve("pv1_3", in)));
  }
  const unsigned n = std::clamp(std::thread::hardware_concurrency(), 2u, 8u);
  std::atomic<int> mismatches{0};
  std::vector<std::thread> threads;
  for (unsigned t = 0; t < n; ++t) {
    threads.emplace_back([&, t] {
      Resolver r(p, 64);  // small memo: hits, misses and evictions all happen
      std::vector<std::size_t> order(inputs.size());
      for (std::size_t i = 0; i < order.size(); ++i) order[i] = i;
      std::mt19937 rng(t + 1);
      for (int pass = 0; pass < 3; ++pass) {
        std::shuffle(order.begin(), order.end(), rng);
        for (std::size_t i : order)
          if (sig(r.resolve("pv1_3", inputs[i])) != want[i]) ++mismatches;
      }
    });
  }
  for (auto& th : threads) th.join();
  CHECK(mismatches.load() == 0);
}

// ---- message-level selection ---------------------------------------------------------------------------------------------

namespace {
string obr_msg(const string& obr4, const string& obr21) {
  string obr = "OBR";
  for (int f = 1; f <= 21; ++f) {
    obr += '|';
    if (f == 4) obr += obr4;
    if (f == 21) obr += obr21;
  }
  return "MSH|^~\\&|A|B|C|D|20240101||ORU^R01|1|P|2.3\r" + obr + "\r";
}
}  // namespace

// frugal: verifies DES-020
// frugal: verifies REQ-018
TEST_CASE("profile selects the message kind and vendor code table from message content") {
  const auto p = site_a();
  Resolver r(p, 8);
  Message m;
  auto kind = [&](const string& text) {
    REQUIRE(parse(text, m).ok());
    return string(r.kind_for(m));
  };
  CHECK(kind(obr_msg("69121^MDC_OBS_WAVE_CTS^MDC", "")) == "waveform");
  CHECK(kind(obr_msg("182777000^monitoring of patient^SCT", "")) == "vitals");
  CHECK(kind(obr_msg("196616^MDC_EVT_ALARM^MDC", "")) == "alarm");
  CHECK(kind(obr_msg("1^other^X", "")).empty());
  CHECK(kind("MSH|^~\\&|A|B|C|D|20240101||ADT^A01|1|P|2.3\rPID|1\r") == "adt");

  auto vendor = [&](const string& obr21) -> string {
    const string text = obr_msg("1^x^y", obr21);  // the Message views this buffer
    REQUIRE(parse(text, m).ok());
    const Vendor* v = r.vendor_for(m);
    return v ? v->id : string("none");
  };
  CHECK(vendor("AlphaDev_5.3_X") == "vendor_a");
  CHECK(vendor("BetaDev") == "vendor_b");
  CHECK(vendor("Gamma") == "vendor_default");
  CHECK(vendor("") == "vendor_default");
  const string alpha = obr_msg("1^x^y", "AlphaDev_5");
  REQUIRE(parse(alpha, m).ok());
  CHECK(r.vendor_for(m)->code("mrn") == "SCH:101");
}

#if defined(__linux__)
// frugal: verifies ISS-451
TEST_CASE("kind_for per OBR: a rule on an absent tag costs linear in the OBR count, kinds unchanged", "[iss451]") {
  // a first rule on PV1 (absent): before, every kind_for call scanned all segments for PV1 (OBRs x segments)
  string j = read_profile_fixture("site_a.json");
  const string d = "\"dispatch\": [";
  const auto dp = j.find(d);
  REQUIRE(dp != string::npos);
  j.insert(dp + d.size(), R"({"id": "pv1", "field": "PV1.2", "when": {"c1": "X"}, "kind": "adt"},)");
  const auto p = must_load(j);
  Resolver r(p, 8);
  Message m;
  const char* const codes[] = {"MDC_OBS_WAVE_CTS", "MDC_EVT_ALARM", "other"};
  const char* const kinds[] = {"waveform", "alarm", ""};
  auto msg = [&](int n, bool pv1) {
    string t = "MSH|^~\\&|A|B|C|D|20240101||ORU^R01|1|P|2.3\r";
    if (pv1) t += "PV1|1|X\r";
    for (int i = 0; i < n; ++i) t += "OBR|" + std::to_string(i + 1) + "|||" + std::to_string(i) + "^" + codes[i % 3] + "^MDC\r";
    return t;
  };
  auto instr = [&](int n) -> std::uint64_t {   // user-mode instructions of kind_for over every OBR (distinct OBR-4: no memo)
    const string text = msg(n, false);
    REQUIRE(parse(text, m).ok());
    perf_event_attr a{};
    a.type = PERF_TYPE_HARDWARE;
    a.size = sizeof a;
    a.config = PERF_COUNT_HW_INSTRUCTIONS;
    a.disabled = 1;
    a.exclude_kernel = 1;
    a.exclude_hv = 1;
    const int fd = static_cast<int>(syscall(SYS_perf_event_open, &a, 0, -1, -1, 0));
    std::vector<std::string_view> got;
    got.reserve(static_cast<std::size_t>(n));
    if (fd >= 0) ioctl(fd, PERF_EVENT_IOC_RESET, 0), ioctl(fd, PERF_EVENT_IOC_ENABLE, 0);
    for (std::size_t s = 1; s < m.segment_count(); ++s) got.push_back(r.kind_for(m, s));
    std::uint64_t c = 0;
    if (fd >= 0) {
      ioctl(fd, PERF_EVENT_IOC_DISABLE, 0);
      if (read(fd, &c, sizeof c) != static_cast<ssize_t>(sizeof c)) c = 0;
      close(fd);
    }
    REQUIRE(got.size() == static_cast<std::size_t>(n));
    for (int i = 0; i < n; ++i) CHECK(string(got[static_cast<std::size_t>(i)]) == kinds[i % 3]);
    return c;
  };
  const std::uint64_t c1 = instr(400), c2 = instr(800), c3 = instr(1600);
  // a re-parse into the same Message with PV1 present: the first-segment cache follows the new message
  const string with_pv1 = msg(3, true);
  REQUIRE(parse(with_pv1, m).ok());
  CHECK(string(r.kind_for(m, 2)) == "adt");
  CHECK(string(r.kind_for(m)) == "adt");
  if (c1 == 0 || c2 == 0 || c3 == 0) SKIP("perf_event_open unavailable");
  INFO(c1 << " " << c2 << " " << c3);
  CHECK(c3 - c2 < 3 * (c2 - c1));   // linear: about 2x; quadratic: about 4x
}
#endif

// frugal: verifies CON-009
TEST_CASE("recipe timing report prints per-resolve cost when HL7CORE_TIMING is set") {
  const auto p = site_a();
  const auto inputs = random_locations(256, 5);
  Resolver cached(p, 4096), cold(p, 0);
  const std::uint32_t id = cached.find("pv1_3");
  for (const auto& in : inputs) cached.resolve(id, in);
  CHECK(cached.memo_misses() > 0);
  if (!std::getenv("HL7CORE_TIMING")) return;
  using Clock = std::chrono::steady_clock;
  auto per_call = [&](Resolver& r, int reps) {
    std::uint64_t sink = 0;
    const auto t0 = Clock::now();
    for (int i = 0; i < reps; ++i)
      for (const auto& in : inputs) sink += r.resolve(id, in).outputs.size();
    const auto dt = std::chrono::duration<double, std::nano>(Clock::now() - t0).count();
    if (sink == 0) std::puts("");
    return dt / (static_cast<double>(reps) * static_cast<double>(inputs.size()));
  };
  std::printf("resolve hit  %8.1f ns\nresolve miss %8.1f ns\n", per_call(cached, 2000), per_call(cold, 20));
}

// ---- adversarial regexes (review 2026-11-19 S1) ---------------------------------------------------------------------

namespace {
constexpr std::size_t kBigField = std::size_t{1} << 20;  // 1 MiB field
constexpr std::size_t kSmallField = kBigField / 4;
// Linear work grows 4x from kSmallField to kBigField (quadratic: 16x); the margin covers the fixed cost of building states.
constexpr double kLinearRatioMax = 4.5;
}  // namespace

// frugal: verifies ISS-392
TEST_CASE("recipe regexes run in linear time on a 1 MiB field without deep recursion", "[iss392]") {
  const string big(kBigField, 'a');
  const auto results = [&](const string& when, const string& tmpl, const string& in) {
    const auto p = must_load(set_doc(R"(["o"])", R"j({"id":"a","when":)j" + when + R"j(,"take":{"o":")j" + tmpl + R"j("}})j"));
    Resolver r(p, 0);
    return run(r, "r", in);
  };
  CHECK(results(R"j({"text":{"regex":".*"}})j", "%0", big) == big);         // store: groups through the Pike VM
  CHECK(results("{}", "$0 | regex_rewrite('.*', 'x')", big) == "xx");      // the whole text, then the empty match at its end
  CHECK(results(R"j({"text":{"regex":"(a+)+$"}})j", "%1", big) == big);
  CHECK(results(R"j({"text":{"regex":"(a|a)*b"}})j", "%0", big) == "!no_match");
  // (a*)*c: a repeat of a body that can match empty is outside the subset (libstdc++ gives other groups there)
  CHECK(load_site(set_doc(R"(["o"])", R"j({"id":"a","when":{"text":{"regex":"(a*)*c"}},"take":{"o":"x"}})j")).error.code ==
        SiteErr::bad_regex);

  // the work counter of the matcher state: 4x the text is about 4x the work
  rx::Format x = rx::parse_format("x");
  for (const char* pat : {".*", "(a+)+$", "(a|a)*b", "a*b|a", "^(a|aa)+$"}) {
    const auto prog = rx::compile(pat, false);
    REQUIRE(prog);
    const auto work = [&](std::size_t n, int op) {
      const string in(n, 'a');
      rx::Scratch s;
      std::vector<std::pair<int, int>> caps;
      string out;
      if (op == 0) rx::search(s, 0, *prog, in);
      else if (op == 1) rx::captures(s, *prog, in, caps);
      else rx::replace_all(s, 0, *prog, x, in, out);
      return static_cast<double>(s.steps);
    };
    for (int op : {0, 1}) {
      INFO(pat << " op " << op);
      const double small = work(kSmallField, op), large = work(kBigField, op);
      CHECK(small > 0);
      CHECK(large / small <= kLinearRatioMax);
    }
  }
  for (const char* pat : {".*", "(a+)+$", "(a|a)*b", "a+"}) {  // a whole-text rewrite is linear too
    const auto prog = rx::compile(pat, false);
    rx::Scratch s1, s2;
    string out;
    rx::replace_all(s1, 0, *prog, x, string(kSmallField, 'a'), out);
    rx::replace_all(s2, 0, *prog, x, big, out);
    INFO(pat);
    CHECK(static_cast<double>(s2.steps) / static_cast<double>(s1.steps) <= kLinearRatioMax);
  }
}
