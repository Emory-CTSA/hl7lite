// Three-layer conformance suite (R26, docs/API_REVIEW.md 5.4.3): the C++ reference runner. The same fixtures
// (tests/fixtures/conformance/*.hl7) go through Session (BedRowBuilder) and a PlanExtractor with a fixed binding set; the
// canonical text (DES-012) must equal tests/fixtures/conformance/expected/{session,extract}.canon byte for byte. The plain-C
// client (core/tests/c/conformance_client.c) and Python (bindings/python/tests/test_conformance.py) write the same text.
// Regenerate (deliberately, e.g. when R25 lands): HL7CORE_CONFORMANCE_UPDATE=1 hl7core_tests "[conformance]"; for a review copy
// elsewhere (suite untouched): HL7CORE_CONFORMANCE_OUT=<dir> hl7core_tests "[conformance]".
// Protocol (identical in the three runners; see tests/fixtures/conformance/README.md):
//   fixtures: *.hl7 sorted by file name; message = file bytes with CRLF/LF -> CR, trailing CRs dropped
//   session.canon: "# add <file> kind=<k> error=<name> rows=<n> cid=<id>" per fixture (source_offset = index), then per taken
//     batch "# take <label> rows=<n>" + canonical lines, then "# report ..." and one "# <group> k=v ..." line per counter group
//   extract.canon: per fixture "# store <file> code=<status> rows=<n>" + canonical lines of a fresh batch (store_rows OBX),
//     then "# report ..." and "# dict_obx3 <i>=<text> ..."
#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <map>
#include <memory>
#include <sstream>
#include <string>
#include <vector>

#include "hl7core/batch.hpp"
#include "hl7core/bed_rows.hpp"
#include "hl7core/canonical.hpp"
#include "hl7core/engine.hpp"
#include "hl7core/extract.hpp"
#include "hl7core/hl7core_c.h"   // status codes only (HL7C_E_PARSE = what hl7c_extractor_store returns)
#include "hl7core/message.hpp"
#include "hl7core/profile.hpp"
#include "hl7core/session.hpp"
#include "hl7core/time.hpp"

using namespace hl7core;
using std::string;
namespace fs = std::filesystem;

namespace {

const string kDir = string(HL7CORE_FIXTURES_DIR) + "/conformance";
const string kExpected = kDir + "/expected";
const string kProfile = string(HL7CORE_PROFILES_DIR) + "/site/emory.profile.json";

string slurp(const string& path) {
  std::ifstream f(path, std::ios::binary);
  std::ostringstream s;
  s << f.rdbuf();
  return s.str();
}

struct Fixture {
  string name, msg;
};

std::vector<Fixture> fixtures() {
  std::vector<string> names;
  for (const auto& e : fs::directory_iterator(kDir))
    if (e.is_regular_file() && e.path().extension() == ".hl7") names.push_back(e.path().filename().string());
  std::sort(names.begin(), names.end());
  std::vector<Fixture> out;
  for (const auto& n : names) {
    const string raw = slurp(kDir + "/" + n);
    string m;
    for (std::size_t i = 0; i < raw.size(); ++i) {
      if (raw[i] == '\r' && i + 1 < raw.size() && raw[i + 1] == '\n') continue;
      m += raw[i] == '\n' ? '\r' : raw[i];
    }
    while (!m.empty() && m.back() == '\r') m.pop_back();
    out.push_back({n, m});
  }
  return out;
}

void group(string& out, const char* name, const std::map<string, std::uint64_t>& m) {
  out += "# ";
  out += name;
  for (const auto& [k, v] : m) out += " " + k + "=" + std::to_string(v);
  out += "\n";
}

void take(string& out, const char* label, const RecordBatch& b) {
  out += "# take " + string(label) + " rows=" + std::to_string(b.rows()) + "\n";
  write_canonical(b, out);
}

// B: Session (the expected files, step 5 A) or BedRowBuilder (review copy until 5f: HL7CORE_CONFORMANCE_OUT with HL7CORE_CONFORMANCE_SESSION=old)
template <class B>
string run_session(const std::vector<Fixture>& fx) {
  const LoadResult lr = load_profile(slurp(kProfile));
  REQUIRE(lr.ok());
  B rb(lr.profile);
  string out;
  for (std::size_t i = 0; i < fx.size(); ++i) {
    const auto o = rb.add(fx[i].msg, static_cast<std::int64_t>(i));
    out += "# add " + fx[i].name + " kind=" + o.kind + " error=" + bed_err_name(o.err) + " rows=" + std::to_string(o.rows) +
           " cid=" + o.control_id + "\n";
  }
  const BedOutputs t = rb.take();
  for (std::size_t i = 0; i < t.bed.size(); ++i) take(out, t.bed_kinds[i].c_str(), t.bed[i]);
  take(out, "adt_event", t.adt_events);
  take(out, "patient_to_bed", t.patient_to_bed);
  take(out, "message_unrouted", t.message_unrouted);
  take(out, "message_error", t.message_error);
  const BedReport& r = rb.report();
  out += "# report messages=" + std::to_string(r.messages) + " rounded=" + std::to_string(r.numbers.rounded) +
         " too_wide=" + std::to_string(r.numbers.too_wide) + " bad=" + std::to_string(r.numbers.bad) +
         " empty=" + std::to_string(r.numbers.empty) + " first_too_wide_index=" + std::to_string(r.first_too_wide.index_or_none()) +
         " first_too_wide_pos=" + std::to_string(r.first_too_wide.pos_or_none()) + "\n";
  // the groups come from the one counter enumeration (ISS-222), keys in enumeration order
  std::map<string, std::map<string, std::uint64_t>> g;
  for (const char* name : {"rows", "errors", "time", "patient_to_bed"}) g[name];
  for_each_counter(r, rb.profile(), [&g](const char* grp, std::string_view k, std::int64_t v) {
    if (auto it = g.find(grp); it != g.end()) it->second[string(k)] = static_cast<std::uint64_t>(v);
  });
  for (const char* name : {"rows", "errors", "time", "patient_to_bed"}) group(out, name, g[name]);
  return out;
}

// The fixed binding set: MSH-7 dt group, OBX-2 code group, OBX-3 dictionary (on), OBX-5 float32 (routed by OBX-2), extras.
const ColumnDesc kCols[] = {
    {"msh7_ts", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true}, {"msh7_digits", HL7C_T_UINT8, HL7C_T_UINT8, true},
    {"msh7_zone", HL7C_T_INT16, HL7C_T_INT16, true},             {"obx2_code", HL7C_T_UINT8, HL7C_T_UINT8, true},
    {"obx2_raw", HL7C_T_STRING, HL7C_T_STRING, true},            {"obx3_dict", HL7C_T_UINT16, HL7C_T_UINT16, true},
    {"value", HL7C_T_FLOAT32, HL7C_T_FLOAT32, true},             {"extras", HL7C_T_EXTRAS, HL7C_T_EXTRAS, false}};

string run_extract(const std::vector<Fixture>& fx) {
  using K = PlanExtractor::StoreBinding;
  const LoadResult lr = load_profile(R"({"profile_format":1,"name":"c","tz":{"zone":"UTC"}})");   // = hl7c_extractor_create(NULL)
  REQUIRE(lr.ok());
  TimeParser tp(*lr.profile);
  EngineContext ctx(tp);
  PlanExtractor ex(ctx);
  ex.set_value_rules(lr.profile);
  ex.set_dictionaries({true, false, false, false});
  K sb;
  sb.items = {{.tag = segment_tag("MSH"), .field = 7, .col = 0, .ncols = 3},
              {.tag = segment_tag("OBX"), .field = 2, .col = 3, .ncols = 2},
              {.tag = 0, .field = 0, .col = 5, .ncols = 1, .kind = K::dict_obx3},
              {.tag = segment_tag("OBX"), .field = 5, .col = 6, .ncols = 1}};
  sb.extras_col = 7;
  BatchReport rep;
  std::int64_t records = 0, rows = 0, typed = 0, extras = 0;
  string out;
  Message m;
  for (const auto& f : fx) {
    RecordBatch b{std::span<const ColumnDesc>(kCols)};
    int code = HL7C_OK;
    const Status ps = parse(f.msg, m);
    if (!ps.ok()) {
      code = HL7C_E_PARSE;
    } else {
      ex.begin(m);
      const auto r = ex.store_rows(m, b, sb, segment_tag("OBX"), rep, 0);
      records += 1;
      rows += static_cast<std::int64_t>(b.rows());
      typed += static_cast<std::int64_t>(r.typed);
      extras += static_cast<std::int64_t>(r.extras);
    }
    out += "# store " + f.name + " code=" + std::to_string(code) + " rows=" + std::to_string(b.rows()) + "\n";
    write_canonical(b, out);
  }
  out += "# report records=" + std::to_string(records) + " rows=" + std::to_string(rows) + " typed=" + std::to_string(typed) +
         " extras=" + std::to_string(extras) + " rounded=" + std::to_string(rep.values.rounded) + " too_wide=" + std::to_string(rep.values.too_wide) +
         " bad=" + std::to_string(rep.values.bad) + " undecoded=" + std::to_string(rep.undecoded) +
         " escaped_names=" + std::to_string(rep.escaped_names) + "\n";
  out += "# dict_obx3";
  TextDictionary& d = ex.dictionary(K::dict_obx3);
  for (std::uint32_t i = TextDictionary::kFirst; !d.text(i).empty(); ++i) out += " " + std::to_string(i) + "=" + string(d.text(i));
  out += "\n";
  return out;
}

// First differing line (1-based) of two texts, as a readable message; empty when equal.
string first_diff(const string& want, const string& got) {
  if (want == got) return {};
  std::istringstream a(want), b(got);
  string la, lb;
  for (int n = 1;; ++n) {
    const bool ha = static_cast<bool>(std::getline(a, la)), hb = static_cast<bool>(std::getline(b, lb));
    if (!ha && !hb) return "texts differ only in line endings";
    if (!ha || !hb || la != lb)
      return "line " + std::to_string(n) + "\n  want: " + (ha ? la : "<eof>") + "\n  got:  " + (hb ? lb : "<eof>");
  }
}

std::map<string, string> digests() {
  std::map<string, string> d;
  std::istringstream s(slurp(kExpected + "/digests.txt"));
  string k, v;
  while (s >> k >> v) d[k] = v;
  return d;
}

}  // namespace

// frugal: verifies REQ-069
// frugal: verifies REQ-068
// frugal: verifies REQ-067
// frugal: verifies ISS-223
TEST_CASE("conformance: Session and PlanExtractor over the conformance fixtures equal the expected canonical text", "[conformance]") {
  const auto fx = fixtures();
  REQUIRE(fx.size() >= 10);
  // HL7CORE_CONFORMANCE_OUT=<dir>: write the would-be expected files there for review, the suite untouched (ISS-232)
  const char* const out_dir = std::getenv("HL7CORE_CONFORMANCE_OUT");
  // frugal: ISS-234  session.canon comes from the Session (step 5 A); HL7CORE_CONFORMANCE_SESSION=old (review copies only) from
  // BedRowBuilder until 5f (ISS-235)
  const char* const which = std::getenv("HL7CORE_CONFORMANCE_SESSION");
  const bool old_session = out_dir && which && string(which) == "old";
  const std::pair<const char*, string> runs[] = {{"session", old_session ? run_session<BedRowBuilder>(fx) : run_session<Session>(fx)},
                                                 {"extract", run_extract(fx)}};
  if (std::getenv("HL7CORE_CONFORMANCE_UPDATE") || out_dir) {
    const string dir = out_dir ? string(out_dir) : kExpected;
    fs::create_directories(dir);
    string dig;
    for (const auto& [name, text] : runs) {
      std::ofstream(dir + "/" + name + ".canon", std::ios::binary) << text;
      dig += string(name) + " " + digest_hex(fnv1a64(text)) + "\n";
    }
    std::ofstream(dir + "/digests.txt", std::ios::binary) << dig;
    WARN("conformance: expected files written in " << dir);
    return;
  }
  const auto dig = digests();
  for (const auto& [name, text] : runs) {
    INFO(name);
    const string want = slurp(kExpected + "/" + name + ".canon");
    REQUIRE(dig.count(name) == 1);
    CHECK(digest_hex(fnv1a64(want)) == dig.at(name));   // the expected file matches its recorded digest
    const string diff = first_diff(want, text);
    INFO(diff);
    CHECK(diff.empty());
  }
}
