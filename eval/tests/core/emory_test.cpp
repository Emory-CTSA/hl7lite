// The Emory profile through the dependency-free path: the committed compiled JSON, load_site(), a Resolver. No YAML
// anywhere (REQ-021, REQ-018). The goldens were generated from the legacy Python by tools/codegen/gen_profile_goldens.py.
#include <catch2/catch_test_macros.hpp>
#include "hl7core/testing/source_root.hpp"

#include <atomic>
#include <cctype>
#include <cstdio>
#include <filesystem>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "golden_replay.hpp"
#include "hl7core/parse/parsers/message.hpp"
#include "hl7core/parse/sites/site.hpp"
#include "hl7core/parse/sites/recipe.hpp"

using namespace hl7core;
using std::string;
namespace fs = std::filesystem;

namespace {

const string kProfiles = HL7CORE_PROFILES_DIR;
const string kGolden = HL7CORE_GOLDEN_DIR;
const string kCore = HL7CORE_CORE_DIR;

std::shared_ptr<const Site> emory() {
  const string text = golden::slurp(kProfiles + "/sites/emory.profile.json");
  REQUIRE(!text.empty());
  const LoadResult lr = load_site(text);
  REQUIRE(lr.ok());
  return lr.site;
}

}  // namespace

// frugal: verifies REQ-021
// frugal: verifies DES-020
TEST_CASE("emory: the committed compiled profile reproduces every legacy golden exactly", "[emory]") {
  const auto p = emory();
  std::size_t total = 0, ok = 0, err = 0;
  for (const char* f : {"location.json", "wildcard.json", "pid.json", "obx.json"}) {
    const golden::Replay r = golden::replay(p, golden::slurp(kGolden + "/" + f));
    INFO(f);
    for (const string& s : r.samples) INFO(s);
    CHECK(r.total > 0);
    CHECK(r.bad == 0);
    total += r.total;
    ok += r.expect_ok;
    err += r.expect_err;
  }
  std::printf("emory goldens (compiled JSON): %zu cases, %zu values, %zu errors, all equal\n", total, ok, err);
  CHECK(total > 30000);
}

// frugal: verifies REQ-021
// frugal: verifies REQ-018
TEST_CASE("emory: vendor code tables select by OBR.21 and equal the legacy tables (R-21 fixes aside)", "[emory]") {
  const auto p = emory();
  std::vector<string> fails;
  const std::size_t n = golden::check_vendors(p, golden::slurp(kGolden + "/vendor.json"), fails);
  for (const string& s : fails) INFO(s);
  CHECK(n >= 20);
  CHECK(fails.empty());

  // the three R-21 cases, spelled out: these differ from the legacy lookup on purpose
  Resolver r(p);
  Message m;
  auto id = [&](const string& obr21) {
    const string msg = golden::obr_message("1^x^y", obr21);
    REQUIRE(parse(msg, m).ok());
    const Vendor* v = r.vendor_for(m);
    return v ? v->id : string("none");
  };
  CHECK(id("GECarescapeC_5.4.0.33_Carescape Connect_GE Healthcare") == "ge_carescape");
  CHECK(id("PhilipsL_5.4.1.16_IntelliVue Information Center (IIC) iX (HSOI)_Philips Medical Systems") == "philips_iic");
  CHECK(id("PhilipsDataExport_5.3.19.21_IntelliVue MX750_Philips Medical Systems") == "default");
  CHECK(id("GEUnityIS_1") == "ge_unity");
  CHECK(id("DatexA_5.3.20.34_CARESCAPE B850_Datex") == "default");
}

// frugal: verifies DES-020
// frugal: verifies REQ-021
TEST_CASE("emory: OBR.4 and message type dispatch to a kind", "[emory]") {
  const auto p = emory();
  Resolver r(p);
  Message m;
  auto kind = [&](const string& text) {
    REQUIRE(parse(text, m).ok());
    return string(r.kind_for(m));
  };
  CHECK(kind(golden::obr_message("182777000^monitoring of patient^SCT", "")) == "vitals");
  CHECK(kind(golden::obr_message("196616^MDC_EVT_ALARM^MDC", "")) == "alarm");
  CHECK(kind(golden::obr_message("69121^MDC_OBS_WAVE_CTS^MDC", "")) == "waveform");
  CHECK(kind(golden::obr_message("1^other^X", "")) == "unknown");
  CHECK(kind("MSH|^~\\&|A|B|C|D|20240101||ADT^A01|1|P|2.3\rPID|1\r") == "adt");
  CHECK(kind("MSH|^~\\&|A|B|C|D|20240101||ORM^O01|1|P|2.3\rPID|1\r") == "unknown");
  // `requires` (IHE layer, Q20): an OBR.4 kind needs MSH.9 ORU, as the hl7lite factory did
  CHECK(kind("MSH|^~\\&|A|B|C|D|20240101||ORM^O01|1|P|2.3\rOBR|1||X|182777000^monitoring of patient^SCT\r") == "unknown");
  // per OBR (Q19): each OBR is dispatched on its own OBR.4; the message-level answer is the first OBR's
  const string two = "MSH|^~\\&|A|B|C|D|20240101||ORU^R01|1|P|2.3\rOBR|1||X|196616^MDC_EVT_ALARM^MDC\rOBX|1\r"
                     "OBR|2||X|69121^MDC_OBS_WAVE_CTS^MDC\r";
  REQUIRE(parse(two, m).ok());
  CHECK(string(r.kind_for(m)) == "alarm");
  CHECK(string(r.kind_for(m, 1)) == "alarm");
  CHECK(string(r.kind_for(m, 3)) == "waveform");
  // the kinds come from the IHE layer, channel_to_type from the converted hl7lite table
  REQUIRE(p->kind("vitals"));
  CHECK(p->kind("vitals")->record == "numeric_sample");
  CHECK(p->kind("vitals")->map_obx_codes);
  CHECK(p->kind("waveform")->sample_value_type == "NA");
  CHECK(p->kind("waveform")->sample_period_contains == "TIME_PD_SAMP");
  CHECK(p->kind("adt")->family == KindSpec::Family::adt);
  CHECK(p->kind("unknown") == nullptr);
  const Table* ct = p->table("channel_to_type");
  REQUIRE(ct);
  REQUIRE(ct->find("MDC_ECG_ELEC_POTL_II"));
  CHECK((*ct->find("MDC_ECG_ELEC_POTL_II"))[0] == "WV_ECG");
}

// frugal: verifies REQ-033
// frugal: verifies REQ-021
TEST_CASE("emory: one shared Site gives identical results from several threads", "[emory][threads]") {
  const auto p = emory();
  const string text = golden::slurp(kGolden + "/location.json");
  constexpr std::size_t kThreads = 4;
  std::vector<golden::Replay> res(kThreads);
  std::vector<std::thread> th;
  for (std::size_t t = 0; t < kThreads; ++t)
    th.emplace_back([&, t] { res[t] = golden::replay(p, text, 1, 0); });  // every thread replays ALL cases on its own Resolver
  for (auto& t : th) t.join();
  for (std::size_t t = 0; t < kThreads; ++t) {
    CHECK(res[t].bad == 0);
    CHECK(res[t].total == res[0].total);
    CHECK(res[t].expect_ok == res[0].expect_ok);
  }
  CHECK(res[0].total > 20000);
}

namespace {

bool word_char(char c) { return std::isalnum(static_cast<unsigned char>(c)) || c == '_'; }

bool has_word(const string& text, const string& w) {
  for (std::size_t p = text.find(w); p != string::npos; p = text.find(w, p + 1)) {
    const bool left = p == 0 || !word_char(text[p - 1]);
    const bool right = p + w.size() >= text.size() || !word_char(text[p + w.size()]);
    if (left && right) return true;
  }
  return false;
}

}  // namespace

// frugal: verifies REQ-018
TEST_CASE("emory: no site or vendor literal appears in core/include or core/src", "[emory][req018]") {
  const auto p = emory();
  std::set<string> words = {"Emory", "CARESCAPE", "Carescape", "Philips", "Datex", "GECarescape", "GEUnityIS", "PhilipsL_",
                            "CAPSULE", "DEPID", "NLICU", "EHPOHA", "CVPODS", "CVICU"};
  // hospital codes and names of the Emory tables, and every vendor match operand
  for (const char* t : {"canonical_hospitals", "hospital_to_canonical"}) {
    const Table* tb = p->table(t);
    REQUIRE(tb != nullptr);
    for (const auto& row : tb->rows) words.insert(row.first);
  }
  for (const auto& row : p->table("unit_to_canonical")->rows)
    if (row.second.size() == 2 && row.second[1].size() >= 5) words.insert(row.second[1]);
  for (const Vendor& v : p->vendors)
    for (const Matcher& m : v.match) words.insert(m.text);
  REQUIRE(words.size() > 40);

  std::size_t files = 0;
  std::vector<string> hits;
  for (const auto& e : fs::recursive_directory_iterator(kCore)) {   // the library tree: every module, not the authoring tools
    if (!e.is_regular_file() || *fs::relative(e.path(), kCore).begin() == "tools") continue;
    // The generated HL7 code dictionaries hold the standard's table codes, which can coincide with a site abbreviation by chance (EAC is an HL7 code).
    if (e.path().filename() == "code_tables.hpp") continue;
    const string text = golden::slurp(e.path().string());
    ++files;
    for (const string& w : words)
      if (has_word(text, w)) hits.push_back(e.path().filename().string() + ": " + w);
  }
  CHECK(files > 10);
  for (const string& h : hits) INFO(h);
  CHECK(hits.empty());
}

// frugal: ISS-142
// frugal: verifies REQ-021
TEST_CASE("emory: obx_3 and obx_6 are total over standard component counts (ISS-142, F4)", "[emory][iss142]") {
  const auto p = emory();
  Resolver r(p);
  auto get = [&](const char* set, const string& in, const char* out) {
    const Result& res = r.resolve(set, in);
    REQUIRE(res.ok());
    return string(res.get(out));
  };
  // obx_3: 4+ components (CWE with alternate coding) use c1..c3
  CHECK(get("obx_3", "150456^MDC_PRESS^MDC^ALT^alt text^ALTSYS", "name") == "MDC_PRESS");
  CHECK(get("obx_3", "150456^MDC_PRESS^MDC^ALT^alt text^ALTSYS", "code") == "MDC:150456");
  CHECK(get("obx_3", "27^^CAPSULE^x^y^z^w", "name") == "CAPSULE:27");  // empty name becomes the code
  CHECK(get("obx_3", "A^B^C^D", "code") == "C:A");
  // obx_6: c2 else c1 for any count (O-3 default)
  CHECK(get("obx_6", "mmHg", "uom") == "mmHg");
  CHECK(get("obx_6", "mmHg^UCUM", "uom") == "UCUM");
  CHECK(get("obx_6", "bpm^^", "uom") == "bpm");
  CHECK(get("obx_6", "^mmHg^UCUM^x^y", "uom") == "mmHg");
  CHECK(get("obx_6", "a^b^c^d", "uom") == "b");
  // pid_3 / pid_5 directly
  CHECK(get("pid_3", "123^^^HOSP^MR^FAC", "mrn") == "123");
  CHECK(get("pid_3", "I", "mrn") == "");
  CHECK(get("pid_5", "DOE^JANE^Q", "middle_initial") == "Q");
  CHECK(get("pid_5", "DOE^JANE^Q^JR", "first_name") == "JANE");
  CHECK(!r.resolve("pid_5", "A^B^C^D^E^F^G^H^I^J^K^L^M^N^O").ok());
}

// frugal: verifies ISS-023
// frugal: verifies REQ-021
TEST_CASE("emory: a PACU bed in the hospital-suffix form is a bed of that hospital's PACU (ISS-023, DV-46)", "[emory][iss023]") {
  const auto p = emory();
  Resolver r(p);
  auto loc = [&](const string& in) {
    const Result& res = r.resolve("pv1_3", in);
    REQUIRE(res.ok());
    return string(res.get("hospital")) + "/" + string(res.get("unit")) + "/" + string(res.get("bed"));
  };
  // owner decision 2026-11-30: legacy gave ""/""/JC12 and ""/""/SJ12 (the JC/SJ bed never matched a wildcard)
  CHECK(loc("PACU^^12^Emory Johns Creek Hospital") == "EJCH/EJCH_PACU/12");
  CHECK(loc("PACU^^12^Emory St Joseph's Hospital") == "ESJH/ESJH_PACU/12");
  CHECK(loc("PACU^^12^Emory Johns Creek Hospital^R") == "EJCH/EJCH_PACU/12");
  CHECK(loc("PACU^^CV12^Emory St Joseph's Hospital") == "ESJH/ESJH_PACU/CV12-01");  // the bed canonicalisation of other units
  CHECK(!r.resolve("pv1_3", "PACU^^CV1^Emory St Joseph's Hospital").ok());           // short CV bed fails like other units
  // unchanged: another hospital, and the neighbouring ED rule
  CHECK(loc("PACU^^12^Some Other Hospital") == "//12");
  CHECK(loc("ED^^EDH2^Emory St Joseph's Hospital") == "ESJH/ESJH_ED/EDH2");
}
