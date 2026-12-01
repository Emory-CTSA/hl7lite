// Session: the bed-centric rows (ISS-131 / H2, REQ-068, ISS-235; docs/HL7CORE_PY.md sections 3, 7): hand-made 2.3 / 2.6 messages of each
// kind, a service type outside the IHE layer through a site layer, ADT events and visit_to_bed observations, the
// number and time rules (the differential against the legacy rows went with LegacyRowBuilder at ABI 6, R3).
#include <catch2/catch_test_macros.hpp>
#include "hl7core/testing/source_root.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <clocale>
#include <cmath>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <random>
#include <set>
#include <sstream>
#include <string>
#include <thread>
#include <tuple>
#include <vector>

#if defined(__linux__)
#include <linux/perf_event.h>
#include <sys/ioctl.h>
#include <sys/syscall.h>
#include <unistd.h>
#endif

#include "golden_replay.hpp"
#include "hl7core/canonical.hpp"
#include "hl7core/io/split.hpp"
#include "hl7core/parse/sites/recipe.hpp"
#include "hl7core/parse/session.hpp"
#include "../../../core/parse/records/batch_pool.hpp"   // internal header (the pool's behavior is tested here)
#include "../../../core/parse/adt_state.hpp"            // internal header (ISS-476: the state's change path)
#include "hl7core/parse/parsers/text.hpp"
#include "hl7core/parse/parsers/time.hpp"
#include "time_ref.hpp"

using namespace hl7core;
using std::string;

namespace {

string emory_json() { return golden::slurp(string(HL7CORE_PROFILES_DIR) + "/sites/emory.profile.json"); }

std::shared_ptr<const Site> load(const string& json) {
  const LoadResult lr = load_site(json);
  INFO(site_err_name(lr.error.code) << " " << lr.error.path);
  REQUIRE(lr.ok());
  return lr.site;
}
std::shared_ptr<const Site> emory() { return load(emory_json()); }

// The compiled form of a site layer over Emory that adds one service type (OBR-4 99999, an IHE-style numeric kind) with
// one dispatch rule in front and one `kinds` entry: no code change (G2).
std::shared_ptr<const Site> emory_plus_neuro() {
  string j = emory_json();
  const string d = "\"dispatch\":[";
  const auto dp = j.find(d);
  REQUIRE(dp != string::npos);
  j.insert(dp + d.size(), R"({"field":"OBR.4","id":"neuro","kind":"neuro","requires":{"field":"MSH.9","when":{"c1":"ORU"}},)"
                          R"("when":{"c1":"99999"}},)");
  const string k = "\"kinds\":{";
  const auto kp = j.find(k);
  REQUIRE(kp != string::npos);
  j.insert(kp + k.size(), R"("neuro":{"map":"header","record":"numeric_sample"},)");
  return load(j);
}

// ISS-445: Emory with a second adt-family kind, adt_upd (ADT^A08), dispatched in front of `adt`.
string emory_two_adt_json() {
  string j = emory_json();
  const string d = "\"dispatch\":[";
  const auto dp = j.find(d);
  REQUIRE(dp != string::npos);
  j.insert(dp + d.size(), R"({"field":"MSH.9","id":"adt_upd","kind":"adt_upd","when":{"c1":"ADT","c2":"A08"}},)");
  const string k = "\"kinds\":{";
  const auto kp = j.find(k);
  REQUIRE(kp != string::npos);
  j.insert(kp + k.size(), R"("adt_upd":{"map":"header","record":"adt_event"},)");
  return j;
}

std::size_t col(const RecordBatch& b, const char* name) {
  const auto& kd = schema::kinds[b.kind()];
  for (std::size_t c = 0; c < kd.column_count; ++c)
    if (string(kd.columns[c].name) == name) return c;
  FAIL("no column " << name);
  return 0;
}
bool valid(const RecordBatch& b, const char* name, std::size_t row) {
  const Column& c = b.column(col(b, name));
  return !c.desc.nullable || ((c.validity[row >> 3] >> (row & 7)) & 1);
}
std::optional<string> str(const RecordBatch& b, const char* name, std::size_t row) {
  if (!valid(b, name, row)) return std::nullopt;
  const Column& c = b.column(col(b, name));
  const auto* d = reinterpret_cast<const char*>(c.data.data());
  return string(d + c.offsets[row], d + c.offsets[row + 1]);
}
std::optional<std::int64_t> i64(const RecordBatch& b, const char* name, std::size_t row) {
  if (!valid(b, name, row)) return std::nullopt;
  std::int64_t v;
  std::memcpy(&v, b.column(col(b, name)).data.data() + 8 * row, 8);
  return v;
}
std::int32_t i32(const RecordBatch& b, const char* name, std::size_t row) {
  std::int32_t v;
  std::memcpy(&v, b.column(col(b, name)).data.data() + 4 * row, 4);
  return v;
}
int u8(const RecordBatch& b, const char* name, std::size_t row) { return b.column(col(b, name)).data[row]; }
std::optional<float> f32(const RecordBatch& b, const char* name, std::size_t row) {
  if (!valid(b, name, row)) return std::nullopt;
  float v;
  std::memcpy(&v, b.column(col(b, name)).data.data() + 4 * row, 4);
  return v;
}
std::vector<float> floats(const RecordBatch& b, const char* name, std::size_t row) {
  const Column& c = b.column(col(b, name));
  std::vector<float> out;
  for (auto k = c.offsets[row]; k < c.offsets[row + 1]; ++k) {
    float v;
    std::memcpy(&v, c.children[0].data.data() + 4 * static_cast<std::size_t>(k), 4);
    out.push_back(v);
  }
  return out;
}
// a bed kind's batch of take() / outputs(), or null
const RecordBatch* bed_of(const SessionOutputs& o, std::string_view kind) {
  for (std::size_t i = 0; i < o.bed_kinds.size(); ++i)
    if (o.bed_kinds[i] == kind) return &o.bed[i];
  return nullptr;
}
bool has_col(const RecordBatch& b, const char* name) {
  for (std::size_t c = 0; c < b.column_count(); ++c)
    if (string(b.column(c).desc.name) == name) return true;
  return false;
}
std::uint64_t err(const Session& rb, SessionErr e) { return rb.report().errors[static_cast<std::size_t>(e)]; }
std::uint64_t terr(const Session& rb, const char* k) {
  for (int i = 0; i < kTimeCounterCount; ++i)
    if (string(time_counter_name(i)) == k) return rb.report().time[static_cast<std::size_t>(i)];
  return 0;
}
// rows stored to a profile kind (by name); the report indexes by profile kind
std::uint64_t rows_of(const Session& rb, const char* kind) {
  const auto& ks = rb.site().kinds;
  for (std::size_t i = 0; i < ks.size(); ++i)
    if (ks[i].name == kind) return rb.report().rows[i];
  return ~std::uint64_t{0};
}
bool rows_touched(const Session& rb, const char* kind) {
  const auto& ks = rb.site().kinds;
  for (std::size_t i = 0; i < ks.size(); ++i)
    if (ks[i].name == kind) return rb.report().rows_touched[i] != 0;
  return false;
}

const string kPid = "PID|1||MRN7^^^^MR||DOE^JANE^Q^^^^L||19800101|F||||||||||V77\r";
const string kPidNoId = "PID|1||||DOE^JANE^Q^^^^L||19800101|F||||||||||V77\r";   // no PID-3: the OBX codes name the patient
const string kPv1 = "PV1|1|I|EUH-4TN-T434||||||||||||||||VPV1\r";
string msh(const string& type, const string& ver, const string& ts = "20240102030405-0500", const string& id = "C1") {
  return "MSH|^~\\&|APP|FAC|R|R|" + ts + "||" + type + "|" + id + "|P|" + ver + "\r";
}
// MSH with explicit MSH-3, MSH-4, MSH-11 and MSH-21 (Q-H2-9); ver is MSH-12.
string msh_full(const string& f3, const string& f4, const string& f11, const string& f21) {
  return "MSH|^~\\&|" + f3 + "|" + f4 + "|R|R|20240102030405-0500||ADT^A01|C1|" + f11 + "|2.6|||||||||" + f21 + "\r";
}
string vitals_obr(const string& ts = "20240102030405-0500") {
  return "OBR|1||X|182777000^monitoring of patient^SCT|||" + ts + "|20240102030406-0500" + string(13, '|') + "DEV_1\r";
}

const std::int64_t kT = 1704182645LL * 1000000000LL;  // 2024-01-02T03:04:05-05:00

}  // namespace

// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: a profile without kinds is rejected, kinds map to the generated bed kinds", "[bed_rows]") {
  CHECK_THROWS_AS(Session(load(R"({"profile_format":1,"name":"t"})")), std::invalid_argument);
  CHECK_THROWS_AS(Session(emory(), SessionOptions{{"adt"}}), std::invalid_argument);  // not a bed kind
  Session rb(emory());
  const SessionOutputs& o = rb.outputs();
  CHECK(o.bed_kinds == std::vector<string>{"alarm", "vitals", "waveform"});
  CHECK(bed_of(o, "vitals")->kind() == HL7C_RECORD_NUMERIC_SAMPLE);
  CHECK(bed_of(o, "waveform")->kind() == HL7C_RECORD_WAVEFORM_SEGMENT);
  CHECK(bed_of(o, "alarm")->kind() == HL7C_RECORD_ALARM);
  CHECK(record_id_for_name("lab_result") == -1);
  // bed kinds carry no patient columns (G3)
  for (const RecordBatch& b : o.bed)
    for (std::size_t c = 0; c < b.column_count(); ++c) CHECK(string(b.column(c).desc.name).find("patient") == string::npos);
}

// frugal: verifies ISS-442
TEST_CASE("bed rows: numeric_sample notes hold the NTE-3 of the NTEs right after each OBX, joined by a newline", "[bed_rows][iss442]") {
  Session rb(emory());
  // NTE before any OBX: no row's; an NTE with an empty NTE-3 adds nothing; the last OBX has no NTE
  const string m = msh("ORU^R01", "2.6") + kPid + kPv1 + vitals_obr() + "NTE|1||before\r" +
                   "OBX|1|NM|147842^MDC_ECG_HEART_RATE^MDC|1|72|264864^bpm^MDC\rNTE|1||first\rNTE|2||second\r"
                   "OBX|2|NM|150456^MDC_PRESS_BLD_NONINV_SYS^MDC||120|mmHg\rNTE|1\r"
                   "OBX|3|NM|150456^MDC_PRESS_BLD_NONINV_SYS^MDC||121|mmHg\r";
  for (std::size_t k = 0; k < 2; ++k) REQUIRE(rb.add(m, k).err == SessionErr::ok);   // append mode, then the runs view
  const RecordBatch& v = *bed_of(rb.outputs(), "vitals");
  REQUIRE(v.rows() == 6);
  for (std::size_t r = 0; r < 6; r += 3) {
    CHECK(str(v, "notes", r) == "first\nsecond");
    CHECK(str(v, "notes", r + 1) == std::nullopt);
    CHECK(str(v, "notes", r + 2) == std::nullopt);
    CHECK(f32(v, "value", r + 2) == 121.0f);
  }
  CHECK(col(v, "notes") == schema::kinds[HL7C_RECORD_NUMERIC_SAMPLE].column_count - 1);   // appended: no earlier column moves
}

// frugal: verifies ISS-407
TEST_CASE("bed rows: bed_kinds() between adds leaves the open runs open; outputs() closes them", "[bed_rows]") {
  Session rb(emory());
  const SessionOutputs& o = rb.outputs();   // the reference stays valid; reading run_token through it does not trim
  const RecordBatch& v = *bed_of(o, "vitals");
  const string m = msh("ORU^R01", "2.6") + kPid + kPv1 + vitals_obr() + "OBX|1|NM|147842^MDC_ECG_HEART_RATE^MDC|1|72|264864^bpm^MDC\r";
  REQUIRE(rb.add(m, 0).err == SessionErr::ok);   // the first call into an empty batch stores in append mode
  REQUIRE(rb.add(m, 1).err == SessionErr::ok);
  REQUIRE(v.run_token() != 0);   // the second leaves its text runs open
  CHECK(rb.bed_kinds() == o.bed_kinds);
  CHECK(v.run_token() != 0);     // no reopen forced on the next add
  REQUIRE(rb.add(m, 2).err == SessionErr::ok);
  CHECK(v.run_token() != 0);
  rb.outputs();
  CHECK(v.run_token() == 0);     // control: outputs() trims
}

// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: vitals of 2.3 and 2.6 messages, one row per OBX", "[bed_rows]") {
  for (const string ver : {"2.3", "2.6"}) {
    Session rb(emory());
    const string m = msh("ORU^R01", ver) + kPid + kPv1 + vitals_obr() +
                     "OBX|1|NM|147842^MDC_ECG_HEART_RATE^MDC|1|72|264864^bpm^MDC|50-120|N|||F|||20240102030405-0500|||||||DEV7\r"
                     "OBX|2|NM|150456^MDC_PRESS_BLD_NONINV_SYS^MDC||120.5|mmHg\r"
                     "OBX|3|NM|150456^MDC_PRESS_BLD_NONINV_SYS^MDC||121|mmHg\r";  // same name again: its own row (Q15)
    const auto o = rb.add(m, 100);
    INFO(ver);
    REQUIRE(o.err == SessionErr::ok);
    CHECK(o.kind == "vitals");
    CHECK(o.rows == 3);
    CHECK(o.control_id == "C1");
    const RecordBatch& v = *bed_of(rb.outputs(), "vitals");
    REQUIRE(v.rows() == 3);
    CHECK(i64(v, "msg_time_ns", 0) == kT);
    CHECK(str(v, "hl7_type", 0) == "ORU^R01");
    CHECK(str(v, "msg_profile", 0) == std::nullopt);
    CHECK(str(v, "processing_id", 0) == "P");
    CHECK(str(v, "sending_app", 0) == "APP");
    CHECK(str(v, "hospital", 0) == "EUH");
    CHECK(str(v, "sending_facility", 0) == "FAC");
    // ISS-144: dropped columns
    for (const char* gone : {"profile", "deployment", "source_app", "hospital_pv1", "hospital_msh4", "service_name", "channel_id",
                             "channel_id_obx4_21", "channel_id_obx3", "code", "nsamp", "extras"})
      CHECK_FALSE(has_col(v, gone));
    CHECK(str(v, "bed_unit", 0) == "EUH 4T NORTH ICU");
    CHECK(str(v, "bed_id", 0) == "T434-01");
    CHECK(str(v, "bed_raw", 0) == "EUH-4TN-T434");
    CHECK(i64(v, "source_offset", 0) == 100);
    CHECK(i32(v, "source_length", 0) == static_cast<std::int32_t>(m.size()));
    CHECK(i32(v, "seq", 2) == 2);
    CHECK(str(v, "src", 0) == "DEV_1");
    CHECK(str(v, "service_code", 0) == "182777000");
    CHECK(str(v, "service", 0) == "182777000^monitoring of patient^SCT");
    CHECK(i64(v, "obr_start_ns", 0) == kT);
    CHECK(i64(v, "obr_end_ns", 0) == kT + 1000000000LL);
    CHECK(i64(v, "obx_time_ns", 0) == kT);
    CHECK(i64(v, "obx_time_ns", 1) == std::nullopt);
    CHECK(str(v, "channel", 0) == "MDC_ECG_HEART_RATE");
    CHECK(str(v, "obx_id", 0) == "147842^MDC_ECG_HEART_RATE^MDC");
    CHECK(str(v, "obx_subid", 0) == "1");
    CHECK(str(v, "obx_instance_id", 0) == "DEV7");
    CHECK(str(v, "obx_subid", 1) == std::nullopt);  // no ":" sentinel (F8)
    CHECK(str(v, "obx_instance_id", 1) == std::nullopt);
    CHECK(str(v, "channel_type", 0) == "NUM");  // channel_to_type (hl7lite v0.2.0)
    CHECK(str(v, "value_type", 0) == "NM");
    CHECK(f32(v, "value", 0) == 72.0f);
    CHECK(f32(v, "value", 1) == 120.5f);
    CHECK(str(v, "value_text", 0) == std::nullopt);  // exact and alone
    CHECK(str(v, "unit", 0) == "264864^bpm^MDC");    // OBX-6 whole (O-3)
    CHECK(str(v, "ref_range", 0) == "50-120");
    CHECK(str(v, "ref_range", 1) == std::nullopt);
    CHECK(str(v, "abnormal_flag", 0) == "N");
    CHECK(str(v, "status", 0) == "F");
    CHECK(str(v, "status", 1) == std::nullopt);
    CHECK(i32(v, "obx_seg", 0) == 4);  // MSH PID PV1 OBR OBX
    CHECK(i32(v, "obx_seg", 2) == 6);
    CHECK(rows_of(rb, "vitals") == 3);
    std::int16_t off;
    std::memcpy(&off, v.column(col(v, "msg_tz_offset_min")).data.data(), 2);
    CHECK(off == -300);
  }
}

// frugal: verifies REQ-068
// frugal: verifies ISS-144
// frugal: verifies ISS-234
TEST_CASE("bed rows: alarm obx_id is OBX-3 whole, its text in value_text", "[bed_rows]") {
  Session rb(emory());
  const string m = msh("ORU^R01", "2.6") + kPid + kPv1 +
                   "OBR|1||X|196616^MDC_EVT_ALARM^MDC|||20240102030405-0500\r"
                   "OBX|1|ST|196616^MDC_EVT_ALARM^MDC|4|HIGH HR||||||F||||||||||DEV7\r"
                   "OBX|2|ST|196616^MDC_EVT_ALARM^MDC||\r";
  REQUIRE(rb.add(m).err == SessionErr::ok);
  const RecordBatch& a = *bed_of(rb.outputs(), "alarm");
  REQUIRE(a.rows() == 2);
  CHECK(str(a, "obx_id", 0) == "196616^MDC_EVT_ALARM^MDC");
  CHECK(str(a, "obx_subid", 0) == "4");
  CHECK(str(a, "obx_instance_id", 0) == "DEV7");
  CHECK(str(a, "channel", 0) == "MDC_EVT_ALARM");
  CHECK(str(a, "channel_type", 0) == "other");
  CHECK(str(a, "value_type", 0) == "ST");
  CHECK(str(a, "value_text", 0) == "HIGH HR");
  CHECK(str(a, "value_text", 1) == std::nullopt);
  CHECK(str(a, "status", 0) == "F");
  CHECK_FALSE(has_col(a, "code"));
}

// Field slices of a checked message go in unchecked (ISS-151): multi-byte text arrives intact; an invalid message is
// rejected before any slice is taken.
// frugal: verifies ISS-151
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: multi-byte field text through the trusted appends", "[bed_rows][iss151]") {
  Session rb(emory());
  const string m = msh("ORU^R01", "2.6", "20240102030405-0500", "C\xC3\xA9") + kPid + kPv1 +
                   "OBR|1||X|196616^MDC_EVT_ALARM^MDC|||20240102030405-0500\r"
                   "OBX|1|ST|196616^MDC_EVT_ALARM^MDC|\xE6\x97\xA5|FR\xC3\x89Q \xF0\x9F\x98\x80^x||||||F\r";
  REQUIRE(rb.add(m).err == SessionErr::ok);
  const RecordBatch& a = *bed_of(rb.outputs(), "alarm");
  REQUIRE(a.rows() == 1);
  CHECK(str(a, "control_id", 0) == "C\xC3\xA9");
  CHECK(str(a, "obx_subid", 0) == "\xE6\x97\xA5");
  CHECK(str(a, "value_text", 0) == "FR\xC3\x89Q \xF0\x9F\x98\x80^x");
  const string bad = msh("ORU^R01", "2.6", "20240102030405-0500", "C\xC3") + kPv1 +
                     "OBR|1||X|196616^MDC_EVT_ALARM^MDC|||20240102030405-0500\rOBX|1|ST|196616^MDC_EVT_ALARM^MDC||x\r";
  CHECK(rb.add(bad).err == SessionErr::utf8);
  CHECK(a.rows() == 1);
}

// Replaces the one occurrence of from in j with to.
static void patch_json(string& j, const string& from, const string& to) {
  const auto at = j.find(from);
  REQUIRE(at != string::npos);
  REQUIRE(j.find(from, at + 1) == string::npos);
  j.replace(at, from.size(), to);
}

// frugal: verifies ISS-306
// A recipe can cut a valid OBX-3 into an invalid channel name (a byte regex over multi-byte text): the channel is null, the message
// and every other cell are kept (it threw before). Twice: Session's first call into an empty batch (append view), then runs.
// bad_utf8 (ISS-321, Session only): one per null channel cell.
// frugal: verifies ISS-321
TEST_CASE("bed rows: an OBX-3 recipe name that is invalid UTF-8 is a null channel, the message is kept", "[bed_rows][iss306]") {
  string j = emory_json();
  patch_json(j, R"("take":{"name":"$2","code":"NO_SCHEME:$1"})",
             R"j("take":{"name":"$2 | regex_rewrite('^(.).*$', '$1')","code":"NO_SCHEME:$1"})j");
  const auto prof = load(j);
  Resolver res(prof);
  CHECK(res.resolve("obx_3", "147842^\xC3\xA9HR").get("name") == "\xC3");   // the cut: invalid UTF-8 from valid input
  Session rb(prof);
  const string m = msh("ORU^R01", "2.6") + kPid + kPv1 + vitals_obr() + "OBX|1|NM|147842^\xC3\xA9HR||72|bpm\r" +
                   "OBX|2|NM|150456^MDC_PRESS_BLD_NONINV_SYS^MDC||120.5|mmHg\r";
  for (int call = 0; call < 2; ++call) {
    INFO("call " << call);
    Session::Outcome o{};
    REQUIRE_NOTHROW(o = rb.add(m));
    CHECK(o.err == SessionErr::ok);
    CHECK(o.rows == 2);
  }
  const RecordBatch& v = *bed_of(rb.outputs(), "vitals");
  REQUIRE(v.rows() == 4);
  for (std::size_t r = 0; r < 4; r += 2) {
    INFO("row " << r);
    CHECK(str(v, "channel", r) == std::nullopt);
    CHECK(str(v, "obx_id", r) == "147842^\xC3\xA9HR");
    CHECK(f32(v, "value", r) == 72.0f);
    CHECK(str(v, "channel_type", r) == "other");
    CHECK(str(v, "hospital", r) == "EUH");
    CHECK(i64(v, "msg_time_ns", r) == kT);
    CHECK(str(v, "channel", r + 1) == "MDC_PRESS_BLD_NONINV_SYS");
    CHECK(f32(v, "value", r + 1) == 120.5f);
  }
  CHECK(rb.report().bad_utf8 == 2u);
}

// frugal: verifies ISS-322
// frugal: verifies ISS-306
// A PV1-3 / PID-5 recipe cut to invalid UTF-8: those cells are null on the ADT event, its prior bed, visit_to_bed and the bed
// rows of an ORU (the header text); the message and every other cell are kept (Row::str threw before).
// bad_utf8 (ISS-321, Session only): one per null cell: ADT bed_id + prior_bed_id, 2 x visit_to_bed bed_id + given_name, vitals bed_id.
// frugal: verifies ISS-321
TEST_CASE("bed rows: PV1-3 and PID-5 recipe text that is invalid UTF-8 is null, the message is kept", "[bed_rows][iss322]") {
  string j = emory_json();
  const string cut = " | regex_rewrite('^(.).*$', '$1')";
  patch_json(j, R"("id":"unit_only","take":{"hospital":"","unit":"$1","bed":"$2"})",
             R"("id":"unit_only","take":{"hospital":"","unit":"$1","bed":"$2)" + cut + R"("})");
  patch_json(j, R"("take":{"last_name":"$1","first_name":"$2","middle_initial":"$3"})",
             R"("take":{"last_name":"$1","first_name":"$2)" + cut + R"(","middle_initial":"$3"})");
  Session rb(load(j));
  const string bed = "3S^\xC3\xA9" "434^^XYZ";
  const string pid = "PID|1||MRN7^^^^MR||DOE^\xC3\x89JANE^Q^^^^L||19800101|F||||||||||V77\r";
  const string pv1 = "PV1|1|I|" + bed + "|||" + bed + "||||||||||||VPV1\r";
  Session::Outcome o{};
  REQUIRE_NOTHROW(o = rb.add(msh("ADT^A02", "2.6", "20240102030405-0500", "A2") + "EVN||20240102030000-0500\r" + pid + pv1));
  CHECK(o.err == SessionErr::ok);
  rb.reset_adt_state();   // ISS-476: the same patient and bed again would be unchanged (no row)
  REQUIRE_NOTHROW(o = rb.add(msh("ORU^R01", "2.6") + pid + pv1 + vitals_obr() + "OBX|1|NM|147842^HR||72|bpm\r"));
  CHECK(o.err == SessionErr::ok);
  const RecordBatch& e = rb.outputs().adt_events;
  REQUIRE(e.rows() == 1);
  CHECK(str(e, "event_code", 0) == "A02");
  CHECK(str(e, "control_id", 0) == "A2");
  CHECK(str(e, "bed_id", 0) == std::nullopt);
  CHECK(str(e, "hospital", 0) == "EJCH");
  CHECK(str(e, "bed_unit", 0) == "3S");
  CHECK(str(e, "bed_raw", 0) == bed);
  CHECK(str(e, "prior_bed_id", 0) == std::nullopt);
  CHECK(str(e, "prior_hospital", 0) == "EJCH");
  CHECK(str(e, "prior_bed_unit", 0) == "3S");
  CHECK(str(e, "prior_bed_raw", 0) == bed);
  CHECK(str(e, "patient_id", 0) == "MRN7");
  CHECK(str(e, "visit_id", 0) == "V77");
  const RecordBatch& p = rb.outputs().visit_to_bed;
  REQUIRE(p.rows() == 2);
  for (std::size_t r = 0; r < 2; ++r) {
    INFO("row " << r);
    CHECK(str(p, "bed_id", r) == std::nullopt);
    CHECK(str(p, "hospital", r) == "EJCH");
    CHECK(str(p, "bed_unit", r) == "3S");
    CHECK(str(p, "given_name", r) == std::nullopt);
    CHECK(str(p, "family_name", r) == "DOE");
    CHECK(str(p, "middle_initial", r) == "Q");
    CHECK(str(p, "patient_id", r) == "MRN7");
    CHECK(str(p, "patient_name", r) == "DOE^\xC3\x89JANE^Q^^^^L");
  }
  const RecordBatch& v = *bed_of(rb.outputs(), "vitals");
  REQUIRE(v.rows() == 1);
  CHECK(str(v, "bed_id", 0) == std::nullopt);
  CHECK(str(v, "hospital", 0) == "EJCH");
  CHECK(str(v, "bed_unit", 0) == "3S");
  CHECK(str(v, "channel", 0) == "HR");
  CHECK(f32(v, "value", 0) == 72.0f);
  CHECK(rb.report().bad_utf8 == 7u);
}

// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: waveform, one row per sample OBX with the period of its OBR", "[bed_rows]") {
  Session rb(emory());
  const string m = msh("ORU^R01", "2.3") + kPid + kPv1 +
                   "OBR|1||X|69121^MDC_OBS_WAVE_CTS^MDC|||20240102030405-0500|20240102030406-0500\r"
                   "OBX|1|NA|131330^MDC_ECG_ELEC_POTL_II^MDC|1|1^-2.5^x^^16777217^0.123456789|mV|lo-hi\r"
                   "OBX|2|NA|131331^MDC_ECG_ELEC_POTL_III^MDC|2|7~8|mV\r"
                   "OBX|3|NM|0^MDC_ATTR_TIME_PD_SAMP^MDC||4|ms\r"  // ISS-143: the period follows the samples it applies to
                   "OBX|4|NM|1^OTHER^MDC||9|\r";  // neither a sample nor the period OBX: no row (counted skipped_obx)
  REQUIRE(rb.add(m).err == SessionErr::ok);
  const RecordBatch& w = *bed_of(rb.outputs(), "waveform");
  REQUIRE(w.rows() == 2);
  CHECK(str(w, "channel", 0) == "MDC_ECG_ELEC_POTL_II");
  CHECK(str(w, "channel_type", 0) == "WV_ECG");
  CHECK(str(w, "obx_subid", 0) == "1");
  CHECK(str(w, "obx_instance_id", 0) == std::nullopt);
  CHECK(i32(w, "obx_seg", 1) == 5);
  CHECK(str(w, "value_type", 0) == "NA");
  CHECK(str(w, "unit", 0) == "mV");
  CHECK(str(w, "ref_range", 0) == "lo-hi");
  CHECK(f32(w, "sample_period_ms", 0) == 4.0f);
  CHECK(f32(w, "sample_period_ms", 1) == 4.0f);
  const auto s = floats(w, "samples", 0);
  REQUIRE(s.size() == 6);
  CHECK(s[0] == 1.0f);
  CHECK(s[1] == -2.5f);
  CHECK(std::isnan(s[2]));  // non-numeric
  CHECK(std::isnan(s[3]));  // empty token
  CHECK(s[4] == 16777216.0f);  // rounded to the nearest float
  CHECK(s[5] == 0.123456789f);
  // samples_text: OBX-5 whole when a token is bad or inexact (ISS-144)
  CHECK(str(w, "samples_text", 0) == "1^-2.5^x^^16777217^0.123456789");
  CHECK(str(w, "samples_text", 1) == std::nullopt);
  CHECK(err(rb, SessionErr::skipped_obx) == 1);
  CHECK(err(rb, SessionErr::no_period) == 0);
  CHECK(floats(w, "samples", 1) == std::vector<float>{7.0f, 8.0f});  // the repetition separator also splits tokens
  CHECK(rb.report().numbers.bad == 1);
  CHECK(rb.report().numbers.rounded == 1);
  CHECK(rb.report().numbers.too_wide == 1);
  CHECK(rb.report().numbers.empty == 1);
  CHECK(err(rb, SessionErr::shape) == 0);  // OBX-5 is split on both separators (decode_floats), not cut at the repetition
}

// frugal: verifies ISS-223
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: the first too_wide value records message ordinal and field byte offset", "[bed_rows]") {
  Session rb(emory());
  CHECK_FALSE(rb.report().first_too_wide.seen());
  const string head = msh("ORU^R01", "2.6") + kPid + kPv1 + vitals_obr();
  REQUIRE(rb.add(head + "OBX|1|NM|1^SP^MDC||70|bpm\r").err == SessionErr::ok);
  CHECK_FALSE(rb.report().first_too_wide.seen());
  const string wide = head + "OBX|1|NM|1^SP^MDC||70|bpm\rOBX|2|NM|2^SP^MDC||12345678901|bpm\r";
  REQUIRE(rb.add(wide).err == SessionErr::ok);
  REQUIRE(rb.add(wide).err == SessionErr::ok);  // a later too_wide does not move the first
  CHECK(rb.report().numbers.too_wide == 2);
  CHECK(rb.report().first_too_wide.index == 1);
  CHECK(rb.report().first_too_wide.pos == wide.find("12345678901"));
  rb.reset_report();
  CHECK_FALSE(rb.report().first_too_wide.seen());
  CHECK(rb.report().numbers.too_wide == 0);
  REQUIRE(rb.add(wide).err == SessionErr::ok);
  CHECK(rb.report().first_too_wide.index == 0);  // ordinal restarts with the report
}

// frugal: verifies ISS-226
TEST_CASE("schema: generated column indexes and field tables agree with the record columns", "[bed_rows][schema]") {
  for (std::size_t k = 0; k < schema::kRecordCount; ++k) {
    const auto& kd = schema::kinds[k];
    for (std::size_t c = 0; c < kd.column_count; ++c) {
      const std::size_t f = schema::field_of[k][c];
      REQUIRE(f < schema::kFieldCount);
      CHECK(string(schema::field_names[f]) == kd.columns[c].name);
      CHECK(schema::field_pos[k][f] == c);
    }
    for (std::size_t c = kd.column_count; c < schema::kFieldCount; ++c) CHECK(schema::field_of[k][c] == schema::kNoCol);
  }
  static_assert(schema::col::numeric_sample::value == schema::field_pos[HL7C_RECORD_NUMERIC_SAMPLE][schema::f_value]);
  static_assert(schema::col::message_error::code == schema::field_pos[HL7C_RECORD_MESSAGE_ERROR][schema::f_code]);
  static_assert(schema::field_pos[HL7C_RECORD_ALARM][schema::f_samples] == schema::kNoCol);
}

// frugal: verifies ISS-222
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: a kind stored to with 0 rows keeps its key (touched), an untouched kind has none", "[bed_rows]") {
  Session rb(emory());
  REQUIRE(rb.add(msh("ORU^R01", "2.6") + kPid + kPv1 + vitals_obr()).err == SessionErr::ok);  // an OBR without OBX: 0 rows
  CHECK(rows_of(rb, "vitals") == 0);
  CHECK(rows_touched(rb, "vitals"));
  CHECK_FALSE(rows_touched(rb, "alarm"));
  std::map<string, std::int64_t> c;
  for_each_counter(rb.report(), rb.site(), [&c](const char* g, std::string_view k, std::int64_t v) {
    c[string(g) + "." + string(k)] = v;
  });
  CHECK(c.count("rows.vitals") == 1);
  CHECK(c.at("rows.vitals") == 0);
  CHECK(c.count("rows.alarm") == 0);
  CHECK(c.at("numbers.first_too_wide_index") == -1);
}

namespace {
// The per-token waveform rules (the pre-ISS-152 loop): split on rep and comp, an empty or bad token is a NaN placeholder.
struct SampleRef {
  std::vector<float> s;
  bool inexact = false;
  std::size_t empty = 0, bad = 0, rounded = 0, too_wide = 0;
};
// R25 `""` -> null (ISS-211/233): a token that is exactly `""` is a NaN placeholder counted empty, not bad, and does not make the
// row inexact.
SampleRef sample_ref(const string& f5) {
  SampleRef r;
  if (f5.empty() || f5 == "\"\"") {
    ++r.empty;
    return r;
  }
  for (std::size_t p = 0;;) {
    std::size_t e = p;
    while (e < f5.size() && f5[e] != '~' && f5[e] != '^') ++e;
    float v = std::numeric_limits<float>::quiet_NaN();
    if (e == p || (e - p == 2 && f5.compare(p, 2, "\"\"") == 0)) {
      ++r.empty;
    } else {
      float x;
      const unsigned st = detail::float_token(f5.data() + p, e - p, x);
      if (st != detail::fs_bad) v = x;
      r.bad += st == detail::fs_bad;
      r.rounded += st == detail::fs_rounded;
      r.too_wide += st == detail::fs_too_wide;
      r.inexact = r.inexact || st != detail::fs_ok;
    }
    r.s.push_back(v);
    if (e >= f5.size()) break;
    p = e + 1;
  }
  return r;
}
std::vector<std::uint32_t> bits(const std::vector<float>& v) {
  std::vector<std::uint32_t> b(v.size());
  if (!v.empty()) std::memcpy(b.data(), v.data(), 4 * v.size());
  return b;
}
// One waveform OBX whose OBX-5 ends the message, added from an exact-size heap copy (asan sees any read past the field).
void check_samples(const string& f5) {
  INFO("OBX-5 (" << f5.size() << " bytes): " << f5.substr(0, 80));
  const string m = msh("ORU^R01", "2.3") + kPid + kPv1 + "OBR|1||X|69121^MDC_OBS_WAVE_CTS^MDC|||20240102030405-0500\r" +
                   "OBX|1|NM|0^MDC_ATTR_TIME_PD_SAMP^MDC||4|ms\rOBX|2|NA|131330^MDC_ECG_ELEC_POTL_II^MDC|1|" + f5;
  const std::unique_ptr<char[]> buf(new char[m.size()]);
  std::memcpy(buf.get(), m.data(), m.size());
  Session rb(emory());
  REQUIRE(rb.add(std::string_view(buf.get(), m.size())).err == SessionErr::ok);
  const RecordBatch& w = *bed_of(rb.outputs(), "waveform");
  REQUIRE(w.rows() == 1);
  const SampleRef r = sample_ref(f5);
  CHECK(bits(floats(w, "samples", 0)) == bits(r.s));
  CHECK(str(w, "samples_text", 0) == (r.inexact ? std::optional<string>(f5) : std::nullopt));
  CHECK(rb.report().numbers.empty == r.empty);
  CHECK(rb.report().numbers.bad == r.bad);
  CHECK(rb.report().numbers.rounded == r.rounded);
  CHECK(rb.report().numbers.too_wide == r.too_wide);
}
}  // namespace

// frugal: verifies ISS-152
// R25: a `""` token is a NaN placeholder counted empty, not bad, and gives no samples_text (sample_ref).
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: waveform samples through decode_floats match the per-token rules", "[bed_rows][iss152]") {
  for (const char* f5 : {"", "\"\"", "1", "-2.5", "x", "1^^2", "^1", "1^", "^", "~", "~~^", "1^\"\"^2", "16777217", "0.123456789",
                         "1~2^3~4", "1~x", "1e3", "+1.5", ".5", "-0", "7~8", "1^-2.5^x^^16777217^0.123456789",
                         "123456789012345", "1234567890123456", "12345678901234567", "1.25^2.5^3.75^4^5^6^7^8",
                         "1.25^2.5^3.75^4^5^6^7^8^", "1.25^2.5^3.75^4^5^6^7^x", "1.25~2.5^3.75~4^5~6^7~8^9~10"})
    check_samples(f5);
  // long rows: all exact, one rounded / too wide / bad / empty token near the end, mixed separators, every tail length
  string big;
  for (int i = 0; i < 100000; ++i) big += (i ? (i % 7 ? "^" : "~") : "") + std::to_string(i % 2000 - 1000) + (i % 3 ? ".5" : "");
  check_samples(big);
  check_samples(big + "^16777217");
  check_samples(big + "^0.123456789");
  check_samples(big + "^abc");
  check_samples(big + "^^1");
  check_samples(big.substr(0, big.find('^', 1000)));
  for (std::size_t n = 1; n <= 40; ++n) {
    const string s = big.substr(0, n);
    if (s.back() != '^' && s.back() != '~') check_samples(s);
  }
}

// frugal: verifies ISS-152
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: a non-ASCII separator is a parse reject, not a throw", "[bed_rows][iss152]") {
  Session rb(emory());
  const string m = "MSH|\xC3\xA9~\\&|APP|FAC|R|R|20240102030405-0500||ORU^R01|C1|P|2.6\r" + kPid + kPv1 +
                   "OBR|1||X|69121\xC3\xA9MDC_OBS_WAVE_CTS\xC3\xA9MDC|||20240102030405-0500\r"
                   "OBX|1|NA|131330\xC3\xA9MDC_ECG_ELEC_POTL_II\xC3\xA9MDC|1|1\xC3\xA9" "2\r";
  Session::Outcome o{};
  REQUIRE_NOTHROW(o = rb.add(m));
  CHECK(o.err == SessionErr::parse);
}

// frugal: verifies REQ-068
// frugal: verifies ISS-143
// frugal: verifies ISS-234
TEST_CASE("bed rows: a period OBX applies to the samples since the previous period, later samples are null", "[bed_rows][iss143]") {
  Session rb(emory());
  const string m = msh("ORU^R01", "2.3") + kPid + kPv1 +
                   "OBR|1||X|69121^MDC_OBS_WAVE_CTS^MDC|||20240102030405-0500|\r"
                   "OBX|1|NA|1^W1^MDC|1|1\r"
                   "OBX|2|NM|0^MDC_ATTR_TIME_PD_SAMP^MDC||4|ms\r"
                   "OBX|3|NA|2^W2^MDC|1|2\r"
                   "OBX|4|NA|3^W3^MDC|1|3\r"
                   "OBX|5|NM|0^MDC_ATTR_TIME_PD_SAMP^MDC||2|\r"
                   "OBX|6|NA|4^W4^MDC|1|4\r"  // after the last period
                   "OBX|7|NA|5^W5^MDC|1|5\r";
  REQUIRE(rb.add(m).err == SessionErr::ok);
  const RecordBatch& w = *bed_of(rb.outputs(), "waveform");
  REQUIRE(w.rows() == 5);
  CHECK(f32(w, "sample_period_ms", 0) == 4.0f);
  CHECK(f32(w, "sample_period_ms", 1) == 2.0f);
  CHECK(f32(w, "sample_period_ms", 2) == 2.0f);
  CHECK(f32(w, "sample_period_ms", 3) == std::nullopt);
  CHECK(f32(w, "sample_period_ms", 4) == std::nullopt);
  CHECK(err(rb, SessionErr::no_period) == 2);
  CHECK(err(rb, SessionErr::period_unit) == 0);
  // empty OBR-8 reads as OBR-7
  CHECK(i64(w, "obr_end_ns", 0).has_value());
  CHECK(i64(w, "obr_end_ns", 0) == i64(w, "obr_start_ns", 0));
}

// frugal: verifies ISS-353
TEST_CASE("bed rows: an SI period OBX decodes through its integer engine, numbers.bad unchanged", "[bed_rows][iss353]") {
  Session rb(emory());
  const string m = msh("ORU^R01", "2.3") + kPid + kPv1 +
                   "OBR|1||X|69121^MDC_OBS_WAVE_CTS^MDC|||20240102030405-0500|\r"
                   "OBX|1|NA|1^W1^MDC|1|1\r"
                   "OBX|2|SI|0^MDC_ATTR_TIME_PD_SAMP^MDC||2|ms\r";
  REQUIRE(rb.add(m).err == SessionErr::ok);
  const RecordBatch& w = *bed_of(rb.outputs(), "waveform");
  REQUIRE(w.rows() == 1);
  CHECK(f32(w, "sample_period_ms", 0) == 2.0f);
  CHECK(rb.report().numbers.bad == 0);
  CHECK(err(rb, SessionErr::no_period) == 0);
}

// frugal: verifies ISS-354
TEST_CASE("bed rows: a repeated OBX-2 (NA~X) is not a sample: selection reads the whole field as the router does", "[bed_rows][iss354]") {
  Session rb(emory());
  const string m = msh("ORU^R01", "2.3") + kPid + kPv1 +
                   "OBR|1||X|69121^MDC_OBS_WAVE_CTS^MDC|||20240102030405-0500|\r"
                   "OBX|1|NA|1^W1^MDC|1|1\r"
                   "OBX|2|NA~X|2^W2^MDC|1|2\r"
                   "OBX|3|NM|0^MDC_ATTR_TIME_PD_SAMP^MDC||4|ms\r";
  REQUIRE(rb.add(m).err == SessionErr::ok);
  const RecordBatch& w = *bed_of(rb.outputs(), "waveform");
  REQUIRE(w.rows() == 1);   // the NA~X OBX has no sample plan, so it is no row
  CHECK(err(rb, SessionErr::skipped_obx) == 1);
  CHECK(f32(w, "sample_period_ms", 0) == 4.0f);
}

// frugal: verifies ISS-143
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: the period is converted to ms by its OBX-6 unit, an unknown unit is null and counted", "[bed_rows][iss143]") {
  Session rb(emory());
  const string m = msh("ORU^R01", "2.3") + kPid + kPv1 +
                   "OBR|1||X|69121^MDC_OBS_WAVE_CTS^MDC|||20240102030405-0500|20240102030406-0500\r"
                   "OBX|1|NA|1^W1^MDC|1|1\r"
                   "OBX|2|NM|0^MDC_ATTR_TIME_PD_SAMP^MDC||0.5|s\r"
                   "OBX|3|NA|2^W2^MDC|1|2\r"
                   "OBX|4|NM|0^MDC_ATTR_TIME_PD_SAMP^MDC||250|Hz\r"
                   "OBX|5|NA|3^W3^MDC|1|3\r"
                   "OBX|6|NM|0^MDC_ATTR_TIME_PD_SAMP^MDC||500|us\r"
                   "OBX|7|NA|4^W4^MDC|1|4\r"
                   "OBX|8|NM|0^MDC_ATTR_TIME_PD_SAMP^MDC||4|furlong\r";
  REQUIRE(rb.add(m).err == SessionErr::ok);
  const RecordBatch& w = *bed_of(rb.outputs(), "waveform");
  REQUIRE(w.rows() == 4);
  CHECK(f32(w, "sample_period_ms", 0) == 500.0f);
  CHECK(f32(w, "sample_period_ms", 1) == 4.0f);
  CHECK(f32(w, "sample_period_ms", 2) == 0.5f);
  CHECK(f32(w, "sample_period_ms", 3) == std::nullopt);
  CHECK(err(rb, SessionErr::period_unit) == 1);
  CHECK(err(rb, SessionErr::no_period) == 0);
  CHECK(i64(w, "obr_end_ns", 0) != i64(w, "obr_start_ns", 0));
}

// ISS-410 (L4): the period unit table: UCUM defaults keep every old spelling; a profile adds units; the kind's unit is the empty OBX-6's.
// frugal: verifies ISS-410
TEST_CASE("period units: the default table, a profile unit, the kind's unit for an empty OBX-6", "[bed_rows][iss410]") {
  const auto periods = [&](const std::shared_ptr<const Site>& site, const std::vector<string>& obx6, std::size_t& bad) {
    Session rb(site);
    string m = msh("ORU^R01", "2.3") + kPid + kPv1 +
               "OBR|1||X|69121^MDC_OBS_WAVE_CTS^MDC|||20240102030405-0500|20240102030406-0500\r";
    int n = 0;
    for (const string& u : obx6) {
      m += "OBX|" + std::to_string(++n) + "|NA|1^W1^MDC|1|1\r";
      m += "OBX|" + std::to_string(++n) + "|NM|0^MDC_ATTR_TIME_PD_SAMP^MDC||500|" + u + "\r";
    }
    REQUIRE(rb.add(m).err == SessionErr::ok);
    bad = static_cast<std::size_t>(err(rb, SessionErr::period_unit));
    const RecordBatch& w = *bed_of(rb.outputs(), "waveform");
    std::vector<float> out;
    for (std::size_t r = 0; r < static_cast<std::size_t>(w.rows()); ++r) out.push_back(f32(w, "sample_period_ms", r).value_or(-1.0f));
    return out;
  };
  std::size_t bad = 0;
  const auto site = emory();
  // every default spelling, as before: ms, msec, s, sec, us, micro-s, Hz, /s, empty (ms); a unit not in the table, ns, is an error
  const auto d = periods(site, {"ms", "msec", "s", "sec", "us", "\xC2\xB5s", "hz", "/s", "", "ns"}, bad);
  REQUIRE(d.size() == 10);
  const float want[] = {500.0f, 500.0f, 500000.0f, 500000.0f, 0.5f, 0.5f, 2.0f, 2.0f, 500.0f, -1.0f};
  for (std::size_t i = 0; i < 10; ++i) CHECK(d[i] == want[i]);
  CHECK(bad == 1);
  CHECK(site->period_units.size() == default_period_units().size());
  // a profile unit: a period (min) and a frequency (khz); the defaults stay
  const string j = emory_json();
  const std::size_t at = j.find("\"options\":{");
  REQUIRE(at != string::npos);
  const auto custom = load(string(j).insert(at + 11, "\"period_units\":{\"MIN\":60000,\"khz\":{\"frequency\":1000000},\"ns\":0.000001},"));
  const auto c = periods(custom, {"min", "kHz", "ns", "ms"}, bad);
  REQUIRE(c.size() == 4);
  CHECK(c[0] == 30000000.0f);
  CHECK(c[1] == 2000.0f);
  CHECK(c[2] == 0.0005f);
  CHECK(c[3] == 500.0f);
  CHECK(bad == 0);
  // the kind's unit applies to an empty OBX-6; it must name a table unit
  string k = j;
  const std::size_t u = k.find("\"unit\":\"ms\"");
  REQUIRE(u != string::npos);
  k.replace(u, 11, "\"unit\":\"s\"");
  CHECK(periods(load(k), {"", "ms"}, bad) == std::vector<float>{500000.0f, 500.0f});
  k.replace(u, 10, "\"unit\":\"zz\"");
  const LoadResult nz = load_site(k);
  CHECK(nz.error.code == SiteErr::bad_value);
  // a bad factor is rejected at load
  for (const char* bad_unit : {"\"x\":0", "\"x\":-1", "\"x\":\"s\"", "\"x\":{\"frequency\":0}", "\"x\":{\"other\":1}", "\"\":1"}) {
    INFO(bad_unit);
    CHECK_FALSE(load_site(string(j).insert(at + 11, string("\"period_units\":{") + bad_unit + "},")).ok());
  }
}

// frugal: verifies ISS-420
TEST_CASE("bed rows: the period unit is lower-cased ASCII-only, whatever the C locale", "[bed_rows][iss420]") {
  // a Latin-1 locale lower-cases byte 0xC2, which would break the UTF-8 micro sign; none installed: the C locale still runs
  const char* prev = std::setlocale(LC_CTYPE, nullptr);
  const std::string saved = prev ? prev : "C";
  for (const char* name : {"de_DE.ISO-8859-1", "de_DE.iso88591", "en_US.ISO-8859-1", "fr_FR.ISO-8859-1"}) {
    if (std::setlocale(LC_CTYPE, name)) break;
  }
  Session rb(emory());
  const string m = msh("ORU^R01", "2.3") + kPid + kPv1 +
                   "OBR|1||X|69121^MDC_OBS_WAVE_CTS^MDC|||20240102030405-0500|20240102030406-0500\r"
                   "OBX|1|NA|1^W1^MDC|1|1\r"
                   "OBX|2|NM|0^MDC_ATTR_TIME_PD_SAMP^MDC||500|\xC2\xB5S\r"
                   "OBX|3|NA|2^W2^MDC|1|2\r"
                   "OBX|4|NM|0^MDC_ATTR_TIME_PD_SAMP^MDC||250|HZ\r";
  const bool ok = rb.add(m).err == SessionErr::ok;
  std::setlocale(LC_CTYPE, saved.c_str());
  REQUIRE(ok);
  const RecordBatch& w = *bed_of(rb.outputs(), "waveform");
  REQUIRE(w.rows() == 2);
  CHECK(f32(w, "sample_period_ms", 0) == 0.5f);
  CHECK(f32(w, "sample_period_ms", 1) == 4.0f);
  CHECK(err(rb, SessionErr::period_unit) == 0);
}

// frugal: verifies ISS-144
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: numeric values are float32, inexact or non-numeric text in value_text, empty OBX-5 null", "[bed_rows]") {
  Session rb(emory());
  const string m = msh("ORU^R01", "2.6") + kPid + kPv1 + vitals_obr() +
                   "OBX|1|NM|1^A^MDC||\r"              // empty: null, no value_text (Q17 override)
                   "OBX|2|NM|1^B^MDC||123456789\r"     // rounded
                   "OBX|3|NM|1^C^MDC||0.123456789\r"   // too wide
                   "OBX|4|NM|1^D^MDC||abc\r"           // not a number
                   "OBX|5|NM|1^E^MDC||98.6\r"          // exact
                   "OBX|6|NM|1^F^MDC||5^6\r"           // first number; the field has more: text kept
                   "OBX|7|NM||||\r";                   // empty OBX-3: row kept, null channel
  REQUIRE(rb.add(m).err == SessionErr::ok);
  const RecordBatch& v = *bed_of(rb.outputs(), "vitals");
  REQUIRE(v.rows() == 7);
  CHECK(f32(v, "value", 0) == std::nullopt);
  CHECK(str(v, "value_text", 0) == std::nullopt);
  CHECK(f32(v, "value", 1) == 123456792.0f);
  CHECK(str(v, "value_text", 1) == "123456789");
  CHECK(f32(v, "value", 2) == 0.123456789f);
  CHECK(str(v, "value_text", 2) == "0.123456789");
  CHECK(f32(v, "value", 3) == std::nullopt);
  CHECK(str(v, "value_text", 3) == "abc");
  CHECK(f32(v, "value", 4) == 98.6f);
  CHECK(str(v, "value_text", 4) == std::nullopt);
  CHECK(f32(v, "value", 5) == 5.0f);
  CHECK(str(v, "value_text", 5) == "5^6");
  CHECK(str(v, "channel", 6) == std::nullopt);
  CHECK(str(v, "channel_type", 6) == "other");
  CHECK(err(rb, SessionErr::empty_channel) == 1);
  const auto& n = rb.report().numbers;
  CHECK(n.empty == 2);
  CHECK(n.rounded == 1);
  CHECK(n.too_wide == 1);
  CHECK(n.bad == 1);
}

// R25 (ISS-298): OBX-5 of a vitals row is routed by OBX-2: a number only for NM/SI; value null for TM, NA, CWE, and value_text
// holds OBX-5 whole (TM, NA).
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: OBX-5 is typed by OBX-2 in a vitals row", "[bed_rows][r25]") {
  Session rb(emory());
  const string m = msh("ORU^R01", "2.6") + kPid + kPv1 + vitals_obr() +
                   "OBX|1|ST|1^A^MDC||abc\r"
                   "OBX|2|NM|1^B^MDC||7\r"
                   "OBX|3|TM|1^C^MDC||120000\r"
                   "OBX|4|NA|1^D^MDC||5\r"
                   "OBX|5|CWE|1^E^MDC||1^2\r";
  REQUIRE(rb.add(m).err == SessionErr::ok);
  const RecordBatch& v = *bed_of(rb.outputs(), "vitals");
  REQUIRE(v.rows() == 5);
  CHECK(f32(v, "value", 0) == std::nullopt);
  CHECK(str(v, "value_text", 0) == "abc");
  CHECK(f32(v, "value", 1) == 7.0f);
  CHECK(str(v, "value_text", 1) == std::nullopt);
  CHECK(f32(v, "value", 2) == std::nullopt);
  CHECK(str(v, "value_text", 2) == "120000");
  CHECK(f32(v, "value", 3) == std::nullopt);
  CHECK(str(v, "value_text", 3) == "5");
  CHECK(f32(v, "value", 4) == std::nullopt);
  CHECK(str(v, "value_text", 4) == "1^2");
}

// ISS-570: an OBX-2 of ED (encapsulated data) or RP (reference pointer) is not decoded: the row is stored as for any untyped value
// (value null, OBX-5 whole in value_text), counted errors.ed_value / errors.rp_value per OBX and in the outcome's warn counts.
// frugal: verifies ISS-570
TEST_CASE("bed rows: an ED or RP OBX value is stored as text and counted ed_value / rp_value", "[bed_rows][iss570]") {
  Session rb(emory());
  const string ok = msh("ORU^R01", "2.6") + kPid + kPv1 + vitals_obr() + "OBX|1|NM|1^A^MDC||7\rOBX|2|ST|1^B^MDC||abc\r";
  const SessionOutcome& o0 = rb.add(ok);
  REQUIRE(o0.err == SessionErr::ok);
  for (const auto w : o0.warn) CHECK(w == 0);   // no ED / RP: no warning
  const string m = msh("ORU^R01", "2.6", "20240102030405-0500", "C2") + kPid + kPv1 + vitals_obr() +
                   "OBX|1|ED|1^A^MDC||^AP^octet-stream^Base64^QUJD\r"
                   "OBX|2|RP|1^B^MDC||http://img/1^IMG^image^jpeg\r"
                   "OBX|3|ED|1^C^MDC||^TEXT^^Base64^REVG\r"
                   "OBX|4|NM|1^D^MDC||8\r";
  const SessionOutcome& o = rb.add(m);
  REQUIRE(o.err == SessionErr::ok);
  CHECK(o.warn[static_cast<std::size_t>(WarnKind::ed_value)] == 2);
  CHECK(o.warn[static_cast<std::size_t>(WarnKind::rp_value)] == 1);
  CHECK(o.warn[static_cast<std::size_t>(WarnKind::errors)] == 0);
  CHECK(err(rb, SessionErr::ed_value) == 2);
  CHECK(err(rb, SessionErr::rp_value) == 1);
  CHECK(string(session_err_name(SessionErr::ed_value)) == "ed_value");
  CHECK(string(kWarnNames[static_cast<std::size_t>(WarnKind::rp_value)]) == "rp_value");
  const RecordBatch& v = *bed_of(rb.outputs(), "vitals");
  REQUIRE(v.rows() == 6);
  CHECK(f32(v, "value", 2) == std::nullopt);
  CHECK(str(v, "value_text", 2) == "^AP^octet-stream^Base64^QUJD");
  CHECK(str(v, "value_text", 3) == "http://img/1^IMG^image^jpeg");
  CHECK(str(v, "value_text", 4) == "^TEXT^^Base64^REVG");
  CHECK(f32(v, "value", 5) == 8.0f);
  bool seen = false;   // the report enumeration names them errors.ed_value / errors.rp_value
  for_each_counter(rb.report(), rb.site(), [&](const char* g, std::string_view k, std::int64_t n) {
    if (string(g) == "errors" && k == "ed_value") seen = n == 2;
  });
  CHECK(seen);
  rb.reset_report();
  CHECK(err(rb, SessionErr::ed_value) == 0);
}

// G2: a service type outside the three IHE codes is handled by a profile layer, with no code change.
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: an ORU service type added by a site layer", "[bed_rows]") {
  const string m = msh("ORU^R01", "2.6") + kPid + kPv1 + "OBR|1||X|99999^neuro monitoring^LOCAL|||20240102030405-0500\r" +
                   "OBX|1|NM|1^ICP^LOCAL||12|mmHg\r";
  Session plain(emory());
  CHECK(plain.add(m).kind == "unknown");
  CHECK(err(plain, SessionErr::unknown_kind) == 1);
  CHECK(plain.outputs().visit_to_bed.rows() == 0);
  Session rb(emory_plus_neuro());
  const auto o = rb.add(m);
  CHECK(o.kind == "neuro");
  CHECK(o.rows == 1);
  const RecordBatch& n = *bed_of(rb.outputs(), "neuro");
  CHECK(n.kind() == HL7C_RECORD_NUMERIC_SAMPLE);
  CHECK(str(n, "service_code", 0) == "99999");
  CHECK(f32(n, "value", 0) == 12.0f);
  CHECK(str(n, "channel_type", 0) == std::nullopt);  // the site kind names no channel_type table
  CHECK(rb.outputs().visit_to_bed.rows() == 1);
  // the guard: the same OBR in a non-ORU message is not dispatched
  Session g(emory_plus_neuro());
  CHECK(g.add(msh("ORM^O01", "2.6") + kPid + kPv1 + "OBR|1||X|99999^n^LOCAL\rOBX|1|NM|1^ICP^LOCAL||12\r").kind == "unknown");
}

// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: OBRs of several kinds in one message split per OBR", "[bed_rows]") {
  Session rb(emory());
  const string m = msh("ORU^R01", "2.6") + kPid + kPv1 + vitals_obr() + "OBX|1|NM|1^HR^MDC||72|bpm\r" +
                   "OBR|2||X|196616^MDC_EVT_ALARM^MDC|||20240102030405-0500\rOBX|1|ST|196616^MDC_EVT_ALARM^MDC||ALM\r" +
                   "OBR|3||X|1^other^X\rOBX|1|NM|1^Z^MDC||1\r" + vitals_obr() + "OBX|1|NM|1^SP^MDC||9|\r";
  const auto o = rb.add(m);
  CHECK(o.kind == "vitals");
  CHECK(o.rows == 3);
  const RecordBatch& v = *bed_of(rb.outputs(), "vitals");
  const RecordBatch& a = *bed_of(rb.outputs(), "alarm");
  REQUIRE(v.rows() == 2);
  REQUIRE(a.rows() == 1);
  CHECK(i32(v, "seq", 0) == 0);
  CHECK(i32(a, "seq", 0) == 1);
  CHECK(i32(v, "seq", 1) == 2);
  CHECK(str(v, "channel", 1) == "SP");
  CHECK(err(rb, SessionErr::unknown_kind) == 1);  // the third OBR
  CHECK(rb.outputs().visit_to_bed.rows() == 1);  // one PID observation per message
}

// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: ADT A01/A02/A03/A08 events and their visit_to_bed observations", "[bed_rows]") {
  Session rb(emory());
  const string evn = "EVN||20240102030000-0500\r";
  REQUIRE(rb.add(msh("ADT^A01", "2.3", "20240102030405-0500", "A1") + "EVN|A01|20240102030000-0500\r" + kPid + kPv1).err ==
          SessionErr::ok);
  REQUIRE(rb.add(msh("ADT^A02", "2.6", "20240102040405-0500", "A2") + evn + kPid +
                 "PV1|1|I|EUH-4TN-T434|||EUH-4TN-T434||||||||||||VPV1\r").err == SessionErr::ok);
  REQUIRE(rb.add(msh("ADT^A03", "2.6", "20240102050405-0500", "A3") + evn + kPid + kPv1).err == SessionErr::ok);
  REQUIRE(rb.add(msh("ADT", "2.3", "20240102060405-0500", "A8") + "EVN|A08|20240102060000\r" + kPid + kPv1).err == SessionErr::ok);
  const RecordBatch& e = rb.outputs().adt_events;
  REQUIRE(e.rows() == 4);
  CHECK(str(e, "event_code", 0) == "A01");
  CHECK_FALSE(has_col(e, "event_code_msh"));  // ISS-144 (DV-24)
  CHECK_FALSE(has_col(e, "event_code_evn"));
  CHECK(i64(e, "event_time_ns", 0) == kT - 245LL * 1000000000LL);
  CHECK(str(e, "event_code", 1) == "A02");
  CHECK(str(e, "prior_hospital", 1) == "EUH");
  CHECK(str(e, "prior_bed_id", 1) == "T434-01");
  CHECK(str(e, "prior_bed_raw", 1) == "EUH-4TN-T434");
  CHECK(str(e, "prior_bed_id", 0) == std::nullopt);
  CHECK(str(e, "prior_bed_raw", 0) == std::nullopt);
  CHECK(str(e, "event_code", 2) == "A03");
  CHECK(str(e, "event_code", 3) == "A08");  // no MSH-9 component 2: EVN-1
  for (std::size_t r = 0; r < 4; ++r) CHECK(str(e, "kind", r) == "adt");   // frugal: verifies ISS-445  one adt kind: every row
  CHECK(i64(e, "event_time_ns", 3) == kT + 3LL * 3600 * 1000000000LL - 245LL * 1000000000LL);  // local EST
  CHECK(str(e, "patient_id", 0) == "MRN7");
  CHECK(str(e, "visit_id", 0) == "VPV1");   // frugal: verifies ISS-507  the visit ID rule (default PV1-19, then PID-18)
  CHECK(str(e, "visit_id_pid18", 0) == "V77");
  CHECK(str(e, "visit_id_pv119", 0) == "VPV1");
  CHECK(str(e, "visit_id", 1) == "V77");    // no PV1-19: PID-18
  CHECK(str(e, "bed_id", 0) == "T434-01");
  CHECK(rows_of(rb, "adt") == 4);
  // frugal: verifies ISS-476  one row per change (REQ-079). frugal: verifies ISS-502  the visit ID is PV1-19, else PID-18
  // (options.visit_id_sources, owner 2026-11-23). The A01 and A08 send PV1-19 VPV1; the A02 sends none (VPV1 is in its PV1-18), so its
  // visit is the account V77: another visit in the same bed, which ends VPV1 by inference (change 4) and starts V77; the A03 names
  // VPV1, which has no placement: the patient's placement in its PV1-3 bed (V77) ends (end_by_bed, ISS-512); the A08's VPV1 starts again.
  const RecordBatch& p = rb.outputs().visit_to_bed;
  REQUIRE(p.rows() == 5);
  const int hour[] = {0, 1, 1, 2, 3};
  const int change[] = {0, 4, 0, 2, 0};
  const char* ev[] = {"A01", "A02", "A02", "A03", "A08"};
  const char* visit[] = {"VPV1", "VPV1", "V77", "V77", "VPV1"};
  const int start_hour[] = {-1, 0, -1, 1, -1};
  for (std::size_t r = 0; r < 5; ++r) {
    INFO("row " << r);
    CHECK(u8(p, "source", r) == 0);
    CHECK(u8(p, "change", r) == change[r]);
    CHECK(str(p, "event_code", r) == ev[r]);   // ISS-144 (F11)
    CHECK(str(p, "visit_id", r) == visit[r]);
    CHECK(str(p, "patient_id", r) == "MRN7");
    CHECK(str(p, "patient_id_obx", r) == std::nullopt);
    CHECK(str(p, "bed_id", r) == "T434-01");
    CHECK(str(p, "bed_raw", r) == "EUH-4TN-T434");
    CHECK(i64(p, "source_offset", r) == 0);
    CHECK(i64(p, "time_ns", r) == kT + static_cast<std::int64_t>(hour[r]) * 3600 * 1000000000LL);
    // frugal: verifies ISS-508  a closing row's start_time_ns is the time_ns of the row that opened the stay; null elsewhere
    CHECK(i64(p, "start_time_ns", r) == (start_hour[r] < 0 ? std::nullopt
                                                           : std::optional<std::int64_t>(kT + start_hour[r] * 3600 * 1000000000LL)));
    CHECK(str(p, "prior_visit_id", r) == std::nullopt);
    const bool displaced = change[r] == 4;   // the ended visit's row has no text of the message
    CHECK(str(p, "patient_id_pid", r) == (displaced ? std::nullopt : std::optional<string>("MRN7")));
    CHECK(str(p, "patient_id_raw", r) == (displaced ? std::nullopt : std::optional<string>("MRN7^^^^MR")));
    CHECK(str(p, "patient_name", r) == (displaced ? std::nullopt : std::optional<string>("DOE^JANE^Q^^^^L")));
    if (change[r] >= 2) CHECK(str(p, "prior_bed_raw", r) == "EUH-4TN-T434");
  }
  CHECK(str(p, "given_name", 0) == "JANE");
  CHECK(str(p, "family_name", 0) == "DOE");
  CHECK(str(p, "middle_initial", 0) == "Q");
  CHECK(str(p, "patient_class", 0) == "I");
  CHECK(str(p, "control_id", 1) == "A2");
  CHECK(rb.report().visit_to_bed.obs == 4);
  CHECK(rb.report().visit_to_bed.rows == 5);
  CHECK(rb.report().visit_to_bed.unchanged == 0);
  CHECK(rb.report().visit_to_bed.end_by_bed == 1);
  // options: adt off still gives the observations; visit_to_bed off gives the events only
  Session no_adt(emory(), SessionOptions{{}, true, false});
  no_adt.add(msh("ADT^A01", "2.6") + evn + kPid + kPv1);
  CHECK(no_adt.outputs().adt_events.rows() == 0);
  CHECK(no_adt.outputs().visit_to_bed.rows() == 1);
  Session no_v2b(emory(), SessionOptions{{}, false, true});
  no_v2b.add(msh("ADT^A01", "2.6") + evn + kPid + kPv1);
  CHECK(no_v2b.outputs().adt_events.rows() == 1);
  CHECK(no_v2b.outputs().visit_to_bed.rows() == 0);
}

// frugal: verifies ISS-445
TEST_CASE("bed rows: a site with two adt kinds labels each adt_event row with its own kind", "[bed_rows][iss445]") {
  Session rb(load(emory_two_adt_json()));
  const string evn = "EVN||20240102030000-0500\r";
  CHECK(rb.add(msh("ADT^A01", "2.6", "20240102030405-0500", "A1") + evn + kPid + kPv1).kind == "adt");
  CHECK(rb.add(msh("ADT^A08", "2.6", "20240102040405-0500", "A8") + evn + kPid + kPv1).kind == "adt_upd");
  CHECK(rb.add(msh("ADT^A03", "2.6", "20240102050405-0500", "A3") + evn + kPid + kPv1).kind == "adt");
  const RecordBatch& e = rb.outputs().adt_events;
  REQUIRE(e.rows() == 3);
  CHECK(str(e, "kind", 0) == "adt");
  CHECK(str(e, "kind", 1) == "adt_upd");
  CHECK(str(e, "kind", 2) == "adt");
  CHECK(col(e, "kind") == 26);   // appended in ABI 8 at 26; the ISS-475 columns follow it: no earlier column moves
}

// frugal: verifies ISS-439
TEST_CASE("bed rows: A17 swap gives a row per PID/PV1 pair; repeated segments and MRG are counted", "[bed_rows][iss439]") {
  Session rb(emory());
  const string pid2 = "PID|1||MRN8^^^^MR||ROE^JOHN^R^^^^L||19700101|M||||||||||V88\r";
  const string pv12 = "PV1|1|I|EUH-4TN-T435||||||||||||||||VPV2\r";
  const auto o = rb.add(msh("ADT^A17", "2.6", "20240102030405-0500", "S1") + "EVN|A17|20240102030000-0500\r" + kPid + kPv1 + pid2 + pv12);
  REQUIRE(o.err == SessionErr::ok);
  CHECK(o.rows == 2);
  CHECK(o.visit_to_bed == 2);
  const RecordBatch& e = rb.outputs().adt_events;
  REQUIRE(e.rows() == 2);
  CHECK(str(e, "patient_id", 0) == "MRN7");
  CHECK(str(e, "bed_id", 0) == "T434-01");
  CHECK(str(e, "patient_id", 1) == "MRN8");
  CHECK(str(e, "bed_id", 1) == "T435-01");
  CHECK(str(e, "visit_id_pv119", 1) == "VPV2");
  CHECK(str(e, "event_code", 1) == "A17");
  const RecordBatch& p = rb.outputs().visit_to_bed;
  REQUIRE(p.rows() == 2);
  CHECK(str(p, "patient_id", 0) == "MRN7");
  CHECK(str(p, "bed_raw", 0) == "EUH-4TN-T434");
  CHECK(str(p, "patient_id", 1) == "MRN8");
  CHECK(str(p, "patient_name", 1) == "ROE^JOHN^R^^^^L");
  CHECK(str(p, "bed_id", 1) == "T435-01");
  CHECK(str(p, "bed_raw", 1) == "EUH-4TN-T435");
  CHECK(i32(p, "seq", 1) == 1);
  CHECK(err(rb, SessionErr::duplicate_segment) == 0);
  CHECK(rows_of(rb, "adt") == 2);
  // frugal: verifies ISS-478  not an A17: the second PID and PV1 are a pair of their own (REQ-082), not counted
  REQUIRE(rb.add(msh("ADT^A01", "2.6") + kPid + kPv1 + pid2 + pv12).err == SessionErr::ok);
  CHECK(e.rows() == 4);
  CHECK(str(e, "patient_id", 2) == "MRN7");
  CHECK(str(e, "patient_id", 3) == "MRN8");
  CHECK(err(rb, SessionErr::duplicate_segment) == 0);
  // frugal: verifies ISS-477  A34 / A40 merges are applied (REQ-080); an MRG of another event (A39 here) is logged and counted
  REQUIRE(rb.add(msh("ADT^A40", "2.6") + kPid + "MRG|OLD9^^^^MR\r" + kPv1).err == SessionErr::ok);
  REQUIRE(rb.add(msh("ADT^A34", "2.6") + kPid + "MRG|OLD8^^^^MR\r").err == SessionErr::ok);
  CHECK(err(rb, SessionErr::mrg_ignored) == 0);
  REQUIRE(rb.add(msh("ADT^A39", "2.6") + kPid + "MRG|OLD7^^^^MR\r").err == SessionErr::ok);
  CHECK(err(rb, SessionErr::mrg_ignored) == 1);
  CHECK(string(session_err_name(SessionErr::duplicate_segment)) == "duplicate_segment");
  CHECK(string(session_err_name(SessionErr::mrg_ignored)) == "mrg_ignored");
}

// frugal: verifies ISS-453
TEST_CASE("bed rows: an A17 PV1 belongs to the pair whose PID precedes it", "[bed_rows][iss439][iss453]") {
  Session rb(emory());
  const string pid2 = "PID|1||MRN8^^^^MR||ROE^JOHN^R^^^^L||19700101|M||||||||||V88\r";
  // MSH EVN PID PID PV1: the first pair has no PV1 (null bed, missing_segment); the second pair gets the bed
  const auto o = rb.add(msh("ADT^A17", "2.6", "20240102030405-0500", "S2") + "EVN|A17|20240102030000-0500\r" + kPid + pid2 + kPv1);
  REQUIRE(o.err == SessionErr::ok);
  const RecordBatch& e = rb.outputs().adt_events;
  REQUIRE(e.rows() == 2);
  CHECK(str(e, "patient_id", 0) == "MRN7");
  CHECK_FALSE(str(e, "bed_id", 0));
  CHECK(str(e, "patient_id", 1) == "MRN8");
  CHECK(str(e, "bed_id", 1) == "T434-01");
  CHECK(err(rb, SessionErr::missing_segment) == 1);
  CHECK(err(rb, SessionErr::duplicate_segment) == 0);
}

// REQ-081 / REQ-082 (ISS-474, ISS-478): an ADT message's pair list: repeats are pairs, EVN repeats are events, MSH repeats and a
// pair's second MRG are duplicate_segment.
// frugal: verifies REQ-081
// frugal: verifies REQ-082
// frugal: verifies ISS-474
// frugal: verifies ISS-478
TEST_CASE("bed rows: ADT pairs: repeated PID/PV1 pairs, two EVN, two MSH, a second MRG", "[bed_rows][iss474][iss478]") {
  const string pid2 = "PID|1||MRN8^^^^MR||ROE^JOHN^R^^^^L||19700101|M||||||||||V88\r";
  const string pv12 = "PV1|1|I|EUH-4TN-T435||||||||||||||||VPV2\r";
  SECTION("A01 with two PID/PV1 pairs: two pairs of rows, no duplicate count") {
    Session rb(emory());
    const auto o = rb.add(msh("ADT^A01", "2.6") + "EVN|A01|20240102030000-0500\r" + kPid + kPv1 + pid2 + pv12);
    REQUIRE(o.err == SessionErr::ok);
    CHECK(o.rows == 2);
    const RecordBatch& e = rb.outputs().adt_events;
    REQUIRE(e.rows() == 2);
    CHECK(str(e, "patient_id", 0) == "MRN7");
    CHECK(str(e, "bed_id", 0) == "T434-01");
    CHECK(str(e, "patient_id", 1) == "MRN8");
    CHECK(str(e, "bed_id", 1) == "T435-01");
    CHECK(rb.outputs().visit_to_bed.rows() == 2);
    CHECK(err(rb, SessionErr::duplicate_segment) == 0);
    CHECK(err(rb, SessionErr::missing_segment) == 0);
  }
  SECTION("two EVN: one event row per EVN; a pair belongs to the EVN before it, an EVN with no pair has a row of its own") {
    Session rb(emory());
    REQUIRE(rb.add(msh("ADT", "2.6") + "EVN|A01|20240102030000-0500\r" + kPid + kPv1 + "EVN|A08|20240102040000-0500\r" + pid2 + pv12)
                .err == SessionErr::ok);
    const RecordBatch& e = rb.outputs().adt_events;
    REQUIRE(e.rows() == 2);
    CHECK(str(e, "event_code", 0) == "A01");   // no MSH-9.2: each row's own EVN-1
    CHECK(str(e, "event_code", 1) == "A08");
    CHECK(i64(e, "event_time_ns", 1).value() - i64(e, "event_time_ns", 0).value() == 3600LL * 1000000000LL);
    CHECK(str(e, "patient_id", 1) == "MRN8");
    REQUIRE(rb.add(msh("ADT^A08", "2.6") + "EVN|A08|20240102030000-0500\r" + "EVN|A08|20240102050000-0500\r" + kPid + kPv1).err ==
            SessionErr::ok);
    REQUIRE(e.rows() == 4);
    CHECK(str(e, "patient_id", 2) == std::nullopt);   // the first EVN has no pair
    CHECK(str(e, "patient_id", 3) == "MRN7");
    CHECK(i64(e, "event_time_ns", 3).value() - i64(e, "event_time_ns", 2).value() == 2 * 3600LL * 1000000000LL);
    CHECK(err(rb, SessionErr::duplicate_segment) == 0);
    CHECK(err(rb, SessionErr::missing_segment) == 0);
    CHECK(rb.report().visit_to_bed.dropped_no_pid == 0);
  }
  SECTION("two MSH: duplicate_segment where the site keeps the message; rejected by default (Q7)") {
    Session all(emory());
    CHECK(all.add(msh("ADT^A01", "2.6") + kPid + kPv1 + msh("ADT^A01", "2.6")).err == SessionErr::multiple_msh);
    string j = emory_json();
    j.insert(1, R"("rejects":["utf8","parse"],)");
    Session rb(load(j));
    REQUIRE(rb.add(msh("ADT^A01", "2.6") + kPid + kPv1 + msh("ADT^A01", "2.6")).err == SessionErr::ok);
    CHECK(rb.outputs().adt_events.rows() == 1);
    CHECK(str(rb.outputs().adt_events, "event_code", 0) == "A01");   // no EVN: MSH-9.2
    CHECK(err(rb, SessionErr::duplicate_segment) == 1);
  }
  SECTION("a second MRG in one pair is duplicate_segment; a PV1 before any PID joins the first pair") {
    Session rb(emory());
    REQUIRE(rb.add(msh("ADT^A40", "2.6") + "EVN|A40|20240102030000-0500\r" + kPv1 + kPid + "MRG|OLD1^^^^MR\r" + "MRG|OLD2^^^^MR\r").err ==
            SessionErr::ok);
    const RecordBatch& e = rb.outputs().adt_events;
    REQUIRE(e.rows() == 1);
    CHECK(str(e, "patient_id", 0) == "MRN7");
    CHECK(str(e, "bed_id", 0) == "T434-01");
    CHECK(err(rb, SessionErr::duplicate_segment) == 1);
    CHECK(err(rb, SessionErr::missing_segment) == 0);
  }
}

// REQ-078 (ISS-475): adt_event keeps the pair's MRG (every field), PV1-50, the row ordinal and the EVN ordinal.
// frugal: verifies REQ-078
// frugal: verifies ISS-475
TEST_CASE("bed rows: adt_event MRG columns, alt_visit_id, seq and evn_seq", "[bed_rows][iss475]") {
  Session rb(emory());
  const string mrg = "MRG|OLD1^^^^MR~OLD1B^^^^PI|ALT1|ACC1|EXT1|VIS1|AVIS1|OLDNAME^ANN\r";
  const string pv150 = "PV1|1|I|EUH-4TN-T434||||||||||||||||VPV1" + string(31, '|') + "AV50\r";
  const string pid2 = "PID|1||MRN8^^^^MR||ROE^JOHN^R^^^^L||19700101|M||||||||||V88\r";
  REQUIRE(rb.add(msh("ADT^A40", "2.6") + "EVN|A40|20240102030000-0500\r" + kPid + mrg + pv150 + "EVN|A40|20240102040000-0500\r" + pid2 +
                 "MRG|OLD2^^^^MR\r").err == SessionErr::ok);
  const RecordBatch& e = rb.outputs().adt_events;
  REQUIRE(e.rows() == 2);
  CHECK(str(e, "mrg_patient_id", 0) == "OLD1");
  CHECK(str(e, "mrg_patient_id_raw", 0) == "OLD1^^^^MR~OLD1B^^^^PI");
  CHECK(str(e, "mrg_alt_patient_id", 0) == "ALT1");
  CHECK(str(e, "mrg_account", 0) == "ACC1");
  CHECK(str(e, "mrg_ext_patient_id", 0) == "EXT1");
  CHECK(str(e, "mrg_visit", 0) == "VIS1");
  CHECK(str(e, "mrg_alt_visit", 0) == "AVIS1");
  CHECK(str(e, "mrg_name", 0) == "OLDNAME^ANN");
  CHECK(str(e, "alt_visit_id", 0) == "AV50");
  CHECK(i32(e, "seq", 0) == 0);
  CHECK(i32(e, "evn_seq", 0) == 0);
  CHECK(str(e, "patient_id", 1) == "MRN8");
  CHECK(str(e, "mrg_patient_id", 1) == "OLD2");
  CHECK(str(e, "mrg_account", 1) == std::nullopt);
  CHECK(str(e, "alt_visit_id", 1) == std::nullopt);
  CHECK(i32(e, "seq", 1) == 1);
  CHECK(i32(e, "evn_seq", 1) == 1);
  CHECK(col(e, "kind") + 1 == col(e, "mrg_patient_id"));   // appended after kind: no earlier column moves
  REQUIRE(rb.add(msh("ADT^A01", "2.6") + "EVN|A01|20240102030000-0500\r" + kPid + kPv1).err == SessionErr::ok);
  CHECK(str(e, "mrg_patient_id", 2) == std::nullopt);
  CHECK(str(e, "mrg_patient_id_raw", 2) == std::nullopt);
  CHECK(i32(e, "evn_seq", 2) == 0);
}

namespace {
// ISS-476: an ADT message of one PID/PV1 pair (MSH-9 ADT^<ev>, MSH-7 at 2024-01-02 <hh>:00 -05:00, the bed in PV1-3)
string adt_msg(const string& ev, const string& mrn, const string& bed, const string& hh = "03", const string& id = "C1") {
  return msh("ADT^" + ev, "2.6", "20240102" + hh + "0000-0500", id) + "EVN|" + ev + "|20240102" + hh + "0000-0500\r" + "PID|1||" + mrn +
         "^^^^MR||DOE^JANE||19800101|F\r" + "PV1|1|I|" + bed + "\r";
}
const string kBedX = "EUH-4TN-T434", kBedY = "EUH-4TN-T435", kBedZ = "EUH-4TN-T436";
string canon_of(const SessionOutputs& o);   // defined below
// the visit_to_bed rows one message stores (Outcome::visit_to_bed counts observations, ABI 8)
std::uint64_t v2b_rows(Session& rb, const string& m) {
  const std::uint64_t before = rb.report().visit_to_bed.rows;
  REQUIRE(rb.add(m).err == SessionErr::ok);
  return rb.report().visit_to_bed.rows - before;
}
}  // namespace
void test_fail_alloc_after(std::int64_t n);   // recipe_test.cpp: allocation failure injection
std::int64_t test_fail_alloc_left();

// REQ-079 (ISS-476): visit_to_bed holds the changes of the visit-to-bed mapping, from a state across messages.
// frugal: verifies REQ-079
// frugal: verifies ISS-476
TEST_CASE("visit_to_bed: one row per change; repeats, replays and cancels", "[bed_rows][iss476]") {
  Session rb(emory());
  const RecordBatch& p = rb.outputs().visit_to_bed;
  CHECK(v2b_rows(rb, adt_msg("A01", "MRN7", kBedX)) == 1);   // start
  CHECK(v2b_rows(rb, adt_msg("A08", "MRN7", kBedX)) == 0);   // the same bed: no row
  const string a02 = adt_msg("A02", "MRN7", kBedY, "04");
  CHECK(v2b_rows(rb, a02) == 1);                             // move
  CHECK(v2b_rows(rb, a02) == 0);                             // replay
  const string a03 = adt_msg("A03", "MRN7", kBedY, "05");
  CHECK(v2b_rows(rb, a03) == 1);                             // end
  CHECK(v2b_rows(rb, a03) == 0);                             // a second A03: nothing to end
  CHECK(v2b_rows(rb, adt_msg("A13", "MRN7", kBedY, "06")) == 1);   // cancel discharge: start again
  CHECK(v2b_rows(rb, adt_msg("A12", "MRN7", kBedX, "07")) == 1);   // cancel transfer: move back
  CHECK(v2b_rows(rb, adt_msg("A11", "MRN7", "", "08")) == 1);      // cancel admit, no PV1-3: end in the stored bed
  CHECK(v2b_rows(rb, adt_msg("A03", "MRN9", kBedZ, "09")) == 0);   // unknown patient
  CHECK(v2b_rows(rb, adt_msg("A05", "MRN9", kBedZ, "09")) == 0);   // planned (Q3): no state step
  CHECK(v2b_rows(rb, adt_msg("A08", "MRN9", "", "09")) == 0);      // no bed: unknown is not a change
  CHECK(rb.outputs().adt_events.rows() == 12);   // the log keeps every message
  REQUIRE(p.rows() == 6);
  const int change[] = {0, 1, 2, 0, 1, 2};
  const char* bed[] = {"EUH-4TN-T434", "EUH-4TN-T435", "EUH-4TN-T435", "EUH-4TN-T435", "EUH-4TN-T434", "EUH-4TN-T434"};
  const std::optional<string> prior[] = {std::nullopt, kBedX, kBedY, std::nullopt, kBedY, kBedX};
  for (std::size_t r = 0; r < 6; ++r) {
    INFO("row " << r);
    CHECK(u8(p, "change", r) == change[r]);
    CHECK(str(p, "bed_raw", r) == bed[r]);
    CHECK(str(p, "prior_bed_raw", r) == prior[r]);
    CHECK(str(p, "patient_id", r) == "MRN7");
    CHECK(str(p, "prior_patient_id", r) == std::nullopt);
  }
  CHECK(str(p, "bed_id", 5) == "T434-01");   // the stored bed's recipe values
  CHECK(str(p, "patient_name", 5) == "DOE^JANE");
  const auto& c = rb.report().visit_to_bed;
  CHECK(c.rows == 6);
  CHECK(c.obs == 11);
  CHECK(c.unchanged == 5);
  CHECK(rb.report().adt_placements == 0);
}

// frugal: verifies ISS-476
TEST_CASE("visit_to_bed: displacement, stale messages, sources, A17", "[bed_rows][iss476]") {
  SECTION("another patient in an occupied bed ends the occupant's stay (Q2)") {
    Session rb(emory());
    rb.add(adt_msg("A01", "MRN7", kBedX));
    CHECK(v2b_rows(rb, adt_msg("A01", "MRN8", kBedX, "04")) == 2);
    const RecordBatch& p = rb.outputs().visit_to_bed;
    REQUIRE(p.rows() == 3);
    CHECK(str(p, "patient_id", 1) == "MRN7");
    CHECK(u8(p, "change", 1) == 4);   // frugal: verifies ISS-508  an inferred end
    CHECK(i64(p, "start_time_ns", 1) == i64(p, "time_ns", 0));
    CHECK(str(p, "bed_raw", 1) == kBedX);
    CHECK(str(p, "patient_id_raw", 1) == std::nullopt);   // not the message's patient
    CHECK(str(p, "patient_name", 1) == std::nullopt);
    CHECK(i32(p, "seq", 1) == 0);
    CHECK(str(p, "patient_id", 2) == "MRN8");
    CHECK(i32(p, "seq", 2) == 1);
    CHECK(rb.report().visit_to_bed.displaced == 1);
    CHECK(rb.report().adt_placements == 1);
    // a bed message without PID from the occupied bed changes nothing (absence is not evidence)
    REQUIRE(rb.add(msh("ORU^R01", "2.6") + "PV1|1|I|" + kBedX + "\r" + vitals_obr() + "OBX|1|NM|1^HR^MDC||72\r").err == SessionErr::ok);
    CHECK(p.rows() == 3);
  }
  SECTION("an older message of the same source changes nothing (stale); another source has no time test") {
    Session rb(emory());
    rb.add(adt_msg("A01", "MRN7", kBedX, "10"));
    rb.add(adt_msg("A02", "MRN7", kBedY, "12"));
    rb.add(adt_msg("A01", "MRN5", kBedZ, "12"));   // ISS-521: another message of the source confirms 12:00
    CHECK(v2b_rows(rb, adt_msg("A08", "MRN7", kBedX, "11")) == 0);
    CHECK(rb.report().visit_to_bed.stale == 1);
    CHECK(rb.outputs().adt_events.rows() == 4);
    const string oru = msh("ORU^R01", "2.6", "20240102110000-0500") + "PID|1||MRN7^^^^MR\rPV1|1|I|" + kBedX + "\r" + vitals_obr() +
                       "OBX|1|NM|1^HR^MDC||72\r";
    CHECK(v2b_rows(rb, oru) == 1);
    const RecordBatch& p = rb.outputs().visit_to_bed;
    CHECK(u8(p, "source", 3) == 1);
    CHECK(u8(p, "change", 3) == 1);
  }
  SECTION("A17: two patients trade beds without displacing each other") {
    Session rb(emory());
    rb.add(adt_msg("A01", "MRN7", kBedX));
    rb.add(adt_msg("A01", "MRN8", kBedY));
    const string a17 = msh("ADT^A17", "2.6", "20240102040000-0500") + "EVN|A17|20240102040000-0500\r" + "PID|1||MRN7^^^^MR\rPV1|1|I|" +
                       kBedY + "\rPID|1||MRN8^^^^MR\rPV1|1|I|" + kBedX + "\r";
    CHECK(v2b_rows(rb, a17) == 2);
    CHECK(rb.report().visit_to_bed.displaced == 0);
    CHECK(v2b_rows(rb, adt_msg("A01", "MRN9", kBedX, "05")) == 2);   // the bed index follows the swap: MRN8 ends
    const RecordBatch& p = rb.outputs().visit_to_bed;
    REQUIRE(p.rows() == 6);
    CHECK(str(p, "patient_id", 4) == "MRN8");
    CHECK(u8(p, "change", 4) == 4);
  }
}

namespace {
// ISS-477: an ADT message MSH EVN PID [MRG] [PV1] with PID-18, an MRG (its fields after "MRG|") and PV1-3 / PV1-19
string adt_mrg(const string& ev, const string& pid3, const string& pid18, const string& mrg, const string& bed, const string& pv119,
               const string& hh) {
  string m = msh("ADT^" + ev, "2.6", "20240102" + hh + "0000-0500") + "EVN|" + ev + "|20240102" + hh + "0000-0500\r" + "PID|1||" + pid3 +
             "^^^^MR||DOE^JANE||19800101|F" + string(10, '|') + pid18 + "\r";
  if (!mrg.empty()) m += "MRG|" + mrg + "\r";
  if (!bed.empty() || !pv119.empty()) m += "PV1|1|I|" + bed + string(16, '|') + pv119 + "\r";
  return m;
}
}  // namespace

// REQ-080 (ISS-477): per merge event, the prior identifier's mapping moves to the surviving one, later rows follow it, and the merge
// is logged (adt_event MRG columns, a merge row).
// frugal: verifies REQ-080
// frugal: verifies REQ-078
// frugal: verifies ISS-477
TEST_CASE("visit_to_bed: merges per event move the prior identifier's mapping to the survivor", "[bed_rows][iss477]") {
  for (const char* ev : {"A34", "A36", "A40", "A47"}) {
    INFO("patient merge " << ev);
    Session rb(emory());
    REQUIRE(v2b_rows(rb, adt_mrg("A01", "OLD1", "", "", kBedX, "", "03")) == 1);
    CHECK(v2b_rows(rb, adt_mrg(ev, "NEW1", "", "OLD1^^^^MR", "", "", "04")) == 1);
    const RecordBatch& p = rb.outputs().visit_to_bed;
    REQUIRE(p.rows() == 2);
    CHECK(u8(p, "change", 1) == 3);
    CHECK(str(p, "patient_id", 1) == "NEW1");
    CHECK(str(p, "prior_patient_id", 1) == "OLD1");
    CHECK(str(p, "prior_visit_id", 1) == std::nullopt);   // frugal: verifies ISS-510  a patient merge renames no visit
    CHECK(i64(p, "start_time_ns", 1) == std::nullopt);
    CHECK(str(p, "bed_raw", 1) == kBedX);
    CHECK(str(p, "bed_id", 1) == "T434-01");
    CHECK(str(p, "patient_id_raw", 1) == "NEW1^^^^MR");
    CHECK(str(rb.outputs().adt_events, "mrg_patient_id", 1) == "OLD1");
    CHECK(err(rb, SessionErr::mrg_ignored) == 0);
    // frugal: verifies ISS-478  no PV1: missing_segment only where the event's structure has one (ADT_A39 for A40; ADT_A30 has none)
    CHECK(err(rb, SessionErr::missing_segment) == (string(ev) == "A40" ? 1u : 0u));
    CHECK(v2b_rows(rb, adt_mrg("A08", "OLD1", "", "", kBedX, "", "05")) == 0);   // the old id in the same bed: unchanged
    CHECK(v2b_rows(rb, adt_mrg("A02", "OLD1", "", "", kBedY, "", "06")) == 1);   // later rows carry the survivor
    CHECK(str(p, "patient_id", 2) == "NEW1");
    CHECK(str(p, "patient_id_raw", 2) == "OLD1^^^^MR");   // what was sent
    CHECK(rb.report().adt_aliases >= 1);
  }
  for (const char* ev : {"A35", "A41"}) {
    INFO("account merge " << ev);
    Session rb(emory());
    REQUIRE(v2b_rows(rb, adt_mrg("A01", "P1", "ACC_OLD", "", kBedX, "", "03")) == 1);
    // frugal: verifies ISS-510  G12: the PID-18 visit takes the surviving account's ID (D15): a merge row names the old one
    CHECK(v2b_rows(rb, adt_mrg(ev, "P1", "ACC_NEW", "P1^^^^MR||ACC_OLD", "", "", "04")) == 1);   // no change of bed
    CHECK(v2b_rows(rb, adt_mrg("A02", "P1", "ACC_OLD", "", kBedY, "", "05")) == 1);
    const RecordBatch& p = rb.outputs().visit_to_bed;
    CHECK(u8(p, "change", 1) == 3);
    CHECK(str(p, "visit_id", 1) == "ACC_NEW");
    CHECK(str(p, "prior_visit_id", 1) == "ACC_OLD");
    CHECK(str(p, "prior_patient_id", 1) == std::nullopt);
    CHECK(str(p, "bed_raw", 1) == kBedX);
    CHECK(str(p, "visit_id", 2) == "ACC_NEW");          // the surviving account
    CHECK(str(p, "visit_id_pid18", 2) == "ACC_OLD");    // what was sent
    CHECK(str(p, "prior_visit_id", 2) == std::nullopt);
    CHECK(str(rb.outputs().adt_events, "mrg_account", 1) == "ACC_OLD");
  }
  for (const char* ev : {"A42", "A50"}) {
    INFO("visit merge " << ev);
    Session rb(emory());
    REQUIRE(v2b_rows(rb, adt_mrg("A01", "P1", "", "", kBedX, "VOLD", "03")) == 1);
    // frugal: verifies ISS-503  a visit merge with only the prior placed: its placement becomes the survivor's, a merge row
    CHECK(v2b_rows(rb, adt_mrg(ev, "P1", "", "P1^^^^MR||||VOLD", kBedX, "VNEW", "04")) == 1);
    CHECK(v2b_rows(rb, adt_mrg("A02", "P1", "", "", kBedY, "VOLD", "05")) == 1);
    const RecordBatch& p = rb.outputs().visit_to_bed;
    CHECK(u8(p, "change", 1) == 3);
    CHECK(str(p, "visit_id", 1) == "VNEW");
    CHECK(str(p, "prior_visit_id", 1) == "VOLD");   // frugal: verifies ISS-510  only the prior placed: the row names it
    CHECK(str(p, "visit_id", 2) == "VNEW");
    CHECK(str(rb.outputs().adt_events, "mrg_visit", 1) == "VOLD");
  }
  SECTION("A44: the account's stay moves to another patient; both patients survive (no patient alias)") {
    Session rb(emory());
    REQUIRE(v2b_rows(rb, adt_mrg("A01", "P1", "ACC1", "", kBedX, "", "03")) == 1);
    CHECK(v2b_rows(rb, adt_mrg("A44", "P2", "ACC1", "P1^^^^MR||ACC1", "", "", "04")) == 1);
    const RecordBatch& p = rb.outputs().visit_to_bed;
    CHECK(u8(p, "change", 1) == 3);
    CHECK(str(p, "patient_id", 1) == "P2");
    CHECK(str(p, "prior_patient_id", 1) == "P1");
    CHECK(rb.report().adt_aliases == 0);
    // its account follows to P3; the stay's visit (named by PID-18 ACC1) takes the surviving account ACC9 first (D15, ISS-510)
    CHECK(v2b_rows(rb, adt_mrg("A44", "P3", "ACC9", "P2^^^^MR||ACC1", "", "", "05")) == 2);
    CHECK(str(p, "prior_visit_id", 2) == "ACC1");
    CHECK(str(p, "visit_id", 2) == "ACC9");
    CHECK(str(p, "patient_id", 2) == "P2");
    CHECK(str(p, "prior_patient_id", 3) == "P2");
    CHECK(str(p, "patient_id", 3) == "P3");
    CHECK(str(p, "prior_visit_id", 3) == std::nullopt);
    CHECK(v2b_rows(rb, adt_mrg("A44", "P4", "", "P3^^^^MR||OTHER", "", "", "06")) == 0);  // another account: no move
  }
  SECTION("A39 and A51: logged, not applied (mrg_ignored)") {
    Session rb(emory());
    REQUIRE(v2b_rows(rb, adt_mrg("A01", "OLD1", "", "", kBedX, "", "03")) == 1);
    CHECK(v2b_rows(rb, adt_mrg("A39", "NEW1", "", "OLD1^^^^MR|||EXT1", "", "", "04")) == 0);
    CHECK(v2b_rows(rb, adt_mrg("A51", "OLD1", "", "OLD1^^^^MR|||||AV1", kBedX, "", "05")) == 0);
    CHECK(err(rb, SessionErr::mrg_ignored) == 2);
    CHECK(str(rb.outputs().adt_events, "mrg_ext_patient_id", 1) == "EXT1");
    CHECK(str(rb.outputs().adt_events, "mrg_alt_visit", 2) == "AV1");
    CHECK(rb.report().adt_aliases == 0);
  }
  SECTION("both ids in beds: the survivor keeps its bed (merge_conflict); neither: the alias alone; a merge back re-roots") {
    Session rb(emory());
    rb.add(adt_mrg("A01", "OLD1", "", "", kBedX, "", "03"));
    rb.add(adt_mrg("A01", "NEW1", "", "", kBedY, "", "03"));
    // frugal: verifies ISS-509  the prior's stay ends first (change 4, its own ids and bed), then the merge row (prior_bed_raw null)
    CHECK(v2b_rows(rb, adt_mrg("A40", "NEW1", "", "OLD1^^^^MR", "", "", "04")) == 2);
    const RecordBatch& p = rb.outputs().visit_to_bed;
    CHECK(u8(p, "change", 2) == 4);
    CHECK(str(p, "patient_id", 2) == "OLD1");
    CHECK(str(p, "bed_raw", 2) == kBedX);
    CHECK(str(p, "patient_id_raw", 2) == std::nullopt);
    CHECK(i64(p, "start_time_ns", 2) == i64(p, "time_ns", 0));
    CHECK(u8(p, "change", 3) == 3);
    CHECK(str(p, "bed_raw", 3) == kBedY);
    CHECK(str(p, "prior_bed_raw", 3) == std::nullopt);
    CHECK(rb.report().visit_to_bed.merge_conflict == 1);
    CHECK(rb.report().visit_to_bed.displaced == 0);
    CHECK(rb.report().adt_placements == 1);
    CHECK(v2b_rows(rb, adt_mrg("A40", "B9", "", "A9^^^^MR", "", "", "05")) == 0);
    CHECK(v2b_rows(rb, adt_mrg("A01", "A9", "", "", kBedZ, "", "06")) == 1);
    CHECK(str(p, "patient_id", 4) == "B9");
    CHECK(v2b_rows(rb, adt_mrg("A40", "A9", "", "B9^^^^MR", "", "", "07")) == 1);   // B9 back into A9: no cycle
    CHECK(str(p, "patient_id", 5) == "A9");
    CHECK(v2b_rows(rb, adt_mrg("A08", "B9", "", "", kBedZ, "", "08")) == 0);
  }
}

std::uint64_t test_alloc_count();   // recipe_test.cpp: heap allocations of this thread

// test access to the ADT state's internals (friend of AdtState)
struct hl7core::detail::AdtStateTest {
  // commit, with its heap allocations (none: the undo copy only drops its records)
  static std::uint64_t commit_counted(AdtState& st) {
    const std::uint64_t a0 = test_alloc_count();
    st.commit();
    return test_alloc_count() - a0;
  }
  static const AdtState::Stats& stats(const AdtState& st) { return st.st_; }
  static constexpr std::size_t kSweepGrowth = AdtState::kSweepGrowth;   // frugal: ISS-564  the name-table growth between sweeps
  static std::uint64_t collisions(const AdtState& st) { return st.collisions_; }
  static long slot(const AdtState& st, KeyKind kind, std::string_view id) {   // the slot of a known id, else -1
    const AdtState::Name* n = st.find_name(kind, id);
    return n ? static_cast<long>(n->link.key & kSeqMask) : -1;
  }
  static K128 ident(const AdtState& st, KeyKind kind, std::string_view id) {   // the identity of a known id's entity
    const AdtState::Name* n = st.find_name(kind, id);
    return n ? st.kget(n->link.key)->ident : K128{};
  }
  // a known patient with no open placement leaves the tables between messages: its names go, its slot goes on the free list (the
  // pruning sweep's slot step; the sweep itself is a later item)
  static bool free_patient(AdtState& st, std::string_view id) {
    const AdtState::Name* pn = st.find_name(KeyKind::patient, id);
    if (!pn) return false;
    const AdtId pk = pn->link.key;
    const AdtState::Key K = st.key(pk);
    if (K.n_open) return false;
    for (AdtState::Name* n = K.head; n;) {
      AdtState::Name* nx = n->link.next;
      K128 h = key_of(KeyKind::patient, n->text);
      for (auto it = st.names_.find(h); it != st.names_.end(); ++h.lo, it = st.names_.find(h))
        if (&it->second == n) {
          st.names_.erase(it);
          break;
        }
      n = nx;
    }
    const std::uint32_t s = pk & kSeqMask;
    if (s < st.ph_.size()) st.ph_[s] = 0;
    st.keys_[1].raw_free(pk);
    st.free_[1].push_back(s);
    return true;
  }
  // an entity named `text` stored in the name table slot of `at` (a stand-in for two ID texts with the same 128-bit hash)
  static void plant(AdtState& st, KeyKind kind, std::string_view text, std::string_view at) {
    AdtState::Name& n = st.names_.emplace(key_of(kind, at), AdtState::Name{string(text), {}}).first->second;
    n.link.key = (static_cast<AdtId>(kind) << 30) | st.new_slot(kind, AdtState::Key{&n, &n, 0, {}, key_of(kind, text)});
  }
  // frugal: ISS-523  `n` entities ("X0", "X1", ...) in the n table slots from the hash of `at` on (a crafted collision chain)
  static void plant_chain(AdtState& st, KeyKind kind, std::string_view at, int n) {
    K128 h = key_of(kind, at);
    for (int i = 0; i < n; ++i, ++h.lo) {
      const string text = "X" + std::to_string(i);
      AdtState::Name& nm = st.names_.emplace(h, AdtState::Name{text, {}}).first->second;
      nm.link.key = (static_cast<AdtId>(kind) << 30) | st.new_slot(kind, AdtState::Key{&nm, &nm, 0, {}, key_of(kind, text), 1});
    }
  }
  static std::size_t bound(const AdtState& st) { return AdtState::probe_bound(st.names_.size()); }
  static const AdtState::Name* name_at(const AdtState& st, KeyKind kind, std::string_view at) {
    const auto it = st.names_.find(key_of(kind, at));
    return it == st.names_.end() ? nullptr : &it->second;
  }
  // frugal: ISS-515  a sweep now (as between two messages); the table sizes
  static void sweep(AdtState& st) { st.sweep(); }
  static std::size_t names(const AdtState& st) { return st.names_.size(); }
  static std::size_t keys(const AdtState& st, KeyKind kind) { return st.keys_[static_cast<std::size_t>(kind)].size(); }
  static std::size_t slots(const AdtState& st, KeyKind kind) { return st.keys_[static_cast<std::size_t>(kind)].slots(); }
  static string sizes(const AdtState& st) {
    const auto n = [](std::size_t v) { return std::to_string(v); };
    const auto kv = [&](std::size_t k) { return n(st.keys_[k].size()) + "/" + n(st.keys_[k].slots()); };
    return "names " + n(st.names_.size()) + " keys p " + kv(1) + " v " + kv(2) + " a " + kv(3) + " place " + n(st.place_.size()) +
           " beds " + n(st.beds_.size()) + " bmemo " + n(st.bmemo_.size()) + " ph " + n(st.ph_.size()) + " sweeps " +
           n(st.st_.sweeps) + " swept " + n(st.st_.swept) + " longest_sweep_us " + n(st.st_.sweep_ns_max / 1000);
  }
  // frugal: ISS-514  the open placements, one sorted "<key>|<patient>" each: the key is the visit ID, "ph:<patient>" for a placeholder
  static std::vector<string> open_keys(const AdtState& st) {
    std::vector<string> l;
    st.place_.each([&](AdtId v, const AdtState::Entry& e) {
      const string p(st.cur_text(e.patient));
      l.push_back((e.placeholder ? "ph:" + p : string(st.cur_text(v))) + "|" + p);
    });
    std::sort(l.begin(), l.end());
    return l;
  }
  // every entry of an ADT state, one sorted line each: the entity view; a memo entry (a name alone under its own id, a bed, a
  // placeholder id) is not state and is left out (closed stays are not state either: owner 2026-11-29, they live in the store).
  // order false (a restored state, REQ-084): a group's name order and the history counters (placeholders, re-keys) left out
  static string dump(const AdtState& st, bool order = true) {
    std::vector<string> l;
    const auto cur = [&](AdtId k) { return string(st.cur_text(k)); };
    const auto vis = [&](AdtId v, const AdtState::Entry& e) { return e.placeholder ? "ph:" + cur(e.patient) : cur(v); };
    const auto key_line = [&](AdtId k, const AdtState::Key& K) {
      if (K.n_open || (K.cur && K.head && (order ? K.cur != K.head : K.head->link.next != nullptr)))
        l.push_back("key " + cur(k) + (order ? " head " + (K.head ? K.head->text : string("-")) : string()) + " open " + std::to_string(K.n_open));
    };
    for (const auto& [h, n] : st.names_) {
      const AdtState::Link lk = st.link(n);
      if (!has_id(lk.key)) continue;   // a raw location text
      const AdtState::Key* K = st.kget(lk.key);
      if (K && (K->cur != &n || K->head != &n || lk.next))
        l.push_back("name " + n.text + " -> " + cur(lk.key) + (order ? " next " + (lk.next ? lk.next->text : string("-")) : string()));
    }
    for (const auto& kv : st.keys_) kv.each(key_line);
    st.place_.each([&](AdtId v, const AdtState::Entry& e) {
      l.push_back("place " + vis(v, e) + " " + cur(e.patient) + "|" + (has_id(e.account) ? cur(e.account) : "-") + "|" + e.bed3->key + "|" +
                  (e.raw ? e.raw->text : "-") + "|" + (e.time ? std::to_string(*e.time) : "-") + "|" + std::to_string(e.source));
    });
    st.occ_.each([&](AdtId, const AdtId& v) {
      const AdtState::Entry* e = st.place_.get(v);
      l.push_back("occ " + (e ? e->bed3->key + " " + vis(v, *e) : string("dangling")));
    });
    if (order) l.push_back("stats " + std::to_string(st.st_.aliases) + " " + std::to_string(st.st_.placeholders) + " " + std::to_string(st.st_.rekeys));
    else l.push_back("stats " + std::to_string(st.st_.aliases));
    std::sort(l.begin(), l.end());
    string s;
    for (const string& x : l) s += x + "\n";
    return s;
  }
  // frugal: REQ-084  import_snapshot's build step on a state as it is (no clear: names planted first stay)
  static void import_into(AdtState& st, const AdtSnapshot& s) { st.import_into(s); }
  // frugal: REQ-084  a name of the kind is in the name table (the sweep has not dropped it)
  static bool has_name(const AdtState& st, KeyKind kind, std::string_view t) { return st.find_name(kind, t) != nullptr; }
};
using detail::AdtStateTest;
using detail::SweepMode;

namespace {
// ISS-515: the sweep's test hook for the states built in its scope (a Session's state takes it at construction)
struct SweepHook {
  SweepMode old = detail::adt_sweep_default;
  explicit SweepHook(SweepMode m) { detail::adt_sweep_default = m; }
  ~SweepHook() { detail::adt_sweep_default = old; }
  SweepHook(const SweepHook&) = delete;
  SweepHook& operator=(const SweepHook&) = delete;
};
}  // namespace

// ISS-502 (owner 2026-11-23): placements are keyed on the visit (PV1-19, else PID-18): two open visits of one patient hold two beds;
// a message with no visit ID uses the patient's placement in that bed, else its only one, else a placeholder visit, re-keyed when a
// real visit ID comes; a visit merge with both visits placed keeps the survivor's bed (merge_conflict, prior_bed_raw).
// frugal: verifies ISS-502
// frugal: verifies ISS-503
TEST_CASE("visit_to_bed: visit-keyed placements, placeholders and visit merges", "[bed_rows][iss502][iss503]") {
  SECTION("two visits of one patient in two beds; a visit-less message moves nothing it does not name") {
    Session rb(emory());
    CHECK(v2b_rows(rb, adt_mrg("A01", "P1", "", "", kBedX, "V1", "03")) == 1);
    CHECK(v2b_rows(rb, adt_mrg("A01", "P1", "", "", kBedY, "V2", "04")) == 1);   // a start, not a move
    CHECK(rb.report().adt_placements == 2);
    CHECK(v2b_rows(rb, adt_msg("A08", "P1", kBedY, "05")) == 0);   // no visit ID: its placement in that bed
    CHECK(v2b_rows(rb, adt_mrg("A03", "P1", "", "", kBedX, "V1", "06")) == 1);
    CHECK(rb.report().adt_placements == 1);
  }
  SECTION("a visit-less message in another bed moves the patient's only placement") {
    Session rb(emory());
    CHECK(v2b_rows(rb, adt_mrg("A01", "P1", "", "", kBedX, "V1", "03")) == 1);
    CHECK(v2b_rows(rb, adt_msg("A02", "P1", kBedY, "04")) == 1);
    const RecordBatch& p = rb.outputs().visit_to_bed;
    CHECK(u8(p, "change", 1) == 1);
    CHECK(str(p, "visit_id", 1) == "V1");
    CHECK(rb.report().adt_placements == 1);
  }
  SECTION("a placeholder visit is re-keyed to the first real visit ID") {
    Session rb(emory());
    CHECK(v2b_rows(rb, adt_msg("A01", "P1", kBedX)) == 1);
    CHECK(str(rb.outputs().visit_to_bed, "visit_id", 0) == std::nullopt);   // a placeholder visit has no ID
    // frugal: verifies ISS-510  G11: the re-key writes a merge row (prior_visit_id null: the placeholder); same bed: no other row
    CHECK(v2b_rows(rb, adt_mrg("A08", "P1", "", "", kBedX, "V1", "04")) == 1);
    CHECK(v2b_rows(rb, adt_mrg("A02", "P1", "", "", kBedY, "V1", "05")) == 1);
    const RecordBatch& p = rb.outputs().visit_to_bed;
    CHECK(u8(p, "change", 1) == 3);
    CHECK(str(p, "visit_id", 1) == "V1");
    CHECK(str(p, "prior_visit_id", 1) == std::nullopt);
    CHECK(str(p, "prior_patient_id", 1) == std::nullopt);
    CHECK(str(p, "bed_raw", 1) == kBedX);
    CHECK(u8(p, "change", 2) == 1);
    CHECK(str(p, "visit_id", 2) == "V1");
    CHECK(rb.report().adt_placements == 1);
    CHECK(v2b_rows(rb, adt_mrg("A03", "P1", "", "", kBedY, "V1", "06")) == 1);   // the later closing row carries that visit_id
    CHECK(str(p, "visit_id", 3) == "V1");
    CHECK(i64(p, "start_time_ns", 3) == i64(p, "time_ns", 2));
  }
  SECTION("the same patient's new visit in the same bed ends the old visit and starts the new one (G5)") {
    Session rb(emory());
    CHECK(v2b_rows(rb, adt_mrg("A01", "P1", "", "", kBedX, "V1", "03")) == 1);
    CHECK(v2b_rows(rb, adt_mrg("A01", "P1", "", "", kBedX, "V2", "04")) == 2);
    const RecordBatch& p = rb.outputs().visit_to_bed;
    CHECK(u8(p, "change", 1) == 4);
    CHECK(str(p, "visit_id", 1) == "V1");
    CHECK(u8(p, "change", 2) == 0);
    CHECK(str(p, "visit_id", 2) == "V2");
    CHECK(rb.report().adt_placements == 1);
  }
  SECTION("a visit ID seen under another patient ends the old patient's placement") {
    Session rb(emory());
    CHECK(v2b_rows(rb, adt_mrg("A01", "P1", "", "", kBedX, "V1", "03")) == 1);
    CHECK(v2b_rows(rb, adt_mrg("A01", "P2", "", "", kBedY, "V1", "04")) == 2);
    const RecordBatch& p = rb.outputs().visit_to_bed;
    CHECK(u8(p, "change", 1) == 4);   // frugal: verifies ISS-508  an inferred end
    CHECK(i64(p, "start_time_ns", 1) == i64(p, "time_ns", 0));
    CHECK(str(p, "patient_id", 1) == "P1");
    CHECK(str(p, "bed_raw", 1) == kBedX);
    CHECK(u8(p, "change", 2) == 0);
    CHECK(str(p, "patient_id", 2) == "P2");
    CHECK(rb.report().adt_placements == 1);
    CHECK(v2b_rows(rb, adt_msg("A01", "P3", kBedX, "05")) == 1);   // P1's bed was freed: nobody displaced
  }
  SECTION("a visit merge with both visits placed: the survivor keeps its bed, the prior's bed is freed") {
    Session rb(emory());
    rb.add(adt_mrg("A01", "P1", "", "", kBedX, "VOLD", "03"));
    rb.add(adt_mrg("A01", "P1", "", "", kBedY, "VNEW", "03"));
    // frugal: verifies ISS-509  the prior visit's stay ends first (change 4, the old visit ID, its own bed), then the merge row
    CHECK(v2b_rows(rb, adt_mrg("A42", "P1", "", "P1^^^^MR||||VOLD", "", "VNEW", "04")) == 2);
    const RecordBatch& p = rb.outputs().visit_to_bed;
    CHECK(u8(p, "change", 2) == 4);
    CHECK(str(p, "visit_id", 2) == "VOLD");
    CHECK(str(p, "bed_raw", 2) == kBedX);
    CHECK(u8(p, "change", 3) == 3);
    CHECK(str(p, "visit_id", 3) == "VNEW");
    CHECK(str(p, "prior_visit_id", 3) == "VOLD");
    CHECK(str(p, "bed_raw", 3) == kBedY);
    CHECK(str(p, "prior_bed_raw", 3) == std::nullopt);
    CHECK(rb.report().visit_to_bed.merge_conflict == 1);
    CHECK(rb.report().adt_placements == 1);
    CHECK(v2b_rows(rb, adt_msg("A01", "P2", kBedX, "05")) == 1);   // the freed bed: nobody displaced
  }
  SECTION("a patient merge moves the prior's placeholder placement to the survivor; its real visit ID re-keys it") {
    Session rb(emory());
    CHECK(v2b_rows(rb, adt_mrg("A01", "P1", "", "", kBedX, "", "03")) == 1);
    CHECK(v2b_rows(rb, adt_mrg("A40", "P2", "", "P1^^^^MR", "", "", "04")) == 1);
    const RecordBatch& p = rb.outputs().visit_to_bed;
    CHECK(u8(p, "change", 1) == 3);
    CHECK(str(p, "patient_id", 1) == "P2");
    CHECK(str(p, "visit_id", 1) == std::nullopt);
    CHECK(v2b_rows(rb, adt_msg("A08", "P2", kBedX, "05")) == 0);
    CHECK(v2b_rows(rb, adt_mrg("A08", "P2", "", "", kBedX, "V9", "06")) == 1);   // the re-key's merge row (ISS-510)
    CHECK(v2b_rows(rb, adt_mrg("A02", "P1", "", "", kBedY, "V9", "07")) == 1);   // the prior ID: rows with the surviving ID
    CHECK(str(p, "patient_id", 3) == "P2");
    CHECK(str(p, "visit_id", 3) == "V9");
    CHECK(rb.report().adt_placements == 1);
  }
  SECTION("a unit-only location is one bed (bed id \"0\") and displaces") {
    Session rb(emory());
    // ("EUH-4TN" alone is no recipe triple: a bed by its raw text; the recipe's unit-only form is "EUH-ANES-CART^^^EUH")
    rb.add(adt_msg("A01", "P1", "EUH-ANES-CART^^^EUH"));
    CHECK(v2b_rows(rb, adt_msg("A01", "P2", "EUH-ANES-CART^^^EUH", "04")) == 2);
    CHECK(rb.report().visit_to_bed.displaced == 1);
    CHECK(rb.report().visit_to_bed.unit_displaced == 1);   // frugal: verifies ISS-508
  }
}

// ISS-502 F6 (owner 2026-11-23, option b): the visit ID is PV1-19, PID-18 (the account) only when PV1-19 is empty, so an account merge
// leaves the visit as it is: the next message of that visit in its bed changes nothing. ISS-503 F4: a placeholder placement moved by an
// A44 is the survivor's placeholder (a later real visit ID re-keys it); a survivor with a placeholder placement of its own keeps it.
// frugal: verifies ISS-502
// frugal: verifies ISS-503
TEST_CASE("visit_to_bed: visit ID PV1-19 first; an account merge keeps the visit; a moved placeholder is the survivor's",
          "[bed_rows][iss502][iss503]") {
  const auto with = [](const string& value) {
    string j = emory_json();
    const string key = "\"visit_id_sources\":" + value;
    const std::size_t at = j.find("\"options\":{");
    if (at != string::npos) j.insert(at + 11, key + ",");
    else j.insert(1, "\"options\":{" + key + "},");
    return j;
  };
  SECTION("F6: A41 between two messages of one visit gives no row") {
    Session rb(emory());
    CHECK(v2b_rows(rb, adt_mrg("A01", "P1", "ACC1", "", kBedX, "V1", "03")) == 1);
    CHECK(str(rb.outputs().visit_to_bed, "visit_id", 0) == "V1");   // PV1-19, not the account
    CHECK(v2b_rows(rb, adt_mrg("A41", "P1", "ACC2", "P1^^^^MR||ACC1", "", "", "04")) == 0);
    CHECK(v2b_rows(rb, adt_mrg("A08", "P1", "ACC2", "", kBedX, "V1", "05")) == 0);
    CHECK(v2b_rows(rb, adt_mrg("A03", "P1", "ACC2", "", kBedX, "V1", "06")) == 1);
    CHECK(str(rb.outputs().visit_to_bed, "visit_id", 1) == "V1");   // the placement's visit, never the account
  }
  SECTION("options.visit_id_sources [\"PID-18\", \"PV1-19\"] names the visit by PID-18; a bad list is rejected") {
    Session rb(load(with("[\"PID-18\",\"PV1-19\"]")));
    CHECK(v2b_rows(rb, adt_mrg("A01", "P1", "ACC1", "", kBedX, "V1", "03")) == 1);
    CHECK(str(rb.outputs().visit_to_bed, "visit_id", 0) == "ACC1");
    CHECK(v2b_rows(rb, adt_mrg("A08", "P1", "ACC1", "", kBedX, "V2", "04")) == 0);   // another PV1-19, the same PID-18: same visit
    CHECK(v2b_rows(rb, adt_mrg("A08", "P1", "", "", kBedX, "V1", "05")) == 2);       // no PID-18: PV1-19 names another visit
    for (const char* bad : {"[]", "[\"PV1-3\"]", "[\"PID-18\",\"PID-18\"]", "[18]", "\"PID-18\""}) {
      INFO(bad);
      CHECK_FALSE(load_site(with(bad)).ok());
    }
  }
  SECTION("options.visit_id_sources [\"PV1-19\"]: PID-18 never names a visit") {
    Session rb(load(with("[\"PV1-19\"]")));
    CHECK(v2b_rows(rb, adt_mrg("A01", "P1", "ACC1", "", kBedX, "", "03")) == 1);
    CHECK(str(rb.outputs().visit_to_bed, "visit_id", 0) == std::nullopt);       // a placeholder visit
    CHECK(v2b_rows(rb, adt_mrg("A08", "P1", "ACC2", "", kBedX, "", "04")) == 0);   // another PID-18: the same (visit-less) stay
  }
  SECTION("F4: an A44 moves a placeholder placement; the survivor's real visit ID re-keys it") {
    Session rb(emory());
    CHECK(v2b_rows(rb, adt_mrg("A01", "P1", "", "", kBedX, "", "03")) == 1);
    CHECK(v2b_rows(rb, adt_mrg("A44", "P2", "", "P1^^^^MR", "", "", "04")) == 1);
    CHECK(str(rb.outputs().visit_to_bed, "patient_id", 1) == "P2");
    CHECK(v2b_rows(rb, adt_mrg("A08", "P2", "", "", kBedX, "V9", "05")) == 1);   // re-keyed (a merge row): no new visit in the bed
    CHECK(u8(rb.outputs().visit_to_bed, "change", 2) == 3);
    CHECK(rb.report().adt_placements == 1);
  }
  SECTION("F4: a survivor with a placeholder placement of its own keeps it; the moved one ends") {
    detail::AdtState st;
    SessionReport::V2b c;
    const auto obs = [&](const char* p, const char* b) {
      detail::AdtState::Obs o;
      o.patient = p;
      o.bed = {b, "H", "U", b, b};
      st.mark();
      st.observe(o, c);
      st.commit();
    };
    obs("P1", "X1");
    obs("P2", "Y1");
    st.mark();
    const auto rows = st.move_account("P1", "", "P2", "", c);
    REQUIRE(rows.size() == 2);   // frugal: verifies ISS-509  the moved placement's end row (old ids), then the merge row
    CHECK(rows[0].change == detail::AdtState::Change::end_inferred);
    CHECK(rows[0].patient == "P1");
    CHECK(rows[0].prior_bed_raw == "X1");
    CHECK(rows[1].change == detail::AdtState::Change::merge);
    CHECK(rows[1].patient == "P2");
    CHECK_FALSE(rows[1].has_prior_bed);
    CHECK(*rows[1].bed.raw == "Y1");
    st.commit();
    CHECK(c.merge_conflict == 1);
    CHECK(st.placements() == 1);
  }
}

// ISS-501 F1 (owner 2026-11-23): the bed cache is keyed on the recipe input text and the message's separators: the same text under
// other separators (or another recipe input) is another entry and gives the bed of its own recipe result; the same text and
// separators are one entry.
// frugal: verifies ISS-501
TEST_CASE("adt state: the bed cache key is the recipe input text plus the separators", "[bed_rows][iss501]") {
  detail::AdtState st;
  SessionReport::V2b c;
  using BV = detail::AdtState::BedView;
  const auto obs = [&](const char* p, const BV& b) {
    detail::AdtState::Obs o;
    o.patient = p;
    o.bed = b;
    st.mark();
    const std::size_t n = st.observe(o, c).size();
    st.commit();
    return n;
  };
  const BV caret{"H^U^B1", "H", "U", "B1", "H^U^B1"};
  BV star = caret;   // the same text under the component separator '*': the recipe gives one component
  star.seps = {'|', '*', '~', '\\', '&'};
  star.hospital = "H^U^B1", star.unit = "", star.id = "";
  CHECK(obs("P1", caret) == 1);
  CHECK(obs("P2", star) == 1);   // another bed: nobody displaced
  CHECK(st.bed_cache_size() == 2);
  CHECK(c.displaced == 0);
  CHECK(obs("P3", caret) == 2);   // the same text and separators: P1's bed (one cache entry)
  CHECK(st.bed_cache_size() == 2);
  CHECK(c.displaced == 1);
  BV moved = caret;   // a profile slot that moves the recipe input to another field: same PV1-3 text, another input
  moved.input = "H2^U^B1", moved.hospital = "H2";
  CHECK(obs("P4", moved) == 1);
  CHECK(st.bed_cache_size() == 3);
  CHECK(c.displaced == 1);
}

// ISS-501 (owner 2026-11-24, X7): an identity is MurmurHash3_x64_128 of the ID text under the kind's seed, the same in every state
// and on every platform (fixed vectors; the reference "foo" vector checks the hash itself); the slot is per state.
// frugal: verifies ISS-501
TEST_CASE("adt state: an ID's identity is a fixed hash, the same in two states; its slot is per state", "[bed_rows][iss501]") {
  using detail::K128;
  using detail::KeyKind;
  CHECK(detail::murmur3_128("foo", 3, 0) == K128{0xe271865701f54561ULL, 0x7eaf87e42bba7d87ULL});   // reference MurmurHash3_x64_128
  const K128 mrn7{0x85c517140fb27809ULL, 0x0d64027bbe54798aULL};
  CHECK(detail::key_of(KeyKind::patient, "MRN7") == mrn7);
  CHECK(detail::key_of(KeyKind::visit, "V1234567890123456789") == K128{0xaddb58619d4eb4bfULL, 0x6cbf179128385e74ULL});   // 2 blocks + tail
  CHECK_FALSE(detail::key_of(KeyKind::visit, "MRN7") == mrn7);   // the kind is in the seed
  SessionReport::V2b c;
  const auto obs = [&](detail::AdtState& st, const char* p, const char* b) {
    detail::AdtState::Obs o;
    o.patient = p;
    o.bed = {b, "H", "U", b, b};
    st.mark();
    st.observe(o, c);
    st.commit();
  };
  detail::AdtState a, b;
  obs(a, "MRN7", "X1");
  obs(b, "MRN1", "X1"), obs(b, "MRN2", "X2"), obs(b, "MRN7", "X3");
  CHECK(AdtStateTest::ident(a, KeyKind::patient, "MRN7") == mrn7);
  CHECK(AdtStateTest::ident(b, KeyKind::patient, "MRN7") == mrn7);
  CHECK(AdtStateTest::slot(a, KeyKind::patient, "MRN7") != AdtStateTest::slot(b, KeyKind::patient, "MRN7"));
}

// ISS-501: a freed slot goes on its kind's free list and the next new entity of that kind takes it; its identity is the hash of its
// own first ID; the rows carry the new ID; the freed ID is unknown again and gets another slot.
// frugal: verifies ISS-501
TEST_CASE("adt state: a freed slot is reused by the next new entity of its kind; rows stay correct", "[bed_rows][iss501]") {
  using detail::KeyKind;
  detail::AdtState st;
  SessionReport::V2b c;
  const auto obs = [&](const char* p, const char* b) {
    detail::AdtState::Obs o;
    o.patient = p;
    o.bed = {b, "H", "U", b, b};
    st.mark();
    std::vector<std::pair<string, int>> rows;
    for (const auto& r : st.observe(o, c)) rows.emplace_back(string(r.patient), static_cast<int>(r.change));
    st.commit();
    return rows;
  };
  CHECK(obs("P1", "X1").size() == 1);
  detail::AdtState::Obs e;
  e.patient = "P1";
  st.mark();
  CHECK(st.end(e, c).size() == 1);
  st.commit();
  const long s1 = AdtStateTest::slot(st, KeyKind::patient, "P1");
  REQUIRE(s1 >= 0);
  CHECK(AdtStateTest::free_patient(st, "P1"));
  CHECK(AdtStateTest::slot(st, KeyKind::patient, "P1") == -1);
  CHECK(st.patient("P1") == "P1");   // unknown again
  const auto r2 = obs("P2", "X1");
  REQUIRE(r2.size() == 1);
  CHECK(r2[0] == std::pair<string, int>("P2", 0));
  CHECK(AdtStateTest::slot(st, KeyKind::patient, "P2") == s1);   // the freed slot
  CHECK(AdtStateTest::ident(st, KeyKind::patient, "P2") == detail::key_of(KeyKind::patient, "P2"));
  const auto r1 = obs("P1", "X2");
  REQUIRE(r1.size() == 1);
  CHECK(r1[0] == std::pair<string, int>("P1", 0));
  CHECK(AdtStateTest::slot(st, KeyKind::patient, "P1") != s1);
  CHECK(st.placements() == 2);
  CHECK_FALSE(AdtStateTest::free_patient(st, "P2"));   // placed: kept
}

// ISS-501: two ID texts whose hashes meet in the name table are two names (the second takes the next table slot), each its own entity.
// frugal: verifies ISS-501
TEST_CASE("adt state: a hash collision in the name table keeps both names", "[bed_rows][iss501]") {
  using detail::KeyKind;
  detail::AdtState st;
  SessionReport::V2b c;
  AdtStateTest::plant(st, KeyKind::patient, "PX", "P2");   // "PX" holds P2's table slot
  const auto obs = [&](const char* p, const char* b) {
    detail::AdtState::Obs o;
    o.patient = p;
    o.bed = {b, "H", "U", b, b};
    st.mark();
    std::vector<string> rows;
    for (const auto& r : st.observe(o, c)) rows.emplace_back(r.patient);
    st.commit();
    return rows;
  };
  CHECK(obs("P2", "X1") == std::vector<string>{"P2"});
  CHECK(AdtStateTest::collisions(st) == 1);
  CHECK(obs("P2", "X1").empty());   // found again past the collision: unchanged
  CHECK(AdtStateTest::collisions(st) == 1);
  const detail::AdtState::Name* planted = AdtStateTest::name_at(st, KeyKind::patient, "P2");
  REQUIRE(planted);
  CHECK(planted->text == "PX");   // both names kept
  CHECK(AdtStateTest::slot(st, KeyKind::patient, "P2") >= 0);
  CHECK(AdtStateTest::ident(st, KeyKind::patient, "P2") == detail::key_of(KeyKind::patient, "P2"));
  CHECK(st.patient("P2") == "P2");
}

// ISS-505 (no-change shortcut): a message that changes nothing may skip the name tables only when the bed's occupant carries the sent
// patient and visit IDs as its surviving IDs; an old ID after a merge, a new visit or another patient takes the full path.
// frugal: verifies ISS-505
TEST_CASE("adt state: the no-change shortcut never hides a merge, an ID change or a new visit", "[bed_rows][iss505]") {
  detail::AdtState st;
  SessionReport::V2b c;
  const auto obs = [&](const char* p, const char* v) {
    detail::AdtState::Obs o;
    o.patient = p;
    o.visit = v;
    o.bed = {kBedX, "EUH", "4TN", "T434-01", kBedX};
    st.mark();
    const std::size_t n = st.observe(o, c).size();
    st.commit();
    return n;
  };
  const auto shortcut = [&] { return AdtStateTest::stats(st).shortcut; };
  CHECK(obs("P1", "V1") == 1);
  CHECK(obs("P1", "V1") == 0);   // shortcut
  CHECK(shortcut() == 1);
  st.mark();
  CHECK(st.merge_patient("P1", "P2", c).size() == 1);
  st.commit();
  CHECK(obs("P1", "V1") == 0);   // the old ID: full path (unchanged)
  CHECK(shortcut() == 1);
  CHECK(obs("P2", "V1") == 0);   // shortcut
  CHECK(obs("P2", "V2") == 2);   // a new visit in the bed: the old visit ends, the new one starts
  CHECK(shortcut() == 2);
  st.mark();
  CHECK(st.merge_visit("V2", "V3", c).size() == 1);
  st.commit();
  CHECK(obs("P2", "V2") == 0);   // the old visit ID: full path (unchanged)
  CHECK(shortcut() == 2);
  CHECK(obs("P2", "") == 0);     // no visit ID: shortcut
  CHECK(obs("P3", "") == 2);     // another patient: displacement
  CHECK(c.displaced == 2);
  CHECK(shortcut() == 3);
}

namespace {
// ISS-505: the shortcut's test hook for the states built in its scope (a Session's state takes it at construction)
struct NoShortcut {
  NoShortcut() { detail::adt_shortcut_default = false; }
  ~NoShortcut() { detail::adt_shortcut_default = true; }
  NoShortcut(const NoShortcut&) = delete;
  NoShortcut& operator=(const NoShortcut&) = delete;
};
// the visit_to_bed rows (canonical JSON) and the counters of a message list, with or without the shortcut; the sweep mode (ISS-515)
string v2b_run(const std::shared_ptr<const Site>& site, const std::vector<string>& msgs, bool shortcut,
               SweepMode sweep = SweepMode::doubled) {
  std::optional<NoShortcut> off;
  if (!shortcut) off.emplace();
  const SweepHook sw(sweep);
  Session rb(site);
  for (const string& m : msgs) rb.add(m);
  string s;
  write_canonical(rb.outputs().visit_to_bed, s);
  const auto& p = rb.report().visit_to_bed;
  for (const std::uint64_t v : {p.obs, p.rows, p.unchanged, p.stale, p.displaced, p.merge_conflict}) s += " " + std::to_string(v);
  return s;
}
// ISS-525: message lists whose rows depended on sweep timing (review F-I2, F-I3); also run by the [adt_corpus] sweep-mode test
std::vector<std::vector<string>> sweep_timing_cases() {
  return {
      // F-I2: P1 seen and discharged (a single entity the sweep drops), visit V open under P2, an A03 with PID-3 P1 and visit V
      {adt_mrg("A01", "P1", "", "", kBedX, "V0", "01"), adt_mrg("A03", "P1", "", "", kBedX, "V0", "02"),
       adt_mrg("A01", "P2", "", "", kBedY, "V", "03"), adt_mrg("A01", "P3", "", "", kBedZ, "V3", "04"),
       adt_mrg("A03", "P1", "", "", kBedY, "V", "05")},
      // F-I3: visit ACC1 (from PID-18) discharged and dropped; account merge ACC1 -> ACC2; the patient back as ACC2; a late ACC1
      {adt_mrg("A01", "P1", "ACC1", "", kBedX, "", "01"), adt_mrg("A03", "P1", "ACC1", "", kBedX, "", "02"),
       adt_mrg("A01", "P9", "ACC9", "", kBedZ, "", "03"), adt_mrg("A41", "P1", "ACC2", "P1^^^^MR||ACC1", "", "", "04"),
       adt_mrg("A01", "P1", "ACC2", "", kBedY, "", "05"), adt_mrg("A08", "P1", "ACC1", "", kBedY, "", "06")},
  };
}
}  // namespace

// ISS-505: the rows and counters are the same with and without the shortcut (merges, repeats, visit changes, displacement)
// frugal: verifies ISS-505
TEST_CASE("adt state: rows are the same with and without the no-change shortcut", "[bed_rows][iss505]") {
  const std::vector<string> msgs = {
      adt_mrg("A01", "P1", "ACC1", "", kBedX, "V1", "01"), adt_mrg("A08", "P1", "ACC1", "", kBedX, "V1", "02"),
      adt_mrg("A40", "P2", "", "P1^^^^MR", "", "", "03"), adt_mrg("A08", "P1", "ACC1", "", kBedX, "V1", "04"),
      adt_mrg("A08", "P2", "ACC1", "", kBedX, "V1", "05"), adt_mrg("A08", "P2", "ACC1", "", kBedX, "V2", "06"),
      adt_mrg("A42", "P2", "", "P2^^^^MR||||V2", "", "V3", "07"), adt_mrg("A08", "P2", "", "", kBedX, "V2", "08"),
      adt_msg("A08", "P2", kBedX, "09"), adt_msg("A01", "P3", kBedX, "10"), adt_msg("A08", "P3", kBedX, "11"),
      adt_mrg("A41", "P3", "ACC2", "P3^^^^MR||ACC1", "", "", "12"), adt_mrg("A08", "P3", "ACC2", "", kBedY, "", "13")};
  const auto site = emory();
  CHECK(v2b_run(site, msgs, false) == v2b_run(site, msgs, true));
}

// ISS-505: the same over the 9 corpus files (eval/benches/data; skipped when none is present). Slow: hidden, ctest core:adt_corpus_rows.
// frugal: verifies ISS-505
TEST_CASE("adt state: corpus rows are the same with and without the no-change shortcut", "[.][adt_corpus][iss505]") {
  const auto site = emory();
  std::size_t n = 0;
  for (const char* set : {"synth", "synth_stays", "synth_visits"})
    for (const char* corpus : {"vitals", "adt", "mixed"}) {
      const string file = HL7CORE_SRC_PATH_("/eval/benches/data/") + set + "/" + corpus + ".hl7";
      if (!std::ifstream(file).good()) continue;
      INFO(file);
      const string text = golden::slurp(file);
      std::vector<string> msgs;
      RecordSplitter sp(text);
      for (std::string_view r; sp.next(r);) msgs.emplace_back(r);
      CHECK(v2b_run(site, msgs, false) == v2b_run(site, msgs, true));
      ++n;
    }
  if (n == 0) SKIP("no corpus present");
}

// ISS-515: the 9 corpus files give the same rows and counters with no sweep, with the sweep (the default) and with a sweep before
// every message; after each file (default sweep) the table sizes are printed and the name table is bounded: at most the sweep growth
// (ISS-564: 4) times what a sweep keeps (pinned and group names) plus one message's names. Slow: hidden, ctest core:adt_corpus_rows.
// frugal: verifies ISS-515
TEST_CASE("adt state: corpus rows are the same with no sweep, the sweep and a sweep before every message", "[.][adt_corpus][iss515]") {
  const auto site = emory();
  for (const auto& msgs : sweep_timing_cases()) {   // frugal: verifies ISS-525
    const string off = v2b_run(site, msgs, true, SweepMode::off);
    CHECK(v2b_run(site, msgs, true, SweepMode::doubled) == off);
    CHECK(v2b_run(site, msgs, true, SweepMode::always) == off);
  }
  std::size_t n = 0;
  for (const char* set : {"synth", "synth_stays", "synth_visits"})
    for (const char* corpus : {"vitals", "adt", "mixed"}) {
      const string file = HL7CORE_SRC_PATH_("/eval/benches/data/") + set + "/" + corpus + ".hl7";
      if (!std::ifstream(file).good()) continue;
      INFO(file);
      const string text = golden::slurp(file);
      std::vector<string> msgs;
      RecordSplitter sp(text);
      for (std::string_view r; sp.next(r);) msgs.emplace_back(r);
      const string off = v2b_run(site, msgs, true, SweepMode::off);
      CHECK(v2b_run(site, msgs, true, SweepMode::doubled) == off);
      CHECK(v2b_run(site, msgs, true, SweepMode::always) == off);
      Session rb(site);
      for (const string& m : msgs) rb.add(m);
      auto& st = const_cast<detail::AdtState&>(detail::adt_state_of(rb));   // the session ends here: a test-only sweep
      const string sz = AdtStateTest::sizes(st);
      const std::size_t names = AdtStateTest::names(st);
      AdtStateTest::sweep(st);
      const std::size_t kept = AdtStateTest::names(st);
      std::printf("sweep %s/%s: %s; kept by a sweep now %zu\n", set, corpus, sz.c_str(), kept);
      // 16: more than one message's names (patient, visit, account, raw location; a merge's two). frugal: ISS-564  growth 4 (was 2)
      CHECK(names <= AdtStateTest::kSweepGrowth * kept + 16);
      ++n;
    }
  if (n == 0) SKIP("no corpus present");
}

// ISS-515: a single entity the sweep dropped and seen again gives the rows it would have given if kept (a new message for it, a late
// merge naming it as the prior ID, an A03 for a visit closed long ago); a group survives every sweep, and a late message naming its
// prior ID still resolves to the surviving ID.
// frugal: verifies ISS-515
TEST_CASE("adt state: rows are the same when the sweep drops single entities and keeps groups", "[bed_rows][iss515]") {
  const std::vector<string> msgs = {
      adt_mrg("A01", "P1", "ACC1", "", kBedX, "V1", "01"), adt_mrg("A03", "P1", "ACC1", "", kBedX, "V1", "02"),
      adt_mrg("A01", "P2", "ACC2", "", kBedY, "V2", "03"),   // P1, V1, ACC1, kBedX's text: unpinned, dropped by a sweep
      adt_mrg("A01", "P1", "ACC1", "", kBedX, "V1", "04"),   // seen again: a start row
      adt_mrg("A03", "P1", "ACC1", "", kBedX, "V1", "05"),
      adt_mrg("A03", "P1", "ACC1", "", kBedX, "V1", "06"),   // a visit closed long ago: unchanged
      adt_mrg("A40", "P3", "", "P1^^^^MR", "", "", "07"),    // a late merge naming a dropped ID as the prior: a group {P1, P3}
      adt_mrg("A01", "P1", "ACC1", "", kBedZ, "V3", "08"),   // the prior ID: rows carry P3
      adt_mrg("A42", "P2", "", "P2^^^^MR||||V2", "", "V4", "09"),   // a visit group {V2, V4}
      adt_mrg("A03", "P3", "", "", kBedZ, "V3", "10"),
      adt_mrg("A08", "P2", "ACC2", "", kBedY, "V2", "11"),   // the prior visit ID resolves to V4: unchanged
      adt_mrg("A41", "P2", "ACC9", "P2^^^^MR||ACC2", "", "", "12"),
      adt_mrg("A08", "P2", "ACC2", "", kBedX, "V4", "13"),
      adt_msg("A01", "P5", kBedY, "14"), adt_msg("A03", "P5", kBedY, "15"),   // a placeholder visit, dropped with P5
      adt_msg("A01", "P5", kBedZ, "16"), adt_mrg("A01", "P1", "", "", kBedY, "", "17")};
  const auto site = emory();
  const string off = v2b_run(site, msgs, true, SweepMode::off);
  CHECK(v2b_run(site, msgs, true, SweepMode::doubled) == off);
  CHECK(v2b_run(site, msgs, true, SweepMode::always) == off);
  CHECK(v2b_run(site, msgs, false, SweepMode::always) == off);
}

// REQ-084: the name table's node pool: a freed node is the next new node; a map over it reuses an erased name's node; release()
// after the last node is gone leaves the pool empty and usable
// frugal: verifies REQ-084
TEST_CASE("adt state: the name node pool reuses a freed node", "[bed_rows][req084]") {
  detail::NodePool pool;
  void* a = pool.get(64);
  void* b = pool.get(64);
  CHECK(a != b);
  pool.put(a, 64);
  CHECK(pool.get(64) == a);   // the freed node first
  void* other = pool.get(24);   // another size: operator new, given back with operator delete
  CHECK(other != nullptr);
  pool.put(other, 24);
  pool.put(a, 64), pool.put(b, 64);
  pool.release();
  CHECK(pool.get(64) != nullptr);   // a new chunk after release
  pool.release();
  using Map = std::unordered_map<int, std::string, std::hash<int>, std::equal_to<int>, detail::PoolAlloc<std::pair<const int, std::string>>>;
  detail::NodePool np;
  Map m{Map::allocator_type(&np)};
  for (int i = 0; i < 100; ++i) m.emplace(i, std::to_string(i));
  const std::string* p7 = &m.at(7);
  m.erase(7);
  CHECK(&m.emplace(1000, "x").first->second == p7);   // the erased name's node
  m.clear();
  np.release();
}

// ISS-515 (P3): a merge leaves the merged-away key empty (remap); the sweep frees it, the group stays, and a later message for the
// prior ID gives the surviving ID's rows.
// frugal: verifies ISS-515
TEST_CASE("adt state: the sweep frees the key a merge emptied and keeps the group (P3)", "[bed_rows][iss515]") {
  using detail::KeyKind;
  const SweepHook manual(SweepMode::off);
  detail::AdtState st;
  SessionReport::V2b c;
  st.mark();
  CHECK(st.merge_patient("A", "B", c).empty());   // neither placed: no row
  st.commit();
  CHECK(AdtStateTest::keys(st, KeyKind::patient) == 2);   // B's, and A's emptied by the merge
  AdtStateTest::sweep(st);
  CHECK(AdtStateTest::keys(st, KeyKind::patient) == 1);   // the group {A, B}
  CHECK(AdtStateTest::names(st) == 2);
  detail::AdtState::Obs o;
  o.patient = "A";
  o.bed = {"X1", "H", "U", "X1", "X1"};
  st.mark();
  std::vector<string> rows;
  for (const auto& r : st.observe(o, c)) rows.emplace_back(r.patient);
  st.commit();
  CHECK(rows == std::vector<string>{"B"});
  st.mark();
  CHECK(st.end(o, c).size() == 1);
  st.commit();
  AdtStateTest::sweep(st);   // unplaced again: the group stays, the raw location text goes
  CHECK(AdtStateTest::keys(st, KeyKind::patient) == 1);
  CHECK(AdtStateTest::names(st) == 2);
  CHECK(st.patient("A") == "B");
}

// ISS-515 (P2): a collision chain has no tombstone; the sweep keeps a name that is not in its own hash slot or whose next slot is
// taken, so a name past a collision is never hidden.
// frugal: verifies ISS-515
TEST_CASE("adt state: the sweep keeps both names of a collision chain (P2)", "[bed_rows][iss515]") {
  using detail::KeyKind;
  const SweepHook manual(SweepMode::off);
  detail::AdtState st;
  SessionReport::V2b c;
  AdtStateTest::plant(st, KeyKind::patient, "PX", "P2");   // "PX" holds P2's table slot: P2 takes the next one
  const auto visit = [&](const char* p, const char* b) {
    detail::AdtState::Obs o;
    o.patient = p;
    o.bed = {b, "H", "U", b, b};
    st.mark();
    const std::size_t n = st.observe(o, c).size();
    st.commit();
    st.mark();
    st.end(o, c);
    st.commit();
    return n;
  };
  CHECK(visit("P2", "X1") == 1);
  CHECK(visit("P3", "X2") == 1);   // a plain single entity
  const long s2 = AdtStateTest::slot(st, KeyKind::patient, "P2");
  REQUIRE(s2 >= 0);
  AdtStateTest::sweep(st);
  CHECK(AdtStateTest::slot(st, KeyKind::patient, "P3") == -1);   // dropped: the sweep ran
  const detail::AdtState::Name* planted = AdtStateTest::name_at(st, KeyKind::patient, "P2");
  REQUIRE(planted);
  CHECK(planted->text == "PX");
  CHECK(AdtStateTest::slot(st, KeyKind::patient, "P2") == s2);   // still found past the collision
  CHECK(visit("P2", "X1") == 1);
  CHECK(AdtStateTest::slot(st, KeyKind::patient, "P2") == s2);   // the same entity, not a second one
  CHECK(AdtStateTest::keys(st, KeyKind::patient) == 2);
  CHECK(AdtStateTest::collisions(st) == 1);
}

// ISS-515 (X6): on a stream of new patients (constant displacement; every other one with a new visit and account, the rest under a
// placeholder visit) the slot vectors and the name table stay bounded: dropped slots and placeholder memos are reused.
// frugal: verifies ISS-515
TEST_CASE("adt state: slot vectors and the name table stay bounded on a stream of new patients", "[bed_rows][iss515]") {
  using detail::KeyKind;
  const SweepHook sw(SweepMode::doubled);
  detail::AdtState st;
  SessionReport::V2b c;
  char p[16], v[16], a[16];
  detail::AdtState::Obs o;
  for (int i = 0; i < 20000; ++i) {
    std::snprintf(p, sizeof p, "P%07d", i), std::snprintf(v, sizeof v, "V%07d", i), std::snprintf(a, sizeof a, "A%07d", i);
    o = {};
    o.patient = p;
    if (i % 2) o.visit = v, o.account = a;
    o.bed = {kBedX, "EUH", "4TN", "T434-01", kBedX};
    o.time = i;
    st.mark();
    REQUIRE(st.observe(o, c).size() == (i ? 2u : 1u));   // the occupant's end row, the new patient's start row
    st.commit();
  }
  INFO(AdtStateTest::sizes(st));
  CHECK(AdtStateTest::stats(st).sweeps > 5);
  CHECK(AdtStateTest::names(st) <= 16);
  for (const KeyKind k : {KeyKind::patient, KeyKind::visit, KeyKind::account}) CHECK(AdtStateTest::slots(st, k) <= 16);
  st.mark();
  CHECK(st.end(o, c).size() == 1);
  st.commit();
  AdtStateTest::sweep(st);
  CHECK(AdtStateTest::names(st) == 0);
  for (const KeyKind k : {KeyKind::patient, KeyKind::visit, KeyKind::account}) CHECK(AdtStateTest::keys(st, k) == 0);
}

// ISS-476 (owner 2026-11-22): the worst case, constant displacement (every observation a new patient in the same bed: an end row and a
// start row), keeps working and allocates nothing in the ADT state once its pools are warm.
// frugal: verifies ISS-476
// frugal: verifies ISS-504
TEST_CASE("adt state: constant displacement gives end and start rows and allocates nothing when warm", "[bed_rows][iss476][iss504]") {
  const SweepHook no_sweep(SweepMode::off);   // ISS-515: a swept ID seen again is a new name (allocates); its own test below
  detail::AdtState st;
  SessionReport::V2b c;
  const auto obs = [&](int i) {
    char id[16];
    std::snprintf(id, sizeof id, "P%07d", i % 200);   // known IDs (a new ID is a new name: the name table grows)
    detail::AdtState::Obs o;
    o.patient = id;
    o.bed = {kBedX, "EUH", "4TN", "T434-01", kBedX};
    o.time = i;
    st.mark();
    const std::size_t n = st.observe(o, c).size();
    st.commit();
    return n;
  };
  CHECK(obs(0) == 1);
  for (int i = 1; i < 200; ++i) REQUIRE(obs(i) == 2);   // the occupant's end row, the new patient's start row
  const std::uint64_t before = test_alloc_count();
  for (int i = 200; i < 1200; ++i) REQUIRE(obs(i) == 2);
  CHECK(test_alloc_count() - before == 0);
  CHECK(c.displaced == 1199);
  CHECK(st.placements() == 1);
}

// ISS-476 (3.4, ISS-465): reset_adt_state clears the state; take, reset_stream and reset_report keep it; a throwing message leaves it.
// frugal: verifies ISS-476
TEST_CASE("visit_to_bed: the ADT state across resets and a throwing message", "[bed_rows][iss476][iss465]") {
  Session rb(emory());
  const string a01 = adt_msg("A01", "MRN7", kBedX);
  CHECK(v2b_rows(rb, a01) == 1);
  CHECK(rb.report().adt_placements == 1);
  rb.take();
  rb.reset_stream();
  rb.reset_report();
  CHECK(rb.report().adt_placements == 1);   // a gauge: the state is kept
  CHECK(v2b_rows(rb, a01) == 0);
  rb.reset_adt_state();
  CHECK(rb.report().adt_placements == 0);
  CHECK(v2b_rows(rb, a01) == 1);
  // a message that throws (a failed allocation at each point it reaches) leaves the state as before: added again it gives the rows
  // of a session that never saw the failure
  const string m0 = adt_msg("A01", "MRN8", kBedY), m1 = adt_msg("A01", "MRN7", kBedX), m2 = adt_msg("A02", "MRN7", kBedY, "04");
  Session ref(emory());
  for (const string* m : {&m0, &m1, &m2}) ref.add(*m);
  const string want = canon_of(ref.outputs());
  std::size_t thrown = 0;
  for (std::int64_t k = 0;; ++k) {
    Session s(emory());
    s.add(m0), s.add(m1);
    const string before = canon_of(s.outputs());
    bool threw = false;
    test_fail_alloc_after(k);
    try {
      s.add(m2);
    } catch (const std::bad_alloc&) {
      threw = true;
    }
    const std::int64_t left = test_fail_alloc_left();
    test_fail_alloc_after(-1);
    if (left >= 0) break;
    if (!threw) continue;
    ++thrown;
    INFO("failed allocation " << k);
    CHECK(canon_of(s.outputs()) == before);
    CHECK(s.report().adt_placements == 2);
    REQUIRE(v2b_rows(s, m2) == 2);   // MRN8 displaced, MRN7 moved: the state was as before the failure
    CHECK(canon_of(s.outputs()) == want);
  }
  CHECK(thrown > 0);
}

namespace {
// ISS-504: the report counters a failed message must leave as they were (gauges included)
string report_of(const SessionReport& r) {
  string s = std::to_string(r.messages) + " " + std::to_string(r.bad_utf8) + " " + std::to_string(r.adt_placements) + " " +
             std::to_string(r.adt_aliases) + " |";
  for (const std::uint64_t e : r.errors) s += " " + std::to_string(e);
  const auto& c = r.visit_to_bed;
  s += " |";
  for (const std::uint64_t v : {c.obs, c.null_pid, c.null_time, c.dropped_no_pid, c.pid_conflict, c.rows, c.unchanged, c.stale, c.displaced,
                                c.merge_conflict})
    s += " " + std::to_string(v);
  return s;
}
}  // namespace

// ISS-504 (ISS-465 rule): a message that fails at any point after its first ADT state change (every allocation it makes, one at a
// time) leaves the rows, the counters and the state as before; the state is checked by the message added again and then probes that
// show every bed's occupant (a new patient in each bed: the end rows) and every patient's entry (A03: the end rows) and aliases.
// frugal: verifies ISS-504
// frugal: verifies ISS-465
TEST_CASE("visit_to_bed: a message failing after its ADT state change leaves state, rows and counters as before",
          "[bed_rows][iss504][iss465]") {
  const string kBedW = "EUH-4TN-T437";
  struct Case {
    const char* name;
    std::vector<string> prefix;
    string msg;
  };
  const string a17 = msh("ADT^A17", "2.6", "20240102040000-0500") + "EVN|A17|20240102040000-0500\rPID|1||MRN7^^^^MR\rPV1|1|I|" + kBedY +
                     "\rPID|1||MRN8^^^^MR\rPV1|1|I|" + kBedX + "\r";
  const string two_evn = msh("ADT^A01", "2.6", "20240102050000-0500") + "EVN|A01|20240102050000-0500\rPID|1||MRN9^^^^MR\rPV1|1|I|" + kBedX +
                         "\rEVN|A02|20240102050100-0500\rPID|1||MRN7^^^^MR\rPV1|1|I|" + kBedZ + "\r";
  const string oru = msh("ORU^R01", "2.6") + "PID|1||MRN7^^^^MR\rPV1|1|I|" + kBedX + "\r" + vitals_obr() +
                     "OBX|1|ST|3426^MRN^CAPSULE||OBXMRN\rOBX|2|NM|1^HR^MDC||72\r";
  const std::vector<Case> cases = {
      {"displacement and move", {adt_msg("A01", "MRN8", kBedY), adt_msg("A01", "MRN7", kBedX)}, adt_msg("A02", "MRN7", kBedY, "04")},
      {"A17 swap", {adt_msg("A01", "MRN7", kBedX), adt_msg("A01", "MRN8", kBedY)}, a17},
      {"two EVN blocks, each a change", {adt_msg("A01", "MRN7", kBedX), adt_msg("A01", "MRN8", kBedZ)}, two_evn},
      {"bed message: PID displaces, OBX code moves without displacing",
       {adt_msg("A01", "MRN8", kBedX), adt_msg("A01", "OBXMRN", kBedY)},
       oru},
      {"patient merge (conflict) then the pair's move",
       {adt_mrg("A01", "OLD1", "", "", kBedX, "", "03"), adt_mrg("A01", "NEW1", "", "", kBedY, "", "03")},
       adt_mrg("A40", "NEW1", "", "OLD1^^^^MR", kBedZ, "", "04")},
      {"account merge then the pair's move",
       {adt_mrg("A01", "P1", "ACC_OLD", "", kBedX, "", "03"), adt_mrg("A01", "P2", "ACC_OLD", "", kBedY, "", "03")},
       adt_mrg("A41", "P1", "ACC_NEW", "P1^^^^MR||ACC_OLD", kBedZ, "", "04")},
      {"visit merge (conflict)",
       {adt_mrg("A01", "P1", "", "", kBedX, "VOLD", "03"), adt_mrg("A01", "P1", "", "", kBedY, "VNEW", "03")},
       adt_mrg("A42", "P1", "", "P1^^^^MR||||VOLD", "", "VNEW", "04")},
      {"placeholder re-key and move", {adt_msg("A01", "MRN7", kBedX)}, adt_mrg("A02", "MRN7", "", "", kBedY, "V7", "04")},
      {"A44 account move", {adt_mrg("A01", "P1", "ACC1", "", kBedX, "", "03")}, adt_mrg("A44", "P2", "ACC1", "P1^^^^MR||ACC1", "", "", "04")},
      {"end", {adt_msg("A01", "MRN7", kBedX)}, adt_msg("A03", "MRN7", kBedX, "04")},
  };
  std::vector<string> probes;
  int i = 0;
  for (const string& bed : {kBedX, kBedY, kBedZ, kBedW}) probes.push_back(adt_msg("A01", "PROBE" + std::to_string(i++), bed, "10"));
  for (const char* p : {"MRN7", "MRN8", "MRN9", "OBXMRN", "OLD1", "NEW1", "P1", "P2"}) probes.push_back(adt_msg("A03", p, "", "11"));
  probes.push_back(adt_mrg("A01", "OLD1", "ACC_OLD", "", kBedW, "", "12"));   // an alias shows as the survivor's ID, an account alias too
  // frugal: verifies ISS-515  also with a sweep before every message (a failed allocation in the sweep skips it)
  for (const SweepMode mode : {SweepMode::doubled, SweepMode::always})
  for (const Case& tc : cases) {
    const SweepHook sw(mode);
    INFO(tc.name << (mode == SweepMode::always ? " (sweep before every message)" : ""));
    Session ref(emory());
    for (const string& m : tc.prefix) REQUIRE(ref.add(m).err == SessionErr::ok);
    REQUIRE(ref.add(tc.msg).err == SessionErr::ok);
    for (const string& m : probes) REQUIRE(ref.add(m).err == SessionErr::ok);
    const string want = canon_of(ref.outputs()), want_rep = report_of(ref.report());
    std::size_t thrown = 0;
    for (std::int64_t k = 0;; ++k) {
      Session s(emory());
      for (const string& m : tc.prefix) s.add(m);
      const string before = canon_of(s.outputs()), before_rep = report_of(s.report());
      bool threw = false;
      test_fail_alloc_after(k);
      try {
        s.add(tc.msg);
      } catch (const std::bad_alloc&) {
        threw = true;
      }
      const std::int64_t left = test_fail_alloc_left();
      test_fail_alloc_after(-1);
      if (left >= 0) break;
      if (!threw) continue;
      ++thrown;
      INFO("failed allocation " << k);
      CHECK(canon_of(s.outputs()) == before);
      CHECK(report_of(s.report()) == before_rep);
      REQUIRE(s.add(tc.msg).err == SessionErr::ok);
      for (const string& m : probes) s.add(m);
      CHECK(canon_of(s.outputs()) == want);
      CHECK(report_of(s.report()) == want_rep);
    }
    CHECK(thrown > 0);
  }
}

// ISS-504: the ADT state itself: a message's edits of every kind, rolled back (as after a later failure, or a failed allocation inside
// an edit), leave every table exactly as before (dump) and allocate nothing; the same edits committed equal a state that never failed.
// frugal: verifies ISS-504
// frugal: verifies ISS-465
TEST_CASE("adt state: roll_back after every edit kind restores the tables exactly; commit keeps them", "[bed_rows][iss504][iss465]") {
  SessionReport::V2b c;
  const auto bed = [](const char* b) {
    return detail::AdtState::BedView{b, "H", "U", b, b};
  };
  const auto obs = [&](detail::AdtState& st, const char* p, const char* b, std::int64_t t, bool displace = true) {
    detail::AdtState::Obs o;
    o.patient = p;
    o.bed = bed(b);
    o.account = "ACC";
    o.time = t;
    return st.observe(o, c, displace).size();
  };
  const auto obs_visit = [&](detail::AdtState& st, const char* p, const char* b, const char* v, std::int64_t t) {
    detail::AdtState::Obs o;
    o.patient = p;
    o.bed = bed(b);
    o.visit = v;
    o.time = t;
    return st.observe(o, c).size();
  };
  const auto setup = [&](detail::AdtState& st) {
    st.mark();
    obs(st, "P1", "rX", 1), obs(st, "P2", "rY", 1), obs(st, "P3", "rZ", 1);
    obs_visit(st, "P7", "rQ", "", 1);   // a placeholder placement
    obs_visit(st, "P8", "rR", "V8", 1), obs_visit(st, "P8", "rS", "V9", 1);
    st.merge_patient("OLD", "P3", c);
    st.commit();
  };
  using Edit = std::function<void(detail::AdtState&)>;
  const std::vector<std::pair<const char*, Edit>> edits = {
      {"displacement", [&](detail::AdtState& st) { obs(st, "P4", "rX", 2); }},
      {"move into an occupied bed", [&](detail::AdtState& st) { obs(st, "P1", "rY", 2); }},
      {"move into a free bed", [&](detail::AdtState& st) { obs(st, "P1", "rW", 2); }},
      {"no displacement (bed taken over)", [&](detail::AdtState& st) { obs(st, "P1", "rY", 2, false); }},
      {"end", [&](detail::AdtState& st) {
         detail::AdtState::Obs o;
         o.patient = "P2";
         st.end(o, c);
       }},
      {"swap and reindex", [&](detail::AdtState& st) {
         obs(st, "P1", "rY", 2, false), obs(st, "P2", "rX", 2, false), st.reindex("P1"), st.reindex("P2");
       }},
      {"placeholder re-key", [&](detail::AdtState& st) { obs_visit(st, "P7", "rQ", "V7", 2); }},
      {"patient merge", [&](detail::AdtState& st) { st.merge_patient("P1", "P5", c); }},
      {"merge conflict", [&](detail::AdtState& st) { st.merge_patient("P1", "P2", c); }},
      {"account and visit merges", [&](detail::AdtState& st) { st.merge_account("ACC", "ACC2"), st.merge_visit("V", "V2", c); }},
      {"visit merge conflict", [&](detail::AdtState& st) { st.merge_visit("V8", "V9", c); }},
      {"account move", [&](detail::AdtState& st) { st.move_account("P1", "ACC", "P6", "ACC6", c); }},
      {"many edits", [&](detail::AdtState& st) {
         obs(st, "P4", "rX", 2), obs(st, "P4", "rY", 3), obs(st, "OLD", "rW", 3), st.merge_patient("P2", "P4", c), obs(st, "P1", "rZ", 4);
       }},
  };
  const auto dump = [](const detail::AdtState& s) { return AdtStateTest::dump(s); };
  // frugal: verifies ISS-515  also with a sweep before every message: the dump (entity view) is the same, roll_back allocates nothing
  for (const SweepMode mode : {SweepMode::doubled, SweepMode::always})
  for (const auto& [name, edit] : edits) {
    const SweepHook sw(mode);
    INFO(name << (mode == SweepMode::always ? " (sweep before every message)" : ""));
    detail::AdtState ref;
    setup(ref);
    ref.mark();
    edit(ref);
    ref.commit();
    const string want = dump(ref);
    detail::AdtState st;
    setup(st);
    const string before = dump(st);
    st.mark();
    edit(st);
    std::uint64_t a0 = test_alloc_count();
    st.roll_back();   // a later step of the message failed
    CHECK(test_alloc_count() - a0 == 0);   // roll_back never allocates
    CHECK(dump(st) == before);
    for (std::int64_t k = 0;; ++k) {   // a failed allocation inside the edits (none once the pools are warm)
      st.mark();
      test_fail_alloc_after(k);
      try {
        edit(st);
      } catch (const std::bad_alloc&) {
      }
      const std::int64_t left = test_fail_alloc_left();
      test_fail_alloc_after(-1);
      a0 = test_alloc_count();
      st.roll_back();
      CHECK(test_alloc_count() - a0 == 0);
      INFO("failed allocation " << k);
      CHECK(dump(st) == before);
      if (left >= 0) break;
    }
    st.mark();
    edit(st);
    CHECK(AdtStateTest::commit_counted(st) == 0);   // commit never allocates
    CHECK(dump(st) == want);
  }
}

// ISS-499: the time debug sink is a user callback run at the message's end (take_counts); a throw there rolls the message back too
// frugal: verifies ISS-499
TEST_CASE("a throwing time debug sink leaves rows, counters (time counts) and ADT state as before the message", "[bed_rows][iss499][iss465]") {
  struct Sink {
    int lines = 0;
    bool fail = false;
  };
  static const auto sink = [](void* u, const char*) {
    auto& s = *static_cast<Sink*>(u);
    ++s.lines;
    if (s.fail) throw std::runtime_error("sink");
  };
  const auto counters = [](const Session& rb) {
    std::map<string, std::int64_t> c;
    for_each_counter(rb.report(), rb.site(), [&c](const char* g, std::string_view k, std::int64_t v) { c[string(g) + "." + string(k)] = v; });
    return c;
  };
  // no MSH-7, OBR-7 and OBX-14 at 2020-11-01 01:03 (inside the New York fold), first seen from this sender: counted fold anomalies
  const string m0 = adt_msg("A01", "MRN8", kBedY);
  const string fold = string("MSH|^~\\&|Y|FAC|R|R|||ORU^R01|C9|P|2.6\r") + kPid + kPv1 +
                      "OBR|1||X|182777000^monitoring of patient^SCT|||202011010103|" + string(13, '|') + "DEV_1\r" +
                      "OBX|1|NM|147842^MDC_ECG_HEART_RATE^MDC||72|bpm||||||||202011010103\r";
  Sink ref_sink;
  Session ref(emory());
  ref.set_debug_log(+sink, &ref_sink);
  ref.add(m0);
  const auto before_ref = counters(ref);
  ref.add(fold);
  REQUIRE(ref_sink.lines > 0);   // the message does reach the sink
  REQUIRE(counters(ref) != before_ref);

  Sink sk;
  Session s(emory());
  s.set_debug_log(+sink, &sk);
  s.add(m0);
  const string before = canon_of(s.outputs());
  const auto before_counts = counters(s);
  const std::uint64_t patients = s.report().adt_placements;
  const auto before_time = s.report().time;
  sk.fail = true;
  CHECK_THROWS_AS(s.add(fold), std::runtime_error);
  sk.fail = false;
  CHECK(canon_of(s.outputs()) == before);
  CHECK(counters(s) == before_counts);
  CHECK(s.report().time == before_time);
  CHECK(s.report().adt_placements == patients);
  CHECK(s.add(fold).err == SessionErr::ok);   // the next message works: the rows and counts of a session that never failed
  CHECK(canon_of(s.outputs()) == canon_of(ref.outputs()));
  CHECK(counters(s) == counters(ref));
}

// Q10, Q21, Q34: a null patient or time is an observation, kept and counted.
// frugal: verifies REQ-068
// frugal: verifies ISS-144
// frugal: verifies ISS-234
TEST_CASE("bed rows: MSH-3/4/21 are stored whole, MSH-11 as component 1 (DV-13)", "[bed_rows][iss144]") {
  auto run = [](const string& f3, const string& f4, const string& f11, const string& f21) {
    auto rb = std::make_unique<Session>(emory());
    REQUIRE(rb->add(msh_full(f3, f4, f11, f21) + "EVN|A01|20240102030000-0500\r" + kPid + kPv1).err == SessionErr::ok);
    return rb;
  };
  SECTION("single component") {
    const auto rb = run("APP", "FAC", "P", "PRF");
    const RecordBatch& e = rb->outputs().adt_events;
    REQUIRE(e.rows() == 1);
    CHECK(str(e, "sending_app", 0) == "APP");
    CHECK(str(e, "sending_facility", 0) == "FAC");
    CHECK(str(e, "processing_id", 0) == "P");
    CHECK(str(e, "msg_profile", 0) == "PRF");
  }
  SECTION("multi component and repetition: the whole field, MSH-11 component 1") {
    const auto rb = run("APP^1", "FAC^2^X", "P^T", "PRF~IHE_PCD~X^Y");
    const RecordBatch& e = rb->outputs().adt_events;
    REQUIRE(e.rows() == 1);
    CHECK(str(e, "sending_app", 0) == "APP^1");
    CHECK(str(e, "sending_facility", 0) == "FAC^2^X");
    CHECK(str(e, "processing_id", 0) == "P");
    CHECK(str(e, "msg_profile", 0) == "PRF~IHE_PCD~X^Y");
    CHECK_FALSE(has_col(e, "extras"));
    CHECK_FALSE(has_col(rb->outputs().visit_to_bed, "extras"));
  }
  SECTION("empty and HL7 null fields: null (O-8)") {
    const auto rb = run("", "\"\"", "", "\"\"");
    const RecordBatch& e = rb->outputs().adt_events;
    CHECK(str(e, "sending_app", 0) == std::nullopt);
    CHECK(str(e, "sending_facility", 0) == std::nullopt);
    CHECK(str(e, "processing_id", 0) == std::nullopt);
    CHECK(str(e, "msg_profile", 0) == std::nullopt);
  }
  SECTION("escape sequences stay verbatim") {
    const auto rb = run("A\\F\\B", "F\\S\\1^2\\T\\3", "P", "X\\E\\Y");
    const RecordBatch& e = rb->outputs().adt_events;
    CHECK(str(e, "sending_app", 0) == "A\\F\\B");
    CHECK(str(e, "sending_facility", 0) == "F\\S\\1^2\\T\\3");
    CHECK(str(e, "msg_profile", 0) == "X\\E\\Y");
  }
}

// frugal: verifies ISS-144
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: HL7 \"\" is null in string columns and an empty time or value", "[bed_rows][iss144]") {
  Session rb(emory());
  const string m = msh("ORU^R01", "2.6") + "PID|1||MRN7||DOE^JANE|||||||||||||\"\"\r" + "PV1|1|\"\"|EUH-4TN-T434\r" +
                   "OBR|1||X|182777000^monitoring of patient^SCT|||20240102030405-0500|\"\"\r"
                   "OBX|1|NM|147842^MDC_ECG_HEART_RATE^MDC|\"\"|\"\"|\"\"|\"\"||||\"\"\r";
  REQUIRE(rb.add(m).err == SessionErr::ok);
  const RecordBatch& v = *bed_of(rb.outputs(), "vitals");
  REQUIRE(v.rows() == 1);
  CHECK(str(v, "obx_subid", 0) == std::nullopt);
  CHECK(str(v, "unit", 0) == std::nullopt);
  CHECK(str(v, "ref_range", 0) == std::nullopt);
  CHECK(str(v, "status", 0) == std::nullopt);
  CHECK(f32(v, "value", 0) == std::nullopt);
  CHECK(str(v, "value_text", 0) == std::nullopt);
  CHECK(rb.report().numbers.empty == 1);
  CHECK(i64(v, "obr_end_ns", 0) == i64(v, "obr_start_ns", 0));  // `""` OBR-8 = empty = OBR-7
  CHECK(terr(rb, "bad_char") == 0);
  const RecordBatch& p = rb.outputs().visit_to_bed;
  REQUIRE(p.rows() == 1);
  CHECK(str(p, "visit_id", 0) == std::nullopt);
  CHECK(str(p, "visit_id_pid18", 0) == std::nullopt);
  CHECK(str(p, "patient_class", 0) == std::nullopt);
  CHECK(str(p, "event_code", 0) == std::nullopt);  // a bed message has no ADT event
}

// frugal: verifies REQ-068
// ISS-145 (DV-12/DV-36): an empty PID-3 drops the observation (counted dropped_no_pid), the event row stays; a null time
// is kept and counted.
// frugal: verifies ISS-145
// frugal: verifies ISS-234
TEST_CASE("bed rows: an empty pid drops the observation, a null time is kept, both counted", "[bed_rows][iss145]") {
  Session rb(emory());
  REQUIRE(rb.add(msh("ADT^A01", "2.6") + "PID|1||\r" + kPv1).err == SessionErr::ok);              // empty PID-3
  REQUIRE(rb.add(msh("ADT^A01", "2.6") + "PID|1||\"\"\r" + kPv1).err == SessionErr::ok);          // HL7 null PID-3
  REQUIRE(rb.add(msh("ADT^A01", "2.6", "") + kPid + kPv1).err == SessionErr::ok);                 // no MSH-7
  rb.reset_adt_state();   // ISS-476: else the same bed again is unchanged
  REQUIRE(rb.add(msh("ADT^A01", "2.6", "2024010203040") + kPid + kPv1).err == SessionErr::ok);    // bad MSH-7
  REQUIRE(rb.add(msh("ADT^A01", "2.6") + kPid).err == SessionErr::ok);                             // no PV1: null bed, no change
  CHECK(rb.outputs().adt_events.rows() == 5);  // the messages are never skipped
  const RecordBatch& p = rb.outputs().visit_to_bed;
  REQUIRE(p.rows() == 2);
  for (std::size_t r = 0; r < 2; ++r) CHECK(str(p, "patient_id", r) == "MRN7");
  CHECK(i64(p, "time_ns", 0) == std::nullopt);
  CHECK(i64(p, "time_ns", 1) == std::nullopt);
  CHECK(rb.report().visit_to_bed.unchanged == 1);   // frugal: verifies ISS-476  a null bed is no change
  CHECK(rb.report().visit_to_bed.null_pid == 0);
  CHECK(rb.report().visit_to_bed.dropped_no_pid == 2);
  CHECK(rb.report().visit_to_bed.pid_conflict == 0);
  CHECK(rb.report().visit_to_bed.null_time == 2);
  CHECK(terr(rb, "too_short") == 1);
  CHECK(err(rb, SessionErr::missing_segment) == 1);
}

// ISS-145 (O-5): each observation stands on its own source's id: no PID segment keeps the OBX-code observation; an OBX
// code set without an mrn drops only that one; a PID id and an OBX mrn that differ count pid_conflict.
// frugal: verifies ISS-145
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: no-pid policy per patient source, pid_conflict", "[bed_rows][iss145]") {
  Session rb(emory());
  const string codes = "OBX|1|ST|3426^MRN^CAPSULE||OBXMRN\rOBX|2|ST|67933^FIRST^MDC||ANN\rOBX|3|NM|1^HR^MDC||72\r";
  // no PID: the PID observation is dropped, the OBX one is kept, the bed rows stay
  const auto a = rb.add(msh("ORU^R01", "2.6") + kPv1 + vitals_obr() + codes);
  CHECK(a.err == SessionErr::ok);
  CHECK(a.rows == 3);
  const RecordBatch& p = rb.outputs().visit_to_bed;
  REQUIRE(p.rows() == 1);
  CHECK(u8(p, "source", 0) == 2);
  CHECK(str(p, "patient_id", 0) == "OBXMRN");
  CHECK(str(p, "patient_id_pid", 0) == std::nullopt);
  CHECK(rb.report().visit_to_bed.dropped_no_pid == 1);
  // PID present, the OBX codes carry a name but no mrn: the OBX observation is dropped
  rb.reset_adt_state();   // ISS-476: each message on its own (the state would make a repeat unchanged)
  REQUIRE(rb.add(msh("ORU^R01", "2.6") + kPid + kPv1 + vitals_obr() + "OBX|1|ST|67933^FIRST^MDC||ANN\r").err == SessionErr::ok);
  REQUIRE(p.rows() == 2);
  CHECK(u8(p, "source", 1) == 1);
  CHECK(str(p, "patient_id", 1) == "MRN7");
  CHECK(rb.report().visit_to_bed.dropped_no_pid == 2);
  CHECK(rb.report().visit_to_bed.pid_conflict == 0);
  // both ids, different: one conflict and one placement (ISS-513): the PID observation's row carries both ids, the OBX one is unchanged
  rb.reset_adt_state();
  REQUIRE(rb.add(msh("ORU^R01", "2.6") + kPid + kPv1 + vitals_obr() + codes).err == SessionErr::ok);
  REQUIRE(p.rows() == 3);
  CHECK(str(p, "patient_id", 2) == "MRN7");
  CHECK(str(p, "patient_id_pid", 2) == "MRN7");
  CHECK(str(p, "patient_id_obx", 2) == "OBXMRN");
  CHECK(rb.report().visit_to_bed.displaced == 0);
  CHECK(rb.report().visit_to_bed.pid_conflict == 1);
  REQUIRE(rb.add(msh("ORU^R01", "2.6") + kPid + kPv1 + vitals_obr() + codes).err == SessionErr::ok);   // frugal: verifies ISS-476
  CHECK(p.rows() == 3);   // the same pair again: unchanged, no back and forth
  CHECK(rb.report().visit_to_bed.pid_conflict == 2);
  // both ids, equal: no conflict; the second observation is unchanged
  rb.reset_adt_state();
  REQUIRE(rb.add(msh("ORU^R01", "2.6") + kPid + kPv1 + vitals_obr() + "OBX|1|ST|3426^MRN^CAPSULE||MRN7\r").err == SessionErr::ok);
  CHECK(p.rows() == 4);
  CHECK(rb.report().visit_to_bed.obs == 8);
  CHECK(rb.report().visit_to_bed.pid_conflict == 2);
  CHECK(rb.report().visit_to_bed.dropped_no_pid == 2);
  CHECK(rb.report().visit_to_bed.null_pid == 0);
}

namespace {
std::shared_ptr<const Site> emory_cap(int cap) {
  string j = emory_json();
  REQUIRE(j.front() == '{');
  const string key = "\"error_text_max_bytes\":" + std::to_string(cap);
  const std::size_t at = j.find("\"options\":{");   // frugal: ISS-410  the profile's options block holds default_version
  if (at != string::npos) j.insert(at + 11, key + ",");
  else j.insert(1, "\"options\":{" + key + "},");
  return load(j);
}
bool b8(const RecordBatch& b, const char* name, std::size_t row) { return b.column(col(b, name)).data[row] != 0; }
}  // namespace

// ISS-146 (DV-22/DV-37): a rejected message is one message_error row with its whole text; MSH fields when it parsed.
// frugal: verifies ISS-146
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: rejected messages are kept in message_error", "[bed_rows][iss146]") {
  Session rb(emory());
  const string adt = msh("ADT^A02", "2.6", "20240102030405-0500", "C9") + "EVN|A02|20240102040000-0500\r" + kPv1;
  const string two = msh("ORU^R01", "2.6") + msh("ORU^R01", "2.6");
  REQUIRE(rb.add("\xff\xfeMSH", 10).err == SessionErr::utf8);
  REQUIRE(rb.add("garbage", 20).err == SessionErr::parse);
  REQUIRE(rb.add(two, 30).err == SessionErr::multiple_msh);
  REQUIRE(rb.add(adt, 40).err == SessionErr::missing_pid);
  const RecordBatch& e = rb.outputs().message_error;
  REQUIRE(e.rows() == 4);
  CHECK(str(e, "code", 0) == "utf8");
  CHECK(str(e, "text", 0) == "\xEF\xBF\xBD\xEF\xBF\xBDMSH");  // invalid bytes -> U+FFFD
  CHECK(str(e, "control_id", 0) == std::nullopt);
  CHECK(str(e, "hl7_type", 0) == std::nullopt);
  CHECK(i64(e, "source_offset", 0) == 10);
  CHECK(i32(e, "source_length", 0) == 5);
  CHECK(str(e, "code", 1) == "parse");
  CHECK(str(e, "text", 1) == "garbage");
  CHECK(str(e, "code", 2) == "multiple_msh");
  CHECK(str(e, "control_id", 2) == "C1");
  CHECK(str(e, "text", 2) == two);
  CHECK(str(e, "code", 3) == "missing_pid");
  CHECK(str(e, "control_id", 3) == "C9");
  CHECK(str(e, "hl7_type", 3) == "ADT^A02");
  CHECK(i64(e, "msg_time_ns", 3) == kT);
  CHECK(str(e, "text", 3) == adt);
  for (std::size_t r = 0; r < 4; ++r) CHECK_FALSE(b8(e, "truncated", r));
  CHECK(rb.outputs().message_unrouted.rows() == 0);
  CHECK(rb.outputs().adt_events.rows() == 0);
  const SessionOutputs o = rb.take();
  CHECK(o.message_error.rows() == 4);
  CHECK(rb.outputs().message_error.rows() == 0);
}

// ISS-146 (DV-22): an unknown dispatch (message type or OBR-4) is one message_unrouted row; MSH-9 whole in hl7_type.
// frugal: verifies ISS-146
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: unknown dispatch is kept in message_unrouted", "[bed_rows][iss146]") {
  Session rb(emory());
  const string orm = msh("ORM^O01^ORM_O01", "2.6") + kPid + kPv1 + vitals_obr() + "OBX|1|NM|1^HR^MDC||72\r";
  const auto a = rb.add(orm, 7);
  CHECK(a.err == SessionErr::ok);
  CHECK(a.rows == 0);
  const string mixed = msh("ORU^R01", "2.6") + kPid + kPv1 + "OBR|1||X|55555^unknown^L\rOBX|1|NM|1^HR^MDC||1\r" + vitals_obr() +
                       "OBX|1|NM|1^HR^MDC||72\r";
  const auto b = rb.add(mixed, 8);
  CHECK(b.rows == 1);  // the routed OBR still gives its rows
  const RecordBatch& u = rb.outputs().message_unrouted;
  REQUIRE(u.rows() == 2);
  CHECK(str(u, "code", 0) == "unknown_kind");
  CHECK(str(u, "hl7_type", 0) == "ORM^O01^ORM_O01");
  CHECK(str(u, "control_id", 0) == "C1");
  CHECK(i64(u, "msg_time_ns", 0) == kT);
  CHECK(i64(u, "source_offset", 0) == 7);
  CHECK(str(u, "text", 0) == orm);
  CHECK(str(u, "text", 1) == mixed);
  CHECK(rb.outputs().message_error.rows() == 0);
  CHECK(err(rb, SessionErr::unknown_kind) == 2);
}

// ISS-146 (O-9): options.error_text_max_bytes caps text on a UTF-8 boundary and sets truncated; source_length stays whole.
// frugal: verifies ISS-146
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: message text cap and truncated flag", "[bed_rows][iss146]") {
  CHECK(emory()->error_text_max_bytes == kDefaultErrorTextMaxBytes);   // frugal: verifies ISS-410
  CHECK(kDefaultErrorTextMaxBytes == 1048576);
  Session rb(emory_cap(6));
  REQUIRE(rb.add("garbag\xC3\xA9", 0).err == SessionErr::parse);     // 8 bytes: cut to 6
  REQUIRE(rb.add("garba\xC3\xA9xyz", 0).err == SessionErr::parse);   // a cut inside U+00E9 backs off to 5
  REQUIRE(rb.add("short", 0).err == SessionErr::parse);
  REQUIRE(rb.add("\xffgarbage", 0).err == SessionErr::utf8);         // U+FFFD (3 bytes) + "gar"
  const RecordBatch& e = rb.outputs().message_error;
  REQUIRE(e.rows() == 4);
  CHECK(str(e, "text", 0) == "garbag");
  CHECK(b8(e, "truncated", 0));
  CHECK(i32(e, "source_length", 0) == 8);
  CHECK(str(e, "text", 1) == "garba");
  CHECK(b8(e, "truncated", 1));
  CHECK(str(e, "text", 2) == "short");
  CHECK_FALSE(b8(e, "truncated", 2));
  CHECK(str(e, "text", 3) == "\xEF\xBF\xBDgar");
  CHECK(b8(e, "truncated", 3));
  Session none(emory_cap(0));
  REQUIRE(none.add("garbage", 0).err == SessionErr::parse);
  CHECK(str(none.outputs().message_error, "text", 0) == "");
  CHECK(b8(none.outputs().message_error, "truncated", 0));
  const LoadResult good = load_site("{\"profile_format\":1,\"name\":\"x\",\"options\":{\"error_text_max_bytes\":5}}");
  REQUIRE(good.ok());
  CHECK(good.site->error_text_max_bytes == 5);
  CHECK(load_site("{\"profile_format\":1,\"name\":\"x\",\"options\":{\"error_text_max_bytes\":-1}}").error.code ==
        SiteErr::bad_value);
  CHECK_FALSE(load_site("{\"profile_format\":1,\"name\":\"x\",\"options\":{\"other\":1}}").ok());
}

// Q36 (owner, 2026-10-29): no PID segment. ADT: rejected and counted, nothing stored. Bed message: rows kept, no
// visit_to_bed row (the earlier ADT mapping stands).
// frugal: verifies ISS-137
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: a missing PID rejects an ADT message and adds no visit_to_bed row for a bed message", "[bed_rows]") {
  Session rb(emory());
  REQUIRE(rb.add(msh("ADT^A01", "2.6") + "EVN|A01|20240102030000-0500\r" + kPid + kPv1).err == SessionErr::ok);
  const auto adt_rows = rb.outputs().adt_events.rows();
  const auto p_rows = rb.outputs().visit_to_bed.rows();
  CHECK(std::string(session_err_name(SessionErr::missing_pid)) == "missing_pid");
  const auto o = rb.add(msh("ADT^A02", "2.6") + "EVN|A02|20240102040000-0500\r" + kPv1);
  CHECK(o.err == SessionErr::missing_pid);
  CHECK(o.rows == 0);
  CHECK(err(rb, SessionErr::missing_pid) == 1);
  CHECK(rb.outputs().adt_events.rows() == adt_rows);
  CHECK(rb.outputs().visit_to_bed.rows() == p_rows);
  const auto v = rb.add(msh("ORU^R01", "2.6") + kPv1 + vitals_obr() + "OBX|1|NM|1^HR^MDC||72\r");
  CHECK(v.err == SessionErr::ok);
  CHECK(v.rows == 1);
  CHECK(bed_of(rb.outputs(), "vitals")->rows() == 1);
  CHECK(rb.outputs().visit_to_bed.rows() == p_rows);
  CHECK(err(rb, SessionErr::missing_pid) == 1);  // a bed message is not an error
  CHECK(rb.report().visit_to_bed.dropped_no_pid == 1);  // ISS-145 (F14): its PID observation is counted
  CHECK(rb.outputs().message_error.rows() == 1);         // ISS-146: the rejected ADT is kept
}

// Q9: both patient sources of a vitals message are observations; both candidates on every row. ISS-513 (G9, owner Q8): a PID id and an
// OBX id of one message are one placement: the PID observation's row carries both; the OBX observation makes the row only with no PID id.
// frugal: verifies REQ-068
// frugal: verifies ISS-234
// frugal: verifies ISS-513
TEST_CASE("bed rows: PID and OBX vendor codes give one visit_to_bed placement, both candidates on its row", "[bed_rows]") {
  Session rb(emory());
  // default vendor (OBR-21 matches no vendor): mrn CAPSULE:3426, first MDC:67933, last MDC:67932
  const string body = kPv1 + vitals_obr("20240102030000-0500") +
                      "OBX|1|ST|3426^MRN^CAPSULE||OBXMRN\rOBX|2|ST|67933^FIRST^MDC||ANN\rOBX|3|ST|67932^LAST^MDC||U\r"
                      "OBX|4|NM|1^HR^MDC||72\r";
  REQUIRE(rb.add(msh("ORU^R01", "2.6") + kPid + body).err == SessionErr::ok);
  rb.reset_adt_state();
  REQUIRE(rb.add(msh("ORU^R01", "2.6") + kPidNoId + body).err == SessionErr::ok);
  const RecordBatch& p = rb.outputs().visit_to_bed;
  REQUIRE(p.rows() == 2);
  CHECK(u8(p, "source", 0) == 1);
  CHECK(str(p, "patient_id", 0) == "MRN7");
  CHECK(i64(p, "time_ns", 0) == kT);
  CHECK(str(p, "patient_id_pid", 0) == "MRN7");
  CHECK(str(p, "patient_id_raw", 0) == "MRN7^^^^MR");
  CHECK(u8(p, "source", 1) == 2);
  CHECK(str(p, "patient_id", 1) == "OBXMRN");
  CHECK(str(p, "patient_id_pid", 1) == std::nullopt);
  CHECK(str(p, "given_name", 1) == "ANN");
  CHECK(str(p, "family_name", 1) == std::nullopt);  // the legacy "U" marker is no name
  CHECK(i64(p, "time_ns", 1) == kT - 245LL * 1000000000LL);  // OBR-7
  CHECK(i32(p, "seq", 1) == 0);
  for (std::size_t r = 0; r < 2; ++r) {
    CHECK(str(p, "patient_id_obx", r) == "OBXMRN");
    CHECK(str(p, "visit_id_pid18", r) == "V77");  // ISS-144 (F17): header candidates on every row
    CHECK(str(p, "visit_id_pv119", r) == "VPV1");
    CHECK(str(p, "event_code", r) == std::nullopt);
  }
  CHECK(rb.report().visit_to_bed.pid_conflict == 1);
  CHECK(bed_of(rb.outputs(), "vitals")->rows() == 8);  // code OBX are rows too
}

// frugal: verifies ISS-444
TEST_CASE("bed rows: vendor codes under every OBR, first value per role, OBR-7 of the OBR of the first code", "[bed_rows][iss444]") {
  Session rb(emory());
  const string t1 = "20240102030000-0500";   // kT - 245 s; vitals_obr() is kT
  const string hr = "OBX|1|NM|1^HR^MDC||72\r";
  const string alarm = "OBR|2||X|196616^MDC_EVT_ALARM^MDC|||20240102030405-0500\rOBX|1|ST|196616^MDC_EVT_ALARM^MDC||ALM\r";
  // codes only under OBR 2 (same group: OBR 1's row is stored first)
  // no PID-3: the OBX observation makes the row (ISS-513)
  const string same = msh("ORU^R01", "2.6") + kPidNoId + kPv1 + vitals_obr(t1) + hr + vitals_obr() +
                      "OBX|1|ST|3426^MRN^CAPSULE||OBXMRN\rOBX|2|ST|67933^FIRST^MDC||ANN\r";
  // codes only under OBR 3, a later vitals group after an alarm OBR
  const string later = msh("ORU^R01", "2.6") + kPidNoId + kPv1 + vitals_obr(t1) + hr + alarm + vitals_obr() +
                       "OBX|1|ST|3426^MRN^CAPSULE||OBXMRN\r";
  // first name under OBR 1, mrn and another first name under OBR 2: the first value per role wins, OBR 1's time
  const string split = msh("ORU^R01", "2.6") + kPidNoId + kPv1 + vitals_obr(t1) + "OBX|1|ST|67933^FIRST^MDC||ANN\r" +
                       vitals_obr() + "OBX|1|ST|3426^MRN^CAPSULE||OBXMRN\rOBX|2|ST|67933^FIRST^MDC||BOB\r";
  for (const string* m : {&same, &later, &split}) {
    REQUIRE(rb.add(*m).err == SessionErr::ok);
    rb.reset_adt_state();   // ISS-476: each message's observations on their own (a repeat is unchanged)
  }
  const RecordBatch& p = rb.outputs().visit_to_bed;
  REQUIRE(p.rows() == 3);   // per message: OBX (source 2)
  for (std::size_t r = 0; r < 3; ++r) {
    INFO("row " << r);
    CHECK(u8(p, "source", r) == 2);
    CHECK(str(p, "patient_id", r) == "OBXMRN");
  }
  CHECK(str(p, "given_name", 0) == "ANN");
  CHECK(i64(p, "time_ns", 0) == kT);
  CHECK(str(p, "given_name", 1) == std::nullopt);
  CHECK(i64(p, "time_ns", 1) == kT);
  CHECK(str(p, "given_name", 2) == "ANN");
  CHECK(i64(p, "time_ns", 2) == kT - 245LL * 1000000000LL);
}

// ISS-119: one fold stream per builder; ISS-136: 23:59:60; ISS-267: MSH-7 anchors per sender, begun after the last reject.
// frugal: verifies REQ-020
// frugal: verifies ISS-267
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: DST fold stream, gap, leap second, rejects keep the stream", "[bed_rows][fold]") {
  const auto prof = emory();
  Session rb(prof);
  const TimeParser tp(prof->tz);
  auto at = [&](const char* s) { return tp.parse(s).utc_ns; };
  std::size_t row = 0;
  auto msh_at = [&](const string& ts) {
    REQUIRE(rb.add(msh("ADT^A01", "2.6", ts) + kPid + kPv1).err == SessionErr::ok);
    return i64(rb.outputs().adt_events, "msg_time_ns", row++);
  };
  CHECK(msh_at("20241103015000") == at("20241103015000-0400"));
  // a rejected message with a walked-back time does not advance the stream
  CHECK(rb.add(msh("ADT^A01", "2.6", "20241103010000") + "MSH|^~\\&|X\r").err == SessionErr::multiple_msh);
  CHECK(rb.add("MSH|^~\\&|A|B|C|D|20241103010000||ADT^A01|\xff|P|2.6\r").err == SessionErr::utf8);
  CHECK(rb.add("PID|1\r").err == SessionErr::parse);
  CHECK(msh_at("20241103015800") == at("20241103015800-0400"));
  CHECK(terr(rb, "fold_second") == 0);
  CHECK(msh_at("20241103010200") == at("20241103010200-0500"));  // the fold step: the second occurrence
  CHECK(msh_at("20241103013000") == at("20241103013000-0500"));  // stays
  CHECK(terr(rb, "fold_second") == 2);
  CHECK(msh_at("20240310023000") == at("20240310033000-0400"));  // gap: forward
  CHECK(terr(rb, "gap_shifted") == 1);
  CHECK(msh_at("20161231235960+0000") == at("20170101000000+0000"));  // leap second (ISS-136)
  CHECK(msh_at("20161231235960") == at("20170101000000-0500"));       // offset-less: profile zone
  rb.reset_stream();
  CHECK(msh_at("20241103010000") == at("20241103010000-0400"));
  CHECK(err(rb, SessionErr::multiple_msh) == 1);
  CHECK(rb.outputs().adt_events.rows() == static_cast<std::int64_t>(row));
  // take() hands over the batches and starts new ones
  const SessionOutputs o = rb.take();
  CHECK(o.adt_events.rows() == static_cast<std::int64_t>(row));
  CHECK(rb.outputs().adt_events.rows() == 0);
}

// ISS-205: the fold stream belongs to the builder, not to a batch: take() between messages (inside the rollback window)
// must give the same instants as one batch. reset_stream() is the only thing that ends it.
// frugal: ISS-205
// frugal: verifies REQ-020
// frugal: verifies ISS-267
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: DST fold state survives take() across the rollback window", "[bed_rows][fold]") {
  const auto prof = emory();
  const std::vector<string> ts = {"20241103003000", "20241103015000", "20241103015800", "20241103010200",
                                  "20241103013000", "20241103021000", "20241103012000"};
  auto run = [&](bool take_each) {
    Session rb(prof);
    std::vector<std::int64_t> out;
    auto drain = [&](const SessionOutputs& o) {
      for (std::int64_t r = 0; r < o.adt_events.rows(); ++r) out.push_back(i64(o.adt_events, "msg_time_ns", static_cast<std::size_t>(r)).value());
    };
    for (const string& t : ts) {
      REQUIRE(rb.add(msh("ADT^A01", "2.6", t) + kPid + kPv1).err == SessionErr::ok);
      if (take_each) drain(rb.take());
    }
    if (!take_each) drain(rb.take());
    return out;
  };
  const std::vector<std::int64_t> one = run(false), many = run(true);
  REQUIRE(one.size() == ts.size());
  CHECK(many == one);
  const TimeParser tp(prof->tz);
  CHECK(one[3] == tp.parse("20241103010200-0500").utc_ns);  // 01:02 after 01:58: the second occurrence, across takes
  CHECK(one[4] == tp.parse("20241103013000-0500").utc_ns);
  CHECK(one[6] == tp.parse("20241103012000-0500").utc_ns);  // ISS-267: an anchor outside the window keeps the sender sticky
}

// frugal: verifies ISS-267
// Two senders, B 20 minutes behind A; A's second message spans the rollback (OBR-7 01:58 EDT, OBR-8 01:03 EST); a reject between
// them does not advance A; the OBX order of a message does not change its times.
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: fold times by the MSH-7 anchor per sender; cell order and rejects do not matter", "[bed_rows][fold]") {
  const auto prof = emory();
  const TimeParser tp(prof->tz);
  const auto oru = [](const string& app, const string& t7msh, const string& obr7, const string& obr8, const std::vector<string>& obx14) {
    string m = "MSH|^~\\&|" + app + "|FAC|R|R|" + t7msh + "||ORU^R01|C1|P|2.6\r" + kPid + kPv1 + "OBR|1||X|182777000^monitoring of patient^SCT|||" +
               obr7 + "|" + obr8 + string(13, '|') + "DEV_1\r";
    for (const string& t : obx14) m += "OBX|1|NM|147842^MDC_ECG_HEART_RATE^MDC||72|bpm||||||||" + t + "\r";
    return m;
  };
  const auto at = [&](const char* s) { return tp.parse(s).utc_ns; };
  for (const bool swap : {false, true}) {
    INFO("swap " << swap);
    Session rb(prof);
    REQUIRE(rb.add(oru("A", "20241103015900", "20241103015000", "20241103015200", {"20241103015400"})).err == SessionErr::ok);
    REQUIRE(rb.add(oru("B", "20241103013000", "20241103012800", "20241103012900", {"20241103013000"})).err == SessionErr::ok);
    REQUIRE(rb.add(oru("A", "20241103010500", "20241103010500", "", {}) + "MSH|^~\\&|X\r").err == SessionErr::multiple_msh);
    std::vector<string> a2 = {"20241103010500", "20241103010800"};
    if (swap) std::swap(a2[0], a2[1]);
    // A's fold step: A = 01:02 EST, (01:07 EDT, 01:07 EST]
    REQUIRE(rb.add(oru("A", "20241103010200", "20241103015800", "20241103010300", a2)).err == SessionErr::ok);
    REQUIRE(rb.add(oru("B", "20241103013800", "20241103013700", "", {"20241103013700"})).err == SessionErr::ok);
    const RecordBatch& v = *bed_of(rb.outputs(), "vitals");
    REQUIRE(v.rows() == 5);
    CHECK(i64(v, "msg_time_ns", 0) == at("20241103015900-0400"));
    CHECK(i64(v, "obx_time_ns", 0) == at("20241103015400-0400"));
    CHECK(i64(v, "msg_time_ns", 1) == at("20241103013000-0400"));
    CHECK(i64(v, "msg_time_ns", 2) == at("20241103010200-0500"));  // A's fold step: the reject did not advance A
    CHECK(i64(v, "obr_start_ns", 2) == at("20241103015800-0400"));  // across the rollback: per time
    CHECK(i64(v, "obr_end_ns", 2) == at("20241103010300-0500"));
    const std::size_t r12 = swap ? 3 : 2, r16 = swap ? 2 : 3;
    CHECK(i64(v, "obx_time_ns", r12) == at("20241103010500-0500"));
    CHECK(i64(v, "obx_time_ns", r16) == at("20241103010800-0400"));
    CHECK(i64(v, "msg_time_ns", 4) == at("20241103013800-0400"));  // B is not flipped by A
    CHECK(i64(v, "obx_time_ns", 4) == at("20241103013700-0400"));
    CHECK(i64(v, "obr_end_ns", 4) == at("20241103013700-0400"));    // an empty OBR-8 is OBR-7
  }
}

// frugal: verifies ISS-351
// The same MSH-7 gives the same msg_time on an accepted, a message_unrouted and a message_error row (the dt engine, the sender's fold
// state); a message_* row neither counts nor advances the fold stream.
TEST_CASE("message rows: MSH-7 decoded like an accepted row's; no counters, no stream change", "[bed_rows][fold][iss351]") {
  const auto prof = emory();
  const auto prime = [](Session& rb) {   // sender APP: 01:50, 01:58 EDT, then 01:02 offset-less = the fold step (sticky on EST)
    REQUIRE(rb.add(msh("ADT^A01", "2.6", "20241103015000") + kPid + kPv1).err == SessionErr::ok);
    REQUIRE(rb.add(msh("ADT^A01", "2.6", "20241103015800") + kPid + kPv1).err == SessionErr::ok);
    REQUIRE(rb.add(msh("ADT^A01", "2.6", "20241103010200") + kPid + kPv1).err == SessionErr::ok);
  };
  const auto times = [](const Session& rb) {
    std::vector<std::uint64_t> t;
    for (int i = 0; i < kTimeCounterCount; ++i) t.push_back(rb.report().time[static_cast<std::size_t>(i)]);
    return t;
  };
  for (const char* t7 : {"20241103010300", "20241103010300-0400", "20241103015900", "20241103020100", "20240102030405-0500"}) {
    INFO("MSH-7 " << t7);
    Session a(prof), u(prof), e(prof);
    prime(a), prime(u), prime(e);
    const auto te = times(e);
    REQUIRE(a.add(msh("ADT^A01", "2.6", t7) + kPid + kPv1).err == SessionErr::ok);
    const auto want = i64(a.outputs().adt_events, "msg_time_ns", 3);
    REQUIRE(want.has_value());
    REQUIRE(u.add(msh("ORM^O01^ORM_O01", "2.6", t7) + kPid + kPv1).err == SessionErr::ok);
    REQUIRE(e.add(msh("ADT^A01", "2.6", t7) + kPv1).err == SessionErr::missing_pid);
    REQUIRE(u.outputs().message_unrouted.rows() == 1);
    REQUIRE(e.outputs().message_error.rows() == 1);
    CHECK(i64(u.outputs().message_unrouted, "msg_time_ns", 0) == want);
    CHECK(i64(e.outputs().message_error, "msg_time_ns", 0) == want);
    CHECK(times(e) == te);   // a reject counts no time item
  }
  // a bad MSH-7: no msg_time, no TimeErr counter from the message_* row
  Session u(prof), e(prof);
  const auto te = times(e);
  REQUIRE(e.add(msh("ADT^A01", "2.6", "2020130101") + kPv1).err == SessionErr::missing_pid);
  CHECK(!i64(e.outputs().message_error, "msg_time_ns", 0).has_value());
  CHECK(times(e) == te);
  REQUIRE(u.add(msh("ORM^O01^ORM_O01", "2.6", "2020130101") + kPid + kPv1).err == SessionErr::ok);
  CHECK(!i64(u.outputs().message_unrouted, "msg_time_ns", 0).has_value());
  CHECK(times(u) == te);
  // the stream: a rejected probe between two accepted messages changes nothing the accepted rows see
  Session x(prof), y(prof);
  prime(x), prime(y);
  REQUIRE(y.add(msh("ADT^A01", "2.6", "20241103010100") + kPv1).err == SessionErr::missing_pid);   // would be a delay step if it advanced
  const string last = msh("ADT^A01", "2.6", "20241103010400") + kPid + kPv1;
  REQUIRE(x.add(last).err == SessionErr::ok);
  REQUIRE(y.add(last).err == SessionErr::ok);
  CHECK(i64(y.outputs().adt_events, "msg_time_ns", 3) == i64(x.outputs().adt_events, "msg_time_ns", 3));
  CHECK(times(y) == times(x));
}

// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: MSH-2 separators are honoured, repetitions use the first one", "[bed_rows]") {
  Session rb(emory());
  const string m = "MSH#*!\\%#APP#FAC#R#R#20240102030405-0500##ORU*R01#C1!C2#P#2.6\r"
                   "PID#1##MRN7!MRN8##DOE*JANE\rPV1#1#I#EUH-4TN-T434\r"
                   "OBR#1##X#182777000*monitoring of patient*SCT###20240102030405-0500\r"
                   "OBX#1#NM#147842*MDC_ECG_HEART_RATE*MDC##72#bpm\r";
  REQUIRE(rb.add(m).err == SessionErr::ok);
  const RecordBatch& v = *bed_of(rb.outputs(), "vitals");
  REQUIRE(v.rows() == 1);
  CHECK(str(v, "control_id", 0) == "C1");
  CHECK(str(v, "channel", 0) == "MDC_ECG_HEART_RATE");
  CHECK(f32(v, "value", 0) == 72.0f);
  CHECK(str(rb.outputs().visit_to_bed, "patient_id", 0) == "MRN7");
  CHECK(err(rb, SessionErr::shape) == 2);  // MSH-10 and PID-3
}

// ISS-142 (W7, F3/F4/F12): PID recipes are total over standard XPN/CX shapes; the repetition is chosen by `select`.
namespace {
// Emory with a `select` (CX.5 = MR preferred) added to the pid_3 recipe set: the profile option of F12.
std::shared_ptr<const Site> emory_pid3_mr() {
  string j = emory_json();
  const string k = "\"pid_3\":{";
  const auto p = j.find(k);
  REQUIRE(p != string::npos);
  j.insert(p + k.size(), R"("select":{"component":5,"prefer":["MR"]},)");
  return load(j);
}
// One ADT message with the given PID-3 and PID-5; returns the first visit_to_bed row's fields.
struct PidOut {
  std::optional<string> id, family, given, middle;
  std::uint64_t recipe_errs, shape_errs;
};
PidOut pid_of(std::shared_ptr<const Site> prof, const string& f3, const string& f5) {
  Session rb(std::move(prof));
  REQUIRE(rb.add(msh("ADT^A01", "2.6") + "EVN|A01|20240102030000-0500\rPID|1||" + f3 + "||" + f5 + "\r" + kPv1).err == SessionErr::ok);
  const RecordBatch& p = rb.outputs().visit_to_bed;
  REQUIRE(p.rows() == 1);
  return {str(p, "patient_id", 0), str(p, "family_name", 0), str(p, "given_name", 0), str(p, "middle_initial", 0),
          err(rb, SessionErr::recipe), err(rb, SessionErr::shape)};
}
}  // namespace

// frugal: ISS-142
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: PID-5 XPN of any component count 1..14 gives family, given, middle", "[bed_rows][iss142]") {
  auto x = pid_of(emory(), "M1", "DOE^JANE^Q");
  CHECK(x.family == "DOE");
  CHECK(x.given == "JANE");
  CHECK(x.middle == "Q");
  CHECK(x.recipe_errs == 0);
  x = pid_of(emory(), "M1", "DOE^JANE^Q^JR");
  CHECK((x.family == "DOE" && x.given == "JANE" && x.middle == "Q" && x.recipe_errs == 0));
  x = pid_of(emory(), "M1", "DOE");
  CHECK((x.family == "DOE" && x.given == std::nullopt && x.middle == std::nullopt && x.recipe_errs == 0));
  x = pid_of(emory(), "M1", "A^B^C^D^E^F^G^H^I^J^K^L^M^N");  // 14
  CHECK((x.family == "A" && x.given == "B" && x.middle == "C" && x.recipe_errs == 0));
  x = pid_of(emory(), "M1", "A^B^C^D^E^F^G^H^I^J^K^L^M^N^O");  // 15: not an XPN
  CHECK((x.family == std::nullopt && x.given == std::nullopt && x.recipe_errs == 1));
}

// frugal: ISS-142
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: PID-5 repetitions pick the L (legal) name, else the first", "[bed_rows][iss142]") {
  auto x = pid_of(emory(), "M1", "ALIAS^A^^^^^A~DOE^JANE^Q^^^^L");
  CHECK((x.family == "DOE" && x.given == "JANE" && x.middle == "Q" && x.shape_errs == 0));
  x = pid_of(emory(), "M1", "DOE^JANE^Q^^^^L~ALIAS^A^^^^^A");
  CHECK((x.family == "DOE" && x.given == "JANE"));
  x = pid_of(emory(), "M1", "ALIAS^A^Z^^^^A~OTHER^B^^^^^B");  // no L: the first
  CHECK((x.family == "ALIAS" && x.given == "A" && x.middle == "Z"));
}

// frugal: ISS-142
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: PID-3 CX takes c1 for any component count; the id type option picks the repetition", "[bed_rows][iss142]") {
  auto x = pid_of(emory(), "123^^^HOSP^MR^FAC", "DOE^JANE");
  CHECK((x.id == "123" && x.recipe_errs == 0));
  x = pid_of(emory(), "123^^^HOSP^MR^FAC^G^H^I^J", "DOE^JANE");  // 10 components
  CHECK((x.id == "123" && x.recipe_errs == 0));
  // default: first repetition (counted errors.shape as before)
  x = pid_of(emory(), "A1^^^H^XX~B2^^^H^MR", "DOE^JANE");
  CHECK((x.id == "A1" && x.shape_errs == 1));
  // option pid_3 select CX.5 = MR
  x = pid_of(emory_pid3_mr(), "A1^^^H^XX~B2^^^H^MR~C3^^^H^MR", "DOE^JANE");
  CHECK((x.id == "B2" && x.shape_errs == 0));
  x = pid_of(emory_pid3_mr(), "A1^^^H^XX~B2^^^H^YY", "DOE^JANE");  // no MR: the first
  CHECK((x.id == "A1" && x.recipe_errs == 0));
  x = pid_of(emory_pid3_mr(), "123^^^HOSP^MR^FAC", "DOE^JANE");
  CHECK(x.id == "123");
}

// ISS-153: the OBR-constant columns are written once per OBR (bulk); every row of an OBR carries them, the per-OBX columns
// stay per row, seq runs across OBRs, and an OBR without OBX adds no rows.
// frugal: verifies ISS-153
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: OBR header columns written once per OBR match per-row values", "[bed_rows][iss153]") {
  Session rb(emory());
  const string head = "MSH|^~\\&||FAC|R|R|20240102030405-0500||ORU^R01|C1|P|2.6|||||||||\"\"\r" + kPid + kPv1;
  const string obx = "OBX|1|NM|147842^MDC_ECG_HEART_RATE^MDC||72|bpm\r";
  string m = head + vitals_obr() + vitals_obr() + obx + vitals_obr("20240102030407-0500");  // OBRs of 0, 1, 1000 OBX
  for (int i = 0; i < 1000; ++i) m += "OBX|1|NM|147842^MDC_ECG_HEART_RATE^MDC||" + std::to_string(i) + "|bpm\r";
  const auto o = rb.add(m, 7);
  REQUIRE(o.err == SessionErr::ok);
  REQUIRE(o.rows == 1001);
  const string m2 = msh("ORU^R01", "2.6", "20240102030405-0500", "C22") + kPid + kPv1 + vitals_obr() + obx + obx;
  REQUIRE(rb.add(m2, 9).err == SessionErr::ok);
  const RecordBatch& v = *bed_of(rb.outputs(), "vitals");
  REQUIRE(v.rows() == 1003);
  for (std::size_t r = 0; r < 1003; ++r) {
    INFO("row " << r);
    const bool first = r < 1001;
    REQUIRE(i64(v, "msg_time_ns", r) == kT);
    REQUIRE(str(v, "control_id", r) == (first ? "C1" : "C22"));
    REQUIRE(str(v, "sending_app", r) == (first ? std::nullopt : std::optional<string>("APP")));  // "" -> null
    REQUIRE(str(v, "sending_facility", r) == "FAC");
    REQUIRE(str(v, "msg_profile", r) == std::nullopt);  // `""` -> null
    REQUIRE(str(v, "hl7_type", r) == "ORU^R01");
    REQUIRE(str(v, "bed_id", r) == "T434-01");
    REQUIRE(i64(v, "source_offset", r) == (first ? 7 : 9));
    REQUIRE(i32(v, "source_length", r) == static_cast<std::int32_t>(first ? m.size() : m2.size()));
    REQUIRE(str(v, "src", r) == "DEV_1");
    REQUIRE(str(v, "service_code", r) == "182777000");
    REQUIRE(i64(v, "obr_start_ns", r) == (r >= 1 && r < 1001 ? kT + 2000000000LL : kT));
    REQUIRE(i64(v, "obr_end_ns", r) == kT + 1000000000LL);
    REQUIRE(i32(v, "seq", r) == static_cast<std::int32_t>(first ? r : r - 1001));
    REQUIRE(f32(v, "value", r) == (r >= 1 && r < 1001 ? static_cast<float>(r - 1) : 72.0f));
    REQUIRE(str(v, "unit", r) == "bpm");
  }
  CHECK(i32(v, "obx_seg", 0) == 5);  // MSH PID PV1 OBR OBR OBX
  CHECK(i32(v, "obx_seg", 1) == 7);
  const Column& c = v.column(col(v, "control_id"));  // string offsets of the repeated values
  CHECK(c.offsets[1001] == 2 * 1001);
  CHECK(c.offsets[1003] == 2 * 1001 + 3 * 2);
  CHECK(c.offsets[500] == 2 * 500);
  CHECK(c.data.size() == static_cast<std::size_t>(c.offsets.back()));
  CHECK(v.column(col(v, "msg_profile")).validity.size() == (1003 + 7) / 8);
}

// ISS-154: the per-builder OBX-3 cache (channel, channel_type, vendor role) and the single OBX pass.
namespace {
string obr_src(const string& src) {
  return "OBR|1||X|182777000^monitoring of patient^SCT|||20240102030000-0500|20240102030406-0500" + string(13, '|') + src + "\r";
}
string bad_obx3() {  // 70 components: obx_3 fails (input_too_wide), so every row using it counts `recipe`
  string s = "a";
  for (int i = 0; i < 69; ++i) s += "^a";
  return s;
}
}  // namespace

// frugal: verifies ISS-154
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: the OBX-3 cache is cleared when the component separator changes", "[bed_rows][iss154]") {
  Session rb(emory());
  const string obx = "OBX|1|NM|147842^MDC_ECG_HEART_RATE^MDC||72|bpm\r";
  const string caret = msh("ORU^R01", "2.6") + kPid + kPv1 + vitals_obr() + obx;
  // '*' is the component separator: the same OBX-3 bytes are one component, name = the whole text (obx_3 rule one)
  const string star = "MSH|*~\\&|APP|FAC|R|R|20240102030405-0500||ORU*R01|C2|P|2.6\r" + kPid + kPv1 +
                      "OBR|1||X|182777000*monitoring of patient*SCT|||20240102030405-0500\r" + obx;
  for (const string* m : {&caret, &star, &caret, &star}) REQUIRE(rb.add(*m).err == SessionErr::ok);
  const RecordBatch& v = *bed_of(rb.outputs(), "vitals");
  REQUIRE(v.rows() == 4);
  for (std::size_t r = 0; r < 4; ++r) {
    INFO("row " << r);
    const bool c = r % 2 == 0;
    CHECK(str(v, "channel", r) == (c ? "MDC_ECG_HEART_RATE" : "147842^MDC_ECG_HEART_RATE^MDC"));
    CHECK(str(v, "channel_type", r) == (c ? "NUM" : "other"));
    CHECK(str(v, "obx_id", r) == "147842^MDC_ECG_HEART_RATE^MDC");
  }
  CHECK(err(rb, SessionErr::recipe) == 0);
}

// frugal: verifies ISS-154
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: a cached failing OBX-3 counts recipe on every row, in row order with the others", "[bed_rows][iss154]") {
  Session rb(emory());
  const string hr = "OBX|1|NM|147842^MDC_ECG_HEART_RATE^MDC||1|bpm\r";
  const string bad = "OBX|2|NM|" + bad_obx3() + "||2|bpm\r";
  const string sys = "OBX|3|NM|150456^MDC_PRESS_BLD_NONINV_SYS^MDC||3|mmHg\r";
  const string empty = "OBX|4|NM|||4|bpm\r";
  const string m = msh("ORU^R01", "2.6") + kPid + kPv1 + vitals_obr() + hr + bad + sys + hr + bad + empty + sys + bad;
  REQUIRE(rb.add(m).err == SessionErr::ok);
  REQUIRE(rb.add(m).err == SessionErr::ok);  // the second message hits the cache for every OBX-3
  const RecordBatch& v = *bed_of(rb.outputs(), "vitals");
  REQUIRE(v.rows() == 16);
  const char* const want[] = {"MDC_ECG_HEART_RATE", nullptr, "MDC_PRESS_BLD_NONINV_SYS", "MDC_ECG_HEART_RATE",
                              nullptr, nullptr, "MDC_PRESS_BLD_NONINV_SYS", nullptr};
  for (std::size_t r = 0; r < 16; ++r) {
    INFO("row " << r);
    const char* w = want[r % 8];
    CHECK(str(v, "channel", r) == (w ? std::optional<string>(w) : std::nullopt));
    CHECK(str(v, "channel_type", r) == (w ? "NUM" : "other"));
    CHECK(i32(v, "seq", r) == static_cast<std::int32_t>(r % 8));
    CHECK(i32(v, "obx_seg", r) == static_cast<std::int32_t>(r % 8 + 4));
  }
  CHECK(str(v, "value_text", 0) == std::nullopt);
  CHECK(f32(v, "value", 15) == 2.0f);
  CHECK(err(rb, SessionErr::recipe) == 6);  // 3 bad OBX per message, the cache does not hide a repeat
  CHECK(err(rb, SessionErr::empty_channel) == 2);
}

// frugal: verifies ISS-154
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: vendor patient codes from the cache, per vendor, first value of each role", "[bed_rows][iss154]") {
  Session rb(emory());
  // CAPSULE:1929 is the ge_unity mrn and no default-vendor role; MDC:67933 is the default first_name and no ge_unity role
  const string codes = "OBX|1|ST|1929^^CAPSULE||UNITYMRN\rOBX|2|ST|1929^^CAPSULE||SECOND\rOBX|3|ST|67933^FIRST^MDC||ANN\r"
                       "OBX|4|ST|3426^MRN^CAPSULE||DEFMRN\rOBX|5|ST|3426^MRN^CAPSULE||LATER\r";
  // no PID-3: the OBX observation makes the row (with a PID-3 it is the PID observation's second id, ISS-513)
  const string dflt = msh("ORU^R01", "2.6") + kPidNoId + kPv1 + obr_src("DEV_1") + codes;
  const string unity = msh("ORU^R01", "2.6") + kPidNoId + kPv1 + obr_src("GEUnityIS_7") + codes;
  for (const string* m : {&dflt, &unity, &dflt, &unity}) {
    REQUIRE(rb.add(*m).err == SessionErr::ok);
    rb.reset_adt_state();   // ISS-476: each message's observations on their own
  }
  const RecordBatch& p = rb.outputs().visit_to_bed;
  REQUIRE(p.rows() == 4);  // per message: OBX (source 2)
  for (std::size_t r = 0; r < 4; ++r) {
    INFO("row " << r);
    const bool def = r % 2 == 0;
    CHECK(u8(p, "source", r) == 2);
    CHECK(str(p, "patient_id", r) == (def ? "DEFMRN" : "UNITYMRN"));
    CHECK(str(p, "given_name", r) == (def ? std::optional<string>("ANN") : std::nullopt));
    CHECK(str(p, "patient_id_obx", r) == (def ? "DEFMRN" : "UNITYMRN"));
  }
  CHECK(bed_of(rb.outputs(), "vitals")->rows() == 20);
  CHECK(rb.report().visit_to_bed.dropped_no_pid == 4);
}

// frugal: verifies ISS-154
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: one time pass counts shape for a repetition after a component", "[bed_rows][iss154]") {
  Session rb(emory());
  const string m = msh("ORU^R01", "2.6") + kPid + kPv1 + vitals_obr() +
                   "OBX|1|NM|147842^MDC_ECG_HEART_RATE^MDC||72|bpm|||||F|||20240102030405-0500^X~Y\r"
                   "OBX|2|NM|147842^MDC_ECG_HEART_RATE^MDC||72|bpm|||||F|||20240102030405-0500~1\r"
                   "OBX|3|NM|147842^MDC_ECG_HEART_RATE^MDC||72|bpm|||||F|||\"\"\r";
  REQUIRE(rb.add(m).err == SessionErr::ok);
  const RecordBatch& v = *bed_of(rb.outputs(), "vitals");
  REQUIRE(v.rows() == 3);
  CHECK(i64(v, "obx_time_ns", 0) == kT);
  CHECK(i64(v, "obx_time_ns", 1) == kT);
  CHECK(i64(v, "obx_time_ns", 2) == std::nullopt);
  CHECK(err(rb, SessionErr::shape) == 2);
}

// frugal: verifies ISS-154
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: take() reserves the next batches at the previous high-water mark, values unchanged", "[bed_rows][iss154]") {
  Session rb(emory());
  string m = msh("ORU^R01", "2.6") + kPid + kPv1 + vitals_obr();
  for (int i = 0; i < 50; ++i) m += "OBX|1|NM|147842^MDC_ECG_HEART_RATE^MDC||" + std::to_string(i) + "|bpm\r";
  REQUIRE(rb.add(m).err == SessionErr::ok);
  const SessionOutputs a = rb.take();
  const RecordBatch& next = *bed_of(rb.outputs(), "vitals");
  CHECK(next.rows() == 0);
  for (std::size_t c = 0; c < next.column_count(); ++c) {
    CHECK(next.column(c).data.capacity() >= bed_of(a, "vitals")->column(c).data.size());
    CHECK(next.column(c).offsets.capacity() >= bed_of(a, "vitals")->column(c).offsets.size());
  }
  REQUIRE(rb.add(m).err == SessionErr::ok);
  const SessionOutputs b = rb.take();
  const RecordBatch& x = *bed_of(a, "vitals");
  const RecordBatch& y = *bed_of(b, "vitals");
  REQUIRE(x.rows() == y.rows());
  for (std::size_t c = 0; c < x.column_count(); ++c) {
    CHECK(x.column(c).data == y.column(c).data);
    CHECK(x.column(c).offsets == y.column(c).offsets);
    CHECK(x.column(c).validity == y.column(c).validity);
  }
}

// ISS-160: report.time (fold_second, gap_shifted, time.* errors) and msg_time_ns of a crafted America/New_York DST stream
// equal the reference model: parse_reference, the reference anchor resolver (ISS-267: no window memo), the gap re-parse of every
// offset-less value.
// frugal: verifies ISS-160
// frugal: verifies ISS-267
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: time counters equal the reference time path on DST streams (ISS-160)", "[bed_rows][fold][iss160]") {
  const auto prof = emory();
  Session rb(prof);
  const TimeParser tp(prof->tz);
  time_ref::RefAnchor ref(tp);
  std::map<string, std::uint64_t> want;
  std::vector<std::optional<std::int64_t>> want_ns;
  auto model = [&](const string& field) {
    const string s = field.substr(0, field.find_first_of("~^"));
    ref.begin(s, "APP", "FAC");
    const TimeValue v = tp.parse_reference(s);
    if (!v.ok()) {
      ++want[time_err_name(v.err)];
      want_ns.push_back(std::nullopt);
      return;
    }
    if (s.find_first_of("+-") == string::npos) {
      const int m = v.offset_minutes < 0 ? -v.offset_minutes : v.offset_minutes;
      char off[16];
      std::snprintf(off, sizeof off, "%c%02d%02d", v.offset_minutes < 0 ? '-' : '+', m / 60, m % 60);
      const TimeValue g = tp.parse_reference(s + off);
      if (g.ok() && g.utc_ns != v.utc_ns) ++want["gap_shifted"];
    }
    const TimeValue r = ref.resolve(v);
    if (r.utc_ns != v.utc_ns) ++want["fold_second"];
    want_ns.push_back(r.utc_ns);
  };
  std::vector<string> pool;
  for (const char* d : {"20241103", "20240310", "20231105"})
    for (unsigned m = 0; m < 200; m += 5) {
      char t[16];
      std::snprintf(t, sizeof t, "%s%02u%02u%02u", d, m / 60, m % 60, m % 3 * 20);
      pool.push_back(t);
      if (m % 4 == 0) pool.push_back(string(t) + "-0400");
      if (m % 4 == 1) pool.push_back(string(t) + "-0500");
      if (m % 4 == 2) pool.push_back(string(t) + "-0501");  // off-grid, snapped by the profile repair
      if (m % 6 == 0) pool.push_back(string(t) + ".5^X");
    }
  for (const char* e : {"2024110301300x", "202411030130", "20241103013000-2400", "20241303013000", "20241103013000.", "2024110301"})
    pool.push_back(e);
  std::mt19937_64 g(0x160B);
  std::size_t i = 0;
  for (unsigned step = 0; step < 3000; ++step) {
    i = g() % 40 == 0 ? static_cast<std::size_t>(g() % pool.size()) : (i + pool.size() + g() % 10 - 6) % pool.size();
    model(pool[i]);
    REQUIRE(rb.add(msh("ADT^A01", "2.6", pool[i]) + kPid + kPv1).err == SessionErr::ok);
  }
  const RecordBatch& e = rb.outputs().adt_events;
  REQUIRE(static_cast<std::size_t>(e.rows()) == want_ns.size());
  for (std::size_t r = 0; r < want_ns.size(); ++r) {
    INFO(r);
    REQUIRE(i64(e, "msg_time_ns", r) == want_ns[r]);
  }
  std::map<string, std::uint64_t> got;
  // the reference models the per-value counters; the fold anomaly counters (ISS-269) are checked by the [iss269] cases
  for (int i = 0; i < static_cast<int>(TimeCounter::fold_out_of_order); ++i)
    if (rb.report().time[static_cast<std::size_t>(i)]) got[time_counter_name(i)] = rb.report().time[static_cast<std::size_t>(i)];
  CHECK(got == want);
  CHECK(want["fold_second"] > 0);
  CHECK(want["gap_shifted"] > 0);
}

// ISS-162 (flat OBX-3 table, one lookup per OBX) and ISS-163 (per-segment repetition flag, exact tags, rows walked in place).
namespace {
const string kHr = "147842^MDC_ECG_HEART_RATE^MDC";
string ch(std::size_t i) { return std::to_string(100000 + i) + "^CH" + std::to_string(i) + "^MDC"; }
}  // namespace

// frugal: verifies ISS-162
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: OBX-3 table past the cap in one OBR, cleared at the next message, values unchanged", "[bed_rows][iss162]") {
  Session rb(emory());
  const std::size_t n = derived_memo_entries(*emory()) + 10;  // the table grows (and rehashes) while the OBR's rows hold entry indexes
  string big = msh("ORU^R01", "2.6") + kPid + kPv1 + vitals_obr() + "OBX|1|NM|" + kHr + "||1|bpm\r";
  for (std::size_t i = 0; i < n; ++i) big += "OBX|1|NM|" + ch(i) + "||2|bpm\r";
  big += "OBX|1|NM|" + kHr + "||3|bpm\r";
  const string small = msh("ORU^R01", "2.6") + kPid + kPv1 + vitals_obr() + "OBX|1|NM|" + ch(n - 1) + "||4|bpm\rOBX|1|NM|" +
                       kHr + "||5|bpm\rOBX|1|NM|" + ch(7) + "||6|bpm\r";
  for (const string* m : std::vector<const string*>{&big, &small, &big, &small}) REQUIRE(rb.add(*m).err == SessionErr::ok);
  const RecordBatch& v = *bed_of(rb.outputs(), "vitals");
  REQUIRE(static_cast<std::size_t>(v.rows()) == 2 * (n + 2 + 3));
  for (std::size_t pass = 0, r = 0; pass < 2; ++pass) {
    INFO("pass " << pass);
    CHECK(str(v, "channel", r) == "MDC_ECG_HEART_RATE");
    CHECK(str(v, "channel_type", r++) == "NUM");
    for (std::size_t i = 0; i < n; ++i, ++r) {
      if (str(v, "channel", r) != "CH" + std::to_string(i)) FAIL("row " << r << " channel " << str(v, "channel", r).value_or("<null>"));
      if (str(v, "channel_type", r) != "other") FAIL("row " << r);
    }
    CHECK(str(v, "channel", r++) == "MDC_ECG_HEART_RATE");
    CHECK(str(v, "channel", r++) == "CH" + std::to_string(n - 1));
    CHECK(str(v, "channel", r) == "MDC_ECG_HEART_RATE");
    CHECK(f32(v, "value", r++) == 5.0f);
    CHECK(str(v, "channel", r++) == "CH7");
  }
  CHECK(err(rb, SessionErr::recipe) == 0);
  CHECK(err(rb, SessionErr::shape) == 0);
}

// ISS-410 (L1): the memo size (Session option, site option, derived from the profile, at least 2) changes speed only, never rows.
// frugal: verifies ISS-410
TEST_CASE("memo_entries: the rows are the same for any memo size; the site option and the derived size", "[bed_rows][iss410]") {
  const std::size_t n = 12;
  string big = msh("ORU^R01", "2.6") + kPid + kPv1 + vitals_obr();
  for (std::size_t i = 0; i < n; ++i) big += "OBX|1|NM|" + ch(i % 5) + "||" + std::to_string(i) + "|bpm\rOBX|1|NM|" + kHr + "||7|bpm\r";
  const auto run = [&](const std::shared_ptr<const Site>& site, std::size_t memo) {
    SessionOptions o;
    o.memo_entries = memo;
    Session rb(site, o);
    for (int i = 0; i < 3; ++i) REQUIRE(rb.add(big).err == SessionErr::ok);
    const RecordBatch& v = *bed_of(rb.outputs(), "vitals");
    string d = std::to_string(v.rows());
    for (std::size_t r = 0; r < static_cast<std::size_t>(v.rows()); ++r) d += "|" + str(v, "channel", r).value_or("-") + ":" + std::to_string(f32(v, "value", r).value_or(-1.0f));
    return d;
  };
  const auto site = emory();
  const string base = run(site, 0);
  CHECK(run(site, 1) == base);   // 1 is raised to 2
  CHECK(run(site, 2) == base);
  CHECK(run(site, 3) == base);
  const string j = emory_json();
  const std::size_t at = j.find("\"options\":{");
  REQUIRE(at != string::npos);
  const auto small = load(string(j).insert(at + 11, "\"memo_entries\":2,"));
  CHECK(small->memo_entries == 2);
  CHECK(run(small, 0) == base);
  CHECK(run(small, 3) == base);
  CHECK(site->memo_entries == 0);
  CHECK(derived_memo_entries(*site) >= kMinMemoEntries);
  CHECK(derived_memo_entries(Site{}) == kMinMemoEntries);
  CHECK(load_site("{\"profile_format\":1,\"name\":\"x\",\"options\":{\"memo_entries\":1}}").error.code == SiteErr::bad_value);
}

// frugal: verifies ISS-162
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: the OBX-3 key is the first repetition under the message's own repetition separator", "[bed_rows][iss162]") {
  Session rb(emory());
  const string obx = "OBX|1|NM|147842#X^MDC_A^MDC||72|bpm\r";
  const string tilde = msh("ORU^R01", "2.6") + kPid + kPv1 + vitals_obr() + obx;  // '#' is text: one repetition
  const string hash = "MSH|^#\\&|APP|FAC|R|R|20240102030405-0500||ORU^R01|C2|P|2.6\r" + kPid + kPv1 + vitals_obr() + obx;
  for (const string* m : {&tilde, &hash, &tilde, &hash}) REQUIRE(rb.add(*m).err == SessionErr::ok);
  const RecordBatch& v = *bed_of(rb.outputs(), "vitals");
  REQUIRE(v.rows() == 4);
  for (std::size_t r = 0; r < 4; ++r) {
    INFO("row " << r);
    CHECK(str(v, "channel", r) == (r % 2 == 0 ? "MDC_A" : "147842"));
    CHECK(str(v, "obx_id", r) == "147842#X^MDC_A^MDC");
  }
  CHECK(err(rb, SessionErr::shape) == 2);  // OBX-3 of each '#' message
}

// frugal: verifies ISS-162
// frugal: verifies ISS-163
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: repetitions at the start, end and escaped, with cached bad OBX-3 and vendor codes", "[bed_rows][iss162][iss163]") {
  Session rb(emory());
  const string obx = "OBX|1|NM|" + kHr + "||1|bpm\r"          // no repetition anywhere in the segment
                     "OBX|2|NM|" + bad_obx3() + "~x||2|bpm\r"  // shape + recipe
                     "OBX|3|NM|\"\"||3|bpm\r"                  // empty_channel
                     "OBX|4|NM|~" + kHr + "||4|bpm\r"          // empty first repetition: shape + empty_channel
                     "OBX|5|NM|" + kHr + "~||5|bpm\r"          // shape, channel kept
                     "OBX|6|NM|" + kHr + "\\R\\x||6|bpm\r"     // escaped: no repetition
                     "OBX|7|ST|3426^MRN^CAPSULE||DEFMRN~X\r"   // vendor mrn: the first repetition of OBX-5
                     "OBX|8|NM|" + kHr + "||7~8|bpm\r";        // repetition only in OBX-5: value 7, value_text whole
  const string dflt = msh("ORU^R01", "2.6") + kPid + kPv1 + obr_src("DEV_1") + obx;
  const string plain = msh("ORU^R01", "2.6") + kPid + kPv1 + vitals_obr() + obx;
  for (const string* m : {&dflt, &plain, &dflt}) {
    REQUIRE(rb.add(*m).err == SessionErr::ok);
    rb.reset_adt_state();   // ISS-476: each message's observations on their own
  }
  const RecordBatch& v = *bed_of(rb.outputs(), "vitals");
  REQUIRE(v.rows() == 24);
  for (std::size_t r = 0; r < 24; ++r) {
    INFO("row " << r);
    const std::size_t k = r % 8;
    const bool hr = k == 0 || k == 4 || k == 5 || k == 7;
    CHECK(str(v, "channel", r) == (hr ? std::optional<string>("MDC_ECG_HEART_RATE") : k == 6 ? std::optional<string>("MRN") : std::nullopt));
    CHECK(i32(v, "obx_seg", r) == static_cast<std::int32_t>(k + 4));
  }
  CHECK(str(v, "obx_id", 5) == kHr + "\\R\\x");
  CHECK(str(v, "obx_id", 3) == "~" + kHr);
  CHECK(f32(v, "value", 7) == 7.0f);
  CHECK(str(v, "value_text", 7) == "7~8");
  CHECK(err(rb, SessionErr::shape) == 9);   // OBX 2, 4, 5 per message
  CHECK(err(rb, SessionErr::recipe) == 3);  // OBX 2 per message, cached after the first
  CHECK(err(rb, SessionErr::empty_channel) == 6);
  const RecordBatch& p = rb.outputs().visit_to_bed;
  REQUIRE(p.rows() == 3);   // ISS-513: one placement per message (the PID's); the OBX mrn is its row's patient_id_obx
  for (std::size_t r = 0; r < 3; ++r) CHECK(str(p, "patient_id_obx", r) == "DEFMRN");
}

// frugal: verifies ISS-163
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: unusual segment names are not OBX/OBR rows, a bare OBX is", "[bed_rows][iss163]") {
  Session rb(emory());
  const string m = msh("ORU^R01", "2.6") + kPid + kPv1 + vitals_obr() + "OBX|1|NM|" + kHr + "||1|bpm\r" + "OBXX|2|NM|" + kHr +
                   "||2|bpm\r" + string("OBX\0|3|NM|", 10) + kHr + "||3|bpm\r" + "obx|4|NM|" + kHr + "||4|bpm\rZOBX|5\r" +
                   string("OBR\0|9\r", 7) + "OB|6\rOBX\r" + "OBX|7|NM|" + kHr + "||7|bpm\r";
  REQUIRE(rb.add(m).err == SessionErr::ok);
  const RecordBatch& v = *bed_of(rb.outputs(), "vitals");
  REQUIRE(v.rows() == 3);
  CHECK(f32(v, "value", 0) == 1.0f);
  CHECK(i32(v, "obx_seg", 1) == 11);  // the bare OBX: a row of nulls
  CHECK(str(v, "channel", 1) == std::nullopt);
  CHECK(f32(v, "value", 2) == 7.0f);
  CHECK(i32(v, "seq", 2) == 2);
  CHECK(err(rb, SessionErr::empty_channel) == 1);
}

// frugal: verifies ISS-163
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: rows keep segment order across OBRs and messages, other kinds in between", "[bed_rows][iss163]") {
  Session rb(emory());
  const string adt = msh("ADT^A01", "2.6") + kPid + kPv1;
  auto oru = [](int base) {
    string s = msh("ORU^R01", "2.6", "20240102030405-0500", "C" + std::to_string(base)) + kPid + kPv1;
    for (int o = 0; o < 2; ++o) {
      s += vitals_obr();
      for (int x = 0; x < 3; ++x) s += "OBX|" + std::to_string(x + 1) + "|NM|" + ch(static_cast<std::size_t>(x)) + "||" +
                                    std::to_string(base + 3 * o + x) + "|bpm\r";
    }
    return s;
  };
  std::int64_t off = 0;
  for (int i = 0; i < 4; ++i) {
    REQUIRE(rb.add(oru(10 * i), off).err == SessionErr::ok);
    off += 1000;
    REQUIRE(rb.add(adt, off).err == SessionErr::ok);
    off += 1000;
  }
  const RecordBatch& v = *bed_of(rb.outputs(), "vitals");
  REQUIRE(v.rows() == 24);
  for (std::size_t r = 0; r < 24; ++r) {
    INFO("row " << r);
    const std::size_t msg = r / 6, in = r % 6;
    CHECK(f32(v, "value", r) == static_cast<float>(10 * msg + in));
    CHECK(i32(v, "seq", r) == static_cast<std::int32_t>(in));
    CHECK(str(v, "channel", r) == "CH" + std::to_string(in % 3));
    CHECK(i64(v, "source_offset", r) == static_cast<std::int64_t>(2000 * msg));
    CHECK(str(v, "control_id", r) == "C" + std::to_string(10 * msg));
    CHECK(i32(v, "obx_seg", r) == static_cast<std::int32_t>(in < 3 ? 4 + in : 5 + in));
  }
  CHECK(rb.outputs().adt_events.rows() == 4);
}

// ISS-164: the dispatch memo, the header recipe memo and one write per group of consecutive OBRs of one kind.
namespace {
bool same_col(const Column& a, const Column& b) {
  if (a.length != b.length || a.validity != b.validity || a.data != b.data || a.offsets != b.offsets ||
      a.children.size() != b.children.size())
    return false;
  for (std::size_t i = 0; i < a.children.size(); ++i)
    if (!same_col(a.children[i], b.children[i])) return false;
  return true;
}
bool same_batch(const RecordBatch& x, const RecordBatch& y) {
  if (x.rows() != y.rows() || x.column_count() != y.column_count()) return false;
  for (std::size_t c = 0; c < x.column_count(); ++c)
    if (!same_col(x.column(c), y.column(c))) return false;
  return true;
}
bool same_outputs(const SessionOutputs& a, const SessionOutputs& b) {
  if (a.bed.size() != b.bed.size()) return false;
  for (std::size_t i = 0; i < a.bed.size(); ++i)
    if (!same_batch(a.bed[i], b.bed[i])) return false;
  return same_batch(a.adt_events, b.adt_events) && same_batch(a.visit_to_bed, b.visit_to_bed) &&
         same_batch(a.message_unrouted, b.message_unrouted) && same_batch(a.message_error, b.message_error);
}
string obr4(const string& code, int sec) {  // OBR-7 = 03:04:<sec>
  return "OBR|1||X|" + code + "|||202401020304" + std::to_string(sec) + "-0500\r";
}
string alarm_obx(int k) {  // OBX-14 = 03:05:<k % 60>
  const int s = k % 60;
  return "OBX|" + std::to_string(k + 1) + "|ST|196616^MDC_EVT_ALARM^MDC||ALARM " + std::to_string(k) + "||||||F|||20240102030" +
         "5" + (s < 10 ? "0" : "") + std::to_string(s) + "-0500\r";
}
// Every message in order through one builder, and each through a builder of its own: same outcomes, errors and rows.
void check_against_fresh(const std::vector<string>& msgs) {
  Session warm(emory());
  std::array<std::uint64_t, kSessionErrCount> errors{};
  std::vector<std::int64_t> rows(warm.outputs().bed.size(), 0);
  std::int64_t unrouted = 0, v2b = 0;
  for (std::size_t i = 0; i < msgs.size(); ++i) {
    INFO("message " << i);
    Session cold(emory());
    warm.reset_adt_state();   // ISS-476: the memos stay warm; the ADT state is per stream (a fresh session has none)
    const auto a = warm.add(msgs[i]);
    const auto b = cold.add(msgs[i]);
    CHECK(a.kind == b.kind);
    CHECK(a.err == b.err);
    CHECK(a.rows == b.rows);
    for (std::size_t k = 0; k < errors.size(); ++k) errors[k] += cold.report().errors[k];
    for (std::size_t j = 0; j < rows.size(); ++j) rows[j] += cold.outputs().bed[j].rows();
    unrouted += cold.outputs().message_unrouted.rows();
    v2b += cold.outputs().visit_to_bed.rows();
  }
  CHECK(warm.report().errors == errors);
  for (std::size_t j = 0; j < rows.size(); ++j) CHECK(warm.outputs().bed[j].rows() == rows[j]);
  CHECK(warm.outputs().message_unrouted.rows() == unrouted);
  CHECK(warm.outputs().visit_to_bed.rows() == v2b);
}
}  // namespace

// frugal: verifies ISS-164
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: the dispatch memo answers as kind_for for OBR-4 variants, MSH-9 and separator changes", "[bed_rows][iss164]") {
  const string obx = "OBX|1|ST|196616^MDC_EVT_ALARM^MDC||A\r";
  const string obrs = obr4("196616^MDC_EVT_ALARM^MDC", 10) + obx + obr4("196616", 11) + obx +  // c2 present, absent
                      obr4("999999^NOPE^MDC", 12) + obx + obr4("182777000^monitoring of patient^SCT", 13) + obx +  // unknown, vitals
                      obr4("", 14) + obx + "OBR|1\r" + obx;  // empty OBR-4, OBR without field 4
  const string oru = msh("ORU^R01", "2.6") + kPid + kPv1 + obrs;
  const string orm = msh("ORM^O01", "2.6") + kPid + kPv1 + obrs;  // the ORU guard (requires MSH-9) fails: unknown
  // '*' components: 196616^X is one component (no match), 196616*X matches
  const string star = "MSH|*~\\&|APP|FAC|R|R|20240102030405-0500||ORU*R01|C2|P|2.6\r" + kPid + kPv1 +
                      obr4("196616^X", 15) + obx + obr4("196616*X", 16) + obx;
  const string adt = msh("ADT^A01", "2.6") + kPid + kPv1;
  const std::vector<string> msgs = {oru, orm, star, oru, adt, star, orm, oru, adt};
  check_against_fresh(msgs);
  Session rb(emory());
  const auto o = rb.add(oru);
  CHECK(o.kind == "alarm");
  CHECK(o.rows == 3);  // two alarm rows, one vitals row
  CHECK(bed_of(rb.outputs(), "alarm")->rows() == 2);
  CHECK(err(rb, SessionErr::unknown_kind) == 3);
  CHECK(rb.add(orm).rows == 0);
  CHECK(err(rb, SessionErr::unknown_kind) == 9);
  CHECK(rb.add(star).rows == 1);
  CHECK(err(rb, SessionErr::unknown_kind) == 10);
  CHECK(rb.add(adt).kind == "adt");
}

// frugal: verifies ISS-164
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: the header recipe memo counts recipe on every failing use and follows the separator", "[bed_rows][iss164]") {
  const string bad_loc = "X^Y^Z^W^^^^^MON";  // pv1_3 rule_failed
  const string pid_bad5 = "PID|1||MRN7^^^^MR||a^b^c^d^e^f^g^h^i^j^k^l^m^n^o||19800101|F||||||||||V77\r";  // pid_5 rule `bad`
  const string pv1_bad = "PV1|1|I|" + bad_loc + "|||" + bad_loc + "||||||||||||VPV1\r";  // PV1-3 and PV1-6 fail
  const string adt = msh("ADT^A02", "2.6") + pid_bad5 + pv1_bad;
  const string vit = msh("ORU^R01", "2.6") + pid_bad5 + pv1_bad + vitals_obr() + "OBX|1|NM|147842^MDC_ECG_HEART_RATE^MDC||72|bpm\r";
  const string star = "MSH|*~\\&|APP|FAC|R|R|20240102030405-0500||ADT*A01|C2|P|2.6\r"
                      "PID|1||MRN8||DOE^JANE||19800101|F||||||||||V78\rPV1|1|I|EUH-4TN-T434\r";
  const string caret = msh("ADT^A01", "2.6") + "PID|1||MRN8||DOE^JANE||19800101|F||||||||||V78\rPV1|1|I|EUH-4TN-T434\r";
  check_against_fresh({adt, vit, adt, vit, star, caret, star, adt});
  Session rb(emory());
  for (int i = 0; i < 3; ++i) {
    rb.reset_adt_state();   // ISS-476: each message's observation on its own
    REQUIRE(rb.add(adt).err == SessionErr::ok);
  }
  CHECK(err(rb, SessionErr::recipe) == 9);  // PV1-3, PV1-6, PID-5 per message
  rb.reset_adt_state();
  REQUIRE(rb.add(vit).err == SessionErr::ok);
  CHECK(err(rb, SessionErr::recipe) == 11);
  const RecordBatch& p = rb.outputs().visit_to_bed;
  REQUIRE(p.rows() == 4);  // one per message (the PID source)
  for (std::size_t r = 0; r < 4; ++r) {
    CHECK(str(p, "middle_initial", r) == "c");  // PID-5 component 3 when the recipe fails
    CHECK(str(p, "bed_id", r) == std::nullopt);
  }
  for (const string* m : {&star, &caret, &star}) {
    rb.reset_adt_state();
    REQUIRE(rb.add(*m).err == SessionErr::ok);
  }
  REQUIRE(p.rows() == 7);
  CHECK(str(p, "family_name", 4) == "DOE^JANE");  // one component under '*'
  CHECK(str(p, "given_name", 4) == std::nullopt);
  CHECK(str(p, "family_name", 5) == "DOE");
  CHECK(str(p, "given_name", 5) == "JANE");
  CHECK(str(p, "family_name", 6) == "DOE^JANE");
  CHECK(str(p, "bed_id", 5) == "T434-01");
}

// frugal: verifies ISS-164
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: alarm OBRs of 1, 2, 6, 0 and 50 rows in groups split by another kind", "[bed_rows][iss164]") {
  const std::vector<int> sizes = {1, 2, -3, 6, 0, 50};  // negative: a vitals OBR of that many rows (ends a group)
  auto message = [&](const string& id) {
    string m = msh("ORU^R01", "2.6", "20240102030405-0500", id) + kPid + kPv1;
    int k = 0;
    for (std::size_t o = 0; o < sizes.size(); ++o) {
      const int sec = 10 + static_cast<int>(o);
      if (sizes[o] < 0) {
        m += obr4("182777000^monitoring of patient^SCT", sec);
        for (int x = 0; x < -sizes[o]; ++x) m += "OBX|1|NM|147842^MDC_ECG_HEART_RATE^MDC||" + std::to_string(x) + "|bpm\r";
        continue;
      }
      m += obr4("196616^MDC_EVT_ALARM^MDC", sec);
      for (int x = 0; x < sizes[o]; ++x) m += alarm_obx(k++);
    }
    return m;
  };
  Session rb(emory());
  const string m1 = message("C1"), m2 = message("C2");
  REQUIRE(rb.add(m1, 5).rows == 62);
  REQUIRE(rb.add(m2, 6).rows == 62);
  const RecordBatch& a = *bed_of(rb.outputs(), "alarm");
  const RecordBatch& v = *bed_of(rb.outputs(), "vitals");
  REQUIRE(a.rows() == 118);
  REQUIRE(v.rows() == 6);
  std::size_t r = 0;
  for (int msg = 0; msg < 2; ++msg) {
    int k = 0, seq = 0;
    std::size_t seg = 3;  // MSH PID PV1
    for (std::size_t o = 0; o < sizes.size(); ++o) {
      ++seg;  // the OBR
      if (sizes[o] < 0) {
        seq += -sizes[o];
        seg += static_cast<std::size_t>(-sizes[o]);
        continue;
      }
      for (int x = 0; x < sizes[o]; ++x, ++r, ++k, ++seq, ++seg) {
        INFO("row " << r);
        CHECK(str(a, "control_id", r) == (msg ? "C2" : "C1"));
        CHECK(i64(a, "source_offset", r) == 5 + msg);
        CHECK(i32(a, "source_length", r) == static_cast<std::int32_t>(m1.size()));
        CHECK(str(a, "bed_id", r) == "T434-01");
        CHECK(i64(a, "obr_start_ns", r) == kT + (10 + static_cast<std::int64_t>(o) - 5) * 1000000000LL);
        CHECK(i64(a, "obr_end_ns", r) == i64(a, "obr_start_ns", r));
        CHECK(str(a, "service_code", r) == "196616");
        CHECK(i32(a, "seq", r) == seq);
        CHECK(i32(a, "obx_seg", r) == static_cast<std::int32_t>(seg));
        CHECK(str(a, "value_text", r) == "ALARM " + std::to_string(k));
        CHECK(i64(a, "obx_time_ns", r) == kT + (55 + k % 60) * 1000000000LL);
        CHECK(str(a, "status", r) == "F");
      }
    }
  }
  for (std::size_t x = 0; x < 6; ++x) {
    CHECK(i32(v, "seq", x) == static_cast<std::int32_t>(3 + x % 3));
    CHECK(i64(v, "obr_start_ns", x) == kT + 7 * 1000000000LL);
    CHECK(str(v, "control_id", x) == (x < 3 ? "C1" : "C2"));
  }
  const Column& c = a.column(col(a, "control_id"));  // the message columns: one bulk write per group, offsets contiguous
  for (std::size_t x = 0; x <= 118; ++x) CHECK(c.offsets[x] == static_cast<std::int64_t>(2 * x));
  CHECK(c.data.size() == 2 * 118);
}

// The builder's memos are members (REQ-033): builders on one shared profile in several threads give the bytes of one
// builder on one thread.
// frugal: verifies REQ-033
// frugal: verifies ISS-164
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: builders in several threads on one profile give identical batches", "[bed_rows][iss164][threads]") {
  const auto p = emory();
  std::vector<string> msgs;
  for (int i = 0; i < 40; ++i) {
    string m = msh(i % 5 == 4 ? "ADT^A01" : "ORU^R01", "2.6", "20240102030405-0500", "C" + std::to_string(i)) +
               "PID|1||MRN" + std::to_string(i % 7) + "^^^^MR||DOE" + std::to_string(i % 3) + "^JANE||19800101|F\r" + kPv1;
    for (int o = 0; o < i % 4 + 1; ++o) {
      m += obr4(o % 3 == 2 ? "182777000^monitoring of patient^SCT" : "196616^MDC_EVT_ALARM^MDC", 10 + o);
      for (int x = 0; x < (i + o) % 6; ++x) m += alarm_obx(x);
    }
    msgs.push_back(m);
    if (i % 9 == 0)
      msgs.push_back("MSH|*~\\&|APP|FAC|R|R|20240102030405-0500||ORU*R01|S" + std::to_string(i) + "|P|2.6\r" + kPid + kPv1 +
                     obr4("196616*X", 10) + alarm_obx(i));
  }
  auto run = [&](Session& rb) {
    for (std::size_t i = 0; i < msgs.size(); ++i) rb.add(msgs[i], static_cast<std::int64_t>(i));
  };
  Session ref(p);
  run(ref);
  const unsigned n = std::clamp(std::thread::hardware_concurrency(), 2u, 8u);
  std::vector<std::unique_ptr<Session>> rbs;
  for (unsigned t = 0; t < n; ++t) rbs.push_back(std::make_unique<Session>(p));
  std::vector<std::thread> th;
  for (unsigned t = 0; t < n; ++t) th.emplace_back([&, t] { run(*rbs[t]); });
  for (auto& t : th) t.join();
  for (unsigned t = 0; t < n; ++t) {
    INFO("thread " << t);
    CHECK(same_outputs(rbs[t]->outputs(), ref.outputs()));
    CHECK(rbs[t]->report().errors == ref.report().errors);
  }
}

// outputs() between add() calls gives exact buffers, as take() does: no column holds bytes past its logical end (the new engine's
// open runs are sized to capacity with uninitialised tail bytes, ISS-273), and the next add() goes on correctly.
// frugal: verifies ISS-298
TEST_CASE("bed rows: outputs() between adds has exact buffers", "[bed_rows][iss298]") {
  const auto p = emory();
  Session rb(p);
  auto msg = [](int i) {
    string m = msh("ORU^R01", "2.6", "20240102030405-0500", "C" + std::to_string(i)) + kPid + kPv1;
    for (int o = 0; o < 3; ++o) {
      m += obr4("196616^MDC_EVT_ALARM^MDC", 10 + o);
      for (int x = 0; x < 5; ++x) m += alarm_obx(x);
    }
    return m;
  };
  auto exact = [](const SessionOutputs& out) {
    for (const RecordBatch& b : out.bed)
      for (std::size_t i = 0; i < b.column_count(); ++i) {
        const Column& c = b.column(i);
        const auto n = static_cast<std::size_t>(b.rows());
        INFO("column " << i << ", rows " << n);
        if (!c.offsets.empty()) {
          CHECK(c.offsets.size() == n + 1);
          CHECK(c.data.size() == static_cast<std::size_t>(c.offsets[n]));
        }
        if (!c.validity.empty()) CHECK(c.validity.size() == (n + 7) / 8);
      }
  };
  rb.add(msg(0), 0);
  exact(rb.outputs());
  rb.add(msg(1), 1);   // the runs reopen after the trim
  exact(rb.outputs());
  const SessionOutputs o = rb.take();
  exact(o);
  std::int64_t rows = 0;
  for (const RecordBatch& b : o.bed) rows += b.rows();
  CHECK(rows == 2 * 3 * 5);
}

// frugal: verifies ISS-268
// DES-049 rule 5: a message spanning the rollback without a usable anchor (a far MSH-7, an empty one) resolves from its content:
// OBX-14 01:58, 01:59, 01:00, 01:01 -> F, F, S, S; OBR-7 01:50 F with OBR-8 01:10 (more than K before it) S. Lord_Howe: L 30.
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: rule 5: a fold message without a usable anchor resolves from its content", "[bed_rows][fold][iss268]") {
  struct Case {
    const char *zone, *far, *obr7, *obr8, *x[4], *first_off, *second_off;
  };
  for (const Case& c : {Case{"America/New_York", "202011010330", "202011010150", "202011010110",
                             {"202011010158", "202011010159", "202011010100", "202011010101"}, "-0400", "-0500"},
                        Case{"Australia/Lord_Howe", "20240407033000", "202404070150", "202404070135",
                             {"202404070158", "202404070159", "202404070130", "202404070131"}, "+1100", "+1030"}}) {
    string j = emory_json();
    const std::size_t z = j.find("\"America/New_York\"");
    REQUIRE(z != string::npos);
    j.replace(z, 18, string("\"") + c.zone + "\"");
    const auto prof = load(j);
    const TimeParser tp(prof->tz);
    const auto at = [&](const char* local, const char* off) { return tp.parse(string(local) + off).utc_ns; };
    for (const char* msh7 : {c.far, ""}) {
      INFO(c.zone << " MSH-7 [" << msh7 << "]");
      Session rb(prof);
      string m = string("MSH|^~\\&|APP|FAC|R|R|") + msh7 + "||ORU^R01|C1|P|2.6\r" + kPid + kPv1 +
                 "OBR|1||X|182777000^monitoring of patient^SCT|||" + c.obr7 + "|" + c.obr8 + string(13, '|') + "DEV_1\r";
      for (const char* t : c.x) m += string("OBX|1|NM|147842^MDC_ECG_HEART_RATE^MDC||72|bpm||||||||") + t + "\r";
      REQUIRE(rb.add(m).err == SessionErr::ok);
      const RecordBatch& v = *bed_of(rb.outputs(), "vitals");
      REQUIRE(v.rows() == 4);
      const char* off[4] = {c.first_off, c.first_off, c.second_off, c.second_off};
      for (std::size_t i = 0; i < 4; ++i) {
        INFO("row " << i);
        CHECK(i64(v, "obr_start_ns", i) == at(c.obr7, c.first_off));
        CHECK(i64(v, "obr_end_ns", i) == at(c.obr8, c.second_off));
        CHECK(i64(v, "obx_time_ns", i) == at(c.x[i], off[i]));
      }
      CHECK(terr(rb, "fold_second") == 3);   // OBR-8, OBX 3 and 4
    }
  }
}

// frugal: verifies ISS-269
// The fold anomaly counters, one kind per message (rule 3b, delay not learned, rule 5d content rule 6, rule 5c out of order and
// ambiguous, rule 5 end before start), counted at add()'s end; a rejected message between them adds nothing.
// frugal: verifies REQ-068
// frugal: verifies ISS-234
TEST_CASE("bed rows: fold anomaly counters per kind; a reject adds nothing", "[bed_rows][fold][iss269]") {
  struct Step {
    const char *app, *msh7, *obr7, *obr8, *x14;
    std::uint64_t ooo, amb, dnl, ebs, unr;
  };
  struct Case {
    const char* zone;
    std::vector<Step> steps;
  };
  const std::vector<Case> cases = {
      {"America/New_York",
       {{"A", "202011010150", "202011010030", "", "202011010030", 0, 0, 0, 0, 1},
        {"A", "202011010140", "202011010030", "", "202011010030", 1, 0, 0, 0, 0},
        {"N", "20200601120000", "20200601115000", "", "20200601115000", 0, 0, 0, 0, 0},
        {"N", "20200601110000", "20200601105000", "", "20200601105000", 0, 0, 1, 0, 0},
        {"Z", "", "202011010158", "", "202011010158", 0, 0, 0, 0, 2},   // rule 5d: OBR-7 and OBX-14 rule 6
        {"Z", "", "202011010130", "", "202011010125", 1, 0, 0, 0, 0},
        {"Y", "", "202011010158", "", "202011010158", 0, 0, 0, 0, 2},
        {"Y", "", "202011010103", "", "202011010103", 0, 1, 0, 0, 2},
        {"E", "", "202011010150", "202011010147", "202011010148", 0, 0, 0, 1, 2}}},
      {"Australia/Lord_Howe",
       {{"A", "202404070150", "202404070030", "", "202404070030", 0, 0, 0, 0, 1},
        {"A", "202404070140", "202404070030", "", "202404070030", 1, 0, 0, 0, 0},
        {"N", "20240601120000", "20240601115000", "", "20240601115000", 0, 0, 0, 0, 0},
        {"N", "20240601113000", "20240601112000", "", "20240601112000", 0, 0, 1, 0, 0},
        {"Z", "", "202404070158", "", "202404070158", 0, 0, 0, 0, 2},
        {"Z", "", "202404070145", "", "202404070140", 1, 0, 0, 0, 0},
        {"Y", "", "202404070158", "", "202404070158", 0, 0, 0, 0, 2},
        {"Y", "", "202404070133", "", "202404070133", 0, 1, 0, 0, 2},
        {"E", "", "202404070150", "202404070147", "202404070148", 0, 0, 0, 1, 2}}}};
  const char* names[] = {"fold_out_of_order", "fold_ambiguous", "fold_delay_not_learned", "fold_end_before_start", "fold_unresolved"};
  for (const Case& c : cases) {
    string j = emory_json();
    const std::size_t z = j.find("\"America/New_York\"");
    REQUIRE(z != string::npos);
    j.replace(z, 18, string("\"") + c.zone + "\"");
    const auto prof = load(j);
    Session rb(prof);
    std::uint64_t sum[5] = {};
    int i = 0;
    for (const Step& st : c.steps) {
      INFO(c.zone << " step " << i << " " << st.app);
      const string m = string("MSH|^~\\&|") + st.app + "|FAC|R|R|" + st.msh7 + "||ORU^R01|C" + std::to_string(++i) + "|P|2.6\r" + kPid + kPv1 +
                       "OBR|1||X|182777000^monitoring of patient^SCT|||" + st.obr7 + "|" + st.obr8 + string(13, '|') + "DEV_1\r" +
                       "OBX|1|NM|147842^MDC_ECG_HEART_RATE^MDC||72|bpm||||||||" + st.x14 + "\r";
      REQUIRE(rb.add(m).err == SessionErr::ok);
      REQUIRE(rb.add(string("MSH|^~\\&|") + st.app + "|FAC|R|R|\xff").err == SessionErr::utf8);   // a reject: nothing
      const std::uint64_t want[5] = {st.ooo, st.amb, st.dnl, st.ebs, st.unr};
      for (std::size_t k = 0; k < 5; ++k) {
        INFO(names[k]);
        sum[k] += want[k];
        CHECK(terr(rb, names[k]) == sum[k]);
      }
    }
  }
}

// frugal: verifies ISS-284
TEST_CASE("clamp_source_length clamps above INT32_MAX and counts too_wide", "[bed_rows][iss284]") {
  constexpr std::size_t kMax = static_cast<std::size_t>(std::numeric_limits<std::int32_t>::max());
  SessionReport rep;
  CHECK(clamp_source_length(kMax + 1, rep, 7) == std::numeric_limits<std::int32_t>::max());
  CHECK(rep.numbers.too_wide == 1);
  CHECK(rep.first_too_wide.seen());
  CHECK(rep.first_too_wide.index == 7);
  CHECK(rep.first_too_wide.pos == 0);
}

// frugal: verifies ISS-284
TEST_CASE("clamp_source_length leaves INT32_MAX and small lengths unchanged", "[bed_rows][iss284]") {
  constexpr std::size_t kMax = static_cast<std::size_t>(std::numeric_limits<std::int32_t>::max());
  SessionReport rep;
  CHECK(clamp_source_length(kMax, rep, 0) == std::numeric_limits<std::int32_t>::max());
  CHECK(clamp_source_length(123, rep, 1) == 123);
  CHECK(clamp_source_length(0, rep, 2) == 0);
  CHECK(rep.numbers.too_wide == 0);
  CHECK_FALSE(rep.first_too_wide.seen());
}

namespace {
string canon_of(const SessionOutputs& o) {
  string s;
  for (const RecordBatch& b : o.bed) write_canonical(b, s);
  for (const SessionFixedOutput& f : SessionOutputs::fixed()) write_canonical(o.*(f.batch), s);
  return s;
}
string vitals_n(int n, int v0 = 0) {
  string m = msh("ORU^R01", "2.6") + kPid + kPv1 + vitals_obr();
  for (int i = 0; i < n; ++i) m += "OBX|1|NM|147842^MDC_ECG_HEART_RATE^MDC||" + std::to_string(v0 + i) + "|bpm\r";
  return m;
}
}  // namespace

// frugal: verifies ISS-237
TEST_CASE("bed rows: take() reuses a freed batch's columns; kept batches, results and late frees are unaffected", "[bed_rows][iss237]") {
  const string big = vitals_n(50), small = vitals_n(3, 100);
  SECTION("a dropped take's columns come back two takes later") {
    Session rb(emory());
    REQUIRE(rb.add(big).err == SessionErr::ok);
    const Column* c1;
    const std::uint8_t* d1;
    {
      const SessionOutputs a = rb.take();   // dropped: its columns go to the pool
      const RecordBatch& v = *bed_of(a, "vitals");
      std::size_t c = 0;
      while (c < v.column_count() && v.column(c).data.empty()) ++c;
      REQUIRE(c < v.column_count());
      c1 = &v.column(0), d1 = v.column(c).data.data();
    }
    REQUIRE(rb.add(big).err == SessionErr::ok);
    const SessionOutputs b = rb.take();     // the batch now in hand reuses take 1's columns
    REQUIRE(rb.add(big).err == SessionErr::ok);
    const SessionOutputs c = rb.take();
    const RecordBatch& v = *bed_of(c, "vitals");
    CHECK(&v.column(0) == c1);
    std::size_t k = 0;
    while (k < v.column_count() && v.column(k).data.empty()) ++k;
    REQUIRE(k < v.column_count());
    CHECK(v.column(k).data.data() == d1);
    CHECK(canon_of(b) == canon_of(c));
  }
  SECTION("a kept take is unchanged over 5 take/drop cycles") {
    Session rb(emory());
    REQUIRE(rb.add(big).err == SessionErr::ok);
    const SessionOutputs kept = rb.take();
    const string want = canon_of(kept);
    for (int i = 0; i < 5; ++i) {
      REQUIRE(rb.add(i % 2 ? small : big).err == SessionErr::ok);
      (void)rb.take();
    }
    CHECK(canon_of(kept) == want);
  }
  SECTION("results equal with and without reuse") {
    const std::array<const string*, 6> seq{&big, &small, &big, &small, &small, &big};
    Session keep(emory()), reuse(emory());
    std::vector<SessionOutputs> held;
    for (const string* m : seq) {
      REQUIRE(keep.add(*m).err == SessionErr::ok);
      REQUIRE(reuse.add(*m).err == SessionErr::ok);
      held.push_back(keep.take());
      CHECK(canon_of(reuse.take()) == canon_of(held.back()));
    }
  }
  SECTION("outputs outlive the builder") {
    SessionOutputs a, b;
    string want;
    {
      Session rb(emory());
      REQUIRE(rb.add(big).err == SessionErr::ok);
      a = rb.take();
      want = canon_of(a);
      REQUIRE(rb.add(small).err == SessionErr::ok);
      b = rb.take();
    }
    CHECK(canon_of(a) == want);
    a = SessionOutputs{};   // freed after the builder: just freed
    CHECK(bed_of(b, "vitals")->rows() == 3);
  }
}

namespace {
// Fixed-expectation helpers for the ported edge streams (step 5f; the old-vs-new differential is gone).
string cell(const std::optional<std::int64_t>& v) { return v ? std::to_string(*v) : string("-"); }
string fcell(const std::optional<float>& v) { return v ? std::to_string(static_cast<long long>(*v)) : string("-"); }
// one vitals row as "value obx_time obr_start obr_end" (ns; "-" = null)
string vrow(const RecordBatch& v, std::size_t r) {
  return fcell(f32(v, "value", r)) + " " + cell(i64(v, "obx_time_ns", r)) + " " + cell(i64(v, "obr_start_ns", r)) + " " +
         cell(i64(v, "obr_end_ns", r)) + " " + str(v, "value_text", r).value_or("-");
}
string counters(const Session& rb) {
  string s;
  for (int i = 0; i < kTimeCounterCount; ++i)
    if (rb.report().time[static_cast<std::size_t>(i)]) s += string(time_counter_name(i)) + "=" + std::to_string(rb.report().time[static_cast<std::size_t>(i)]) + " ";
  for (int e = 0; e < kSessionErrCount; ++e)
    if (rb.report().errors[static_cast<std::size_t>(e)]) s += string(session_err_name(static_cast<SessionErr>(e))) + "=" + std::to_string(rb.report().errors[static_cast<std::size_t>(e)]) + " ";
  return s;
}
}  // namespace

// frugal: verifies ISS-234  ObxRow fields are not zeroed per row: short OBX (3, 4 and 5 fields) after a full one read the missing
// OBX-5 and OBX-14 as empty, never as the previous row's values (ported from the deleted session_diff_test, fixed expectations).
TEST_CASE("bed rows: short OBX after a full one read missing fields as empty", "[bed_rows][iss234]") {
  const string hr = "147842^MDC_ECG_HEART_RATE^MDC", pd = "0^MDC_ATTR_TIME_PD_SAMP^MDC", ecg = "131330^MDC_ECG_ELEC_POTL_II^MDC";
  const string pid = "\rPID|1|MRN0000001|MRN0000001||TESTPATIENT^SYNTHETIC||19000101|M\rPV1|1|I|UNIT-A-BED1";
  const string vit = "\rOBR|1||O1|182777000^monitoring^SCT|||20000101120000-0500|20000101120001-0500|||UNIT-A-BED1";
  const string alm = "\rOBR|2||O2|196616^alarm^SCT|||20000101120000-0500||||UNIT-A-BED1";
  const string wav = "\rOBR|3||O3|69121^MDC_OBS_WAVE_CTS^MDC|||20000101120000-0500|20000101120001-0500|||UNIT-A-BED1";
  const string m = "MSH|^~\\&|SYNTH|TESTHOSP|RECV|TESTHOSP|20000101120000-0500||ORU^R01|E6|P|2.6" + pid + vit + "\rOBX|1|NM|" + hr +
                   "||72~73|bpm||N|||F|||2000013212~20000101" + "\rOBX|2|NM|" + hr + "\rOBX|3|NM|" + hr + "||" + "\rOBX|4|NM|" + hr +
                   "||80|bpm" + wav + "\rOBX|1|NA|" + ecg + "||1^2~3|mmHg||N|||F|||20000101120000-0500" + "\rOBX|2|NA|" + ecg +
                   "\rOBX|3|NA|" + ecg + "||5" + "\rOBX|4|NM|" + pd + "||4|ms" + alm + "\rOBX|1|ST|" + hr + "||LOW" + "\rOBX|2|ST|" + hr;
  Session rb(emory());
  const auto o = rb.add(m);
  INFO(counters(rb));
  CHECK(o.err == SessionErr::ok);
  CHECK(o.rows == 9);
  CHECK(counters(rb) == "bad_date=1 shape=1 ");
  const RecordBatch& v = *bed_of(rb.outputs(), "vitals");
  REQUIRE(v.rows() == 4);
  const std::int64_t s0 = 946746000000000000LL;  // 2000-01-01T12:00:00-05:00
  // only row 0 has OBX-5 / OBX-14 text; rows 1-3 never inherit its value_text or its (bad) OBX-14
  CHECK(vrow(v, 0) == "72 - " + std::to_string(s0) + " " + std::to_string(s0 + 1000000000LL) + " 72~73");
  CHECK(vrow(v, 1) == "- - " + std::to_string(s0) + " " + std::to_string(s0 + 1000000000LL) + " -");
  CHECK(vrow(v, 2) == vrow(v, 1));
  CHECK(vrow(v, 3) == "80 - " + std::to_string(s0) + " " + std::to_string(s0 + 1000000000LL) + " -");
  const RecordBatch& w = *bed_of(rb.outputs(), "waveform");
  REQUIRE(w.rows() == 3);
  CHECK(floats(w, "samples", 0) == std::vector<float>{1.0f, 2.0f, 3.0f});
  CHECK(floats(w, "samples", 1).empty());  // 3-field wave OBX after a long one: no samples inherited
  CHECK(floats(w, "samples", 2) == std::vector<float>{5.0f});
  CHECK(str(w, "samples_text", 1) == std::nullopt);
  const RecordBatch& a = *bed_of(rb.outputs(), "alarm");
  REQUIRE(a.rows() == 2);
  CHECK(str(a, "value_text", 0) == "LOW");
  CHECK(str(a, "value_text", 1) == std::nullopt);  // short ST OBX after a full one
}

// frugal: verifies ISS-267  MSH-7 anchor edges (second sender, rollback, permuted OBX times, far / bad / unrouted MSH-7), ported from
// the deleted session_diff_test edge_time stream with fixed expectations; the zone is America/New_York (fold 2020-11-01, gap 2020-03-08).
// frugal: verifies ISS-268  rule 5 edges (anchorless messages)
// frugal: verifies ISS-269  fold anomaly edges
TEST_CASE("bed rows: MSH-7 time anchors and time edges, fixed expectations", "[bed_rows][iss267]") {
  const string pid = "\rPID|1|MRN0000001|MRN0000001||TESTPATIENT^SYNTHETIC||19000101|M\rPV1|1|I|UNIT-A-BED1";
  const auto from = [](const string& app, const string& t, const string& id) {
    return "MSH|^~\\&|" + app + "|TESTHOSP|RECV|TESTHOSP|" + t + "||ORU^R01|" + id + "|P|2.6";
  };
  const auto obr = [](const string& code, const string& t7, const string& t8) {
    return "\rOBR|1||O1|" + code + "|||" + t7 + "|" + t8 + "|||UNIT-A-BED1";
  };
  const auto obx = [](int i, const string& v, const string& t14) {
    return "\rOBX|" + std::to_string(i) + "|NM|147842^MDC_ECG_HEART_RATE^MDC||" + v + "|bpm||N|||F|||" + t14;
  };
  const string vit = "182777000^monitoring^SCT";
  const string far = "202011010330";
  std::vector<string> m;
  const auto span = [&](const string& app, const string& t, const string& id, std::vector<string> x14) {
    string s = from(app, t, id) + pid + obr(vit, "202011010150", "202011010110");
    for (std::size_t i = 0; i < x14.size(); ++i) s += obx(static_cast<int>(i + 1), "1" + std::to_string(i), x14[i]);
    return s;
  };
  m.push_back(from("SYNTH", "202011010140", "T1") + pid + obr(vit, "202011010150", "") + obx(1, "60", "202011010155") + obx(2, "61", "202011010110") +
              obr(vit, "202011010120", "\"\"") + obr(vit, "202011010125", "^x") + obx(1, "62", "2020110101") + obx(2, "63", "20201301") +
              obr(vit, "202011010130~202011010131", "~202011010132") + obx(1, "64", "\"\"") + obx(2, "65", "202011010135^x~1"));
  m.push_back(from("SYNTH", "202003080230", "T2") + pid + obr(vit, "2020030802", "20200308023000") + obx(1, "70", "20200308023000") +
              obx(2, "71", "202003080230-0500") + obx(3, "72", "20200308023000+2500") + obx(4, "73", "202003080261") + obx(5, "74", "2020"));
  m.push_back(from("SYNTH", "202011010150", "T3") + pid + obr(vit, "202011010151", "") + obx(1, "80", "202011010152") + "\rMSH|^~\\&|X");
  m.push_back(from("SYNTH", "202011010110", "T4") + pid + obr("196616^alarm^SCT", "202011010111", "202011010112") + obr(vit, "bad", "") + obx(1, "81", "202011010113"));
  m.push_back(from("SYNTH", "202011010159~x", "T5") + pid + obr("196616^alarm^SCT", "202011010105", "") + obr("196616^alarm^SCT", "202011010106", "") + obx(1, "82", "202011010107"));
  m.push_back("MSH|^~\\&|SYNTH|TESTHOSP|RECV|TESTHOSP|202011010158||ADT^A01|T6|P|2.6\rEVN|A01|202011010101~2|" + pid);
  m.push_back("MSH|^~\\&|SYNTH|TESTHOSP|RECV|TESTHOSP|20201101015||ADT^A08|T7|P|2.3\rEVN|A08|\"\"|" + pid);
  m.push_back(from("SYNTH", "20201101010000.123456789012", "T8") + pid + obr(vit, "202011010100^S", "") + obx(1, "83", "202011010100-0400&x"));
  m.push_back(from("OTHER", "202011010130", "T9") + pid + obr(vit, "202011010128", "") + obx(1, "90", "202011010129"));
  m.push_back(from("SYNTH", "202011010105", "T10") + pid + obr(vit, "202011010158", "202011010103") + obx(1, "91", "202011010112") + obx(2, "92", "202011010116"));
  m.push_back(from("OTHER", "202011010150", "T11") + pid + obr(vit, "202011010149", "") + obx(1, "93", "202011010116") + obx(2, "94", "202011010112"));
  m.push_back(from("OTHER", "202011010110", "T12") + pid + "\rOBR|1||O1|999^unknown^SCT|||202011010110");
  m.push_back(from("OTHER", "202011010112", "T13") + pid + obr(vit, "202011010158", "202011010103") + obx(1, "95", "202011010116") + obx(2, "96", "202011010112"));
  m.push_back(from("SYNTH", "20201102120000", "T14") + pid + obr(vit, "202011010130", "") + obx(1, "97", "202011010110"));
  m.push_back(from("SYNTH", "2020110101x", "T15") + pid + obr(vit, "202011010130", "") + obx(1, "98", "202011010110"));
  m.push_back(span("R5A", "", "T16", {"202011010158", "202011010159", "202011010100", "202011010101"}));
  m.push_back(span("R5B", far, "T17", {"202011010158", "202011010159", "202011010100", "202011010101"}));
  m.push_back(from("R5C", "", "T18") + pid + obr(vit, "202011010145", "202011010105") + obx(1, "20", "202011010146"));
  m.push_back(from("R5D", "", "T19") + pid + obr(vit, "20201101015800", "") + obx(1, "21", "20201101015800"));
  m.push_back(from("R5D", far, "T20") + pid + obr(vit, "20201101010030", "") + obx(1, "22", "20201101010030"));
  m.push_back(from("R5D", "", "T21") + pid + obr(vit, "20201101010500", "") + obx(1, "23", "20201101010500"));
  m.push_back(from("R5E", far, "T22") + pid + obr(vit, "202011010158", "") + obx(1, "24", "202011010158"));
  m.push_back(from("R5F", far, "T23") + pid + obr(vit, "202011010120", "") + obx(1, "25", "202011010120"));
  m.push_back(from("R5E", far, "T24") + pid + obr(vit, "202011010101", "") + obx(1, "26", "202011010101"));
  m.push_back(from("R5F", far, "T25") + pid + obr(vit, "202011010121", "") + obx(1, "27", "202011010121"));
  m.push_back(span("R5G", "", "T26", {"202011010101", "202011010100", "202011010159", "202011010158"}));
  m.push_back(span("R5H", "", "T27", {"202011010100", "202011010158", "202011010101", "202011010159"}));
  m.push_back(from("F3A", "202011010150", "T28") + pid + obr(vit, "202011010030", "") + obx(1, "30", "202011010030"));
  m.push_back(from("F3A", "202011010140", "T29") + pid + obr(vit, "202011010030", "") + obx(1, "31", "202011010030"));
  m.push_back(from("F3N", "20200601120000", "T30") + pid + obr(vit, "20200601115000", "") + obx(1, "32", "20200601115000"));
  m.push_back(from("F3N", "20200601110000", "T31") + pid + obr(vit, "20200601105000", "") + obx(1, "33", "20200601105000"));
  m.push_back(from("F5Y", "", "T32") + pid + obr(vit, "202011010158", "") + obx(1, "34", "202011010158"));
  m.push_back(from("F5Y", "", "T33") + pid + obr(vit, "202011010103", "") + obx(1, "35", "202011010103"));
  m.push_back(from("F5E", "", "T34") + pid + obr(vit, "202011010150", "202011010147") + obx(1, "36", "202011010148"));
  const LoadResult lr = load_site(golden::slurp(string(HL7CORE_PROFILES_DIR) + "/sites/emory.profile.json"));
  REQUIRE(lr.ok());
  Session rb(lr.site);
  string outcomes;
  for (const auto& x : m) {
    const auto o = rb.add(x);
    outcomes += string(session_err_name(o.err)) + ":" + std::to_string(o.rows) + " ";
  }
  CHECK(outcomes == "ok:6 ok:5 multiple_msh:0 ok:1 ok:1 ok:1 ok:1 ok:1 ok:1 ok:2 ok:2 ok:0 ok:2 ok:1 ok:1 ok:4 ok:4 ok:1 ok:1 ok:1 ok:1 ok:1 ok:1 ok:1 ok:1 ok:4 ok:4 ok:1 ok:1 ok:1 ok:1 ok:1 ok:1 ok:1 ");
  CHECK(counters(rb) == "too_short=1 bad_char=3 bad_date=1 bad_time=1 bad_offset=1 gap_shifted=4 fold_second=24 fold_out_of_order=4 fold_ambiguous=1 fold_delay_not_learned=2 fold_end_before_start=2 fold_unresolved=18 multiple_msh=1 unknown_kind=1 shape=4 ");
  const RecordBatch& v = *bed_of(rb.outputs(), "vitals");
  // per row: value obx_time_ns obr_start_ns obr_end_ns value_text (ns since the epoch; "-" = null)
  const std::vector<string> want = {
      "60 1604210100000000000 1604209800000000000 1604209800000000000 -",
      "61 1604207400000000000 1604209800000000000 1604209800000000000 -",
      "62 1604206800000000000 1604208300000000000 1604208300000000000 -",
      "63 - 1604208300000000000 1604208300000000000 -",
      "64 - 1604208600000000000 1604208600000000000 -",
      "65 1604208900000000000 1604208600000000000 1604208600000000000 -",
      "70 1583652600000000000 1583650800000000000 1583652600000000000 -",
      "71 1583652600000000000 1583650800000000000 1583652600000000000 -",
      "72 - 1583650800000000000 1583652600000000000 -",
      "73 - 1583650800000000000 1583652600000000000 -",
      "74 1577854800000000000 1583650800000000000 1583652600000000000 -",
      "81 1604207580000000000 - - -",
      "83 - 1604210400000000000 1604210400000000000 -",
      "90 1604208540000000000 1604208480000000000 1604208480000000000 -",
      "91 1604207520000000000 1604210280000000000 1604210580000000000 -",
      "92 1604207760000000000 1604210280000000000 1604210580000000000 -",
      "93 1604207760000000000 1604209740000000000 1604209740000000000 -",
      "94 1604207520000000000 1604209740000000000 1604209740000000000 -",
      "95 1604207760000000000 1604210280000000000 1604206980000000000 -",
      "96 1604207520000000000 1604210280000000000 1604206980000000000 -",
      "97 1604211000000000000 1604208600000000000 1604208600000000000 -",
      "98 1604211000000000000 1604212200000000000 1604212200000000000 -",
      "10 1604210280000000000 1604209800000000000 1604211000000000000 -",
      "11 1604210340000000000 1604209800000000000 1604211000000000000 -",
      "12 1604210400000000000 1604209800000000000 1604211000000000000 -",
      "13 1604210460000000000 1604209800000000000 1604211000000000000 -",
      "10 1604210280000000000 1604209800000000000 1604211000000000000 -",
      "11 1604210340000000000 1604209800000000000 1604211000000000000 -",
      "12 1604210400000000000 1604209800000000000 1604211000000000000 -",
      "13 1604210460000000000 1604209800000000000 1604211000000000000 -",
      "20 1604209560000000000 1604209500000000000 1604210700000000000 -",
      "21 1604210280000000000 1604210280000000000 1604210280000000000 -",
      "22 1604210430000000000 1604210430000000000 1604210430000000000 -",
      "23 1604210700000000000 1604210700000000000 1604210700000000000 -",
      "24 1604210280000000000 1604210280000000000 1604210280000000000 -",
      "25 1604208000000000000 1604208000000000000 1604208000000000000 -",
      "26 1604210460000000000 1604210460000000000 1604210460000000000 -",
      "27 1604208060000000000 1604208060000000000 1604208060000000000 -",
      "10 1604206860000000000 1604209800000000000 1604211000000000000 -",
      "11 1604206800000000000 1604209800000000000 1604211000000000000 -",
      "12 1604210340000000000 1604209800000000000 1604211000000000000 -",
      "13 1604210280000000000 1604209800000000000 1604211000000000000 -",
      "10 1604206800000000000 1604209800000000000 1604211000000000000 -",
      "11 1604210280000000000 1604209800000000000 1604211000000000000 -",
      "12 1604210460000000000 1604209800000000000 1604211000000000000 -",
      "13 1604210340000000000 1604209800000000000 1604211000000000000 -",
      "30 1604205000000000000 1604205000000000000 1604205000000000000 -",
      "31 1604205000000000000 1604205000000000000 1604205000000000000 -",
      "32 1591026600000000000 1591026600000000000 1591026600000000000 -",
      "33 1591023000000000000 1591023000000000000 1591023000000000000 -",
      "34 1604210280000000000 1604210280000000000 1604210280000000000 -",
      "35 1604206980000000000 1604206980000000000 1604206980000000000 -",
      "36 1604209680000000000 1604209800000000000 1604209620000000000 -"
    };
  REQUIRE(v.rows() == static_cast<std::int64_t>(want.size()));
  for (std::size_t r = 0; r < want.size(); ++r) {
    INFO("row " << r);
    CHECK(vrow(v, r) == want[r]);
  }
}

// O5: Session owns the batches and passes them to the site extractor on every add; the site keeps none between calls.
// frugal: verifies ISS-356
TEST_CASE("site: each add writes only the batches Session passes it; taken batches stay unchanged", "[bed_rows][iss356]") {
  Session rb(emory());
  const string v = msh("ORU^R01", "2.6") + kPid + kPv1 + vitals_obr() + "OBX|1|NM|1^HR^MDC||72\r";
  REQUIRE(rb.add(v).err == SessionErr::ok);
  const SessionOutputs t = rb.take();
  REQUIRE(bed_of(t, "vitals")->rows() == 1);
  REQUIRE(t.visit_to_bed.rows() == 1);
  REQUIRE(rb.add(v).err == SessionErr::ok);
  REQUIRE(rb.add(msh("ADT^A01", "2.6") + "EVN|A01|20240102030000-0500\r" + kPid + kPv1).err == SessionErr::ok);
  REQUIRE(rb.add("garbage").err == SessionErr::parse);
  CHECK(bed_of(t, "vitals")->rows() == 1);
  CHECK(t.visit_to_bed.rows() == 1);
  CHECK(t.adt_events.rows() == 0);
  CHECK(t.message_error.rows() == 0);
  const SessionOutputs& o = rb.outputs();
  CHECK(bed_of(o, "vitals")->rows() == 1);
  CHECK(o.adt_events.rows() == 1);
  CHECK(o.message_error.rows() == 1);
  CHECK(o.visit_to_bed.rows() == 0);   // frugal: verifies ISS-476  take() keeps the ADT state: the same patient and bed are unchanged
  CHECK(rb.report().visit_to_bed.unchanged == 2);
}

// DES-056: a `header` slot moves its recipe input; the raw columns keep their fields; another segment is refused.
// frugal: verifies DES-056
TEST_CASE("site: a profile header slot moves a recipe's input field, raw columns keep theirs", "[bed_rows][des056]") {
  string j = emory_json();
  j.insert(1, R"("header":{"pid_3":{"field":"PID.2","outputs":["mrn"],"recipe":"pid_3"}},)");
  Session rb(load(j));
  const string pid = "PID|1|ALT9^^^^MR|MRN7^^^^MR||DOE^JANE^Q^^^^L||19800101|F||||||||||V77\r";
  REQUIRE(rb.add(msh("ADT^A01", "2.6") + "EVN|A01|20240102030000-0500\r" + pid + kPv1).err == SessionErr::ok);
  const RecordBatch& a = rb.outputs().adt_events;
  REQUIRE(a.rows() == 1);
  CHECK(str(a, "patient_id", 0) == "ALT9");
  const RecordBatch& p = rb.outputs().visit_to_bed;
  REQUIRE(p.rows() == 1);
  CHECK(str(p, "patient_id", 0) == "ALT9");
  CHECK(str(p, "patient_id_raw", 0) == "MRN7^^^^MR");
  string other = emory_json();
  other.insert(1, R"("header":{"pid_3":{"field":"PV1.3","outputs":["mrn"],"recipe":"pid_3"}},)");
  CHECK_THROWS_AS(Session(load(other)), std::invalid_argument);
}

// DES-056: only multiple_msh and missing_pid may be left out of `rejects`; a left-out code does not reject.
// frugal: verifies DES-056
// frugal: verifies ISS-356
TEST_CASE("site: rejects left out of the profile list do not apply (multiple_msh, missing_pid)", "[bed_rows][des056]") {
  string j = emory_json();
  j.insert(1, R"("rejects":["utf8","parse"],)");
  Session rb(load(j));
  const auto a = rb.add(msh("ADT^A02", "2.6") + "EVN|A02|20240102040000-0500\r" + kPv1);
  CHECK(a.err == SessionErr::ok);
  CHECK(a.rows == 1);
  CHECK(err(rb, SessionErr::missing_pid) == 0);
  CHECK(rb.outputs().adt_events.rows() == 1);
  CHECK(rb.report().visit_to_bed.dropped_no_pid == 1);
  const auto v = rb.add(msh("ORU^R01", "2.6") + kPid + kPv1 + vitals_obr() + "OBX|1|NM|1^HR^MDC||72\r" + msh("ORU^R01", "2.6"));
  CHECK(v.err == SessionErr::ok);
  CHECK(v.rows == 1);
  CHECK(err(rb, SessionErr::multiple_msh) == 0);
  CHECK(rb.outputs().message_error.rows() == 0);
  Session all(emory());   // no `rejects`: all four apply
  CHECK(all.add(msh("ADT^A02", "2.6") + "EVN|A02|20240102040000-0500\r" + kPv1).err == SessionErr::missing_pid);
  CHECK(all.add(msh("ORU^R01", "2.6") + kPid + kPv1 + vitals_obr() + msh("ORU^R01", "2.6")).err == SessionErr::multiple_msh);
}

// ISS-357: a bed message's visit_to_bed text items read the first PID and PV1 when it repeats them.
// ISS-474 (F6): an ADT message's repeats are pairs of their own, each read from its own segments only.
// frugal: verifies ISS-357
// frugal: verifies ISS-474
TEST_CASE("site: a bed message's visit_to_bed reads the first PID and PV1; an ADT message's repeats are pairs", "[bed_rows][iss357][iss474]") {
  const string pid2 = "PID|1||MRN9^^^^MR||ROE^JOHN^^^^^L||19800101|F||||||||||V99\r";
  const string pv1a = "PV1|1|I|EUH-4TN-T434|||EUH-4TN-T435|||||||||||||VPV1\r";
  const string pv1b = "PV1|1|O|EUH-5TN-T500|||EUH-5TN-T501|||||||||||||VPV2\r";
  Session bed(emory());
  REQUIRE(bed.add(msh("ORU^R01", "2.6") + kPid + pid2 + pv1a + pv1b + vitals_obr() + "OBX|1|NM|1^HR^MDC||72\r").err == SessionErr::ok);
  const RecordBatch& p = bed.outputs().visit_to_bed;
  REQUIRE(p.rows() == 1);
  CHECK(str(p, "patient_id_raw", 0) == "MRN7^^^^MR");
  CHECK(str(p, "patient_name", 0) == "DOE^JANE^Q^^^^L");
  CHECK(str(p, "patient_class", 0) == "I");
  CHECK(str(p, "bed_raw", 0) == "EUH-4TN-T434");
  CHECK(str(p, "visit_id_pv119", 0) == "VPV1");
  CHECK(err(bed, SessionErr::duplicate_segment) == 2);
  // ADT: PID PID PV1 PV1 = (MRN7, no PV1), (MRN9, PV1a), (MRN9, PV1b): a second PV1 opens a pair with the same PID (Q4)
  Session rb(emory());
  REQUIRE(rb.add(msh("ADT^A02", "2.6") + "EVN|A02|20240102040000-0500\r" + kPid + pid2 + pv1a + pv1b).err == SessionErr::ok);
  const RecordBatch& a = rb.outputs().adt_events;
  REQUIRE(a.rows() == 3);
  CHECK(str(a, "patient_id", 0) == "MRN7");
  CHECK(str(a, "bed_raw", 0) == std::nullopt);
  CHECK(str(a, "patient_id", 1) == "MRN9");
  CHECK(str(a, "bed_raw", 1) == "EUH-4TN-T434");
  CHECK(str(a, "visit_id_pv119", 1) == "VPV1");
  CHECK(str(a, "prior_bed_raw", 1) == "EUH-4TN-T435");
  CHECK(str(a, "prior_bed_id", 1) == "T435-01");
  CHECK(str(a, "patient_id", 2) == "MRN9");
  CHECK(str(a, "bed_raw", 2) == "EUH-5TN-T500");
  CHECK(str(a, "prior_bed_raw", 2) == "EUH-5TN-T501");
  CHECK(str(a, "visit_id_pv119", 2) == "VPV2");
  for (std::size_t r = 0; r < 3; ++r) CHECK(i64(a, "event_time_ns", r) == i64(a, "event_time_ns", 0));
  CHECK(err(rb, SessionErr::missing_segment) == 1);
  CHECK(err(rb, SessionErr::duplicate_segment) == 0);
  const RecordBatch& q = rb.outputs().visit_to_bed;
  REQUIRE(q.rows() >= 2);
  CHECK(str(q, "patient_name", q.rows() - 1) == "ROE^JOHN^^^^^L");
}

// ISS-357 (owner 2026-11-18): a raw-slice column takes the first NON-EMPTY occurrence of its field: a later PV1/PID fills a field
// the first one leaves empty, as in the bed rows; derived (recipe) columns still read the first PV1/PID. Bed messages only: an ADT
// message's pair reads its own segments (ISS-474, F6).
// frugal: verifies ISS-357
// frugal: verifies ISS-474
TEST_CASE("site: a field empty in the first PV1/PID is taken from a later one (raw slices)", "[bed_rows][iss357]") {
  const string pid2 = "PID|1||MRN9^^^^MR||ROE^JOHN^^^^^L||19800101|F||||||||||V99\r";
  const string pid0 = "PID|1||MRN7^^^^MR||||19800101|F||||||||||V77\r";   // PID-5 empty
  const string pv1b = "PV1|1|O|EUH-5TN-T500|||EUH-5TN-T501|||||||||||||VPV2\r";
  Session rb(emory());
  REQUIRE(rb.add(msh("ORU^R01", "2.6") + pid0 + pid2 + kPv1 + pv1b + vitals_obr() + "OBX|1|NM|1^HR^MDC||72\r").err == SessionErr::ok);
  const RecordBatch& p = rb.outputs().visit_to_bed;
  REQUIRE(p.rows() == 1);
  CHECK(str(p, "patient_name", 0) == "ROE^JOHN^^^^^L");    // the first PID has no PID-5
  CHECK(str(p, "family_name", 0) == std::nullopt);          // recipe input: the first PID's PID-5
  CHECK(str(p, "patient_id_raw", 0) == "MRN7^^^^MR");
  Session adt(emory());
  REQUIRE(adt.add(msh("ADT^A02", "2.6") + "EVN|A02|20240102040000-0500\r" + pid0 + kPv1 + pid2 + pv1b).err == SessionErr::ok);
  const RecordBatch& a = adt.outputs().adt_events;
  REQUIRE(a.rows() == 2);
  CHECK(str(a, "prior_bed_raw", 0) == std::nullopt);   // its own PV1 has no PV1-6
  CHECK(str(adt.outputs().visit_to_bed, "patient_name", 0) == std::nullopt);   // its own PID has no PID-5
}

// ISS-357: an empty message is a parse reject whose message_error text is "" (a non-nullable column), not null.
// frugal: verifies ISS-357
TEST_CASE("site: an empty message gives a message_error row with text \"\"", "[bed_rows][iss357]") {
  Session rb(emory());
  REQUIRE(rb.add("", 5).err == SessionErr::parse);
  const RecordBatch& e = rb.outputs().message_error;
  REQUIRE(e.rows() == 1);
  CHECK(str(e, "text", 0) == "");
  CHECK(str(e, "code", 0) == "parse");
  CHECK(str(e, "control_id", 0) == std::nullopt);
  CHECK(str(e, "hl7_type", 0) == std::nullopt);
  CHECK(i64(e, "msg_time_ns", 0) == std::nullopt);
  CHECK(i64(e, "source_offset", 0) == 5);
  CHECK(i32(e, "source_length", 0) == 0);
  CHECK_FALSE(b8(e, "truncated", 0));
}

// ISS-357: a repeated MSH-10 counts errors.shape once per message (header), not again per text item; every row stores rep 1.
// frugal: verifies ISS-357
TEST_CASE("site: a repeated MSH-10 counts errors.shape once", "[bed_rows][iss357]") {
  Session rb(emory());
  REQUIRE(rb.add(msh("ADT^A01", "2.6", "20240102030405-0500", "A~B") + "EVN|A01|20240102030000-0500\r" + kPid + kPv1).err ==
          SessionErr::ok);
  CHECK(err(rb, SessionErr::shape) == 1);
  CHECK(str(rb.outputs().adt_events, "control_id", 0) == "A");
  CHECK(str(rb.outputs().visit_to_bed, "control_id", 0) == "A");
  REQUIRE(rb.add(msh("ORM^O01", "2.6", "20240102030405-0500", "U~V") + kPid + kPv1).err == SessionErr::ok);
  CHECK(err(rb, SessionErr::shape) == 1);   // an unrouted message reads no header
  CHECK(str(rb.outputs().message_unrouted, "control_id", 0) == "U");
}

// ISS-395: a dispatch ref tag the message lacks (PV1) is looked up once per message, not once per OBR: the user-mode instructions of
// add() grow linearly with the OBR count (no PV1: before, one scan of all segments per OBR, quadratic).
#if defined(__linux__)
namespace {
long perf_instr_open() {
  perf_event_attr a{};
  a.type = PERF_TYPE_HARDWARE;
  a.size = sizeof a;
  a.config = PERF_COUNT_HW_INSTRUCTIONS;
  a.disabled = 1;
  a.exclude_kernel = 1;
  a.exclude_hv = 1;
  return syscall(SYS_perf_event_open, &a, 0, -1, -1, 0);
}
std::uint64_t instr_of_add(Session& s, const string& msg) {
  const int fd = static_cast<int>(perf_instr_open());
  if (fd < 0) return 0;
  ioctl(fd, PERF_EVENT_IOC_RESET, 0);
  ioctl(fd, PERF_EVENT_IOC_ENABLE, 0);
  s.add(msg);
  ioctl(fd, PERF_EVENT_IOC_DISABLE, 0);
  std::uint64_t n = 0;
  if (read(fd, &n, sizeof n) != static_cast<ssize_t>(sizeof n)) n = 0;
  close(fd);
  return n;
}
}  // namespace

// frugal: verifies ISS-395
TEST_CASE("site: dispatch cost per OBR does not grow with the segment count when a ref segment is absent", "[bed_rows][iss395]") {
  string j = emory_json();
  const string d = "\"dispatch\":[";
  const auto dp = j.find(d);
  REQUIRE(dp != string::npos);
  j.insert(dp + d.size(), R"({"field":"OBR.4","id":"neuro","kind":"neuro","requires":{"field":"PV1.2","when":{"c1":"X"}},)"
                          R"("when":{"c1":"99999"}},)");
  const string k = "\"kinds\":{";
  const auto kp = j.find(k);
  REQUIRE(kp != string::npos);
  j.insert(kp + k.size(), R"("neuro":{"map":"header","record":"numeric_sample"},)");
  const auto site = load(j);
  auto msg = [](int n) {
    string m = msh("ORU^R01", "2.6");
    for (int i = 0; i < n; ++i) m += obr4("99999", i % 60);
    return m;
  };
  Session s(site);
  s.add(msg(4));   // warm: the dispatch memo, the buffers
  const std::uint64_t c1 = instr_of_add(s, msg(400)), c2 = instr_of_add(s, msg(800)), c3 = instr_of_add(s, msg(1600));
  if (c1 == 0 || c2 == 0 || c3 == 0) SKIP("perf_event_open unavailable");
  INFO(c1 << " " << c2 << " " << c3);
  CHECK(c3 - c2 < 3 * (c2 - c1));   // linear: about 2x; quadratic: about 4x
}
#endif

// ISS-396: more distinct OBX-3 texts in one message than the memo cap still decode every OBX (entries past the cap get no lookup slot).
// frugal: verifies ISS-396
TEST_CASE("site: a message with more distinct OBX-3 texts than the memo cap keeps its rows", "[bed_rows][iss396]") {
  auto run = [](int junk) {
    string m = msh("ORU^R01", "2.6") + obr4("196616", 5);
    for (int i = 0; i < junk; ++i) m += "OBX|" + std::to_string(i + 1) + "|ST|X" + std::to_string(i) + "^N^MDC||v\r";
    m += alarm_obx(7) + alarm_obx(8);
    Session s(emory());
    const auto r = s.add(m);
    const RecordBatch* b = bed_of(s.outputs(), "alarm");
    return std::make_pair(r.err, b ? b->rows() : std::size_t{0});
  };
  const auto base = run(0);
  REQUIRE(base.first == SessionErr::ok);
  REQUIRE(base.second == 2);
  const int junk = static_cast<int>(derived_memo_entries(*emory())) + 300;   // an alarm OBR makes one row per OBX
  const auto big = run(junk);
  CHECK(static_cast<int>(big.first) == static_cast<int>(base.first));
  CHECK(big.second == static_cast<std::size_t>(junk) + base.second);
}

// ISS-397 (b): an outlier message frees the parse index; the messages after it decode as before.
// frugal: verifies ISS-397
TEST_CASE("session: messages after an outlier message decode as before", "[bed_rows][iss397]") {
  const string small = msh("ORU^R01", "2.6") + obr4("196616", 5) + alarm_obx(1);
  string big = msh("ORU^R01", "2.6") + obr4("196616", 5);
  for (int i = 0; i < 400; ++i) big += alarm_obx(i);
  Session s(emory());
  for (int i = 0; i < 20; ++i) REQUIRE(s.add(small).err == SessionErr::ok);
  REQUIRE(s.add(big).err == SessionErr::ok);
  for (int i = 0; i < 3; ++i) REQUIRE(s.add(small).err == SessionErr::ok);
  const RecordBatch* b = bed_of(s.outputs(), "alarm");
  REQUIRE(b != nullptr);
  CHECK(b->rows() == 20 + 400 + 3);
}

namespace {
std::size_t col_capacity(const RecordBatch& b) {
  std::size_t n = 0;
  for (std::size_t i = 0; i < b.column_count(); ++i) n += b.column(i).data.capacity() + b.column(i).offsets.capacity();
  return n;
}
// ISS-568: give() walks (scrubs) only a table with rows: the white-box fills below close their poked cells as n rows of every column
void close_fake_rows(RecordBatch& b, std::int64_t n) {
  for (std::size_t i = 0; i < b.column_count(); ++i) const_cast<Column&>(b.column(i)).length = n;
  b.end_rows(static_cast<std::size_t>(n));
}
}  // namespace

// ISS-397 (b): a batch table far over the slot's running typical capacity is freed, not kept as the spare.
// frugal: verifies ISS-397
TEST_CASE("batch pool: an outlier table is not kept as the spare", "[bed_rows][iss397]") {
  auto pool = std::make_shared<BatchPool>(1);
  auto grow = [](RecordBatch& b, std::size_t n) { const_cast<Column&>(b.column(0)).data.resize(n), close_fake_rows(b, 1); };
  std::size_t small_cap = 0;
  {
    RecordBatch s = BatchPool::make(pool, 0, 0, nullptr);
    grow(s, 100);
    small_cap = col_capacity(s);
  }
  for (const bool marked : {true, false}) {
    {
      RecordBatch held = BatchPool::make(pool, 0, 0, nullptr);   // takes the spare
      RecordBatch big = BatchPool::make(pool, 0, 0, nullptr);    // a miss
      grow(big, 1 << 20);
      REQUIRE(col_capacity(big) > 100 * small_cap);
      grow(held, 100);
      if (marked) big.mark_oversized();
    }   // big is given first, then held
    const RecordBatch next = BatchPool::make(pool, 0, 0, nullptr);
    // unmarked: the larger table is the spare; marked: freed, the spare is the small table
    CHECK((col_capacity(next) > 100 * small_cap) == !marked);
  }
}

// ISS-397 (c): the bytes of a table returned to the pool are zeroed (the reused spare holds no value of the earlier batch).
// frugal: verifies ISS-397
TEST_CASE("batch pool: a returned table is zeroed", "[bed_rows][iss397]") {
  auto pool = std::make_shared<BatchPool>(1);
  {
    RecordBatch b = BatchPool::make(pool, 0, 0, nullptr);
    Column& c = const_cast<Column&>(b.column(0));
    c.data.assign(64, 0xAB);
    close_fake_rows(b, 1);
  }
  RecordBatch next = BatchPool::make(pool, 0, 0, nullptr);   // the spare (rows reset, buffers kept)
  Column& c = const_cast<Column&>(next.column(0));
  REQUIRE(c.data.capacity() >= 64);
  bool zero = true;
  for (std::size_t i = 0; i < 64; ++i) zero = zero && c.data.data()[i] == 0;
  CHECK(zero);
}

// ISS-563: give() zeroes and resets in one walk (make() no longer resets a spare): a reused table holds no values (lengths 0,
// validity and data empty, offsets {0}, children likewise), no earlier byte of a variable-width column or of a child, and a
// narrower later batch leaves the wider earlier one's bytes zero.
// frugal: verifies ISS-397, ISS-563
TEST_CASE("batch pool: a returned table comes back reset and zeroed, children and narrower reuse too", "[bed_rows][iss397]") {
  auto pool = std::make_shared<BatchPool>(1);
  auto all_zero = [](const Column& c, std::size_t n) {
    for (std::size_t i = 0; i < n; ++i)
      if (c.data.data()[i] != 0) return false;
    return true;
  };
  auto fill = [](RecordBatch& b, std::size_t bytes) {
    Column& c = const_cast<Column&>(b.column(0));
    c.length = 2;
    c.validity.assign(1, 0x3);
    c.data.assign(bytes, 0xAB);
    c.offsets.assign({0, 3, static_cast<std::int64_t>(bytes)});
    if (c.children.empty()) c.children.emplace_back();
    Column& ch = c.children[0];
    ch.length = 5;
    ch.data.assign(bytes / 2, 0xCD);
    ch.offsets.assign({0, static_cast<std::int64_t>(bytes / 2)});
    close_fake_rows(b, 2);
  };
  auto check_reset = [](const Column& c) {
    CHECK(c.length == 0);
    CHECK(c.validity.empty());
    CHECK(c.data.empty());
    REQUIRE(c.offsets.size() == 1);
    CHECK(c.offsets[0] == 0);
    REQUIRE(c.children.size() == 1);
    CHECK(c.children[0].length == 0);
    CHECK(c.children[0].data.empty());
    REQUIRE(c.children[0].offsets.size() == 1);
    CHECK(c.children[0].offsets[0] == 0);
  };
  {
    RecordBatch b = BatchPool::make(pool, 0, 0, nullptr);
    fill(b, 64);
  }
  {
    RecordBatch b = BatchPool::make(pool, 0, 0, nullptr);   // the spare
    const Column& c = b.column(0);
    check_reset(c);
    REQUIRE(c.data.capacity() >= 64);
    REQUIRE(c.children[0].data.capacity() >= 32);
    CHECK(all_zero(c, 64));
    CHECK(all_zero(c.children[0], 32));
    fill(b, 8);   // a narrower batch on the same table
  }
  const RecordBatch next = BatchPool::make(pool, 0, 0, nullptr);
  const Column& c = next.column(0);
  check_reset(c);
  CHECK(all_zero(c, 64));
  CHECK(all_zero(c.children[0], 32));
}

// ISS-568: give() skips the scrub walk only for a batch never written. A table whose rows were written through the appenders and
// then discarded (an open row cut by discard_open_rows, the OpenRowsGuard path; closed rows cut by truncate_rows(0), a failed
// message) comes back reset, and no byte of the discarded values is readable in the reused spare (S6).
// frugal: verifies ISS-568
TEST_CASE("batch pool: a 0-row table whose rows were written and discarded comes back reset and zeroed", "[bed_rows][iss397][iss568]") {
  const int kind = HL7C_RECORD_MESSAGE_ERROR;   // string and integer columns only
  auto write_row = [](RecordBatch& b) {
    for (std::size_t i = 0; i < b.column_count(); ++i) {
      const hl7c_type t = b.column(i).desc.type;
      if (t == HL7C_T_STRING) b.append_bytes(i, "SECRET-0123456789-ABCDEFGHIJ");
      else if (t == HL7C_T_BOOL) b.append_int(i, 1);
      else b.append_int(i, 0x5A5A5A);
    }
  };
  for (const bool closed : {false, true}) {
    CAPTURE(closed);
    auto pool = std::make_shared<BatchPool>(1);
    std::vector<std::size_t> used;   // bytes each column's data held before the cut
    {
      RecordBatch b = BatchPool::make(pool, 0, kind, nullptr);
      write_row(b);
      if (closed) {
        b.end_row();
        write_row(b);
        b.end_row();
        write_row(b);   // and an open row
        REQUIRE(b.rows() == 2);
      }
      for (std::size_t i = 0; i < b.column_count(); ++i) used.push_back(b.column(i).data.size());
      if (closed) b.truncate_rows(0);
      else b.discard_open_rows();
      REQUIRE(b.rows() == 0);
    }   // given back with 0 rows: no scrub walk
    const RecordBatch next = BatchPool::make(pool, 0, kind, nullptr);   // the spare
    REQUIRE(next.column_count() == used.size());
    for (std::size_t i = 0; i < next.column_count(); ++i) {
      CAPTURE(i);
      const Column& c = next.column(i);
      CHECK(c.length == 0);
      CHECK(c.validity.empty());
      CHECK(c.data.empty());
      CHECK(c.offsets.size() <= 1);
      if (!c.offsets.empty()) CHECK(c.offsets[0] == 0);
      REQUIRE(used[i] > 0);
      REQUIRE(c.data.capacity() >= used[i]);
      bool zero = true;
      for (std::size_t k = 0; k < used[i]; ++k) zero = zero && c.data.data()[k] == 0;
      CHECK(zero);
    }
  }
}

// ISS-568: a C++ caller appends cells to a batch from take() and drops it without end_row (rows() stays 0). The batch is marked
// written, so give() scrubs it: the take() that hands the table out again gets it reset, the dropped cells' bytes zero. (Without
// the written flag the table went back unscrubbed: the debug/ASan check aborts, a release build hands out a non-reset table.)
// frugal: verifies ISS-568
TEST_CASE("batch pool: a taken batch dropped with cells but no end_row comes back reset and zeroed", "[bed_rows][iss397][iss568]") {
  Session s(emory());
  std::vector<std::size_t> used;
  {
    SessionOutputs o = s.take();
    RecordBatch& b = o.message_error;   // string and integer columns only
    for (std::size_t i = 0; i < b.column_count(); ++i) {
      const hl7c_type t = b.column(i).desc.type;
      if (t == HL7C_T_STRING) b.append_bytes(i, "SECRET-0123456789-ABCDEFGHIJ");
      else b.append_int(i, t == HL7C_T_BOOL ? 1 : 0x5A5A5A);
      used.push_back(b.column(i).data.size());
    }
    REQUIRE(b.rows() == 0);
  }   // dropped with an open row: back to the pool's message_error slot
  s.take();   // the session's next batches come from the pool: message_error is the dropped table
  const SessionOutputs o = s.take();
  const RecordBatch& b = o.message_error;
  REQUIRE(b.column_count() == used.size());
  CHECK(b.rows() == 0);
  for (std::size_t i = 0; i < b.column_count(); ++i) {
    CAPTURE(i);
    const Column& c = b.column(i);
    CHECK(c.length == 0);
    CHECK(c.validity.empty());
    CHECK(c.data.empty());
    CHECK(c.offsets.size() <= 1);
    if (!c.offsets.empty()) CHECK(c.offsets[0] == 0);
    REQUIRE(used[i] > 0);
    REQUIRE(c.data.capacity() >= used[i]);   // the same table (its buffers kept)
    bool zero = true;
    for (std::size_t k = 0; k < used[i]; ++k) zero = zero && c.data.data()[k] == 0;
    CHECK(zero);
  }
}

// ISS-568: the pool's lock (a flag in place of std::mutex): threads making and giving back tables of one slot at once, with rows
// and without, always get a reset table (run under TSan by the sanitizer matrix).
// frugal: verifies ISS-568
TEST_CASE("batch pool: concurrent make and give on one slot", "[bed_rows][iss237][iss568]") {
  auto pool = std::make_shared<BatchPool>(1);
  constexpr int kThreads = 4, kIters = 2000;
  std::atomic<int> bad{0};
  std::vector<std::thread> th;
  for (int t = 0; t < kThreads; ++t)
    th.emplace_back([&, t] {
      for (int i = 0; i < kIters; ++i) {
        RecordBatch b = BatchPool::make(pool, 0, HL7C_RECORD_MESSAGE_ERROR, nullptr);
        for (std::size_t c = 0; c < b.column_count(); ++c)
          if (b.column(c).length != 0 || !b.column(c).data.empty()) ++bad;
        if ((i + t) % 2) {   // a row, so give() scrubs; else an empty give
          for (std::size_t c = 0; c < b.column_count(); ++c) {
            const hl7c_type ty = b.column(c).desc.type;
            if (ty == HL7C_T_STRING) b.append_bytes(c, "X");
            else b.append_int(c, ty == HL7C_T_BOOL ? 1 : i);
          }
          b.end_row();
        }
      }
    });
  for (auto& x : th) x.join();
  CHECK(bad == 0);
  pool->close();
}

// ISS-397 (a): opt-in max_message_bytes rejects a longer message as a counted too_large error (a message_error row); default no limit.
// frugal: verifies ISS-397
TEST_CASE("session: max_message_bytes rejects an over-size message as too_large", "[bed_rows][iss397]") {
  const string m = msh("ORU^R01", "2.6") + obr4("196616", 5) + alarm_obx(1);
  SessionOptions o;
  o.max_message_bytes = m.size();
  Session s(emory(), o);
  CHECK(s.add(m).err == SessionErr::ok);   // at the limit
  const auto r = s.add(m + "OBX|9|ST|X^N^MDC||v\r");
  CHECK(r.err == SessionErr::too_large);
  CHECK(err(s, SessionErr::too_large) == 1);
  CHECK(s.outputs().message_error.rows() == 1);
  CHECK(string(session_err_name(SessionErr::too_large)) == "too_large");
  Session free_(emory());   // default: no limit
  CHECK(free_.add(m + string(100000, ' ')).err != SessionErr::too_large);
}

// ISS-450: the site's options.max_message_bytes sets the limit; the Session's own overrides it; the loader wants a positive integer.
// frugal: verifies ISS-450
TEST_CASE("session: site options.max_message_bytes, overridden by the session's", "[bed_rows][iss450]") {
  const string m = msh("ORU^R01", "2.6") + obr4("196616", 5) + alarm_obx(1);
  const string big = m + "OBX|9|ST|X^N^MDC||v\r";
  auto with = [](const string& v) {
    string j = emory_json();
    const string key = "\"max_message_bytes\":" + v;
    const std::size_t at = j.find("\"options\":{");
    if (at != string::npos) j.insert(at + 11, key + ",");
    else j.insert(1, "\"options\":{" + key + "},");
    return j;
  };
  const auto site = load(with(std::to_string(m.size())));
  CHECK(site->max_message_bytes == static_cast<std::int64_t>(m.size()));
  Session s(site);
  CHECK(s.add(m).err == SessionErr::ok);   // at the limit
  CHECK(s.add(big).err == SessionErr::too_large);
  CHECK(err(s, SessionErr::too_large) == 1);
  CHECK(s.outputs().message_error.rows() == 1);
  SessionOptions o;   // the session's own limit wins over the site's
  o.max_message_bytes = big.size();
  Session wide(site, o);
  CHECK(wide.add(big).err == SessionErr::ok);
  o.max_message_bytes = m.size() - 1;
  Session narrow(site, o);
  CHECK(narrow.add(m).err == SessionErr::too_large);
  for (const char* bad : {"0", "-1"}) CHECK(load_site(with(bad)).error.code == SiteErr::bad_value);
  CHECK(load_site(with("\"1k\"")).error.code == SiteErr::wrong_type);
}

void test_fail_alloc_after(std::int64_t n);   // recipe_test.cpp: allocation failure injection
std::int64_t test_fail_alloc_left();

// frugal: verifies ISS-465
TEST_CASE("bed rows: a message that throws leaves no row and no count of it; the next message stores normally", "[bed_rows][iss465]") {
  // an unrouted OBR (a message_unrouted row) and three bed groups: a failure in a later group comes after earlier rows closed;
  // the alarm OBR-7 is a bad time (a time counter)
  const string m = msh("ORU^R01", "2.6") + kPid + kPv1 + "OBR|1||X|55555^unknown^L\rOBX|1|NM|1^HR^MDC||1\r" + vitals_obr() +
                   "OBX|1|NM|147842^MDC_ECG_HEART_RATE^MDC||72|bpm\r" +
                   "OBR|2||X|196616^MDC_EVT_ALARM^MDC|||2024XX02\rOBX|1|ST|196616^MDC_EVT_ALARM^MDC||ALM\r" +
                   "OBR|3||X|69121^MDC_OBS_WAVE_CTS^MDC|||20240102030405-0500|20240102030406-0500\r"
                   "OBX|1|NM|0^MDC_ATTR_TIME_PD_SAMP^MDC||4|ms\rOBX|2|NA|131330^MDC_ECG_ELEC_POTL_II^MDC|1|1^2^3^4^5^6^7^8|mV\r";
  const auto counters = [](const Session& rb) {
    std::map<string, std::int64_t> c;
    for_each_counter(rb.report(), rb.site(), [&c](const char* g, std::string_view k, std::int64_t v) { c[string(g) + "." + string(k)] = v; });
    return c;
  };
  const auto site = emory();
  Session ref(site);
  REQUIRE(ref.add(m, 0).err == SessionErr::ok);
  REQUIRE(ref.add(m, 1).err == SessionErr::ok);
  const string want = canon_of(ref.outputs());
  const auto want_counts = counters(ref);
  REQUIRE(ref.outputs().message_unrouted.rows() == 2);
  std::uint64_t terrs = 0;
  for (const std::uint64_t t : ref.report().time) terrs += t;
  REQUIRE(terrs > 0);
  std::size_t thrown = 0;
  for (std::int64_t k = 0;; ++k) {   // fail the k-th allocation of the second message, every k it reaches
    Session rb(site);
    REQUIRE(rb.add(m, 0).err == SessionErr::ok);
    const string before = canon_of(rb.outputs());
    const auto before_counts = counters(rb);
    bool threw = false;
    test_fail_alloc_after(k);
    try {
      rb.add(m, 1);
    } catch (const std::bad_alloc&) {
      threw = true;
    }
    const std::int64_t left = test_fail_alloc_left();
    test_fail_alloc_after(-1);
    if (left >= 0) break;   // the message made fewer than k + 1 allocations
    if (!threw) continue;   // the failure was absorbed inside the message
    ++thrown;
    INFO("failed allocation " << k);
    CHECK(canon_of(rb.outputs()) == before);
    CHECK(counters(rb) == before_counts);
    REQUIRE(rb.add(m, 1).err == SessionErr::ok);
    CHECK(canon_of(rb.outputs()) == want);
    CHECK(counters(rb) == want_counts);
  }
  CHECK(thrown > 0);
}

namespace {
// ISS-507: a site with options.visit_id_sources set (empty value: the shipped site)
std::shared_ptr<const Site> emory_sources(const string& value) {
  if (value.empty()) return emory();
  string j = emory_json();
  const string key = "\"visit_id_sources\":" + value;
  const std::size_t at = j.find("\"options\":{");
  if (at != string::npos) j.insert(at + 11, key + ",");
  else j.insert(1, "\"options\":{" + key + "},");
  return load(j);
}
}  // namespace

// ISS-507 (plan X3 option a): every record's visit_id follows the visit ID rule (options.visit_id_sources): adt_event and visit_to_bed
// of an ADT message, visit_to_bed of a bed message; the candidates visit_id_pid18 / visit_id_pv119 stay as sent. The bed records
// (numeric_sample, alarm, waveform_segment) have no visit_id column.
// frugal: verifies ISS-507
TEST_CASE("visit_id: every record follows options.visit_id_sources", "[bed_rows][iss507]") {
  struct Case {
    const char *pid18, *pv119;
  };
  const Case cases[] = {{"ACC1", "V1"}, {"", "V1"}, {"ACC1", ""}, {"", ""}};
  // the expected visit_id per (sources, case): the first source the message sends
  const std::pair<const char*, std::array<const char*, 4>> sources[] = {
      {"", {"V1", "V1", "ACC1", nullptr}},
      {"[\"PID-18\",\"PV1-19\"]", {"ACC1", "V1", "ACC1", nullptr}},
      {"[\"PV1-19\"]", {"V1", "V1", nullptr, nullptr}},
      {"[\"PID-18\"]", {"ACC1", nullptr, "ACC1", nullptr}},
  };
  const auto opt = [](const char* s) { return s ? std::optional<string>(s) : std::nullopt; };
  const auto sent = [](const char* s) { return *s ? std::optional<string>(s) : std::nullopt; };
  for (const auto& [src, want] : sources) {
    const auto site = emory_sources(src);
    for (std::size_t i = 0; i < 4; ++i) {
      INFO("sources " << src << " case " << i);
      const Case& k = cases[i];
      Session adt(site);
      REQUIRE(v2b_rows(adt, adt_mrg("A01", "P1", k.pid18, "", kBedX, k.pv119, "03")) == 1);
      const RecordBatch& e = adt.outputs().adt_events;
      const RecordBatch& p = adt.outputs().visit_to_bed;
      CHECK(str(e, "visit_id", 0) == opt(want[i]));
      CHECK(str(p, "visit_id", 0) == opt(want[i]));
      CHECK(str(e, "visit_id_pid18", 0) == sent(k.pid18));
      CHECK(str(e, "visit_id_pv119", 0) == sent(k.pv119));
      CHECK(str(p, "visit_id_pid18", 0) == sent(k.pid18));
      CHECK(str(p, "visit_id_pv119", 0) == sent(k.pv119));
      Session bed(site);
      const string oru = msh("ORU^R01", "2.6") + "PID|1||P1^^^^MR||DOE^JANE||19800101|F" + string(10, '|') + k.pid18 + "\rPV1|1|I|" +
                         kBedX + string(16, '|') + k.pv119 + "\r" + vitals_obr() + "OBX|1|NM|1^HR^MDC||72\r";
      REQUIRE(v2b_rows(bed, oru) == 1);
      CHECK(str(bed.outputs().visit_to_bed, "visit_id", 0) == opt(want[i]));
      CHECK(bed_of(bed.outputs(), "vitals")->rows() == 1);
    }
  }
}

// frugal: verifies ISS-508
TEST_CASE("visit_to_bed: a unit-only bed's displacement counts unit_displaced; start_time_ns follows the last move", "[bed_rows][iss508]") {
  Session rb(emory());
  const string unit = "EUH-ANES-CART^^^EUH";   // the recipe gives a hospital and a unit, no bed: bed "0" of the unit
  rb.add(adt_msg("A01", "P1", unit, "03"));
  CHECK(v2b_rows(rb, adt_msg("A01", "P2", unit, "04")) == 2);
  CHECK(str(rb.outputs().visit_to_bed, "bed_id", 0) == std::nullopt);
  CHECK(str(rb.outputs().visit_to_bed, "bed_unit", 0) != std::nullopt);
  CHECK(rb.report().visit_to_bed.unit_displaced == 1);
  CHECK(rb.report().visit_to_bed.displaced == 1);
  CHECK(v2b_rows(rb, adt_msg("A02", "P2", kBedX, "05")) == 1);   // a move
  CHECK(v2b_rows(rb, adt_msg("A03", "P2", kBedX, "06")) == 1);
  const RecordBatch& p = rb.outputs().visit_to_bed;
  REQUIRE(p.rows() == 5);
  CHECK(u8(p, "change", 3) == 1);
  CHECK(i64(p, "start_time_ns", 3) == std::nullopt);   // a move row is no closing row
  CHECK(u8(p, "change", 4) == 2);                      // A03: a stated end
  CHECK(i64(p, "start_time_ns", 4) == i64(p, "time_ns", 3));   // the last move row's time
  CHECK(rb.report().visit_to_bed.unit_displaced == 1);
}

// frugal: verifies ISS-511
TEST_CASE("visit_to_bed: a displacing message older than the occupant's placement, from the same source, is stale", "[bed_rows][iss511]") {
  // ISS-521: each same-source section first confirms the occupant's time (a repeat at that time: unchanged, no row)
  SECTION("same source: no row, stale, the occupant stays") {
    Session rb(emory());
    rb.add(adt_msg("A01", "MRN7", kBedX, "10"));
    rb.add(adt_msg("A08", "MRN7", kBedX, "10"));
    CHECK(v2b_rows(rb, adt_msg("A01", "MRN8", kBedX, "09")) == 0);
    CHECK(rb.report().visit_to_bed.stale == 1);
    CHECK(rb.report().visit_to_bed.displaced == 0);
    CHECK(rb.outputs().adt_events.rows() == 3);   // adt_event still logs it (REQ-078)
    CHECK(v2b_rows(rb, adt_msg("A08", "MRN7", kBedX, "11")) == 0);   // MRN7 is still in the bed
    CHECK(rb.report().adt_placements == 1);
  }
  SECTION("another source: no time test, it displaces") {
    Session rb(emory());
    rb.add(adt_msg("A01", "MRN7", kBedX, "10"));
    const string oru = msh("ORU^R01", "2.6", "20240102090000-0500") + "PID|1||MRN8^^^^MR\rPV1|1|I|" + kBedX + "\r" + vitals_obr() +
                       "OBX|1|NM|1^HR^MDC||72\r";
    CHECK(v2b_rows(rb, oru) == 2);
    CHECK(rb.report().visit_to_bed.stale == 0);
    CHECK(rb.report().visit_to_bed.displaced == 1);
  }
  // frugal: verifies ISS-527  F-I5: the end of a visit seen under another patient has the same-source time test: an older message
  // ends nothing (it would end the stay before it began); a newer one ends it (change 4) and starts the new patient's
  SECTION("an older message naming the occupant's own visit under another patient is stale; a newer one changes the visit's patient") {
    Session rb(emory());
    rb.add(adt_mrg("A01", "P1", "", "", kBedX, "V1", "10"));
    rb.add(adt_mrg("A08", "P1", "", "", kBedX, "V1", "10"));
    CHECK(v2b_rows(rb, adt_mrg("A08", "P2", "", "", kBedX, "V1", "09")) == 0);
    CHECK(rb.report().visit_to_bed.stale == 1);
    CHECK(v2b_rows(rb, adt_mrg("A08", "P2", "", "", kBedX, "V1", "11")) == 2);   // the visit seen under another patient (change 4)
    CHECK(u8(rb.outputs().visit_to_bed, "change", 1) == 4);
    CHECK(rb.report().visit_to_bed.stale == 1);
  }
  SECTION("a replayed stream (older times, other patients) stays stale message after message") {
    Session rb(emory());
    rb.add(adt_msg("A01", "MRN7", kBedX, "10"));
    rb.add(adt_msg("A08", "MRN7", kBedX, "10"));
    for (const char* p : {"MRN8", "MRN9", "MRN8"}) CHECK(v2b_rows(rb, adt_msg("A01", p, kBedX, "05")) == 0);
    CHECK(rb.report().visit_to_bed.stale == 3);
    CHECK(rb.report().adt_placements == 1);
  }
  SECTION("a null time: arrival order, it displaces") {
    Session rb(emory());
    rb.add(adt_msg("A01", "MRN7", kBedX, "10"));
    const string late = msh("ADT^A01", "2.6", "") + "EVN|A01\rPID|1||MRN8^^^^MR\rPV1|1|I|" + kBedX + "\r";
    CHECK(v2b_rows(rb, late) == 2);
    CHECK(rb.report().visit_to_bed.stale == 0);
  }
}

// ISS-521 (review F-I1): the stale test uses an occupant's time only once it is confirmed: another message of the same source (not
// the occupant's own) has reached it. No host clock, no constant.
// frugal: verifies ISS-521
TEST_CASE("visit_to_bed: the stale test uses only a confirmed placement time", "[bed_rows][iss521]") {
  const auto in2099 = [](string m) {   // the message's MSH-7 and EVN-2 in 2099
    for (std::size_t i = m.find("20240102"); i != string::npos; i = m.find("20240102", i)) m.replace(i, 8, "20990102");
    return m;
  };
  SECTION("a 2099 bed message, then normal messages of the same source for another patient in that bed: they displace") {
    Session rb(emory());
    rb.add(in2099(adt_msg("A01", "MRN7", kBedX, "03")));
    CHECK(v2b_rows(rb, adt_msg("A01", "MRN8", kBedX, "04")) == 2);   // MRN7 ends (change 4), MRN8 starts
    CHECK(rb.report().visit_to_bed.stale == 0);
    CHECK(rb.report().visit_to_bed.displaced == 1);
    CHECK(v2b_rows(rb, adt_msg("A01", "MRN9", kBedX, "05")) == 2);
    CHECK(rb.report().visit_to_bed.stale == 0);
    CHECK(rb.report().adt_placements == 1);
  }
  SECTION("a 2099 placement's visit can still move and end through that source") {
    Session rb(emory());
    rb.add(in2099(adt_mrg("A01", "P1", "", "", kBedX, "V1", "03")));
    CHECK(v2b_rows(rb, adt_mrg("A02", "P1", "", "", kBedY, "V1", "04")) == 1);   // move
    CHECK(v2b_rows(rb, adt_mrg("A03", "P1", "", "", kBedY, "V1", "05")) == 1);   // end
    CHECK(rb.report().visit_to_bed.stale == 0);
    CHECK(rb.report().adt_placements == 0);
  }
  SECTION("occupant at t, a confirming message at t or later, then a late message: stale") {
    for (const char* hh : {"10", "11"}) {
      INFO("confirming hour " << hh);
      Session rb(emory());
      rb.add(adt_msg("A01", "MRN7", kBedX, "10"));
      rb.add(adt_msg("A01", "MRN5", kBedY, hh));   // another message of the same source reaches 10:00
      CHECK(v2b_rows(rb, adt_msg("A01", "MRN8", kBedX, "09")) == 0);
      CHECK(rb.report().visit_to_bed.stale == 1);
      CHECK(rb.report().visit_to_bed.displaced == 0);
    }
  }
  SECTION("occupant at t, then immediately a late message: it displaces (the accepted cost)") {
    Session rb(emory());
    rb.add(adt_msg("A01", "MRN7", kBedX, "10"));
    CHECK(v2b_rows(rb, adt_msg("A01", "MRN8", kBedX, "09")) == 2);
    CHECK(rb.report().visit_to_bed.stale == 0);
    CHECK(rb.report().visit_to_bed.displaced == 1);
  }
  SECTION("a message of another source, or a rolled-back message, confirms nothing") {
    Session rb(emory());
    rb.add(adt_msg("A01", "MRN7", kBedX, "10"));
    const string oru = msh("ORU^R01", "2.6", "20240102110000-0500") + "PID|1||MRN5^^^^MR\rPV1|1|I|" + kBedY + "\r" + vitals_obr() +
                       "OBX|1|NM|1^HR^MDC||72\r";
    CHECK(v2b_rows(rb, oru) == 1);   // source pid / obx: not the ADT source
    CHECK(v2b_rows(rb, adt_msg("A01", "MRN8", kBedX, "09")) == 2);
    CHECK(rb.report().visit_to_bed.stale == 0);
    detail::AdtState st;   // a rolled-back message of the same source confirms nothing; the same message committed does
    SessionReport::V2b c;
    const auto obs = [&](const char* p, const char* b, std::int64_t t) {
      detail::AdtState::Obs o;
      o.patient = p;
      o.bed = {b, "H", "U", b, b};
      o.time = t;
      return st.observe(o, c).size();
    };
    st.mark();
    CHECK(obs("P1", "X1", 100) == 1);
    st.commit();
    st.mark();
    CHECK(obs("P5", "X2", 100) == 1);
    st.roll_back();
    st.mark();
    CHECK(obs("P2", "X1", 50) == 2);   // unconfirmed: displaces
    st.commit();
    st.mark();
    CHECK(obs("P5", "X2", 60) == 1);   // confirms P2's 50
    st.commit();
    st.mark();
    CHECK(obs("P3", "X1", 40) == 0);
    st.commit();
    CHECK(c.stale == 1);
  }
}

// frugal: verifies ISS-512
TEST_CASE("visit_to_bed: an A03 for a visit with no placement ends the patient's placement in the PV1-3 bed", "[bed_rows][iss512]") {
  SECTION("another visit ID, the same bed: an end row with the placement's visit ID") {
    Session rb(emory());
    rb.add(adt_mrg("A01", "P1", "", "", kBedX, "V1", "03"));
    CHECK(v2b_rows(rb, adt_mrg("A03", "P1", "", "", kBedX, "V2", "04")) == 1);
    const RecordBatch& p = rb.outputs().visit_to_bed;
    CHECK(u8(p, "change", 1) == 2);
    CHECK(str(p, "visit_id", 1) == "V1");
    CHECK(i64(p, "start_time_ns", 1) == i64(p, "time_ns", 0));
    CHECK(rb.report().visit_to_bed.end_by_bed == 1);
    CHECK(rb.report().adt_placements == 0);
  }
  SECTION("another bed, or an unknown patient: no row, unchanged") {
    Session rb(emory());
    rb.add(adt_mrg("A01", "P1", "", "", kBedX, "V1", "03"));
    CHECK(v2b_rows(rb, adt_mrg("A03", "P1", "", "", kBedY, "V2", "04")) == 0);
    CHECK(v2b_rows(rb, adt_mrg("A03", "P9", "", "", kBedX, "V2", "05")) == 0);
    CHECK(rb.report().visit_to_bed.unchanged == 2);
    CHECK(rb.report().visit_to_bed.end_by_bed == 0);
    CHECK(rb.report().adt_placements == 1);
  }
  SECTION("a placeholder stay ended by an A03 with a visit ID") {
    Session rb(emory());
    rb.add(adt_msg("A01", "P1", kBedX, "03"));
    CHECK(v2b_rows(rb, adt_mrg("A03", "P1", "", "", kBedX, "V2", "04")) == 1);
    const RecordBatch& p = rb.outputs().visit_to_bed;
    CHECK(u8(p, "change", 1) == 2);
    CHECK(str(p, "visit_id", 1) == std::nullopt);   // the start row's (none)
    CHECK(rb.report().visit_to_bed.end_by_bed == 1);
    CHECK(rb.report().adt_placements == 0);
  }
}

// frugal: verifies ISS-513
TEST_CASE("visit_to_bed: a PID ID and an OBX ID of one bed message are one placement", "[bed_rows][iss513]") {
  Session rb(emory());
  const auto oru = [](const string& pid, const string& obx, const string& ts) {
    string m = msh("ORU^R01", "2.6", ts) + (pid.empty() ? string() : "PID|1||" + pid + "^^^^MR\r") + "PV1|1|I|" + kBedX + "\r" +
               vitals_obr();
    if (!obx.empty()) m += "OBX|1|ST|3426^MRN^CAPSULE||" + obx + "\r";
    return m + "OBX|2|NM|1^HR^MDC||72\r";
  };
  CHECK(v2b_rows(rb, oru("P1", "OBX1", "20240102030000-0500")) == 1);   // one start row
  CHECK(rb.report().visit_to_bed.pid_conflict == 1);
  CHECK(rb.report().adt_placements == 1);
  CHECK(v2b_rows(rb, oru("P3", "", "20240102040000-0500")) == 2);       // a third patient: one end row, one start row
  const RecordBatch& p = rb.outputs().visit_to_bed;
  CHECK(u8(p, "change", 1) == 4);
  CHECK(str(p, "patient_id", 1) == "P1");
  CHECK(u8(p, "change", 2) == 0);
  CHECK(rb.report().adt_placements == 1);   // one open placement in the bed
  CHECK(v2b_rows(rb, oru("P1", "", "20240102050000-0500")) == 2);       // the first patient back: a start row
  CHECK(u8(p, "change", 4) == 0);
  CHECK(str(p, "patient_id", 4) == "P1");
  CHECK(rb.report().adt_placements == 1);
}

namespace {
// ISS-514: one visit_to_bed row as the replay reads it
struct V2bRow {
  int change = 0, source = 0;
  string patient, visit, prior_visit, prior_patient;
  std::optional<std::int64_t> time, start;
  std::int64_t offset = 0;   // source_offset: the message
};
std::vector<V2bRow> v2b_of(const RecordBatch& b) {
  std::vector<V2bRow> v;
  for (std::size_t i = 0; i < static_cast<std::size_t>(b.rows()); ++i)
    v.push_back({u8(b, "change", i), u8(b, "source", i), str(b, "patient_id", i).value_or(""), str(b, "visit_id", i).value_or(""),
                 str(b, "prior_visit_id", i).value_or(""), str(b, "prior_patient_id", i).value_or(""), i64(b, "time_ns", i),
                 i64(b, "start_time_ns", i), *i64(b, "source_offset", i)});
  return v;
}
// The replay of visit_to_bed rows (the row rule): a start opens a stay keyed by its visit_id ("ph:<patient>" with none), a move moves
// it, a closing row (2, 4) closes it, a merge row renames it (prior_visit_id; a placeholder: the patient's or the prior patient's
// "ph:" key) or names its new patient. No fallback: no implicit re-key, no rename without a row, no match by bed or patient + bed.
struct Replay {
  struct Stay {
    string patient;
    std::optional<std::int64_t> t;   // time_ns of the row that opened or last moved it
    int source = 0;
    std::int64_t offset = 0;         // that row's message
  };
  std::map<string, Stay> open;
  std::array<std::uint64_t, 5> by_change{};
  std::uint64_t bad = 0, bad_start_time = 0, backwards = 0, null_start = 0;
  // frugal: ISS-521  a closing row of the same source before its stay's start is a failure only when the start was confirmed: a row
  // of another message of that source (not a merge row), seen before, reached the start time. Else it is the accepted cost (a late
  // message right after an unconfirmed start), counted here. The rows see fewer messages than the state (no row for a stale or
  // unchanged one), so this check is sound, not complete.
  std::uint64_t backwards_unconfirmed = 0;
  std::map<int, std::vector<std::pair<std::int64_t, std::int64_t>>> newest;   // source -> up to 3 (time, message), distinct messages
  void seen(const V2bRow& r) {
    if (!r.time || r.change == 3) return;
    auto& v = newest[r.source];
    bool found = false;
    for (auto& [t, m] : v)
      if (m == r.offset) t = std::max(t, *r.time), found = true;
    if (!found) v.emplace_back(*r.time, r.offset);
    std::sort(v.begin(), v.end(), std::greater<>());
    if (v.size() > 3) v.resize(3);
  }
  bool confirmed(const Stay& s, std::int64_t closing) const {
    const auto it = newest.find(s.source);
    if (it == newest.end()) return false;
    for (const auto& [t, m] : it->second)
      if (m != s.offset && m != closing && t >= *s.t) return true;
    return false;
  }
  std::uint64_t implicit = 0;   // frugal: ISS-526  a move or closing row whose patient_id is not the stay's (a rename with no merge row)
  string first_bad;
  void fail(std::uint64_t& n, const string& what) {
    ++n;
    if (first_bad.empty()) first_bad = what;
  }
  void rename(const string& from, const string& key, const string& patient) {
    Stay s = open[from];
    open.erase(from);
    if (open.count(key)) fail(bad, "merge onto an open stay " + key);
    s.patient = patient;
    open[key] = s;
  }
  void merge(const V2bRow& r, const string& key) {
    if (!r.prior_visit.empty()) {
      if (r.prior_visit != key && open.count(r.prior_visit)) rename(r.prior_visit, key, r.patient);
      else if (open.count(key)) open[key].patient = r.patient;   // a conflict: the merged visit's stay closed first
      else fail(bad, "merge row names no open stay " + key);
    } else if (open.count(key)) {
      open[key].patient = r.patient;
    } else if (!r.visit.empty() && r.prior_patient.empty() && open.count("ph:" + r.patient)) {
      rename("ph:" + r.patient, key, r.patient);   // a placeholder named by its real visit (G11)
    } else if (r.visit.empty() && !r.prior_patient.empty() && open.count("ph:" + r.prior_patient)) {
      rename("ph:" + r.prior_patient, key, r.patient);   // the prior patient's placeholder stay
    } else {
      fail(bad, "merge row names no open stay " + key);
    }
  }
  void row(const V2bRow& r) {
    row_impl(r);
    seen(r);
  }
  void row_impl(const V2bRow& r) {
    const string key = r.visit.empty() ? "ph:" + r.patient : r.visit;
    if (r.change >= 0 && r.change <= 4) ++by_change[static_cast<std::size_t>(r.change)];
    if (r.change == 0) {
      if (open.count(key)) fail(bad, "start of an open stay " + key);
      open[key] = {r.patient, r.time, r.source, r.offset};
    } else if (r.change == 1) {
      const auto it = open.find(key);
      if (it == open.end()) {
        fail(bad, "move of a stay not open " + key);
      } else {
        if (it->second.patient != r.patient) fail(implicit, "implicit rename " + it->second.patient + " -> " + r.patient);
        it->second = {r.patient, r.time, r.source, r.offset};
      }
    } else if (r.change == 2 || r.change == 4) {
      const auto it = open.find(key);
      if (it == open.end()) {
        fail(bad, "closing row of a stay not open " + key);
        return;
      }
      if (it->second.patient != r.patient) fail(implicit, "implicit rename " + it->second.patient + " -> " + r.patient);
      if (!r.start) ++null_start;
      if (r.start != it->second.t) fail(bad_start_time, "start_time_ns is not the opening row's time_ns " + key);
      if (r.source == it->second.source && r.time && it->second.t && *r.time < *it->second.t) {
        if (confirmed(it->second, r.offset)) fail(backwards, "ends before its confirmed start " + key);
        else ++backwards_unconfirmed;
      }
      open.erase(it);
    } else if (r.change == 3) {
      merge(r, key);
    } else {
      fail(bad, "change " + std::to_string(r.change));
    }
  }
  std::vector<string> left() const {
    std::vector<string> l;
    for (const auto& [k, s] : open) l.push_back(k + "|" + s.patient);
    std::sort(l.begin(), l.end());
    return l;
  }
};
}  // namespace

// ISS-514 (the row rule): every stay that ends gets exactly one closing row carrying its start row's visit_id. Replaying the emitted
// rows of each corpus file leaves open exactly the state's open placements; each closing row's start_time_ns is the time_ns of the
// row that opened or last moved the stay; no closing row of the same source ends before it starts. Slow: hidden, ctest core:adt_replay
// (label slow); an absent corpus is skipped. It prints the rows by change code and the counters per file.
// frugal: verifies ISS-514
// frugal: verifies REQ-079
TEST_CASE("visit_to_bed: replaying the rows gives the state's open placements on the 9 corpus files", "[.][adt_replay]") {
  const auto site = emory();
  std::size_t files = 0;
  for (const char* set : {"synth", "synth_stays", "synth_visits"})
    for (const char* c : {"vitals", "adt", "mixed"}) {
      const string file = HL7CORE_SRC_PATH_("/eval/benches/data/") + set + "/" + c + ".hl7";
      if (!std::ifstream(file).good()) continue;
      ++files;
      INFO(file);
      const string text = golden::slurp(file);
      Session rb(site);
      Replay rp;
      const auto take = [&] {
        for (const V2bRow& r : v2b_of(rb.take().visit_to_bed)) rp.row(r);
      };
      RecordSplitter sp(text);
      std::string_view r;
      for (std::size_t k = 1; sp.next(r); ++k) {
        rb.add(r, static_cast<std::int64_t>(r.data() - text.data()));
        if (k % 20000 == 0) take();
      }
      take();
      const auto& q = rb.report().visit_to_bed;
      const auto& b = rp.by_change;
      WARN(set << " " << c << ": rows " << q.rows << " by change " << b[0] << " " << b[1] << " " << b[2] << " " << b[3] << " " << b[4]
               << " | displaced " << q.displaced << " unit_displaced " << q.unit_displaced << " merge_conflict " << q.merge_conflict
               << " stale " << q.stale << " end_by_bed " << q.end_by_bed << " pid_conflict " << q.pid_conflict << " null_time "
               << q.null_time << " | closing rows with null start " << rp.null_start << " | implicit renames " << rp.implicit
               << " | open " << rp.open.size() << " | ends before an unconfirmed start (ISS-521) " << rp.backwards_unconfirmed << " | "
               << rp.first_bad);
      CHECK(rp.bad == 0);
      CHECK(rp.implicit == 0);   // frugal: verifies ISS-526
      CHECK(rp.bad_start_time == 0);
      CHECK(rp.backwards == 0);
      CHECK(rp.null_start == 0);
      CHECK(rp.left() == AdtStateTest::open_keys(detail::adt_state_of(rb)));
    }
  if (files == 0) SKIP("no corpus present");
}

// ISS-514: the replay is a real check: a stream with one closing row removed leaves a stay open that the state has closed
// frugal: verifies ISS-514
TEST_CASE("visit_to_bed: the replay reports a stay whose closing row is missing", "[bed_rows][iss514]") {
  Session rb(emory());
  rb.add(adt_msg("A01", "P1", kBedX, "03"));
  rb.add(adt_msg("A01", "P2", kBedX, "04"));   // ends P1's stay (change 4)
  rb.add(adt_mrg("A01", "P3", "", "", kBedY, "V3", "05"));
  rb.add(adt_mrg("A03", "P3", "", "", kBedY, "V3", "06"));
  std::vector<V2bRow> rows = v2b_of(rb.outputs().visit_to_bed);
  const std::vector<string> want = AdtStateTest::open_keys(detail::adt_state_of(rb));
  CHECK(want == std::vector<string>{"ph:P2|P2"});
  Replay full;
  for (const V2bRow& r : rows) full.row(r);
  CHECK(full.bad + full.bad_start_time + full.backwards == 0);
  CHECK(full.left() == want);
  for (const int drop : {4, 2}) {
    INFO("without the change " << drop << " row");
    std::vector<V2bRow> cut;
    for (const V2bRow& r : rows)
      if (r.change != drop) cut.push_back(r);
    REQUIRE(cut.size() + 1 == rows.size());
    Replay part;
    for (const V2bRow& r : cut) part.row(r);
    CHECK(part.left() != want);
  }
}

// ISS-521: the replay's backwards check: a closing row before its stay's start fails only when another message of the source
// confirmed that start; an unconfirmed one is counted
// frugal: verifies ISS-521
TEST_CASE("visit_to_bed: the replay fails a closing row before a confirmed start", "[bed_rows][iss521]") {
  const auto row = [](int change, const char* p, std::int64_t t, std::int64_t msg) {
    V2bRow r;
    r.change = change, r.patient = p, r.time = t, r.offset = msg;
    if (change == 4) r.start = 100;
    return r;
  };
  Replay unconfirmed;
  for (const V2bRow& r : {row(0, "P1", 100, 1), row(4, "P1", 50, 2)}) unconfirmed.row(r);
  CHECK(unconfirmed.backwards == 0);
  CHECK(unconfirmed.backwards_unconfirmed == 1);
  Replay confirmed;
  for (const V2bRow& r : {row(0, "P1", 100, 1), row(0, "P2", 100, 2), row(4, "P1", 50, 3)}) confirmed.row(r);
  CHECK(confirmed.backwards == 1);
  CHECK(confirmed.backwards_unconfirmed == 0);
}

namespace {
// the replay of a Session's rows so far: no bad row, no implicit rename, the open stays equal the state's open placements
void replay_check(const Session& rb) {
  Replay rp;
  for (const V2bRow& r : v2b_of(rb.outputs().visit_to_bed)) rp.row(r);
  INFO(rp.first_bad);
  CHECK(rp.bad + rp.bad_start_time + rp.backwards == 0);
  CHECK(rp.implicit == 0);
  CHECK(rp.left() == AdtStateTest::open_keys(detail::adt_state_of(rb)));
}
}  // namespace

// ISS-525 (review F-I2, F-I3): an A03 naming a visit ends it whatever its PID-3 (a dropped PID-3 no longer keeps the stay open); an
// account merge always aliases the PID-18 visit names: the rows and counters are the same with no sweep and a sweep before every message
// frugal: verifies ISS-525
TEST_CASE("visit_to_bed: an A03 by visit ID and the D15 visit alias do not depend on sweep timing", "[bed_rows][iss525]") {
  const auto site = emory();
  const auto cases = sweep_timing_cases();
  for (const auto& msgs : cases) {
    const string off = v2b_run(site, msgs, true, SweepMode::off);
    CHECK(v2b_run(site, msgs, true, SweepMode::always) == off);
    CHECK(v2b_run(site, msgs, false, SweepMode::always) == off);
  }
  const SweepHook sw(SweepMode::always);
  Session a(site);
  for (std::size_t i = 0; i + 1 < cases[0].size(); ++i) a.add(cases[0][i]);
  CHECK(v2b_rows(a, cases[0].back()) == 1);   // V ends (P2's stay), though P1 was dropped
  CHECK(u8(a.outputs().visit_to_bed, "change", 4) == 2);
  CHECK(str(a.outputs().visit_to_bed, "patient_id", 4) == "P2");
  Session b(site);
  for (std::size_t i = 0; i + 1 < cases[1].size(); ++i) b.add(cases[1][i]);
  CHECK(v2b_rows(b, cases[1].back()) == 0);   // ACC1 is an alias of ACC2, which is placed in that bed: unchanged
  CHECK(b.report().visit_to_bed.unchanged >= 1);
}

// ISS-526 (review F-I4): a merge that changes the survivor's surviving name writes a merge row for each of its stays, naming the old one
// frugal: verifies ISS-526
TEST_CASE("visit_to_bed: a patient merge that renames the survivor writes its stays' merge rows", "[bed_rows][iss526][iss514]") {
  Session rb(emory());
  rb.add(adt_mrg("A01", "Y", "", "", kBedX, "V1", "01"));
  rb.add(adt_mrg("A01", "Y", "", "", kBedY, "V2", "02"));
  CHECK(v2b_rows(rb, adt_mrg("A40", "Y", "", "X^^^^MR", "", "", "03")) == 0);   // X joins Y; Y stays the surviving name
  CHECK(v2b_rows(rb, adt_mrg("A40", "X", "", "Z^^^^MR", "", "", "04")) == 2);   // the surviving name becomes X: both stays
  const RecordBatch& p = rb.outputs().visit_to_bed;
  for (const std::size_t r : {2u, 3u}) {
    INFO("row " << r);
    CHECK(u8(p, "change", r) == 3);
    CHECK(str(p, "patient_id", r) == "X");
    CHECK(str(p, "prior_patient_id", r) == "Y");
  }
  CHECK(str(p, "visit_id", 2) == "V1");   // ISS-528: in visit ID order
  CHECK(str(p, "visit_id", 3) == "V2");
  CHECK(v2b_rows(rb, adt_mrg("A40", "Y", "", "X^^^^MR", "", "", "05")) == 2);   // back to Y (k0 == k1): prior_patient_id X
  CHECK(str(p, "prior_patient_id", 4) == "X");
  CHECK(v2b_rows(rb, adt_mrg("A03", "Z", "", "", kBedX, "V1", "06")) == 1);
  CHECK(str(p, "patient_id", 6) == "Y");
  // the conflict path: W placed, merged into the group (surviving name Z): W's stay ends, the group's stays are renamed
  rb.add(adt_mrg("A01", "W", "", "", kBedZ, "V3", "07"));
  CHECK(v2b_rows(rb, adt_mrg("A40", "Z", "", "W^^^^MR", "", "", "08")) == 3);   // W's end, its merge row, V2's rename
  CHECK(str(p, "prior_patient_id", 9) == "W");
  CHECK(str(p, "prior_patient_id", 10) == "Y");
  CHECK(str(p, "patient_id", 10) == "Z");
  replay_check(rb);
}

// ISS-527 (review F-I9): a late message of the same source with a real visit ID for a patient under its placeholder does not re-key it
// frugal: verifies ISS-527
TEST_CASE("visit_to_bed: a late message does not re-key a placeholder stay before the stale test", "[bed_rows][iss527]") {
  Session rb(emory());
  rb.add(adt_msg("A01", "P1", kBedX, "10"));   // a placeholder stay
  rb.add(adt_msg("A08", "P1", kBedX, "10"));   // ISS-521: confirms 10:00 (unchanged)
  const string before = AdtStateTest::dump(detail::adt_state_of(rb));
  CHECK(v2b_rows(rb, adt_mrg("A02", "P1", "", "", kBedY, "V1", "09")) == 0);
  CHECK(rb.report().visit_to_bed.stale == 1);
  CHECK(AdtStateTest::dump(detail::adt_state_of(rb)) == before);
  CHECK(v2b_rows(rb, adt_mrg("A08", "P1", "", "", kBedX, "V1", "09")) == 1);   // the same bed: the re-key is no move (merge row)
  CHECK(u8(rb.outputs().visit_to_bed, "change", 1) == 3);
  CHECK(v2b_rows(rb, adt_mrg("A02", "P1", "", "", kBedY, "V1", "11")) == 1);   // newer: a move
  replay_check(rb);
}

// ISS-528 (review F-I6): a patient's stays are in visit ID order, not hash-map order: the same input after a rolled-back message gives
// the same rows
// frugal: verifies ISS-528
TEST_CASE("visit_to_bed: merge rows of a patient with three stays are in visit ID order, also after a rollback", "[bed_rows][iss528]") {
  const string kBedW = "EUH-4TN-T437";
  const std::vector<string> prefix = {adt_mrg("A01", "P1", "", "", kBedX, "V3", "01"), adt_mrg("A01", "P1", "", "", kBedY, "V1", "02"),
                                      adt_mrg("A01", "P1", "", "", kBedZ, "V2", "03"), adt_mrg("A01", "P2", "", "", kBedW, "V9", "04")};
  const string fails = adt_mrg("A03", "P2", "", "", kBedW, "V9", "05");   // erases a placement node (reinserted by the rollback)
  const std::vector<string> rest = {adt_mrg("A01", "P2", "", "", kBedW, "V8", "06"), adt_mrg("A40", "P5", "", "P1^^^^MR", "", "", "07"),
                                    adt_mrg("A40", "P2", "", "P5^^^^MR", "", "", "08")};
  Session ref(emory());
  for (const auto* l : {&prefix, &rest})
    for (const string& m : *l) ref.add(m);
  const string want = canon_of(ref.outputs());
  const RecordBatch& p = ref.outputs().visit_to_bed;
  REQUIRE(p.rows() == 15);   // 4 starts; V9's end and V8's start; 3 merge rows; 3 ends and 3 merge rows (conflict)
  for (const std::size_t r : {6u, 7u, 8u}) CHECK(str(p, "visit_id", r) == string("V") + std::to_string(r - 5));   // the A40 P1 -> P5
  for (const std::size_t r : {9u, 11u, 13u}) CHECK(str(p, "visit_id", r) == string("V") + std::to_string((r - 7) / 2));   // the conflict
  std::size_t thrown = 0;
  for (std::int64_t k = 0;; ++k) {
    Session s(emory());
    for (const string& m : prefix) s.add(m);
    bool threw = false;
    test_fail_alloc_after(k);
    try {
      s.add(fails);
    } catch (const std::bad_alloc&) {
      threw = true;
    }
    const std::int64_t left = test_fail_alloc_left();
    test_fail_alloc_after(-1);
    if (left >= 0) break;
    if (!threw) continue;
    ++thrown;
    INFO("failed allocation " << k);
    for (const string& m : rest) s.add(m);
    CHECK(canon_of(s.outputs()) == want);
  }
  CHECK(thrown > 0);
}

// ISS-529 (review F-I7): an A17 with one pair into an occupied bed ends the occupant's stay (change 4): one open placement per bed
// frugal: verifies ISS-529
TEST_CASE("visit_to_bed: an A17 with one pair ends the occupant it leaves out of the bed index", "[bed_rows][iss529]") {
  Session rb(emory());
  rb.add(adt_msg("A01", "MRN7", kBedX, "03"));
  rb.add(adt_msg("A01", "MRN8", kBedY, "03"));
  const string a17 = msh("ADT^A17", "2.6", "20240102040000-0500") + "EVN|A17|20240102040000-0500\rPID|1||MRN7^^^^MR\rPV1|1|I|" + kBedY + "\r";
  CHECK(v2b_rows(rb, a17) == 2);
  const RecordBatch& p = rb.outputs().visit_to_bed;
  CHECK(u8(p, "change", 2) == 1);
  CHECK(str(p, "patient_id", 2) == "MRN7");
  CHECK(u8(p, "change", 3) == 4);
  CHECK(str(p, "patient_id", 3) == "MRN8");
  CHECK(str(p, "bed_raw", 3) == kBedY);
  CHECK(rb.report().visit_to_bed.displaced == 1);
  CHECK(AdtStateTest::open_keys(detail::adt_state_of(rb)) == std::vector<string>{"ph:MRN7|MRN7"});
  CHECK(v2b_rows(rb, adt_msg("A01", "MRN9", kBedY, "05")) == 2);   // MRN7 ends; MRN8 was not left open
  replay_check(rb);
  // a full swap is unchanged: no extra end
  Session sw(emory());
  sw.add(adt_msg("A01", "MRN7", kBedX, "03"));
  sw.add(adt_msg("A01", "MRN8", kBedY, "03"));
  CHECK(v2b_rows(sw, a17 + "PID|1||MRN8^^^^MR\rPV1|1|I|" + kBedX + "\r") == 2);
  CHECK(sw.report().visit_to_bed.displaced == 0);
  replay_check(sw);
}

// ISS-522 (review F-S1): undo records are found by a stamp (no scan); a chain of merges moves the entity with fewer names: n chained merges
// relink n names (the old order moved the growing group: n(n+1)/2)
// frugal: verifies ISS-522
TEST_CASE("adt state: chained merges relink a linear number of names; a message of many pairs stores each", "[bed_rows][iss522]") {
  for (const int n : {200, 400}) {
    INFO("n " << n);
    detail::AdtState st;
    SessionReport::V2b c;
    for (int i = 0; i < n; ++i) {
      st.mark();
      CHECK(st.merge_patient("C" + std::to_string(i), "C" + std::to_string(i + 1), c).empty());
      st.commit();
    }
    CHECK(AdtStateTest::stats(st).relinks == static_cast<std::uint64_t>(n));
    CHECK(st.aliases() == static_cast<std::size_t>(n));
    CHECK(st.patient("C0") == "C" + std::to_string(n));
    CHECK(st.patient("C" + std::to_string(n / 2)) == "C" + std::to_string(n));
  }
  string m = msh("ADT^A01", "2.6", "20240102030000-0500") + "EVN|A01|20240102030000-0500\r";
  for (int i = 0; i < 2000; ++i) m += "PID|1||Q" + std::to_string(i) + "^^^^MR\rPV1|1|I|EUH-4TN-T" + std::to_string(1000 + i) + "\r";
  Session rb(emory());
  CHECK(v2b_rows(rb, m) == 2000);
  CHECK(rb.report().adt_placements == 2000);
}

// ISS-523 (review F-S2): a crafted chain of ID texts with one hash is probed at most probe_bound() slots: past it the message fails and
// is rolled back; the next message stores normally. A chain within the bound still works (ISS-501).
// frugal: verifies ISS-523
TEST_CASE("adt state: a hash chain past the probe bound fails the message, which is rolled back", "[bed_rows][iss523]") {
  using detail::KeyKind;
  const SweepHook manual(SweepMode::off);
  SessionReport::V2b c;
  detail::AdtState::Obs o;
  o.bed = {"X1", "H", "U", "X1", "X1"};
  {
    detail::AdtState st;
    AdtStateTest::plant_chain(st, KeyKind::patient, "P2", 16);
    REQUIRE(AdtStateTest::bound(st) < 16);
    const string before = AdtStateTest::dump(st);
    o.patient = "P2";
    st.mark();
    CHECK_THROWS_AS(st.observe(o, c), detail::AdtChainLimit);
    st.roll_back();
    CHECK(AdtStateTest::dump(st) == before);
    o.patient = "P3";
    st.mark();
    CHECK(st.observe(o, c).size() == 1);
    st.commit();
  }
  {
    detail::AdtState st;
    AdtStateTest::plant_chain(st, KeyKind::patient, "P2", 2);   // within the bound
    o.patient = "P2";
    st.mark();
    CHECK(st.observe(o, c).size() == 1);
    st.commit();
    CHECK(AdtStateTest::collisions(st) == 1);
  }
  // through a Session: a counted reject (errors.adt_chain_limit, one message_error row, nothing else stored), the next one stores
  Session rb(emory());
  AdtStateTest::plant_chain(const_cast<detail::AdtState&>(detail::adt_state_of(rb)), KeyKind::patient, "MRN7", 16);
  const string before = AdtStateTest::dump(detail::adt_state_of(rb));
  const Session::Outcome& out = rb.add(adt_msg("A01", "MRN7", kBedX, "03"));
  CHECK(out.err == SessionErr::adt_chain_limit);
  CHECK(out.rows == 0);
  CHECK(out.visit_to_bed == 0);
  CHECK(out.warn[static_cast<std::size_t>(WarnKind::errors)] == 1);
  CHECK(rb.outputs().adt_events.rows() == 0);
  CHECK(rb.outputs().visit_to_bed.rows() == 0);
  CHECK(rb.outputs().message_error.rows() == 1);
  CHECK(rb.report().messages == 1);
  CHECK(rb.report().errors[static_cast<std::size_t>(SessionErr::adt_chain_limit)] == 1);
  CHECK(rb.report().visit_to_bed.obs == 0);
  CHECK(AdtStateTest::dump(detail::adt_state_of(rb)) == before);
  CHECK(string(session_err_name(SessionErr::adt_chain_limit)) == "adt_chain_limit");
  CHECK(session_err_is_reject(SessionErr::adt_chain_limit));
  CHECK(v2b_rows(rb, adt_msg("A01", "MRN8", kBedX, "04")) == 1);
  CHECK(rb.report().messages == 2);
}

// ISS-524 (review F-S3): a stream of distinct PV1-3 texts with one open placement keeps the bed table and the bed cache bounded (the
// sweep drops beds no placement holds and reuses their ids); the rows are the same in every sweep mode
// frugal: verifies ISS-524
TEST_CASE("adt state: the bed table and bed cache stay bounded on distinct PV1-3 texts; rows equal in every sweep mode",
          "[bed_rows][iss524]") {
  std::vector<string> msgs = {adt_msg("A01", "P0", kBedX, "03")};
  for (int i = 0; i < 10000; ++i) msgs.push_back(adt_msg("A02", "P1", "EUH-4TN-T" + std::to_string(10000 + i), "03"));
  const auto site = emory();
  const string off = v2b_run(site, msgs, true, SweepMode::off);
  CHECK(v2b_run(site, msgs, true, SweepMode::doubled) == off);
  CHECK(v2b_run(site, msgs, true, SweepMode::always) == off);
  const SweepHook sw(SweepMode::doubled);
  Session rb(site);
  for (const string& m : msgs) rb.add(m);
  const detail::AdtState& st = detail::adt_state_of(rb);
  INFO(AdtStateTest::sizes(st));
  CHECK(st.beds() <= 16);
  CHECK(st.bed_cache_size() <= 32);
  CHECK(AdtStateTest::stats(st).beds_swept > 9000);
  CHECK(st.placements() == 2);
  CHECK(rb.report().adt_beds == st.beds());   // the gauge adt_state.beds
  CHECK(rb.report().adt_placements == st.placements());
}

// ISS-533 (review F-P1): a patient's placeholder visit is made only when it becomes the stay's visit
// frugal: verifies ISS-533
TEST_CASE("adt state: a placed patient's new visit ID or visit-less repeat allocates no placeholder slot", "[bed_rows][iss533]") {
  using detail::KeyKind;
  detail::AdtState st;
  SessionReport::V2b c;
  const auto obs = [&](const char* v, const char* b) {
    detail::AdtState::Obs o;
    o.patient = "P1";
    o.visit = v;
    o.bed = {b, "H", "U", b, b};
    st.mark();
    const std::size_t n = st.observe(o, c).size();
    st.commit();
    return n;
  };
  CHECK(obs("V1", "X1") == 1);
  const std::size_t slots = AdtStateTest::slots(st, KeyKind::visit);
  CHECK(obs("V2", "X2") == 1);   // a second stay: V2's slot only
  CHECK(AdtStateTest::slots(st, KeyKind::visit) == slots + 1);
  CHECK(obs("", "X1") == 0);     // two stays, no visit ID, the stay in that bed: unchanged
  CHECK(obs("", "X2") == 0);
  CHECK(AdtStateTest::slots(st, KeyKind::visit) == slots + 1);
  CHECK(obs("", "X3") == 1);     // no stay in that bed: the placeholder becomes a stay's visit (made now)
  CHECK(AdtStateTest::slots(st, KeyKind::visit) == slots + 2);
}

// ---- REQ-084 (ISS-496): the ADT state's snapshot (export / import) and the closed stays

namespace {
// an ADT message as adt_mrg, at MSH-7 / EVN-2 `ts` (yyyymmddhhmm, -05:00)
string adt_at(const string& ev, const string& pid3, const string& bed, const string& pv119, const string& ts, const string& mrg = "") {
  string m = msh("ADT^" + ev, "2.6", ts + "00-0500", "C" + ts) + "EVN|" + ev + "|" + ts + "00-0500\r" + "PID|1||" + pid3 +
             "^^^^MR||DOE^JANE||19800101|F\r";
  if (!mrg.empty()) m += "MRG|" + mrg + "\r";
  if (!bed.empty() || !pv119.empty()) m += "PV1|1|I|" + bed + string(16, '|') + pv119 + "\r";
  return m;
}
string restored_dump(const Session& s) { return AdtStateTest::dump(detail::adt_state_of(s), false); }
// a snapshot as sorted text lines (the export's order is the hash tables' order)
string snap_text(const AdtSnapshot& s) {
  std::vector<string> l;
  const auto t = [](const std::optional<std::int64_t>& v) { return v ? std::to_string(*v) : string("-"); };
  const auto bed = [](const AdtSnapshot::Bed& b) { return b.hospital + "^" + b.unit + "^" + b.id + "|" + b.raw; };
  for (const AdtSnapshot::Group& g : s.groups) {
    std::vector<string> a = g.aliases;
    std::sort(a.begin(), a.end());
    string x = "group " + std::to_string(g.kind) + " " + g.surviving;
    for (const string& n : a) x += " " + n;
    l.push_back(x);
  }
  for (const AdtSnapshot::Placement& p : s.placements)
    l.push_back("place " + p.visit + "|" + p.patient + "|" + p.account + "|" + bed(p.bed) + "|" + t(p.time_ns) + "|" +
                std::to_string(p.source) + std::to_string(p.placeholder) + std::to_string(p.indexed));
  for (const AdtSnapshot::Top& p : s.tops) l.push_back("top " + t(p.t1) + " " + t(p.t2));
  // frugal: ISS-551  the fold stream
  const auto n = [](std::int64_t v) { return std::to_string(v); };
  for (const TimeStreamState::Sender& x : s.time.senders)
    l.push_back("time " + x.msh3 + "|" + x.msh4 + "|" + n(x.anchored) + n(x.sticky) + n(x.content_second) + "|" + n(x.last_ns) + " " +
                n(x.sticky_s) + " " + n(x.delay_ns) + " " + n(x.delay_at_ns) + " " + n(x.gap_ns) + " " + n(x.gap_at_ns) + " " +
                n(x.content_ns) + " " + n(x.content_s));
  if (const auto& x = s.time.last)
    l.push_back("tlast " + x->msh3 + "|" + x->msh4 + "|" + x->msh7 + "|" + x->msh10 + "|" + n(x->outcome) + " " + n(x->have) +
                n(x->near) + n(x->fold) + " " + n(x->fold_seconds) + " " + n(x->a_ns) + " " + n(x->first_ns) + " " + n(x->pre_have) +
                n(x->pre_second) + " " + n(x->pre_ns) + " " + n(x->pre_s));
  std::sort(l.begin(), l.end());
  string r = std::to_string(s.format_version) + " " + std::to_string(s.hash_rule) + " pos " + t(s.position.source_offset) + " " +
             s.position.control_id + " " + t(s.position.msh_time_ns) + "\n";
  for (const string& x : l) r += x + "\n";
  return r;
}
// the visit_to_bed rows of a session, one line each (change, patient, visit, start_time_ns)
std::vector<string> v2b_lines(const Session& s) {
  std::vector<string> l;
  for (const V2bRow& r : v2b_of(s.outputs().visit_to_bed))
    l.push_back(std::to_string(r.change) + " " + r.patient + " " + r.visit + " " + (r.start ? std::to_string(*r.start) : "-"));
  return l;
}

// frugal: verifies REQ-084  an in-memory AdtStore (the core tests' double): checkpoints per feed, every name of a group mapped to its
// group, the closed-stay rows per (feed, placeholder, key, seq) (find: the key's highest seq, a tombstone none); each call counted
// (find_group's texts kept). Copyable: a test keeps the store as it was at a checkpoint.
struct FakeStore : AdtStore {
  std::map<string, AdtSnapshot> ck;
  std::map<std::pair<int, string>, AdtSnapshot::Group> groups;
  std::map<std::tuple<string, bool, string, std::uint64_t>, AdtClosedStay> rows;
  int saves = 0, loads = 0, finds = 0, puts = 0, cputs = 0, cfinds = 0, tombs = 0, rollbacks = 0;
  std::int64_t last_bound = 0;   // the closed_before_ns of the last save
  std::uint64_t last_rollback = 0;
  std::vector<string> found;
  bool throw_find = false, throw_put = false, throw_cfind = false;
  void save(std::string_view feed, const AdtSnapshot& s, std::int64_t closed_before_ns) override {
    ++saves;
    last_bound = closed_before_ns;
    ck[string(feed)] = s;
    for (auto it = rows.begin(); it != rows.end();)
      it = std::get<0>(it->first) == feed && it->second.end_time_ns < closed_before_ns ? rows.erase(it) : std::next(it);
    // frugal: ISS-552  as the SQL store: the feed's group history at or below the checkpoint's seq goes
    std::erase_if(undo, [&](const Undo& u) { return u.feed == feed && u.seq <= s.position.seq; });
  }
  bool load(std::string_view feed, AdtSnapshot& s) override {
    ++loads;
    const auto it = ck.find(string(feed));
    if (it == ck.end()) return false;
    s = it->second;
    return true;
  }
  bool find_group(AdtSnapshot::Kind k, std::string_view t, AdtSnapshot::Group& g) override {
    ++finds;
    found.emplace_back(t);
    if (throw_find) throw std::runtime_error("store: find_group");
    const auto it = groups.find({k, string(t)});
    if (it == groups.end()) return false;
    g = it->second;
    return true;
  }
  // frugal: ISS-552  each name's group before a put_merge (none: the name was new), by (feed, seq), newest last
  struct Undo {
    string feed;
    std::uint64_t seq;
    std::pair<int, string> key;
    std::shared_ptr<const AdtSnapshot::Group> was;   // null: none (one copy per old group and call: the slow streams never save)
  };
  std::vector<Undo> undo;
  int grollbacks = 0;
  void put_merge(std::string_view feed, std::uint64_t seq, AdtSnapshot::Kind k, std::string_view s, const std::vector<string>& a) override {
    ++puts;
    if (throw_put) throw std::runtime_error("store: put_merge");
    const AdtSnapshot::Group g{static_cast<std::uint8_t>(k), string(s), a};
    std::map<string, std::shared_ptr<const AdtSnapshot::Group>> olds;   // by the old group's survivor
    const auto put = [&](const string& x) {
      const auto it = groups.find({k, x});
      std::shared_ptr<const AdtSnapshot::Group> was;
      if (it != groups.end()) {
        auto& o = olds[it->second.surviving];
        if (!o) o = std::make_shared<const AdtSnapshot::Group>(it->second);
        was = o;
      }
      undo.push_back({string(feed), seq, {k, x}, std::move(was)});
      groups[{k, x}] = g;
    };
    put(g.surviving);
    for (const string& x : a) put(x);
  }
  void rollback_groups(std::string_view feed, std::uint64_t after_seq) override {
    ++grollbacks;
    for (std::size_t i = undo.size(); i-- > 0;) {
      const Undo& u = undo[i];
      if (u.feed != feed || u.seq <= after_seq) continue;
      if (u.was) groups[u.key] = *u.was;
      else groups.erase(u.key);
      undo.erase(undo.begin() + static_cast<std::ptrdiff_t>(i));
    }
  }
  void put_closed(std::string_view feed, const AdtClosedStay& c) override {
    ++cputs;
    if (c.tombstone) ++tombs;
    rows[{string(feed), c.placeholder, string(c.key()), c.seq}] = c;
  }
  // the key's current row (none: nullptr), tombstones included
  const AdtClosedStay* current(std::string_view feed, bool ph, std::string_view key) const {
    const AdtClosedStay* r = nullptr;
    for (const auto& [k, c] : rows)
      if (std::get<0>(k) == feed && std::get<1>(k) == ph && std::get<2>(k) == key) r = &c;   // ascending seq: the last wins
    return r;
  }
  bool find_closed(std::string_view feed, bool ph, std::string_view key, AdtClosedStay& c) override {
    ++cfinds;
    if (throw_cfind) throw std::runtime_error("store: find_closed");
    const AdtClosedStay* r = current(feed, ph, key);
    if (!r || r->tombstone) return false;
    c = *r;
    return true;
  }
  void rollback_closed(std::string_view feed, std::uint64_t after_seq) override {
    ++rollbacks;
    last_rollback = after_seq;
    for (auto it = rows.begin(); it != rows.end();)
      it = std::get<0>(it->first) == feed && std::get<3>(it->first) > after_seq ? rows.erase(it) : std::next(it);
  }
  // the keys whose current row is a stay (not a tombstone)
  std::size_t live() const {
    std::set<std::tuple<string, bool, string>> keys;
    for (const auto& [k, c] : rows) keys.insert({std::get<0>(k), std::get<1>(k), std::get<2>(k)});
    std::size_t n = 0;
    for (const auto& k : keys) {
      const AdtClosedStay* r = current(std::get<0>(k), std::get<1>(k), std::get<2>(k));
      n += r && !r->tombstone;
    }
    return n;
  }
  // every row as sorted text lines
  string closed_text() const {
    string r;
    for (const auto& [k, c] : rows)
      r += std::get<0>(k) + "|" + std::to_string(std::get<1>(k)) + "|" + std::get<2>(k) + "|" + std::to_string(std::get<3>(k)) + ": " +
           (c.tombstone ? "tomb " : "") + c.visit + "|" + c.patient + "|" + c.account + "|" + c.bed.hospital + "^" + c.bed.unit + "^" +
           c.bed.id + "|" + c.bed.raw + "|" + (c.start_time_ns ? std::to_string(*c.start_time_ns) : "-") + "|" +
           std::to_string(c.end_time_ns) + "|" + std::to_string(c.source) + "\n";
    return r;
  }
};

// frugal: verifies REQ-084  synthetic streams with closes and A13 reopens: a reopen, a close after it, then an A13 into another bed
// (a later row the replayed A13 must not see), the same with a placeholder stay, and a displaced stay reopened by its A13
std::vector<std::vector<string>> restore_tail_streams() {
  return {
      {adt_at("A01", "P1", kBedX, "V1", "202401020300"), adt_at("A03", "P1", "", "V1", "202401020400"),
       adt_at("A13", "P1", kBedX, "V1", "202401020500"), adt_at("A03", "P1", "", "V1", "202401020600"),
       adt_at("A13", "P1", kBedY, "V1", "202401020700"), adt_at("A03", "P1", "", "V1", "202401020800"),
       adt_at("A13", "P1", kBedY, "V1", "202401020900"), adt_at("A03", "P1", "", "V1", "202401021000")},
      {adt_at("A01", "P1", kBedX, "", "202401020300"), adt_at("A03", "P1", "", "", "202401020400"),
       adt_at("A13", "P1", kBedX, "", "202401020500"), adt_at("A03", "P1", "", "", "202401020600"),
       adt_at("A13", "P1", kBedY, "", "202401020700"), adt_at("A03", "P1", "", "", "202401020800")},
      {adt_at("A01", "P1", kBedX, "V1", "202401020300"), adt_at("A01", "P2", kBedX, "V2", "202401020310"),   // displaces P1
       adt_at("A13", "P1", kBedX, "V1", "202401020320"), adt_at("A02", "P1", kBedZ, "V1", "202401020330"),
       adt_at("A03", "P1", "", "V1", "202401020340"), adt_at("A13", "P1", kBedZ, "V1", "202401020350"),
       adt_at("A03", "P1", "", "V1", "202401020400")},
  };
}

// for every checkpoint k of the stream (0: before its first message): the uninterrupted session (a store attached, adt_checkpoint at
// k) runs to the end; a new session adt_loads from that store as it was left (its rows after k included) and is fed the messages
// after k. "" when every k gives the same rows and the same store rows as the uninterrupted run; else one line per difference.
string restore_tail_diffs(const std::shared_ptr<const Site>& site, const std::vector<string>& msgs) {
  string r;
  for (std::size_t k = 0; k <= msgs.size(); ++k) {
    FakeStore st;
    Session a(site);
    a.attach_adt_store(&st, "feed", AdtStoreRole::writer);
    for (std::size_t i = 0; i < k; ++i) REQUIRE(a.add(msgs[i]).err == SessionErr::ok);
    a.adt_checkpoint();
    (void)a.take();
    for (std::size_t i = k; i < msgs.size(); ++i) REQUIRE(a.add(msgs[i]).err == SessionErr::ok);
    const string rows_a = canon_of(a.take()), store_a = st.closed_text();
    Session b(site);
    b.attach_adt_store(&st, "feed", AdtStoreRole::writer);
    REQUIRE(b.adt_load());
    if (st.last_rollback != k) r += "k=" + std::to_string(k) + ": rolled back to " + std::to_string(st.last_rollback) + "\n";
    for (std::size_t i = k; i < msgs.size(); ++i) REQUIRE(b.add(msgs[i]).err == SessionErr::ok);
    if (canon_of(b.take()) != rows_a) r += "k=" + std::to_string(k) + ": rows differ\n";
    if (st.closed_text() != store_a) r += "k=" + std::to_string(k) + ": store rows differ\n";
  }
  return r;
}

// frugal: verifies ISS-551
// frugal: verifies REQ-084  a synthetic stream across the 2024-11-03 fall-back fold of America/New_York (emory's zone: 01:00-02:00
// local twice), every MSH-7 offset-less. Sender A (vitals every 10 min) learns a gap and, from one late message, a delay before the
// fold, then walks back from 01:55 EDT to 01:00 EST: a fold step, sticky for the second pass. Sender B (ADT moves) is a second
// sender, out of order in the second pass. Sender C has no MSH-7: rule 5 resolves its fold cells from the content and sets its
// content flag; its first message is resent at once with the same MSH-10 (the idempotent begin of the message begun last).
std::vector<string> fold_stream() {
  const auto at = [](int h, int m) {
    char b[40];
    std::snprintf(b, sizeof b, "20241103%02d%02d00", h, m);
    return string(b);
  };
  const auto hdr = [](const string& app, const string& ts, const string& id, const string& type) {
    return "MSH|^~\\&|" + app + "|FAC|R|R|" + ts + "||" + type + "|" + id + "|P|2.6\r";
  };
  const auto oru = [&](const string& app, const string& msh7, const string& id, const string& obr7, const string& obr8,
                       const std::vector<string>& obx) {
    string m = hdr(app, msh7, id, "ORU^R01") + kPid + kPv1 + "OBR|1||X|182777000^monitoring of patient^SCT|||" + obr7 + "|" + obr8 +
               string(13, '|') + "DEV_1\r";
    for (const string& t : obx) m += "OBX|1|NM|147842^MDC_ECG_HEART_RATE^MDC||72|bpm||||||||" + t + "\r";
    return m;
  };
  const auto a = [&](int h, int m, const string& pass) {   // sender A at local h:m
    return oru("APP", at(h, m), "A" + at(h, m).substr(8, 4) + pass, at(h, m), at(h, m + 4), {at(h, m), at(h, m + 3)});
  };
  const auto b = [&](const string& ev, int h, int m, const string& bed, const string& pass) {   // sender B
    const string ts = at(h, m);
    return hdr("APP2", ts, "B" + ts.substr(8, 4) + pass, "ADT^" + ev) + "EVN|" + ev + "|" + ts + "\rPID|1||P8^^^^MR||DOE^JOHN||19800101|M\r" +
           "PV1|1|I|" + bed + string(16, '|') + "V8\r";
  };
  const string c1 = oru("APP3", "", "C1", at(1, 50), at(1, 10), {at(1, 58), at(1, 59), at(1, 0), at(1, 1)});
  std::vector<string> s = {a(0, 20, ""), b("A01", 0, 25, kBedY, ""), a(0, 30, ""), a(0, 40, ""), a(0, 30, "L"),   // L: late
                           b("A08", 0, 45, kBedY, ""), a(0, 50, ""), a(1, 0, ""), b("A08", 1, 5, kBedY, "")};
  for (int m = 10; m <= 50; m += 10) s.push_back(a(1, m, ""));
  s.push_back(b("A02", 1, 45, kBedZ, ""));
  s.push_back(a(1, 55, ""));
  s.push_back(c1);
  s.push_back(c1);   // the resend
  s.push_back(a(1, 0, "S"));   // the clock walks back: the second pass
  s.push_back(b("A08", 1, 5, kBedZ, "S"));
  s.push_back(a(1, 10, "S"));
  s.push_back(oru("APP3", "", "C2", at(1, 10), "", {at(1, 10), at(1, 12)}));
  s.push_back(a(1, 20, "S"));
  s.push_back(b("A02", 1, 25, kBedY, "S"));
  for (int m = 30; m <= 50; m += 10) s.push_back(a(1, m, "S"));
  s.push_back(a(2, 0, ""));
  s.push_back(b("A08", 2, 5, kBedY, ""));
  s.push_back(a(2, 10, ""));
  return s;
}

// frugal: verifies ISS-551  for every k (0: before the first message): a session restored at k (adt_import of the snapshot the
// uninterrupted session exports at k; with_store: adt_load of the checkpoint it saves at k) and fed the rest stores the rows of
// every output the uninterrupted one stores after k, and ends with the same snapshot (the fold stream included). "" when every k
// does; else one line per difference.
string fold_restore_diffs(const std::shared_ptr<const Site>& site, const std::vector<string>& msgs, bool with_store) {
  string r;
  for (std::size_t k = 0; k <= msgs.size(); ++k) {
    FakeStore st;
    Session a(site);
    if (with_store) a.attach_adt_store(&st, "feed", AdtStoreRole::writer);
    for (std::size_t i = 0; i < k; ++i) REQUIRE(a.add(msgs[i], static_cast<std::int64_t>(i)).err == SessionErr::ok);
    AdtSnapshot s;
    if (with_store) a.adt_checkpoint();
    else a.adt_export(s);
    (void)a.take();
    for (std::size_t i = k; i < msgs.size(); ++i) REQUIRE(a.add(msgs[i], static_cast<std::int64_t>(i)).err == SessionErr::ok);
    const string rows_a = canon_of(a.take());
    AdtSnapshot ea, eb;
    a.adt_export(ea);
    Session b(site);
    if (with_store) {
      b.attach_adt_store(&st, "feed", AdtStoreRole::writer);
      REQUIRE(b.adt_load());
    } else {
      b.adt_import(s);
    }
    for (std::size_t i = k; i < msgs.size(); ++i) REQUIRE(b.add(msgs[i], static_cast<std::int64_t>(i)).err == SessionErr::ok);
    if (canon_of(b.take()) != rows_a) r += "k=" + std::to_string(k) + ": rows differ\n";
    b.adt_export(eb);
    if (snap_text(eb) != snap_text(ea)) r += "k=" + std::to_string(k) + ": state differs\n";
  }
  return r;
}
}  // namespace

// REQ-084 acceptance: for each corpus file, a session restored from the checkpoint at message k (the first, every 97th, the last) and fed
// the messages after k stores the same rows of every output, byte for byte, as the uninterrupted session (compared per stretch between
// two checkpoints), and its state dump and snapshot are the same where it stops (the next checkpoint; the first one: the end of the
// file). Twice: with no store, and with a store (owner 2026-11-29: closed stays live there, so an A13 reopens through it): the
// uninterrupted session writes its closed stays to an in-memory store, and each restored session gets the store as it was at its
// checkpoint (a copy); its store's closed stays equal the uninterrupted one's where it stops.
// Slow: hidden, ctest core:adt_restore (label slow); no corpus: skipped.
// frugal: verifies REQ-084
TEST_CASE("adt restore: a session restored at sampled messages stores the uninterrupted rows on the 9 corpus files", "[.][adt_restore]") {
  const auto site = emory();
  std::size_t files = 0;
  for (const bool with_store : {false, true})
  for (const char* set : {"synth", "synth_stays", "synth_visits"})
    for (const char* c : {"vitals", "adt", "mixed"}) {
      const string file = HL7CORE_SRC_PATH_("/eval/benches/data/") + set + "/" + c + ".hl7";
      if (!std::ifstream(file).good()) continue;
      ++files;
      INFO(file << (with_store ? " (store)" : " (no store)"));
      const string text = golden::slurp(file);
      std::vector<std::pair<std::string_view, std::int64_t>> msgs;
      RecordSplitter sp(text);
      for (std::string_view r; sp.next(r);) msgs.emplace_back(r, static_cast<std::int64_t>(r.data() - text.data()));
      const std::size_t n = msgs.size();
      REQUIRE(n > 1);
      std::vector<std::size_t> ks{1};
      for (std::size_t k = 97; k < n; k += 97) ks.push_back(k);
      ks.push_back(n);
      const auto hash = [](const SessionOutputs& o) { return std::hash<string>{}(canon_of(o)); };
      std::vector<AdtSnapshot> snap(ks.size());
      std::vector<string> dumps(ks.size()), texts(ks.size());
      std::vector<std::size_t> chunk(ks.size());   // the outputs of the messages (ks[j-1], ks[j]]
      std::vector<string> ctexts(ks.size());       // with_store: the uninterrupted session's closed-stay rows at each checkpoint
      FakeStore ast;
      Session a(site);
      if (with_store) a.attach_adt_store(&ast, "feed", AdtStoreRole::writer);
      for (std::size_t i = 1, j = 0; i <= n; ++i) {
        a.add(msgs[i - 1].first, msgs[i - 1].second);
        if (i != ks[j]) continue;
        a.adt_export(snap[j]);
        texts[j] = snap_text(snap[j]);
        dumps[j] = restored_dump(a);
        if (with_store) ctexts[j] = ast.closed_text();
        chunk[j++] = hash(a.take());
      }
      // Each restored session runs to the next checkpoint (its rows, then its dump and its own snapshot equal the uninterrupted ones
      // there: from then on it is the session restored at that checkpoint, which is checked in turn); the first checkpoint runs to the
      // end of the file. Quadratic otherwise: the mixed files have 50000 messages (and the ASan build runs this too).
      constexpr std::size_t kHorizon = 1;
      std::size_t bad = 0, bad_state = 0, groups = 0, fed = 0;
      string first_bad;
      for (std::size_t j = 0; j < ks.size(); ++j) {
        const AdtSnapshot& s = snap[j];
        CHECK(s.position.source_offset == msgs[ks[j] - 1].second);
        groups += s.groups.size();
        const bool full = j == 0;
        const std::size_t last = full ? ks.size() - 1 : std::min(ks.size() - 1, j + kHorizon);
        Session b(site);
        FakeStore bst;
        if (with_store) {   // the store as the uninterrupted run left it (rows after the checkpoint included), its checkpoint j
          bst = ast;
          bst.ck["feed"] = s;
          b.attach_adt_store(&bst, "feed", AdtStoreRole::writer);
          REQUIRE(b.adt_load());   // rolls the closed stays back to the checkpoint's seq
        } else {
          b.adt_import(s);
        }
        for (std::size_t i = ks[j] + 1, jj = j + 1; i <= ks[last]; ++i) {
          b.add(msgs[i - 1].first, msgs[i - 1].second);
          ++fed;
          if (i != ks[jj]) continue;
          if (hash(b.take()) != chunk[jj] && bad++ == 0) first_bad = "restored at " + std::to_string(ks[j]) + ": rows differ by " + std::to_string(i);
          ++jj;
        }
        AdtSnapshot e;
        b.adt_export(e);
        if (with_store && bst.closed_text() != ctexts[last] && bad_state++ == 0 && first_bad.empty())
          first_bad = "restored at " + std::to_string(ks[j]) + ": the store's closed stays differ at " + std::to_string(ks[last]);
        if ((restored_dump(b) != dumps[last] || snap_text(e) != texts[last]) && bad_state++ == 0 && first_bad.empty()) {
          first_bad = "restored at " + std::to_string(ks[j]) + ": state differs at " + std::to_string(ks[last]);
          const auto diff = [](const string& x, const string& y) {   // the first lines in one and not the other
            std::istringstream a(x), b(y);
            std::vector<string> la, lb, o;
            for (string l; std::getline(a, l);) la.push_back(l);
            for (string l; std::getline(b, l);) lb.push_back(l);
            std::set_symmetric_difference(la.begin(), la.end(), lb.begin(), lb.end(), std::back_inserter(o));
            string r;
            for (std::size_t i = 0; i < o.size() && i < 12; ++i) r += o[i] + "\n";
            return r;
          };
          first_bad += "\nDUMP\n" + diff(restored_dump(b), dumps[last]) + "SNAP\n" + diff(snap_text(e), texts[last]);
        }
      }
      WARN(set << " " << c << (with_store ? " (store)" : " (no store)") << ": " << n << " messages, " << ks.size() << " checkpoints, "
               << fed << " messages fed to restored sessions (groups " << groups << ", closed-stay rows at the end " << ast.rows.size()
               << ", A13 reopens " << ast.tombs << ") | " << first_bad);
      CHECK(bad == 0);
      CHECK(bad_state == 0);
    }
  // the corpus has no A13: the synthetic streams of restore_tail_streams() put closes and reopens in the replayed tail
  for (const std::vector<string>& msgs : restore_tail_streams()) CHECK(restore_tail_diffs(site, msgs) == "");
  // frugal: verifies ISS-551  the corpus has no DST fold: a synthetic stream across one, restored at every message (with and
  // without a store), resolves the fold times of every output as the uninterrupted session does
  for (const bool with_store : {false, true}) CHECK(fold_restore_diffs(site, fold_stream(), with_store) == "");
  if (files == 0) SKIP("no corpus present");
}

// frugal: verifies REQ-084  an A13 in the replayed tail: for every checkpoint k of a synthetic stream (closes, reopens, a close after a
// reopen, a placeholder stay, a move), a session restored by adt_load from a store holding everything the uninterrupted run wrote
// (rows and tombstones after k included: the load rolls them back) and fed the rest stores the uninterrupted rows, and leaves the
// store's rows as the uninterrupted run did
TEST_CASE("adt restore: an A13 in the replayed tail, the store rolled back by the load", "[bed_rows][req084]") {
  const auto site = emory();
  for (const std::vector<string>& msgs : restore_tail_streams()) CHECK(restore_tail_diffs(site, msgs) == "");
}

// frugal: verifies ISS-551
// frugal: verifies REQ-084  the fold stream is in the checkpoint: a session restored at any message of a stream across a DST fall-back
// fold (inside the fold, between a message and its resend) stores the uninterrupted rows, fold times included, with and without a
// store. The stream does reach the fold states (a sticky sender, learned delay and gap, a content flag, a message begun last), and
// it needs the state: a restore that starts a fresh fold stream differs. A time section naming a sender twice (or an outcome out of
// range) is rejected, the session left as it was.
TEST_CASE("adt restore: a stream across a DST fold restored at every message resolves the fold as uninterrupted", "[bed_rows][req084][iss551]") {
  const auto site = emory();
  const std::vector<string> msgs = fold_stream();
  for (const bool with_store : {false, true}) {
    INFO((with_store ? "store" : "no store"));
    CHECK(fold_restore_diffs(site, msgs, with_store) == "");
  }
  Session a(site);
  std::size_t inside = 0;   // the restore points between the fold step and the end of the second pass
  AdtSnapshot mid;
  for (std::size_t i = 0; i < msgs.size(); ++i) {
    REQUIRE(a.add(msgs[i], static_cast<std::int64_t>(i)).err == SessionErr::ok);
    AdtSnapshot s;
    a.adt_export(s);
    const auto it = std::find_if(s.time.senders.begin(), s.time.senders.end(), [](const auto& x) { return x.msh3 == "APP"; });
    if (it != s.time.senders.end() && it->sticky && ++inside == 3) mid = s;
  }
  CHECK(inside >= 5);
  CHECK(terr(a, "fold_second") > 0);
  AdtSnapshot end;
  a.adt_export(end);
  REQUIRE(end.time.senders.size() == 3);   // APP, APP2, APP3 (sorted)
  CHECK(end.time.senders[0].msh3 == "APP");
  CHECK((end.time.senders[0].sticky && end.time.senders[0].delay_ns > 0 && end.time.senders[0].gap_ns > 0));
  CHECK((end.time.senders[2].msh3 == "APP3" && end.time.senders[2].content_s != 0 && !end.time.senders[2].anchored));
  REQUIRE(end.time.last);
  CHECK(end.time.last->msh10 == "A0210");
  // a fresh fold stream at the same point (the time section dropped) resolves the second pass differently
  {
    const std::size_t k = msgs.size() - 8;   // after C2 (A sticky; A 01:20 EST next)
    Session x(site), y(site);
    for (std::size_t i = 0; i < k; ++i) REQUIRE(x.add(msgs[i], static_cast<std::int64_t>(i)).err == SessionErr::ok);
    AdtSnapshot s;
    x.adt_export(s);
    (void)x.take();
    s.time = {};
    y.adt_import(s);
    for (std::size_t i = k; i < msgs.size(); ++i) {
      REQUIRE(x.add(msgs[i], static_cast<std::int64_t>(i)).err == SessionErr::ok);
      REQUIRE(y.add(msgs[i], static_cast<std::int64_t>(i)).err == SessionErr::ok);
    }
    CHECK(canon_of(x.take()) != canon_of(y.take()));
  }
  // a sender twice, an outcome out of range: std::invalid_argument, the session's ADT state and fold stream as they were
  const auto snap_of = [](const Session& s) {
    AdtSnapshot e;
    s.adt_export(e);
    return snap_text(e);
  };
  Session b(site);
  b.adt_import(mid);
  CHECK(snap_of(b) == snap_text(mid));
  AdtSnapshot bad = end;
  bad.time.senders.push_back(bad.time.senders.front());
  CHECK_THROWS_AS(b.adt_import(bad), std::invalid_argument);
  CHECK(snap_of(b) == snap_text(mid));
  bad = end;
  bad.time.last->outcome = 10;
  CHECK_THROWS_AS(b.adt_import(bad), std::invalid_argument);
  CHECK(snap_of(b) == snap_text(mid));
}

// frugal: verifies REQ-084  merge groups survive a restore: an alias still resolves to the surviving ID, in rows and in the state
TEST_CASE("adt snapshot: merge groups survive a restore", "[bed_rows][req084]") {
  const auto site = emory();
  Session a(site);
  a.add(adt_at("A01", "P1", kBedX, "V1", "202401020300"));
  a.add(adt_at("A40", "P1", "", "", "202401020400", "P0^^^^MR"));     // P0 joins P1 (P1 placed)
  a.add(adt_at("A40", "Q2", "", "", "202401020410", "Q1^^^^MR"));     // a group with no placement
  a.add(adt_at("A01", "P1", kBedY, "V2", "202401020420"));   // row 1
  AdtSnapshot s;
  a.adt_export(s);
  CHECK(s.format_version == AdtSnapshot::kFormatVersion);
  CHECK(s.hash_rule == AdtSnapshot::kHashRule);
  REQUIRE(s.groups.size() == 2);
  CHECK(s.placements.size() == 2);
  Session b(site);
  b.adt_import(s);
  CHECK(restored_dump(b) == restored_dump(a));
  CHECK(detail::adt_state_of(b).patient("P0") == "P1");
  CHECK(detail::adt_state_of(b).patient("Q1") == "Q2");
  CHECK(b.report().adt_placements == 2);
  CHECK(b.report().adt_aliases == a.report().adt_aliases);
  const std::vector<string> more = {adt_at("A08", "P0", kBedX, "V1", "202401020500"),    // the alias in its bed: unchanged
                                    adt_at("A01", "Q1", kBedZ, "V9", "202401020510"),    // the other group's alias: a start as Q2
                                    adt_at("A03", "P0", "", "V2", "202401020520")};      // an end as P1
  const std::size_t r0 = v2b_lines(a).size();
  for (const string& m : more) {
    REQUIRE(a.add(m).err == SessionErr::ok);
    REQUIRE(b.add(m).err == SessionErr::ok);
  }
  std::vector<string> ra = v2b_lines(a);
  ra.erase(ra.begin(), ra.begin() + static_cast<std::ptrdiff_t>(r0));
  CHECK(ra == v2b_lines(b));
  CHECK(ra == std::vector<string>{"0 Q2 V9 -", "2 P1 V2 " + std::to_string(*i64(a.outputs().visit_to_bed, "time_ns", 1))});
  CHECK(restored_dump(b) == restored_dump(a));
}

// frugal: verifies REQ-084  import interns every ID text as interning does: a hash collision is told apart by the text (ISS-523), and a
// crafted chain past the probe bound fails (AdtChainLimit)
TEST_CASE("adt snapshot: import compares the ID text on a hash collision", "[bed_rows][req084][iss523]") {
  using detail::KeyKind;
  AdtSnapshot s;
  s.groups.push_back({AdtSnapshot::patient, "A", {"B"}});
  AdtSnapshot::Placement p;
  p.patient = "A", p.visit = "V1", p.bed = {"H", "U", "1", "H^U^1"}, p.time_ns = 100;
  s.placements.push_back(p);
  s.tops.push_back({100, std::nullopt});
  detail::AdtState st;
  AdtStateTest::plant(st, KeyKind::patient, "X", "A");   // "X" in the slot of "A": a stand-in for two texts with one hash
  AdtStateTest::import_into(st, s);
  CHECK(AdtStateTest::collisions(st) >= 1);
  REQUIRE(AdtStateTest::name_at(st, KeyKind::patient, "A") != nullptr);
  CHECK(AdtStateTest::name_at(st, KeyKind::patient, "A")->text == "X");   // the planted entity kept its slot
  CHECK(st.patient("B") == "A");                                         // the alias joined A, not X
  CHECK(AdtStateTest::ident(st, KeyKind::patient, "B") == key_of(KeyKind::patient, "A"));   // A's entity: A's identity
  CHECK(AdtStateTest::open_keys(st) == std::vector<string>{"V1|A"});
  detail::AdtState chain;
  AdtStateTest::plant_chain(chain, KeyKind::patient, "A", 12);
  CHECK_THROWS_AS(AdtStateTest::import_into(chain, s), detail::AdtChainLimit);
  // through the public import: a fresh state, the same rows as a state that saw the messages
  detail::AdtState fresh;
  fresh.import_snapshot(s);
  CHECK(fresh.patient("B") == "A");
  CHECK(AdtStateTest::collisions(fresh) == 0);
}

// frugal: verifies REQ-084  a snapshot of another format or hash rule, another visit ID rule or an inconsistent one is rejected
TEST_CASE("adt snapshot: another format_version, hash_rule or visit_id_sources is rejected", "[bed_rows][req084]") {
  const auto site = emory();
  Session a(site);
  a.add(adt_at("A01", "P1", kBedX, "V1", "202401020300"));
  AdtSnapshot s;
  a.adt_export(s);
  Session b(site);
  b.add(adt_at("A01", "P2", kBedY, "V2", "202401020300"));
  const string before = restored_dump(b);
  for (int bad = 0; bad < 3; ++bad) {
    INFO("case " << bad);
    AdtSnapshot t = s;
    if (bad == 0) t.format_version = AdtSnapshot::kFormatVersion + 1;
    if (bad == 1) t.hash_rule = AdtSnapshot::kHashRule + 1;
    if (bad == 2) t.visit_id_sources = {9};
    CHECK_THROWS_AS(b.adt_import(t), std::invalid_argument);
    CHECK(restored_dump(b) == before);   // checked before anything is cleared
  }
  AdtSnapshot two = s;   // inconsistent: two placements of one visit; the state is left cleared
  two.placements.push_back(two.placements[0]);
  CHECK_THROWS_AS(b.adt_import(two), std::invalid_argument);
  CHECK(b.report().adt_placements == 0);
  AdtSnapshot none = s;
  none.placements[0].patient.clear();
  CHECK_THROWS_AS(b.adt_import(none), std::invalid_argument);
  b.adt_import(s);   // the good one still loads
  CHECK(restored_dump(b) == restored_dump(a));
  AdtSnapshot back;
  b.adt_export(back);
  CHECK(back.position.source_offset == s.position.source_offset);
  CHECK(back.position.control_id == "C202401020300");
  CHECK(back.position.msh_time_ns == s.position.msh_time_ns);
  CHECK(s.position.msh_time_ns.has_value());
}

// frugal: verifies REQ-084  the resume position's MSH-10 at every length (a short one is kept in a fixed buffer, a long one as a
// string), and an imported position until the next message
TEST_CASE("adt snapshot: the position's control_id at every length, and after import", "[bed_rows][req084]") {
  Session a(emory());
  AdtSnapshot s;
  a.adt_export(s);
  CHECK(s.position.control_id.empty());
  CHECK(!s.position.source_offset.has_value());
  for (const string id : {"", "C", "C23456789012345", "C234567890123456", "C2345678901234567890123456789", "C2"}) {
    INFO("id " << id);
    a.add(adt_msg("A01", "P1", kBedX, "03", id));
    a.adt_export(s);
    CHECK(s.position.control_id == id);
  }
  AdtSnapshot im = s;
  im.position.control_id = "IMPORTED-AND-LONGER-THAN-16";
  Session b(emory());
  b.adt_import(im);
  AdtSnapshot back;
  b.adt_export(back);
  CHECK(back.position.control_id == "IMPORTED-AND-LONGER-THAN-16");
  im.position.control_id = "SHORT";
  b.adt_import(im);
  b.adt_export(back);
  CHECK(back.position.control_id == "SHORT");
  b.add(adt_msg("A01", "P1", kBedX, "04", "NEXT"));
  b.adt_export(back);
  CHECK(back.position.control_id == "NEXT");
}

// frugal: verifies REQ-084  owner 2026-11-29: every role sends each stay it closes to the store after the commit (one row per feed and
// key: the visit, or a placeholder stay's patient); a checkpoint drops the feed's rows that ended before the newest message time minus
// the window (the bound is sent with the save), keeping the ones at the bound and the other feeds'
TEST_CASE("adt store: every role sends its closed stays after the commit; a save drops those past the window", "[bed_rows][req084]") {
  for (const AdtStoreRole role : {AdtStoreRole::writer, AdtStoreRole::reader}) {
    INFO("role " << static_cast<int>(role));
    FakeStore st;
    AdtClosedStay other;
    other.visit = "VO", other.patient = "PO", other.end_time_ns = 0;
    st.put_closed("feed-other", other);
    Session a(emory());
    a.attach_adt_store(&st, "feed-a", role);
    a.add(adt_at("A01", "P1", kBedX, "V1", "202401020300"));
    CHECK(st.cputs == 1);   // the other feed's row only
    a.add(adt_at("A03", "P1", "", "V1", "202401020500"));
    CHECK(st.cputs == 2);
    a.add(adt_at("A01", "P2", kBedY, "", "202401020510"));
    a.add(adt_at("A01", "P3", kBedY, "", "202401020520"));   // P2's placeholder stay displaced (an inferred end)
    REQUIRE(st.rows.size() == 3);
    REQUIRE(st.current("feed-a", false, "V1") != nullptr);
    const AdtClosedStay& v1 = *st.current("feed-a", false, "V1");
    CHECK(v1.patient == "P1");
    CHECK_FALSE(v1.placeholder);
    CHECK(v1.seq == 2);   // the second committed message
    REQUIRE(v1.start_time_ns.has_value());
    CHECK(*v1.start_time_ns < v1.end_time_ns);
    REQUIRE(st.current("feed-a", true, "P2") != nullptr);
    const AdtClosedStay& p2 = *st.current("feed-a", true, "P2");
    CHECK(p2.visit.empty());
    CHECK(p2.placeholder);
    CHECK(p2.seq == 4);
    CHECK(p2.bed.raw == kBedY);
    a.add(adt_at("A08", "P3", kBedY, "", "202401030500"));   // 24 h after V1's end: at the bound, kept
    a.adt_checkpoint();
    CHECK(st.rows.size() == 3);
    AdtSnapshot pos;
    a.adt_export(pos);
    REQUIRE(pos.position.msh_time_ns.has_value());
    CHECK(st.last_bound == *pos.position.msh_time_ns - kAdtClosedWindowNs);
    CHECK(pos.position.seq == 5);
    CHECK(st.ck["feed-a"].position.seq == 5);
    a.add(adt_at("A08", "P3", kBedY, "", "202401030515"));   // past V1's end + 24 h
    a.adt_checkpoint();
    REQUIRE(st.rows.size() == 2);
    CHECK(st.current("feed-a", true, "P2") != nullptr);
    CHECK(st.current("feed-other", false, "VO") != nullptr);   // another feed's rows: not this save's
  }
}

// frugal: verifies REQ-084  memory follows the pruning policy (owner 2026-11-29): a closed stay pins nothing, so the sweep drops its
// patient, visit and raw location names as any single entity's, with a store attached or not
TEST_CASE("adt state: the sweep frees a closed stay's names", "[bed_rows][req084]") {
  SessionReport::V2b c;
  for (const bool with_store : {false, true}) {
    INFO(with_store);
    FakeStore fs;
    detail::AdtState st;
    if (with_store) st.set_store(&fs, true, "f");
    detail::AdtState::Obs o;
    o.patient = "P1", o.visit = "V1", o.bed = {"RAWX", "H", "U", "X", "X"}, o.time = 10;
    st.mark(), st.msg_time(10), st.observe(o, c), st.commit();
    o.time = 20;
    st.mark(), st.msg_time(20), st.end(o, c), st.commit();
    CHECK(st.closed_pending() == (with_store ? 1u : 0u));
    using detail::KeyKind;
    REQUIRE(AdtStateTest::has_name(st, KeyKind::visit, "V1"));
    AdtStateTest::sweep(st);
    CHECK_FALSE(AdtStateTest::has_name(st, KeyKind::visit, "V1"));
    CHECK_FALSE(AdtStateTest::has_name(st, KeyKind::patient, "P1"));
    CHECK_FALSE(AdtStateTest::has_name(st, KeyKind::raw, "RAWX"));
  }
}

// frugal: verifies REQ-084  an A13 within the window (24 h by default) of the discharge reopens the stay through the store: its next
// closing row carries the start it would have had with no discharge; the A13's own row is the start row it was (ISS-517) and the
// store's row goes after the commit; past the window, or into another bed, as before. With no store attached an A13 starts a new stay
// (the rows before ISS-496)
TEST_CASE("adt state: an A13 reopens a stay closed within the window", "[bed_rows][req084]") {
  const auto site = emory();
  const auto run = [&](const std::vector<string>& msgs, FakeStore* st = nullptr) {
    FakeStore own;
    Session s(site);
    s.attach_adt_store(st ? st : &own, "feed", AdtStoreRole::writer);
    for (const string& m : msgs) REQUIRE(s.add(m).err == SessionErr::ok);
    return v2b_lines(s);
  };
  const auto run_bare = [&](const std::vector<string>& msgs) {   // no store attached
    Session s(site);
    for (const string& m : msgs) REQUIRE(s.add(m).err == SessionErr::ok);
    return v2b_lines(s);
  };
  const string a01 = adt_at("A01", "P1", kBedX, "V1", "202401020300");
  const std::vector<string> plain = run({a01, adt_at("A03", "P1", "", "V1", "202401020700")});
  REQUIRE(plain.size() == 2);
  const std::vector<string> cancel_msgs = {a01, adt_at("A03", "P1", "", "V1", "202401020500"),
                                           adt_at("A13", "P1", kBedX, "V1", "202401020600"), adt_at("A03", "P1", "", "V1", "202401020700")};
  FakeStore cst;
  const std::vector<string> cancelled = run(cancel_msgs, &cst);
  REQUIRE(cancelled.size() == 4);
  CHECK(cancelled[3] == plain[1]);   // the final closing row: A01's start
  CHECK(cancelled[2] == "0 P1 V1 -");   // the A13's row: a start, as before
  CHECK(cst.cfinds == 1);    // asked once
  CHECK(cst.tombs == 1);     // the reopen: a tombstone (seq 3) over the A03's row (seq 2); the final A03 a new row (seq 4)
  REQUIRE(cst.rows.size() == 3);
  REQUIRE(cst.current("feed", false, "V1") != nullptr);
  CHECK(cst.current("feed", false, "V1")->seq == 4);
  CHECK(cst.live() == 1);
  // no store: the A13 starts a new stay (its closing row carries the A13's time), as before ISS-496
  const std::vector<string> bare = run_bare(cancel_msgs);
  const std::vector<string> bare_ref = run_bare({adt_at("A01", "P1", kBedX, "V1", "202401020600"), adt_at("A03", "P1", "", "V1", "202401020700")});
  REQUIRE(bare.size() == 4);
  CHECK(bare[2] == "0 P1 V1 -");
  CHECK(bare[3] == bare_ref[1]);
  CHECK(bare[3] != plain[1]);
  // a placeholder stay (no visit ID) too, and across a restore between the A03 and the A13 (the restored session gets the store as
  // it was at the checkpoint)
  {
    FakeStore sa;
    Session a(site);
    a.attach_adt_store(&sa, "feed", AdtStoreRole::writer);
    a.add(adt_at("A01", "P1", kBedX, "", "202401020300"));
    a.add(adt_at("A03", "P1", "", "", "202401020500"));
    REQUIRE(sa.current("feed", true, "P1") != nullptr);
    AdtSnapshot s;
    a.adt_export(s);
    FakeStore sb = sa;
    Session b(site);
    b.attach_adt_store(&sb, "feed", AdtStoreRole::reader);
    b.adt_import(s);
    for (Session* x : {&a, &b}) {
      x->add(adt_at("A13", "P1", kBedX, "", "202401020600"));
      x->add(adt_at("A03", "P1", "", "", "202401020700"));
    }
    const std::vector<string> la = v2b_lines(a), lb = v2b_lines(b);
    REQUIRE(la.size() == 4);
    CHECK(la[3] == la[1]);
    CHECK(lb == std::vector<string>(la.begin() + 2, la.end()));
    CHECK(sb.closed_text() == sa.closed_text());
  }
  // a find_closed that throws fails the A13 (rolled back: no rows, no removal); added again, it reopens
  {
    FakeStore st;
    Session s(site);
    s.attach_adt_store(&st, "feed", AdtStoreRole::writer);
    s.add(a01);
    s.add(adt_at("A03", "P1", "", "V1", "202401020500"));
    const string out0 = canon_of(s.outputs()), dump0 = restored_dump(s);
    st.throw_cfind = true;
    CHECK_THROWS_AS(s.add(adt_at("A13", "P1", kBedX, "V1", "202401020600")), std::runtime_error);
    CHECK(canon_of(s.outputs()) == out0);
    CHECK(restored_dump(s) == dump0);
    CHECK(st.tombs == 0);
    CHECK(st.live() == 1);
    st.throw_cfind = false;
    REQUIRE(s.add(adt_at("A13", "P1", kBedX, "V1", "202401020600")).err == SessionErr::ok);
    CHECK(st.tombs == 1);
    CHECK(st.live() == 0);
  }
  // past the window: the A13's start, as before
  const std::vector<string> late = run({a01, adt_at("A03", "P1", "", "V1", "202401020500"), adt_at("A13", "P1", kBedX, "V1", "202401030501"),
                                        adt_at("A03", "P1", "", "V1", "202401030700")});
  const std::vector<string> late_ref = run({adt_at("A01", "P1", kBedX, "V1", "202401030501"), adt_at("A03", "P1", "", "V1", "202401030700")});
  REQUIRE(late.size() == 4);
  CHECK(late[3] == late_ref[1]);
  // another bed: the A13's start (a move had there been no discharge)
  const std::vector<string> moved = run({a01, adt_at("A03", "P1", "", "V1", "202401020500"), adt_at("A13", "P1", kBedY, "V1", "202401020600"),
                                         adt_at("A03", "P1", "", "V1", "202401020700")});
  const std::vector<string> moved_ref = run({adt_at("A01", "P1", kBedY, "V1", "202401020600"), adt_at("A03", "P1", "", "V1", "202401020700")});
  REQUIRE(moved.size() == 4);
  CHECK(moved[3] == moved_ref[1]);
  // A12 unchanged: an observation (a move back), no reopen
  const std::vector<string> a12 = run({a01, adt_at("A03", "P1", "", "V1", "202401020500"), adt_at("A12", "P1", kBedX, "V1", "202401020600"),
                                       adt_at("A03", "P1", "", "V1", "202401020700")});
  const std::vector<string> a12_ref = run({adt_at("A01", "P1", kBedX, "V1", "202401020600"), adt_at("A03", "P1", "", "V1", "202401020700")});
  REQUIRE(a12.size() == 4);
  CHECK(a12[3] == a12_ref[1]);
}

// frugal: verifies REQ-084  the closed-stay notes follow the message undo: a message that closed a stay (or reopened one), rolled back,
// sends no closed stay and no removal; committed, its notes are drained in order after the commit
TEST_CASE("adt state: a rolled-back message sends no closed stay and no removal", "[bed_rows][req084][iss504]") {
  SessionReport::V2b c;
  const auto obs = [&](detail::AdtState& st, const char* p, const char* v, const char* b, std::int64_t t, bool reopen = false) {
    detail::AdtState::Obs o;
    o.patient = p, o.visit = v, o.bed = {b, "H", "U", b, b}, o.time = t, o.reopen = reopen;
    st.msg_time(t);
    return st.observe(o, c);
  };
  const auto end = [&](detail::AdtState& st, const char* p, const char* v, std::int64_t t) {
    detail::AdtState::Obs o;
    o.patient = p, o.visit = v, o.time = t;
    st.msg_time(t);
    return st.end(o, c);
  };
  FakeStore fs;
  std::uint64_t seq = 0;   // as the site layer numbers the commits
  const auto drain = [&](detail::AdtState& st) {
    ++seq;
    st.drain_closed([&](AdtClosedStay& x) {
      x.seq = seq;
      fs.put_closed("f", x);
    });
  };
  detail::AdtState st;
  st.set_store(&fs, true, "f");
  st.mark(), obs(st, "P1", "V1", "X", 10), st.commit();
  st.mark(), obs(st, "P2", "V2", "Y", 11), st.commit();
  CHECK(st.closed_pending() == 0);
  const string start = AdtStateTest::dump(st);
  st.mark();
  end(st, "P1", "V1", 20);
  obs(st, "P3", "V3", "Y", 20);   // displaces P2: a second closed stay
  CHECK(st.closed_pending() == 2);
  st.roll_back();
  CHECK(st.closed_pending() == 0);   // nothing to send
  CHECK(AdtStateTest::dump(st) == start);
  st.mark(), end(st, "P1", "V1", 20), st.commit();
  REQUIRE(st.closed_pending() == 1);
  drain(st);
  CHECK(fs.cputs == 1);
  REQUIRE(fs.current("f", false, "V1") != nullptr);
  CHECK(fs.current("f", false, "V1")->start_time_ns == std::optional<std::int64_t>(10));
  CHECK(fs.current("f", false, "V1")->end_time_ns == 20);
  st.mark();
  REQUIRE(obs(st, "P1", "V1", "X", 30, true).size() == 1);   // the A13: reopened (a tombstone noted)
  CHECK(fs.cfinds == 1);
  CHECK(st.closed_pending() == 1);
  st.roll_back();
  CHECK(st.closed_pending() == 0);   // no tombstone
  CHECK(fs.tombs == 0);
  CHECK(fs.live() == 1);
  st.mark(), obs(st, "P1", "V1", "X", 30, true), st.commit();
  drain(st);
  CHECK(fs.tombs == 1);
  CHECK(fs.live() == 0);
  REQUIRE(fs.current("f", false, "V1") != nullptr);   // the tombstone carries the reopened stay's end (pruned with it)
  CHECK(fs.current("f", false, "V1")->tombstone);
  CHECK(fs.current("f", false, "V1")->end_time_ns == 20);
  CHECK(fs.rows.size() == 2);
  st.mark();
  const auto rows = end(st, "P1", "V1", 40);
  REQUIRE(rows.size() == 1);
  CHECK(rows[0].start_time == std::optional<std::int64_t>(10));   // the reopened stay's start
  st.commit();
}

// frugal: verifies REQ-084  the closed window is a session option (SessionOptions::adt_closed_window_ns, set_adt_closed_window; default
// 24 h): it bounds the A13 lookup and the bound a save sends; a negative window is an argument error
TEST_CASE("adt store: the closed window option bounds the A13 reopen and the save's prune bound", "[bed_rows][req084]") {
  const auto site = emory();
  constexpr std::int64_t kHour = 3600LL * 1000000000;
  const std::vector<string> msgs = {adt_at("A01", "P1", kBedX, "V1", "202401020300"), adt_at("A03", "P1", "", "V1", "202401020500"),
                                    adt_at("A13", "P1", kBedX, "V1", "202401020700"), adt_at("A03", "P1", "", "V1", "202401020800")};
  const auto final_start = [&](SessionOptions o, std::int64_t set = -1) {
    FakeStore st;
    Session s(site, o);
    if (set >= 0) s.set_adt_closed_window(set);
    s.attach_adt_store(&st, "feed", AdtStoreRole::writer);
    for (const string& m : msgs) REQUIRE(s.add(m).err == SessionErr::ok);
    s.adt_checkpoint();
    AdtSnapshot pos;
    s.adt_export(pos);
    CHECK(st.last_bound == *pos.position.msh_time_ns - (set >= 0 ? set : o.adt_closed_window_ns));
    const std::vector<string> l = v2b_lines(s);
    REQUIRE(l.size() == 4);
    return std::make_pair(l[3], st.tombs);
  };
  SessionOptions def;
  CHECK(def.adt_closed_window_ns == kAdtClosedWindowNs);
  CHECK(kAdtClosedWindowNs == 24 * kHour);
  const auto d = final_start(def);   // 2 h after the discharge: reopened
  CHECK(d.second == 1);
  SessionOptions one;
  one.adt_closed_window_ns = kHour;   // 1 h: past it, a new stay
  const auto o1 = final_start(one);
  CHECK(o1.second == 0);
  CHECK(o1.first != d.first);
  const auto s3 = final_start(one, 3 * kHour);   // the setter: 3 h, reopened again
  CHECK(s3.second == 1);
  CHECK(s3.first == d.first);
  SessionOptions zero;
  zero.adt_closed_window_ns = 0;   // 0: only a stay closed at the newest message time
  CHECK(final_start(zero).second == 0);
  SessionOptions neg;
  neg.adt_closed_window_ns = -1;
  CHECK_THROWS_AS(Session(site, neg), std::invalid_argument);
  Session s(site);
  CHECK_THROWS_AS(s.set_adt_closed_window(-1), std::invalid_argument);
  CHECK(detail::adt_state_of(s).closed_window() == kAdtClosedWindowNs);   // unchanged by the rejected call
}

// ---- REQ-084 (ISS-496 step 3): the store hooks (reader on a miss, writer after commit, checkpoints)

// frugal: verifies REQ-084  a reader that meets an ID it does not know asks the store once; the writer's group joins its state before
// the message goes on, so its rows carry the surviving ID (and later messages under either name are the same entity)
TEST_CASE("adt store: a reader's miss installs the group the writer stored", "[bed_rows][req084]") {
  const auto site = emory();
  FakeStore st;
  Session w(site), r(site);
  w.attach_adt_store(&st, "feed-w", AdtStoreRole::writer);
  r.attach_adt_store(&st, "feed-r", AdtStoreRole::reader);
  REQUIRE(w.add(adt_at("A01", "P1", kBedX, "V1", "202401020300")).err == SessionErr::ok);
  CHECK(st.puts == 0);
  REQUIRE(w.add(adt_at("A40", "P1", "", "", "202401020400", "P0^^^^MR")).err == SessionErr::ok);   // P0 joins P1
  CHECK(st.puts == 1);
  REQUIRE(st.groups.count({AdtSnapshot::patient, "P0"}) == 1);
  CHECK(st.groups[{AdtSnapshot::patient, "P0"}].surviving == "P1");
  CHECK(st.finds == 0);   // the writer never looks up
  // the reader's feed: P0 placed in another bed (the other ward's ADT): one lookup of P0 (a hit), one of V9 (a miss)
  REQUIRE(r.add(adt_at("A01", "P0", kBedY, "V9", "202401020410")).err == SessionErr::ok);
  CHECK(st.found == std::vector<string>{"P0", "V9"});
  CHECK(v2b_lines(r) == std::vector<string>{"0 P1 V9 -"});
  const auto& rs = detail::adt_state_of(r);
  CHECK(rs.patient("P0") == "P1");
  CHECK(rs.patient("P1") == "P1");
  CHECK(r.report().adt_aliases == 1);
  // the survivor's own name is the same entity: no lookup (it was installed with the group), an end row as P1
  REQUIRE(r.add(adt_at("A03", "P1", "", "V9", "202401020500")).err == SessionErr::ok);
  CHECK(st.finds == 2);
  const std::vector<string> l = v2b_lines(r);
  REQUIRE(l.size() == 2);
  CHECK(l[1].rfind("2 P1 V9 ", 0) == 0);
  CHECK(st.puts == 1);   // a reader never sends a merge
}

// frugal: verifies REQ-084  the negative memo: an ID the store has no group of is looked up once (an observation interns it; an end of
// an unknown patient is remembered in the memo); the sweep clears the memo, so it is looked up again after one
TEST_CASE("adt store: one lookup per new ID (the negative memo)", "[bed_rows][req084]") {
  FakeStore st;
  Session r(emory());
  r.attach_adt_store(&st, "feed-r", AdtStoreRole::reader);
  r.add(adt_at("A01", "Q1", kBedX, "V1", "202401020300"));
  CHECK(st.found == std::vector<string>{"Q1", "V1"});
  r.add(adt_at("A08", "Q1", kBedX, "V1", "202401020310"));   // unchanged: no lookup
  r.add(adt_at("A02", "Q1", kBedY, "V1", "202401020320"));   // a move: known IDs, no lookup
  CHECK(st.finds == 2);
  r.add(adt_at("A03", "Z9", "", "", "202401020330"));   // an unknown patient's end: looked up, not interned (memo)
  CHECK(st.finds == 3);
  auto& state = const_cast<detail::AdtState&>(detail::adt_state_of(r));
  CHECK(state.store_misses() >= 1);
  r.add(adt_at("A03", "Z9", "", "", "202401020340"));   // the memo: no second lookup
  r.add(adt_at("A03", "Z9", "", "", "202401020350"));
  CHECK(st.finds == 3);
  AdtStateTest::sweep(state);   // the sweep clears the memo
  CHECK(state.store_misses() == 0);
  r.add(adt_at("A03", "Z9", "", "", "202401020400"));
  CHECK(st.finds == 4);
  CHECK(st.found.back() == "Z9");
  r.reset_adt_state();   // so does a reset (and a reload)
  CHECK(state.store_misses() == 0);
}

// frugal: verifies REQ-084  a writer's merges go to the store only when the message commits: a message rolled back after its merge (a
// hash chain past the probe bound in its visit ID: a counted reject) sends nothing; the same merge committed sends one group
TEST_CASE("adt store: a rolled-back message sends no merge", "[bed_rows][req084][iss504]") {
  FakeStore st;
  Session w(emory());
  w.attach_adt_store(&st, "feed-w", AdtStoreRole::writer);
  REQUIRE(w.add(adt_at("A01", "P1", kBedX, "V1", "202401020300")).err == SessionErr::ok);
  AdtStateTest::plant_chain(const_cast<detail::AdtState&>(detail::adt_state_of(w)), detail::KeyKind::visit, "VX", 16);
  const string before = AdtStateTest::dump(detail::adt_state_of(w));
  // the merge (MRG before the pair's observation), then the observation interns VX: AdtChainLimit, the message rolled back
  CHECK(w.add(adt_at("A40", "P1", kBedY, "VX", "202401020400", "P0^^^^MR")).err == SessionErr::adt_chain_limit);
  CHECK(st.puts == 0);
  CHECK(AdtStateTest::dump(detail::adt_state_of(w)) == before);
  CHECK(detail::adt_state_of(w).patient("P0") == "P0");
  REQUIRE(w.add(adt_at("A40", "P1", "", "", "202401020410", "P0^^^^MR")).err == SessionErr::ok);
  CHECK(st.puts == 1);
  CHECK(st.groups[{AdtSnapshot::patient, "P0"}].aliases == std::vector<string>{"P0"});
  REQUIRE(w.add(adt_at("A08", "P1", kBedX, "V1", "202401020420")).err == SessionErr::ok);   // no merge: nothing sent
  CHECK(st.puts == 1);
}

// frugal: verifies REQ-084  checkpoint_every N: a save after every N committed messages since the last save (adt_checkpoint starts
// the count again); the checkpoint carries the committed message's position
TEST_CASE("adt store: checkpoint_every saves on the right commits", "[bed_rows][req084]") {
  FakeStore st;
  Session s(emory());
  s.attach_adt_store(&st, "feed-a", AdtStoreRole::writer, 3);
  std::vector<int> saves;
  std::vector<string> ts;
  for (int i = 0; i < 7; ++i) {
    ts.push_back("2024010203" + std::to_string(10 + i));
    REQUIRE(s.add(adt_at(i == 0 ? "A01" : "A08", "P1", kBedX, "V1", ts.back())).err == SessionErr::ok);
    saves.push_back(st.saves);
  }
  CHECK(saves == std::vector<int>{0, 0, 1, 1, 1, 2, 2});
  REQUIRE(st.ck.count("feed-a") == 1);
  CHECK(st.ck["feed-a"].position.control_id == "C" + ts[5]);
  CHECK(st.ck["feed-a"].placements.size() == 1);
  s.adt_checkpoint();   // explicit: a save now, the count starts again
  CHECK(st.saves == 3);
  CHECK(st.ck["feed-a"].position.control_id == "C" + ts[6]);
  for (int i = 0; i < 3; ++i) {
    s.add(adt_at("A08", "P1", kBedX, "V1", "2024010204" + std::to_string(10 + i)));
    CHECK(st.saves == (i < 2 ? 3 : 4));
  }
  s.attach_adt_store(&st, "feed-a", AdtStoreRole::writer);   // checkpoint_every 0: none
  for (int i = 0; i < 4; ++i) s.add(adt_at("A08", "P1", kBedX, "V1", "2024010205" + std::to_string(10 + i)));
  CHECK(st.saves == 4);
  s.attach_adt_store(nullptr, "", AdtStoreRole::writer);   // detached: no store call
  CHECK_THROWS_AS(s.adt_checkpoint(), std::logic_error);
  CHECK_THROWS_AS(s.adt_load(), std::logic_error);
}

// frugal: verifies REQ-084  adt_checkpoint, then adt_load in a fresh session attached to the same store and feed: the fresh session fed
// the messages after the checkpoint stores the rows the first one stored for them; a feed with no checkpoint loads nothing
TEST_CASE("adt store: adt_checkpoint and adt_load continue with the same rows", "[bed_rows][req084]") {
  const auto site = emory();
  FakeStore st;
  Session a(site);
  a.attach_adt_store(&st, "feed-a", AdtStoreRole::writer);
  a.add(adt_at("A01", "P1", kBedX, "V1", "202401020300"));
  a.add(adt_at("A40", "P1", "", "", "202401020310", "P0^^^^MR"));
  a.add(adt_at("A01", "P2", kBedY, "V2", "202401020320"));
  a.adt_checkpoint();
  REQUIRE(st.saves == 1);
  const std::size_t r0 = v2b_lines(a).size();
  const std::vector<string> more = {adt_at("A08", "P0", kBedX, "V1", "202401020330"),   // the alias in its bed: unchanged
                                    adt_at("A02", "P0", kBedZ, "V1", "202401020340"),   // a move, as P1
                                    adt_at("A03", "P2", "", "V2", "202401020350")};     // an end
  for (const string& m : more) REQUIRE(a.add(m).err == SessionErr::ok);
  std::vector<string> ra = v2b_lines(a);
  ra.erase(ra.begin(), ra.begin() + static_cast<std::ptrdiff_t>(r0));
  REQUIRE(ra.size() == 2);
  Session b(site);
  b.attach_adt_store(&st, "feed-a", AdtStoreRole::writer);
  CHECK(b.adt_load());
  CHECK(st.loads == 1);
  CHECK((st.rollbacks == 1 && st.last_rollback == 3));   // frugal: REQ-084  the store's closed stays back to the checkpoint's seq
  CHECK(st.grollbacks == 1);                             // frugal: ISS-552  a writer's groups too
  AdtSnapshot pos;
  b.adt_export(pos);
  CHECK(pos.position.control_id == "C202401020320");
  CHECK(pos.position.seq == 3);
  for (const string& m : more) REQUIRE(b.add(m).err == SessionErr::ok);
  CHECK(v2b_lines(b) == ra);
  CHECK(restored_dump(b) == restored_dump(a));
  Session c(site);
  c.attach_adt_store(&st, "feed-none", AdtStoreRole::reader);
  CHECK_FALSE(c.adt_load());
  CHECK(c.report().adt_placements == 0);
  CHECK((st.rollbacks == 2 && st.last_rollback == 0));   // no checkpoint, nothing committed: the feed's rows all go
  CHECK(st.grollbacks == 1);                             // frugal: ISS-552  a reader never rolls groups back
  // a session that committed messages and finds no checkpoint keeps its own rows (rolled back to its own seq)
  FakeStore s2;
  Session d(site);
  d.attach_adt_store(&s2, "feed-d", AdtStoreRole::writer);
  d.add(adt_at("A01", "P1", kBedX, "V1", "202401020300"));
  d.add(adt_at("A03", "P1", "", "V1", "202401020310"));
  REQUIRE(s2.rows.size() == 1);
  CHECK_FALSE(d.adt_load());
  CHECK(s2.last_rollback == 2);
  CHECK(s2.rows.size() == 1);
  // a reader's reload on a miss (find_group) never rolls anything back
  Session r(site);
  r.attach_adt_store(&s2, "feed-d", AdtStoreRole::reader);
  r.add(adt_at("A01", "P9", kBedY, "V9", "202401020320"));
  CHECK(s2.finds > 0);
  CHECK(s2.rollbacks == 1);
  CHECK(s2.rows.size() == 1);
}

// frugal: verifies REQ-084  roles: a reader merges in its own state but never sends a merge; a writer never looks a group up
TEST_CASE("adt store: a reader never calls put_merge, a writer never calls find_group", "[bed_rows][req084]") {
  const auto site = emory();
  const std::vector<string> msgs = {adt_at("A01", "P1", kBedX, "V1", "202401020300"), adt_at("A40", "P1", "", "", "202401020310", "P0^^^^MR"),
                                    adt_at("A42", "P1", kBedX, "V2", "202401020320", "P1^^^^MR||||V1"),
                                    adt_at("A01", "P0", kBedY, "", "202401020330")};
  FakeStore rs, ws;
  Session r(site), w(site);
  r.attach_adt_store(&rs, "feed", AdtStoreRole::reader);
  w.attach_adt_store(&ws, "feed", AdtStoreRole::writer);
  for (const string& m : msgs) {
    REQUIRE(r.add(m).err == SessionErr::ok);
    REQUIRE(w.add(m).err == SessionErr::ok);
  }
  CHECK(rs.puts == 0);
  CHECK(rs.finds > 0);
  CHECK(detail::adt_state_of(r).patient("P0") == "P1");   // merged in the reader's own state
  CHECK(ws.finds == 0);
  CHECK(ws.puts == 2);   // the patient merge and the visit merge
  CHECK(ws.groups.count({AdtSnapshot::visit, "V1"}) == 1);
  CHECK(v2b_lines(r) == v2b_lines(w));
}

// frugal: verifies REQ-084  with no store attached (never, or detached), or with an empty store in either role, the rows are the rows of
// a session without the hooks
TEST_CASE("adt store: no store attached (or an empty one) gives the same rows", "[bed_rows][req084]") {
  const auto site = emory();
  const std::vector<string> msgs = {adt_at("A01", "P1", kBedX, "V1", "202401020300"), adt_at("A01", "P2", kBedY, "", "202401020305"),
                                    adt_at("A40", "P1", "", "", "202401020310", "P0^^^^MR"),
                                    adt_at("A02", "P0", kBedZ, "V1", "202401020320"), adt_at("A13", "P2", kBedY, "", "202401020325"),
                                    adt_at("A03", "P2", "", "", "202401020330"), adt_at("A03", "Z1", "", "", "202401020335"),
                                    adt_at("A01", "P3", kBedX, "V3", "202401020340")};
  const auto run = [&](AdtStore* store, AdtStoreRole role, bool detach) {
    Session s(site);
    if (store) s.attach_adt_store(store, "feed", role);
    if (detach) s.attach_adt_store(nullptr, "", role);
    for (const string& m : msgs) REQUIRE(s.add(m).err == SessionErr::ok);
    return std::make_pair(canon_of(s.outputs()), restored_dump(s));
  };
  FakeStore e1, e2, e3;
  const auto ref = run(nullptr, AdtStoreRole::writer, false);
  CHECK(run(&e1, AdtStoreRole::writer, true) == ref);
  CHECK(e1.finds + e1.puts + e1.saves + e1.cputs + e1.cfinds + e1.rollbacks == 0);
  CHECK(run(&e2, AdtStoreRole::reader, false) == ref);
  CHECK(e2.finds > 0);
  CHECK(run(&e3, AdtStoreRole::writer, false) == ref);
  CHECK(e3.puts == 1);
}

// frugal: verifies REQ-084  errors: a find_group that throws fails the message (rolled back, the exception to the caller); a put_merge
// that throws after the commit goes to the caller with the message committed (its rows stored)
TEST_CASE("adt store: a throwing find_group rolls the message back, a throwing put_merge leaves it committed", "[bed_rows][req084][iss465]") {
  const auto site = emory();
  FakeStore st;
  Session r(site);
  r.attach_adt_store(&st, "feed-r", AdtStoreRole::reader);
  r.add(adt_at("A01", "P1", kBedX, "V1", "202401020300"));
  const string out0 = canon_of(r.outputs()), dump0 = restored_dump(r);
  const std::uint64_t msgs0 = r.report().messages;
  st.throw_find = true;
  CHECK_THROWS_AS(r.add(adt_at("A01", "P7", kBedY, "V7", "202401020310")), std::runtime_error);
  CHECK(canon_of(r.outputs()) == out0);
  CHECK(restored_dump(r) == dump0);
  CHECK(r.report().messages == msgs0);
  st.throw_find = false;
  REQUIRE(r.add(adt_at("A01", "P7", kBedY, "V7", "202401020310")).err == SessionErr::ok);
  CHECK(v2b_lines(r).size() == 2);

  FakeStore ws;
  Session w(site);
  w.attach_adt_store(&ws, "feed-w", AdtStoreRole::writer);
  w.add(adt_at("A01", "P1", kBedX, "V1", "202401020300"));
  ws.throw_put = true;
  CHECK_THROWS_AS(w.add(adt_at("A40", "P1", kBedX, "V1", "202401020310", "P0^^^^MR")), std::runtime_error);
  CHECK(w.report().messages == 2);   // committed
  CHECK(w.outputs().adt_events.rows() == 2);
  CHECK(detail::adt_state_of(w).patient("P0") == "P1");
  ws.throw_put = false;
  REQUIRE(w.add(adt_at("A08", "P1", kBedX, "V1", "202401020320")).err == SessionErr::ok);
  CHECK(ws.puts == 1);   // the merge not sent was dropped (no retry)
}

// ---- ISS-552: merge-group eviction (LRU, backed by the ADT store)

namespace {
// an ADT message as adt_at, with PID-18 (the account) `acct`
string adt_acct(const string& ev, const string& pid3, const string& acct, const string& bed, const string& pv119, const string& ts,
                const string& mrg = "") {
  string m = msh("ADT^" + ev, "2.6", ts + "00-0500", "C" + ts) + "EVN|" + ev + "|" + ts + "00-0500\r" + "PID|1||" + pid3 +
             "^^^^MR||DOE^JANE||19800101|F" + string(10, '|') + acct + "\r";
  if (!mrg.empty()) m += "MRG|" + mrg + "\r";
  if (!bed.empty() || !pv119.empty()) m += "PV1|1|I|" + bed + string(16, '|') + pv119 + "\r";
  return m;
}

// frugal: verifies ISS-552  a synthetic merge-heavy ADT stream (seeded): admissions, moves, discharges, updates and A13s over small
// pools of patients, visits, accounts and beds, with A40 / A47 patient merges (chains and re-merges: survivors are drawn from the
// same pool, so a survivor is merged again later and a merged ID is named again long after its merge), A41 account merges, A42 visit
// merges and A44 account moves. One message per minute from 2024-01-02 00:00. scale: the pools (and beds) that many times larger.
std::vector<string> merge_stream(unsigned seed, int n, int scale = 1) {
  std::mt19937 g(seed);
  const auto pick = [&](const char* p, int k) { return string(p) + std::to_string(std::uniform_int_distribution<int>(0, k - 1)(g)); };
  const auto bed = [&]() { return "EUH-4TN-T4" + std::to_string(30 + std::uniform_int_distribution<int>(0, 8 * scale - 1)(g)); };
  std::vector<string> out;
  for (int i = 0; i < n; ++i) {
    char ts[16];
    std::snprintf(ts, sizeof ts, "202401%02d%02d%02d", 2 + i / 1440, i / 60 % 24, i % 60);
    const string p = pick("P", 40 * scale), v = pick("V", 60 * scale), a = pick("A", 30 * scale);
    const int r = std::uniform_int_distribution<int>(0, 99)(g);
    if (r < 28) out.push_back(adt_acct("A01", p, a, bed(), v, ts));
    else if (r < 42) out.push_back(adt_acct("A02", p, a, bed(), v, ts));
    else if (r < 52) out.push_back(adt_acct("A03", p, a, "", v, ts));
    else if (r < 60) out.push_back(adt_acct("A08", p, a, bed(), v, ts));
    else if (r < 63) out.push_back(adt_acct("A13", p, a, bed(), v, ts));
    else if (r < 75) out.push_back(adt_acct(r < 70 ? "A40" : "A47", p, a, "", "", ts, pick("P", 40 * scale) + "^^^^MR"));
    else if (r < 83) out.push_back(adt_acct("A41", p, a, "", "", ts, "||" + pick("A", 30 * scale)));
    else if (r < 93) out.push_back(adt_acct("A42", p, a, bed(), v, ts, p + "^^^^MR||||" + pick("V", 60 * scale)));
    else out.push_back(adt_acct("A44", p, a, "", "", ts, pick("P", 40 * scale) + "^^^^MR||" + pick("A", 30 * scale)));
  }
  return out;
}

SessionOptions capped(std::int64_t cap) {
  SessionOptions o;
  o.adt_max_groups = cap;
  return o;
}

// a store's groups as sorted text lines (aliases sorted: a group is a set of names)
string groups_text(const FakeStore& st) {
  string r;
  for (const auto& [k, g] : st.groups) {
    r += std::to_string(k.first) + "|" + k.second + ": " + g.surviving;
    std::vector<string> a = g.aliases;
    std::sort(a.begin(), a.end());
    for (const string& x : a) r += " " + x;
    r += "\n";
  }
  return r;
}

struct CapRun {
  string rows, closed, groups;
  std::uint64_t evictions = 0, reloads = 0;
};
// the messages through a session with the cap: no store (store nullptr), else attached in `role` ("feed")
CapRun cap_run(const std::shared_ptr<const Site>& site, const std::vector<string>& msgs, std::int64_t cap, FakeStore* store,
               AdtStoreRole role) {
  Session s(site, capped(cap));
  if (store) s.attach_adt_store(store, "feed", role);
  for (const string& m : msgs) s.add(m);   // a corpus may hold rejects (compared as rows of message_error)
  CapRun r;
  r.rows = canon_of(s.outputs());
  if (store) r.closed = store->closed_text(), r.groups = groups_text(*store);
  r.evictions = s.report().adt_evictions, r.reloads = s.report().adt_reloads;
  return r;
}

// "" when the messages give the same rows of every output with each cap in `caps` as with none: no store (and no eviction), a writer
// (the same closed stays and groups in its store), and a reader on a copy of the store the writer left (the same closed stays). Each
// capped writer and reader run must evict and reload when `must_evict`.
string cap_diffs(const std::shared_ptr<const Site>& site, const std::vector<string>& msgs, std::initializer_list<std::int64_t> caps,
                 bool must_evict) {
  string d;
  const CapRun none = cap_run(site, msgs, 0, nullptr, AdtStoreRole::writer);
  FakeStore w0;
  const CapRun wref = cap_run(site, msgs, 0, &w0, AdtStoreRole::writer);
  FakeStore r0 = w0;
  const CapRun rref = cap_run(site, msgs, 0, &r0, AdtStoreRole::reader);
  for (const std::int64_t cap : caps) {
    const string c = "cap " + std::to_string(cap) + ": ";
    const CapRun ns = cap_run(site, msgs, cap, nullptr, AdtStoreRole::writer);
    if (ns.rows != none.rows) d += c + "no store: rows differ\n";
    if (ns.evictions != 0) d += c + "no store: evicted\n";
    FakeStore w;
    const CapRun wr = cap_run(site, msgs, cap, &w, AdtStoreRole::writer);
    if (wr.rows != wref.rows) d += c + "writer: rows differ\n";
    if (wr.closed != wref.closed) d += c + "writer: closed stays differ\n";
    if (wr.groups != wref.groups) d += c + "writer: groups differ\n";
    if (must_evict && (wr.evictions == 0 || wr.reloads == 0)) d += c + "writer: no eviction or no reload\n";
    FakeStore r = w0;
    const CapRun rd = cap_run(site, msgs, cap, &r, AdtStoreRole::reader);
    if (rd.rows != rref.rows) d += c + "reader: rows differ\n";
    if (rd.closed != rref.closed) d += c + "reader: closed stays differ\n";
    if (must_evict && (rd.evictions == 0 || rd.reloads <= rref.reloads)) d += c + "reader: no eviction or no reload\n";
  }
  return d;
}

// "" when, for every k in ks, a writer with the cap restored at k and fed the rest stores the rows of every output the uninterrupted
// writer with the same cap stores after k, and leaves the same closed stays and groups in its store. Restored twice: from a copy of
// the store as the checkpoint at k left it (a crash just after the checkpoint), and (frugal: ISS-552) from a copy of the store as the
// uninterrupted run left it (a crash at the end: the merges and closes after k already in the store; adt_load rolls them back)
string cap_restore_diffs(const std::shared_ptr<const Site>& site, const std::vector<string>& msgs, std::int64_t cap,
                         const std::vector<std::size_t>& ks) {
  string r;
  for (const std::size_t k : ks) {
    FakeStore st;
    Session a(site, capped(cap));
    a.attach_adt_store(&st, "feed", AdtStoreRole::writer);
    for (std::size_t i = 0; i < k; ++i) a.add(msgs[i]);
    a.adt_checkpoint();
    FakeStore at = st;
    (void)a.take();
    for (std::size_t i = k; i < msgs.size(); ++i) a.add(msgs[i]);
    const string rows_a = canon_of(a.take());
    FakeStore fin = st;
    for (FakeStore* from : {&at, &fin}) {
      Session b(site, capped(cap));
      b.attach_adt_store(from, "feed", AdtStoreRole::writer);
      REQUIRE(b.adt_load());
      for (std::size_t i = k; i < msgs.size(); ++i) b.add(msgs[i]);
      const string kk = "k=" + std::to_string(k) + (from == &at ? " (store at k)" : " (store at end)") + ": ";
      if (canon_of(b.take()) != rows_a) r += kk + "rows differ\n";
      if (from->closed_text() != st.closed_text()) r += kk + "closed stays differ\n";
      if (groups_text(*from) != groups_text(st)) r += kk + "groups differ\n";
    }
  }
  return r;
}

// frugal: verifies ISS-552  a merge between the checkpoint and the end, with an alias of its group named before it: prefix {ZB: ZA}
// (evicted at cap 1 by {Q9: Q8}), then after k: ZQ1 placed (a writer's lookup: no group yet), ZA named (reloads {ZB: ZA}), the
// merge {ZQ2: ZQ1}, the merge of ZB into ZC (re-points ZA), ZA named again. k = the index of the ZQ1 admission (from the start of
// the fragment). day: the messages' day of 2024-01 ("02": from 03:00).
std::vector<string> late_merge_stream(std::size_t& k, const string& day = "02") {
  const string d = "202401" + day;
  std::vector<string> m = {adt_at("A40", "ZB", "", "", d + "0300", "ZA^^^^MR"), adt_at("A40", "Q9", "", "", d + "0310", "Q8^^^^MR"),
                           adt_at("A08", "Q9", "", "", d + "0320")};
  k = m.size();
  for (const string& x : {adt_at("A01", "ZQ1", kBedX, "ZV1", d + "0330"), adt_at("A08", "ZA", "", "", d + "0340"),
                          adt_at("A40", "ZQ2", "", "", d + "0350", "ZQ1^^^^MR"), adt_at("A40", "ZC", "", "", d + "0400", "ZB^^^^MR"),
                          adt_at("A08", "ZA", "", "", d + "0410"), adt_at("A02", "ZQ1", kBedY, "ZV1", d + "0420")})
    m.push_back(x);
  return m;
}
}  // namespace

// frugal: verifies ISS-552
// frugal: verifies REQ-080  with a store attached and a tiny cap (1, 2, 3), every output equals the run with no cap on a synthetic
// merge-heavy stream (merge chains, re-merges, IDs named long after their merge; patient, account and visit groups): writer and reader
// evict and reload; with no store nothing is evicted whatever the cap
TEST_CASE("adt eviction: a tiny cap gives the rows of no cap on a merge-heavy stream", "[bed_rows][iss552]") {
  const auto site = emory();
  for (const unsigned seed : {1u, 2u, 3u}) {
    INFO("seed " << seed);
    const std::vector<string> msgs = merge_stream(seed, 600);
    Session ok(site);
    for (const string& m : msgs) REQUIRE(ok.add(m).err == SessionErr::ok);   // the stream is valid: every message stores
    CHECK(cap_diffs(site, msgs, {1, 2, 3}, true) == "");
  }
  {   // every sweep mode
    const SweepHook off(SweepMode::off);
    CHECK(cap_diffs(site, merge_stream(4, 400), {1}, true) == "");
  }
  const SweepHook always(SweepMode::always);
  CHECK(cap_diffs(site, merge_stream(5, 400), {1}, true) == "");
}

// frugal: verifies ISS-552  an evicted group's names leave the negative memo: an ID looked up as new (memo), then merged, evicted and
// named again is reloaded (its row carries the surviving ID); the gauges count evictions and reloads
TEST_CASE("adt eviction: an evicted ID is reloaded, not taken from the negative memo", "[bed_rows][iss552]") {
  const SweepHook off(SweepMode::off);   // no sweep clears the memo
  FakeStore st;
  Session w(emory(), capped(1));
  w.attach_adt_store(&st, "feed", AdtStoreRole::writer);
  REQUIRE(w.add(adt_at("A01", "P5", kBedX, "V5", "202401020300")).err == SessionErr::ok);   // P5 looked up: memo
  REQUIRE(w.add(adt_at("A40", "P6", "", "", "202401020310", "P5^^^^MR")).err == SessionErr::ok);   // {P6: P5}
  REQUIRE(w.add(adt_at("A03", "P6", "", "V5", "202401020320")).err == SessionErr::ok);
  REQUIRE(w.add(adt_at("A40", "Q2", "", "", "202401020330", "Q1^^^^MR")).err == SessionErr::ok);   // {Q2: Q1}
  REQUIRE(w.add(adt_at("A08", "Q2", "", "", "202401020340")).err == SessionErr::ok);   // the count: {P6: P5} (older) evicted
  CHECK(w.report().adt_evictions == 1);
  const auto& s = detail::adt_state_of(w);
  CHECK(s.patient("P5") == "P5");   // not in memory (patient() does not look up)
  CHECK(s.patient("Q1") == "Q2");
  const int finds = st.finds;
  REQUIRE(w.add(adt_at("A01", "P5", kBedY, "V7", "202401020350")).err == SessionErr::ok);
  CHECK(st.finds > finds);
  CHECK(w.report().adt_reloads == 1);
  CHECK(v2b_lines(w).back() == "0 P6 V7 -");
  CHECK(s.patient("P5") == "P6");
}

// frugal: verifies ISS-552  what is never evicted: a group an open placement holds, a group whose put_merge failed, a reader's own
// merges; with no store, nothing. A negative cap is an argument error.
TEST_CASE("adt eviction: pinned, unsent and reader-merged groups stay; no store evicts nothing", "[bed_rows][iss552]") {
  const auto site = emory();
  {   // an open placement holds {P1: P0}: the newer {Q2: Q1} goes
    FakeStore st;
    Session w(site, capped(1));
    w.attach_adt_store(&st, "feed", AdtStoreRole::writer);
    REQUIRE(w.add(adt_at("A01", "P1", kBedX, "V1", "202401020300")).err == SessionErr::ok);
    REQUIRE(w.add(adt_at("A40", "P1", "", "", "202401020310", "P0^^^^MR")).err == SessionErr::ok);
    REQUIRE(w.add(adt_at("A40", "Q2", "", "", "202401020320", "Q1^^^^MR")).err == SessionErr::ok);
    REQUIRE(w.add(adt_at("A08", "P1", kBedX, "V1", "202401020330")).err == SessionErr::ok);
    CHECK(w.report().adt_evictions == 1);
    CHECK(detail::adt_state_of(w).patient("P0") == "P1");
    CHECK(detail::adt_state_of(w).patient("Q1") == "Q1");
  }
  {   // put_merge fails for {P1: P0} (committed, not in the store): it stays; {Q2: Q1} the store holds goes
    FakeStore st;
    Session w(site, capped(1));
    w.attach_adt_store(&st, "feed", AdtStoreRole::writer);
    st.throw_put = true;
    CHECK_THROWS_AS(w.add(adt_at("A40", "P1", "", "", "202401020300", "P0^^^^MR")), std::runtime_error);
    st.throw_put = false;
    REQUIRE(w.add(adt_at("A40", "Q2", "", "", "202401020310", "Q1^^^^MR")).err == SessionErr::ok);
    REQUIRE(w.add(adt_at("A08", "Q2", "", "", "202401020320")).err == SessionErr::ok);
    CHECK(w.report().adt_evictions == 1);
    CHECK(detail::adt_state_of(w).patient("P0") == "P1");
    CHECK(detail::adt_state_of(w).patient("Q1") == "Q1");
  }
  {   // a reader's own merges never reach the store: never evicted
    FakeStore st;
    Session r(site, capped(1));
    r.attach_adt_store(&st, "feed", AdtStoreRole::reader);
    for (const string& m : {adt_at("A40", "P1", "", "", "202401020300", "P0^^^^MR"), adt_at("A40", "Q2", "", "", "202401020310", "Q1^^^^MR"),
                            adt_at("A40", "R2", "", "", "202401020320", "R1^^^^MR"), adt_at("A08", "R2", "", "", "202401020330")})
      REQUIRE(r.add(m).err == SessionErr::ok);
    CHECK(r.report().adt_evictions == 0);
    CHECK(detail::adt_state_of(r).patient("P0") == "P1");
    CHECK(st.puts == 0);
  }
  {   // no store: a cap evicts nothing
    Session n(site, capped(1));
    for (const string& m : merge_stream(7, 200)) REQUIRE(n.add(m).err == SessionErr::ok);
    CHECK(n.report().adt_evictions == 0);
    CHECK(n.report().adt_reloads == 0);
    CHECK(n.report().adt_aliases > 1);
  }
  CHECK_THROWS_AS(Session(site, capped(-1)), std::invalid_argument);
  Session s(site);
  CHECK_THROWS_AS(s.set_adt_max_groups(-1), std::invalid_argument);
  s.set_adt_max_groups(0);
  CHECK(detail::adt_state_of(s).group_cap() == 0);
  s.set_adt_max_groups(5);
  CHECK(detail::adt_state_of(s).group_cap() == 5);
}

// frugal: verifies ISS-552
// frugal: verifies REQ-084  restart with a cap: a writer restored at k (the store as its checkpoint left it) and fed the rest stores
// the uninterrupted capped writer's rows, closed stays and groups
TEST_CASE("adt eviction: restore plus re-feed equals the uninterrupted run with the same cap", "[bed_rows][iss552][req084]") {
  const auto site = emory();
  const std::vector<string> msgs = merge_stream(11, 240);
  std::vector<std::size_t> ks;
  for (std::size_t k = 0; k <= msgs.size(); k += 17) ks.push_back(k);
  ks.push_back(msgs.size());
  for (const std::int64_t cap : {1, 2}) {
    INFO("cap " << cap);
    CHECK(cap_restore_diffs(site, msgs, cap, ks) == "");
  }
}

// frugal: verifies ISS-552
// frugal: verifies REQ-084  restart with a cap from the store as the uninterrupted run left it: a merge committed after the checkpoint
// is in the store, and a re-fed message names an ID of that group before the re-fed merge. adt_load rolls the writer's group changes
// after the checkpoint back (rollback_groups), so the lookups find the groups as the uninterrupted run did: the same rows, the same
// groups at the end (the merge of ZB into ZC re-points ZA again)
TEST_CASE("adt eviction: restore from the final store rolls back the merges after the checkpoint", "[bed_rows][iss552][req084]") {
  const auto site = emory();
  std::size_t k = 0;
  const std::vector<string> msgs = late_merge_stream(k);
  FakeStore st;
  Session a(site, capped(1));
  a.attach_adt_store(&st, "feed", AdtStoreRole::writer);
  for (std::size_t i = 0; i < k; ++i) REQUIRE(a.add(msgs[i]).err == SessionErr::ok);
  a.adt_checkpoint();
  REQUIRE(a.report().adt_evictions >= 1);   // {ZB: ZA} is not in the checkpoint: only the store has it
  (void)a.take();
  for (std::size_t i = k; i < msgs.size(); ++i) REQUIRE(a.add(msgs[i]).err == SessionErr::ok);
  const string rows_a = canon_of(a.take());
  REQUIRE(groups_text(st).find("ZQ1: ZQ2") != string::npos);   // the late merges are in the store
  FakeStore fin = st;
  Session b(site, capped(1));
  b.attach_adt_store(&fin, "feed", AdtStoreRole::writer);
  REQUIRE(b.adt_load());
  CHECK(fin.grollbacks == 1);
  CHECK(groups_text(fin).find("ZQ1") == string::npos);           // {ZQ2: ZQ1} undone
  CHECK(groups_text(fin).find("|ZA: ZB ZA\n") != string::npos);   // ZA back to ZB (the re-pointing undone)
  for (std::size_t i = k; i < msgs.size(); ++i) REQUIRE(b.add(msgs[i]).err == SessionErr::ok);
  CHECK(canon_of(b.take()) == rows_a);
  CHECK(groups_text(fin) == groups_text(st));
  CHECK(cap_restore_diffs(site, msgs, 1, {0, 1, k, k + 1, k + 2, k + 3, msgs.size()}) == "");
}

namespace {
// the messages of a corpus file (eval/benches/data/<set>/<c>.hl7); empty when it is not present
std::vector<string> corpus_file(const char* set, const char* c) {
  const string file = HL7CORE_SRC_PATH_("/eval/benches/data/") + set + "/" + c + ".hl7";
  std::vector<string> msgs;
  if (!std::ifstream(file).good()) return msgs;
  const string text = golden::slurp(file);
  RecordSplitter sp(text);
  for (std::string_view r; sp.next(r);) msgs.emplace_back(r);
  return msgs;
}
}  // namespace

// ISS-552 acceptance: on the 9 corpus files of [adt_replay], with a store attached and cap 1, every output equals the run with no cap
// (writer: and its closed stays and groups; reader on the store the writer left: and its closed stays); with no store nothing is
// evicted. Then a larger synthetic merge-heavy stream. Slow: hidden, ctest core:adt_eviction_rows; no corpus: the corpus part skipped.
// frugal: verifies ISS-552
// frugal: verifies REQ-080
TEST_CASE("adt eviction: corpus rows are the same with cap 1 as with no cap", "[.][adt_eviction_rows][iss552]") {
  const auto site = emory();
  for (const unsigned seed : {21u, 22u}) CHECK(cap_diffs(site, merge_stream(seed, 6000, 10), {1, 4, 16}, true) == "");
  std::size_t n = 0;
  for (const char* set : {"synth", "synth_stays", "synth_visits"})
    for (const char* c : {"vitals", "adt", "mixed"}) {
      const std::vector<string> msgs = corpus_file(set, c);
      if (msgs.empty()) continue;
      INFO(set << "/" << c);
      CHECK(cap_diffs(site, msgs, {1}, false) == "");
      ++n;
    }
  if (n == 0) SKIP("no corpus present");
}

// ISS-552 acceptance (restart): a capped writer restored at sampled checkpoints (from the store as the checkpoint left it, and from the
// store as the uninterrupted run left it: the merges after k in it, rolled back by adt_load) and fed the rest stores the uninterrupted
// capped writer's rows, closed stays and groups: a synthetic merge-heavy stream at every 97th message plus a tail with a merge after k
// whose alias a message names before it (late_merge_stream), and the adt corpus files at a quarter, a half and three quarters. Slow:
// hidden, ctest core:adt_eviction_restore.
// frugal: verifies ISS-552
// frugal: verifies REQ-084
TEST_CASE("adt eviction: a capped writer restored at sampled messages stores the uninterrupted rows", "[.][adt_eviction_restore][iss552]") {
  const auto site = emory();
  std::vector<string> msgs = merge_stream(31, 1500);   // to 2024-01-03 01:00
  std::vector<std::size_t> ks;
  for (std::size_t k = 1; k < msgs.size(); k += 97) ks.push_back(k);
  {   // frugal: ISS-552  then a merge after k whose alias a re-fed message names first (from the store as the run left it)
    std::size_t kf = 0;
    const std::size_t at = msgs.size();
    for (string& m : late_merge_stream(kf, "05")) msgs.push_back(std::move(m));
    for (std::size_t j = 0; j < 3; ++j) ks.push_back(at + kf + j);
  }
  for (const std::int64_t cap : {1, 3}) {
    INFO("cap " << cap);
    CHECK(cap_restore_diffs(site, msgs, cap, ks) == "");
  }
  std::size_t n = 0;
  for (const char* set : {"synth", "synth_stays", "synth_visits"})
    for (const char* c : {"adt"}) {
      const std::vector<string> m = corpus_file(set, c);
      if (m.empty()) continue;
      INFO(set << "/" << c);
      CHECK(cap_restore_diffs(site, m, 1, {m.size() / 4, m.size() / 2, 3 * m.size() / 4}) == "");
      ++n;
    }
  if (n == 0) SKIP("no corpus present");
}

// ISS-564: the adt_event / visit_to_bed derived cells check UTF-8 with a word-wise ASCII test first (short_ascii, up to 32 bytes) and
// valid_utf8 after it. A PID-3 recipe that drops a 'Z' and the byte before it (a byte regex) cuts "\xC3\xA9Z" to a lone lead byte:
// invalid UTF-8 at each length and position the ASCII test splits on (1-3, 4-7, 8-32 bytes in words, past 32) is still null and
// counted; valid multi-byte text (no 'Z': untouched) at the same places is kept.
// frugal: verifies ISS-564
TEST_CASE("bed rows: invalid UTF-8 recipe text of every length is null on adt_event and visit_to_bed; valid text kept", "[bed_rows][iss564]") {
  string j = emory_json();
  patch_json(j, R"({"id":"plain","take":{"mrn":"$1"}})", R"j({"id":"plain","take":{"mrn":"$1 | regex_rewrite('.Z', '')"}})j");
  Session rb(load(j));
  struct Case {
    string mrn;   // PID-3.1 as sent
    bool valid;   // after the recipe
  };
  std::vector<Case> cases;
  for (const std::size_t len : std::initializer_list<std::size_t>{1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 24, 31, 32, 33, 40, 70}) {
    const string ascii(len, 'M');
    cases.push_back({ascii, true});
    for (const std::size_t at : {std::size_t{0}, len / 2, len - 1}) {   // the lone lead byte (0xC3) lands at `at` of a len-byte text
      cases.push_back({ascii.substr(0, at) + "\xC3\xA9Z" + ascii.substr(at + 1), false});
      if (len >= 3 && at + 3 <= len) cases.push_back({ascii.substr(0, at) + "\xE6\x97\xA5" + ascii.substr(at + 3), true});
    }
  }
  const RecordBatch& e = rb.outputs().adt_events;
  const RecordBatch& p = rb.outputs().visit_to_bed;
  for (std::size_t i = 0; i < cases.size(); ++i) {
    const Case& c = cases[i];
    INFO("case " << i << " mrn bytes " << c.mrn.size() << " valid " << c.valid);
    rb.reset_adt_state();   // one start row per message
    const std::uint64_t bad0 = rb.report().bad_utf8;
    const std::int64_t er = e.rows(), pr = p.rows();
    REQUIRE(rb.add(adt_msg("A01", c.mrn, kBedX)).err == SessionErr::ok);
    REQUIRE(e.rows() == er + 1);
    REQUIRE(p.rows() == pr + 1);
    const std::optional<string> cell = c.valid ? std::optional<string>(c.mrn) : std::nullopt;
    CHECK(str(e, "patient_id", static_cast<std::size_t>(er)) == cell);
    CHECK(str(p, "patient_id", static_cast<std::size_t>(pr)) == cell);
    CHECK(str(p, "patient_id_pid", static_cast<std::size_t>(pr)) == cell);
    CHECK(str(p, "patient_id_raw", static_cast<std::size_t>(pr)) == c.mrn + "^^^^MR");   // the slice: as sent
    if (c.valid) CHECK(rb.report().bad_utf8 == bad0);
    else CHECK(rb.report().bad_utf8 == bad0 + 3);   // adt_event patient_id, visit_to_bed patient_id and patient_id_pid
  }
}
