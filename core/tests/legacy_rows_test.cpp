// Legacy row layout builder (ISS-107, REQ-068): layout, dispatch, the legacy error cases, and the rows of the synthetic
// fixtures. Expected values are the legacy Python's to_row_dicts() output for tests/fixtures/{adt,vitals,waveform}.hl7;
// the full Python-oracle parity runs in tests/unit/test_core_rows.py.
#include <catch2/catch_test_macros.hpp>

#include <cstring>
#include <string>
#include <vector>

#include "golden_replay.hpp"
#include "hl7core/hl7core_c.h"
#include "hl7core/legacy_rows.hpp"
#include "hl7core/time.hpp"

using namespace hl7core;
namespace L = legacy_col;

namespace {

std::shared_ptr<const Profile> emory() {
  const LoadResult lr = load_profile(golden::slurp(std::string(HL7CORE_PROFILES_DIR) + "/site/emory.profile.json"));
  REQUIRE(lr.ok());
  return lr.profile;
}

LegacyOptions opts() {
  LegacyOptions o;
  o.signal_types = {"monitoring of patient", "MDC_EVT_ALARM", "MDC_OBS_WAVE_CTS"};
  o.channel_type = {{"MDC_ECG_HEART_RATE", "NUM"}};
  o.sample_period_marker = "TIME_PD_SAMP";
  return o;
}

std::string fixture(const char* name) {
  std::string t = golden::slurp(std::string(HL7CORE_FIXTURES_DIR) + "/" + name);
  for (auto& c : t)
    if (c == '\n') c = '\r';
  return t;
}

std::string str(const RecordBatch& b, std::size_t col, std::size_t row) {
  const Column& c = b.column(col);
  const auto* d = reinterpret_cast<const char*>(c.data.data());
  return std::string(d + c.offsets[row], d + c.offsets[row + 1]);
}
bool valid(const RecordBatch& b, std::size_t col, std::size_t row) {
  const Column& c = b.column(col);
  return !c.desc.nullable || ((c.validity[row >> 3] >> (row & 7)) & 1);
}
std::int64_t i64(const RecordBatch& b, std::size_t col, std::size_t row) {
  std::int64_t v;
  std::memcpy(&v, b.column(col).data.data() + 8 * row, 8);
  return v;
}
std::vector<std::string> list(const RecordBatch& b, std::size_t col, std::size_t row) {
  const Column& c = b.column(col);
  std::vector<std::string> out;
  for (auto k = c.offsets[row]; k < c.offsets[row + 1]; ++k) {
    const Column& it = c.children[0];
    const auto* d = reinterpret_cast<const char*>(it.data.data());
    out.emplace_back(d + it.offsets[static_cast<std::size_t>(k)], d + it.offsets[static_cast<std::size_t>(k) + 1]);
  }
  return out;
}

struct Batches {
  std::vector<RecordBatch> b;
  std::vector<RecordBatch*> p;
  Batches() {
    for (int k = 0; k < kLegacyKinds; ++k) b.emplace_back(legacy_columns(k));
    for (auto& x : b) p.push_back(&x);
  }
};

constexpr std::int64_t k2000 = 946746000LL * 1000000000LL;  // 2000-01-01T12:00:00-0500

}  // namespace

// frugal: verifies REQ-068
TEST_CASE("legacy rows: layout names and sizes", "[legacy_rows]") {
  CHECK(legacy_columns(0).size() == L::kHeader);
  for (int k = 1; k < kLegacyKinds; ++k) CHECK(legacy_columns(k).size() == L::kOru);
  CHECK(std::string(legacy_columns(3)[L::uom].name) == "UoM");
  CHECK(legacy_kind_name(4) == nullptr);
  CHECK(std::string(legacy_kind_name(2)) == "alarm");
}

// frugal: verifies REQ-068
TEST_CASE("legacy rows: fixtures give the legacy Python rows", "[legacy_rows]") {
  LegacyRowBuilder rb(emory(), opts());
  Batches bs;
  auto o = rb.add(fixture("adt.hl7"), bs.p);
  REQUIRE(o.err == LegacyErr::ok);
  CHECK(o.kind == 0);
  const RecordBatch& a = bs.b[0];
  REQUIRE(a.rows() == 1);
  CHECK(i64(a, L::msh_time, 0) == k2000);
  CHECK(str(a, L::hl7_type, 0) == "ADT^A01");
  CHECK(str(a, L::control_id, 0) == "SYNADT1");
  CHECK(str(a, L::hospital, 0) == "EUH");
  CHECK(str(a, L::bed_unit, 0) == "EUH 4T NORTH ICU");
  CHECK(str(a, L::bed_id, 0) == "T434-01");
  CHECK(str(a, L::pid, 0) == "MRN0000001");
  CHECK(str(a, L::first_name, 0) == "SYNTHETIC");
  CHECK(str(a, L::last_name, 0) == "TESTPATIENT");
  CHECK(str(a, L::profile, 0).empty());

  o = rb.add(fixture("vitals.hl7"), bs.p);
  REQUIRE(o.err == LegacyErr::ok);
  const RecordBatch& v = bs.b[1];
  REQUIRE(v.rows() == 2);
  CHECK(str(v, L::channel, 0) == "MDC_ECG_HEART_RATE");
  CHECK(str(v, L::channel_type, 0) == "NUM");
  CHECK(str(v, L::channel_type, 1) == "other");
  CHECK(str(v, L::channel_id, 1) == ":");
  CHECK(list(v, L::values, 1) == std::vector<std::string>{"120"});
  CHECK(str(v, L::uom, 0) == "bpm");
  CHECK(str(v, L::msg_type, 0) == "monitoring of patient");
  CHECK(i64(v, L::end_t, 0) == k2000 + 1000000000LL);
  CHECK(!valid(v, L::pd_samp_ms, 0));

  o = rb.add(fixture("waveform.hl7"), bs.p);
  REQUIRE(o.err == LegacyErr::ok);
  const RecordBatch& w = bs.b[3];
  REQUIRE(w.rows() == 1);
  CHECK(list(w, L::values, 0) == std::vector<std::string>{"1", "2", "3", "-4", "5", "6", "7", "8"});
  CHECK(str(w, L::channel_type, 0) == "other_waveform");
  CHECK(str(w, L::ref_range, 0) == "mV");
  CHECK(!valid(w, L::obx_start_t, 0));
}

// frugal: verifies REQ-068
TEST_CASE("legacy rows: legacy exceptions are errors and store nothing", "[legacy_rows]") {
  LegacyRowBuilder rb(emory(), opts());
  Batches bs;
  const std::string head = "MSH|^~\\&|A|B|C|D|20240102030405-0500||ORU^R01|1|P|2.6\rPID|1||M1||L^F\rPV1|1|I|EUH-4TN-T434\r";
  const std::string obr = "OBR|1||x|182777000^monitoring of patient^SCT|||20240102030405-0500\r";
  auto err = [&](const std::string& m) { return rb.add(m, bs.p).err; };
  CHECK(err(head + obr + "OBX|1|NM|1^HR^MDC||72|bpm\r") == LegacyErr::ok);
  CHECK(err(head + "OBX|1|NM|1^HR^MDC||72\r" + obr) == LegacyErr::obx_before_obr);
  CHECK(err(head + obr + "OBX|1|NM|HR||72|bpm\r") == LegacyErr::recipe);      // plain OBX-3
  CHECK(err(head + obr + "OBX|1|NM|1^HR^MDC||\r") == LegacyErr::empty_obx5);  // R-04
  CHECK(err(head + obr + "OBX|1|NM|1^HR^MDC|\r") == LegacyErr::obx_short);
  CHECK(err(head + "OBR|1||x|1^other^X\r") == LegacyErr::unknown_kind);
  CHECK(err("MSH|^~\\&|A|B|C|D|202401020304||ADT^A01|1|P|2.6\rPID|1\rPV1|1|I|EUH-4TN-T434\r") == LegacyErr::time);
  CHECK(err("MSH|^~\\&|A|B|C|D|20240102030405||ADT|1|P|2.6\rPID|1\rPV1|1|I|EUH-4TN-T434\r") == LegacyErr::unknown_kind);
  CHECK(err("MSH|^~\\&|A|B|C|D|20240102030405||ADT^A01|1|P|2.6\rPID|1\rPV1|1|I|\r") == LegacyErr::recipe);
  CHECK(err("MSH|^~\\&|A|B|C|D|20240102030405||ADT^A01|1|P|2.6\rPV1|1|I|X\r") == LegacyErr::missing_segment);
  // frugal: verifies ISS-152  valid UTF-8 with a non-ASCII separator (MSH-2 = U+00E9 ~ \ &): a parse reject, not a throw
  CHECK(err("MSH|\xC3\xA9~\\&|A|B|C|D|20240102030405-0500||ORU^R01|1|P|2.6\rPID|1||M1||L^F\rPV1|1|I|EUH-4TN-T434\r" + obr +
            "OBX|1|NM|1\xC3\xA9HR\xC3\xA9MDC||72|bpm\r") == LegacyErr::parse);
  CHECK(bs.b[1].rows() == 1);
  CHECK(bs.b[0].rows() == 0);

  // repeated OBX-3 name: first position, last value (R-22); a name '' is skipped
  CHECK(err(head + obr + "OBX|1|NM|1^HR^MDC||72|bpm\rOBX|2|NM|2^SP^MDC||9|\rOBX|3|NM|1^HR^MDC||80|bpm\rOBX|4|NM|5^||1|\r") ==
        LegacyErr::ok);
  REQUIRE(bs.b[1].rows() == 3);
  CHECK(str(bs.b[1], L::channel, 1) == "HR");
  CHECK(list(bs.b[1], L::values, 1) == std::vector<std::string>{"80"});
  CHECK(str(bs.b[1], L::channel, 2) == "SP");
  // local time without an offset is read in the profile zone (EST in January)
  CHECK(err("MSH|^~\\&|A|B|C|D|20000101120000||ADT^A01|1|P|2.6\rPID|1\rPV1|1|I|EUH-4TN-T434\r") == LegacyErr::ok);
  CHECK(i64(bs.b[0], L::msh_time, 0) == k2000);
}

// ISS-119: the builder is one fold-resolution stream; ordered ADT messages across the November and March changes.
// frugal: verifies REQ-020
TEST_CASE("legacy rows: ordered local times across DST changes", "[legacy_rows][fold]") {
  LegacyRowBuilder rb(emory(), opts());
  Batches bs;
  const TimeParser tp(*emory());
  std::size_t row = 0;
  auto msh_at = [&](const std::string& ts) {
    const auto o = rb.add("MSH|^~\\&|A|B|C|D|" + ts + "||ADT^A01|1|P|2.6\rPID|1\rPV1|1|I|EUH-4TN-T434\r", bs.p);
    REQUIRE(o.err == LegacyErr::ok);
    return i64(bs.b[0], L::msh_time, row++);
  };
  auto at = [&](const char* s) { return tp.parse(s).utc_ns; };
  CHECK(msh_at("20241103011000") == at("20241103011000-0400"));
  CHECK(msh_at("20241103015000") == at("20241103015000-0400"));
  // a rejected message (bad PV1) with a walked-back time does not advance the stream
  CHECK(rb.add("MSH|^~\\&|A|B|C|D|20241103010000||ADT^A01|1|P|2.6\rPID|1\rPV1|1|I|\r", bs.p).err == LegacyErr::recipe);
  CHECK(msh_at("20241103015500") == at("20241103015500-0400"));
  CHECK(msh_at("20241103010500.5") == at("20241103010500.5-0500"));  // walked back: standard
  CHECK(msh_at("20241103013000") == at("20241103013000-0500"));      // stays standard
  CHECK(msh_at("20241103013000-0400") == at("20241103013000-0400"));  // an explicit offset is kept
  CHECK(msh_at("20241103021000") == at("20241103021000-0500"));
  CHECK(msh_at("20240310023000") == at("20240310033000-0400"));  // gap: shifted forward (was LegacyErr::time)
  rb.reset_stream();
  CHECK(msh_at("20241103010000") == at("20241103010000-0400"));
}

// frugal: verifies REQ-068
TEST_CASE("legacy rows: C ABI 4 extracts into per-kind batches and checks their layout", "[legacy_rows][capi]") {
  const std::string js = golden::slurp(std::string(HL7CORE_PROFILES_DIR) + "/site/emory.profile.json");
  hl7c_rows* r = nullptr;
  hl7c_rows* none = nullptr;
  CHECK(hl7c_rows_create("{}", 2, &none).code == HL7C_E_PROFILE);
  CHECK(none == nullptr);
  REQUIRE(hl7c_rows_create(js.data(), static_cast<int64_t>(js.size()), &r).code == HL7C_OK);
  CHECK(hl7c_rows_option(r, 99, "x", "").code == HL7C_E_RANGE);
  CHECK(hl7c_rows_option(r, HL7C_ROWS_OPT_SIGNAL_TYPE, "monitoring of patient", nullptr).code == HL7C_OK);
  hl7c_batch* bs[HL7C_ROWS_BATCH_COUNT];
  for (int32_t k = 0; k < HL7C_ROWS_BATCH_COUNT; ++k) REQUIRE(hl7c_rows_batch_create(k, &bs[k]).code == HL7C_OK);
  int32_t kind = 0, error = 0;
  int64_t rows = 0;
  const std::string v = fixture("vitals.hl7");
  REQUIRE(hl7c_extract_message(r, bs, v.data(), static_cast<int64_t>(v.size()), &kind, &error, &rows).code == HL7C_OK);
  CHECK((kind == 1 && error == 0 && rows == 2));
  CHECK(hl7c_batch_rows(bs[1]) == 2);
  CHECK(hl7c_batch_rows(bs[HL7C_ROWS_PAT]) == 2);  // vitals: PID entry and OBX entry
  const std::string bad = "MSH|^~\\&|A|B|C|D|2024||ADT^A01|1|P\rPID|1\rPV1|1|I|X\r";
  REQUIRE(hl7c_extract_message(r, bs, bad.data(), static_cast<int64_t>(bad.size()), &kind, &error, &rows).code == HL7C_OK);
  CHECK(std::string(hl7c_rows_error_name(error)) == "time");
  CHECK(rows == 0);
  std::swap(bs[0], bs[1]);
  CHECK(hl7c_extract_message(r, bs, v.data(), static_cast<int64_t>(v.size()), &kind, &error, &rows).code == HL7C_E_BINDING);
  CHECK(std::string(hl7c_rows_kind_name(3)) == "waveform");
  CHECK(hl7c_rows_kind_name(4) == nullptr);
  for (auto* b : bs) hl7c_batch_free(b);
  hl7c_rows_free(r);
}
