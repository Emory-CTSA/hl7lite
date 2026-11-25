#include <catch2/catch_test_macros.hpp>
#include "hl7core/testing/source_root.hpp"
#include <algorithm>
#include <atomic>
#include <cstring>
#include <fstream>
#include <map>
#include <span>
#include <stdexcept>
#include <string>
#include <thread>

#include <vector>

#include "hl7core/parse/records/batch.hpp"
#include "hl7core/testing/fixtures_c.h"
#include "golden_replay.hpp"
#include "hl7core/canonical.hpp"
#include "hl7core/parse/extract.hpp"
#include "hl7core/parse/parsers/kernels/isa_check.hpp"
#include "hl7core/cabi/hl7core_c.h"
#include "hl7core/parse/sites/site.hpp"
#include "hl7core/generated/records/records.hpp"
#include "hl7core/io/split.hpp"
#include "hl7core/parse/parsers/text.hpp"
#include "hl7core/parse/validate.hpp"
#include "test_util.hpp"
#include <array>

namespace {
// Auto-mode message spans of a buffer through hl7core::split_buffer (tools/io); returns their count. frugal: ISS-409
int64_t core_split(const std::string& buf, std::vector<int64_t>& off, std::vector<int64_t>& len) {
  std::vector<std::pair<int64_t, int64_t>> sp;
  REQUIRE(hl7core::split_buffer(buf, hl7core::SplitMode::automatic, sp));
  off.clear();
  len.clear();
  for (const auto& s : sp) {
    off.push_back(s.first);
    len.push_back(s.second);
  }
  return static_cast<int64_t>(sp.size());
}
}  // namespace

// frugal: verifies REQ-027
// frugal: verifies DES-013
TEST_CASE("c abi: identity, schema and kinds", "[capi]") {
  CHECK(hl7c_abi_version() == HL7C_ABI_VERSION);
  int64_t n = 0;
  const char* js = hl7c_schema_json(&n);
  REQUIRE(js != nullptr);
  CHECK(n == static_cast<int64_t>(std::strlen(js)));
  CHECK(std::string(js, static_cast<size_t>(n)) == hl7core::schema::schema_json);
  CHECK(js[0] == '{');
  const char* name = hl7c_enum_name(HL7C_ENUM_RECORD, 0);
  REQUIRE(name != nullptr);
  CHECK(std::string(name) == "adt_event");
  for (uint32_t r = 0; r < static_cast<uint32_t>(HL7C_RECORD_COUNT); ++r) {
    name = hl7c_enum_name(HL7C_ENUM_RECORD, r);
    REQUIRE(name != nullptr);
    CHECK(std::string(name) == hl7core::schema::kinds[r].name);
  }
  CHECK(hl7c_enum_name(HL7C_ENUM_RECORD, HL7C_RECORD_COUNT) == nullptr);
  CHECK(hl7c_enum_name(HL7C_ENUM_RECORD, UINT32_MAX) == nullptr);  // (uint32_t)-1
}

// frugal: verifies ISS-182
TEST_CASE("c abi: status codes carry positions, not text", "[capi]") {
  hl7c_batch* b = reinterpret_cast<hl7c_batch*>(0x1);  // must be reset on failure
  auto s = hl7c_fixture_batch(99, 1, &b);
  CHECK(s.code == HL7C_E_RANGE);
  CHECK(s.position == 99);
  CHECK(b == nullptr);
  CHECK(hl7c_batch_create(0, nullptr).code == HL7C_E_ARG);
  hl7c_batch_free(nullptr);  // no-op

  REQUIRE(hl7c_fixture_batch(0, 1, &b).code == HL7C_OK);
  CHECK(hl7c_batch_row_count(b) > 0);
  hl7c_column_desc d;
  CHECK(hl7c_column_info(b, hl7c_batch_column_count(b), -1, &d).code == HL7C_E_RANGE);
  CHECK(hl7c_column_info(b, 0, 5, &d).code == HL7C_E_RANGE);
  CHECK(hl7c_column_info(b, 0, -1, nullptr).code == HL7C_E_ARG);
  CHECK(hl7c_column_info(nullptr, 0, -1, &d).code == HL7C_E_ARG);
  hl7c_span sp;
  CHECK(hl7c_column_data(b, -1, -1, &sp).position == -1);

  hl7c_batch_free(b);
  // an extras column (no generated record has one since ABI 6): a list with 7 children
  const hl7c_column_spec xs[] = {{"id", HL7C_T_STRING, HL7C_T_STRING, 0}, {"extras", HL7C_T_EXTRAS, HL7C_T_EXTRAS, 0}};
  REQUIRE(hl7c_batch_create_columns(xs, 2, &b).code == HL7C_OK);
  REQUIRE(hl7c_column_info(b, hl7c_batch_column_count(b) - 1, -1, &d).code == HL7C_OK);
  CHECK(std::string(d.name) == "extras");
  CHECK(d.is_list == 1);
  CHECK(d.child_count == 7);
  hl7c_batch_free(b);
}

TEST_CASE("c abi: empty batch has valid offsets", "[capi]") {
  hl7c_batch* b = nullptr;
  REQUIRE(hl7c_batch_create(HL7C_RECORD_ALARM, &b).code == HL7C_OK);
  CHECK(hl7c_batch_row_count(b) == 0);
  hl7c_span sp;
  REQUIRE(hl7c_column_offsets(b, 2, -1, &sp).code == HL7C_OK);  // control_id: string, rows+1 == 1
  CHECK(sp.len == 1);
  hl7c_batch_free(b);
}

// frugal: verifies ISS-214
// hl7c_rows_error_name no longer exists (removed with the legacy rows in ABI 6, ISS-208): only the abi5 compat header declares it, so there
// is nothing to call; the error-name lookup is hl7c_enum_name (tested above).
TEST_CASE("c abi: hl7c_batch_create creates every record's empty batch and rejects bad arguments", "[capi]") {
  for (int32_t r = 0; r < HL7C_RECORD_COUNT; ++r) {
    CAPTURE(r);
    hl7c_batch* b = reinterpret_cast<hl7c_batch*>(0x1);
    REQUIRE(hl7c_batch_create(r, &b).code == HL7C_OK);
    REQUIRE(b != nullptr);
    CHECK(hl7c_batch_row_count(b) == 0);
    const auto& k = hl7core::schema::kinds[r];
    REQUIRE(hl7c_batch_column_count(b) == static_cast<int32_t>(k.column_count));
    for (int32_t c = 0; c < hl7c_batch_column_count(b); ++c) {
      hl7c_column_desc d;
      REQUIRE(hl7c_column_info(b, c, -1, &d).code == HL7C_OK);
      CHECK(std::string(d.name) == k.columns[c].name);
      CHECK(d.type == k.columns[c].type);
      CHECK(d.nullable == (k.columns[c].nullable ? 1 : 0));
    }
    hl7c_batch_free(b);
  }
  // invalid arguments: out is reset to NULL on failure, position says which argument or index
  hl7c_batch* b = reinterpret_cast<hl7c_batch*>(0x1);
  auto s = hl7c_batch_create(HL7C_RECORD_COUNT, &b);
  CHECK(s.code == HL7C_E_RANGE);
  CHECK(s.position == HL7C_RECORD_COUNT);
  CHECK(b == nullptr);
  b = reinterpret_cast<hl7c_batch*>(0x1);
  s = hl7c_batch_create(-1, &b);
  CHECK(s.code == HL7C_E_RANGE);
  CHECK(s.position == -1);
  CHECK(b == nullptr);
  s = hl7c_batch_create(0, nullptr);
  CHECK(s.code == HL7C_E_ARG);
  CHECK(s.position == 1);
}

namespace {

using hl7core::Column;

bool same_bytes(const void* p, std::size_t n, std::span<const std::uint8_t> v) {   // frugal: ISS-236  any byte buffer
  return v.size() == n && (n == 0 || std::memcmp(p, v.data(), n) == 0);
}

// One column (or child) of the C ABI batch against the C++ column: validity, data, offsets byte for byte.
void compare_col(const hl7c_batch* cb, int32_t col, int32_t child, const Column& c) {
  hl7c_span d, o;
  REQUIRE(hl7c_column_data(cb, col, child, &d).code == HL7C_OK);
  REQUIRE(hl7c_column_offsets(cb, col, child, &o).code == HL7C_OK);
  const bool lst = c.desc.type == HL7C_T_LIST || c.desc.type == HL7C_T_EXTRAS;
  if (!lst) CHECK(same_bytes(d.ptr, static_cast<std::size_t>(d.len) * static_cast<std::size_t>(d.elem_size), c.data));
  CHECK(o.len == static_cast<int64_t>(c.offsets.size()));
  if (!c.offsets.empty()) CHECK(std::memcmp(o.ptr, c.offsets.data(), c.offsets.size() * 8) == 0);
  if (child == -1) {
    hl7c_span v;
    REQUIRE(hl7c_column_validity(cb, col, &v).code == HL7C_OK);
    CHECK(same_bytes(v.ptr, static_cast<std::size_t>(v.len), c.desc.nullable ? std::span<const std::uint8_t>(c.validity) : std::span<const std::uint8_t>{}));
    for (std::size_t k = 0; k < c.children.size(); ++k) compare_col(cb, col, static_cast<int32_t>(k), c.children[k]);
  }
}

std::uint64_t fnv1a64(const std::string& t) {
  std::uint64_t h = 0xcbf29ce484222325ULL;
  for (const unsigned char c : t) { h ^= c; h *= 0x100000001b3ULL; }
  return h;
}

// Canonical digests of the extract output for kMsg; eval/tests/bindings/python/test_extract.py holds the same values.
constexpr std::uint64_t kDigestMessage = 0xab3bfaf82ff44dd1ULL, kDigestRows = 0xb8f97c7059887f30ULL;

const char kMsg[] =
    "MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\rPID|1||123||N^M||19800203|F\r"
    "OBX|1|NM|X||72.5|bpm\rOBX|2|ST|X||hello\\F\\world||\rOBX|3|NM|Y||80|mg~x\rZXY|1|a^b|c~d\r";

// The extractor's named counters as a map (hl7c_parse_plan_extractor_counter until HL7C_E_RANGE).
std::map<std::string, int64_t> extractor_counters(const hl7c_parse_plan_extractor* e) {
  std::map<std::string, int64_t> c;
  for (int32_t i = 0;; ++i) {
    const char* nm = nullptr;
    int64_t v = 0;
    const hl7c_status st = hl7c_parse_plan_extractor_counter(e, i, &nm, &v);
    if (st.code == HL7C_E_RANGE) break;
    REQUIRE(st.code == HL7C_OK);
    c[nm] = v;
  }
  return c;
}

}  // namespace

// frugal: verifies REQ-067
// frugal: verifies REQ-055
// frugal: verifies ISS-287
TEST_CASE("c abi extractor: store (per message, per row segment) equals the C++ ParsePlanExtractor output", "[capi]") {
  using namespace hl7core;
  const hl7c_column_spec cols[] = {{"value", HL7C_T_FLOAT32, HL7C_T_FLOAT32, 1}, {"t", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, 1},
                                   {"p", HL7C_T_UINT8, HL7C_T_UINT8, 1}, {"z", HL7C_T_INT16, HL7C_T_INT16, 1},
                                   {"ex", HL7C_T_EXTRAS, HL7C_T_EXTRAS, 0}};
  hl7c_parse_plan_extractor* e = nullptr;
  REQUIRE(hl7c_parse_plan_extractor_create(nullptr, -1, &e).code == HL7C_OK);
  CHECK(hl7c_parse_plan_extractor_bind(e, "OBX", 5, 0, 1).code == HL7C_OK);
  CHECK(hl7c_parse_plan_extractor_bind(e, "MSH", 7, 1, 3).code == HL7C_OK);
  CHECK(hl7c_parse_plan_extractor_bind(e, "TOOLONG", 7, 1, 3).code == HL7C_E_ARG);
  CHECK(hl7c_parse_plan_extractor_set_extras(e, 4).code == HL7C_OK);

  // the C++ reference
  const LoadResult lr = load_site(R"({"profile_format":1,"name":"c","tz":{"zone":"UTC"}})");
  REQUIRE(lr.ok());
  TimeParser tp(lr.site->tz);
  EngineContext ctx(tp);
  ParsePlanExtractor ex(ctx);
  ParsePlanExtractor::StoreBinding sb;
  sb.items = {{segment_tag("OBX"), 5, 0, 1}, {segment_tag("MSH"), 7, 1, 3}};
  sb.extras_col = 4;
  std::vector<ColumnDesc> descs = {{"value", HL7C_T_FLOAT32, HL7C_T_FLOAT32, true}, {"t", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true},
                                   {"p", HL7C_T_UINT8, HL7C_T_UINT8, true}, {"z", HL7C_T_INT16, HL7C_T_INT16, true},
                                   {"ex", HL7C_T_EXTRAS, HL7C_T_EXTRAS, false}};
  Message m;
  const std::string text = kMsg;
  REQUIRE(parse(text, m).ok());
  ex.begin(m);

  for (const bool rows : {false, true}) {
    INFO((rows ? "store_rows" : "store_message"));
    hl7c_batch* cb = nullptr;
    REQUIRE(hl7c_batch_create_columns(cols, 5, &cb).code == HL7C_OK);
    RecordBatch rb{std::span<const ColumnDesc>(descs)};
    BatchReport rep;
    if (rows) {
      REQUIRE(hl7c_parse_plan_extractor_store(e, cb, text.data(), static_cast<int64_t>(text.size()), "OBX", 0).code == HL7C_OK);
      ex.store_rows(m, rb, sb, segment_tag("OBX"), rep);
    } else {
      REQUIRE(hl7c_parse_plan_extractor_store(e, cb, text.data(), static_cast<int64_t>(text.size()), nullptr, 0).code == HL7C_OK);
      ex.store_message(m, rb, sb, rep);
      rb.end_row();
    }
    REQUIRE(hl7c_batch_row_count(cb) == rb.rows());
    CHECK(rb.rows() == (rows ? 3 : 1));
    std::string canon;
    write_canonical(rb, canon);
    CHECK(fnv1a64(canon) == (rows ? kDigestRows : kDigestMessage));
    for (int32_t c = 0; c < 5; ++c) compare_col(cb, c, -1, rb.column(static_cast<std::size_t>(c)));
    {  // frugal: ISS-224  the named counters equal the C++ report
      std::map<std::string, int64_t> c = extractor_counters(e);
      CHECK(c.at("undecoded") == static_cast<int64_t>(rep.undecoded));
      CHECK(c.at("numbers.bad") == static_cast<int64_t>(rep.values.bad));
      CHECK(c.at("numbers.rounded") == static_cast<int64_t>(rep.values.rounded));
      CHECK(c.at("numbers.too_wide") == static_cast<int64_t>(rep.values.too_wide));
      CHECK(c.at("escaped_names") == static_cast<int64_t>(rep.escaped_names));
      CHECK(c.at("undecoded") > 0);
      CHECK(c.at("rows") == rb.rows());
      CHECK(c.at("records") == 1);
      CHECK(c.at("numbers.first_too_wide_index") == rep.first_too_wide.index_or_none());
      CHECK(c.at("numbers.first_too_wide_pos") == rep.first_too_wide.pos_or_none());
      CHECK(c["numbers.empty"] == 0);   // ISS-211 (5d): `""` -> null is counted here
      CHECK(c["dict_full"] == 0);
      CHECK(c["bad_utf8"] == 0);   // frugal: ISS-271
      CHECK(c["first_bad_utf8_index"] == -1);
      CHECK(c["first_bad_utf8_pos"] == -1);
      CHECK(c.size() == 16);
      const char* nm = nullptr;
      int64_t v = 0;
      CHECK(hl7c_parse_plan_extractor_counter(nullptr, 0, &nm, &v).code == HL7C_E_ARG);
      CHECK(hl7c_parse_plan_extractor_counter(e, 0, nullptr, &v).code == HL7C_E_ARG);
      CHECK(hl7c_parse_plan_extractor_counter(e, -1, &nm, &v).code == HL7C_E_RANGE);
    }
    hl7c_parse_plan_extractor_reset_report(e);
    hl7c_batch_free(cb);
  }

  // errors: uncovered column, bad message
  hl7c_batch* cb = nullptr;
  const hl7c_column_spec wide[] = {cols[0], cols[1], cols[2], cols[3], cols[4], {"extra_col", HL7C_T_FLOAT32, HL7C_T_FLOAT32, 1}};
  REQUIRE(hl7c_batch_create_columns(wide, 6, &cb).code == HL7C_OK);
  auto st = hl7c_parse_plan_extractor_store(e, cb, kMsg, static_cast<int64_t>(sizeof kMsg - 1), nullptr, 0);
  CHECK(st.code == HL7C_E_BINDING);
  CHECK(st.position == 5);
  hl7c_batch_free(cb);
  REQUIRE(hl7c_batch_create_columns(cols, 5, &cb).code == HL7C_OK);
  CHECK(hl7c_parse_plan_extractor_store(e, cb, "not hl7", 7, nullptr, 0).code == HL7C_E_PARSE);
  CHECK(hl7c_parse_plan_extractor_store(nullptr, cb, "x", 1, nullptr, 0).code == HL7C_E_ARG);
  CHECK(hl7c_batch_row_count(cb) == 0);
  hl7c_batch_free(cb);
  hl7c_parse_plan_extractor_free(e);
  hl7c_parse_plan_extractor_free(nullptr);
  hl7c_parse_plan_extractor* bad = nullptr;
  CHECK(hl7c_parse_plan_extractor_create("{", -1, &bad).code == HL7C_E_SITE);
}

// frugal: verifies ISS-416
TEST_CASE("c abi extractor: the versioned binding is re-checked per batch and after every bind change", "[capi]") {
  const hl7c_column_spec three[] = {{"a", HL7C_T_UINT16, HL7C_T_UINT16, 1}, {"b", HL7C_T_UINT32, HL7C_T_UINT32, 1}, {"ex", HL7C_T_EXTRAS, HL7C_T_EXTRAS, 0}};
  hl7c_parse_plan_extractor* e = nullptr;
  REQUIRE(hl7c_parse_plan_extractor_create(nullptr, -1, &e).code == HL7C_OK);
  REQUIRE(hl7c_parse_plan_extractor_bind(e, "PID", 25, 0, 1).code == HL7C_OK);
  REQUIRE(hl7c_parse_plan_extractor_bind(e, "SPM", 13, 1, 1).code == HL7C_OK);
  REQUIRE(hl7c_parse_plan_extractor_set_extras(e, 2).code == HL7C_OK);
  const std::string t = "MSH|^~\\&|A|B|C|D|20240102030405||OUL^R22|1|P|2.6\rPID" + std::string(25, '|') + "7\rSPM" + std::string(13, '|') + "9\r";
  const auto put = [&](hl7c_batch* b) { return hl7c_parse_plan_extractor_store(e, b, t.data(), static_cast<int64_t>(t.size()), nullptr, 0).code; };
  hl7c_batch *b3 = nullptr, *b2 = nullptr;
  REQUIRE(hl7c_batch_create_columns(three, 3, &b3).code == HL7C_OK);
  REQUIRE(hl7c_batch_create_columns(three, 2, &b2).code == HL7C_OK);
  CHECK(put(b3) == HL7C_OK);
  CHECK(put(b3) == HL7C_OK);   // same (version, batch): cached
  CHECK(put(b2) == HL7C_E_BINDING);   // another batch: re-checked (extras column 2 out of range)
  CHECK(put(b3) == HL7C_OK);   // back to the first batch
  // set_extras changes the binding between messages
  REQUIRE(hl7c_parse_plan_extractor_set_extras(e, HL7C_NO_EXTRAS).code == HL7C_OK);
  CHECK(put(b3) == HL7C_E_BINDING);   // column 2 now uncovered
  CHECK(put(b2) == HL7C_OK);
  CHECK(put(b2) == HL7C_OK);
  REQUIRE(hl7c_parse_plan_extractor_set_extras(e, 2).code == HL7C_OK);
  CHECK(put(b2) == HL7C_E_BINDING);
  CHECK(put(b3) == HL7C_OK);
  // a freed batch's replacement (maybe at the same address) with another shape is re-checked
  hl7c_batch_free(b3);
  REQUIRE(hl7c_batch_create_columns(three, 2, &b3).code == HL7C_OK);
  CHECK(put(b3) == HL7C_E_BINDING);
  // bind adds an item: the same batch no longer fits (column 2 is covered twice)
  hl7c_batch_free(b3);
  REQUIRE(hl7c_batch_create_columns(three, 3, &b3).code == HL7C_OK);
  CHECK(put(b3) == HL7C_OK);
  REQUIRE(hl7c_parse_plan_extractor_bind(e, "PID", 3, 2, 1).code == HL7C_OK);   // col 2 is also the extras column
  CHECK(put(b3) == HL7C_E_BINDING);
  hl7c_batch_free(b3);
  hl7c_batch_free(b2);
  hl7c_parse_plan_extractor_free(e);
}

// frugal: verifies ISS-394
TEST_CASE("c abi: a LIST column's element must be fixed-width, string or bytes (RANGE at the column index)", "[capi]") {
  hl7c_batch* b = nullptr;
  const hl7c_column_spec nested[] = {{"a", HL7C_T_INT32, HL7C_T_INT32, 0}, {"l", HL7C_T_LIST, HL7C_T_LIST, 0}};
  auto r = hl7c_batch_create_columns(nested, 2, &b);
  CHECK(r.code == HL7C_E_RANGE);
  CHECK(r.position == 1);
  CHECK(b == nullptr);
  const hl7c_column_spec ex[] = {{"l", HL7C_T_LIST, HL7C_T_EXTRAS, 0}};
  CHECK(hl7c_batch_create_columns(ex, 1, &b).code == HL7C_E_RANGE);
  const hl7c_column_spec big[] = {{"l", HL7C_T_LIST, 99, 0}};
  CHECK(hl7c_batch_create_columns(big, 1, &b).code == HL7C_E_RANGE);
  const hl7c_column_spec good[] = {{"l", HL7C_T_LIST, HL7C_T_STRING, 0}};
  REQUIRE(hl7c_batch_create_columns(good, 1, &b).code == HL7C_OK);
  hl7c_batch_free(b);
}

// frugal: verifies ISS-212
TEST_CASE("c abi: HL7C_T_UINT32 columns; integer NM overrides land in uint16 / uint32, negative or too large -> null + bad", "[capi]") {
  CHECK(std::string(hl7c_enum_name(HL7C_ENUM_TYPE, HL7C_T_UINT32)) == "uint32");
  CHECK(hl7c_enum_name(HL7C_ENUM_TYPE, HL7C_T_UINT32 + 1) == nullptr);
  const hl7c_column_spec cols[] = {{"pid25", HL7C_T_UINT16, HL7C_T_UINT16, 1}, {"spm13", HL7C_T_UINT32, HL7C_T_UINT32, 1},
                                   {"ex", HL7C_T_EXTRAS, HL7C_T_EXTRAS, 0}};
  hl7c_batch* bad = nullptr;
  const hl7c_column_spec past[] = {{"x", HL7C_T_UINT32 + 1, HL7C_T_UINT32 + 1, 1}};
  CHECK(hl7c_batch_create_columns(past, 1, &bad).code == HL7C_E_RANGE);
  hl7c_parse_plan_extractor* e = nullptr;
  REQUIRE(hl7c_parse_plan_extractor_create(nullptr, -1, &e).code == HL7C_OK);
  REQUIRE(hl7c_parse_plan_extractor_bind(e, "PID", 25, 0, 1).code == HL7C_OK);
  REQUIRE(hl7c_parse_plan_extractor_bind(e, "SPM", 13, 1, 1).code == HL7C_OK);
  REQUIRE(hl7c_parse_plan_extractor_set_extras(e, 2).code == HL7C_OK);
  hl7c_batch* cb = nullptr;
  REQUIRE(hl7c_batch_create_columns(cols, 3, &cb).code == HL7C_OK);
  const auto put = [&](const std::string& pid25, const std::string& spm13) {
    const std::string t = "MSH|^~\\&|A|B|C|D|20240102030405||OUL^R22|1|P|2.6\rPID" + std::string(25, '|') + pid25 + "\rSPM" +
                          std::string(13, '|') + spm13 + "\r";
    REQUIRE(hl7c_parse_plan_extractor_store(e, cb, t.data(), static_cast<int64_t>(t.size()), nullptr, 0).code == HL7C_OK);
  };
  put("12", "4294967295");
  put("-1", "4294967296");
  put("65535", "0");
  REQUIRE(hl7c_batch_row_count(cb) == 3);
  hl7c_column_desc d;
  REQUIRE(hl7c_column_info(cb, 1, -1, &d).code == HL7C_OK);
  CHECK((d.type == HL7C_T_UINT32 && d.elem_type == HL7C_T_UINT32 && d.elem_width == 4 && d.nullable == 1 && d.is_list == 0));
  hl7c_span s16, s32, v16, v32;
  REQUIRE(hl7c_column_data(cb, 0, -1, &s16).code == HL7C_OK);
  REQUIRE(hl7c_column_data(cb, 1, -1, &s32).code == HL7C_OK);
  REQUIRE(hl7c_column_validity(cb, 0, &v16).code == HL7C_OK);
  REQUIRE(hl7c_column_validity(cb, 1, &v32).code == HL7C_OK);
  CHECK((s16.len == 3 && s16.elem_size == 2 && s32.len == 3 && s32.elem_size == 4));
  std::uint16_t a[3];
  std::uint32_t b[3];
  std::memcpy(a, s16.ptr, sizeof a);
  std::memcpy(b, s32.ptr, sizeof b);
  const auto bits = [](const hl7c_span& v) { return static_cast<const std::uint8_t*>(v.ptr)[0] & 7u; };
  CHECK(bits(v16) == 0b101);   // row 1: -1 is bad
  CHECK(bits(v32) == 0b101);   // row 1: 2^32 is bad
  CHECK((a[0] == 12 && a[2] == 65535));
  CHECK((b[0] == 4294967295u && b[2] == 0));
  CHECK(extractor_counters(e).at("numbers.bad") == 2);
  hl7c_batch_free(cb);
  hl7c_parse_plan_extractor_free(e);
}

// frugal: verifies REQ-067
// frugal: verifies ISS-108
TEST_CASE("c abi extractor: partition key and dictionary kinds equal the C++ ParsePlanExtractor output (dictionaries default off)", "[capi]") {
  using namespace hl7core;
  using K = ParsePlanExtractor::StoreBinding;
  const hl7c_column_spec cols[] = {
      {"c76", HL7C_T_UINT8, HL7C_T_UINT8, 1}, {"r76", HL7C_T_STRING, HL7C_T_STRING, 1},
      {"c3", HL7C_T_UINT16, HL7C_T_UINT16, 1}, {"r3", HL7C_T_STRING, HL7C_T_STRING, 1},
      {"d_msh3", HL7C_T_UINT16, HL7C_T_UINT16, 1}, {"d_msh4", HL7C_T_UINT16, HL7C_T_UINT16, 1},
      {"d_obx3", HL7C_T_UINT16, HL7C_T_UINT16, 1}, {"d_obx6", HL7C_T_UINT16, HL7C_T_UINT16, 1},
      {"ex", HL7C_T_EXTRAS, HL7C_T_EXTRAS, 0}};
  std::vector<ColumnDesc> descs;
  for (const auto& c : cols) descs.push_back({c.name, static_cast<hl7c_type>(c.type), static_cast<hl7c_type>(c.elem_type), c.nullable != 0});

  hl7c_parse_plan_extractor* e = nullptr;
  REQUIRE(hl7c_parse_plan_extractor_create(nullptr, -1, &e).code == HL7C_OK);
  CHECK(hl7c_parse_plan_extractor_bind_kind(e, HL7C_ITEM_PARTITION_KEY, 0, 4).code == HL7C_OK);
  CHECK(hl7c_parse_plan_extractor_bind_kind(e, HL7C_ITEM_DICT_MSH3, 4, 1).code == HL7C_OK);
  CHECK(hl7c_parse_plan_extractor_bind_kind(e, HL7C_ITEM_DICT_MSH4, 5, 1).code == HL7C_OK);
  CHECK(hl7c_parse_plan_extractor_bind_kind(e, HL7C_ITEM_DICT_OBX3, 6, 1).code == HL7C_OK);
  CHECK(hl7c_parse_plan_extractor_bind_kind(e, HL7C_ITEM_DICT_OBX6, 7, 1).code == HL7C_OK);
  CHECK(hl7c_parse_plan_extractor_bind_kind(e, 0, 0, 1).code == HL7C_E_RANGE);
  CHECK(hl7c_parse_plan_extractor_bind_kind(e, HL7C_ITEM_PARTITION_KEY, 0, 3).code == HL7C_E_RANGE);
  CHECK(hl7c_parse_plan_extractor_bind_kind(e, HL7C_ITEM_DICT_OBX3, 0, 2).code == HL7C_E_RANGE);
  CHECK(hl7c_parse_plan_extractor_set_dictionaries(e, 16).code == HL7C_E_RANGE);
  CHECK(hl7c_parse_plan_extractor_set_extras(e, 8).code == HL7C_OK);

  const LoadResult lr = load_site(R"({"profile_format":1,"name":"c","tz":{"zone":"UTC"}})");
  REQUIRE(lr.ok());
  TimeParser tp(lr.site->tz);
  EngineContext ctx(tp);
  ParsePlanExtractor ex(ctx);
  K sb;
  sb.items = {{0, 0, 0, 4, K::partition_key}, {0, 0, 4, 1, K::dict_msh3}, {0, 0, 5, 1, K::dict_msh4},
              {0, 0, 6, 1, K::dict_obx3}, {0, 0, 7, 1, K::dict_obx6}};
  sb.extras_col = 8;
  Message m;
  const std::string text = kMsg;
  REQUIRE(parse(text, m).ok());

  const K::Kind dk[] = {K::dict_obx3, K::dict_obx6, K::dict_msh3, K::dict_msh4};
  for (const int flags : {0, 15}) {
    for (const bool rows : {false, true}) {
      INFO("flags " << flags << (rows ? " rows" : " message"));
      hl7c_parse_plan_extractor_clear_dictionaries(e);
      ex.clear_dictionaries();
      REQUIRE(hl7c_parse_plan_extractor_set_dictionaries(e, flags).code == HL7C_OK);
      ex.set_dictionaries({(flags & 1) != 0, (flags & 2) != 0, (flags & 4) != 0, (flags & 8) != 0});
      ex.begin(m);
      hl7c_batch* cb = nullptr;
      REQUIRE(hl7c_batch_create_columns(cols, 9, &cb).code == HL7C_OK);
      RecordBatch rb{std::span<const ColumnDesc>(descs)};
      BatchReport rep;
      if (rows) {
        REQUIRE(hl7c_parse_plan_extractor_store(e, cb, text.data(), static_cast<int64_t>(text.size()), "OBX", 0).code == HL7C_OK);
        ex.store_rows(m, rb, sb, segment_tag("OBX"), rep);
      } else {
        REQUIRE(hl7c_parse_plan_extractor_store(e, cb, text.data(), static_cast<int64_t>(text.size()), nullptr, 0).code == HL7C_OK);
        ex.store_message(m, rb, sb, rep);
        rb.end_row();
      }
      REQUIRE(hl7c_batch_row_count(cb) == rb.rows());
      std::string canon;
      write_canonical(rb, canon);
      for (int32_t c = 0; c < 9; ++c) compare_col(cb, c, -1, rb.column(static_cast<std::size_t>(c)));
      // dictionary text through the ABI equals the C++ dictionaries (all indices seen so far, plus one out of range)
      for (int k = 0; k < 4; ++k) {
        for (std::uint32_t i = 0; i < 6; ++i) {
          const char* t = nullptr;
          int64_t n = -1;
          REQUIRE(hl7c_parse_plan_extractor_dictionary_text(e, HL7C_ITEM_DICT_OBX3 + k, i, &t, &n).code == HL7C_OK);
          CHECK(std::string(t ? t : "", static_cast<size_t>(n)) == std::string(ex.dictionary(dk[k]).text(i)));
        }
        CHECK(ex.dictionary(dk[k]).size() == (flags ? ex.dictionary(dk[k]).size() : 0));
      }
      if (flags) {
        CHECK(ex.dictionary(K::dict_msh3).size() == 1);   // "APP" interned
        const char* t = nullptr;
        int64_t n = 0;
        REQUIRE(hl7c_parse_plan_extractor_dictionary_text(e, HL7C_ITEM_DICT_MSH3, 2, &t, &n).code == HL7C_OK);
        CHECK(std::string(t, static_cast<size_t>(n)) == "APP");
      } else {
        for (const auto k : dk) CHECK(ex.dictionary(k).size() == 0);   // default off: nothing interned, columns null
      }
      hl7c_parse_plan_extractor_reset_report(e);
      hl7c_batch_free(cb);
    }
  }
  const char* t = nullptr;
  int64_t n = 0;
  CHECK(hl7c_parse_plan_extractor_dictionary_text(e, HL7C_ITEM_PARTITION_KEY, 0, &t, &n).code == HL7C_E_RANGE);
  hl7c_parse_plan_extractor_free(e);
}

// ---- ABI 5: bed-centric sessions (ISS-132) ----
namespace {

std::string emory_profile_json() { return golden::slurp(std::string(HL7CORE_PROFILES_DIR) + "/sites/emory.profile.json"); }
std::string fixture_text(const char* name) { return golden::slurp(std::string(HL7CORE_FIXTURES_DIR) + "/" + name); }

hl7c_site* load_emory() {
  const std::string js = emory_profile_json();
  hl7c_site* p = nullptr;
  REQUIRE(hl7c_site_load(js.data(), static_cast<int64_t>(js.size()), &p, nullptr).code == HL7C_OK);
  return p;
}

struct Taken {
  std::vector<hl7c_batch*> b;
  ~Taken() {
    for (hl7c_batch* x : b) hl7c_batch_free(x);
  }
};

void take_all(hl7c_session* s, Taken& t) {
  t.b.assign(static_cast<std::size_t>(hl7c_session_bed_count(s) + HL7C_SESSION_TAKE_FIXED), nullptr);
  REQUIRE(hl7c_session_take(s, t.b.data(), static_cast<int32_t>(t.b.size())).code == HL7C_OK);
}

// Counter "group.key" (or "messages") from the one enumeration, 0 when absent; *n = the number of counters.
int64_t counter(const hl7c_session* s, const std::string& name, int32_t* n = nullptr) {
  int64_t out = 0;
  int32_t i = 0;
  for (;; ++i) {
    const char* c = nullptr;
    int64_t v = 0;
    const hl7c_status st = hl7c_session_counter(s, i, &c, &v);
    if (st.code == HL7C_E_RANGE) {
      CHECK(st.position == i);
      break;
    }
    REQUIRE(st.code == HL7C_OK);
    if (name == c) out = v;
  }
  if (n) *n = i;
  return out;
}

std::string bed_error_name(int32_t e) {
  const char* n = hl7c_enum_name(HL7C_ENUM_SESSION_ERROR, static_cast<uint32_t>(e));
  REQUIRE(n != nullptr);
  return n;
}

}  // namespace

// frugal: verifies ISS-132
// frugal: verifies REQ-068
TEST_CASE("c abi 5: profile handle, kinds from the profile, load errors carry code and path", "[capi][bed]") {
  hl7c_site_error pe;
  hl7c_site* p = nullptr;
  const char* nokinds = R"({"profile_format":1,"name":"t"})";
  CHECK(hl7c_site_load(nokinds, -1, &p, &pe).code == HL7C_E_SITE);
  CHECK(p == nullptr);
  CHECK(std::string(pe.name) == "missing_key");
  CHECK(std::string(pe.path) == "/kinds");
  CHECK(hl7c_site_load("{", -1, &p, &pe).code == HL7C_E_SITE);
  CHECK(pe.code != 0);
  CHECK(hl7c_site_load(nullptr, -1, &p, nullptr).code == HL7C_E_ARG);

  p = load_emory();
  CHECK(std::string(hl7c_site_name(p)) == "emory");
  CHECK(std::string(hl7c_site_zone(p)) == "America/New_York");
  std::vector<std::string> bed, other;
  for (int32_t i = 0; i < hl7c_site_kind_count(p); ++i) {
    hl7c_kind_info k;
    REQUIRE(hl7c_site_kind(p, i, &k).code == HL7C_OK);
    (k.family == HL7C_FAMILY_BED ? bed : other).push_back(k.name);
    if (std::string(k.name) == "vitals") CHECK((k.record_id == HL7C_RECORD_NUMERIC_SAMPLE && std::string(k.record) == "numeric_sample"));
    if (std::string(k.name) == "adt") CHECK((k.family == HL7C_FAMILY_ADT && k.record_id == HL7C_RECORD_ADT_EVENT));
  }
  CHECK(bed == std::vector<std::string>{"alarm", "vitals", "waveform"});
  hl7c_kind_info k;
  CHECK(hl7c_site_kind(p, hl7c_site_kind_count(p), &k).code == HL7C_E_RANGE);

  hl7c_session* s = nullptr;
  const char* bad[] = {"vitals", "adt"};
  CHECK(hl7c_session_create(p, bad, 2, 0, &s).code == HL7C_E_RANGE);
  const char* one[] = {"vitals"};
  REQUIRE(hl7c_session_create(p, one, 1, 0, &s).code == HL7C_OK);
  CHECK(hl7c_session_bed_count(s) == 1);
  const char* bk = nullptr;
  REQUIRE(hl7c_session_bed_kind(s, 0, &bk).code == HL7C_OK);
  CHECK(std::string(bk) == "vitals");
  const hl7c_status bs = hl7c_session_bed_kind(s, 1, &bk);
  CHECK((bs.code == HL7C_E_RANGE && bs.position == 1 && bk == nullptr));
  CHECK(hl7c_session_bed_kind(s, 0, nullptr).code == HL7C_E_ARG);
  hl7c_site_free(p);  // the session holds its own reference
  const std::string v = fixture_text("vitals.hl7");
  hl7c_outcome o;
  REQUIRE(hl7c_session_add(s, v.data(), static_cast<int64_t>(v.size()), 7, &o).code == HL7C_OK);
  CHECK(std::string(o.kind, static_cast<std::size_t>(o.kind_len)) == "vitals");
  CHECK(std::string(o.control_id, static_cast<std::size_t>(o.control_id_len)) == "SYNVIT1");
  CHECK(o.error == HL7C_SESSION_OK);
  CHECK(o.rows == 2);
  CHECK(o.visit_to_bed == 1);  // the PID observation
  Taken t;
  CHECK(hl7c_session_take(s, nullptr, 3).code == HL7C_E_ARG);
  hl7c_batch* few[1];
  CHECK(hl7c_session_take(s, few, 1).code == HL7C_E_RANGE);
  take_all(s, t);
  CHECK(hl7c_batch_row_count(t.b[0]) == 2);
  CHECK(hl7c_batch_row_count(t.b[1]) == 0);  // adt_event
  CHECK(hl7c_batch_row_count(t.b[2]) == 1);  // visit_to_bed: the PID observation
  hl7c_session_free(s);
}

// frugal: verifies ISS-132
// ABI 6: add_many (offset = index), one counter enumeration, enum names
// frugal: verifies ISS-245
TEST_CASE("c abi 6: hl7c_site_fixed_offset, fixed and named zone", "[capi][bed]") {
  std::string js = emory_profile_json();
  const std::string named = R"("tz":{"repair":[{"snap_offset_minutes":1}],"zone":"America/New_York"})";
  const std::size_t at = js.find(named);
  REQUIRE(at != std::string::npos);
  js.replace(at, named.size(), R"("tz":{"fixed_offset_minutes":-300})");
  hl7c_site* fx = nullptr;
  REQUIRE(hl7c_site_load(js.data(), static_cast<int64_t>(js.size()), &fx, nullptr).code == HL7C_OK);
  int32_t m = 99;
  CHECK(hl7c_site_fixed_offset(fx, &m) == 1);
  CHECK(m == -300);
  CHECK(std::string(hl7c_site_zone(fx)).empty());
  hl7c_site_free(fx);

  hl7c_site* p = load_emory();
  m = 99;
  CHECK(hl7c_site_fixed_offset(p, &m) == 0);
  CHECK(m == 0);
  CHECK(hl7c_site_fixed_offset(nullptr, &m) == 0);
  CHECK(hl7c_site_fixed_offset(p, nullptr) == 0);
  hl7c_site_free(p);
}

// frugal: verifies ISS-208
TEST_CASE("c abi 6: session add_many, take, counters and resets", "[capi][bed]") {
  hl7c_site* p = load_emory();
  hl7c_session* s = nullptr;
  REQUIRE(hl7c_session_create(p, nullptr, 0, 0, &s).code == HL7C_OK);
  REQUIRE(hl7c_session_bed_count(s) == 3);
  const std::string corpus = fixture_text("corpus_lf.hl7");
  std::vector<int64_t> off, len;
  const int64_t nmsg = core_split(corpus, off, len);   // frugal: ISS-409
  REQUIRE(nmsg == 5);
  std::vector<const char*> msgs;
  std::vector<size_t> lens;
  for (std::size_t i = 0; i < 5; ++i) {
    msgs.push_back(corpus.data() + off[i]);
    lens.push_back(static_cast<size_t>(len[i]));
  }
  hl7c_outcome oc[5];
  CHECK(hl7c_session_add_many(nullptr, msgs.data(), lens.data(), nullptr, 5, oc).code == HL7C_E_ARG);
  CHECK(hl7c_session_add_many(s, nullptr, lens.data(), nullptr, 5, oc).code == HL7C_E_ARG);
  CHECK(hl7c_session_add_many(s, nullptr, nullptr, nullptr, 0, nullptr).code == HL7C_OK);
  REQUIRE(hl7c_session_add_many(s, msgs.data(), lens.data(), nullptr, 5, oc).code == HL7C_OK);
  int64_t v2b = 0;
  for (const hl7c_outcome& o : oc) {
    CHECK(o.error == HL7C_SESSION_OK);
    CHECK(o.kind_len > 0);
    v2b += o.visit_to_bed;
  }
  const std::string bad = "XYZ|nope";
  hl7c_outcome o;
  REQUIRE(hl7c_session_add(s, bad.data(), static_cast<int64_t>(bad.size()), 0, &o).code == HL7C_OK);
  CHECK(o.error == HL7C_SESSION_PARSE);
  CHECK(o.visit_to_bed == 0);
  CHECK(bed_error_name(o.error) == "parse");
  CHECK(hl7c_enum_name(HL7C_ENUM_SESSION_ERROR, UINT32_MAX) == nullptr);
  CHECK(hl7c_enum_name(static_cast<hl7c_enum_group>(99), 0) == nullptr);
  int32_t ncounters = 0;
  CHECK(counter(s, "messages", &ncounters) == 6);
  CHECK(ncounters > 10);
  CHECK(counter(s, "visit_to_bed.rows") == v2b);   // frugal: verifies ISS-476  outcome.visit_to_bed: the rows stored
  CHECK(counter(s, "visit_to_bed.obs") >= 2);
  CHECK(v2b >= 1);
  CHECK(counter(s, "errors.parse") == 1);
  CHECK(counter(s, "rows.adt") == 1);
  CHECK(counter(s, "rows.vitals") > 0);
  CHECK(counter(s, "numbers.bad") >= 0);
  const char* n = nullptr;
  int64_t val = 0;
  CHECK(hl7c_session_counter(s, -1, &n, &val).code == HL7C_E_RANGE);
  CHECK(hl7c_session_counter(s, 0, nullptr, &val).code == HL7C_E_ARG);
  CHECK(hl7c_session_counter(s, 0, &n, nullptr).code == HL7C_E_ARG);
  REQUIRE(hl7c_session_counter(s, 0, &n, &val).code == HL7C_OK);
  CHECK(std::string(n) == "messages");  // the first counter; then numbers.*, rows.*, errors.*, time.*, visit_to_bed.*
  Taken t;
  take_all(s, t);
  int64_t bed_rows = 0;
  for (int32_t i = 0; i < 3; ++i) bed_rows += hl7c_batch_row_count(t.b[static_cast<std::size_t>(i)]);
  CHECK(bed_rows == counter(s, "rows.vitals") + counter(s, "rows.alarm") + counter(s, "rows.waveform"));
  CHECK(hl7c_batch_row_count(t.b[3]) == 1);
  CHECK(hl7c_batch_row_count(t.b[4]) == v2b);
  Taken again;
  take_all(s, again);  // the session started new batches
  for (hl7c_batch* b : again.b) CHECK(hl7c_batch_row_count(b) == 0);
  hl7c_session_reset_report(s);
  hl7c_session_reset_stream(s);
  CHECK(counter(s, "messages") == 0);
  CHECK(counter(s, "errors.parse") == 0);
  hl7c_session_free(s);
  hl7c_site_free(p);
  hl7c_session_free(nullptr);
  hl7c_site_free(nullptr);
}

// frugal: verifies ISS-242
TEST_CASE("c abi 6: hl7c_outcome.warn equals the counter deltas per message (add, add_many, across reset_report)", "[capi][bed]") {
  hl7c_site* p = load_emory();
  hl7c_session* s = nullptr;
  REQUIRE(hl7c_session_create(p, nullptr, 0, 0, &s).code == HL7C_OK);
  const std::string bad = "XYZ|nope";
  const std::string orm = "MSH|^~\\&|A|F|R|R|20240102030405-0500||ORM^O01|C2|P|2.6\rPV1|1|I|EUH-4TN-T434\r"
                          "OBR|1||X|182777000^monitoring of patient^SCT\rOBX|1|NM|1^HR^MDC||72\r";
  const std::string nopid = "MSH|^~\\&|A|F|R|R|20240102030405-0500||ORU^R01|C3|P|2.6\rPV1|1|I|EUH-4TN-T434\r"
                            "OBR|1||X|182777000^monitoring of patient^SCT\rOBX|1|NM|1^HR^MDC||72\r";
  const std::string good = fixture_text("vitals.hl7");
  const std::string* all[] = {&bad, &orm, &nopid, &good};
  const char* const keys[HL7C_WARN_COUNT] = {"visit_to_bed.dropped_no_pid", "visit_to_bed.pid_conflict", "errors.no_period",
                                             "errors.unknown_kind", nullptr};
  auto snap = [&](int64_t* c) {
    for (int i = 0; i < 4; ++i) c[i] = counter(s, keys[i]);
    c[4] = 0;
    for (const char* r : {"utf8", "parse", "multiple_msh", "missing_pid"}) c[4] += counter(s, std::string("errors.") + r);
  };
  int64_t total[HL7C_WARN_COUNT] = {};
  auto check_one = [&](const hl7c_outcome& o, const int64_t* before) {
    int64_t now[HL7C_WARN_COUNT];
    snap(now);
    for (int i = 0; i < HL7C_WARN_COUNT; ++i) {
      INFO("warn " << i);
      CHECK(o.warn[i] == now[i] - before[i]);
      total[i] += o.warn[i];
    }
  };
  for (int round = 0; round < 2; ++round) {
    for (const std::string* m : all) {  // add
      int64_t before[HL7C_WARN_COUNT];
      snap(before);
      hl7c_outcome o;
      REQUIRE(hl7c_session_add(s, m->data(), static_cast<int64_t>(m->size()), 0, &o).code == HL7C_OK);
      check_one(o, before);
    }
    hl7c_session_reset_report(s);  // the counters restart; the next outcomes are deltas from 0
  }
  CHECK(total[3] == 2);  // unknown (orm, nopid is routed ORU; the exact split is per message above)
  CHECK(total[4] == 2);  // the parse reject, twice
  CHECK(total[0] == 2);  // nopid: dropped_no_pid, twice
  const char* ms[4];
  size_t ls[4];
  for (int i = 0; i < 4; ++i) ms[i] = all[i]->data(), ls[i] = all[i]->size();
  int64_t before[HL7C_WARN_COUNT];
  snap(before);
  hl7c_outcome oc[4];
  REQUIRE(hl7c_session_add_many(s, ms, ls, nullptr, 4, oc).code == HL7C_OK);
  int64_t sum[HL7C_WARN_COUNT] = {}, now[HL7C_WARN_COUNT];
  for (const hl7c_outcome& o : oc)
    for (int i = 0; i < HL7C_WARN_COUNT; ++i) sum[i] += o.warn[i];
  snap(now);
  for (int i = 0; i < HL7C_WARN_COUNT; ++i) CHECK(sum[i] == now[i] - before[i]);
  hl7c_session_free(s);
  hl7c_site_free(p);
}

// ISS-145/146: the message_unrouted / message_error take slots and the visit_to_bed counters; ABI 6 has one take()
// form, n = bed_count + HL7C_SESSION_TAKE_FIXED (the old bed_count + 2 form is HL7C_E_RANGE).
// frugal: verifies ISS-146
// frugal: verifies ISS-145
// frugal: verifies ISS-225
// frugal: verifies ISS-409, ISS-403
// frugal: verifies ISS-439
TEST_CASE("c abi 6: enum groups are contiguous and non-empty (TIME has the retired gap)", "[capi]") {
  const struct { hl7c_enum_group g; uint32_t n; } want[] = {
      {HL7C_ENUM_RECORD, HL7C_RECORD_COUNT}, {HL7C_ENUM_SESSION_ERROR, HL7C_SESSION_ADT_CHAIN_LIMIT + 1},{HL7C_ENUM_SITE_ERROR, 20}, {HL7C_ENUM_TYPE, HL7C_T_UINT32 + 1},
      {HL7C_ENUM_ITEM_KIND, 12}, {HL7C_ENUM_TAKE, HL7C_SESSION_TAKE_FIXED},
      {HL7C_ENUM_WARN, HL7C_WARN_COUNT}, {HL7C_ENUM_FAMILY, 3}, {HL7C_ENUM_VALIDATE, 15}, {HL7C_ENUM_PARSE_ERROR, 6}};
  // ABI 8: group 5 (was SPLIT, ISS-409) is retired; the coding_* names left SITE_ERROR (ISS-403)
  CHECK(hl7c_enum_name(static_cast<hl7c_enum_group>(5), 0) == nullptr);
  CHECK(std::string(hl7c_enum_name(HL7C_ENUM_SITE_ERROR, 19)) == "recipe_cycle");
  CHECK(std::string(hl7c_enum_name(HL7C_ENUM_PARSE_ERROR, 0)) == "ok");
  CHECK(std::string(hl7c_enum_name(HL7C_ENUM_PARSE_ERROR, 5)) == "too_large");
  CHECK(std::string(hl7c_enum_name(HL7C_ENUM_SESSION_ERROR, HL7C_SESSION_ADT_CHAIN_LIMIT)) == "adt_chain_limit");   // frugal: verifies ISS-523
  for (const auto& w : want) {
    INFO("group " << w.g);
    for (uint32_t i = 0; i < w.n; ++i) {
      const char* n = hl7c_enum_name(w.g, i);
      REQUIRE(n != nullptr);
      CHECK(n[0] != '\0');
    }
    CHECK(hl7c_enum_name(w.g, w.n) == nullptr);
  }
  CHECK(std::string(hl7c_enum_name(HL7C_ENUM_ITEM_KIND, 0)) == "none");
  CHECK(std::string(hl7c_enum_name(HL7C_ENUM_TAKE, 3)) == "message_error");
  CHECK(std::string(hl7c_enum_name(HL7C_ENUM_SITE_ERROR, 1)) == "json_syntax");
  CHECK(std::string(hl7c_enum_name(HL7C_ENUM_TYPE, 11)) == "extras");
  CHECK(std::string(hl7c_enum_name(HL7C_ENUM_WARN, 0)) == "dropped_no_pid");  // frugal: ISS-242
  CHECK(std::string(hl7c_enum_name(HL7C_ENUM_WARN, 4)) == "errors");
  CHECK(std::string(hl7c_enum_name(HL7C_ENUM_FAMILY, 2)) == "patient");
  for (uint32_t i = 0; i < 10; ++i) CHECK((hl7c_enum_name(HL7C_ENUM_TIME, i) == nullptr) == (i == 7 || i == 8));
  CHECK(std::string(hl7c_enum_name(HL7C_ENUM_TIME, 9)) == "no_zone");
  CHECK(hl7c_enum_name(HL7C_ENUM_TIME, 10) == nullptr);
}

// frugal: verifies ISS-232
TEST_CASE("c abi 6: SN code tables: comparator and separator texts by code, 0 is empty, out of range is NULL", "[capi]") {
  const struct { hl7c_enum_group g; std::vector<std::string> want; } groups[] = {
      {HL7C_ENUM_SN_COMPARATOR, {"", "<", "<=", "=", ">=", ">", "<>"}}, {HL7C_ENUM_SN_SEPARATOR, {"", "-", "+", "/", ".", ":"}}};
  for (const auto& w : groups) {
    INFO("group " << w.g);
    for (uint32_t i = 0; i < w.want.size(); ++i) {
      const char* n = hl7c_enum_name(w.g, i);
      REQUIRE(n != nullptr);
      CHECK(std::string(n) == w.want[i]);
    }
    CHECK(hl7c_enum_name(w.g, static_cast<uint32_t>(w.want.size())) == nullptr);
    CHECK(hl7c_enum_name(w.g, UINT32_MAX) == nullptr);
  }
  CHECK(hl7c_enum_name(static_cast<hl7c_enum_group>(14), 0) == nullptr);   // the next group does not exist (ABI 8: 12, 13 taken)
}

// frugal: verifies ISS-223
TEST_CASE("c abi 6: session counters carry the first too_wide message ordinal and field offset", "[capi][bed]") {
  hl7c_site* p = load_emory();
  hl7c_session* s = nullptr;
  REQUIRE(hl7c_session_create(p, nullptr, 0, 0, &s).code == HL7C_OK);
  CHECK(counter(s, "numbers.first_too_wide_index") == -1);  // none: -1, listed even when 0 messages
  CHECK(counter(s, "numbers.first_too_wide_pos") == -1);
  const std::string good = fixture_text("vitals.hl7");
  const std::string wide =
      "MSH|^~\\&|SYNTH|TESTHOSP|RECV|TESTHOSP|20000101120000-0500||ORU^R01|W1|P|2.3\rPID|1|MRN0000001|MRN0000001||TESTPATIENT^SYNTHETIC||"
      "19000101|M\rPV1|1|I|UNIT-A-BED1\rOBR|1||OBS1|182777000^monitoring of patient^SCT|||20000101120000-0500|20000101120001-0500|||"
      "UNIT-A-BED1\rOBX|1|NM|147842^MDC_ECG_HEART_RATE^MDC||12345678901|bpm||N|||F|||20000101120000-0500\r";
  REQUIRE(hl7c_session_add(s, good.data(), static_cast<int64_t>(good.size()), 0, nullptr).code == HL7C_OK);
  REQUIRE(hl7c_session_add(s, wide.data(), static_cast<int64_t>(wide.size()), 1, nullptr).code == HL7C_OK);
  REQUIRE(hl7c_session_add(s, wide.data(), static_cast<int64_t>(wide.size()), 2, nullptr).code == HL7C_OK);
  CHECK(counter(s, "numbers.too_wide") == 2);
  CHECK(counter(s, "numbers.first_too_wide_index") == 1);
  CHECK(counter(s, "numbers.first_too_wide_pos") == static_cast<int64_t>(wide.find("12345678901")));
  hl7c_session_reset_report(s);
  CHECK(counter(s, "numbers.first_too_wide_index") == -1);
  hl7c_session_free(s);
  hl7c_site_free(p);
}

// frugal: verifies ISS-269
// The fold debug sink through the C API (session and extractor) gets the exact lines, no time text; hl7c_parse_plan_extractor_counter reports
// time.* (Q4). New_York 2020-11-01: MSH-7 01:50 first seen in the fold window (rule 6), then 01:40 (rule 3b, out of order).
TEST_CASE("c abi 6: fold debug sink on session and extractor; extractor counters report time.*", "[capi][bed][fold]") {
  std::vector<std::string> lines;
  const auto sink = [](void* user, const char* line) { static_cast<std::vector<std::string>*>(user)->emplace_back(line); };
  const auto msg = [](const char* ctl, const char* msh7) {
    return std::string("MSH|^~\\&|SYNTH|TESTHOSP|RECV|TESTHOSP|") + msh7 + "||ORU^R01|" + ctl +
           "|P|2.3\rPID|1|MRN0000001|MRN0000001||TESTPATIENT^SYNTHETIC||19000101|M\rPV1|1|I|UNIT-A-BED1\rOBR|1||OBS1|182777000^"
           "monitoring of patient^SCT|||202011010030||||UNIT-A-BED1\rOBX|1|NM|147842^MDC_ECG_HEART_RATE^MDC||72|bpm||N|||F|||202011010030\r";
  };
  const std::string m1 = msg("F1", "202011010150"), m2 = msg("F2", "202011010140");
  const std::vector<std::string> want = {"hl7core: fold_unresolved message 0 MSH[1]-7 (rule 6)",
                                         "hl7core: fold_out_of_order message 1 MSH[1]-7 (rule 3b)"};
  {  // session (emory: America/New_York)
    hl7c_site* p = load_emory();
    hl7c_session* s = nullptr;
    REQUIRE(hl7c_session_create(p, nullptr, 0, 0, &s).code == HL7C_OK);
    CHECK(hl7c_session_set_debug_log(nullptr, sink, &lines).code == HL7C_E_ARG);
    REQUIRE(hl7c_session_set_debug_log(s, sink, &lines).code == HL7C_OK);
    for (const std::string* m : {&m1, &m2}) REQUIRE(hl7c_session_add(s, m->data(), static_cast<int64_t>(m->size()), 0, nullptr).code == HL7C_OK);
    CHECK(lines == want);
    CHECK(counter(s, "time.fold_unresolved") == 1);
    CHECK(counter(s, "time.fold_out_of_order") == 1);
    REQUIRE(hl7c_session_set_debug_log(s, nullptr, nullptr).code == HL7C_OK);   // off
    lines.clear();
    for (const std::string* m : {&m1, &m2}) REQUIRE(hl7c_session_add(s, m->data(), static_cast<int64_t>(m->size()), 0, nullptr).code == HL7C_OK);
    CHECK(lines.empty());
    hl7c_session_free(s);
    hl7c_site_free(p);
  }
  {  // extractor: MSH-7 into (t, p, z); the message ordinal is the batch row
    static const char kNy[] = R"({"profile_format":1,"name":"c","tz":{"zone":"America/New_York"}})";
    hl7c_parse_plan_extractor* e = nullptr;
    REQUIRE(hl7c_parse_plan_extractor_create(kNy, static_cast<int64_t>(sizeof kNy - 1), &e).code == HL7C_OK);
    REQUIRE(hl7c_parse_plan_extractor_bind(e, "MSH", 7, 0, 3).code == HL7C_OK);
    const hl7c_column_spec cols[] = {{"t", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, 1}, {"p", HL7C_T_UINT8, HL7C_T_UINT8, 1},
                                     {"z", HL7C_T_INT16, HL7C_T_INT16, 1}, {"ex", HL7C_T_EXTRAS, HL7C_T_EXTRAS, 0}};
    REQUIRE(hl7c_parse_plan_extractor_set_extras(e, 3).code == HL7C_OK);
    hl7c_batch* b = nullptr;
    REQUIRE(hl7c_batch_create_columns(cols, 4, &b).code == HL7C_OK);
    CHECK(hl7c_parse_plan_extractor_set_debug_log(nullptr, sink, &lines).code == HL7C_E_ARG);
    REQUIRE(hl7c_parse_plan_extractor_set_debug_log(e, sink, &lines).code == HL7C_OK);
    lines.clear();
    for (const std::string* m : {&m1, &m2}) REQUIRE(hl7c_parse_plan_extractor_store(e, b, m->data(), static_cast<int64_t>(m->size()), nullptr, 0).code == HL7C_OK);
    CHECK(lines == want);
    for (const std::string& l : lines) CHECK(l.find("2020") == std::string::npos);
    std::map<std::string, int64_t> c;
    const char* nm = nullptr;
    int64_t v = 0;
    for (int32_t i = 0; hl7c_parse_plan_extractor_counter(e, i, &nm, &v).code == HL7C_OK; ++i) c[nm] = v;
    CHECK(c["time.fold_unresolved"] == 1);
    CHECK(c["time.fold_out_of_order"] == 1);
    CHECK(c.count("time.fold_ambiguous") == 0);   // sparse: zero counters are not listed
    hl7c_parse_plan_extractor_reset_report(e);
    for (int32_t i = 0; hl7c_parse_plan_extractor_counter(e, i, &nm, &v).code == HL7C_OK; ++i) CHECK(std::string(nm).rfind("time.", 0) != 0);
    hl7c_batch_free(b);
    hl7c_parse_plan_extractor_free(e);
  }
}

// frugal: verifies ISS-406
TEST_CASE("isa check: the required level is forced, no old CPU needed; this CPU runs this build", "[capi][iss406]") {
  using hl7core::IsaLevel;
  const auto none = [](IsaLevel) { return false; };
  const auto all = [](IsaLevel) { return true; };
  CHECK(std::string(hl7core::isa_error(IsaLevel::v3, none)) == "needs x86-64-v3 (AVX2)");
  CHECK(std::string(hl7core::isa_error(IsaLevel::v2, none)) == "needs x86-64-v2 (SSE4.2)");
  CHECK(hl7core::isa_error(IsaLevel::baseline, none) == nullptr);
  CHECK(hl7core::isa_error(IsaLevel::v3, all) == nullptr);
  CHECK(hl7core::isa_error() == nullptr);   // the CPU running the tests runs the build's own level
  hl7c_site* p = nullptr;
  hl7c_site_error e{};
  CHECK(hl7c_site_load("{", 1, &p, &e).code == HL7C_E_SITE);   // not the ISA error
  CHECK(std::string(e.name) != "isa");
}

// frugal: verifies ISS-398
// A debug sink is caller code the core calls: one that throws is the test seam for an exception inside an entry. The status is
// HL7C_E_INTERNAL (a non-bad_alloc throw), the handle stays valid, and a later call works.
TEST_CASE("c abi: an exception inside an entry becomes HL7C_E_INTERNAL, the handle stays valid", "[capi][bed][iss398]") {
  const auto sink = [](void*, const char*) { throw std::runtime_error("injected"); };
  const auto msg = [](const char* ctl, const char* msh7) {
    return std::string("MSH|^~\\&|SYNTH|TESTHOSP|RECV|TESTHOSP|") + msh7 + "||ORU^R01|" + ctl +
           "|P|2.3\rPID|1|MRN0000001|MRN0000001||TESTPATIENT^SYNTHETIC||19000101|M\rPV1|1|I|UNIT-A-BED1\rOBR|1||OBS1|182777000^"
           "monitoring of patient^SCT|||202011010030||||UNIT-A-BED1\rOBX|1|NM|147842^MDC_ECG_HEART_RATE^MDC||72|bpm||N|||F|||202011010030\r";
  };
  const std::string m1 = msg("F1", "202011010150");   // first MSH-7 in the fold window: one debug line
  hl7c_site* p = load_emory();
  hl7c_session* s = nullptr;
  REQUIRE(hl7c_session_create(p, nullptr, 0, 0, &s).code == HL7C_OK);
  REQUIRE(hl7c_session_set_debug_log(s, sink, nullptr).code == HL7C_OK);
  CHECK(hl7c_session_add(s, m1.data(), static_cast<int64_t>(m1.size()), 0, nullptr).code == HL7C_E_INTERNAL);
  REQUIRE(hl7c_session_set_debug_log(s, nullptr, nullptr).code == HL7C_OK);
  const std::string m2 = msg("F2", "202011010155");
  CHECK(hl7c_session_add(s, m2.data(), static_cast<int64_t>(m2.size()), 0, nullptr).code == HL7C_OK);
  hl7c_session_free(s);
  hl7c_site_free(p);
}

TEST_CASE("c abi: message_unrouted / message_error take slots and visit_to_bed counters", "[capi][bed]") {
  hl7c_site* p = load_emory();
  hl7c_session* s = nullptr;
  REQUIRE(hl7c_session_create(p, nullptr, 0, 0, &s).code == HL7C_OK);
  const int32_t nb = hl7c_session_bed_count(s);
  const std::string bad = "XYZ|nope";
  const std::string orm = "MSH|^~\\&|A|F|R|R|20240102030405-0500||ORM^O01|C2|P|2.6\rPV1|1|I|EUH-4TN-T434\r"
                          "OBR|1||X|182777000^monitoring of patient^SCT\rOBX|1|NM|1^HR^MDC||72\r";
  const std::string nopid = "MSH|^~\\&|A|F|R|R|20240102030405-0500||ORU^R01|C3|P|2.6\rPV1|1|I|EUH-4TN-T434\r"
                            "OBR|1||X|182777000^monitoring of patient^SCT\rOBX|1|NM|1^HR^MDC||72\r";
  for (const std::string* m : {&bad, &orm, &nopid})
    REQUIRE(hl7c_session_add(s, m->data(), static_cast<int64_t>(m->size()), 100, nullptr).code == HL7C_OK);
  CHECK(counter(s, "visit_to_bed.dropped_no_pid") == 1);
  CHECK(counter(s, "visit_to_bed.pid_conflict") == 0);
  CHECK(counter(s, "visit_to_bed.obs") == 0);
  CHECK(counter(s, "visit_to_bed.null_pid") == 0);
  CHECK(counter(s, "errors." + bed_error_name(HL7C_SESSION_UNKNOWN_KIND)) == 1);
  {  // frugal: verifies ISS-321  bad_utf8 (no group) after visit_to_bed; frugal: verifies ISS-476  the adt_state gauges follow it
    int32_t nc = 0;
    CHECK(counter(s, "bad_utf8", &nc) == 0);
    const char* name = nullptr;
    int64_t v = -1;
    REQUIRE(hl7c_session_counter(s, nc - 4, &name, &v).code == HL7C_OK);
    CHECK(std::string(name) == "bad_utf8");
    REQUIRE(hl7c_session_counter(s, nc - 5, &name, &v).code == HL7C_OK);
    CHECK(std::string(name) == "visit_to_bed.unit_displaced");   // frugal: verifies ISS-508  the counter by name, last of its group
    REQUIRE(hl7c_session_counter(s, nc - 6, &name, &v).code == HL7C_OK);
    CHECK(std::string(name) == "visit_to_bed.unchanged");
    CHECK(counter(s, "visit_to_bed.end_by_bed") == 0);   // frugal: verifies ISS-512  the counter by name
    CHECK(counter(s, "visit_to_bed.unit_displaced") == 0);
    // frugal: verifies ISS-524  frugal: verifies ISS-531  the gauges: aliases, beds, placements (was patients)
    REQUIRE(hl7c_session_counter(s, nc - 3, &name, &v).code == HL7C_OK);
    CHECK(std::string(name) == "adt_state.aliases");
    REQUIRE(hl7c_session_counter(s, nc - 2, &name, &v).code == HL7C_OK);
    CHECK(std::string(name) == "adt_state.beds");
    REQUIRE(hl7c_session_counter(s, nc - 1, &name, &v).code == HL7C_OK);
    CHECK(std::string(name) == "adt_state.placements");
    CHECK(counter(s, "visit_to_bed.rows") == 0);
    CHECK(counter(s, "adt_state.aliases") == 0);
  }
  for (const int32_t wrong_n : {nb + 2, nb + 3, nb + 5}) {  // the ABI 5 dual form (nb + 2) is gone
    std::vector<hl7c_batch*> wrong(static_cast<std::size_t>(wrong_n), nullptr);
    const hl7c_status st = hl7c_session_take(s, wrong.data(), wrong_n);
    CHECK((st.code == HL7C_E_RANGE && st.position == wrong_n));
  }
  Taken t;
  take_all(s, t);
  const hl7c_batch* unrouted = t.b[static_cast<std::size_t>(nb + 2)];
  const hl7c_batch* errors = t.b[static_cast<std::size_t>(nb + 3)];
  CHECK(hl7c_batch_column_count(unrouted) == 8);
  CHECK(hl7c_batch_column_count(errors) == 8);
  CHECK(hl7c_batch_row_count(unrouted) == 1);
  CHECK(hl7c_batch_row_count(errors) == 1);
  Taken after;
  take_all(s, after);
  CHECK(hl7c_batch_row_count(after.b[static_cast<std::size_t>(nb + 3)]) == 0);
  hl7c_session_reset_report(s);
  CHECK(counter(s, "visit_to_bed.dropped_no_pid") == 0);
  hl7c_session_free(s);
  hl7c_site_free(p);
}

// frugal: verifies ISS-445
TEST_CASE("c abi: adt_event rows carry their site kind in the appended kind column", "[capi][bed][iss445]") {
  std::string js = emory_profile_json();   // a second adt-family kind: adt_upd (ADT^A08)
  const std::string d = "\"dispatch\":[", k = "\"kinds\":{";
  REQUIRE(js.find(d) != std::string::npos);
  js.insert(js.find(d) + d.size(), R"({"field":"MSH.9","id":"adt_upd","kind":"adt_upd","when":{"c1":"ADT","c2":"A08"}},)");
  REQUIRE(js.find(k) != std::string::npos);
  js.insert(js.find(k) + k.size(), R"("adt_upd":{"map":"header","record":"adt_event"},)");
  hl7c_site* p = nullptr;
  REQUIRE(hl7c_site_load(js.data(), static_cast<int64_t>(js.size()), &p, nullptr).code == HL7C_OK);
  hl7c_session* s = nullptr;
  REQUIRE(hl7c_session_create(p, nullptr, 0, 0, &s).code == HL7C_OK);
  const std::string tail = "|P|2.6\rPID|1||MRN7\rPV1|1|I|EUH-4TN-T434\r";
  for (const char* t : {"ADT^A01|C1", "ADT^A08|C2"}) {
    const std::string m = std::string("MSH|^~\\&|A|F|R|R|20240102030405-0500||") + t + tail;
    REQUIRE(hl7c_session_add(s, m.data(), static_cast<int64_t>(m.size()), 0, nullptr).code == HL7C_OK);
  }
  Taken t;
  take_all(s, t);
  const hl7c_batch* adt = t.b[static_cast<std::size_t>(hl7c_session_bed_count(s))];
  REQUIRE(hl7c_batch_row_count(adt) == 2);
  const int32_t nc = 27;   // kind: appended at 26; the ISS-475 MRG columns follow it (frugal: verifies ISS-475)
  CHECK(hl7c_batch_column_count(adt) == nc + 10);
  hl7c_column_desc cd;
  REQUIRE(hl7c_column_info(adt, nc - 1, -1, &cd).code == HL7C_OK);
  CHECK(std::string(cd.name) == "kind");
  CHECK(cd.type == HL7C_T_STRING);
  CHECK(cd.nullable == 0);
  hl7c_span dt, of;
  REQUIRE(hl7c_column_data(adt, nc - 1, -1, &dt).code == HL7C_OK);
  REQUIRE(hl7c_column_offsets(adt, nc - 1, -1, &of).code == HL7C_OK);
  REQUIRE(of.len == 3);
  const auto* o = static_cast<const int64_t*>(of.ptr);
  const char* c = static_cast<const char*>(dt.ptr);
  CHECK(std::string(c + o[0], c + o[1]) == "adt");
  CHECK(std::string(c + o[1], c + o[2]) == "adt_upd");
  hl7c_session_free(s);
  hl7c_site_free(p);
}

// frugal: verifies ISS-450
TEST_CASE("c abi: hl7c_session_create_limited rejects a longer message as too_large; 0 takes the site's option", "[capi][bed][iss450]") {
  const std::string m = "MSH|^~\\&|A|F|R|R|20240102030405-0500||ADT^A01|C1|P|2.6\rPID|1||MRN7\rPV1|1|I|EUH-4TN-T434\r";
  const std::string big = m + "ZZZ|1\r";
  auto run = [&](hl7c_session* s) {
    hl7c_outcome o;
    REQUIRE(hl7c_session_add(s, m.data(), static_cast<int64_t>(m.size()), 0, &o).code == HL7C_OK);
    CHECK(o.error == 0);   // at the limit
    REQUIRE(hl7c_session_add(s, big.data(), static_cast<int64_t>(big.size()), 0, &o).code == HL7C_OK);
    CHECK(bed_error_name(o.error) == "too_large");
    CHECK(counter(s, "errors.too_large") == 1);
    Taken t;
    take_all(s, t);
    CHECK(hl7c_batch_row_count(t.b[static_cast<std::size_t>(hl7c_session_bed_count(s) + 3)]) == 1);   // message_error
    hl7c_session_free(s);
  };
  hl7c_site* p = load_emory();
  hl7c_session* s = nullptr;
  CHECK(hl7c_session_create_limited(p, nullptr, 0, 0, m.size(), nullptr).position == 5);
  REQUIRE(hl7c_session_create_limited(p, nullptr, 0, 0, m.size(), &s).code == HL7C_OK);
  run(s);
  hl7c_site_free(p);
  std::string js = emory_profile_json();   // the site's options.max_message_bytes, taken by max_message_bytes 0
  const std::string key = "\"max_message_bytes\":" + std::to_string(m.size());
  const std::size_t at = js.find("\"options\":{");
  if (at != std::string::npos) js.insert(at + 11, key + ",");
  else js.insert(1, "\"options\":{" + key + "},");
  REQUIRE(hl7c_site_load(js.data(), static_cast<int64_t>(js.size()), &p, nullptr).code == HL7C_OK);
  REQUIRE(hl7c_session_create_limited(p, nullptr, 0, 0, 0, &s).code == HL7C_OK);
  run(s);
  REQUIRE(hl7c_session_create(p, nullptr, 0, 0, &s).code == HL7C_OK);
  run(s);
  hl7c_site_free(p);
}

// add_many honours caller offsets (as hl7c_session_add); NULL offsets -> message index
// frugal: verifies ISS-208
TEST_CASE("c abi 6: session add_many source offsets", "[capi][bed]") {
  hl7c_site* p = load_emory();
  hl7c_session* s = nullptr;
  REQUIRE(hl7c_session_create(p, nullptr, 0, 0, &s).code == HL7C_OK);
  const int32_t nb = hl7c_session_bed_count(s);
  const std::string orm = "MSH|^~\\&|A|F|R|R|20240102030405-0500||ORM^O01|C2|P|2.6\rPV1|1|I|EUH-4TN-T434\r";
  const char* msgs[3] = {orm.data(), orm.data(), orm.data()};
  const size_t lens[3] = {orm.size(), orm.size(), orm.size()};
  auto unrouted_offsets = [&] {
    Taken t;
    take_all(s, t);
    const hl7c_batch* u = t.b[static_cast<std::size_t>(nb + 2)];
    int32_t col = -1;
    for (int32_t c = 0; c < hl7c_batch_column_count(u); ++c) {
      hl7c_column_desc d;
      REQUIRE(hl7c_column_info(u, c, -1, &d).code == HL7C_OK);
      if (std::string(d.name) == "source_offset") col = c;
    }
    REQUIRE(col >= 0);
    hl7c_span sp;
    REQUIRE(hl7c_column_data(u, col, -1, &sp).code == HL7C_OK);
    const auto* v = static_cast<const int64_t*>(sp.ptr);
    return std::vector<int64_t>(v, v + sp.len);
  };
  const int64_t offs[3] = {1000, 2500, 7};
  hl7c_outcome oc[3];
  REQUIRE(hl7c_session_add_many(s, msgs, lens, offs, 3, oc).code == HL7C_OK);
  for (const hl7c_outcome& o : oc) CHECK(o.error == HL7C_SESSION_OK);  // unknown kind: counted, not a reject
  CHECK(unrouted_offsets() == std::vector<int64_t>{1000, 2500, 7});
  REQUIRE(hl7c_session_add_many(s, msgs, lens, nullptr, 3, nullptr).code == HL7C_OK);
  CHECK(unrouted_offsets() == std::vector<int64_t>{0, 1, 2});
  hl7c_session_free(s);
  hl7c_site_free(p);
}

// frugal: verifies ISS-283
TEST_CASE("c abi extractor: row-metadata kinds via hl7c_parse_plan_extractor_store equal the C++ ParsePlanExtractor with the same RowMeta", "[capi]") {
  using namespace hl7core;
  using SB = ParsePlanExtractor::StoreBinding;
  const hl7c_column_spec cols[] = {{"value", HL7C_T_FLOAT32, HL7C_T_FLOAT32, 1}, {"ord", HL7C_T_INT32, HL7C_T_INT32, 0},
                                   {"seg", HL7C_T_INT32, HL7C_T_INT32, 0},       {"off", HL7C_T_INT64, HL7C_T_INT64, 0},
                                   {"len", HL7C_T_INT32, HL7C_T_INT32, 0},       {"ex", HL7C_T_EXTRAS, HL7C_T_EXTRAS, 0}};
  hl7c_parse_plan_extractor* e = nullptr;
  REQUIRE(hl7c_parse_plan_extractor_create(nullptr, -1, &e).code == HL7C_OK);
  CHECK(hl7c_parse_plan_extractor_bind(e, "OBX", 5, 0, 1).code == HL7C_OK);
  CHECK(hl7c_parse_plan_extractor_bind_kind(e, HL7C_ITEM_ROW_ORDINAL, 1, 1).code == HL7C_OK);
  CHECK(hl7c_parse_plan_extractor_bind_kind(e, HL7C_ITEM_ROW_SEGMENT, 2, 1).code == HL7C_OK);
  CHECK(hl7c_parse_plan_extractor_bind_kind(e, HL7C_ITEM_RECORD_OFFSET, 3, 1).code == HL7C_OK);
  CHECK(hl7c_parse_plan_extractor_bind_kind(e, HL7C_ITEM_RECORD_LENGTH, 4, 1).code == HL7C_OK);
  CHECK(hl7c_parse_plan_extractor_set_extras(e, 5).code == HL7C_OK);
  for (const int32_t k : {6, 7, 12}) {   // text, fill: named, not bindable; 12: past the last kind
    const hl7c_status st = hl7c_parse_plan_extractor_bind_kind(e, k, 1, 1);
    CHECK(st.code == HL7C_E_RANGE);
    CHECK(st.position == k);
  }
  CHECK(hl7c_parse_plan_extractor_bind_kind(e, HL7C_ITEM_ROW_ORDINAL, 1, 2).code == HL7C_E_RANGE);
  CHECK(std::string(hl7c_enum_name(HL7C_ENUM_ITEM_KIND, 6)) == "text");
  CHECK(std::string(hl7c_enum_name(HL7C_ENUM_ITEM_KIND, 7)) == "fill");
  CHECK(std::string(hl7c_enum_name(HL7C_ENUM_ITEM_KIND, HL7C_ITEM_ROW_ORDINAL)) == "row_ordinal");
  CHECK(std::string(hl7c_enum_name(HL7C_ENUM_ITEM_KIND, HL7C_ITEM_RECORD_LENGTH)) == "record_length");

  const LoadResult lr = load_site(R"({"profile_format":1,"name":"c","tz":{"zone":"UTC"}})");
  REQUIRE(lr.ok());
  TimeParser tp(lr.site->tz);
  EngineContext ctx(tp);
  ParsePlanExtractor ex(ctx);
  SB sb;
  sb.items = {{segment_tag("OBX"), 5, 0, 1}, {0, 0, 1, 1, SB::row_ordinal}, {0, 0, 2, 1, SB::row_segment},
              {0, 0, 3, 1, SB::record_offset}, {0, 0, 4, 1, SB::record_length}};
  sb.extras_col = 5;
  std::vector<ColumnDesc> descs;
  for (const auto& c : cols) descs.push_back({c.name, static_cast<hl7c_type>(c.type), static_cast<hl7c_type>(c.elem_type), c.nullable != 0});
  const std::string text = kMsg;
  const int64_t len = static_cast<int64_t>(text.size());
  Message m;
  REQUIRE(parse(text, m).ok());
  ex.begin(m);
  const RowMeta meta{0, static_cast<std::int32_t>(len), 1234};

  for (const bool rows : {false, true}) {
    INFO((rows ? "rows" : "one row per message"));
    hl7c_batch* cb = nullptr;
    REQUIRE(hl7c_batch_create_columns(cols, 6, &cb).code == HL7C_OK);
    RecordBatch rb{std::span<const ColumnDesc>(descs)};
    BatchReport rep;
    REQUIRE(hl7c_parse_plan_extractor_store(e, cb, text.data(), len, rows ? "OBX" : nullptr, 1234).code == HL7C_OK);
    if (rows) {
      ex.store_rows(m, rb, sb, segment_tag("OBX"), rep, 0, {}, meta);
    } else {
      ex.store_message(m, rb, sb, rep, 0, meta);
      rb.end_row();
    }
    REQUIRE(hl7c_batch_row_count(cb) == (rows ? 3 : 1));
    for (int32_t c = 0; c < 6; ++c) compare_col(cb, c, -1, rb.column(static_cast<std::size_t>(c)));
    hl7c_span d{};
    REQUIRE(hl7c_column_data(cb, 1, -1, &d).code == HL7C_OK);
    const auto* ord = static_cast<const int32_t*>(d.ptr);
    REQUIRE(hl7c_column_data(cb, 2, -1, &d).code == HL7C_OK);
    const auto* seg = static_cast<const int32_t*>(d.ptr);
    REQUIRE(hl7c_column_data(cb, 3, -1, &d).code == HL7C_OK);
    const auto* off = static_cast<const int64_t*>(d.ptr);
    REQUIRE(hl7c_column_data(cb, 4, -1, &d).code == HL7C_OK);
    const auto* ln = static_cast<const int32_t*>(d.ptr);
    for (int32_t r = 0; r < (rows ? 3 : 1); ++r) {
      CHECK(ord[r] == r);
      CHECK(seg[r] == (rows ? 2 + r : -1));   // MSH 0, PID 1, OBX 2..4
      CHECK(off[r] == 1234);
      CHECK(ln[r] == len);
    }
    hl7c_batch_free(cb);
  }

  // hl7c_parse_plan_extractor_store: source_offset 0
  hl7c_batch* cb = nullptr;
  REQUIRE(hl7c_batch_create_columns(cols, 6, &cb).code == HL7C_OK);
  REQUIRE(hl7c_parse_plan_extractor_store(e, cb, text.data(), len, nullptr, 0).code == HL7C_OK);
  REQUIRE(hl7c_parse_plan_extractor_store(e, cb, text.data(), len, "OBX", 0).code == HL7C_OK);
  hl7c_span d{};
  REQUIRE(hl7c_column_data(cb, 3, -1, &d).code == HL7C_OK);
  REQUIRE(d.len == 4);
  for (int64_t r = 0; r < 4; ++r) CHECK(static_cast<const int64_t*>(d.ptr)[r] == 0);
  // len above INT32_MAX with record_length bound: HL7C_E_RANGE position 3, before the message is read
  const hl7c_status big = hl7c_parse_plan_extractor_store(e, cb, text.data(), int64_t{INT32_MAX} + 1, "OBX", 0);
  CHECK(big.code == HL7C_E_RANGE);
  CHECK(big.position == 3);
  CHECK(hl7c_batch_row_count(cb) == 4);
  hl7c_batch_free(cb);
  hl7c_parse_plan_extractor_free(e);

  // a wrong column type: HL7C_E_BINDING at the column (int64 row_ordinal, int32 record_offset)
  for (const bool off64 : {false, true}) {
    hl7c_column_spec bad[] = {cols[0], cols[1], cols[2], cols[3], cols[4], cols[5]};
    const int32_t col = off64 ? 3 : 1;
    bad[col].type = bad[col].elem_type = off64 ? HL7C_T_INT32 : HL7C_T_INT64;
    REQUIRE(hl7c_parse_plan_extractor_create(nullptr, -1, &e).code == HL7C_OK);
    CHECK(hl7c_parse_plan_extractor_bind(e, "OBX", 5, 0, 1).code == HL7C_OK);
    for (int32_t k = HL7C_ITEM_ROW_ORDINAL; k <= HL7C_ITEM_RECORD_LENGTH; ++k)
      CHECK(hl7c_parse_plan_extractor_bind_kind(e, k, k - HL7C_ITEM_ROW_ORDINAL + 1, 1).code == HL7C_OK);
    CHECK(hl7c_parse_plan_extractor_set_extras(e, 5).code == HL7C_OK);
    REQUIRE(hl7c_batch_create_columns(bad, 6, &cb).code == HL7C_OK);
    const hl7c_status st = hl7c_parse_plan_extractor_store(e, cb, text.data(), len, "OBX", 0);
    CHECK(st.code == HL7C_E_BINDING);
    CHECK(st.position == col);
    CHECK(hl7c_batch_row_count(cb) == 0);
    hl7c_batch_free(cb);
    hl7c_parse_plan_extractor_free(e);
  }
}

// frugal: verifies ISS-310
TEST_CASE("c abi extractor: store forwards the core bind check (no extras column: HL7C_E_BINDING at -1)", "[capi]") {
  const hl7c_column_spec cols[] = {{"v", HL7C_T_FLOAT32, HL7C_T_FLOAT32, 1}, {"ex", HL7C_T_EXTRAS, HL7C_T_EXTRAS, 0}};
  hl7c_parse_plan_extractor* e = nullptr;
  hl7c_batch* cb = nullptr;
  REQUIRE(hl7c_parse_plan_extractor_create(nullptr, -1, &e).code == HL7C_OK);
  REQUIRE(hl7c_batch_create_columns(cols, 2, &cb).code == HL7C_OK);
  CHECK(hl7c_parse_plan_extractor_bind(e, "OBX", 5, 0, 1).code == HL7C_OK);
  const hl7c_status st = hl7c_parse_plan_extractor_store(e, cb, kMsg, static_cast<int64_t>(sizeof kMsg - 1), nullptr, 0);
  CHECK(st.code == HL7C_E_BINDING);
  CHECK(st.position == -1);
  CHECK(hl7c_batch_row_count(cb) == 0);
  CHECK(hl7c_parse_plan_extractor_set_extras(e, 1).code == HL7C_OK);
  CHECK(hl7c_parse_plan_extractor_store(e, cb, kMsg, static_cast<int64_t>(sizeof kMsg - 1), nullptr, 0).code == HL7C_OK);
  CHECK(hl7c_batch_row_count(cb) == 1);
  hl7c_batch_free(cb);
  hl7c_parse_plan_extractor_free(e);
}

// frugal: verifies ISS-405
TEST_CASE("c abi extractor: HL7C_NO_EXTRAS stores into a batch without an extras column; a gap is HL7C_E_BINDING at the column", "[capi]") {
  const hl7c_column_spec cols[] = {{"v", HL7C_T_FLOAT32, HL7C_T_FLOAT32, 1}, {"pid", HL7C_T_STRING, HL7C_T_STRING, 1}};
  hl7c_parse_plan_extractor* e = nullptr;
  hl7c_batch* cb = nullptr;
  REQUIRE(hl7c_parse_plan_extractor_create(nullptr, -1, &e).code == HL7C_OK);
  REQUIRE(hl7c_batch_create_columns(cols, 2, &cb).code == HL7C_OK);
  CHECK(hl7c_parse_plan_extractor_bind(e, "OBX", 5, 0, 1).code == HL7C_OK);
  const int64_t n = static_cast<int64_t>(sizeof kMsg - 1);
  hl7c_status st = hl7c_parse_plan_extractor_store(e, cb, kMsg, n, nullptr, 0);   // set_extras never called
  CHECK(st.code == HL7C_E_BINDING);
  CHECK(st.position == -1);
  st = hl7c_parse_plan_extractor_set_extras(e, -2);
  CHECK(st.code == HL7C_E_RANGE);
  CHECK(st.position == -2);
  REQUIRE(hl7c_parse_plan_extractor_set_extras(e, HL7C_NO_EXTRAS).code == HL7C_OK);
  st = hl7c_parse_plan_extractor_store(e, cb, kMsg, n, nullptr, 0);   // column 1 is no item's
  CHECK(st.code == HL7C_E_BINDING);
  CHECK(st.position == 1);
  CHECK(hl7c_batch_row_count(cb) == 0);
  CHECK(hl7c_parse_plan_extractor_bind(e, "PID", 3, 1, 1).code == HL7C_OK);
  CHECK(hl7c_parse_plan_extractor_store(e, cb, kMsg, n, "OBX", 0).code == HL7C_OK);
  CHECK(hl7c_batch_row_count(cb) == 3);
  hl7c_span d{};
  REQUIRE(hl7c_column_data(cb, 0, -1, &d).code == HL7C_OK);
  CHECK(static_cast<const float*>(d.ptr)[0] == 72.5f);
  CHECK(extractor_counters(e)["extras"] == 0);
  hl7c_batch_free(cb);
  hl7c_parse_plan_extractor_free(e);
}

// frugal: verifies ISS-229
TEST_CASE("c abi extractor: a plan binding on a nullable string column is a whole-field text item (no longer null + extras)", "[capi]") {
  const hl7c_column_spec cols[] = {{"obx2", HL7C_T_STRING, HL7C_T_STRING, 1}, {"obx6", HL7C_T_STRING, HL7C_T_STRING, 1},
                                   {"ex", HL7C_T_EXTRAS, HL7C_T_EXTRAS, 0}};
  hl7c_parse_plan_extractor* e = nullptr;
  REQUIRE(hl7c_parse_plan_extractor_create(nullptr, -1, &e).code == HL7C_OK);
  CHECK(hl7c_parse_plan_extractor_bind(e, "OBX", 2, 0, 1).code == HL7C_OK);
  CHECK(hl7c_parse_plan_extractor_bind(e, "OBX", 6, 1, 1).code == HL7C_OK);
  CHECK(hl7c_parse_plan_extractor_set_extras(e, 2).code == HL7C_OK);
  hl7c_batch* b = nullptr;
  REQUIRE(hl7c_batch_create_columns(cols, 3, &b).code == HL7C_OK);
  const std::string t = "MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\rOBX|1|NM|X|7|5|bpm\r";
  REQUIRE(hl7c_parse_plan_extractor_store(e, b, t.data(), static_cast<int64_t>(t.size()), nullptr, 0).code == HL7C_OK);
  hl7c_span d{}, off{}, v{};
  REQUIRE(hl7c_column_data(b, 0, -1, &d).code == HL7C_OK);
  REQUIRE(hl7c_column_offsets(b, 0, -1, &off).code == HL7C_OK);
  REQUIRE(hl7c_column_validity(b, 0, &v).code == HL7C_OK);
  const auto* o = static_cast<const int64_t*>(off.ptr);
  CHECK((static_cast<const uint8_t*>(v.ptr)[0] & 1) == 1);
  CHECK(std::string(static_cast<const char*>(d.ptr), static_cast<size_t>(o[1] - o[0])) == "NM");
  REQUIRE(hl7c_column_validity(b, 1, &v).code == HL7C_OK);
  CHECK((static_cast<const uint8_t*>(v.ptr)[0] & 1) == 1);   // OBX-6 "bpm"
  // OBX-1, -3, -4, -5 are unbound: extras; the two text items are typed
  const std::map<std::string, int64_t> rp = extractor_counters(e);
  CHECK(rp.at("typed") == 2);
  CHECK(rp.at("extras") >= 1);
  hl7c_batch_free(b);
  hl7c_parse_plan_extractor_free(e);
}

namespace {
// MSH OBR(t1) OBX OBX OBR(t2) OBX: two OBR groups, synthetic
const std::string kTwoObr = "MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\rOBR|1|||P0|||20240103000000\r"
                            "OBX|1|NM|X||1\rOBX|2|NM|X||2\rOBR|2|||P1|||20240104000000\rOBX|1|NM|X||3\r";
std::string str_cell(const hl7c_batch* b, int32_t col, int64_t row) {
  hl7c_span d{}, off{};
  REQUIRE(hl7c_column_data(b, col, -1, &d).code == HL7C_OK);
  REQUIRE(hl7c_column_offsets(b, col, -1, &off).code == HL7C_OK);
  const auto* o = static_cast<const int64_t*>(off.ptr);
  return std::string(static_cast<const char*>(d.ptr) + o[row], static_cast<size_t>(o[row + 1] - o[row]));
}
}  // namespace

// frugal: verifies ISS-440
TEST_CASE("c abi extractor: row segment OBX takes a bound OBR field from each row's own OBR, not the first OBR", "[capi]") {
  const hl7c_column_spec cols[] = {{"obr7", HL7C_T_STRING, HL7C_T_STRING, 1}, {"v", HL7C_T_FLOAT32, HL7C_T_FLOAT32, 1},
                                   {"ex", HL7C_T_EXTRAS, HL7C_T_EXTRAS, 0}};
  hl7c_parse_plan_extractor* e = nullptr;
  REQUIRE(hl7c_parse_plan_extractor_create(nullptr, -1, &e).code == HL7C_OK);
  CHECK(hl7c_parse_plan_extractor_bind(e, "OBR", 7, 0, 1).code == HL7C_OK);
  CHECK(hl7c_parse_plan_extractor_bind(e, "OBX", 5, 1, 1).code == HL7C_OK);
  CHECK(hl7c_parse_plan_extractor_set_extras(e, 2).code == HL7C_OK);
  hl7c_batch* b = nullptr;
  REQUIRE(hl7c_batch_create_columns(cols, 3, &b).code == HL7C_OK);
  REQUIRE(hl7c_parse_plan_extractor_store(e, b, kTwoObr.data(), static_cast<int64_t>(kTwoObr.size()), "OBX", 0).code == HL7C_OK);
  REQUIRE(hl7c_batch_row_count(b) == 3);
  CHECK(str_cell(b, 0, 0) == "20240103000000");
  CHECK(str_cell(b, 0, 1) == "20240103000000");
  CHECK(str_cell(b, 0, 2) == "20240104000000");
  CHECK(extractor_counters(e).at("typed") == 2 + 3);   // OBR-7 once per OBR, OBX-5 per row
  hl7c_batch_free(b);
  hl7c_parse_plan_extractor_free(e);
}

// frugal: verifies ISS-442
TEST_CASE("c abi extractor: row segment OBX takes NTE-3 from each row's own NTE; later NTEs in that row's extras", "[capi]") {
  // MSH OBR OBX NTE NTE OBX NTE: synthetic
  const std::string t = "MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\rOBR|1|||P0\rOBX|1|NM|X||1\rNTE|1||a\rNTE|2||b\r"
                        "OBX|2|NM|X||2\rNTE|1||c\r";
  const hl7c_column_spec cols[] = {{"n", HL7C_T_STRING, HL7C_T_STRING, 1}, {"v", HL7C_T_FLOAT32, HL7C_T_FLOAT32, 1},
                                   {"ex", HL7C_T_EXTRAS, HL7C_T_EXTRAS, 0}};
  hl7c_parse_plan_extractor* e = nullptr;
  REQUIRE(hl7c_parse_plan_extractor_create(nullptr, -1, &e).code == HL7C_OK);
  CHECK(hl7c_parse_plan_extractor_bind(e, "NTE", 3, 0, 1).code == HL7C_OK);
  CHECK(hl7c_parse_plan_extractor_bind(e, "OBX", 5, 1, 1).code == HL7C_OK);
  CHECK(hl7c_parse_plan_extractor_set_extras(e, 2).code == HL7C_OK);
  hl7c_batch* b = nullptr;
  REQUIRE(hl7c_batch_create_columns(cols, 3, &b).code == HL7C_OK);
  REQUIRE(hl7c_parse_plan_extractor_store(e, b, t.data(), static_cast<int64_t>(t.size()), "OBX", 0).code == HL7C_OK);
  REQUIRE(hl7c_batch_row_count(b) == 2);
  CHECK(str_cell(b, 0, 0) == "a");
  CHECK(str_cell(b, 0, 1) == "c");
  hl7c_span off{};
  REQUIRE(hl7c_column_offsets(b, 2, -1, &off).code == HL7C_OK);
  const auto* o = static_cast<const int64_t*>(off.ptr);
  CHECK(o[2] - o[1] == 3 + 1);   // row 1: OBX-1..3 and its NTE-1 (before ISS-442 the NTE-1 sat in row 0)
  hl7c_batch_free(b);
  hl7c_parse_plan_extractor_free(e);
}

// frugal: verifies ISS-441
TEST_CASE("c abi extractor: HL7C_NO_EXTRAS counts what an extras column would take whole (repeats of a used binding, unbound fields)", "[capi]") {
  const hl7c_column_spec cols[] = {{"v", HL7C_T_FLOAT32, HL7C_T_FLOAT32, 1}};
  const std::string t = "MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\rOBX|1|NM|X||1\rOBX|2|NM|X||2\rOBX|3|NM|X||3\r";
  const int64_t n = static_cast<int64_t>(t.size());
  std::int64_t undecoded[2] = {};
  for (const int mode : {0, 1}) {   // 0: an extras column (the reference), 1: HL7C_NO_EXTRAS
    hl7c_parse_plan_extractor* e = nullptr;
    REQUIRE(hl7c_parse_plan_extractor_create(nullptr, -1, &e).code == HL7C_OK);
    CHECK(hl7c_parse_plan_extractor_bind(e, "OBX", 5, 0, 1).code == HL7C_OK);
    const hl7c_column_spec xcols[] = {cols[0], {"ex", HL7C_T_EXTRAS, HL7C_T_EXTRAS, 0}};
    CHECK(hl7c_parse_plan_extractor_set_extras(e, mode ? HL7C_NO_EXTRAS : 1).code == HL7C_OK);
    hl7c_batch* b = nullptr;
    REQUIRE(hl7c_batch_create_columns(mode ? cols : xcols, mode ? 1 : 2, &b).code == HL7C_OK);
    REQUIRE(hl7c_parse_plan_extractor_store(e, b, t.data(), n, nullptr, 0).code == HL7C_OK);   // one row: OBX-5 of OBX 2, 3 not stored
    REQUIRE(hl7c_parse_plan_extractor_store(e, b, t.data(), n, "OBX", 0).code == HL7C_OK);    // a row per OBX
    const std::map<std::string, int64_t> c = extractor_counters(e);
    undecoded[mode] = c.at("undecoded");
    if (mode) CHECK(c.at("extras") == 0);
    hl7c_batch_free(b);
    hl7c_parse_plan_extractor_free(e);
  }
  CHECK(undecoded[1] == undecoded[0]);
  // store_message: MSH 3..12 (9 non-empty, MSH-1/2 included: 11), OBX-1..3 x3 (9), OBX-5 of OBX 2 and 3 (2); rows: 11 + 9
  CHECK(undecoded[1] == (11 + 9 + 2) + (11 + 9));
}

// frugal: verifies ISS-233
// frugal: verifies ISS-211
TEST_CASE("c abi extractor: NA 1^2^x^-4^5 into a list<float32> keeps 5 positions, NaN at index 2; \"\" is null, counted empty", "[capi]") {
  const hl7c_column_spec cols[] = {{"samples", HL7C_T_LIST, HL7C_T_FLOAT32, 0}, {"ex", HL7C_T_EXTRAS, HL7C_T_EXTRAS, 0}};
  hl7c_parse_plan_extractor* e = nullptr;
  REQUIRE(hl7c_parse_plan_extractor_create(nullptr, -1, &e).code == HL7C_OK);
  CHECK(hl7c_parse_plan_extractor_bind(e, "OBX", 5, 0, 1).code == HL7C_OK);
  CHECK(hl7c_parse_plan_extractor_set_extras(e, 1).code == HL7C_OK);
  hl7c_batch* b = nullptr;
  REQUIRE(hl7c_batch_create_columns(cols, 2, &b).code == HL7C_OK);
  const std::string t = "MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\rOBX|1|NA|X||1^2^x^-4^5\rOBX|2|NA|X||1^\"\"^3\r";
  REQUIRE(hl7c_parse_plan_extractor_store(e, b, t.data(), static_cast<int64_t>(t.size()), "OBX", 0).code == HL7C_OK);
  hl7c_span d{}, off{};
  REQUIRE(hl7c_column_offsets(b, 0, -1, &off).code == HL7C_OK);
  REQUIRE(hl7c_column_data(b, 0, 0, &d).code == HL7C_OK);
  const auto* o = static_cast<const int64_t*>(off.ptr);
  const auto* f = static_cast<const float*>(d.ptr);
  REQUIRE(o[1] - o[0] == 5);
  CHECK((f[0] == 1.0f && f[1] == 2.0f && f[3] == -4.0f && f[4] == 5.0f));
  CHECK(f[2] != f[2]);   // NaN
  REQUIRE(o[2] - o[1] == 3);
  CHECK(f[o[1] + 1] != f[o[1] + 1]);
  int64_t bad = -1, empty = -1;
  const char* name = nullptr;
  int64_t v = 0;
  for (int32_t i = 0; hl7c_parse_plan_extractor_counter(e, i, &name, &v).code == HL7C_OK; ++i) {
    if (std::string(name) == "numbers.bad") bad = v;
    if (std::string(name) == "numbers.empty") empty = v;
  }
  CHECK(bad == 1);
  CHECK(empty == 1);
  hl7c_batch_free(b);
  hl7c_parse_plan_extractor_free(e);
}

namespace {
// every top-level column's validity, data and offsets bytes (logical lengths) of a taken batch
std::string spans_of(const hl7c_batch* b) {
  std::string s;
  for (int32_t c = 0; c < hl7c_batch_column_count(b); ++c) {
    hl7c_span sp{};
    for (int k = 0; k < 3; ++k) {
      const hl7c_status st = k == 0 ? hl7c_column_validity(b, c, &sp) : k == 1 ? hl7c_column_data(b, c, -1, &sp)
                                                                                : hl7c_column_offsets(b, c, -1, &sp);
      s += std::to_string(st.code) + ":";
      if (st.code == HL7C_OK && sp.ptr) s.append(static_cast<const char*>(sp.ptr), static_cast<std::size_t>(sp.len * sp.elem_size));
      s += "|";
    }
  }
  return s;
}
std::string spans_of(const Taken& t) {
  std::string s;
  for (const hl7c_batch* b : t.b) s += spans_of(b) + "#";
  return s;
}
}  // namespace

// frugal: verifies ISS-237
TEST_CASE("c abi: freed batches are reused; kept batches stay equal; free after the session and on another thread", "[capi][bed][iss237]") {
  hl7c_site* p = load_emory();
  hl7c_session* s = nullptr;
  REQUIRE(hl7c_session_create(p, nullptr, 0, 0, &s).code == HL7C_OK);
  const std::string corpus = fixture_text("corpus_lf.hl7");
  hl7c_outcome o;
  std::vector<int64_t> off, len;
  const int64_t nmsg = core_split(corpus, off, len);
  REQUIRE(nmsg == 5);
  auto add_all = [&] {
    hl7c_session_reset_adt_state(s);   // frugal: verifies ISS-479  each pass from no ADT state: the same visit_to_bed rows
    for (std::size_t i = 0; i < 5; ++i)
      REQUIRE(hl7c_session_add(s, corpus.data() + off[i], len[i], off[i], &o).code == HL7C_OK);
  };
  add_all();
  Taken kept;
  take_all(s, kept);
  const std::string want = spans_of(kept);
  for (int i = 0; i < 5; ++i) {   // take, free: the freed columns come back to later takes
    add_all();
    Taken t;
    take_all(s, t);
    CHECK(spans_of(t) == want);
  }
  CHECK(spans_of(kept) == want);
  add_all();
  auto* late = new Taken;
  take_all(s, *late);
  Taken other;
  add_all();
  take_all(s, other);
  std::thread th([&other] {   // freed on another thread while the session takes (TSan)
    for (hl7c_batch* x : other.b) hl7c_batch_free(x);
    other.b.clear();
  });
  for (int i = 0; i < 3; ++i) {
    add_all();
    Taken t;
    take_all(s, t);
    CHECK(spans_of(t) == want);
  }
  th.join();
  hl7c_session_free(s);            // batches outlive the session (ASan: no use after free)
  CHECK(spans_of(*late) == want);
  delete late;
  hl7c_site_free(p);
}

// ---- ABI 7: the site (multi-output) extractor (ISS-358) ----
namespace {

// the messages of the equality tests: the corpus, an unparsable one, an unknown kind, an ORU without PID
std::vector<std::pair<std::string, int64_t>> site_messages() {
  const std::string corpus = fixture_text("corpus_lf.hl7");
  std::vector<int64_t> off, len;
  const int64_t n = std::min<int64_t>(core_split(corpus, off, len), 8);
  std::vector<std::pair<std::string, int64_t>> out;
  for (int64_t i = 0; i < n; ++i) out.emplace_back(corpus.substr(static_cast<std::size_t>(off[static_cast<std::size_t>(i)]),
                                                                 static_cast<std::size_t>(len[static_cast<std::size_t>(i)])), off[static_cast<std::size_t>(i)]);
  out.emplace_back("XYZ|nope", 1000);
  out.emplace_back("MSH|^~\\&|A|F|R|R|20240102030405-0500||ORM^O01|C2|P|2.6\rPV1|1|I|EUH-4TN-T434\r"
                   "OBR|1||X|182777000^monitoring of patient^SCT\rOBX|1|NM|1^HR^MDC||72\r", 1100);
  out.emplace_back("MSH|^~\\&|A|F|R|R|20240102030405-0500||ORU^R01|C3|P|2.6\rPV1|1|I|EUH-4TN-T434\r"
                   "OBR|1||X|182777000^monitoring of patient^SCT\rOBX|1|NM|1^HR^MDC||72\r", 1200);
  return out;
}

// every counter "name=value" of a site extractor (hl7c_parse_plan_extractor_counter) or of a session, in order
std::string counters_of(const hl7c_parse_plan_extractor* e) {
  std::string s;
  for (int32_t i = 0;; ++i) {
    const char* n = nullptr;
    int64_t v = 0;
    const hl7c_status st = hl7c_parse_plan_extractor_counter(e, i, &n, &v);
    if (st.code == HL7C_E_RANGE) break;
    REQUIRE(st.code == HL7C_OK);
    s += std::string(n) + "=" + std::to_string(v) + ";";
  }
  return s;
}
std::string counters_of(const hl7c_session* e) {
  std::string s;
  for (int32_t i = 0;; ++i) {
    const char* n = nullptr;
    int64_t v = 0;
    const hl7c_status st = hl7c_session_counter(e, i, &n, &v);
    if (st.code == HL7C_E_RANGE) break;
    REQUIRE(st.code == HL7C_OK);
    s += std::string(n) + "=" + std::to_string(v) + ";";
  }
  return s;
}

// A session fed the messages and its taken batches, for comparison
struct SessionRun {
  hl7c_session* s = nullptr;
  Taken t;
  std::vector<hl7c_outcome> o;
  std::vector<std::string> kinds, ctrl;
  SessionRun(const hl7c_site* p, const std::vector<std::pair<std::string, int64_t>>& msgs, const char* const* bed = nullptr,
             int32_t nbed = 0, int32_t flags = 0) {
    REQUIRE(hl7c_session_create(p, bed, nbed, flags, &s).code == HL7C_OK);
    for (const auto& m : msgs) {
      hl7c_outcome oc;
      REQUIRE(hl7c_session_add(s, m.first.data(), static_cast<int64_t>(m.first.size()), m.second, &oc).code == HL7C_OK);
      kinds.emplace_back(oc.kind, static_cast<std::size_t>(oc.kind_len));
      ctrl.emplace_back(oc.control_id, static_cast<std::size_t>(oc.control_id_len));
      o.push_back(oc);
    }
    take_all(s, t);
  }
  ~SessionRun() { hl7c_session_free(s); }
};

}  // namespace

// frugal: verifies ISS-358
TEST_CASE("c abi 7: site extractor over every output equals a session (batches, outcomes, counters)", "[capi][bed][iss358]") {
  hl7c_site* p = load_emory();
  const auto msgs = site_messages();
  SessionRun ref(p, msgs);
  hl7c_parse_plan_extractor* e = nullptr;
  REQUIRE(hl7c_parse_plan_extractor_open(p, nullptr, 0, &e).code == HL7C_OK);
  hl7c_site_free(p);   // the extractor holds its own reference
  const int32_t n = hl7c_parse_plan_extractor_output_count(e);
  REQUIRE(n == static_cast<int32_t>(ref.t.b.size()));
  const int32_t nb = n - HL7C_SESSION_TAKE_FIXED;
  for (int32_t i = 0; i < n; ++i) {   // names: the bed kinds, then the HL7C_ENUM_TAKE names
    const char* name = nullptr;
    REQUIRE(hl7c_parse_plan_extractor_output_name(e, i, &name).code == HL7C_OK);
    if (i < nb) {
      const char* bk = nullptr;
      REQUIRE(hl7c_session_bed_kind(ref.s, i, &bk).code == HL7C_OK);
      CHECK(std::string(name) == bk);
    } else {
      CHECK(std::string(name) == hl7c_enum_name(HL7C_ENUM_TAKE, static_cast<uint32_t>(i - nb)));
    }
  }
  Taken mine;   // one batch per output, of the output's record (the session's batch kinds)
  for (int32_t i = 0; i < n; ++i) {
    hl7c_batch* b = nullptr;
    int32_t rec = -1;
    if (i < nb) {
      const char* name = nullptr;
      hl7c_parse_plan_extractor_output_name(e, i, &name);
      rec = std::string(name) == "vitals" ? HL7C_RECORD_NUMERIC_SAMPLE : std::string(name) == "alarm" ? HL7C_RECORD_ALARM : HL7C_RECORD_WAVEFORM_SEGMENT;
    } else {
      rec = i - nb == 0 ? HL7C_RECORD_ADT_EVENT : i - nb == 1 ? HL7C_RECORD_VISIT_TO_BED : i - nb == 2 ? HL7C_RECORD_MESSAGE_UNROUTED : HL7C_RECORD_MESSAGE_ERROR;
    }
    REQUIRE(hl7c_batch_create(rec, &b).code == HL7C_OK);
    mine.b.push_back(b);
  }
  for (std::size_t m = 0; m < msgs.size(); ++m) {
    hl7c_outcome oc;
    REQUIRE(hl7c_parse_plan_extractor_store_outputs(e, msgs[m].first.data(), static_cast<int64_t>(msgs[m].first.size()), msgs[m].second,
                                                    mine.b.data(), &oc).code == HL7C_OK);
    CHECK(std::string(oc.kind, static_cast<std::size_t>(oc.kind_len)) == ref.kinds[m]);
    CHECK(std::string(oc.control_id, static_cast<std::size_t>(oc.control_id_len)) == ref.ctrl[m]);
    CHECK((oc.error == ref.o[m].error && oc.rows == ref.o[m].rows && oc.visit_to_bed == ref.o[m].visit_to_bed));
    for (int w = 0; w < HL7C_WARN_COUNT; ++w) CHECK(oc.warn[w] == ref.o[m].warn[w]);
  }
  CHECK(spans_of(mine) == spans_of(ref.t));
  CHECK(counters_of(e) == counters_of(ref.s));
  CHECK(hl7c_parse_plan_extractor_reset_stream(e).code == HL7C_OK);
  hl7c_parse_plan_extractor_reset_report(e);
  CHECK(counters_of(e) != counters_of(ref.s));
  CHECK(hl7c_parse_plan_extractor_set_debug_log(e, nullptr, nullptr).code == HL7C_OK);
  hl7c_parse_plan_extractor_free(e);
  hl7c_parse_plan_extractor_free(nullptr);
}

// frugal: verifies ISS-358
TEST_CASE("c abi 7: site extractor with some outputs, in the caller's order, emits those and nothing else", "[capi][bed][iss358]") {
  hl7c_site* p = load_emory();
  const auto msgs = site_messages();
  const char* vitals_only[] = {"vitals"};   // the session the first extractor below matches: no other bed kind, no adt_event
  SessionRun ref(p, msgs, vitals_only, 1, HL7C_SESSION_NO_ADT);
  const int32_t nb = hl7c_session_bed_count(ref.s);
  auto ref_of = [&](const char* name) -> const hl7c_batch* {
    for (int32_t i = 0; i < nb; ++i) {
      const char* bk = nullptr;
      hl7c_session_bed_kind(ref.s, i, &bk);
      if (std::string(bk) == name) return ref.t.b[static_cast<std::size_t>(i)];
    }
    for (uint32_t k = 0; k < HL7C_SESSION_TAKE_FIXED; ++k)
      if (std::string(hl7c_enum_name(HL7C_ENUM_TAKE, k)) == name) return ref.t.b[static_cast<std::size_t>(nb) + k];
    return nullptr;
  };
  const char* want[] = {"visit_to_bed", "vitals", "message_error"};   // not the profile order; no adt_event, no unrouted
  hl7c_parse_plan_extractor* e = nullptr;
  REQUIRE(hl7c_parse_plan_extractor_open(p, want, 3, &e).code == HL7C_OK);
  REQUIRE(hl7c_parse_plan_extractor_output_count(e) == 3);
  Taken mine;
  const int32_t recs[] = {HL7C_RECORD_VISIT_TO_BED, HL7C_RECORD_NUMERIC_SAMPLE, HL7C_RECORD_MESSAGE_ERROR};
  for (int i = 0; i < 3; ++i) {
    const char* name = nullptr;
    REQUIRE(hl7c_parse_plan_extractor_output_name(e, i, &name).code == HL7C_OK);
    CHECK(std::string(name) == want[i]);
    hl7c_batch* b = nullptr;
    REQUIRE(hl7c_batch_create(recs[i], &b).code == HL7C_OK);
    mine.b.push_back(b);
  }
  for (const auto& m : msgs)
    REQUIRE(hl7c_parse_plan_extractor_store_outputs(e, m.first.data(), static_cast<int64_t>(m.first.size()), m.second, mine.b.data(),
                                                    nullptr).code == HL7C_OK);
  for (int i = 0; i < 3; ++i) CHECK(spans_of(mine.b[static_cast<std::size_t>(i)]) == spans_of(ref_of(want[i])));
  CHECK(counters_of(e) == counters_of(ref.s));   // an output left out is still counted
  hl7c_parse_plan_extractor_free(e);

  const char* none_bed[] = {"adt_event"};   // no bed kind named: none emitted
  REQUIRE(hl7c_parse_plan_extractor_open(p, none_bed, 1, &e).code == HL7C_OK);
  hl7c_batch* ab = nullptr;
  REQUIRE(hl7c_batch_create(HL7C_RECORD_ADT_EVENT, &ab).code == HL7C_OK);
  for (const auto& m : msgs)
    REQUIRE(hl7c_parse_plan_extractor_store_outputs(e, m.first.data(), static_cast<int64_t>(m.first.size()), m.second, &ab, nullptr).code ==
            HL7C_OK);
  SessionRun adt_ref(p, msgs, nullptr, 0, HL7C_SESSION_NO_VISIT_TO_BED);
  CHECK(spans_of(ab) == spans_of(adt_ref.t.b[static_cast<std::size_t>(hl7c_session_bed_count(adt_ref.s))]));   // adt_event follows the beds
  hl7c_batch_free(ab);
  hl7c_parse_plan_extractor_free(e);
  hl7c_site_free(p);
}

// frugal: verifies ISS-358
// frugal: verifies ISS-368
TEST_CASE("c abi 7: site extractor errors and the two modes refuse each other's calls", "[capi][bed][iss358]") {
  hl7c_site* p = load_emory();
  hl7c_parse_plan_extractor* e = nullptr;
  CHECK((hl7c_parse_plan_extractor_open(p, nullptr, 0, nullptr).code == HL7C_E_ARG));
  CHECK((hl7c_parse_plan_extractor_open(nullptr, nullptr, 0, &e).code == HL7C_E_ARG && e == nullptr));
  CHECK((hl7c_parse_plan_extractor_open(p, nullptr, 2, &e).code == HL7C_E_ARG && e == nullptr));
  CHECK((hl7c_parse_plan_extractor_open(p, nullptr, -1, &e).code == HL7C_E_ARG));
  const char* unknown[] = {"vitals", "nope"};
  hl7c_status st = hl7c_parse_plan_extractor_open(p, unknown, 2, &e);
  CHECK((st.code == HL7C_E_RANGE && st.position == 1 && e == nullptr));
  const char* twice[] = {"vitals", "alarm", "vitals"};
  st = hl7c_parse_plan_extractor_open(p, twice, 3, &e);
  CHECK((st.code == HL7C_E_RANGE && st.position == 2));
  const char* adt_kind[] = {"adt"};   // the profile's adt kind is not an output name: adt_event is
  CHECK((hl7c_parse_plan_extractor_open(p, adt_kind, 1, &e).code == HL7C_E_RANGE));
  const char* nulled[] = {"vitals", nullptr};
  CHECK((hl7c_parse_plan_extractor_open(p, nulled, 2, &e).code == HL7C_E_ARG));

  const char* two[] = {"vitals", "message_error"};
  REQUIRE(hl7c_parse_plan_extractor_open(p, two, 2, &e).code == HL7C_OK);
  const char* nm = nullptr;
  st = hl7c_parse_plan_extractor_output_name(e, 2, &nm);
  CHECK((st.code == HL7C_E_RANGE && st.position == 2 && nm == nullptr));
  CHECK(hl7c_parse_plan_extractor_output_name(e, -1, &nm).code == HL7C_E_RANGE);
  CHECK(hl7c_parse_plan_extractor_output_name(e, 0, nullptr).code == HL7C_E_ARG);
  // plan-mode calls on a site extractor
  hl7c_batch* b[2] = {nullptr, nullptr};
  REQUIRE(hl7c_batch_create(HL7C_RECORD_NUMERIC_SAMPLE, &b[0]).code == HL7C_OK);
  REQUIRE(hl7c_batch_create(HL7C_RECORD_MESSAGE_ERROR, &b[1]).code == HL7C_OK);
  CHECK(hl7c_parse_plan_extractor_bind(e, "OBX", 5, 0, 1).code == HL7C_E_ARG);
  CHECK(hl7c_parse_plan_extractor_bind_kind(e, HL7C_ITEM_ROW_ORDINAL, 0, 1).code == HL7C_E_ARG);
  CHECK(hl7c_parse_plan_extractor_set_dictionaries(e, 1).code == HL7C_E_ARG);
  const char* tx = nullptr;
  int64_t tl = 0;
  CHECK(hl7c_parse_plan_extractor_dictionary_text(e, HL7C_ITEM_DICT_OBX3, 0, &tx, &tl).code == HL7C_E_ARG);
  CHECK(hl7c_parse_plan_extractor_set_extras(e, 0).code == HL7C_E_ARG);
  CHECK(hl7c_parse_plan_extractor_store(e, b[0], "MSH|", 4, nullptr, 0).code == HL7C_E_ARG);
  hl7c_parse_plan_extractor_clear_dictionaries(e);   // a no-op on a site extractor
  // store_outputs arguments
  const std::string v = fixture_text("vitals.hl7");
  const int64_t vl = static_cast<int64_t>(v.size());
  CHECK(hl7c_parse_plan_extractor_store_outputs(nullptr, v.data(), vl, 0, b, nullptr).code == HL7C_E_ARG);
  CHECK((hl7c_parse_plan_extractor_store_outputs(e, nullptr, vl, 0, b, nullptr).position == 1));
  CHECK((hl7c_parse_plan_extractor_store_outputs(e, v.data(), -1, 0, b, nullptr).code == HL7C_E_ARG));
  CHECK((hl7c_parse_plan_extractor_store_outputs(e, v.data(), vl, 0, nullptr, nullptr).code == HL7C_E_ARG));
  hl7c_batch* swapped[2] = {b[1], b[0]};   // not the outputs' records
  st = hl7c_parse_plan_extractor_store_outputs(e, v.data(), vl, 0, swapped, nullptr);
  CHECK((st.code == HL7C_E_ARG && st.position == 4));
  hl7c_batch* holed[2] = {b[0], nullptr};
  CHECK(hl7c_parse_plan_extractor_store_outputs(e, v.data(), vl, 0, holed, nullptr).code == HL7C_E_ARG);
  hl7c_batch* same[2] = {b[0], b[0]};
  CHECK(hl7c_parse_plan_extractor_store_outputs(e, v.data(), vl, 0, same, nullptr).code == HL7C_E_ARG);
  CHECK((hl7c_batch_row_count(b[0]) == 0 && hl7c_batch_row_count(b[1]) == 0));   // nothing stored by the refused calls
  hl7c_outcome oc;
  CHECK(hl7c_parse_plan_extractor_store_outputs(e, v.data(), vl, 0, b, &oc).code == HL7C_OK);
  CHECK((oc.error == HL7C_SESSION_OK && hl7c_batch_row_count(b[0]) == 2));
  hl7c_batch_free(b[0]);
  hl7c_batch_free(b[1]);
  hl7c_parse_plan_extractor_free(e);

  // site calls on a plan extractor
  hl7c_parse_plan_extractor* pe = nullptr;
  REQUIRE(hl7c_parse_plan_extractor_create(nullptr, -1, &pe).code == HL7C_OK);
  CHECK(hl7c_parse_plan_extractor_output_count(pe) == 0);
  CHECK(hl7c_parse_plan_extractor_output_count(nullptr) == 0);
  CHECK(hl7c_parse_plan_extractor_output_name(pe, 0, &nm).code == HL7C_E_ARG);
  hl7c_batch* pb = nullptr;
  REQUIRE(hl7c_batch_create(HL7C_RECORD_NUMERIC_SAMPLE, &pb).code == HL7C_OK);
  CHECK(hl7c_parse_plan_extractor_store_outputs(pe, v.data(), vl, 0, &pb, nullptr).code == HL7C_E_ARG);
  CHECK(hl7c_parse_plan_extractor_reset_stream(pe).code == HL7C_E_ARG);
  CHECK(hl7c_parse_plan_extractor_reset_stream(nullptr).code == HL7C_E_ARG);
  CHECK(hl7c_parse_plan_extractor_reset_adt_state(pe).code == HL7C_E_ARG);   // frugal: verifies ISS-532  a plan extractor: no site
  CHECK(hl7c_parse_plan_extractor_reset_adt_state(nullptr).code == HL7C_E_ARG);
  hl7c_batch_free(pb);
  hl7c_parse_plan_extractor_free(pe);
  // the renamed error code and enum group (ISS-368)
  CHECK(hl7c_parse_plan_extractor_create("{", -1, &pe).code == HL7C_E_SITE);
  CHECK(std::string(hl7c_enum_name(HL7C_ENUM_SITE_ERROR, 0)) == "ok");
  hl7c_site_free(p);
}

namespace {
// an ADT^A01 of patient `mrn` into bed T434 at 2024-01-02 <hh>:00 -05:00
std::string capi_a01(const std::string& mrn, const std::string& hh) {
  return "MSH|^~\\&|A|F|R|R|20240102" + hh + "0000-0500||ADT^A01|C" + hh + "|P|2.6\rEVN|A01|20240102" + hh + "0000-0500\rPID|1||" + mrn +
         "^^^^MR\rPV1|1|I|EUH-4TN-T434\r";
}
}  // namespace

// ISS-532 (review F-I11): a site extractor writes visit_to_bed from its ADT state; reset_adt_state clears it, reset_stream keeps it
// frugal: verifies ISS-532
TEST_CASE("c abi 9: a site extractor's reset_adt_state clears its ADT state; reset_stream keeps it", "[capi][bed][iss532]") {
  hl7c_site* p = load_emory();
  const char* want[] = {"visit_to_bed"};
  hl7c_parse_plan_extractor* e = nullptr;
  REQUIRE(hl7c_parse_plan_extractor_open(p, want, 1, &e).code == HL7C_OK);
  hl7c_batch* b = nullptr;
  REQUIRE(hl7c_batch_create(HL7C_RECORD_VISIT_TO_BED, &b).code == HL7C_OK);
  const auto rows = [&](const std::string& m) {
    hl7c_outcome oc;
    REQUIRE(hl7c_parse_plan_extractor_store_outputs(e, m.data(), static_cast<int64_t>(m.size()), 0, &b, &oc).code == HL7C_OK);
    return oc.visit_to_bed;
  };
  CHECK(rows(capi_a01("P1", "03")) == 1);
  CHECK(hl7c_parse_plan_extractor_reset_stream(e).code == HL7C_OK);
  CHECK(rows(capi_a01("P2", "04")) == 2);   // P1 displaced (kept across reset_stream), P2's start
  CHECK(hl7c_parse_plan_extractor_reset_adt_state(e).code == HL7C_OK);
  CHECK(rows(capi_a01("P3", "05")) == 1);   // no state: a start row only
  CHECK(hl7c_batch_row_count(b) == 4);
  hl7c_batch_free(b);
  hl7c_parse_plan_extractor_free(e);
  hl7c_site_free(p);
}

// ISS-531 (review F-I10): adt_state.aliases is the number of alias names (names that are not their patient's surviving one), not the
// number of name relinks
// frugal: verifies ISS-531
TEST_CASE("c abi: adt_state.aliases counts alias names after chained merges", "[capi][bed][iss531]") {
  hl7c_site* p = load_emory();
  hl7c_session* s = nullptr;
  REQUIRE(hl7c_session_create(p, nullptr, 0, 0, &s).code == HL7C_OK);
  const auto a40 = [](const std::string& prior, const std::string& survivor, const std::string& hh) {
    return "MSH|^~\\&|A|F|R|R|20240102" + hh + "0000-0500||ADT^A40|M" + hh + "|P|2.6\rEVN|A40|20240102" + hh + "0000-0500\rPID|1||" +
           survivor + "^^^^MR\rMRG|" + prior + "^^^^MR\r";
  };
  for (const std::string& m : {a40("A0", "A1", "04"), a40("A1", "A2", "05"), a40("A2", "A3", "06")})
    REQUIRE(hl7c_session_add(s, m.data(), static_cast<int64_t>(m.size()), 0, nullptr).code == HL7C_OK);
  CHECK(counter(s, "adt_state.aliases") == 3);   // A0, A1, A2 (the relinks of the group moved each time were 1 + 2 + 3)
  const std::string m = capi_a01("A0", "07");
  REQUIRE(hl7c_session_add(s, m.data(), static_cast<int64_t>(m.size()), 0, nullptr).code == HL7C_OK);
  CHECK(counter(s, "adt_state.aliases") == 3);
  CHECK(counter(s, "adt_state.placements") == 1);   // the open placements (ISS-531: was adt_state.patients)
  CHECK(counter(s, "adt_state.beds") == 1);         // frugal: verifies ISS-524  the bed gauge
  hl7c_session_free(s);
  hl7c_site_free(p);
}

// frugal: verifies REQ-077, ISS-432
TEST_CASE("c abi 8: message handle lifecycle, argument checks, parse errors and reuse", "[capi][message]") {
  CHECK(hl7c_message_create(nullptr).code == HL7C_E_ARG);
  hl7c_message_free(nullptr);
  CHECK(hl7c_message_segment_count(nullptr) == 0);
  CHECK(hl7c_message_error(nullptr) == 0);
  hl7c_message* m = nullptr;
  REQUIRE(hl7c_message_create(&m).code == HL7C_OK);
  REQUIRE(m != nullptr);
  CHECK(hl7c_message_segment_count(m) == 0);   // never parsed
  hl7c_span sp{};
  REQUIRE(hl7c_message_body(m, &sp).code == HL7C_OK);
  CHECK(sp.ptr == nullptr);
  const std::string text = "\xEF\xBB\xBFMSH|^~\\&|A|B\rPID|1||X1^^^H~Y2\rOBX|1|NM|X||72.5\r";
  const int64_t n = static_cast<int64_t>(text.size());
  hl7c_status st = hl7c_message_parse(nullptr, text.data(), n, 0);
  CHECK((st.code == HL7C_E_ARG && st.position == 0));
  st = hl7c_message_parse(m, nullptr, n, 0);
  CHECK((st.code == HL7C_E_ARG && st.position == 1));
  st = hl7c_message_parse(m, text.data(), -1, 0);
  CHECK((st.code == HL7C_E_ARG && st.position == 2));
  st = hl7c_message_parse(m, text.data(), n, 2);
  CHECK((st.code == HL7C_E_ARG && st.position == 3));
  REQUIRE(hl7c_message_parse(m, text.data(), n, 0).code == HL7C_OK);
  CHECK(hl7c_message_error(m) == 0);
  CHECK(hl7c_message_segment_count(m) == 3);
  REQUIRE(hl7c_message_body(m, &sp).code == HL7C_OK);
  CHECK(sp.ptr == text.data() + 3);   // the BOM stripped
  CHECK(sp.len == n - 3);
  CHECK(sp.elem_size == 1);
  REQUIRE(hl7c_message_segment_name(m, 1, &sp).code == HL7C_OK);
  CHECK(std::string(static_cast<const char*>(sp.ptr), static_cast<std::size_t>(sp.len)) == "PID");
  REQUIRE(hl7c_message_segment_name(m, 3, &sp).code == HL7C_OK);
  CHECK(sp.ptr == nullptr);
  REQUIRE(hl7c_message_segment_name(m, -1, &sp).code == HL7C_OK);
  CHECK(sp.ptr == nullptr);
  CHECK(hl7c_message_field_count(m, 0) == 4);
  CHECK(hl7c_message_field_count(m, 1) == 3);
  CHECK(hl7c_message_field_count(m, 9) == 0);
  CHECK(hl7c_message_field_count(m, -1) == 0);
  // get: values, absent vs empty, argument checks
  auto get = [&](int64_t sg, int32_t f, int32_t r, int32_t c, int32_t s) {
    hl7c_span g{};
    REQUIRE(hl7c_message_get(m, sg, f, r, c, s, &g).code == HL7C_OK);
    return g;
  };
  auto str = [](const hl7c_span& g) { return std::string(static_cast<const char*>(g.ptr), static_cast<std::size_t>(g.len)); };
  CHECK(str(get(1, 3, 2, 1, 0)) == "Y2");
  CHECK(str(get(1, 3, 1, 4, 0)) == "H");
  CHECK(str(get(0, 1, 0, 0, 0)) == "|");
  CHECK(str(get(0, 2, 0, 0, 0)) == "^~\\&");
  CHECK(get(0, 2, 2, 0, 0).ptr == nullptr);
  CHECK(str(get(2, 0, 0, 0, 0)) == "OBX|1|NM|X||72.5");
  const hl7c_span empty = get(2, 4, 0, 0, 0);
  CHECK((empty.ptr != nullptr && empty.len == 0));
  CHECK(get(2, 6, 0, 0, 0).ptr == nullptr);
  CHECK(get(-1, 1, 0, 0, 0).ptr == nullptr);
  CHECK(get(7, 1, 0, 0, 0).ptr == nullptr);
  st = hl7c_message_get(m, 0, 1, -3, 0, 0, &sp);
  CHECK((st.code == HL7C_E_RANGE && st.position == -3));
  CHECK(hl7c_message_get(m, 0, 1, 0, 0, 0, nullptr).code == HL7C_E_ARG);
  CHECK(hl7c_message_get(nullptr, 0, 1, 0, 0, 0, &sp).code == HL7C_E_ARG);
  // find_segment
  int64_t idx = 0;
  REQUIRE(hl7c_message_find_segment(m, "OBX", 0, &idx).code == HL7C_OK);
  CHECK(idx == 2);
  REQUIRE(hl7c_message_find_segment(m, "PID", 2, &idx).code == HL7C_OK);
  CHECK(idx == -1);
  REQUIRE(hl7c_message_find_segment(m, "MSH", 0, &idx).code == HL7C_OK);
  CHECK(idx == 0);
  REQUIRE(hl7c_message_find_segment(m, "OB", 0, &idx).code == HL7C_OK);
  CHECK(idx == -1);
  CHECK(hl7c_message_find_segment(m, "", 0, &idx).code == HL7C_E_ARG);
  CHECK(hl7c_message_find_segment(m, "TOOLONG", 0, &idx).code == HL7C_E_ARG);
  CHECK(hl7c_message_find_segment(m, nullptr, 0, &idx).code == HL7C_E_ARG);
  st = hl7c_message_find_segment(m, "OBX", -1, &idx);
  CHECK((st.code == HL7C_E_RANGE && st.position == -1));
  CHECK(hl7c_message_find_segment(m, "OBX", 0, nullptr).code == HL7C_E_ARG);
  // a failed parse: HL7C_E_PARSE at the byte offset, the code by name, the handle empty
  const std::string bad = "PID|1\r";
  st = hl7c_message_parse(m, bad.data(), static_cast<int64_t>(bad.size()), 0);
  CHECK(st.code == HL7C_E_PARSE);
  CHECK(std::string(hl7c_enum_name(HL7C_ENUM_PARSE_ERROR, static_cast<uint32_t>(hl7c_message_error(m)))) == "not_msh");
  CHECK(hl7c_message_segment_count(m) == 0);
  CHECK(get(0, 0, 0, 0, 0).ptr == nullptr);
  st = hl7c_message_parse(m, bad.data(), 0, 0);
  CHECK(st.code == HL7C_E_PARSE);
  CHECK(std::string(hl7c_enum_name(HL7C_ENUM_PARSE_ERROR, static_cast<uint32_t>(hl7c_message_error(m)))) == "empty");
  // reuse after a failure, with the no-escape-scan flag (has_rep true everywhere: same parts)
  REQUIRE(hl7c_message_parse(m, text.data(), n, HL7C_MESSAGE_NO_ESCAPE_SCAN).code == HL7C_OK);
  CHECK(hl7c_message_error(m) == 0);
  CHECK(str(get(1, 3, 2, 1, 0)) == "Y2");
  CHECK(get(2, 5, 2, 0, 0).ptr == nullptr);
  hl7c_message_free(m);
}

// frugal: verifies REQ-077, ISS-432
TEST_CASE("c abi 8: hl7c_message_get equals the C++ Message and field_part on every position of the fixtures", "[capi][message]") {
  hl7c_message* m = nullptr;
  REQUIRE(hl7c_message_create(&m).code == HL7C_OK);
  std::size_t compared = 0;
  for (const char* name : testutil::kFixtureFiles)
    for (const std::string& rec : testutil::fixture_records(name))
      for (const bool esc : {true, false}) {
        hl7core::Message cm;
        const bool good = hl7core::parse(rec, cm, hl7core::ParseOptions{esc}).ok();
        const hl7c_status st = hl7c_message_parse(m, rec.data(), static_cast<int64_t>(rec.size()), esc ? 0 : HL7C_MESSAGE_NO_ESCAPE_SCAN);
        REQUIRE((st.code == HL7C_OK) == good);
        if (!good) continue;
        REQUIRE(hl7c_message_segment_count(m) == static_cast<int64_t>(cm.segment_count()));
        for (std::size_t s = 0; s < cm.segment_count(); ++s) {
          REQUIRE(hl7c_message_field_count(m, static_cast<int64_t>(s)) == static_cast<int32_t>(cm.field_count(s)));
          const int32_t nf = static_cast<int32_t>(cm.field_count(s)) + 1;
          for (int32_t f = 0; f <= nf; ++f)
            for (int32_t r = 0; r <= 3; ++r)
              for (int32_t c = 0; c <= 4; ++c)
                for (int32_t u = 0; u <= 2; ++u) {
                  hl7c_span g{};
                  REQUIRE(hl7c_message_get(m, static_cast<int64_t>(s), f, r, c, u, &g).code == HL7C_OK);
                  const std::string_view want = hl7core::field_part(cm, s, static_cast<std::size_t>(f), static_cast<std::size_t>(r),
                                                                    static_cast<std::size_t>(c), static_cast<std::size_t>(u));
                  REQUIRE(g.ptr == static_cast<const void*>(want.data()));
                  REQUIRE(g.len == static_cast<int64_t>(want.size()));
                  ++compared;
                }
        }
      }
  CHECK(compared > 1000);
  hl7c_message_free(m);
}

// frugal: verifies REQ-076, DES-058
TEST_CASE("c abi 8: hl7c_validate_message equals the C++ Validator: counts, bounded issues, truncation, argument checks", "[capi][validate]") {
  const std::string s = std::string(R"(MSH|^~\&|APP|FAC|APP2|FAC2|20240101120000||ADT^A01|MSG1|P|2.5.1)") +
                        "\rPV1|1|\rOBX|1|NM|3^N||a||||||F\rOBX|2|NM|3^N||b||||||F\rOBX|3|NM|3^N||c||||||F\rOBX|4|NM|3^N||d||||||F";
  hl7core::Message cm;
  REQUIRE(hl7core::parse(s, cm).ok());
  std::array<hl7core::ValidationIssue, 8> ref{};
  hl7core::ValidationReport rr;
  rr.issues = ref;
  hl7core::Validator().validate(cm, rr);
  REQUIRE(rr.total() == 5);

  hl7c_validator* v = nullptr;
  hl7c_message* m = nullptr;
  CHECK(hl7c_validate_create(nullptr).code == HL7C_E_ARG);
  REQUIRE(hl7c_validate_create(&v).code == HL7C_OK);
  REQUIRE(hl7c_message_create(&m).code == HL7C_OK);
  uint64_t counts[32] = {};
  hl7c_validate_issue issues[8] = {};
  int64_t kept = -1;
  hl7c_status st = hl7c_validate_message(v, m, counts, 0, nullptr, 0, &kept);   // never parsed
  CHECK((st.code == HL7C_E_ARG && st.position == 1));
  REQUIRE(hl7c_message_parse(m, s.data(), static_cast<int64_t>(s.size()), 0).code == HL7C_OK);
  // every issue, counts with extra slots
  const int32_t nc = static_cast<int32_t>(hl7core::kValidationCodeCount) + 3;
  REQUIRE(hl7c_validate_message(v, m, counts, nc, issues, 8, &kept).code == HL7C_OK);
  CHECK(kept == 5);
  for (int32_t c = 0; c < nc; ++c)
    CHECK(counts[c] == (static_cast<std::size_t>(c) < hl7core::kValidationCodeCount ? rr.counts[static_cast<std::size_t>(c)] : 0));
  for (int i = 0; i < 5; ++i) {
    CHECK(issues[i].segment == ref[static_cast<std::size_t>(i)].segment);
    CHECK(issues[i].offset == ref[static_cast<std::size_t>(i)].offset);
    CHECK(issues[i].field == ref[static_cast<std::size_t>(i)].field);
    CHECK(issues[i].code == ref[static_cast<std::size_t>(i)].code);
  }
  // bounded: two issues kept, counts unchanged (truncated: sum of counts > kept)
  std::fill(std::begin(counts), std::end(counts), 0);
  REQUIRE(hl7c_validate_message(v, m, counts, nc, issues, 2, &kept).code == HL7C_OK);
  CHECK(kept == 2);
  uint64_t sum = 0;
  for (int32_t c = 0; c < nc; ++c) sum += counts[c];
  CHECK(sum == 5);
  // counts only; fewer count slots than codes; kept NULL
  REQUIRE(hl7c_validate_message(v, m, nullptr, 0, nullptr, 0, nullptr).code == HL7C_OK);
  REQUIRE(hl7c_validate_message(v, m, counts, 1, nullptr, 0, &kept).code == HL7C_OK);
  CHECK(kept == 0);
  // argument checks
  st = hl7c_validate_message(nullptr, m, nullptr, 0, nullptr, 0, nullptr);
  CHECK((st.code == HL7C_E_ARG && st.position == 0));
  st = hl7c_validate_message(v, nullptr, nullptr, 0, nullptr, 0, nullptr);
  CHECK((st.code == HL7C_E_ARG && st.position == 1));
  st = hl7c_validate_message(v, m, nullptr, 2, nullptr, 0, nullptr);
  CHECK((st.code == HL7C_E_ARG && st.position == 2));
  st = hl7c_validate_message(v, m, counts, -1, nullptr, 0, nullptr);
  CHECK((st.code == HL7C_E_ARG && st.position == 3));
  st = hl7c_validate_message(v, m, nullptr, 0, nullptr, 3, nullptr);
  CHECK((st.code == HL7C_E_ARG && st.position == 4));
  st = hl7c_validate_message(v, m, nullptr, 0, issues, -1, nullptr);
  CHECK((st.code == HL7C_E_ARG && st.position == 4));
  // a failed parse empties the handle: validate refuses it
  REQUIRE(hl7c_message_parse(m, "PID|1", 5, 0).code == HL7C_E_PARSE);
  st = hl7c_validate_message(v, m, counts, nc, issues, 8, &kept);
  CHECK((st.code == HL7C_E_ARG && st.position == 1));
  // severity and names
  for (int32_t c = 0; c < static_cast<int32_t>(hl7core::kValidationCodeCount); ++c) {
    CHECK(hl7c_validate_severity(c) == static_cast<int32_t>(hl7core::validation_severity(static_cast<std::uint8_t>(c))));
    CHECK(std::string(hl7c_enum_name(HL7C_ENUM_VALIDATE, static_cast<uint32_t>(c))) ==
          hl7core::validation_code_name(static_cast<std::uint8_t>(c)));
  }
  CHECK(hl7c_validate_severity(1) == HL7C_VALIDATE_WARNING);   // version_substituted
  CHECK(hl7c_validate_severity(0) == HL7C_VALIDATE_ERROR);
  CHECK(hl7c_validate_severity(-1) == -1);
  CHECK(hl7c_validate_severity(static_cast<int32_t>(hl7core::kValidationCodeCount)) == -1);
  CHECK(std::string(hl7c_enum_name(HL7C_ENUM_VALIDATE, 14)) == "bad_cq");
  CHECK(hl7c_enum_name(HL7C_ENUM_VALIDATE, static_cast<uint32_t>(hl7core::kValidationCodeCount)) == nullptr);
  hl7c_message_free(m);
  hl7c_validate_free(v);
  hl7c_validate_free(nullptr);
}

// frugal: verifies ISS-436
TEST_CASE("c abi: concurrent hl7c_message_find_segment on one parsed 600-segment message (absent and present names)", "[capi][threads]") {
  std::string text = "MSH|^~\\&|A|B";
  for (int s = 1; s < 600; ++s) text += s % 2 ? "\rOBX|1|NM|X||72.5" : "\rNTE|ab";
  hl7c_message* m = nullptr;
  REQUIRE(hl7c_message_create(&m).code == HL7C_OK);
  REQUIRE(hl7c_message_parse(m, text.data(), static_cast<int64_t>(text.size()), 0).code == HL7C_OK);
  REQUIRE(hl7c_message_segment_count(m) == 600);
  std::atomic<int> bad{0};
  const auto work = [&] {
    for (int i = 0; i < 2000; ++i) {
      int64_t idx = 0;
      if (hl7c_message_find_segment(m, "PID", 0, &idx).code != HL7C_OK || idx != -1) ++bad;
      idx = 0;
      if (hl7c_message_find_segment(m, "NTE", 0, &idx).code != HL7C_OK || idx != 2) ++bad;
      idx = 0;
      if (hl7c_message_find_segment(m, "OBX", 598, &idx).code != HL7C_OK || idx != 599) ++bad;
    }
  };
  std::thread t1(work), t2(work);
  t1.join();
  t2.join();
  CHECK(bad.load() == 0);
  hl7c_message_free(m);
}
