#include <catch2/catch_test_macros.hpp>
#include <cstring>
#include <string>

#include <vector>

#include "hl7core/batch.hpp"
#include "hl7core/canonical.hpp"
#include "hl7core/extract.hpp"
#include "hl7core/hl7core_c.h"
#include "hl7core/profile.hpp"
#include "records.hpp"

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
  CHECK(hl7c_kind_count() == HL7C_KIND_COUNT);
  CHECK(std::string(hl7c_kind_name(0)) == "adt_event");
  CHECK(hl7c_kind_name(-1) == nullptr);
  CHECK(hl7c_kind_name(hl7c_kind_count()) == nullptr);
}

TEST_CASE("c abi: status codes carry positions, not text", "[capi]") {
  hl7c_batch* b = reinterpret_cast<hl7c_batch*>(0x1);  // must be reset on failure
  auto s = hl7c_fixture_batch(99, 1, &b);
  CHECK(s.code == HL7C_E_RANGE);
  CHECK(s.position == 99);
  CHECK(b == nullptr);
  CHECK(hl7c_batch_create(0, nullptr).code == HL7C_E_ARG);
  hl7c_batch_free(nullptr);  // no-op

  REQUIRE(hl7c_fixture_batch(0, 1, &b).code == HL7C_OK);
  CHECK(hl7c_batch_rows(b) > 0);
  hl7c_column_desc d;
  CHECK(hl7c_column_info(b, hl7c_batch_column_count(b), -1, &d).code == HL7C_E_RANGE);
  CHECK(hl7c_column_info(b, 0, 5, &d).code == HL7C_E_RANGE);
  CHECK(hl7c_column_info(b, 0, -1, nullptr).code == HL7C_E_ARG);
  CHECK(hl7c_column_info(nullptr, 0, -1, &d).code == HL7C_E_ARG);
  hl7c_span sp;
  CHECK(hl7c_column_data(b, -1, -1, &sp).position == -1);

  // extras is the last column: a list with 7 children
  REQUIRE(hl7c_column_info(b, hl7c_batch_column_count(b) - 1, -1, &d).code == HL7C_OK);
  CHECK(std::string(d.name) == "extras");
  CHECK(d.is_list == 1);
  CHECK(d.child_count == 7);
  hl7c_batch_free(b);
}

TEST_CASE("c abi: empty batch has valid offsets", "[capi]") {
  hl7c_batch* b = nullptr;
  REQUIRE(hl7c_batch_create(HL7C_KIND_ALARM, &b).code == HL7C_OK);
  CHECK(hl7c_batch_rows(b) == 0);
  hl7c_span sp;
  REQUIRE(hl7c_column_offsets(b, 2, -1, &sp).code == HL7C_OK);  // control_id: string, rows+1 == 1
  CHECK(sp.len == 1);
  hl7c_batch_free(b);
}

namespace {

using hl7core::Column;

bool same_bytes(const void* p, std::size_t n, const std::vector<std::uint8_t>& v) {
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
    CHECK(same_bytes(v.ptr, static_cast<std::size_t>(v.len), c.desc.nullable ? c.validity : std::vector<std::uint8_t>{}));
    for (std::size_t k = 0; k < c.children.size(); ++k) compare_col(cb, col, static_cast<int32_t>(k), c.children[k]);
  }
}

std::uint64_t fnv1a64(const std::string& t) {
  std::uint64_t h = 0xcbf29ce484222325ULL;
  for (const unsigned char c : t) { h ^= c; h *= 0x100000001b3ULL; }
  return h;
}

// Canonical digests of the extract output for kMsg; bindings/python/tests/test_extract.py holds the same values.
constexpr std::uint64_t kDigestMessage = 0xab3bfaf82ff44dd1ULL, kDigestRows = 0xb8f97c7059887f30ULL;

const char kMsg[] =
    "MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\rPID|1||123||N^M||19800203|F\r"
    "OBX|1|NM|X||72.5|bpm\rOBX|2|ST|X||hello\\F\\world||\rOBX|3|NM|Y||80|mg~x\rZXY|1|a^b|c~d\r";

}  // namespace

// frugal: verifies REQ-067
// frugal: verifies REQ-055
TEST_CASE("c abi extractor: store_message and store_rows equal the C++ PlanExtractor output", "[capi]") {
  using namespace hl7core;
  const hl7c_column_spec cols[] = {{"value", HL7C_T_FLOAT32, HL7C_T_FLOAT32, 1}, {"t", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, 1},
                                   {"p", HL7C_T_UINT8, HL7C_T_UINT8, 1}, {"z", HL7C_T_INT16, HL7C_T_INT16, 1},
                                   {"ex", HL7C_T_EXTRAS, HL7C_T_EXTRAS, 0}};
  hl7c_extractor* e = nullptr;
  REQUIRE(hl7c_extractor_create(nullptr, -1, &e).code == HL7C_OK);
  CHECK(hl7c_extractor_bind(e, "OBX", 5, 0, 1).code == HL7C_OK);
  CHECK(hl7c_extractor_bind(e, "MSH", 7, 1, 3).code == HL7C_OK);
  CHECK(hl7c_extractor_bind(e, "TOOLONG", 7, 1, 3).code == HL7C_E_ARG);
  CHECK(hl7c_extractor_set_extras(e, 4).code == HL7C_OK);

  // the C++ reference
  const LoadResult lr = load_profile(R"({"profile_format":1,"name":"c","tz":{"zone":"UTC"}})");
  REQUIRE(lr.ok());
  TimeParser tp(*lr.profile);
  EngineContext ctx(tp);
  PlanExtractor ex(ctx);
  PlanExtractor::StoreBinding sb;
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
      REQUIRE(hl7c_extractor_store_rows(e, cb, text.data(), static_cast<int64_t>(text.size()), "OBX").code == HL7C_OK);
      ex.store_rows(m, rb, sb, segment_tag("OBX"), rep);
    } else {
      REQUIRE(hl7c_extractor_store_message(e, cb, text.data(), static_cast<int64_t>(text.size())).code == HL7C_OK);
      ex.store_message(m, rb, sb, rep);
      rb.end_row();
    }
    REQUIRE(hl7c_batch_rows(cb) == rb.rows());
    CHECK(rb.rows() == (rows ? 3 : 1));
    std::string canon;
    write_canonical(rb, canon);
    CHECK(fnv1a64(canon) == (rows ? kDigestRows : kDigestMessage));
    for (int32_t c = 0; c < 5; ++c) compare_col(cb, c, -1, rb.column(static_cast<std::size_t>(c)));
    hl7c_report r;
    REQUIRE(hl7c_extractor_report(e, &r).code == HL7C_OK);
    CHECK(r.undecoded == static_cast<int64_t>(rep.undecoded));
    CHECK(r.bad == static_cast<int64_t>(rep.bad));
    CHECK(r.rounded == static_cast<int64_t>(rep.rounded));
    CHECK(r.too_wide == static_cast<int64_t>(rep.too_wide));
    CHECK(r.escaped_names == static_cast<int64_t>(rep.escaped_names));
    CHECK(r.undecoded > 0);
    CHECK(r.rows == rb.rows());
    hl7c_extractor_reset_report(e);
    hl7c_batch_free(cb);
  }

  // errors: uncovered column, bad message
  hl7c_batch* cb = nullptr;
  const hl7c_column_spec wide[] = {cols[0], cols[1], cols[2], cols[3], cols[4], {"extra_col", HL7C_T_FLOAT32, HL7C_T_FLOAT32, 1}};
  REQUIRE(hl7c_batch_create_columns(wide, 6, &cb).code == HL7C_OK);
  auto st = hl7c_extractor_store_message(e, cb, kMsg, static_cast<int64_t>(sizeof kMsg - 1));
  CHECK(st.code == HL7C_E_BINDING);
  CHECK(st.position == 5);
  hl7c_batch_free(cb);
  REQUIRE(hl7c_batch_create_columns(cols, 5, &cb).code == HL7C_OK);
  CHECK(hl7c_extractor_store_message(e, cb, "not hl7", 7).code == HL7C_E_PARSE);
  CHECK(hl7c_extractor_store_message(nullptr, cb, "x", 1).code == HL7C_E_ARG);
  CHECK(hl7c_batch_rows(cb) == 0);
  hl7c_batch_free(cb);
  hl7c_extractor_free(e);
  hl7c_extractor_free(nullptr);
  hl7c_extractor* bad = nullptr;
  CHECK(hl7c_extractor_create("{", -1, &bad).code == HL7C_E_PROFILE);
}

// frugal: verifies REQ-067
// frugal: verifies ISS-108
TEST_CASE("c abi extractor: partition key and dictionary kinds equal the C++ PlanExtractor output (dictionaries default off)", "[capi]") {
  using namespace hl7core;
  using K = PlanExtractor::StoreBinding;
  const hl7c_column_spec cols[] = {
      {"c76", HL7C_T_UINT8, HL7C_T_UINT8, 1}, {"r76", HL7C_T_STRING, HL7C_T_STRING, 1},
      {"c3", HL7C_T_UINT16, HL7C_T_UINT16, 1}, {"r3", HL7C_T_STRING, HL7C_T_STRING, 1},
      {"d_msh3", HL7C_T_UINT16, HL7C_T_UINT16, 1}, {"d_msh4", HL7C_T_UINT16, HL7C_T_UINT16, 1},
      {"d_obx3", HL7C_T_UINT16, HL7C_T_UINT16, 1}, {"d_obx6", HL7C_T_UINT16, HL7C_T_UINT16, 1},
      {"ex", HL7C_T_EXTRAS, HL7C_T_EXTRAS, 0}};
  std::vector<ColumnDesc> descs;
  for (const auto& c : cols) descs.push_back({c.name, static_cast<hl7c_type>(c.type), static_cast<hl7c_type>(c.elem_type), c.nullable != 0});

  hl7c_extractor* e = nullptr;
  REQUIRE(hl7c_extractor_create(nullptr, -1, &e).code == HL7C_OK);
  CHECK(hl7c_extractor_bind_kind(e, HL7C_ITEM_PARTITION_KEY, 0, 4).code == HL7C_OK);
  CHECK(hl7c_extractor_bind_kind(e, HL7C_ITEM_DICT_MSH3, 4, 1).code == HL7C_OK);
  CHECK(hl7c_extractor_bind_kind(e, HL7C_ITEM_DICT_MSH4, 5, 1).code == HL7C_OK);
  CHECK(hl7c_extractor_bind_kind(e, HL7C_ITEM_DICT_OBX3, 6, 1).code == HL7C_OK);
  CHECK(hl7c_extractor_bind_kind(e, HL7C_ITEM_DICT_OBX6, 7, 1).code == HL7C_OK);
  CHECK(hl7c_extractor_bind_kind(e, 0, 0, 1).code == HL7C_E_RANGE);
  CHECK(hl7c_extractor_bind_kind(e, HL7C_ITEM_PARTITION_KEY, 0, 3).code == HL7C_E_RANGE);
  CHECK(hl7c_extractor_bind_kind(e, HL7C_ITEM_DICT_OBX3, 0, 2).code == HL7C_E_RANGE);
  CHECK(hl7c_extractor_set_dictionaries(e, 16).code == HL7C_E_RANGE);
  CHECK(hl7c_extractor_set_extras(e, 8).code == HL7C_OK);

  const LoadResult lr = load_profile(R"({"profile_format":1,"name":"c","tz":{"zone":"UTC"}})");
  REQUIRE(lr.ok());
  TimeParser tp(*lr.profile);
  EngineContext ctx(tp);
  PlanExtractor ex(ctx);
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
      hl7c_extractor_clear_dictionaries(e);
      ex.clear_dictionaries();
      REQUIRE(hl7c_extractor_set_dictionaries(e, flags).code == HL7C_OK);
      ex.set_dictionaries({(flags & 1) != 0, (flags & 2) != 0, (flags & 4) != 0, (flags & 8) != 0});
      ex.begin(m);
      hl7c_batch* cb = nullptr;
      REQUIRE(hl7c_batch_create_columns(cols, 9, &cb).code == HL7C_OK);
      RecordBatch rb{std::span<const ColumnDesc>(descs)};
      BatchReport rep;
      if (rows) {
        REQUIRE(hl7c_extractor_store_rows(e, cb, text.data(), static_cast<int64_t>(text.size()), "OBX").code == HL7C_OK);
        ex.store_rows(m, rb, sb, segment_tag("OBX"), rep);
      } else {
        REQUIRE(hl7c_extractor_store_message(e, cb, text.data(), static_cast<int64_t>(text.size())).code == HL7C_OK);
        ex.store_message(m, rb, sb, rep);
        rb.end_row();
      }
      REQUIRE(hl7c_batch_rows(cb) == rb.rows());
      std::string canon;
      write_canonical(rb, canon);
      for (int32_t c = 0; c < 9; ++c) compare_col(cb, c, -1, rb.column(static_cast<std::size_t>(c)));
      // dictionary text through the ABI equals the C++ dictionaries (all indices seen so far, plus one out of range)
      for (int k = 0; k < 4; ++k) {
        for (std::uint32_t i = 0; i < 6; ++i) {
          const char* t = nullptr;
          int64_t n = -1;
          REQUIRE(hl7c_extractor_dictionary_text(e, HL7C_ITEM_DICT_OBX3 + k, i, &t, &n).code == HL7C_OK);
          CHECK(std::string(t ? t : "", static_cast<size_t>(n)) == std::string(ex.dictionary(dk[k]).text(i)));
        }
        CHECK(ex.dictionary(dk[k]).size() == (flags ? ex.dictionary(dk[k]).size() : 0));
      }
      if (flags) {
        CHECK(ex.dictionary(K::dict_msh3).size() == 1);   // "APP" interned
        const char* t = nullptr;
        int64_t n = 0;
        REQUIRE(hl7c_extractor_dictionary_text(e, HL7C_ITEM_DICT_MSH3, 2, &t, &n).code == HL7C_OK);
        CHECK(std::string(t, static_cast<size_t>(n)) == "APP");
      } else {
        for (const auto k : dk) CHECK(ex.dictionary(k).size() == 0);   // default off: nothing interned, columns null
      }
      hl7c_extractor_reset_report(e);
      hl7c_batch_free(cb);
    }
  }
  const char* t = nullptr;
  int64_t n = 0;
  CHECK(hl7c_extractor_dictionary_text(e, HL7C_ITEM_PARTITION_KEY, 0, &t, &n).code == HL7C_E_RANGE);
  hl7c_extractor_free(e);
}
