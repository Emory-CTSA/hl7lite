#include <catch2/catch_test_macros.hpp>
#include <cstring>
#include <string>

#include "hl7core/hl7core_c.h"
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
