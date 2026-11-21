// Tests of the benchmark number / time / equal-work hooks (ISS-289).
#include <catch2/catch_test_macros.hpp>
#include "hl7core/testing/source_root.hpp"

#include <cstdint>
#include <fstream>
#include <iterator>
#include <string>

#include "hl7core/eval/benches/c/eq_c.h"

// frugal: verifies ISS-289
TEST_CASE("eq: decode_f64 and epoch_ns", "[eq]") {
  const std::string t = "72~73.5^x^74";
  double out[16];
  int64_t n = -1;
  REQUIRE(hl7cb_decode_f64(t.data(), static_cast<int64_t>(t.size()), '^', '~', out, 16, &n).code == HL7C_OK);
  CHECK(n == 3);
  CHECK((out[0] == 72 && out[1] == 73.5 && out[2] == 74));
  CHECK(hl7cb_decode_f64(t.data(), static_cast<int64_t>(t.size()), '^', '~', nullptr, 16, &n).code == HL7C_E_ARG);

  const std::string d = "19700101000001";
  int64_t ns = -1;
  int32_t ok = -1;
  REQUIRE(hl7cb_epoch_ns(d.data(), static_cast<int64_t>(d.size()), &ns, &ok).code == HL7C_OK);
  CHECK((ok == 1 && ns == 1000000000));
  REQUIRE(hl7cb_epoch_ns("zz", 2, &ns, &ok).code == HL7C_OK);
  CHECK((ok == 0 && ns == 0));
}

// frugal: verifies ISS-289
TEST_CASE("eq: eq_run counts, arrays, errors", "[eq]") {
  std::ifstream f(std::string(HL7CORE_BENCH_DIR) + "/profiles/extract4.profile.json", std::ios::binary);
  const std::string prof((std::istreambuf_iterator<char>(f)), {});
  REQUIRE(!prof.empty());
  hl7cb_eq* h = nullptr;
  REQUIRE(hl7cb_eq_open("not json", 8, &h).code == HL7C_E_SITE);
  REQUIRE(hl7cb_eq_open(prof.data(), static_cast<int64_t>(prof.size()), &h).code == HL7C_OK);
  const std::string m = "MSH|^~\\&|A\rPID|1||MRN7\rOBX|1|NM|HR||72~73^74|bpm\rOBX|2|ST|T||ab~c";
  uint64_t touched = 0;
  int64_t tokens = 0, arrays = 0;
  REQUIRE(hl7cb_eq_run(h, m.data(), static_cast<int64_t>(m.size()), &touched, &tokens, &arrays).code == HL7C_OK);
  CHECK(touched == 1 + 4);
  CHECK(tokens == 3 + 2);
  REQUIRE(arrays == 1);
  int32_t kind = -1;
  const void* data = nullptr;
  int64_t n = 0;
  REQUIRE(hl7cb_eq_array(h, 0, &kind, &data, &n).code == HL7C_OK);
  CHECK((kind == HL7CB_EQ_F64 && n == 3));  // float32 only for a waveform OBR
  CHECK(hl7cb_eq_array(h, 1, &kind, &data, &n).code == HL7C_E_RANGE);
  CHECK(hl7cb_eq_run(h, "garbage", 7, &touched, &tokens, &arrays).code == HL7C_E_PARSE);
  hl7cb_eq_close(h);
}
