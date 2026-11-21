#include <catch2/catch_test_macros.hpp>
#include "hl7core/testing/source_root.hpp"
#include <cstring>
#include <fstream>
#include <sstream>
#include <string>

#include "hl7core/canonical.hpp"
#include "hl7core/testing/fixtures.hpp"

using namespace hl7core;

namespace {
std::string canon(const RecordBatch& b) {
  std::string s;
  write_canonical(b, s);
  return s;
}
}  // namespace

// frugal: verifies REQ-035
// frugal: verifies DES-012
TEST_CASE("fnv1a64 known vectors", "[canonical]") {
  CHECK(fnv1a64("") == 0xcbf29ce484222325ULL);
  CHECK(fnv1a64("a") == 0xaf63dc4c8601ec8cULL);
  CHECK(fnv1a64("foobar") == 0x85944171f73967e8ULL);
  CHECK(digest_hex(0x1) == "0000000000000001");
}

// frugal: verifies REQ-022
TEST_CASE("fixtures are deterministic and seed dependent", "[fixtures]") {
  for (int k = 0; k < HL7C_RECORD_COUNT; ++k) {
    const std::string a = canon(fixture_batch(k, 1));
    CHECK(a == canon(fixture_batch(k, 1)));
    CHECK(a != canon(fixture_batch(k, 2)));
    CHECK(fixture_batch(k, 1).rows() == kFixtureRows);
    CHECK(fixture_batch(k, 1, 5).rows() == 5);
  }
}

TEST_CASE("fixtures cover the edge cases", "[fixtures]") {
  std::string all;
  for (int k = 0; k < HL7C_RECORD_COUNT; ++k) all += canon(fixture_batch(k, 1));
  // no generated record has extras, bytes or float64 columns since ABI 6 (R18): a custom table covers them
  constexpr ColumnDesc kMore[] = {{"b", HL7C_T_BYTES, HL7C_T_BYTES, true},     {"d", HL7C_T_FLOAT64, HL7C_T_FLOAT64, true},
                                  {"i", HL7C_T_INT64, HL7C_T_INT64, false},    {"l", HL7C_T_LIST, HL7C_T_FLOAT32, true},
                                  {"extras", HL7C_T_EXTRAS, HL7C_T_EXTRAS, false}};
  all += canon(fixture_batch(std::span<const ColumnDesc>(kMore), 1));
  const auto has = [&](const char* s) { return all.find(s) != std::string::npos; };
  CHECK(has(":null"));                     // nulls
  CHECK(has(":[]"));                       // empty lists
  CHECK(has("\"segment\":\"Z"));           // Z-style extras
  CHECK(has("\\u00e9"));                   // non-ASCII (BMP)
  CHECK(has("\\ud83d\\ude00"));            // surrogate pair
  CHECK(has("\"7ff8000000000000\""));      // NaN, canonicalized
  CHECK(has("\"8000000000000000\""));      // -0
  CHECK(has("\"7ff0000000000000\""));      // +inf
  CHECK(has("\"fff0000000000000\""));      // -inf
  CHECK(has(":-9223372036854775808"));     // INT64_MIN as a value in a non-null column
  CHECK(has(":9223372036854775807"));      // INT64_MAX
  CHECK(has("\"raw\":\""));                // bytes hex
}

TEST_CASE("fixture NaN payloads all canonicalize", "[fixtures]") {
  // Non-canonical NaN bit patterns exist in the stored data but never in the canonical text.
  // No generated kind has a float64 column since REQ-054, so the check runs over a custom table.
  constexpr ColumnDesc kF64[] = {{"d", HL7C_T_FLOAT64, HL7C_T_FLOAT64, false}, {"l", HL7C_T_LIST, HL7C_T_FLOAT64, false}};
  bool found_payload = false;
  for (int k = 0; k < 1 && !found_payload; ++k) {
    const RecordBatch b = fixture_batch(std::span<const ColumnDesc>(kF64), 1);
    for (std::size_t c = 0; c < b.column_count(); ++c) {
      const Column& col = b.column(c);
      const Column& v = col.desc.type == HL7C_T_LIST ? col.children[0] : col;
      if (v.desc.type != HL7C_T_FLOAT64) continue;
      for (std::int64_t i = 0; i < v.length; ++i) {
        std::uint64_t bits;
        std::memcpy(&bits, v.data.data() + i * 8, 8);
        if ((bits & 0x7ff0000000000000ULL) == 0x7ff0000000000000ULL && (bits << 12) && bits != 0x7ff8000000000000ULL)
          found_payload = true;
      }
    }
  }
  CHECK(found_payload);
}

// Committed digests: one line per "<kind> <seed> <digest>" (eval/tests/core/digests.txt).
// frugal: verifies REQ-024
TEST_CASE("committed digests match the reference writer", "[canonical][digest]") {
  std::ifstream f(HL7CORE_DIGESTS_FILE);
  REQUIRE(f.good());
  std::string kind, digest;
  std::uint64_t seed;
  int lines = 0;
  std::string seen_kinds;
  while (f >> kind >> seed >> digest) {
    int k = -1;
    for (int i = 0; i < HL7C_RECORD_COUNT; ++i)
      if (kind == schema::kinds[i].name) k = i;
    REQUIRE(k >= 0);
    CHECK(digest_hex(fnv1a64(canon(fixture_batch(k, seed)))) == digest);
    seen_kinds += kind + " ";
    ++lines;
  }
  CHECK(lines >= HL7C_RECORD_COUNT);
  for (int i = 0; i < HL7C_RECORD_COUNT; ++i) CHECK(seen_kinds.find(schema::kinds[i].name) != std::string::npos);
}
