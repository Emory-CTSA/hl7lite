// The number API alias (ISS-074, DES-034): decode_numbers(float*) is decode_floats. The double forwarders
// (for_each_number, decode_numbers(double*)) were removed (ISS-344); callers use the _f64 forms.
#include <catch2/catch_test_macros.hpp>

#include <cstdint>
#include <cstring>
#include <string_view>

#include "hl7core/parse/parsers/text.hpp"

using namespace hl7core;

namespace {
const Separators kSp{};
const std::string_view kTexts[] = {"", "1.5", "1.5^2~~3^^abc~-4e1^+7^", "123456.789~0.001~42~-7.25~9999999999999999999",
                                   "10.5^11.5^12.5^13.5^14.5^15.5^16.5^17.5~junk~18.25"};
}  // namespace

// frugal: verifies DES-034
TEST_CASE("decode_numbers(float*) equals decode_floats") {
  for (const std::string_view t : kTexts) {
    float a[16] = {}, b[16] = {};
    NumberCounts ca, cb;
    const std::size_t na = decode_numbers(t, kSp, a, 16, ca);
    const std::size_t nb = decode_floats(t, kSp, b, 16, cb);
    REQUIRE(na == nb);
    REQUIRE(ca.parsed == cb.parsed);
    REQUIRE(ca.bad == cb.bad);
    for (std::size_t i = 0; i < na; ++i) REQUIRE(std::memcmp(&a[i], &b[i], sizeof(float)) == 0);
  }
}
