// The deprecated double number API (ISS-074, DES-034): for_each_number and decode_numbers(double*) must forward exactly
// to the _f64 functions; decode_numbers(float*) is decode_floats. This is the only file allowed to name the deprecated
// functions (everything else builds with -Werror=deprecated-declarations).
#include <catch2/catch_test_macros.hpp>

#include <cstdint>
#include <cstring>
#include <string_view>
#include <vector>

#include "hl7core/text.hpp"

using namespace hl7core;

namespace {
const Separators kSp{};
const std::string_view kTexts[] = {"", "1.5", "1.5^2~~3^^abc~-4e1^+7^", "123456.789~0.001~42~-7.25~9999999999999999999",
                                   "10.5^11.5^12.5^13.5^14.5^15.5^16.5^17.5~junk~18.25"};
}  // namespace

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wdeprecated-declarations"

// frugal: verifies DES-034
TEST_CASE("deprecated for_each_number equals for_each_number_f64") {
  for (const std::string_view t : kTexts) {
    std::vector<double> a, b;
    const NumberCount ca = for_each_number(t, kSp, [&](double v) { a.push_back(v); });
    const NumberCount cb = for_each_number_f64(t, kSp, [&](double v) { b.push_back(v); });
    REQUIRE(ca.parsed == cb.parsed);
    REQUIRE(ca.bad == cb.bad);
    REQUIRE(a.size() == b.size());
    for (std::size_t i = 0; i < a.size(); ++i) REQUIRE(std::memcmp(&a[i], &b[i], sizeof(double)) == 0);
  }
}

// frugal: verifies DES-034
TEST_CASE("deprecated decode_numbers(double*) equals decode_numbers_f64") {
  for (const std::string_view t : kTexts) {
    double a[16] = {}, b[16] = {};
    NumberCount ca, cb;
    const std::size_t na = decode_numbers(t, kSp, a, 16, ca);
    const std::size_t nb = decode_numbers_f64(t, kSp, b, 16, cb);
    REQUIRE(na == nb);
    REQUIRE(ca.parsed == cb.parsed);
    REQUIRE(ca.bad == cb.bad);
    for (std::size_t i = 0; i < na; ++i) REQUIRE(std::memcmp(&a[i], &b[i], sizeof(double)) == 0);
  }
}

#pragma GCC diagnostic pop

// frugal: verifies DES-034
TEST_CASE("decode_numbers(float*) equals decode_floats") {
  for (const std::string_view t : kTexts) {
    float a[16] = {}, b[16] = {};
    NumberCount ca, cb;
    const std::size_t na = decode_numbers(t, kSp, a, 16, ca);
    const std::size_t nb = decode_floats(t, kSp, b, 16, cb);
    REQUIRE(na == nb);
    REQUIRE(ca.parsed == cb.parsed);
    REQUIRE(ca.bad == cb.bad);
    for (std::size_t i = 0; i < na; ++i) REQUIRE(std::memcmp(&a[i], &b[i], sizeof(float)) == 0);
  }
}
