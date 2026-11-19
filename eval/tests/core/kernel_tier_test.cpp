// A translation unit that includes only a kernel header (no message.hpp) gets the same tier macros as the rest of the build:
// kernels/simd.hpp defines HL7CORE_HAVE_SSE2/AVX2 itself (ISS-307; they were defined only in message.hpp, so a file including a
// kernel header first silently compiled scalar kernels, a one-definition-rule break). The expected tier comes from the compiler's
// ISA macros here, independently of simd.hpp. Keep kernels/split.hpp the first include.
#include "hl7core/parse/parsers/kernels/split.hpp"

#include <catch2/catch_test_macros.hpp>

namespace {
using hl7core::SimdTier;
constexpr SimdTier kCompiled =
#if defined(HL7CORE_FORCE_SCALAR)
    SimdTier::scalar;
#elif defined(__AVX2__)
    SimdTier::avx2;
#elif defined(__SSE2__) || defined(_M_X64)
    SimdTier::sse2;
#else
    SimdTier::scalar;
#endif
static_assert(hl7core::detail::kMaxTier == kCompiled, "kernels/split.hpp alone must see the compiled tier");
#if defined(__BYTE_ORDER__) && __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
static_assert(hl7core::detail::kSplitTier == kCompiled, "for_each_split must run the compiled tier when split.hpp is included alone");
static_assert(HL7CORE_NUMBER_WINDOW == (kCompiled != SimdTier::scalar));
#endif
}  // namespace

// frugal: verifies ISS-307
TEST_CASE("kernel tier: a file including only kernels/split.hpp compiles the build's tier") {
  CHECK(hl7core::detail::kMaxTier == kCompiled);
}
