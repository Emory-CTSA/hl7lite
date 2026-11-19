// cmp engine (ISS-081): the SN comparator (SN.1) token -> CmpOp. Whole SN fields go through the routing plan `sn_cmp` (SN.1 cmp, SN.2/SN.4
// f32, SN.3 text); extract_test.cpp "5d: SN through the sn_cmp plan" covers them (decode_sn was removed in step 5d, ISS-215). The generic
// engine conformance (engine_test.cpp) covers the Engine interface for the comparator token.
#include <catch2/catch_test_macros.hpp>

#include <cstdint>
#include <string>
#include <vector>

#include "hl7core/parse/dispatch/engines/registry.hpp"

using namespace hl7core;
using std::string;

// frugal: verifies ISS-081
TEST_CASE("cmp: the six comparators, case by case, and the near misses") {
  const Cmp e;
  const char* ok[] = {"<", "<=", "=", ">=", ">", "<>"};
  for (int i = 0; i < 6; ++i) {
    CHECK(cmp_op(ok[i]) == i + 1);
    CHECK(cmp_op_reference(ok[i]) == i + 1);
    CHECK(e.reference(ok[i]).value == i + 1);
    CHECK(static_cast<int>(static_cast<CmpOp>(i + 1)) == i + 1);
    CHECK(string(kCmpOpText[i + 1]) == ok[i]);
  }
  for (const char* bad : {"=<", "=>", "!=", "==", "<<", ">>", "<=>", " <", "< ", "lt", "LT", "~", "5"}) {
    INFO(bad);
    CHECK(cmp_op(bad) == -1);
    CHECK(cmp_op_reference(bad) == -1);
    CHECK(e.reference(bad).verdict == Verdict::bad);
  }
  CHECK(cmp_op("") == 0);  // no comparator
  // every string of one to three bytes over a small alphabet: the switch equals the table scan
  const char alpha[] = "<>=! a5";
  for (int n = 1; n <= 3; ++n) {
    std::string s(static_cast<size_t>(n), alpha[0]);
    std::vector<int> d(static_cast<size_t>(n), 0);
    for (;;) {
      for (int k = 0; k < n; ++k) s[static_cast<size_t>(k)] = alpha[d[static_cast<size_t>(k)]];
      REQUIRE(cmp_op(s) == cmp_op_reference(s));
      int k = 0;
      while (k < n && ++d[static_cast<size_t>(k)] == 7) d[static_cast<size_t>(k++)] = 0;
      if (k == n) break;
    }
  }
  // array sink: empty tokens skipped, bad ones counted with the first position, capacity honoured
  std::uint8_t out[3] = {9, 9, 9};
  const ValueCount c = e.decode("<=~~x~>^<>~=", Separators{}, out, 3);
  CHECK((c.parsed == 4 && c.bad == 1 && c.first_bad_pos == 4));
  CHECK((out[0] == 2 && out[1] == 5 && out[2] == 6));
}
