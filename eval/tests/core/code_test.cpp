// code engine (ISS-080): closed HL7 table value -> dictionary index (0 absent, 1 not in table, 2 + position), the tri-state reading of tables
// 0136/0532, the generated dictionaries (golden facts for 2.3, 2.5.1 and 2.6, the versions of the real data) and the u8/u16 width. The generic
// engine conformance (engine_test.cpp) covers the Engine interface against the linear-scan oracle.
#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <cstdint>
#include <string>
#include <vector>

#include "hl7core/parse/dispatch/engines/registry.hpp"
#include "hl7core/generated/hl7/routing_tables.hpp"
#include "hl7core/parse/dispatch/plan_routing.hpp"

using namespace hl7core;
using std::string;

namespace {

CodeTableView hand(const std::vector<std::string_view>& codes, bool tri = false) {
  static std::vector<std::vector<std::string_view>> keep;  // storage outlives the view
  keep.push_back(codes);
  return CodeTableView{keep.back().data(), nullptr, static_cast<std::uint16_t>(codes.size()), 0, tri};
}

std::vector<string> dictionary(const CodeTableView& v) {
  std::vector<string> out;
  for (std::size_t i = 0; i < v.count; ++i) out.emplace_back(v.code(i));
  return out;
}

}  // namespace

// frugal: verifies ISS-080
TEST_CASE("code: absent, not in table, and table positions") {
  const Code16 e(hand({"F", "M", "O", "U"}));
  const Separators sp{};
  std::uint16_t out[8] = {};
  CHECK(e.index("") == kCodeAbsent);
  CHECK(e.index("F") == 2);
  CHECK(e.index("U") == 5);
  CHECK(e.index("X") == kCodeUnknown);
  CHECK(e.index("f") == kCodeUnknown);   // case-sensitive
  CHECK(e.index("FM") == kCodeUnknown);  // a prefix is not a match
  CHECK(e.index("FFFFFFFFFFFFFFF") == kCodeUnknown);
  // an empty field has no tokens: nothing stored, nothing counted (the column's default 0 is "absent")
  CHECK(e.decode("", sp, out, 8) == ValueCount{});
  ValueCount c = e.decode("M~X~O^~U~", sp, out, 8);
  CHECK((c.parsed == 4 && c.unknown == 1 && c.bad == 0));
  CHECK((out[0] == 3 && out[1] == 1 && out[2] == 4 && out[3] == 5));
  // capacity: counting continues, nothing past cap is written
  std::uint16_t two[2] = {7, 7};
  c = e.decode("M~X~O", sp, two, 2);
  CHECK((c.parsed == 3 && c.unknown == 1 && two[0] == 3 && two[1] == 1));
  // a repeated code in the dictionary keeps its first position
  CHECK(Code16(hand({"A", "B", "A"})).index("A") == 2);
  // no dictionary: everything is unknown
  CHECK(Code16().index("F") == kCodeUnknown);
  CHECK(Code16().decode("F~G", sp, out, 8).unknown == 2);
}

// frugal: verifies ISS-080
TEST_CASE("code: u8 column holds 254 codes, u16 above; an index that does not fit is bad") {
  std::vector<string> own;
  for (int i = 0; i < 300; ++i) own.push_back("C" + std::to_string(i));
  std::vector<std::string_view> sv(own.begin(), own.end());
  const CodeTableView small = hand({sv.begin(), sv.begin() + 254}), big = hand(sv);
  CHECK(code_width(small) == 1);  // indexes 2..255
  CHECK(code_width(hand({sv.begin(), sv.begin() + 255})) == 2);
  CHECK(code_width(big) == 2);
  const Code8 e8(small);
  const Code16 e16(big);
  const Separators sp{};
  std::uint8_t o8[4];
  std::uint16_t o16[4];
  ValueCount c = e8.decode("C0~C253~Zz", sp, o8, 4);
  CHECK((c.parsed == 3 && c.unknown == 1 && o8[0] == 2 && o8[1] == 255 && o8[2] == 1));
  CHECK(e16.decode("C299", sp, o16, 4).parsed == 1);
  CHECK(o16[0] == 301);
  // the same big dictionary through the u8 engine: C254 is index 256 and does not fit
  const Code8 narrow(big);
  c = narrow.decode("C1~C254~C2", sp, o8, 4);
  CHECK((c.parsed == 2 && c.bad == 1 && c.first_bad_pos == 3 && o8[1] == 4));
  CHECK(narrow.reference("C254").verdict == Verdict::bad);
}

// frugal: verifies ISS-080
TEST_CASE("code: tri-state tables 0136 and 0532 read 2 false, 3 true, 1 unknown, 0 absent") {
  const unsigned v251 = code_version_index("v251"), v26 = code_version_index("v26");
  REQUIRE((v251 < generated::kCodeVersionCount && v26 < generated::kCodeVersionCount));
  for (const auto& [ver, table] : {std::pair{v251, 136u}, std::pair{v26, 136u}, std::pair{v26, 532u}}) {
    const CodeTableView t = code_table(ver, table);
    INFO(generated::kCodeVersions[ver] << " " << table);
    REQUIRE(!t.empty());
    CHECK(t.tristate);
    CHECK((dictionary(t) == std::vector<string>{"N", "Y"}));   // 0532's other values (NA, UNK, ASKU ...) read unknown
    const Code8 e(t);
    CHECK(tri_of(e.index("N")) == Tri::no);
    CHECK(tri_of(e.index("Y")) == Tri::yes);
    CHECK(tri_of(e.index("y")) == Tri::unknown);
    CHECK(tri_of(e.index("NA")) == Tri::unknown);
    CHECK(tri_of(e.index("")) == Tri::absent);
  }
  // PID-24 (multiple birth, table 0136) is a tri-state field; OBX-2 is a plain dictionary
  CHECK(code_table_for_field(v251, segment_tag("PID"), 24).tristate);
  CHECK(!code_table_for_field(v251, segment_tag("OBX"), 2).tristate);
}

// frugal: verifies ISS-080
TEST_CASE("code: generated dictionaries, golden facts for 2.3, 2.5.1 and 2.6") {
  // the generated versions are the router's, in the same order
  REQUIRE(generated::kCodeVersionCount == generated::kPlanRoutingVersionCount);
  for (unsigned i = 0; i < generated::kCodeVersionCount; ++i) CHECK(string(generated::kCodeVersions[i]) == generated::kPlanRoutingVersions[i]);
  const unsigned v23 = code_version_index("v23"), v251 = code_version_index("v251"), v26 = code_version_index("v26");
  // 2.5.1: OBX-2 is table 0125, the HL7 value types
  CodeTableView t = code_table_for_field(v251, segment_tag("OBX"), 2);
  REQUIRE(!t.empty());
  CHECK(t.table == 125);
  const Code16 obx2(t);
  CHECK(obx2.index("NM") > kCodeUnknown);
  CHECK(obx2.index("ST") > kCodeUnknown);
  CHECK(obx2.index("SN") > kCodeUnknown);
  CHECK(obx2.index("XYZ") == kCodeUnknown);
  // 2.6: the spec parsed prose into table 0125 ("The", "data", "of-range", "We", "meaningful" ...); the generator drops those tokens
  t = code_table_for_field(v26, segment_tag("OBX"), 2);
  REQUIRE(!t.empty());
  CHECK(t.table == 125);
  const Code16 o26(t);
  CHECK(o26.index("NM") > kCodeUnknown);
  for (const char* prose : {"The", "data", "of-range", "We", "meaningful", "(such"}) CHECK(o26.index(prose) == kCodeUnknown);
  for (const string& c : dictionary(t)) CHECK(c.find(' ') == string::npos);
  // 2.3: the spec tags few tables as closed; those that are have their codes (0332 network source type, 0209 relational operator)
  t = code_table(v23, 332);
  REQUIRE(!t.empty());
  CHECK((dictionary(t) == std::vector<string>{"I", "A"}));
  t = code_table(v23, 209);
  REQUIRE(!t.empty());
  CHECK(Code8(t).index("EQ") == 2);
  CHECK(Code8(t).index("NE") == 3);
  // a user-defined table is an open set: no dictionary (0001 administrative sex is user-defined in every version)
  CHECK(code_table(v251, 1).empty());
  CHECK(code_table_for_field(v251, segment_tag("PID"), 8).empty());
  // unknown version, table or field: empty
  CHECK(code_table(999, 125).empty());
  CHECK(code_table(v251, 99999).empty());
  CHECK(code_table_for_field(v251, segment_tag("ZZZ"), 1).empty());
  // every dictionary of every version fits u16 and its codes are unique and code-like
  for (unsigned ver = 0; ver < generated::kCodeVersionCount; ++ver) {
    const auto s = generated::kCodeVersionSlices[ver];
    for (std::size_t r = s.first; r < s.first + s.count; ++r) {
      const CodeTableView v = code_table(ver, generated::kCodeTableRows[r].table);
      REQUIRE(v.table == generated::kCodeTableRows[r].table);  // a table can be empty when every one of its codes was a spec defect
      std::vector<string> d = dictionary(v);
      const std::size_t n = d.size();
      std::sort(d.begin(), d.end());
      CHECK(std::unique(d.begin(), d.end()) == d.end());
      CHECK(n < 65000);
      for (const string& c : d) CHECK((!c.empty() && c.size() <= 30 && c.find_first_of(" \t,;()") == string::npos));
    }
  }
}

// frugal: verifies ISS-410
TEST_CASE("code: the component map gives MSH-9.1 table 0076 and MSH-9.2 table 0003 where those tables are closed") {
  const std::uint32_t msh = segment_tag("MSH");
  for (unsigned ver = 0; ver < generated::kCodeVersionCount; ++ver) {
    CHECK(code_table_for_component(ver, msh, 9, 1).table == code_table(ver, 76).table);
    CHECK(code_table_for_component(ver, msh, 9, 2).table == code_table(ver, 3).table);
    CHECK(code_table_for_component(ver, msh, 9, 3).empty());   // 0354 is not a code component of the store
  }
  CHECK(code_table_for_component(code_version_index("v251"), msh, 9, 1).table == 76);
  CHECK(code_table_for_component(code_version_index("v251"), msh, 9, 2).table == 3);
  CHECK(code_table_for_component(code_version_index("v22"), msh, 9, 1).empty());
  CHECK(code_table_for_component(code_version_index("v231"), msh, 9, 1).table == 76);
  CHECK(code_table_for_component(code_version_index("v231"), msh, 9, 2).empty());
  CHECK(code_table_for_component(999, msh, 9, 1).empty());
  CHECK(code_table_for_component(code_version_index("v251"), segment_tag("PID"), 9, 1).empty());
}

// frugal: verifies ISS-410
TEST_CASE("code: kLinearMax 0, 4 and 64 give the same index for every token") {
  for (const char* label : {"v23", "v251"}) {
    const unsigned ver = code_version_index(label);
    const auto s = generated::kCodeVersionSlices[ver];
    for (std::size_t r = s.first; r < s.first + s.count; ++r) {
      const CodeTableView v = code_table(ver, generated::kCodeTableRows[r].table);
      const CodeEngine<std::uint16_t, ValueKind::code_idx, 0> e0(v);
      const CodeEngine<std::uint16_t, ValueKind::code_idx, 4> e4(v);
      const CodeEngine<std::uint16_t, ValueKind::code_idx, 64> e64(v);
      auto same = [&](const string& t) {
        const std::size_t want = code_index_reference(v, t);
        REQUIRE(e0.index(t) == want);
        REQUIRE(e4.index(t) == want);
        REQUIRE(e64.index(t) == want);
      };
      for (std::size_t i = 0; i < v.count; ++i) {
        const string c(v.code(i));
        for (const string& t : {c, c + "x", c.substr(0, c.size() - 1), "x" + c}) {
          if (!t.empty()) same(t);
        }
      }
      same("");
    }
  }
}

// frugal: verifies ISS-080
TEST_CASE("code: the hash lookup equals the linear scan on every generated dictionary") {
  // each code of each dictionary of two versions finds its own position; tokens made from them (case, truncation, extension) are unknown unless a code
  for (const char* label : {"v23", "v26", "v251", "v291"}) {
    const unsigned ver = code_version_index(label);
    const auto s = generated::kCodeVersionSlices[ver];
    for (std::size_t r = s.first; r < s.first + s.count; ++r) {
      const CodeTableView v = code_table(ver, generated::kCodeTableRows[r].table);
      const Code16 e(v);
      for (std::size_t i = 0; i < v.count; ++i) {
        const string c(v.code(i));
        REQUIRE(e.index(c) == kCodeFirst + i);
        for (const string& t : {c + "x", c.substr(0, c.size() - 1), "x" + c}) REQUIRE(e.index(t) == code_index_reference(v, t));
      }
    }
  }
}
