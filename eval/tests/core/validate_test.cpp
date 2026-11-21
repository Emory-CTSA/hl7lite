#include <catch2/catch_test_macros.hpp>
#include "hl7core/testing/source_root.hpp"

#include <algorithm>
#include <array>
#include <cstdint>
#include <fstream>
#include <iterator>
#include <string>
#include <thread>
#include <vector>

#include "hl7core/generated/hl7/field_rules.hpp"
#include "hl7core/parse/dispatch/field_rules.hpp"
#include "hl7core/parse/parsers/message.hpp"
#include "hl7core/parse/validate.hpp"

// Synthetic messages only (no phi_* data). frugal: ISS-425

using namespace hl7core;
using std::string;
using C = ValidationCode;

namespace {
const char* const kMsh = R"(MSH|^~\&|APP|FAC|APP2|FAC2|20240101120000||ADT^A01|MSG1|P|)";

string msg(const string& version, std::initializer_list<string> segs) {
  string s = kMsh + version;
  for (const string& x : segs) s += "\r" + x;
  return s;
}
string adt(std::initializer_list<string> extra = {}) {
  std::vector<string> v = {"EVN|A01|20240101120000", "PID|1||123^^^HOSP^MR||DOE^JOHN||19800101|M", "PV1|1|I"};
  v.insert(v.end(), extra.begin(), extra.end());
  string s = kMsh + string("2.5.1");
  for (const string& x : v) s += "\r" + x;
  return s;
}
// An ORU with one OBX of type `type` holding `value` (v2.5.1).
string obx(const string& type, const string& value) { return msg("2.5.1", {"OBX|1|" + type + "|3^N||" + value + "||||||F"}); }

struct Run {
  std::array<std::uint64_t, kValidationCodeCount> counts{};
  std::vector<ValidationIssue> issues;
  std::uint64_t errors = 0, warnings = 0;
  int version = -1;
  std::uint64_t n(C c) const { return counts[static_cast<std::size_t>(c)]; }
  std::uint64_t total() const { return errors + warnings; }
};
const Validator& validator() {
  static const Validator v;
  return v;
}
Run run(const string& text, ParseOptions o = {}) {
  Message m;
  REQUIRE(parse(text, m, o).ok());
  std::vector<ValidationIssue> store(256);
  ValidationReport r;
  r.issues = store;
  validator().validate(m, r);
  store.resize(r.kept);
  return {r.counts, store, r.errors(), r.warnings(), r.version};
}
const ValidationIssue* find(const Run& r, C c) {
  for (const ValidationIssue& i : r.issues)
    if (i.code == static_cast<std::uint8_t>(c)) return &i;
  return nullptr;
}
}  // namespace

TEST_CASE("validate: a clean message has no issue", "[validate]") {  // frugal: verifies REQ-076
  const Run r = run(adt());
  INFO("errors " << r.errors << " warnings " << r.warnings);
  for (std::size_t c = 0; c < kValidationCodeCount; ++c) CHECK(r.counts[c] == 0);
  CHECK(r.version >= 0);
  CHECK(run(obx("NM", "5")).total() == 0);
}

TEST_CASE("validate: segments", "[validate]") {  // frugal: verifies REQ-076
  const Run r = run(adt({"XYZ|1", "ZPI|1|anything", "ZZ2|x"}));
  CHECK(r.n(C::unknown_segment) == 1);
  const ValidationIssue* i = find(r, C::unknown_segment);
  REQUIRE(i);
  CHECK(i->segment == 4);
  CHECK(i->field == 0);
  CHECK(i->offset == adt().size() + 1);   // the segment start: after the CR
}

TEST_CASE("validate: required fields", "[validate]") {  // frugal: verifies REQ-076, DES-058
  CHECK(run(msg("2.5.1", {"PV1|1|"})).n(C::required_missing) == 1);                       // empty
  CHECK(run(msg("2.5.1", {"PV1|1"})).n(C::required_missing) == 1);                        // absent: short segment
  CHECK(run(msg("2.5.1", {"PV1|1|I"})).n(C::required_missing) == 0);
  CHECK(run(msg("2.5.1", {"PID|1||1^^^H^MR||^^"})).n(C::required_missing) == 1);          // PID-5 only separators
  CHECK(run(msg("2.5.1", {R"(PID|1||1^^^H^MR||"")"})).n(C::required_missing) == 0);       // "" is present (null)
  CHECK(run(msg("2.5.1", {"PID|1||^~^"})).n(C::required_missing) >= 1);                   // PID-3 only separators (and PID-5 absent)
  const Run a = run(msg("2.5.1", {"PV1|1"}));
  const ValidationIssue* i = find(a, C::required_missing);
  REQUIRE(i);
  CHECK(i->field == 2);
  CHECK(i->offset == msg("2.5.1", {"PV1|1"}).size());   // absent: the segment end
  const Run e = run(msg("2.5.1", {"PV1|1|", "OBX"}));
  CHECK(find(e, C::required_missing)->offset == msg("2.5.1", {"PV1|1|"}).size());   // empty: the field start (== the segment end here)
}

TEST_CASE("validate: length is a warning on raw bytes", "[validate]") {  // frugal: verifies REQ-076, DES-058
  const Run r = run(msg("2.5.1", {"PID|12345||1^^^H^MR||D^J"}));   // PID-1 SI, length 4
  CHECK(r.n(C::too_long) == 1);
  CHECK(r.warnings == 1);
  CHECK(r.errors == 0);
  CHECK(validation_severity(static_cast<std::uint8_t>(C::too_long)) == ValidationSeverity::warning);
  CHECK(run(msg("2.5.1", {"PID|1234||1^^^H^MR||D^J"})).n(C::too_long) == 0);
  CHECK(run(msg("2.8.1", {"PID|12345||1^^^H^MR||D^J"})).n(C::too_long) == 0);   // v281 has no lengths
  CHECK(run(msg("2.5.1", {R"(PID|1\S\\S\\S\||1^^^H^MR||D^J)"})).n(C::too_long) == 1);   // escapes count as bytes
}

TEST_CASE("validate: repetitions", "[validate]") {  // frugal: verifies REQ-076, DES-058
  const string s = msg("2.5.1", {"PID|1~2||1^^^H^MR~2^^^H^MR||D^J"});   // PID-1 allows one, PID-3 many
  for (const bool esc : {true, false}) {
    const Run r = run(s, ParseOptions{esc});
    CHECK(r.n(C::too_many_repetitions) == 1);
    CHECK(r.errors == 1);
    const ValidationIssue* i = find(r, C::too_many_repetitions);
    REQUIRE(i);
    CHECK(i->field == 1);
    CHECK(i->offset == msg("2.5.1", {"PID|1~"}).size());   // the first extra repetition
  }
  CHECK(run(msg("2.5.1", {"PID|1||1^^^H^MR~2^^^H^MR~3^^^H^MR||D^J"})).n(C::too_many_repetitions) == 0);
}

TEST_CASE("validate: components and subcomponents", "[validate]") {  // frugal: verifies REQ-076, DES-058
  const Run a = run(msg("2.5.1", {"PID|1^2||1^^^H^MR||D^J"}));   // SI is one component
  CHECK(a.n(C::too_many_components) == 1);
  CHECK(find(a, C::too_many_components)->offset == msg("2.5.1", {"PID|1^"}).size());
  CHECK(run(msg("2.5.1", {"PID|1||a^b^c^d^e^f^g^h^i^j^k||D^J"})).n(C::too_many_components) == 1);   // CX has 10
  CHECK(run(msg("2.5.1", {"PID|1||a^b^c^d^e^f^g^h^i^j||D^J"})).n(C::too_many_components) == 0);
  const Run b = run(msg("2.5.1", {"PID|1||1^^^H^MR||DOE^JO&HN"}));   // XPN.2 is an ST: one subcomponent
  CHECK(b.n(C::too_many_subcomponents) == 1);
  CHECK(find(b, C::too_many_subcomponents)->offset == msg("2.5.1", {"PID|1||1^^^H^MR||DOE^JO&"}).size());
  CHECK(run(msg("2.5.1", {"PID|1||1^^^H^MR||DOE&A&B&C&D^JO"})).n(C::too_many_subcomponents) == 0);   // XPN.1 (FN) has 5
  CHECK(run(msg("2.5.1", {"PID|1||1^^^H^MR||DOE&A&B&C&D&E^JO"})).n(C::too_many_subcomponents) == 1);
}

TEST_CASE("validate: escapes are not separators", "[validate]") {  // frugal: verifies REQ-076
  CHECK(run(msg("2.5.1", {R"(ACC|||x\S\y)"})).total() == 0);   // ACC-3 ST: \S\ is an escaped component separator
  CHECK(run(msg("2.5.1", {"ACC|||x^y"})).n(C::too_many_components) == 1);
}

TEST_CASE("validate: NM", "[validate][datatype]") {  // frugal: verifies REQ-076
  for (const char* ok : {"5", "-5", "+1.5", ".5", "5.", "007", "123456789012345678901"}) CHECK(run(obx("NM", ok)).n(C::bad_nm) == 0);
  for (const char* bad : {"1e3", "1 ", " 1", "abc", "1.2.3", ".", "-", "1,5"}) CHECK(run(obx("NM", bad)).n(C::bad_nm) == 1);
  CHECK(run(obx("NM", "abc")).errors == 1);
  CHECK(find(run(obx("NM", "abc")), C::bad_nm)->field == 5);
}

TEST_CASE("validate: SI", "[validate][datatype]") {  // frugal: verifies REQ-076
  for (const char* ok : {"0", "12", "0042"}) CHECK(run(obx("SI", ok)).n(C::bad_si) == 0);
  for (const char* bad : {"-1", "+1", "1.5", "a", "1 "}) CHECK(run(obx("SI", bad)).n(C::bad_si) == 1);
}

TEST_CASE("validate: DT", "[validate][datatype]") {  // frugal: verifies REQ-076
  for (const char* ok : {"2024", "202401", "20240229"}) CHECK(run(obx("DT", ok)).n(C::bad_dt) == 0);
  for (const char* bad : {"20230229", "20241301", "2024010", "20240101120000", "2024-01-01", "20240101+0100", "abcd"})
    CHECK(run(obx("DT", bad)).n(C::bad_dt) == 1);
}

TEST_CASE("validate: DTM and TS", "[validate][datatype]") {  // frugal: verifies REQ-076
  for (const char* ok : {"2024", "202401", "20240101", "2024010112", "202401011200", "20240101120000", "20240101120000.123", "20240101120000+0100",
                         "20240101120000-0500", "20240101120000.5+0545", "22630101000000"})   // the last: beyond int64 ns, valid format
    CHECK(run(obx("DTM", ok)).n(C::bad_dtm) == 0);
  for (const char* bad : {"2024-01-01", "20240101120000+0101", "20240101120060", "20240101120000+2400", "2024010", "20240230", "x"})
    CHECK(run(obx("DTM", bad)).n(C::bad_dtm) == 1);
  CHECK(run(obx("TS", "20240101120000^L")).n(C::bad_dtm) == 0);   // TS.1 as DTM, TS.2 unchecked
  CHECK(run(obx("TS", "xx^L")).n(C::bad_dtm) == 1);
  CHECK(run(msg("2.5.1", {"PID|1||1^^^H^MR||D^J||notadate"})).n(C::bad_dtm) == 1);   // PID-7, a TS field
  CHECK(run(msg("2.7", {"PID|1||1^^^H^MR||D^J||notadate"})).n(C::bad_dtm) == 1);     // PID-7, a DTM field
}

TEST_CASE("validate: ID and IS", "[validate][datatype]") {  // frugal: verifies REQ-076
  CHECK(run(msg("2.5.1", {"PV1|1|I"})).n(C::bad_coded_format) == 0);   // PV1-2 IS
  for (const char* bad : {" I", "I ", "\x01", "\xC3\xA9"}) CHECK(run(msg("2.5.1", {string("PV1|1|") + bad})).n(C::bad_coded_format) == 1);
  CHECK(run(msg("2.5.1", {R"(PV1|1|I\E\)"})).n(C::bad_coded_format) == 1);   // an escape
  CHECK(run(msg("2.5.1", {"PV1|1|I", "OBX|1|XX|3^N||v||||||F"})).n(C::bad_coded_format) == 0);   // OBX-2 ID
  CHECK(run(msg("2.5.1", {"OBX|1| NM|3^N||v||||||F"})).n(C::bad_coded_format) == 1);
}

TEST_CASE("validate: SN", "[validate][datatype]") {  // frugal: verifies REQ-076
  for (const char* ok : {">^5", "^1^/^128", ">=^2^-^3", "^100^+", "^1.5", ""}) CHECK(run(obx("SN", ok)).n(C::bad_sn) == 0);
  for (const char* bad : {"5", "x^5", ">^abc", "^1^q^3", "^1^-^z", "=>^5"}) CHECK(run(obx("SN", bad)).n(C::bad_sn) == 1);
  CHECK(run(obx("SN", "^1^-^3^4")).n(C::too_many_components) == 1);
}

TEST_CASE("validate: CQ", "[validate][datatype]") {  // frugal: verifies REQ-076
  CHECK(run(obx("CQ", "5^mg")).n(C::bad_cq) == 0);
  CHECK(run(obx("CQ", "^mg")).n(C::bad_cq) == 0);
  CHECK(run(obx("CQ", "abc^mg")).n(C::bad_cq) == 1);
  CHECK(run(obx("CQ", "5^mg^x")).n(C::too_many_components) == 1);
}

TEST_CASE("validate: OBX-5 follows OBX-2", "[validate][datatype]") {  // frugal: verifies REQ-076
  CHECK(run(obx("ST", "abc")).total() == 0);   // not a checked type
  CHECK(run(obx("XX", "abc")).total() == 0);
  CHECK(run(obx("NM^x", "abc")).n(C::bad_nm) == 1);   // the first component of OBX-2 names the type
  CHECK(run(obx("NM", "1~abc")).n(C::bad_nm) == 1);   // each repetition
  CHECK(run(obx("NM", R"("")")).total() == 0);        // the null value
  CHECK(run(obx("NM", "")).total() == 0);             // OBX-5 is optional
}

TEST_CASE("validate: one issue per segment, field and code", "[validate]") {  // frugal: verifies REQ-076
  const Run r = run(obx("NM", "a~b~c"));
  CHECK(r.n(C::bad_nm) == 1);
  const Run two = run(msg("2.5.1", {"OBX|1|NM|3^N||a||||||F", "OBX|2|NM|3^N||b||||||F"}));
  CHECK(two.n(C::bad_nm) == 2);
  CHECK(two.issues.size() == 2);
  CHECK(two.issues[0].segment == 1);
  CHECK(two.issues[1].segment == 2);
}

TEST_CASE("validate: version lookup", "[validate]") {  // frugal: verifies REQ-076, DES-058
  const Run exact = run(msg("2.5.1", {"PV1|1|I"}));
  CHECK(exact.version >= 0);
  CHECK(exact.n(C::version_substituted) == 0);
  const Run sub = run(msg("2.7.1", {"PV1|1|I"}));
  CHECK(sub.n(C::version_substituted) == 1);
  CHECK(sub.warnings == 1);
  CHECK(sub.version >= 0);
  CHECK(validation_severity(static_cast<std::uint8_t>(C::version_substituted)) == ValidationSeverity::warning);
  CHECK(find(sub, C::version_substituted)->field == 12);
  CHECK(run(msg("2.9", {"PV1|1|I"})).n(C::version_substituted) == 1);
  for (const char* v : {"", "X", "1.0", "abc"}) {
    const Run u = run(msg(v, {"PV1|1|", "XYZ|1"}));
    CHECK(u.n(C::unknown_version) == 1);
    CHECK(u.total() == 1);   // nothing else is checked
    CHECK(u.version == -1);
  }
  const FieldRuleTable& t = FieldRuleTable::builtin();
  CHECK(t.version_name(static_cast<unsigned>(t.version_index("2.5.1^x").index)) == "v251");
  CHECK(t.version_name(static_cast<unsigned>(t.version_index("2.5").index)) == "v25");
  CHECK(t.version_name(static_cast<unsigned>(t.version_index("2.3.1").index)) == "v231");
  CHECK(t.version_index("2.5.1").exact);
  CHECK(t.version_name(static_cast<unsigned>(t.version_index("2.7.1").index)) == "v27");
  CHECK_FALSE(t.version_index("2.7.1").exact);
  CHECK(t.version_name(static_cast<unsigned>(t.version_index("2.9.1").index)) == "v281");
  CHECK(t.version_index("").index == -1);
  CHECK(t.version_index("1.0").index == -1);
}

TEST_CASE("validate: the issue list is bounded by the caller's span", "[validate]") {  // frugal: verifies REQ-076
  const string s = msg("2.5.1", {"PV1|1|", "OBX|1|NM|3^N||a||||||F", "OBX|2|NM|3^N||b||||||F", "OBX|3|NM|3^N||c||||||F", "OBX|4|NM|3^N||d||||||F"});
  Message m;
  REQUIRE(parse(s, m).ok());
  ValidationReport none;
  validator().validate(m, none);
  CHECK(none.kept == 0);
  CHECK(none.total() == 5);
  CHECK(none.truncated());
  std::array<ValidationIssue, 2> store{};
  ValidationReport two;
  two.issues = store;
  validator().validate(m, two);
  CHECK(two.kept == 2);
  CHECK(two.truncated());
  CHECK(two.total() == 5);
  CHECK(two.counts == none.counts);
  CHECK(store[0].segment < store[1].segment);   // message order
  two.reset();
  CHECK(two.total() == 0);
  CHECK(two.kept == 0);
  CHECK_FALSE(two.truncated());
}

TEST_CASE("validate: FHS and BHS fields are numbered as in HL7", "[validate]") {  // frugal: verifies REQ-076, DES-058
  // Message numbers FHS fields one lower: its field 6 is HL7 FHS-7 (the creation time, a TS).
  const Run r = run(msg("2.5.1", {R"(FHS|^~\&|A|B|C|D|notadate)"}));
  CHECK(r.n(C::bad_dtm) == 1);
  CHECK(find(r, C::bad_dtm)->field == 7);
  CHECK(run(msg("2.5.1", {R"(BHS|^~\&|A|B|C|D|notadate)"})).n(C::bad_dtm) == 1);
  CHECK(run(msg("2.5.1", {R"(FHS|^~\&|A|B|C|D|20240101)"})).total() == 0);
}

TEST_CASE("validate: the field-rule table loads and is pinned", "[validate]") {  // frugal: verifies DES-058
  const FieldRuleTable& b = FieldRuleTable::builtin();
  CHECK(b.version_count() == generated::kFieldRuleVersionCount);
  CHECK(string(field_rule_err_name(FieldRuleErr::bad_hash)) == "bad_hash");
  std::vector<std::uint8_t> bytes(generated::kFieldRulesFile, generated::kFieldRulesFile + generated::kFieldRulesFileSize);
  FieldRuleTable t;
  CHECK(FieldRuleTable::load(bytes, t) == FieldRuleErr::ok);
  CHECK(t.version_count() == b.version_count());
  std::vector<std::uint8_t> bad = bytes;
  bad[bad.size() / 2] ^= 1;
  CHECK(FieldRuleTable::load(bad, t) == FieldRuleErr::bad_hash);
  bad = bytes;
  bad[0] ^= 1;
  CHECK(FieldRuleTable::load(bad, t) == FieldRuleErr::bad_magic);
  CHECK(FieldRuleTable::load({bytes.data(), 40}, t) == FieldRuleErr::truncated);
  CHECK(FieldRuleTable::load({bytes.data(), bytes.size() - 1}, t) == FieldRuleErr::bad_hash);
  // the committed file is the compiled-in file
  std::ifstream f(string(HL7CORE_CORE_DIR) + "/generated/hl7/field_rules.v1.h7fr", std::ios::binary);
  REQUIRE(f);
  const std::vector<std::uint8_t> disk((std::istreambuf_iterator<char>(f)), std::istreambuf_iterator<char>());
  CHECK(disk == bytes);
}

TEST_CASE("validate: threads share one Validator", "[validate][threads]") {  // frugal: verifies REQ-076
  const string s = msg("2.5.1", {"PV1|1|", "PID|12345~2||1^2||D^J&x||notadate", "OBX|1|NM|3^N||abc||||||F", "XYZ|1"});
  const Run want = run(s);
  REQUIRE(want.total() > 5);
  const unsigned n = std::max(2u, std::thread::hardware_concurrency());
  std::vector<std::array<std::uint64_t, kValidationCodeCount>> got(n);
  std::vector<std::thread> th;
  for (unsigned t = 0; t < n; ++t)
    th.emplace_back([&, t] {
      Message m;
      if (!parse(s, m).ok()) return;
      ValidationReport r;
      for (int i = 0; i < 200; ++i) {
        r.reset();
        validator().validate(m, r);
      }
      got[t] = r.counts;
    });
  for (std::thread& x : th) x.join();
  for (unsigned t = 0; t < n; ++t) CHECK(got[t] == want.counts);
}
