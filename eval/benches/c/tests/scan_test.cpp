// Tests of the benchmark scan hooks (ISS-184).
#include <catch2/catch_test_macros.hpp>
#include "hl7core/testing/source_root.hpp"

#include <algorithm>
#include <cstdint>
#include <fstream>
#include <iterator>
#include <string>
#include <utility>
#include <vector>

#include "hl7core/io/split.h"
#include "hl7core/io/split.hpp"
#include "hl7core/eval/benches/c/scan_c.h"

namespace {
std::string fixture_text(const char* name) {
  std::ifstream f(std::string(HL7CORE_FIXTURES_DIR) + "/" + name, std::ios::binary);
  return std::string(std::istreambuf_iterator<char>(f), {});
}
}  // namespace

// frugal: verifies ISS-157
// frugal: verifies ISS-184
TEST_CASE("c abi 5: scan counts tokenize / extract, errors, buffer = list", "[scan]") {
  const std::string a = "MSH|^~\\&|A\rPID|1||MRN7\rOBX|1|NM|HR||72~73^74|bpm\rOBX|2|ST|T||ab~c", bad = "garbage",
                    b = "MSH|^~\\&|B\rPV1|1|I|BED";
  const char* msgs[] = {a.data(), bad.data(), b.data()};
  const int64_t lens[] = {static_cast<int64_t>(a.size()), static_cast<int64_t>(bad.size()), static_cast<int64_t>(b.size())};
  hl7c_scan_counts t{}, e{}, z{};
  REQUIRE(hl7c_scan_messages(msgs, lens, 3, HL7C_SCAN_TOKENIZE, &t).code == HL7C_OK);
  REQUIRE(hl7c_scan_messages(msgs, lens, 3, HL7C_SCAN_EXTRACT, &e).code == HL7C_OK);
  CHECK((t.messages == 3 && t.errors == 1 && t.segments == 6 && t.obx == 2 && t.values == 3 + 2 && t.numbers == 0 && t.sink == 0));
  CHECK((e.segments == t.segments && e.obx == 2 && e.values == 5 && e.numbers == 3));
  // 72 + 73 + 74, then the ST repetitions "ab" and "c", then the PID and PV1 field sizes
  double hdr = 0;
  for (const std::string& seg : {std::string("1||MRN7"), std::string("1|I|BED")}) hdr += double(seg.size() - std::count(seg.begin(), seg.end(), '|'));
  CHECK(e.sink >= 219 + 3 + hdr);
  CHECK(e.sink <= 219 + 3 + hdr + 6);  // the segment names, if the field walk includes them
  const std::string buf = a + "\r" + b;
  hl7c_scan_counts fb{};
  REQUIRE(hl7c_scan_buffer(buf.data(), static_cast<int64_t>(buf.size()), HL7IO_SPLIT_MSH, HL7C_SCAN_EXTRACT, &fb).code == HL7C_OK);
  CHECK((fb.messages == 2 && fb.errors == 0 && fb.segments == e.segments && fb.values == e.values && fb.sink == e.sink));
  REQUIRE(hl7c_scan_messages(nullptr, nullptr, 0, HL7C_SCAN_TOKENIZE, &z).code == HL7C_OK);
  CHECK((z.messages == 0 && z.segments == 0));
  CHECK(hl7c_scan_messages(msgs, lens, 3, 7, &z).code == HL7C_E_RANGE);
  CHECK(hl7c_scan_messages(msgs, lens, 3, HL7C_SCAN_TOKENIZE, nullptr).code == HL7C_E_ARG);
  CHECK(hl7c_scan_messages(nullptr, lens, 1, HL7C_SCAN_TOKENIZE, &z).code == HL7C_E_ARG);
  CHECK(hl7c_scan_buffer(buf.data(), 1, 99, HL7C_SCAN_TOKENIZE, &z).code == HL7C_E_RANGE);
}

namespace {
// Lexical segment count of one record: non-empty pieces between CR / LF (the bench oracle, eval/benches/run_bench.py _lexical_counts).
std::int64_t lexical_segments(const std::string& r) {
  std::int64_t n = 0;
  bool in = false;
  for (char ch : r) {
    const bool sep = ch == '\r' || ch == '\n';
    if (!sep && !in) ++n;
    in = !sep;
  }
  return n;
}

// pure == the lexical oracle (accepted messages) and == HL7C_SCAN_TOKENIZE's segments/errors, with nothing else counted;
// the old modes unchanged. Per message, by list and by buffer.
void check_pure_scan(const std::string& text) {
  std::vector<std::pair<int64_t, int64_t>> spans;
  REQUIRE(hl7core::split_buffer(text, hl7core::SplitMode::msh, spans));   // frugal: ISS-409
  const int64_t n = static_cast<int64_t>(spans.size());
  std::vector<int64_t> off, len;
  for (const auto& sp : spans) {
    off.push_back(sp.first);
    len.push_back(sp.second);
  }
  std::vector<const char*> ptr;
  for (int64_t i = 0; i < n; ++i) ptr.push_back(text.data() + off[static_cast<std::size_t>(i)]);
  std::int64_t want_seg = 0, want_err = 0;
  for (int64_t i = 0; i < n; ++i) {
    hl7c_scan_counts one{}, pure{};
    REQUIRE(hl7c_scan_messages(&ptr[static_cast<std::size_t>(i)], &len[static_cast<std::size_t>(i)], 1, HL7C_SCAN_TOKENIZE, &one).code == HL7C_OK);
    REQUIRE(hl7c_scan_messages(&ptr[static_cast<std::size_t>(i)], &len[static_cast<std::size_t>(i)], 1, HL7C_SCAN_TOKENIZE_PURE, &pure).code == HL7C_OK);
    REQUIRE((pure.messages == 1 && pure.errors == one.errors && pure.segments == one.segments));
    CHECK((pure.obx == 0 && pure.values == 0 && pure.numbers == 0 && pure.sink == 0));
    if (one.errors) {
      ++want_err;
    } else {
      const std::int64_t lex = lexical_segments(std::string(ptr[static_cast<std::size_t>(i)], static_cast<std::size_t>(len[static_cast<std::size_t>(i)])));
      CHECK(pure.segments == lex);
      want_seg += lex;
    }
  }
  hl7c_scan_counts pl{}, pb{}, tk{};
  REQUIRE(hl7c_scan_messages(ptr.data(), len.data(), n, HL7C_SCAN_TOKENIZE_PURE, &pl).code == HL7C_OK);
  REQUIRE(hl7c_scan_buffer(text.data(), static_cast<int64_t>(text.size()), HL7IO_SPLIT_MSH, HL7C_SCAN_TOKENIZE_PURE, &pb).code == HL7C_OK);
  REQUIRE(hl7c_scan_buffer(text.data(), static_cast<int64_t>(text.size()), HL7IO_SPLIT_MSH, HL7C_SCAN_TOKENIZE, &tk).code == HL7C_OK);
  CHECK((pl.messages == n && pl.errors == want_err && pl.segments == want_seg));
  CHECK((pb.messages == pl.messages && pb.errors == pl.errors && pb.segments == pl.segments && pb.obx == 0 && pb.values == 0));
  CHECK((tk.segments == want_seg && tk.errors == want_err));  // the old mode: same segments, and it still counts values
}
}  // namespace

// frugal: verifies ISS-180
// frugal: verifies ISS-184
TEST_CASE("c abi 5 additive: pure tokenize scan = lexical segment counts, no value work", "[scan]") {
  // mode 2 is accepted, an unknown mode is still a range error, nothing but messages/errors/segments is written
  const std::string a = "MSH|^~\\&|A\rPID|1||MRN7\rOBX|1|NM|HR||72~73^74|bpm\rOBX|2|ST|T||ab~c", bad = "garbage";
  const char* msgs[] = {a.data(), bad.data()};
  const int64_t lens[] = {static_cast<int64_t>(a.size()), static_cast<int64_t>(bad.size())};
  hl7c_scan_counts p{}, t{};
  p.sink = 9;  // overwritten, not accumulated
  REQUIRE(hl7c_scan_messages(msgs, lens, 2, HL7C_SCAN_TOKENIZE_PURE, &p).code == HL7C_OK);
  CHECK((p.messages == 2 && p.errors == 1 && p.segments == 4 && p.obx == 0 && p.values == 0 && p.numbers == 0 && p.sink == 0));
  REQUIRE(hl7c_scan_messages(msgs, lens, 2, HL7C_SCAN_TOKENIZE, &t).code == HL7C_OK);  // old mode unchanged
  CHECK((t.segments == 4 && t.obx == 2 && t.values == 5 && t.numbers == 0));
  CHECK(hl7c_scan_messages(msgs, lens, 2, 3, &p).code == HL7C_E_RANGE);
  CHECK(hl7c_scan_messages(msgs, lens, 2, HL7C_SCAN_TOKENIZE_PURE, nullptr).code == HL7C_E_ARG);
  CHECK(hl7c_scan_buffer(a.data(), 1, 99, HL7C_SCAN_TOKENIZE_PURE, &p).code == HL7C_E_RANGE);
  hl7c_scan_counts z{};
  REQUIRE(hl7c_scan_messages(nullptr, nullptr, 0, HL7C_SCAN_TOKENIZE_PURE, &z).code == HL7C_OK);
  CHECK((z.messages == 0 && z.segments == 0));
  for (const char* f : {"extract_edge.hl7", "records_edge.hl7"}) {
    INFO(f);
    check_pure_scan(fixture_text(f));
  }
  // bench corpus samples (synthetic, generated, not tracked): the first 400 KB of each file when present
  for (const char* c : {"adt", "alarm", "lab", "mixed", "vitals", "waveform"}) {
    std::ifstream in(std::string(HL7CORE_BENCH_CORPUS_DIR) + "/" + c + ".hl7", std::ios::binary);
    if (!in) continue;
    std::string txt(400 * 1024, '\0');
    in.read(txt.data(), static_cast<std::streamsize>(txt.size()));
    txt.resize(static_cast<std::size_t>(in.gcount()));
    INFO(c);
    check_pure_scan(txt);
  }
}
