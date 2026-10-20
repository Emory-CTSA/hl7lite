#include <catch2/catch_test_macros.hpp>

#include <cstdlib>
#include <random>
#include <regex>
#include <string>
#include <unistd.h>
#include <vector>

#include "hl7core/corpus.hpp"

using namespace hl7core;
using std::string;
using std::string_view;
using Recs = std::vector<string>;

static Recs split(string_view d, SeparatorCounts* c = nullptr) {
  RecordSplitter sp(d);
  Recs out;
  string_view r;
  while (sp.next(r)) {
    // views must point into the buffer (no copies)
    REQUIRE(r.data() >= d.data());
    REQUIRE(r.data() + r.size() <= d.data() + d.size());
    out.emplace_back(r);
  }
  if (c) *c = sp.counts();
  return out;
}

// Independent reference: the SPEC's regex (?:\r?\n){2,}, pieces trimmed of CR/LF, empties dropped.
static Recs reference(const string& d) {
  static const std::regex sep("(?:\r?\n){2,}");
  Recs out;
  auto emit = [&](string p) {
    const auto b = p.find_first_not_of("\r\n");
    if (b == string::npos) return;
    out.push_back(p.substr(b, p.find_last_not_of("\r\n") - b + 1));
  };
  auto it = d.cbegin();
  std::smatch m;
  while (std::regex_search(it, d.cend(), m, sep)) {
    emit(string(it, m[0].first));
    it = m[0].second;
  }
  emit(string(it, d.cend()));
  return out;
}

static const string A = "MSH|^~\\&|A|B\rPID|1";
static const string B = "MSH|^~\\&|C|D\rPID|2";
static const string C = "PID|1\rOBX|1|ST|x||y";

// frugal: verifies REQ-016
TEST_CASE("corpus split on LF LF and CRLF CRLF with counts by separator type") {
  SeparatorCounts c;
  CHECK(split(A + "\n\n" + B + "\n\n" + C, &c) == Recs{A, B, C});
  CHECK(c.lf_lf == 2);
  CHECK(c.crlf_crlf == 0);
  CHECK(c.other == 0);
  CHECK(split(A + "\r\n\r\n" + B + "\r\n\r\n", &c) == Recs{A, B});
  CHECK(c.lf_lf == 0);
  CHECK(c.crlf_crlf == 2);  // the trailing run is a separator too
  CHECK(split(A + "\n\n" + B + "\r\n\r\n" + C + "\r\n\n" + A + "\n\n\n" + B, &c) == Recs{A, B, C, A, B});
  CHECK(c.lf_lf == 1);
  CHECK(c.crlf_crlf == 1);
  CHECK(c.other == 2);
}

// frugal: verifies REQ-016
TEST_CASE("corpus split mixed and longer runs and odd terminator pairs") {
  CHECK(split(A + "\r\n\n" + B) == Recs{A, B});
  CHECK(split(A + "\n\r\n" + B) == Recs{A, B});
  CHECK(split(A + "\n\n\n\n\n" + B) == Recs{A, B});
  CHECK(split(A + "\r\n\r\n\r\n\r\n" + B) == Recs{A, B});
  SeparatorCounts c;
  split(A + "\r\n\n" + B + "\n\r\n" + C, &c);
  CHECK(c.other == 2);
}

// frugal: verifies REQ-016
TEST_CASE("corpus split keeps junk pieces and a trailing partial record and drops empties") {
  CHECK(split(A + "\n\n   \n\n" + B) == Recs{A, "   ", B});
  CHECK(split(A + "\n\n" + B) == Recs{A, B});  // no trailing separator: partial record kept
  CHECK(split("\n\n" + A + "\n\n") == Recs{A});
  CHECK(split("\xA0\n\n" + A) == Recs{"\xA0", A});
  CHECK(split("\n\n\n\n").empty());
  CHECK(split("\r\n\r\n").empty());
  CHECK(split("").empty());
}

// frugal: verifies REQ-016
TEST_CASE("corpus lone CR CRCR and a single newline are not separators") {
  const string one = "MSH|^~\\&|A\rPID|1\nOBX|1";
  CHECK(split(one) == Recs{one});
  CHECK(split("A\r\rB") == Recs{"A\r\rB"});
  CHECK(split("A\rB\r") == Recs{"A\rB"});  // trailing CR trimmed
  CHECK(split("A\r\nB") == Recs{"A\r\nB"});
  CHECK(split("\rA\r") == Recs{"A"});
  CHECK(split("A\r\r\nB") == Recs{"A\r\r\nB"});  // CR then CRLF: a single terminator
  CHECK(split("A\r\r\n\nB") == Recs{"A", "B"});
}

// frugal: verifies REQ-016
TEST_CASE("corpus split matches the canonical vectors of the bench conformance test") {
  const string G1 = "MSH|^~\\&|A|B|C|D|20200101||ADT^A01|1|P|2.5\rPID|1||123||Do\xE9" "e^J\rOBX|1|NM|x||1.5";
  const string B1 = "PID|1||x\rOBX|1|ST|x||y";
  const string B2 = "msh|^~\\&|A|B|C|D|20200101||ADT^A01|9|P|2.5\rPID|1";
  const string B3 = "MSH|^~";
  const Recs tricky = {
      G1 + "\r\n\r\n" + B1 + "\r\n\n" + G1 + "\n\n\n\n" + B2 + "\n\n" + "   " + "\n\n" + B3 + "\r",
      "\n\n" + G1 + "\r\n\r\n" + B3 + "x\r\n",
      "",
      "\xEF\xBB\xBF" + G1 + "\n\n" + B1 + "\rZZZ|1",
      G1 + "\r\n\r\n" + B2 + "\r\n\r\n\r\n" + B1 + "\r\n\r\n",
      G1 + "\n\n" + "\xA0" + "\n\n" + B3 + "\n\n\n" + B1,
      G1 + "\n\r\n" + B3 + "\r\r" + G1 + "\n \n" + B1 + "\r\n\n\r\n\n" + B2 + "\n\n" + B3,
  };
  const auto first = split(tricky[0]);
  CHECK(first == Recs{G1, B1, G1, B2, "   ", B3});
  CHECK(split(tricky[2]).empty());
  CHECK(split(tricky[3])[0] == "\xEF\xBB\xBF" + G1);  // the BOM is not removed
  string big;
  for (int i = 0; i < 400; ++i) big += (i % 50 ? G1 : B3) + "\n\n";
  CHECK(split(big).size() == 400);
  for (const string& t : tricky) CHECK(split(t) == reference(t));
  CHECK(split(big) == reference(big));
}

// frugal: verifies REQ-016
TEST_CASE("corpus split agrees with the regex reference on seeded random terminator soup") {
  std::mt19937_64 rng(777);
  const char* tok[] = {"\r", "\n", "\r\n", "A", "B", "  ", "\r\r", "MSH|x"};
  constexpr int kStreams = 3000;  // named iteration count, not hardware tuned
  for (int i = 0; i < kStreams; ++i) {
    string d;
    const int n = static_cast<int>(rng() % 24);
    for (int k = 0; k < n; ++k) d += tok[rng() % 8];
    const Recs got = split(d);
    INFO("stream size " << d.size());
    REQUIRE(got == reference(d));
  }
}

// frugal: verifies REQ-016
TEST_CASE("corpus MappedFile maps a file, reads an empty one and fails on a missing path") {
  const char* tdir = getenv("TMPDIR");
  string p = string(tdir && *tdir ? tdir : "/tmp") + "/hl7core_corpus_XXXXXX";
  std::vector<char> tmpl(p.begin(), p.end());
  tmpl.push_back('\0');
  const int fd = mkstemp(tmpl.data());
  REQUIRE(fd >= 0);
  const string content = A + "\n\n" + B + "\n\n";
  REQUIRE(write(fd, content.data(), content.size()) == static_cast<ssize_t>(content.size()));
  close(fd);
  {
    MappedFile f;
    REQUIRE(f.open(tmpl.data()));
    CHECK(f.view() == content);
    CHECK(split(f.view()) == Recs{A, B});
    MappedFile g = std::move(f);
    CHECK(g.view() == content);
    CHECK(f.view().empty());
  }
  REQUIRE(truncate(tmpl.data(), 0) == 0);
  MappedFile e;
  REQUIRE(e.open(tmpl.data()));
  CHECK(e.view().empty());
  CHECK(split(e.view()).empty());
  CHECK_FALSE(e.open("/nonexistent/hl7core/none.hl7"));
  unlink(tmpl.data());
}
