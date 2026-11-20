#include <catch2/catch_test_macros.hpp>

#include <cstdlib>
#include <cstring>
#include <memory>
#include <random>
#include <regex>
#include <string>
#include <unistd.h>
#include <vector>

#include "hl7core/io/split.hpp"
#include "hl7core/io/split.h"
#include "hl7core/io/mapped_file.hpp"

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
// frugal: verifies ISS-307
// frugal: verifies ISS-216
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
  // find_boundary: every tier it has in this build equals the scalar tier from every scan start, on streams long enough for the
  // 32-byte block pairs and the memchr jump (long LF-free runs), in exact-size heap buffers (a read past the end is an ASan finding).
  for (int i = 0; i < kStreams / 10; ++i) {
    string d;
    const int n = static_cast<int>(rng() % 160);
    for (int k = 0; k < n; ++k) d += rng() % 40 ? tok[rng() % 8] : string(rng() % 400, 'x');
    const auto buf = std::make_unique<char[]>(d.size() ? d.size() : 1);
    if (!d.empty()) std::memcpy(buf.get(), d.data(), d.size());
    INFO("stream size " << d.size());
    for (std::size_t from = 0; from <= d.size(); ++from) {
      const std::size_t want = detail::find_boundary<SimdTier::scalar>(buf.get(), d.size(), from);
      detail::for_each_tier<detail::kBoundaryTiers>([&](auto t) {
        INFO("tier " << static_cast<unsigned>(decltype(t)::value) << " from " << from);
        REQUIRE(detail::find_boundary<decltype(t)::value>(buf.get(), d.size(), from) == want);
      });
    }
  }
}

#if defined(HL7CORE_HAVE_AVX2)
// frugal: verifies ISS-410
TEST_CASE("corpus find_boundary: forced kJump 1, 8 and 64 give the scalar result") {
  std::mt19937_64 rng(410);
  const char* tok[] = {"\r", "\n", "\r\n", "A", "B", "  ", "\r\r", "MSH|x"};
  constexpr int kStreams = 300;  // named iteration count, not hardware tuned
  for (int i = 0; i < kStreams; ++i) {
    string d;
    const int n = static_cast<int>(rng() % 160);
    for (int k = 0; k < n; ++k) d += rng() % 40 ? tok[rng() % 8] : string(rng() % 900, 'x');  // long LF-free runs reach the memchr jump at every kJump
    const auto buf = std::make_unique<char[]>(d.size() ? d.size() : 1);
    if (!d.empty()) std::memcpy(buf.get(), d.data(), d.size());
    INFO("stream size " << d.size());
    for (std::size_t from = 0; from <= d.size(); from += 1 + (from > 64 ? 6 : 0)) {
      const std::size_t want = detail::find_boundary<SimdTier::scalar>(buf.get(), d.size(), from);
      INFO("from " << from);
      REQUIRE(detail::find_boundary_avx2_jump<1>(buf.get(), d.size(), from) == want);
      REQUIRE(detail::find_boundary_avx2_jump<8>(buf.get(), d.size(), from) == want);
      REQUIRE(detail::find_boundary_avx2_jump<64>(buf.get(), d.size(), from) == want);
    }
  }
}
#endif

// frugal: verifies ISS-216
TEST_CASE("corpus find_boundary tiers equal scalar on every buffer misalignment 0..31") {
  std::mt19937_64 rng(4242);
  const char* tok[] = {"\r", "\n", "\r\n", "A", "B", "  ", "\r\r", "MSH|x"};
  constexpr int kStreams = 3000 / 100;  // named iteration count, not hardware tuned
  for (int i = 0; i < kStreams; ++i) {
    string d;
    const int n = static_cast<int>(rng() % 160);
    for (int k = 0; k < n; ++k) d += rng() % 40 ? tok[rng() % 8] : string(rng() % 400, 'x');
    for (std::size_t off = 0; off < 32; ++off) {
      // buf + off ends exactly at the allocation end, so a read past it is an ASan finding
      const auto raw = std::make_unique<char[]>(d.size() + off + (d.empty() && !off));
      char* const p = raw.get() + off;
      if (!d.empty()) std::memcpy(p, d.data(), d.size());
      INFO("stream size " << d.size() << " off " << off);
      for (std::size_t from = 0; from <= d.size(); ++from) {
        const std::size_t want = detail::find_boundary<SimdTier::scalar>(p, d.size(), from);
        detail::for_each_tier<detail::kBoundaryTiers>([&](auto t) {
          INFO("tier " << static_cast<unsigned>(decltype(t)::value) << " from " << from);
          REQUIRE(detail::find_boundary<decltype(t)::value>(p, d.size(), from) == want);
        });
      }
    }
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

// RecordSplitter on masks (S5-R): records (pointer and size) and the three counters equal the original memchr-per-LF algorithm, kept here as the reference,
// on random terminator soup of every length up to 300 and long inputs (long segments take the memchr jump), in exact-size buffers.
// frugal: verifies REQ-016
namespace {
struct RefSplitter {  // the algorithm of RecordSplitter before the mask scan
  string_view data_;
  std::size_t pos_ = 0;
  SeparatorCounts counts_{};
  bool next(string_view& rec) {
    const char* const base = data_.data();
    const std::size_t n = data_.size();
    while (pos_ < n) {
      const std::size_t start = pos_;
      std::size_t piece_end = n, resume = n, scan = start;
      while (scan < n) {
        const void* q = std::memchr(base + scan, '\n', n - scan);
        if (!q) break;
        const std::size_t k = static_cast<std::size_t>(static_cast<const char*>(q) - base);
        const std::size_t run_start = (k > start && base[k - 1] == '\r') ? k - 1 : k;
        std::size_t e = k + 1, terms = 1;
        for (;;) {
          if (e < n && base[e] == '\n') { ++e; ++terms; }
          else if (e + 1 < n && base[e] == '\r' && base[e + 1] == '\n') { e += 2; ++terms; }
          else break;
        }
        if (terms >= 2) {
          piece_end = run_start;
          resume = e;
          const std::size_t len = e - run_start;
          if (terms == 2 && len == 2) ++counts_.lf_lf;
          else if (terms == 2 && len == 4) ++counts_.crlf_crlf;
          else ++counts_.other;
          break;
        }
        scan = k + 1;
      }
      pos_ = resume;
      std::size_t b = start, e = piece_end;
      while (b < e && (base[b] == '\r' || base[b] == '\n')) ++b;
      while (e > b && (base[e - 1] == '\r' || base[e - 1] == '\n')) --e;
      if (e > b) {
        rec = string_view(base + b, e - b);
        return true;
      }
    }
    return false;
  }
};
void same_as_reference(string_view text) {
  RefSplitter a{text};
  RecordSplitter b(text);
  string_view ra, rb;
  for (;;) {
    const bool x = a.next(ra), y = b.next(rb);
    REQUIRE(x == y);
    if (!x) break;
    REQUIRE(ra.data() == rb.data());
    REQUIRE(ra.size() == rb.size());
  }
  REQUIRE(a.counts_.lf_lf == b.counts().lf_lf);
  REQUIRE(a.counts_.crlf_crlf == b.counts().crlf_crlf);
  REQUIRE(a.counts_.other == b.counts().other);
}
}  // namespace

TEST_CASE("corpus split equals the memchr form on terminator soup of every length, density and terminator mix") {
  std::mt19937_64 g(0x7EC0);
  for (unsigned round = 0; round < 80000; ++round) {
    const std::size_t n = round % 5 ? g() % 300 : 300 + g() % 6000;
    const unsigned dens = 2 + g() % (round % 7 ? 8 : 300);
    const auto buf = std::make_unique<char[]>(n ? n : 1);
    for (std::size_t i = 0; i < n; ++i) {
      const unsigned x = g() % dens;
      buf[i] = x == 0 ? '\n' : x == 1 ? '\r' : 'a';
    }
    same_as_reference(string_view(buf.get(), n));
  }
  // an LF-LF, CRLF-CRLF and odd chain placed at every position of a 200-byte text (block edges at 31/32, 63/64, ...)
  for (const char* chain : {"\n\n", "\r\n\r\n", "\n\r\n", "\r\n\n", "\n\n\n", "\r\n\r\n\r\n", "\n\r\r\n"})
    for (std::size_t at = 0; at + 8 < 200; ++at) {
      string t(200, 'a');
      t.replace(at, std::strlen(chain), chain);
      const auto buf = std::make_unique<char[]>(t.size());
      std::memcpy(buf.get(), t.data(), t.size());
      same_as_reference(string_view(buf.get(), t.size()));
    }
}

// frugal: verifies ISS-309
TEST_CASE("framing split_buffer per mode (auto, blank, mllp, msh, trimming, unknown mode)") {
  auto spans = [](const string& buf, SplitMode mode) {
    std::vector<std::pair<std::int64_t, std::int64_t>> sp;
    REQUIRE(split_buffer(buf, mode, sp));
    Recs out;
    for (const auto& [o, l] : sp) out.push_back(buf.substr(static_cast<std::size_t>(o), static_cast<std::size_t>(l)));
    return out;
  };
  const string a = "MSH|^~\\&|A\rPID|1\r", b = "MSH|^~\\&|B\rOBX|1\r";
  const Recs two{"MSH|^~\\&|A\rPID|1", "MSH|^~\\&|B\rOBX|1"};
  CHECK(spans(a + b, SplitMode::msh) == two);
  CHECK(spans(a + "\n\n  \n" + b, SplitMode::automatic) == two);
  CHECK(spans(a + "\n\n" + b + "\n\n", SplitMode::blank) == two);
  CHECK(spans(a + b, SplitMode::blank).size() == 1);  // no blank line: one record
  const string mllp = "\x0b" + a + "\x1c\r" + "junk\x0b" + b + "\x1c\r";
  CHECK(spans(mllp, SplitMode::mllp) == two);
  CHECK(spans(mllp, SplitMode::automatic).size() == 2);
  CHECK(spans("\x0b" + a + b, SplitMode::mllp).size() == 1);  // unterminated frame runs to the end
  CHECK(spans("", SplitMode::automatic).empty());
  CHECK(spans("\r\n \n", SplitMode::msh).empty());
  CHECK(spans("  \t MSH|x \r\n\r\n", SplitMode::msh) == Recs{"MSH|x "});  // spaces before the last terminator stay
  std::vector<std::pair<std::int64_t, std::int64_t>> sp;
  CHECK_FALSE(split_buffer("MSH|x", static_cast<SplitMode>(99), sp));
  CHECK(sp.empty());
}

// frugal: verifies ISS-409
TEST_CASE("framing mllp: a frame ends at 0x1C, the next 0x0B or the end; stats count unterminated frames and ignored bytes") {
  using Spans = std::vector<std::pair<std::int64_t, std::int64_t>>;
  auto run = [](const string& buf, SplitMode mode, SplitStats* st) {
    Spans sp;
    REQUIRE(split_buffer(buf, mode, sp, st));
    Recs out;
    for (const auto& [o, l] : sp) out.push_back(buf.substr(static_cast<std::size_t>(o), static_cast<std::size_t>(l)));
    return out;
  };
  const string a = "MSH|^~\\&|A\rPID|1\r", b = "MSH|^~\\&|B\rOBX|1\r";
  const Recs two{"MSH|^~\\&|A\rPID|1", "MSH|^~\\&|B\rOBX|1"};
  SplitStats st{7, 7};
  // a missing end block: the next start block ends the frame, so no message swallows the next one
  CHECK(run("\x0b" + a + "\x0b" + b + "\x1c\r", SplitMode::mllp, &st) == two);
  CHECK((st.unterminated_frames == 1 && st.ignored_bytes == 0));
  // one frame to the end of the buffer
  CHECK(run("\x0b" + a + b, SplitMode::mllp, &st).size() == 1);
  CHECK((st.unterminated_frames == 1 && st.ignored_bytes == 0));
  // well-formed frames: nothing unterminated; CR after 0x1C, CR and LF between frames are not ignored bytes
  CHECK(run("\x0b" + a + "\x1c\r\r\n\n\x0b" + b + "\x1c", SplitMode::mllp, &st) == two);
  CHECK((st.unterminated_frames == 0 && st.ignored_bytes == 0));
  // out-of-frame bytes: "junk" before the first frame, "xx" between frames (their LF is not counted), "z" after the last
  CHECK(run("junk\x0b" + a + "\x1c\rxx\n\x0b" + b + "\x1c\rz", SplitMode::mllp, &st) == two);
  CHECK((st.unterminated_frames == 0 && st.ignored_bytes == 4 + 2 + 1));
  // the other modes report nothing; stats may be null; stats are overwritten, not added to
  st = {7, 7};
  CHECK(run(a + b, SplitMode::msh, &st) == two);
  CHECK((st.unterminated_frames == 0 && st.ignored_bytes == 0));
  CHECK(run("\x0b" + a + "\x1c", SplitMode::mllp, nullptr).size() == 1);
  // auto: mllp only when the first non-whitespace byte is 0x0B; a later stray 0x0B does not select it
  CHECK(run("  \n\x0b" + a + "\x1c", SplitMode::automatic, &st).size() == 1);
  CHECK(run(a + b + "\x0b", SplitMode::automatic, &st).size() == 2);
  CHECK((st.unterminated_frames == 0 && st.ignored_bytes == 0));
}

// The msh scan before the memchr form (ISS-421): every byte tested for "MSH" after a CR or LF; kept as the reference.
namespace {
std::vector<std::pair<std::int64_t, std::int64_t>> msh_per_byte(string_view buf) {
  std::vector<std::pair<std::int64_t, std::int64_t>> spans;
  auto push = [&](std::size_t b, std::size_t e) {
    while (b < e && (buf[b] == '\r' || buf[b] == '\n' || buf[b] == ' ' || buf[b] == '\t')) ++b;
    for (std::size_t k = e; k > b; --k) {
      const char c = buf[k - 1];
      if (c == '\r' || c == '\n') e = k - 1;
      else if (c != ' ' && c != '\t') break;
    }
    std::size_t k = b;
    while (k < e && (buf[k] == ' ' || buf[k] == '\t')) ++k;
    if (k < e) spans.emplace_back(static_cast<std::int64_t>(b), static_cast<std::int64_t>(e - b));
  };
  std::size_t start = 0;
  for (std::size_t i = 0; i + 3 <= buf.size(); ++i) {
    if ((i == 0 || buf[i - 1] == '\r' || buf[i - 1] == '\n') && buf.compare(i, 3, "MSH") == 0) {
      push(start, i);
      start = i;
    }
  }
  push(start, buf.size());
  return spans;
}
}  // namespace

// frugal: verifies ISS-421
TEST_CASE("framing msh mode equals the per-byte scan on random CR/LF/MSH soups and edge buffers") {
  auto same = [](string_view text) {
    const auto buf = std::make_unique<char[]>(text.size() ? text.size() : 1);   // exact-size buffer: reads past the end are caught by ASan
    std::memcpy(buf.get(), text.data(), text.size());
    const string_view v(buf.get(), text.size());
    std::vector<std::pair<std::int64_t, std::int64_t>> got;
    REQUIRE(split_buffer(v, SplitMode::msh, got));
    REQUIRE(got == msh_per_byte(v));
  };
  std::mt19937_64 g(0x1413);
  const char alpha[] = {'\r', '\n', 'M', 'S', 'H', 'a', ' ', '\t'};
  for (unsigned round = 0; round < 60000; ++round) {
    const std::size_t n = round % 4 ? g() % 40 : g() % 600;
    const unsigned mode = round % 3;  // 0: all bytes, 1: CR/LF/"MSH" heavy, 2: CR only or LF only
    string t;
    for (std::size_t i = 0; i < n; ++i) {
      const unsigned x = static_cast<unsigned>(g() % 8);
      if (mode == 1 && g() % 3 == 0) t += "MSH";
      else if (mode == 2) t += x < 2 ? (round % 2 ? '\r' : '\n') : alpha[2 + x % 6];
      else t += alpha[x];
    }
    same(t);
  }
  for (const char* t : {"", "M", "MS", "MSH", "\rMSH", "\nMSH", "\r\nMSH", "MSH\rMSH", "MSH\r", "MSH\r\n", "x\rMSH", "x\rMS", "\r\r\rMSH|1\n\nMSH|2",
                        "MSH|1\rMSH|2\nMSH|3\r\nMSH|4", "  MSH|1\r\n \tMSH|2 \r\n\r\n"})
    same(t);
}

// frugal: verifies ISS-409
TEST_CASE("framing hl7io_split_buffer: count then fill, cap below the count, stats, argument and mode errors") {
  const string a = "MSH|^~\\&|A\rPID|1\r", b = "MSH|^~\\&|B\rOBX|1\r";
  const string buf = "\x0b" + a + "\x0b" + b + "\x1c\r";
  std::int64_t n = -1;
  hl7io_split_stats st{7, 7};
  REQUIRE(hl7io_split_buffer(buf.data(), static_cast<std::int64_t>(buf.size()), HL7IO_SPLIT_MLLP, nullptr, nullptr, 0, &n, &st) == 0);
  CHECK(n == 2);
  CHECK((st.unterminated_frames == 1 && st.ignored_bytes == 0));
  std::int64_t off[2] = {-1, -1}, len[2] = {-1, -1};
  REQUIRE(hl7io_split_buffer(buf.data(), static_cast<std::int64_t>(buf.size()), HL7IO_SPLIT_MLLP, off, len, 2, &n, nullptr) == 0);
  CHECK(n == 2);
  CHECK(buf.substr(static_cast<std::size_t>(off[0]), static_cast<std::size_t>(len[0])) == "MSH|^~\\&|A\rPID|1");
  CHECK(buf.substr(static_cast<std::size_t>(off[1]), static_cast<std::size_t>(len[1])) == "MSH|^~\\&|B\rOBX|1");
  // cap 1 < n: only the first span is written, n still counts all
  off[0] = off[1] = len[0] = len[1] = -1;
  REQUIRE(hl7io_split_buffer(buf.data(), static_cast<std::int64_t>(buf.size()), HL7IO_SPLIT_AUTO, off, len, 1, &n, nullptr) == 0);
  CHECK((n == 2 && off[0] >= 0 && len[0] > 0 && off[1] == -1 && len[1] == -1));
  // the C API equals the C++ API
  std::vector<std::pair<std::int64_t, std::int64_t>> sp;
  REQUIRE(split_buffer(buf, SplitMode::mllp, sp));
  REQUIRE(sp.size() == 2);
  CHECK((sp[0].first == off[0] && sp[0].second == len[0]));
  // argument errors (1) and unknown modes (2)
  CHECK(hl7io_split_buffer(nullptr, 1, HL7IO_SPLIT_MSH, nullptr, nullptr, 0, &n, nullptr) == 1);
  CHECK(hl7io_split_buffer(buf.data(), -1, HL7IO_SPLIT_MSH, nullptr, nullptr, 0, &n, nullptr) == 1);
  CHECK(hl7io_split_buffer(buf.data(), 1, HL7IO_SPLIT_MSH, nullptr, nullptr, -1, &n, nullptr) == 1);
  CHECK(hl7io_split_buffer(buf.data(), 1, HL7IO_SPLIT_MSH, nullptr, len, 1, &n, nullptr) == 1);
  CHECK(hl7io_split_buffer(buf.data(), 1, HL7IO_SPLIT_MSH, off, len, 1, nullptr, nullptr) == 1);
  CHECK(hl7io_split_buffer(buf.data(), 1, 4, off, len, 1, &n, nullptr) == 2);
  CHECK(hl7io_split_buffer(buf.data(), 1, -1, off, len, 1, &n, nullptr) == 2);
  CHECK(hl7io_split_buffer(nullptr, 0, HL7IO_SPLIT_AUTO, nullptr, nullptr, 0, &n, nullptr) == 0);   // empty buffer
  CHECK(n == 0);
}
