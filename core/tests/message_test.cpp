#include <catch2/catch_test_macros.hpp>

#include <cstring>
#include <string>
#include <type_traits>
#include <vector>

#include "hl7core/message.hpp"
#include "test_util.hpp"

using namespace hl7core;
using std::string;
using std::string_view;

static string emitted(const Message& m) {
  string s;
  m.emit(s);
  return s;
}

// frugal: verifies REQ-013
TEST_CASE("message default separators and field numbering") {
  const string buf = "MSH|^~\\&|SND|FAC|RCV|RF|20240101||ORU^R01|42|P|2.3\rPID|1||X1^^^H~Y2\rOBX|1|NM|X||1.5\r";
  Message m;
  REQUIRE(parse(buf, m).ok());
  REQUIRE(m.segment_count() == 3);
  CHECK(m.separators().field == '|');
  CHECK(m.separators().comp == '^');
  CHECK(m.separators().rep == '~');
  CHECK(m.separators().esc == '\\');
  CHECK(m.separators().sub == '&');
  CHECK(m.segment_name(0) == "MSH");
  CHECK(m.segment_name(1) == "PID");
  CHECK(m.field(0, 1) == "|");
  CHECK(m.field(0, 2) == "^~\\&");
  CHECK(m.field(0, 3) == "SND");
  CHECK(m.field(0, 9) == "ORU^R01");
  CHECK(m.field(0, 12) == "2.3");
  CHECK(m.field_count(0) == 12);
  CHECK(m.field(1, 1) == "1");
  CHECK(m.field(1, 2) == "");
  CHECK(m.field(1, 3) == "X1^^^H~Y2");
  CHECK(m.field_count(1) == 3);
  CHECK(m.field(2, 5) == "1.5");
  CHECK(m.field(2, 6) == "");  // out of range
  CHECK(m.field(2, 0) == "");
  CHECK(m.field(9, 1) == "");
  CHECK(m.segment(2) == "OBX|1|NM|X||1.5");
}

// frugal: verifies REQ-013
TEST_CASE("message custom encoding characters and defaulted subcomponent") {
  Message m;
  REQUIRE(parse("MSH|#*~\\&|A|B\rPID|1", m).ok());  // fifth character is the truncation char, ignored
  CHECK(m.separators().comp == '#');
  CHECK(m.separators().rep == '*');
  CHECK(m.separators().esc == '~');
  CHECK(m.separators().sub == '\\');
  CHECK(m.field(0, 2) == "#*~\\&");
  REQUIRE(parse("MSH|^~\\|A", m).ok());  // three characters: subcomponent defaults to '&'
  CHECK(m.separators().sub == '&');
  REQUIRE(parse("MSH#^~\\&#A#B", m).ok());  // other field separator
  CHECK(m.separators().field == '#');
  CHECK(m.field(0, 1) == "#");
  CHECK(m.field(0, 3) == "A");
}

// frugal: verifies REQ-013
TEST_CASE("message truncated and malformed MSH return error values with positions") {
  Message m;
  Status s = parse("MSH|^~", m);
  CHECK(s.code == Err::msh_too_short);
  CHECK(s.pos == 6);
  CHECK(m.segment_count() == 0);
  CHECK(parse("MSH", m).code == Err::msh_too_short);
  CHECK(parse("MSH|", m).code == Err::msh_too_short);
  CHECK(parse("MSH|\rPID|1", m).code == Err::msh_too_short);
  CHECK(parse("MSH||A|B", m).code == Err::msh_too_short);
  CHECK(parse("MSH|ABCD|A", m).code == Err::bad_separators);   // alphanumeric encoding characters
  CHECK(parse("MSH|^^\\&|A", m).code == Err::bad_separators);  // duplicate
  CHECK(parse("MSH|^~\\&&&&|A", m).code == Err::bad_separators);  // too many
  CHECK(parse("MSH|^~|&|A", m).code == Err::msh_too_short);
  CHECK(parse("MSH&^~\\&A", m).code == Err::bad_separators);  // defaulted '&' equals the field separator
  CHECK(parse("", m).code == Err::empty);
  CHECK(parse("\xEF\xBB\xBF", m).code == Err::empty);
}

// frugal: verifies REQ-010
TEST_CASE("message not-MSH start reports the byte position") {
  Message m;
  Status s = parse("PID|1\rOBX|1", m);
  CHECK(s.code == Err::not_msh);
  CHECK(s.pos == 0);
  s = parse("MSXX|^~\\&", m);
  CHECK(s.code == Err::not_msh);
  CHECK(s.pos == 2);
  s = parse("msh|^~\\&|A", m);
  CHECK(s.code == Err::not_msh);
  CHECK(s.pos == 0);
  s = parse("MSHX^~\\&|A", m);
  CHECK(s.code == Err::not_msh);
  CHECK(s.pos == 3);
  s = parse("\xEF\xBB\xBFPID|1", m);  // position is in the original buffer, after the BOM
  CHECK(s.code == Err::not_msh);
  CHECK(s.pos == 3);
}

// frugal: verifies REQ-013
TEST_CASE("message strips a UTF-8 BOM and MLLP framing") {
  const string core = "MSH|^~\\&|A|B\rPID|1\r";
  const string cases[] = {"\xEF\xBB\xBF" + core, "\x0B" + core + "\x1C\x0D", "\x0B" + core + "\x1C",
                          "\xEF\xBB\xBF\x0B" + core + "\x1C\x0D",
                          core + "\x1C\x0D",  // trailing frame bytes alone are stripped too
                          core};                // a plain trailing CR is a terminator, not framing
  Message m;  // views the case strings: they outlive every use
  for (const string& c : cases) {
    REQUIRE(parse(c, m).ok());
    CHECK(m.body() == core);
    CHECK(m.segment_count() == 2);
  }
  CHECK(parse("\x0B\x1C\x0D", m).code == Err::empty);
}

// frugal: verifies REQ-014
TEST_CASE("message terminators CR LF CRLF and empty segments are preserved") {
  Message m;
  REQUIRE(parse("MSH|^~\\&|A\rPID|1\nOBX|1\r\nZZZ|1", m).ok());
  CHECK(m.segment_count() == 4);
  CHECK(m.segment(1) == "PID|1");
  CHECK(m.segment(2) == "OBX|1");
  CHECK(m.segment(3) == "ZZZ|1");
  REQUIRE(parse("MSH|^~\\&|A\r\r\n\n\rPID|1\r\r", m).ok());  // empty segments never appear
  CHECK(m.segment_count() == 2);
  CHECK(m.segment(1) == "PID|1");
  CHECK(emitted(m) == "MSH|^~\\&|A\r\r\n\n\rPID|1\r\r");
  REQUIRE(parse("MSH|^~\\&\rPID\rPID|\rPID||", m).ok());
  CHECK(m.field_count(1) == 0);
  CHECK(m.field_count(2) == 1);
  CHECK(m.field_count(3) == 2);
  CHECK(m.segment_name(1) == "PID");
  CHECK(m.segment_name(2) == "PID");
}

// frugal: verifies REQ-014
TEST_CASE("message emit equals the body for built samples") {
  Message m;  // one Message reused across parses
  for (const string& s : testutil::samples()) {
    const Status st = parse(s, m);
    if (!st.ok()) continue;
    CHECK(emitted(m) == string(m.body()));
    CHECK(string(m.body()) == s);
  }
  // Every sample must at least include accepted and exercised shapes.
  const string first = testutil::samples()[0];
  REQUIRE(parse(first, m).ok());
  CHECK(m.field(2, 5) == "1.5~2.5^3");
}

// frugal: verifies REQ-014
TEST_CASE("message emit equals the input for every fixture record") {
  Message m;
  std::size_t checked = 0;
  for (const char* name : testutil::kFixtureFiles) {
    const string data = testutil::read_fixture(name);
    REQUIRE_FALSE(data.empty());
    RecordSplitter sp(data);
    string_view rec;
    while (sp.next(rec)) {
      const Status st = parse(rec, m);
      if (!st.ok()) continue;
      ++checked;
      CHECK(emitted(m) == rec);
    }
  }
  CHECK(checked > 10);
}

// frugal: verifies REQ-014
TEST_CASE("message rejects buffers over 4 GiB without reading them") {
  // A view with a huge size over a tiny buffer: parse must return before touching any byte.
  const char c = 'M';
  Message m;
  const string_view huge(&c, static_cast<std::size_t>(1) << 32);
  CHECK(parse(huge, m).code == Err::too_large);
}

// frugal: verifies REQ-036
TEST_CASE("status text and quarantine fields never carry input bytes") {
  const string canary = "CANARYZZ";
  const string good = "MSH|^~\\&|" + canary + "|" + canary + "\rPID|" + canary + "||" + canary + "\rOBX|" + canary;
  const string bad[] = {
      "PID|" + canary,
      "MSH|" + canary,
      "MSH|^~|" + canary,
      "MSH|" + canary + "|" + canary,
      "MSHX" + canary,
      canary,
  };
  const Err all[] = {Err::ok, Err::empty, Err::not_msh, Err::msh_too_short, Err::bad_separators, Err::too_large};
  for (Err e : all) {
    CHECK(string(status_name(e)).find(canary) == string::npos);
    for (const char* p = status_name(e); *p; ++p) CHECK(((*p >= 'a' && *p <= 'z') || *p == '_'));
  }
  Message m;
  CHECK(parse(good, m).ok());
  CHECK(string(status_name(parse(good, m))).find(canary) == string::npos);
  std::vector<string_view> recs{good, bad[0], bad[1], bad[2], bad[3], bad[4], bad[5], good};
  std::vector<Quarantine> q;
  std::size_t oks = 0;
  parse_batch(string_view(good), recs, m, [&](std::size_t, const Message&) { ++oks; },
              [&](const Quarantine& x) { q.push_back(x); });
  CHECK(oks == 2);
  REQUIRE(q.size() == 6);
  for (const Quarantine& x : q) {
    const string name = status_name(x.status);
    CHECK(name.find(canary) == string::npos);
    CHECK(x.status.pos <= x.length);
    CHECK_FALSE(x.status.ok());
  }
  // Quarantine is a plain aggregate of integers and a Status: no pointer or string members can hold input.
  static_assert(std::is_trivially_copyable_v<Quarantine> && std::is_trivially_destructible_v<Quarantine>,
                "Quarantine must be plain integers and a Status");
}

// frugal: verifies REQ-015
TEST_CASE("parse_batch yields every good message and quarantines the bad ones in order") {
  const string a = "MSH|^~\\&|A|B\rPID|1";
  const string b = "MSH|^~";
  const string c = "PID|1\rOBX|1";
  const string d = "MSH|^~\\&|D\rPID|2\rOBX|1";
  const string e = "MSH|ABCD|x";
  const string f = "MSH|^~\\&|F";
  const string all = a + b + c + d + e + f;  // contiguous so offsets are meaningful
  const string_view base(all);
  std::vector<string_view> recs{base.substr(0, a.size()),
                                base.substr(a.size(), b.size()),
                                base.substr(a.size() + b.size(), c.size()),
                                base.substr(a.size() + b.size() + c.size(), d.size()),
                                base.substr(a.size() + b.size() + c.size() + d.size(), e.size()),
                                base.substr(all.size() - f.size())};
  Message m;
  std::vector<std::size_t> good;
  std::vector<std::size_t> segs;
  std::vector<Quarantine> q;
  parse_batch(base, recs, m,
              [&](std::size_t i, const Message& mm) {
                good.push_back(i);
                segs.push_back(mm.segment_count());
              },
              [&](const Quarantine& x) { q.push_back(x); });
  CHECK(good == std::vector<std::size_t>{0, 3, 5});
  CHECK(segs == std::vector<std::size_t>{2, 3, 1});
  REQUIRE(q.size() == 3);
  CHECK(q[0].index == 1);
  CHECK(q[0].offset == a.size());
  CHECK(q[0].length == b.size());
  CHECK(q[0].status.code == Err::msh_too_short);
  CHECK(q[1].index == 2);
  CHECK(q[1].status.code == Err::not_msh);
  CHECK(q[2].index == 4);
  CHECK(q[2].status.code == Err::bad_separators);
  // a record outside the base buffer gets no offset
  const string other = "PID|1";
  std::vector<string_view> r2{other};
  std::size_t off = 0;
  parse_batch(base, r2, m, [](std::size_t, const Message&) {}, [&](const Quarantine& x) { off = x.offset; });
  CHECK(off == kNoOffset);
}

// frugal: verifies DES-018
TEST_CASE("message for_each_field yields exactly the field() views in order for every segment, MSH numbering included") {
  std::vector<string> pool = testutil::samples();
  for (const char* f : testutil::kFixtureFiles) {
    std::size_t taken = 0;
    for (string& r : testutil::fixture_records(f)) {
      if (taken++ < 25) pool.push_back(std::move(r));
    }
  }
  pool.push_back("MSH|^~\\&|a\rMSH|b|c\rMSH|\rPID\r|x\rOBX||\rOBX|1|NM|x||1~2^3\rPV1|1|\r\rZ|");
  pool.push_back("MSH|^~\\&|\rMSH|^~\\&\rPID|||||");
  std::size_t segments = 0, fields = 0;
  for (const string& s : pool) {
    Message m;
    if (!parse(s, m).ok()) continue;
    for (std::size_t i = 0; i < m.segment_count(); ++i) {
      std::size_t next = 1;
      m.for_each_field(i, [&](std::size_t n, string_view v) {
        REQUIRE(n == next);
        REQUIRE(v.data() == m.field(i, n).data());
        REQUIRE(v == m.field(i, n));
        ++next;
      });
      REQUIRE(next == m.field_count(i) + 1);
      ++segments;
      fields += m.field_count(i);
    }
    bool called = false;
    m.for_each_field(m.segment_count(), [&](std::size_t, string_view) { called = true; });
    CHECK_FALSE(called);
  }
  CHECK(segments > 100);
  CHECK(fields > 1000);
}
