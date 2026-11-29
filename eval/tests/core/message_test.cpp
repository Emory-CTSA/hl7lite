#include <catch2/catch_test_macros.hpp>

#include <cstring>
#include <memory>
#include <string>
#include <type_traits>
#include <vector>

#include "hl7core/parse/parse_batch.hpp"
#include "hl7core/parse/parsers/message.hpp"
#include "hl7core/parse/parsers/text.hpp"
#include "test_util.hpp"
#include "text_helpers.hpp"

using namespace hl7core;
using std::string;
using std::string_view;

static string emitted(const Message& m) {
  string s;
  testutil::emit(m, s);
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
  // frugal: verifies ISS-152  non-ASCII separator bytes (here U+00E9 as MSH-2's first two bytes, or a high field separator)
  CHECK(parse("MSH|\xC3\xA9~\\&|A", m).code == Err::bad_separators);
  CHECK(parse("MSH|\xC3\xA9~\\&|A", m).pos == 4);
  CHECK(parse("MSH\xA9^~\\&\xA9" "A", m).code == Err::bad_separators);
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

// frugal: verifies REQ-015
TEST_CASE("parse_batch out-of-tree style: empty batch, options overload, Quarantine fields, empty base") {
  Message m;
  std::size_t calls = 0;
  const BatchReport e = parse_batch(string_view(), std::span<const string_view>(), m, [&](std::size_t, const Message&) { ++calls; },
                                    [&](const Quarantine&) { ++calls; });
  CHECK((e.records == 0 && e.parsed == 0 && e.quarantined == 0 && !e.error && calls == 0));
  const string good = "MSH|^~\\&|A|B\rPID|1", bad = "PID|1";
  std::vector<string_view> recs{good, bad};
  std::vector<Quarantine> q;
  const BatchReport r = parse_batch(string_view(), recs, m, [&](std::size_t i, const Message&) { calls += i + 1; },
                                    [&](const Quarantine& x) { q.push_back(x); }, ParseOptions{false});
  CHECK((r.records == 2 && r.parsed == 1 && r.quarantined == 1 && calls == 1));
  REQUIRE(q.size() == 1);
  static_assert(std::is_same_v<decltype(Quarantine::index), std::size_t> && std::is_same_v<decltype(Quarantine::offset), std::size_t> &&
                std::is_same_v<decltype(Quarantine::length), std::size_t> && std::is_same_v<decltype(Quarantine::status), Status>);
  CHECK(q[0].index == 1);
  CHECK(q[0].length == bad.size());
  CHECK(q[0].offset == kNoOffset);  // empty base: nothing is inside it
  CHECK(q[0].status.code == Err::not_msh);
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

// has_escape() (REQ-046, DES-025): the escape character occurs outside the encoding-characters field (MSH-2).
namespace {
// Independent reference: the first byte at or after index 4 that is the field separator or CR/LF ends MSH-2; search the rest for the escape character.
bool ref_has_escape(string_view body) {
  const char fs = body[3];
  std::size_t ek = 4;
  while (ek < body.size() && body[ek] != fs && body[ek] != '\r' && body[ek] != '\n') ++ek;
  const char esc = body[4 + 2];  // MSH-2 is comp, rep, esc, ...
  return body.find(esc, ek) != string_view::npos;
}
// parse with every scan kernel this build has (and the default entry point); each must agree with the reference
void check_escape(const string& text, const char* what) {
  const auto buf = std::make_unique<char[]>(text.size());
  std::memcpy(buf.get(), text.data(), text.size());
  const string_view in(buf.get(), text.size());
  Message m;
  for (const detail::Scan k : {detail::Scan::scalar, detail::Scan::sse2, detail::Scan::avx2}) {
    if (!detail::scan_available(k)) continue;
    const Status st = detail::parse_as(k, in, m);
    if (!st.ok()) return;  // not a message
    const bool want = ref_has_escape(m.body());
    if (m.has_escape() != want) {
      INFO(what << ": scan " << static_cast<int>(k) << " size " << text.size() << " want " << want);
    }
    REQUIRE(m.has_escape() == want);
  }
  if (parse(in, m).ok()) REQUIRE(m.has_escape() == ref_has_escape(m.body()));
}
}  // namespace

// frugal: verifies REQ-046
TEST_CASE("has_escape equals a search past MSH-2 for every fixture record and sample, in every scan kernel") {
  std::size_t checked = 0, with = 0;
  for (const char* name : testutil::kFixtureFiles)
    for (const string& rec : testutil::fixture_records(name)) {
      check_escape(rec, name);
      Message m;
      if (parse(rec, m).ok()) {
        ++checked;
        with += m.has_escape();
      }
    }
  for (const string& s : testutil::samples()) check_escape(s, "sample");
  CHECK(checked > 10);
  INFO("messages with an escape: " << with << " of " << checked);
}

// frugal: verifies REQ-046
TEST_CASE("has_escape: an escape at every position of the body, CR LF and CRLF, small and block-sized messages") {
  for (const char* term : {"\r", "\n", "\r\n"}) {
    const string head = string("MSH|^~\\&|SND|FAC") + term + "PID|1||X1" + term + "OBX|1|ST|T||";
    for (std::size_t len = 0; len <= 140; ++len) {
      string base = head + string(len, 'x');
      check_escape(base, "no escape");  // MSH-2 alone: false
      for (std::size_t at = head.size() - 12; at < base.size(); ++at) {
        string s = base;
        s[at] = '\\';
        check_escape(s, "one escape");
      }
    }
  }
}

// frugal: verifies REQ-046
TEST_CASE("has_escape: non-default escape characters and encoding fields of 3, 4 and 5 characters") {
  struct Enc { const char* enc; char esc; };
  for (const Enc e : {Enc{"^~!&", '!'}, Enc{"#*~@&", '~'}, Enc{"^~\\", '\\'}, Enc{"^~\\&\\", '\\'}, Enc{"^~\\&#", '\\'}, Enc{"@!#$%", '#'}}) {
    for (const char fs : {'|', '+'}) {
      const string hdr = string("MSH") + fs + e.enc + fs + "A" + fs + "B";
      for (std::size_t pad : {0u, 3u, 14u, 15u, 16u, 17u, 31u, 32u, 33u, 70u}) {
        const string plain = hdr + string(pad, 'y');
        check_escape(plain, "no escape in the body");
        for (std::size_t at = hdr.size() - 1; at < plain.size(); ++at) {
          string s = plain;
          s[at] = e.esc;
          check_escape(s, "escape in the body");
        }
      }
    }
  }
}

// frugal: verifies REQ-046
TEST_CASE("has_escape: false for an escape only in MSH-2, true after it, reset by clear and by the next parse") {
  Message m;
  REQUIRE(parse(string("MSH|^~\\&|A|B"), m).ok());
  CHECK_FALSE(m.has_escape());
  REQUIRE(parse(string("MSH|^~\\&|A|B\rOBX|1|ST|x||a\\F\\b"), m).ok());
  CHECK(m.has_escape());
  REQUIRE(parse(string("MSH|^~\\&|A|B"), m).ok());
  CHECK_FALSE(m.has_escape());  // a later parse into the same Message starts clean
  REQUIRE(parse(string("MSH|^~\\&|A|\\"), m).ok());
  CHECK(m.has_escape());
  m.clear();
  CHECK_FALSE(m.has_escape());
  REQUIRE(parse(string("MSH|^~\\&\\|A|B"), m).ok());  // the escape character twice in MSH-2 (a fifth encoding character)
  CHECK_FALSE(m.has_escape());
}

// has_rep(i) (ISS-163): the repetition separator occurs in segment i outside MSH-2 of segment 0.
namespace {
// Independent reference: search each segment's text, segment 0 from the end of MSH-2.
bool ref_has_rep(const Message& m, std::size_t i) {
  string_view s = m.segment(i);
  if (i == 0) {
    std::size_t ek = 4;
    while (ek < s.size() && s[ek] != s[3]) ++ek;
    s.remove_prefix(ek);
  }
  return s.find(m.separators().rep) != string_view::npos;
}
void check_rep(const string& text, const char* what) {
  const auto buf = std::make_unique<char[]>(text.size());
  std::memcpy(buf.get(), text.data(), text.size());
  const string_view in(buf.get(), text.size());
  Message m;
  ParseOptions off;
  off.escape_flag = false;
  for (const detail::Scan k : {detail::Scan::scalar, detail::Scan::sse2, detail::Scan::avx2}) {
    if (!detail::scan_available(k)) continue;
    if (!detail::parse_as(k, in, m).ok()) return;
    for (std::size_t i = 0; i < m.segment_count(); ++i) {
      INFO(what << ": scan " << static_cast<int>(k) << " size " << text.size() << " segment " << i);
      REQUIRE(m.has_rep(i) == ref_has_rep(m, i));
    }
    CHECK_FALSE(m.has_rep(m.segment_count()));
    REQUIRE(detail::parse_as(k, in, m, off).ok());
    for (std::size_t i = 0; i < m.segment_count(); ++i) REQUIRE(m.has_rep(i));  // not scanned: "may contain"
  }
}
}  // namespace

// frugal: verifies ISS-163
TEST_CASE("has_rep: a repetition separator at every position, per segment, every scan kernel") {
  for (const char* term : {"\r", "\n", "\r\n"}) {
    const string head = string("MSH|^~\\&|SND|FAC") + term + "PID|1||X1" + term + "OBX|1|ST|T||";
    for (std::size_t len = 0; len <= 140; len += 7) {
      const string base = head + string(len, 'x') + term + "OBX|2|ST|U||y";
      check_rep(base, "no repetition");  // MSH-2 alone: false everywhere
      for (std::size_t at = 4; at < base.size(); ++at) {
        if (base[at] == '\r' || base[at] == '\n' || base[at] == '|') continue;
        string s = base;
        s[at] = '~';
        check_rep(s, "one repetition");
      }
    }
  }
  for (const char* name : testutil::kFixtureFiles)
    for (const string& rec : testutil::fixture_records(name)) check_rep(rec, name);
}

// frugal: verifies ISS-163
TEST_CASE("has_rep: non-default separators, MSH-2 only, reset by the next parse and by clear") {
  Message m;
  REQUIRE(parse(string("MSH|^~\\&|A|B\rPID|1||X"), m).ok());
  CHECK_FALSE(m.has_rep(0));
  CHECK_FALSE(m.has_rep(1));
  REQUIRE(parse(string("MSH|^~\\&|A|B\rPID|1||X~Y\rPV1|1"), m).ok());
  CHECK_FALSE(m.has_rep(0));
  CHECK(m.has_rep(1));
  CHECK_FALSE(m.has_rep(2));
  REQUIRE(parse(string("MSH|^~\\&|A~|B\rPID|1||X"), m).ok());
  CHECK(m.has_rep(0));
  CHECK_FALSE(m.has_rep(1));
  REQUIRE(parse(string("MSH#*!\\%#A#B\rPID#1##X~Y!Z"), m).ok());  // '!' is the repetition separator, '~' plain text
  CHECK_FALSE(m.has_rep(0));
  CHECK(m.has_rep(1));
  m.clear();
  CHECK_FALSE(m.has_rep(0));
  REQUIRE(parse(string("MSH|^~\\&|A|B\rMSH|^~\\&|C"), m).ok());  // a second MSH's MSH-2 is ordinary text of that segment
  CHECK_FALSE(m.has_rep(0));
  CHECK(m.has_rep(1));
}

// frugal: verifies ISS-163
TEST_CASE("exact_tag equals is_segment for unusual segment names") {
  const string names[] = {"OBX", "OBXX", "OB", "O", "obx", "ZOBX", "OBXOBX", "OBR", "PV1", "MSHX", "ZZZZ", "Z", "PID"};
  string text = "MSH|^~\\&|A";
  for (const string& n : names) text += "\r" + n + "|1|x";
  text += "\rOBX";             // no field separator: the whole segment is the name
  text += string("\rOBX\0|1", 7);  // a NUL inside a four-byte name
  text += string("\rOB\0|1", 6);
  text += "\r|1|x";            // an empty name
  Message m;
  REQUIRE(parse(text, m).ok());
  const std::uint32_t tags[] = {segment_tag("OBX"), segment_tag("OBXX"), segment_tag("OB"), segment_tag("O"),
                                segment_tag("obx"), segment_tag("ZOBX"), segment_tag("OBR"), segment_tag("PV1"),
                                segment_tag("MSH"), segment_tag("MSHX"), segment_tag("ZZZZ"), segment_tag("Z"), segment_tag("PID")};
  for (std::size_t i = 0; i <= m.segment_count(); ++i)
    for (const std::uint32_t t : tags) {
      INFO("segment " << i << " tag " << t);
      CHECK((m.exact_tag(i) == t) == m.is_segment(i, t));
    }
  CHECK(m.exact_tag(m.segment_count() - 3) == 0);  // "OBX\0" is not OBX
  CHECK(m.exact_tag(m.segment_count() - 4) == segment_tag("OBX"));
}

// frugal: verifies ISS-382
TEST_CASE("find_segment: first match, from, absent name in a 600-segment message, names over 4 bytes") {
  string text = "MSH|^~\\&|A";
  for (int i = 0; i < 640; ++i) text += "\rOBX|" + std::to_string(i);
  text += "\rZOBXX|1\rPV1|1\rOBX|last";
  Message m;
  REQUIRE(parse(text, m).ok());
  const std::size_t pv1 = m.segment_count() - 2;
  CHECK(m.find_segment(segment_tag("MSH")) == 0);
  CHECK(m.find_segment(segment_tag("OBX")) == 1);
  CHECK(m.find_segment(segment_tag("OBX"), 1) == 1);
  CHECK(m.find_segment(segment_tag("OBX"), 2) == 2);
  CHECK(m.find_segment(segment_tag("OBX"), pv1) == m.segment_count() - 1);
  CHECK(m.find_segment(segment_tag("PV1")) == pv1);
  CHECK(m.find_segment(segment_tag("PV1"), pv1 + 1) == SIZE_MAX);
  CHECK(m.find_segment(segment_tag("PID")) == SIZE_MAX);
  CHECK(m.find_segment(segment_tag("OBX"), m.segment_count()) == SIZE_MAX);
  CHECK(m.find_segment(segment_tag("OBX"), SIZE_MAX) == SIZE_MAX);
  CHECK(m.find_segment(0) == SIZE_MAX);
  CHECK(m.find_segment(segment_tag("ZOBX")) == SIZE_MAX);  // ZOBXX has five bytes: its first four never match
  CHECK(m.exact_tag(m.segment_count() - 3) == 0);
  Message e;
  CHECK(e.find_segment(segment_tag("MSH")) == SIZE_MAX);
}

// frugal: verifies ISS-436
TEST_CASE("find_segment: every from, first/last/absent/repeated names, after copy, clear and re-parse, every scan kernel") {
  string big = "MSH|^~\\&|A\rPID|1";
  for (int i = 0; i < 300; ++i) big += "\rOBR|" + std::to_string(i) + "\rOBX|1\rNTE|x";
  big += "\rZLAST|1\rOB\rOBX";  // a name over 4 bytes, a short name, a last segment without a field separator
  const string small = "MSH|^~\\&|B\r\rPV1|1\n\nOBX|2";
  const char* const names[] = {"MSH", "PID", "OBR", "OBX", "NTE", "PV1", "OB", "ZLAS", "EVN"};
  const auto ref = [](const Message& m, const char* n, std::size_t from) {  // the segment_name scan find_segment replaces
    for (std::size_t i = from; i < m.segment_count(); ++i)
      if (m.segment_name(i) == n) return i;
    return std::size_t(SIZE_MAX);
  };
  const auto agree = [&](const Message& m) {
    for (const char* n : names) {
      const std::uint32_t t = pack_segment_tag(n);
      for (std::size_t from = 0; from <= m.segment_count() + 1; ++from) {
        INFO(n << " from " << from);
        CHECK(m.find_segment(t, from) == ref(m, n, from));
      }
    }
  };
  for (const detail::Scan k : {detail::Scan::scalar, detail::Scan::sse2, detail::Scan::avx2}) {
    if (!detail::scan_available(k)) continue;
    Message m;
    REQUIRE(detail::parse_as(k, big, m).ok());
    agree(m);
    CHECK(m.find_segment(segment_tag("OBX")) == 3);
    CHECK(m.find_segment(segment_tag("OBX"), m.segment_count() - 1) == m.segment_count() - 1);
    CHECK(m.find_segment(segment_tag("ZLAS")) == SIZE_MAX);
    Message c = std::move(m);  // a move keeps the lookup (Message is not copyable, ISS-448)
    agree(c);
    REQUIRE(detail::parse_as(k, small, m).ok());  // a shorter re-parse into the same storage
    agree(m);
    CHECK(m.find_segment(segment_tag("PV1")) == 1);
    CHECK(m.find_segment(segment_tag("OBR")) == SIZE_MAX);
    m.clear();
    CHECK(m.find_segment(segment_tag("MSH")) == SIZE_MAX);
    agree(c);
    // segment starts at every offset of a vector block and in the last four bytes of the body (heads read past the end are zero),
    // with few segments (body scan) and with many (head array)
    for (const int reps : {1, 40})
      for (std::size_t pad = 0; pad < 80; ++pad)
        for (const char* tail : {"\rPV1", "\rPV1|", "\rOB", "\rO", "\rPV1\rOB", "\rOBX|1\rPV1"}) {
          INFO("reps " << reps << " pad " << pad << " tail " << tail);
          string text = "MSH|^~\\&|" + string(pad, 'x');
          for (int r = 0; r < reps; ++r) text += "\rOBX|2\rNTE";
          const string body = text + tail;   // m views the text it parsed: keep it alive past agree
          REQUIRE(detail::parse_as(k, body, m).ok());
          agree(m);
        }
  }
}

// frugal: verifies ISS-436
TEST_CASE("seg_head: every scan kernel stores the same heads, empty up to one cache line of segments, short last segment") {
  using A = detail::MessageAccess;
  const auto expect = [](const Message& m) {  // first four body bytes of each segment, zero past the end
    std::vector<std::uint32_t> h;
    const std::string_view b = m.body();
    for (const std::uint32_t p : A::seg_begin(m)) {
      std::uint32_t w = 0;
      for (std::size_t j = 0; j < 4 && p + j < b.size(); ++j) w |= std::uint32_t(static_cast<unsigned char>(b[p + j])) << (8 * j);
      h.push_back(w);
    }
    return h;
  };
  for (const int nseg : {1, 15, 16, 17, 18, 600})
    for (std::size_t pad = 0; pad < 70; ++pad)  // segment 17 at every offset of a vector block
      for (const char* tail : {"", "\rPV1|1", "\rPV1", "\rOB", "\rO"}) {
        const int extra = *tail ? 1 : 0;
        if (nseg == 1 && extra) continue;  // MSH alone
        string text = "MSH|^~\\&|" + string(pad, 'x');
        for (int s = 1; s + extra < nseg; ++s) text += s % 2 ? "\rOBX|1" : "\rNTE|ab";
        text += tail;
        INFO("nseg " << nseg << " pad " << pad << " tail '" << tail << "'");
        std::vector<std::uint32_t> first;
        bool have = false;
        for (const detail::Scan k : {detail::Scan::scalar, detail::Scan::sse2, detail::Scan::avx2}) {
          if (!detail::scan_available(k)) continue;
          INFO("scan " << static_cast<int>(k));
          Message m;
          REQUIRE(detail::parse_as(k, text, m).ok());
          REQUIRE(m.segment_count() == std::size_t(nseg));
          const auto sh = A::seg_head(m);
          const std::vector<std::uint32_t> got(sh.begin(), sh.end());
          if (nseg <= 16) CHECK(got.empty());  // kHeadMin is 16 for a 64-byte cache line
          else CHECK(got == expect(m));        // filled for more than kHeadMin segments
          // frugal: verifies ISS-436  find_segment (inline body scan up to kHeadMin, out-of-line head scan past it) agrees at the edge
          for (const char* n : {"MSH", "OBX", "NTE", "PV1", "OB", "O", "EVN"})
            for (std::size_t from = 0; nseg <= 18 && from <= m.segment_count(); ++from) {
              std::size_t want = SIZE_MAX;
              for (std::size_t i = from; i < m.segment_count(); ++i)
                if (m.segment_name(i) == n) { want = i; break; }
              CHECK(m.find_segment(pack_segment_tag(n), from) == want);
            }
          if (have) CHECK(got == first);
          first = got;
          have = true;
          Message r;  // a reused Message (index capacity from a long parse) gives the same heads
          REQUIRE(detail::parse_as(k, string(text) + string(4000, 'y') + "\rOBX|1\rOBX|2", r).ok());
          REQUIRE(detail::parse_as(k, text, r).ok());
          CHECK(std::vector<std::uint32_t>(A::seg_head(r).begin(), A::seg_head(r).end()) == got);
        }
      }
}

// frugal: verifies ISS-382
TEST_CASE("find_segment agrees with a scan using segment_name on fixtures, in every scan kernel") {
  const char* const names[] = {"MSH", "PID", "PV1", "OBX", "OBR", "NTE", "EVN", "ZZZ"};
  for (const char* name : testutil::kFixtureFiles)
    for (const string& rec : testutil::fixture_records(name)) {
      for (const detail::Scan k : {detail::Scan::scalar, detail::Scan::sse2, detail::Scan::avx2}) {
        if (!detail::scan_available(k)) continue;
        Message m;
        if (!detail::parse_as(k, rec, m).ok()) continue;
        for (std::size_t i = 0; i < m.segment_count(); ++i) {
          const std::string_view sn = m.segment_name(i);
          std::uint32_t ref = 0;
          if (sn.size() <= 4 && !sn.empty() && sn.back() != '\0') {
            for (std::size_t j = 0; j < sn.size(); ++j) ref |= static_cast<std::uint32_t>(static_cast<unsigned char>(sn[j])) << (8 * j);
          }
          CHECK(m.exact_tag(i) == ref);
        }
        for (const char* n : names) {
          std::size_t first = SIZE_MAX;
          for (std::size_t i = 0; i < m.segment_count(); ++i)
            if (m.segment_name(i) == n) { first = i; break; }
          const std::uint32_t t = static_cast<std::uint32_t>(static_cast<unsigned char>(n[0])) |
                                  (static_cast<std::uint32_t>(static_cast<unsigned char>(n[1])) << 8) |
                                  (static_cast<std::uint32_t>(static_cast<unsigned char>(n[2])) << 16);
          CHECK(m.find_segment(t) == first);
        }
      }
    }
}

// frugal: verifies REQ-046
TEST_CASE("has_escape opt-out: escape_flag = false parses the same index and reports true in every scan kernel") {
  ParseOptions off;
  off.escape_flag = false;
  for (const char* name : testutil::kFixtureFiles)
    for (const string& rec : testutil::fixture_records(name)) {
      Message a, b;
      for (const detail::Scan k : {detail::Scan::scalar, detail::Scan::sse2, detail::Scan::avx2}) {
        if (!detail::scan_available(k)) continue;
        const Status sa = detail::parse_as(k, rec, a), sb = detail::parse_as(k, rec, b, off);
        REQUIRE(sa.ok() == sb.ok());
        if (!sa.ok()) continue;
        REQUIRE(b.has_escape());  // "may contain": nothing was scanned for
        REQUIRE(emitted(a) == emitted(b));
        REQUIRE(a.segment_count() == b.segment_count());
      }
    }
  Message m;
  REQUIRE(parse(string("MSH|^~\\&|A|B"), m, off).ok());
  CHECK(m.has_escape());
  REQUIRE(parse(string("MSH|^~\\&|A|B"), m).ok());
  CHECK_FALSE(m.has_escape());
}

// frugal: verifies ISS-234
TEST_CASE("core: FieldCursor::field matches Message::field") {
  const std::vector<string> msgs = {
      "MSH|^~\\&|SND|FAC|RCV|RF|20240101||ORU^R01|42|P|2.3\rPID|1||X1^^^H~Y2\rOBX|1|NM|X||1.5\r",
      "MSH|^~\\&\rNOFIELDS\rPID||||\r",
      "MSH|^~\\&|A\rZZZ|a\\F\\b~c|\\E\\||x",
      "MSH|^~\\&|||\rPID|1||\rOBX|1|ST|X||last",
  };
  for (const string& buf : msgs) {
    Message m;
    REQUIRE(parse(buf, m).ok());
    for (std::size_t i = 0; i <= m.segment_count(); ++i) {   // the last i is out of range
      const Message::FieldCursor c = m.fields(i);
      for (std::size_t n = 0; n <= m.field_count(i) + 2; ++n) {
        const string_view a = c.field(n), e = m.field(i, n);
        INFO("i=" << i << " n=" << n);
        CHECK(a == e);
        CHECK(a.data() == e.data());
      }
    }
  }
}

// ISS-397 (b): release_index frees the index buffers; the Message parses again afterwards (clear() alone keeps the capacity).
// frugal: verifies ISS-397
TEST_CASE("message: release_index frees the index capacity and the message parses again", "[message][iss397]") {
  std::string big = "MSH|^~\\&|A|B|C|D|20240102030405||ORU^R01|1|P|2.6\r";
  for (int i = 0; i < 2000; ++i) big += "OBX|" + std::to_string(i + 1) + "|ST|X^N^MDC||v\r";
  Message m;
  REQUIRE(parse(big, m).ok());
  const std::size_t grown = m.index_bytes();
  CHECK(grown > 0);
  m.clear();
  CHECK(m.index_bytes() == grown);
  m.release_index();
  CHECK(m.index_bytes() == 0);
  const std::string small = "MSH|^~\\&|A|B|C|D|20240102030405||ORU^R01|1|P|2.6\rPID|1\r";
  REQUIRE(parse(small, m).ok());
  CHECK(m.segment_count() == 2);
  CHECK(m.index_bytes() < grown);
}

// frugal: verifies REQ-077, ISS-432
TEST_CASE("nth_split: 1-based pieces, 0 whole, absent null vs empty non-null", "[message][req077]") {
  const string_view s = "a^^c";
  CHECK(nth_split(s, '^', 0).data() == s.data());
  CHECK(nth_split(s, '^', 1) == "a");
  const string_view e = nth_split(s, '^', 2);
  CHECK(e.empty());
  CHECK(e.data() != nullptr);
  CHECK(nth_split(s, '^', 3) == "c");
  CHECK(nth_split(s, '^', 4).data() == nullptr);
  CHECK(nth_split(string_view{}, '^', 1).data() == nullptr);
  const string_view empty = s.substr(0, 0);
  CHECK(nth_split(empty, '^', 1).data() != nullptr);
  CHECK(nth_split(empty, '^', 2).data() == nullptr);
}

// frugal: verifies REQ-077, ISS-432
TEST_CASE("field_part: levels, the 0 = whole rule, MSH-1/2 unsplit, absent vs empty, with and without the escape scan",
          "[message][req077]") {
  const string buf = "MSH|^~\\&|SND||RCV\rPID|1||X1^^^H~Y2&s2^c2||\rOBX|1|NM\r";
  for (const bool esc : {true, false}) {
    Message m;
    REQUIRE(parse(buf, m, ParseOptions{esc}).ok());
    const auto absent = [&](std::size_t sg, std::size_t f, std::size_t r, std::size_t c, std::size_t sb) {
      return field_part(m, sg, f, r, c, sb).data() == nullptr;
    };
    const auto present_empty = [&](std::size_t sg, std::size_t f, std::size_t r, std::size_t c, std::size_t sb) {
      const string_view v = field_part(m, sg, f, r, c, sb);
      return v.data() != nullptr && v.empty();
    };
    CHECK(field_part(m, 1, 0, 0, 0, 0) == "PID|1||X1^^^H~Y2&s2^c2||");
    CHECK(absent(1, 0, 1, 0, 0));
    CHECK(field_part(m, 0, 1, 0, 0, 0) == "|");
    CHECK(field_part(m, 0, 2, 1, 1, 1) == "^~\\&");
    CHECK(absent(0, 2, 2, 0, 0));
    CHECK(absent(0, 1, 0, 2, 0));
    CHECK(field_part(m, 0, 3, 1, 1, 1) == "SND");
    CHECK(present_empty(0, 4, 0, 0, 0));
    CHECK(present_empty(0, 4, 1, 1, 1));
    CHECK(absent(0, 4, 2, 0, 0));
    CHECK(absent(0, 6, 0, 0, 0));
    CHECK(field_part(m, 1, 3, 0, 0, 0) == "X1^^^H~Y2&s2^c2");
    CHECK(field_part(m, 1, 3, 1, 0, 0) == "X1^^^H");
    CHECK(field_part(m, 1, 3, 1, 4, 0) == "H");
    CHECK(present_empty(1, 3, 1, 2, 0));
    CHECK(absent(1, 3, 1, 5, 0));
    CHECK(field_part(m, 1, 3, 2, 1, 0) == "Y2&s2");
    CHECK(field_part(m, 1, 3, 2, 1, 2) == "s2");
    CHECK(absent(1, 3, 2, 1, 3));
    CHECK(field_part(m, 1, 3, 2, 2, 1) == "c2");
    CHECK(absent(1, 3, 3, 0, 0));
    CHECK(field_part(m, 1, 3, 0, 2, 0) == "");  // comp split of the whole field: "X1", "", "", "H~Y2&s2", "c2"
    CHECK(field_part(m, 1, 3, 0, 4, 0) == "H~Y2&s2");
    CHECK(present_empty(1, 5, 0, 0, 0));
    CHECK(absent(1, 6, 0, 0, 0));
    CHECK(field_part(m, 2, 2, 1, 1, 1) == "NM");
    CHECK(absent(2, 2, 2, 0, 0));
    CHECK(absent(3, 1, 0, 0, 0));
    CHECK(absent(3, 0, 0, 0, 0));
  }
}

// frugal: verifies ISS-448
TEST_CASE("message: one Message reused across sizes whose index capacities differ equals a fresh Message; no copy", "[message][iss448]") {
  static_assert(!std::is_copy_constructible_v<Message> && !std::is_copy_assignable_v<Message>);
  static_assert(std::is_nothrow_move_constructible_v<Message> && std::is_nothrow_move_assignable_v<Message>);
  const auto make = [](std::size_t nseg) {
    std::string s = "MSH|^~\\&|A|B\r";
    for (std::size_t i = 1; i < nseg; ++i) s += std::string(i % 3 ? "OBX|1|NM|c||" : "PV1|1|") + std::to_string(i % 97) + "\r";
    return s;
  };
  // sizes sweep n/32 + 2*kSegSlack across the capacity left by earlier parses: up, down, then strided
  std::vector<std::size_t> sizes;
  for (std::size_t n = 1; n <= 400; ++n) sizes.push_back(n);
  for (std::size_t n = 400; n >= 1; --n) sizes.push_back(n);
  for (std::size_t n = 1, v = 7; n <= 300; ++n, v = (v * 37 + 11) % 1500) sizes.push_back(v + 1);
  for (const detail::Scan k : {detail::Scan::scalar, detail::Scan::sse2, detail::Scan::avx2}) {
    if (!detail::scan_available(k)) continue;
    Message reused;
    for (const std::size_t nseg : sizes) {
      const std::string s = make(nseg);
      Message fresh;
      REQUIRE(detail::parse_as(k, s, reused).ok());
      REQUIRE(detail::parse_as(k, s, fresh).ok());
      REQUIRE(reused.segment_count() == nseg);
      REQUIRE(reused.segment_count() == fresh.segment_count());
      for (std::size_t i = 0; i < nseg; ++i) {
        REQUIRE(reused.segment(i) == fresh.segment(i));
        REQUIRE(reused.field_count(i) == fresh.field_count(i));
        REQUIRE(reused.tag(i) == fresh.tag(i));
      }
      REQUIRE(reused.find_segment(segment_tag("PV1")) == fresh.find_segment(segment_tag("PV1")));
    }
  }
}
