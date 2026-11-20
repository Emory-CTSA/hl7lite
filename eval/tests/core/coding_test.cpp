// Coding tables (REQ-038): SHA-256, CSV compile, immutable lookup file, pins and overlays.
#include <catch2/catch_test_macros.hpp>

#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <string>
#include <vector>

#include "coding_compile.hpp"
#include "coding.hpp"
#include "hl7core/parse/dispatch/sha256.hpp"
#include "hl7core/parse/sites/site.hpp"

std::uint64_t test_alloc_count();  // recipe_test.cpp: counting operator new

using namespace hl7core;
using std::string;
namespace fs = std::filesystem;

namespace {

// Files of one test live in a private directory and are removed with it.
struct TmpDir {
  fs::path dir;
  TmpDir() {
    static int n = 0;
    dir = fs::temp_directory_path() / ("hl7core_coding_" + std::to_string(::getpid()) + "_" + std::to_string(n++));
    fs::create_directories(dir);
  }
  ~TmpDir() {
    std::error_code ec;
    fs::remove_all(dir, ec);
  }
  string path(const char* name) const { return (dir / name).string(); }
};

void write_file(const string& path, const string& bytes) {
  std::ofstream f(path, std::ios::binary | std::ios::trunc);
  f.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
}
string read_file(const string& path) {
  std::ifstream f(path, std::ios::binary);
  return string(std::istreambuf_iterator<char>(f), {});
}

// Compiles `csv` to `path`; fails the test when the source is invalid.
string build(const TmpDir& t, const char* name, const string& csv, std::uint32_t version = 1) {
  string bytes;
  const CsvError e = compile_coding_csv(csv, version, bytes);
  REQUIRE(e.ok());
  const string p = t.path(name);
  write_file(p, bytes);
  return p;
}

const char* kSmall =
    "system*,code*,standard_code,name,type,unit\n"
    "LOCAL,A1,,\"Heart, rate\",num,bpm\n"
    "LOCAL,A2,X2,\"say \"\"hi\"\"\",num,\n"
    "LOCAL,B1,X3,\"two\nlines\",txt,\n"
    "MDC,0001,M1,pulse,num,/min\n";

}  // namespace

// frugal: verifies REQ-038
TEST_CASE("sha256 NIST vectors", "[coding]") {
  CHECK(sha256_hex("") == "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
  CHECK(sha256_hex("abc") == "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
  CHECK(sha256_hex("abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq") ==
        "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1");
  CHECK(sha256_hex("abcdefghbcdefghicdefghijdefghijkefghijklfghijklmghijklmnhijklmnoijklmnopjklmnopqklmnopqrlmnopqrsmnopqrstnopqrstu") ==
        "cf5b16a778af8380036ce59e7b0492370b249b11e8f07a51afac45037afee9d1");
  const string mil(1000000, 'a');
  CHECK(sha256_hex(mil) == "cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0");
  // any chunking of the input gives the same digest
  Sha256 h;
  for (std::size_t i = 0; i < mil.size();) {
    const std::size_t n = std::min<std::size_t>(1 + (i * 7) % 130, mil.size() - i);
    h.update(mil.data() + i, n);
    i += n;
  }
  std::uint8_t d[32];
  h.final(d);
  CHECK(d[0] == 0xcd);
  CHECK(d[31] == 0xd0);
}

// frugal: verifies REQ-038
TEST_CASE("coding table compile, open, verify round trip", "[coding]") {
  TmpDir t;
  const string p = build(t, "small.h7ct", kSmall, 7);
  CodingTable tab;
  REQUIRE(tab.open(p.c_str()) == CodingErr::ok);
  CHECK(tab.size() == 4);
  CHECK(tab.version() == 7);
  CHECK(tab.columns() == 6);
  CHECK(tab.key_columns() == 2);
  CHECK(tab.column_name(0) == "system");
  CHECK(tab.column_name(5) == "unit");
  CHECK(tab.verify() == CodingErr::ok);
  CHECK(tab.body_sha256().size() == 64);

  auto r = tab.lookup({"LOCAL", "A1"});
  REQUIRE(r);
  CHECK(r->size() == 6);
  CHECK((*r)[2] == "");
  CHECK((*r)[3] == "Heart, rate");
  CHECK((*r)[5] == "bpm");
  CHECK((*tab.lookup({"LOCAL", "A2"}))[3] == "say \"hi\"");
  CHECK((*tab.lookup({"LOCAL", "B1"}))[3] == "two\nlines");
  CHECK((*tab.lookup({"MDC", "0001"}))[2] == "M1");
  CHECK_FALSE(tab.lookup({"LOCAL", "A3"}));
  CHECK_FALSE(tab.lookup({"LOCAL"}));            // wrong key count
  CHECK_FALSE(tab.lookup({"LOCAL", "A1", "x"}));
  CHECK_FALSE(tab.lookup({"ZZZ", "A1"}));

  // the same source and version always compile to the same bytes
  string again;
  REQUIRE(compile_coding_csv(kSmall, 7, again).ok());
  CHECK(again == read_file(p));
}

// frugal: verifies REQ-038
TEST_CASE("coding csv source rejects unsorted and duplicate keys by row number", "[coding]") {
  string out;
  CsvError e = compile_coding_csv("k*,v\na,1\nc,2\nb,3\n", 1, out);
  CHECK(e.code == CsvErr::unsorted);
  CHECK(e.row == 4);
  e = compile_coding_csv("k*,v\na,1\nb,2\nb,3\n", 1, out);
  CHECK(e.code == CsvErr::duplicate_key);
  CHECK(e.row == 4);
  // composite keys: duplicates and order are judged column by column, bytewise
  e = compile_coding_csv("s*,c*,v\nA,2,x\nA,10,y\n", 1, out);  // "10" < "2" bytewise
  CHECK(e.code == CsvErr::unsorted);
  CHECK(e.row == 3);
  CHECK(compile_coding_csv("s*,c*,v\nA,10,x\nA,2,y\nB,1,z\n", 1, out).ok());
  CHECK(compile_coding_csv("k*,v\nB,1\n\xC3\xA9,2\n", 1, out).ok());  // bytewise: 0xC3 after ASCII
  e = compile_coding_csv("k*,v\n\xC3\xA9,1\nB,2\n", 1, out);
  CHECK(e.code == CsvErr::unsorted);
}

// frugal: verifies REQ-038
TEST_CASE("coding csv source rejects malformed input", "[coding]") {
  string out;
  CHECK(compile_coding_csv("", 1, out).code == CsvErr::empty);
  CHECK(compile_coding_csv("a,b\n1,2\n", 1, out).code == CsvErr::bad_header);       // no key column
  CHECK(compile_coding_csv("a,k*\n1,2\n", 1, out).code == CsvErr::bad_header);      // key after a non-key
  CHECK(compile_coding_csv("k*,k\n1,2\n", 1, out).code == CsvErr::bad_header);      // duplicate name
  CHECK(compile_coding_csv("k*,\n1,2\n", 1, out).code == CsvErr::bad_header);       // empty name
  CsvError e = compile_coding_csv("k*,v\na,1\nb\n", 1, out);
  CHECK(e.code == CsvErr::bad_row_width);
  CHECK(e.row == 3);
  e = compile_coding_csv("k*,v\na,\"1\n", 1, out);
  CHECK(e.code == CsvErr::bad_quote);
  CHECK(compile_coding_csv("k*,v\na,x\"y\n", 1, out).code == CsvErr::bad_quote);
  CHECK(compile_coding_csv("k*,v\r\na,1\r\nb,2\r\n", 1, out).ok());                   // CRLF
  CHECK(compile_coding_csv("\xEF\xBB\xBFk*,v\na,1\n", 1, out).ok());                  // byte order mark
}

// frugal: verifies REQ-038
TEST_CASE("coding table open rejects bad files, wrong hash and wrong version", "[coding]") {
  TmpDir t;
  const string p = build(t, "t.h7ct", kSmall, 3);
  CodingTable probe;
  REQUIRE(probe.open(p.c_str()) == CodingErr::ok);
  const string good = probe.body_sha256();

  CodingTable a;
  CodingExpect ex;
  ex.sha256 = good;
  ex.check_version = true;
  ex.version = 3;
  CHECK(a.open(p.c_str(), ex) == CodingErr::ok);

  ex.version = 4;
  CodingTable b;
  CHECK(b.open(p.c_str(), ex) == CodingErr::version_mismatch);
  CHECK_FALSE(b.is_open());

  ex.version = 3;
  const string wrong = string(64, '0');
  ex.sha256 = wrong;
  CHECK(b.open(p.c_str(), ex) == CodingErr::hash_mismatch);

  // a flipped body byte is caught by the pinned open and by the open without a pin (ISS-400)
  string bytes = read_file(p);
  bytes[bytes.size() - 1] ^= 1;
  const string q = t.path("bad.h7ct");
  write_file(q, bytes);
  ex.sha256 = good;
  CHECK(b.open(q.c_str(), ex) == CodingErr::hash_mismatch);
  CodingTable c;
  CHECK(c.open(q.c_str()) == CodingErr::hash_mismatch);
  CHECK_FALSE(c.is_open());

  CHECK(b.open(t.path("nope.h7ct").c_str()) == CodingErr::missing);
  write_file(t.path("junk"), "this is not a table, only text of some length ........................");
  CHECK(b.open(t.path("junk").c_str()) == CodingErr::bad_magic);
  write_file(t.path("short"), string("H7CT") + string(20, '\0'));
  CHECK(b.open(t.path("short").c_str()) == CodingErr::corrupt);
  string badver = read_file(p);
  badver[4] = 2;
  write_file(t.path("badver"), badver);
  CHECK(b.open(t.path("badver").c_str()) == CodingErr::bad_format_version);
  string trunc = read_file(p);
  trunc.resize(trunc.size() - 5);
  write_file(t.path("trunc"), trunc);
  CHECK(b.open(t.path("trunc").c_str()) == CodingErr::corrupt);
}

// frugal: verifies ISS-400
TEST_CASE("coding table open rejects rows out of key order even with a valid body hash", "[coding]") {
  TmpDir t;
  const string p = build(t, "two.h7ct", "k*,v\nA,1\nB,2\n");
  CodingTable ok;
  REQUIRE(ok.open(p.c_str()) == CodingErr::ok);
  string bytes = read_file(p);
  const std::size_t index = 128 + 8;  // header, then the name table (2 columns, padded to 8): 2 rows x 2 cells x u32
  for (std::size_t i = 0; i < 8; ++i) std::swap(bytes[index + i], bytes[index + 8 + i]);
  Sha256 h;
  h.update(bytes.data() + 128, bytes.size() - 128);
  std::uint8_t d[32];
  h.final(d);
  std::memcpy(bytes.data() + 40, d, 32);  // the hash now matches the swapped body
  const string q = t.path("unsorted.h7ct");
  write_file(q, bytes);
  CodingTable bad;
  CHECK(bad.open(q.c_str()) == CodingErr::corrupt);
  CHECK_FALSE(bad.is_open());
}

// frugal: verifies REQ-038
TEST_CASE("coding table empty loads and finds nothing", "[coding]") {
  TmpDir t;
  const string p = build(t, "empty.h7ct", "system*,code*,standard_code,name,type,unit\n");
  CodingTable tab;
  REQUIRE(tab.open(p.c_str()) == CodingErr::ok);
  CHECK(tab.size() == 0);
  CHECK(tab.columns() == 6);
  CHECK(tab.verify() == CodingErr::ok);
  CHECK_FALSE(tab.lookup({"", ""}));
  CHECK_FALSE(tab.lookup({"MDC", "0001"}));
  CodingSet set;
  CHECK(set.set_base(std::move(tab)));
  CHECK_FALSE(set.lookup({"MDC", "0001"}));
}

// frugal: verifies REQ-038
TEST_CASE("coding overlay adds and overrides without touching the base", "[coding]") {
  TmpDir t;
  const string base = build(t, "base.h7ct", "k*,v,w\na,1,x\nb,2,y\nc,3,z\n", 1);
  const string over1 = build(t, "o1.h7ct", "k*,v,w\nb,22,yy\nd,4,new\n", 1);
  const string over2 = build(t, "o2.h7ct", "k*,v,w\nd,44,newer\n", 1);
  const string other = build(t, "other.h7ct", "k*,v\nb,9\n", 1);
  const string before = read_file(base);

  CodingSet set;
  CodingTable tb, t1, t2, tx;
  REQUIRE(tb.open(base.c_str()) == CodingErr::ok);
  REQUIRE(t1.open(over1.c_str()) == CodingErr::ok);
  REQUIRE(t2.open(over2.c_str()) == CodingErr::ok);
  REQUIRE(tx.open(other.c_str()) == CodingErr::ok);
  CHECK_FALSE(set.add_overlay(std::move(t1)));  // no base yet; t1 is not consumed
  REQUIRE(set.set_base(std::move(tb)));
  CHECK(set.add_overlay(std::move(t1)));
  CHECK(set.add_overlay(std::move(t2)));
  CHECK_FALSE(set.add_overlay(std::move(tx)));  // other columns
  CHECK(set.layers() == 3);

  CHECK((*set.lookup({"a"}))[1] == "1");        // base only
  CHECK((*set.lookup({"b"}))[1] == "22");       // overridden
  CHECK((*set.lookup({"c"}))[2] == "z");
  CHECK((*set.lookup({"d"}))[1] == "44");       // added, newest overlay wins
  CHECK_FALSE(set.lookup({"e"}));
  CHECK(set.base().size() == 3);                 // the base itself is unchanged
  CHECK((*set.base().lookup({"b"}))[1] == "2");
  CHECK_FALSE(set.base().lookup({"d"}));

  CHECK(read_file(base) == before);              // base bytes identical after building and using the overlay
  CHECK(set.base().verify() == CodingErr::ok);
}

// frugal: verifies REQ-038
// frugal: verifies ISS-403
TEST_CASE("coding pins in a profile are verified by load_pinned_coding", "[coding]") {
  TmpDir t;
  const string base = build(t, "vals.v1.h7ct", "k*,v\na,1\n", 1);
  const string over = build(t, "vals.over.h7ct", "k*,v\na,2\nb,3\n", 5);
  CodingTable tb, to;
  REQUIRE(tb.open(base.c_str()) == CodingErr::ok);
  REQUIRE(to.open(over.c_str()) == CodingErr::ok);

  auto profile = [&](const string& coding) {
    const string js = "{\"profile_format\":1,\"name\":\"p\",\"coding\":" + coding + "}";
    LoadResult lr = load_site(js);
    REQUIRE(lr.ok());
    return lr.site;
  };
  auto entry = [](const char* id, const char* ver, const string& sha, const char* file) {
    return string("{\"id\":\"") + id + "\",\"version\":\"" + ver + "\",\"sha256\":\"" + sha + "\",\"file\":\"" + file + "\"}";
  };
  const std::vector<string> dirs = {t.path("nonexistent"), t.dir.string()};
  LoadedCoding lc;

  // good pin, then good pin plus an overlay chained under the same id
  auto p1 = profile("[" + entry("vals", "1", tb.body_sha256(), "vals.v1.h7ct") + "]");
  PinError e = load_pinned_coding(*p1, dirs, lc);
  CHECK(e.ok());
  REQUIRE(lc.find("vals"));
  CHECK((*lc.find("vals")->lookup({"a"}))[1] == "1");
  CHECK(lc.find("other") == nullptr);

  auto p2 = profile("[" + entry("vals", "1", tb.body_sha256(), "vals.v1.h7ct") + "," +
                    entry("vals", "5", to.body_sha256(), "vals.over.h7ct") + "]");
  CHECK(load_pinned_coding(*p2, dirs, lc).ok());
  CHECK(lc.find("vals")->layers() == 2);
  CHECK((*lc.find("vals")->lookup({"a"}))[1] == "2");
  CHECK((*lc.find("vals")->lookup({"b"}))[1] == "3");

  // failures: code and path only; the codes are the tool's PinError names, not site errors (ISS-403)
  auto bad_hash = profile("[" + entry("vals", "1", string(64, 'a'), "vals.v1.h7ct") + "]");
  e = load_pinned_coding(*bad_hash, dirs, lc);
  CHECK(string(e.code) == "coding_hash_mismatch");
  CHECK(!e.ok());
  CHECK(e.path == "/coding/0");
  auto bad_ver = profile("[" + entry("vals", "2", tb.body_sha256(), "vals.v1.h7ct") + "]");
  e = load_pinned_coding(*bad_ver, dirs, lc);
  CHECK(string(e.code) == "coding_version_mismatch");
  auto bad_ver2 = profile("[" + entry("vals", "2026.1", tb.body_sha256(), "vals.v1.h7ct") + "]");
  CHECK(string(load_pinned_coding(*bad_ver2, dirs, lc).code) == "coding_version_mismatch");
  auto missing = profile("[" + entry("vals", "1", tb.body_sha256(), "vals.v1.h7ct") + "," +
                         entry("x", "1", tb.body_sha256(), "gone.h7ct") + "]");
  e = load_pinned_coding(*missing, dirs, lc);
  CHECK(string(e.code) == "coding_missing");
  CHECK(e.path == "/coding/1");
  for (int i = 0; i < kSiteErrCount; ++i) CHECK(string(site_err_name(static_cast<SiteErr>(i))).rfind("coding_", 0) != 0);
  // a pin without a file is a placeholder
  auto place = profile("[{\"id\":\"v\",\"version\":\"1\",\"sha256\":\"" + string(64, '0') + "\"}]");
  CHECK(load_pinned_coding(*place, dirs, lc).ok());
  CHECK(lc.find("v") == nullptr);
  // a file that is not a table
  write_file(t.path("notatable"), string(200, 'x'));
  auto junk = profile("[" + entry("j", "1", string(64, 'a'), "notatable") + "]");
  CHECK(string(load_pinned_coding(*junk, dirs, lc).code) == "coding_hash_mismatch");
}

// frugal: verifies REQ-038
TEST_CASE("coding table large synthetic lookups allocate nothing", "[coding]") {
  const char* big = std::getenv("HL7CORE_BIG");
  const std::size_t rows = (big && string(big) == "1") ? 1000000 : 200000;
  string csv = "system*,code*,standard_code,name,type,unit\n";
  csv.reserve(rows * 48);
  char buf[160];
  for (std::size_t i = 0; i < rows; ++i) {
    const int n = std::snprintf(buf, sizeof buf, "S%02zu,C%06zu,std%zu,name %zu,num,u\n", i / 100000, i % 100000, i, i);
    csv.append(buf, static_cast<std::size_t>(n));
  }
  TmpDir t;
  const string p = build(t, "big.h7ct", csv);
  csv.clear();
  csv.shrink_to_fit();

  CodingTable tab;
  REQUIRE(tab.open(p.c_str()) == CodingErr::ok);
  REQUIRE(tab.size() == rows);

  // keys prepared before the counted region: a stride through the table plus misses
  const std::size_t nk = 100000;
  std::vector<string> sys, code;
  sys.reserve(nk * 2);
  code.reserve(nk * 2);
  for (std::size_t k = 0; k < nk; ++k) {
    const std::size_t i = (k * 7919) % rows;
    std::snprintf(buf, sizeof buf, "S%02zu", i / 100000);
    sys.emplace_back(buf);
    std::snprintf(buf, sizeof buf, "C%06zu", i % 100000);
    code.emplace_back(buf);
  }
  for (std::size_t k = 0; k < nk; ++k) {  // misses: right shape, code absent
    sys.push_back(sys[k]);
    code.push_back("X" + code[k]);
  }

  std::size_t found = 0;
  const std::uint64_t a0 = test_alloc_count();
  const auto t0 = std::chrono::steady_clock::now();
  for (std::size_t k = 0; k < sys.size(); ++k) {
    auto r = tab.lookup({sys[k], code[k]});
    if (r && (*r)[4] == "num") ++found;
  }
  const auto t1 = std::chrono::steady_clock::now();
  const std::uint64_t allocs = test_alloc_count() - a0;
  CHECK(allocs == 0);
  CHECK(found == nk);
  const double ns = std::chrono::duration<double, std::nano>(t1 - t0).count() / double(sys.size());
  std::printf("coding table: %zu rows, %.0f ns per lookup (hits and misses)\n", rows, ns);
}
