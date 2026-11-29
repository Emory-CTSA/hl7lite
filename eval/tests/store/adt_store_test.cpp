// hl7store (REQ-084, DES-059): the DuckDB and SQLite ADT store adapters. A synthetic ADT stream (Emory site profile; admissions,
// moves, discharges, A13 cancels, A40/A42 merges, placeholder visits) gives the snapshots. Per engine: save/load round trip and a
// restore that continues with the uninterrupted rows; a failed save leaves the previous checkpoint; put_merge / find_group with
// re-pointing. DuckDB: a writer and a reader session on two threads sharing one store. SQLite: a writer process (fork) and a
// reader process on one file. The C face (hl7store/hl7store_c.h): its table attached to C ABI sessions.
// frugal: verifies REQ-084
#include <catch2/catch_test_macros.hpp>

#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "hl7core/canonical.hpp"
#include "hl7core/parse/adt_snapshot.hpp"
#include "hl7core/parse/session.hpp"
#include "hl7core/parse/sites/site.hpp"
#include "hl7core/testing/source_root.hpp"
#include "hl7store/adt_store.hpp"
#include "hl7store/hl7store_c.h"

using namespace hl7core;
using std::string;

// TSan (the tsan matrix preset, eval/perf/test_matrix.sh tsan): libduckdb is not instrumented, and every DuckDB query reports data
// races between its own worker threads and the querying thread (Executor / PhysicalOperator destructors vs PipelineFinishEvent,
// ConcurrentQueue). tsan run 2026-11-28: 981 reports in the six DuckDB test cases, every report's location in libduckdb.so (the
// stacks enter it from our duckdb_query calls), none in this tree. So under TSan the DuckDB engine is left out of these tests
// (engines(), c_engines(), the two-thread case): the shared SQL layer (sql_store.cpp), the C face and the sessions still run under
// TSan on SQLite. No race is suppressed; the DuckDB cases run in every other preset (ASan included).
#if defined(__SANITIZE_THREAD__)
#define HL7STORE_TEST_TSAN 1
#elif defined(__has_feature)
#if __has_feature(thread_sanitizer)
#define HL7STORE_TEST_TSAN 1
#endif
#endif
#if defined(HL7STORE_HAVE_DUCKDB) && !defined(HL7STORE_TEST_TSAN)
#define HL7STORE_TEST_DUCKDB 1
#endif

namespace {

constexpr std::int64_t kNoPrune = INT64_MIN;   // save's closed_before_ns that drops no closed stay

std::shared_ptr<const Site> emory() {
  std::ifstream f(string(HL7CORE_PROFILES_DIR) + "/sites/emory.profile.json", std::ios::binary);
  std::stringstream ss;
  ss << f.rdbuf();
  const LoadResult lr = load_site(ss.str());
  REQUIRE(lr.ok());
  return lr.site;
}

// yyyymmddhhmm of minute m after 2024-01-02 00:00
string stamp(int m) {
  char b[40];
  std::snprintf(b, sizeof b, "202401%02d%02d%02d", 2 + m / 1440, (m / 60) % 24, m % 60);
  return b;
}
// an ADT message: MSH-7 / EVN-2 at minute m (-05:00), PID-3 pid, PID-18 account, MRG (when given), PV1-3 bed and PV1-19 visit
string adt(const string& ev, const string& pid, const string& bed, const string& visit, int m, const string& mrg = "",
           const string& acct = "") {
  const string ts = stamp(m);
  string s = "MSH|^~\\&|APP|FAC|R|R|" + ts + "00-0500||ADT^" + ev + "|C" + ts + pid + "|P|2.6\r" + "EVN|" + ev + "|" + ts + "00-0500\r" +
             "PID|1||" + pid + "^^^^MR||DOE^JANE||19800101|F" + string(10, '|') + acct + "\r";
  if (!mrg.empty()) s += "MRG|" + mrg + "\r";
  if (!bed.empty() || !visit.empty()) s += "PV1|1|I|" + bed + string(16, '|') + visit + "\r";
  return s;
}
string bed4(int i) { return "EUH-4TN-T4" + std::to_string(10 + i); }
string bed5(int i) { return "EUH-5TS-T5" + std::to_string(10 + i); }

// 300 messages over 30 patients, about 35 h of message time (the first closed stays fall out of the 24 h window; A13s reopen through
// the store)
std::vector<string> stream() {
  std::vector<string> v;
  for (int k = 0; k < 300; ++k) {
    const int p = k / 10, m = k * 7;
    const string P = "P" + std::to_string(p), V = "V" + std::to_string(p), Q = "Q" + std::to_string(p);
    switch (k % 10) {
      case 0: v.push_back(adt("A01", P, bed4(p % 12), V, m, "", "AC" + std::to_string(p))); break;
      case 1: v.push_back(adt("A08", P, bed4(p % 12), V, m, "", "AC" + std::to_string(p))); break;
      case 2: v.push_back(adt("A02", P, bed4((p + 5) % 12), V, m)); break;
      case 3: v.push_back(p % 3 == 0 ? adt("A40", P, "", "", m, "X" + std::to_string(p) + "^^^^MR") : adt("A08", P, bed4((p + 5) % 12), V, m)); break;
      case 4: v.push_back(p % 4 == 1 ? adt("A03", P, "", V, m) : adt("A08", P, bed4((p + 5) % 12), V, m)); break;
      case 5: v.push_back(p % 4 == 1 ? adt("A13", P, bed4((p + 5) % 12), V, m) : adt("A08", P, bed4((p + 5) % 12), V, m)); break;
      case 6: v.push_back(p % 5 == 2 ? adt("A03", P, "", V, m) : adt("A08", P, bed4((p + 5) % 12), V, m)); break;
      case 7: v.push_back(adt("A01", Q, bed5(p % 6), "", m)); break;
      case 8:
        v.push_back(p % 6 == 0 ? adt("A42", P, bed4((p + 5) % 12), V + "b", m, P + "^^^^MR||||" + V) : adt("A08", Q, bed5(p % 6), "", m));
        break;
      default: v.push_back(p % 7 == 3 ? adt("A03", Q, "", "", m) : adt("A08", Q, bed5(p % 6), "", m)); break;
    }
  }
  return v;
}

string canon_of(const SessionOutputs& o) {
  string s;
  for (const RecordBatch& b : o.bed) write_canonical(b, s);
  for (const SessionFixedOutput& f : SessionOutputs::fixed()) write_canonical(o.*(f.batch), s);
  return s;
}

// every field of a snapshot, in its order (a store keeps the order)
string snap_text(const AdtSnapshot& s) {
  const auto t = [](const std::optional<std::int64_t>& v) { return v ? std::to_string(*v) : string("-"); };
  const auto bed = [](const AdtSnapshot::Bed& b) { return b.hospital + "^" + b.unit + "^" + b.id + "|" + b.raw; };
  string r = std::to_string(s.format_version) + " " + std::to_string(s.hash_rule) + " src";
  for (std::uint8_t x : s.visit_id_sources) r += " " + std::to_string(x);
  r += " pos " + t(s.position.source_offset) + " " + s.position.control_id + " " + t(s.position.msh_time_ns) + " seq " +
       std::to_string(s.position.seq) + "\n";
  for (const AdtSnapshot::Group& g : s.groups) {
    r += "group " + std::to_string(g.kind) + " " + g.surviving;
    for (const string& n : g.aliases) r += " " + n;
    r += "\n";
  }
  for (const AdtSnapshot::Placement& p : s.placements)
    r += "place " + p.visit + "|" + p.patient + "|" + p.account + "|" + bed(p.bed) + "|" + t(p.time_ns) + "|" + std::to_string(p.source) +
         std::to_string(p.placeholder) + std::to_string(p.indexed) + "\n";
  for (const AdtSnapshot::Top& p : s.tops) r += "top " + t(p.t1) + " " + t(p.t2) + "\n";
  // frugal: ISS-551  the fold stream
  const auto n = [](std::int64_t v) { return std::to_string(v); };
  for (const TimeStreamState::Sender& x : s.time.senders)
    r += "time " + x.msh3 + "|" + x.msh4 + "|" + n(x.anchored) + n(x.sticky) + n(x.content_second) + "|" + n(x.last_ns) + " " +
         n(x.sticky_s) + " " + n(x.delay_ns) + " " + n(x.delay_at_ns) + " " + n(x.gap_ns) + " " + n(x.gap_at_ns) + " " + n(x.content_ns) +
         " " + n(x.content_s) + "\n";
  if (const auto& x = s.time.last)
    r += "tlast " + x->msh3 + "|" + x->msh4 + "|" + x->msh7 + "|" + x->msh10 + "|" + n(x->outcome) + " " + n(x->have) + n(x->near) +
         n(x->fold) + " " + n(x->fold_seconds) + " " + n(x->a_ns) + " " + n(x->first_ns) + " " + n(x->pre_have) + n(x->pre_second) + " " +
         n(x->pre_ns) + " " + n(x->pre_s) + "\n";
  return r;
}

// frugal: ISS-551  vitals of sender A every 10 min across the 2024-11-03 fall-back fold of America/New_York (offset-less MSH-7; a late
// message teaches a delay, then the clock walks back: a fold step, sticky), and sender C with no MSH-7 (rule 5 from the content, its
// content flag) whose first message is resent at once with the same MSH-10
std::vector<string> fold_stream() {
  const auto at = [](int h, int m) {
    char b[40];
    std::snprintf(b, sizeof b, "20241103%02d%02d00", h, m);
    return string(b);
  };
  const auto oru = [&](const string& app, const string& msh7, const string& id, const string& obr7, const std::vector<string>& obx) {
    string m = "MSH|^~\\&|" + app + "|FAC|R|R|" + msh7 + "||ORU^R01|" + id + "|P|2.6\rPID|1||MRN7^^^^MR||DOE^JANE||19800101|F\r" +
               "PV1|1|I|EUH-4TN-T434||||||||||||||||VPV1\rOBR|1||X|182777000^monitoring of patient^SCT|||" + obr7 + string(14, '|') +
               "DEV_1\r";
    for (const string& t : obx) m += "OBX|1|NM|147842^MDC_ECG_HEART_RATE^MDC||72|bpm||||||||" + t + "\r";
    return m;
  };
  const auto a = [&](int h, int m, const string& pass) {
    return oru("APP", at(h, m), "A" + at(h, m).substr(8, 4) + pass, at(h, m), {at(h, m + 3)});
  };
  const string c1 = oru("APP3", "", "C1", at(1, 50), {at(1, 58), at(1, 59), at(1, 0), at(1, 1)});
  std::vector<string> s = {a(0, 20, ""), a(0, 30, ""), a(0, 40, ""), a(0, 30, "L"), a(0, 50, "")};
  for (int m = 0; m <= 50; m += 10) s.push_back(a(1, m, ""));
  s.push_back(a(1, 55, ""));
  s.push_back(c1);
  s.push_back(c1);
  for (int m = 0; m <= 30; m += 10) s.push_back(a(1, m, "S"));
  s.push_back(oru("APP3", "", "C2", at(1, 10), {at(1, 10), at(1, 12)}));
  s.push_back(a(2, 0, ""));
  return s;
}

string test_path(const string& name) {
  const string p = string(HL7STORE_TEST_DIR) + "/" + name;
  for (const char* suffix : {"", "-wal", "-shm", ".wal"}) std::filesystem::remove(p + suffix);
  return p;
}

struct Engine {
  const char* name;
  std::function<std::unique_ptr<AdtStore>(const string&)> open;
};
std::vector<Engine> engines() {
  std::vector<Engine> e;
#ifdef HL7STORE_TEST_DUCKDB
  e.push_back({"duckdb", [](const string& p) { return std::make_unique<hl7store::DuckDbAdtStore>(p); }});
#endif
#ifdef HL7STORE_HAVE_SQLITE
  e.push_back({"sqlite", [](const string& p) { return std::make_unique<hl7store::SqliteAdtStore>(p); }});
#endif
  return e;
}

AdtSnapshot::Group group_of(AdtStore& st, AdtSnapshot::Kind k, const string& text) {
  AdtSnapshot::Group g;
  if (!st.find_group(k, text, g)) g.surviving = "(none)";
  return g;
}

}  // namespace

// frugal: verifies REQ-084  save then load gives every field back, in order; a session attached to the store that loads the checkpoint
// and is fed the rest of the stream stores the rows the uninterrupted session stored; reopening the file finds the checkpoint
TEST_CASE("adt store: save and load round trip, and a restore continues with the same rows", "[store][req084]") {
  const auto site = emory();
  const std::vector<string> msgs = stream();
  for (const Engine& e : engines()) {
    INFO(e.name);
    const string path = test_path(string("round_trip.") + e.name);
    AdtSnapshot end, back;
    string rest_a, rest_b;
    {
      auto st = e.open(path);
      CHECK_FALSE(st->load("feed-a", back));
      Session a(site);
      a.attach_adt_store(st.get(), "feed-a", AdtStoreRole::writer);
      const std::size_t k = 180;
      for (std::size_t i = 0; i < k; ++i) REQUIRE(a.add(msgs[i], static_cast<std::int64_t>(i) * 100).err == SessionErr::ok);
      a.adt_checkpoint();
      (void)a.take();
      for (std::size_t i = k; i < msgs.size(); ++i) REQUIRE(a.add(msgs[i], static_cast<std::int64_t>(i) * 100).err == SessionErr::ok);
      rest_a = canon_of(a.take());
      Session b(site);
      b.attach_adt_store(st.get(), "feed-a", AdtStoreRole::writer);
      REQUIRE(b.adt_load());
      AdtSnapshot pos;
      b.adt_export(pos);
      CHECK(pos.position.source_offset == std::optional<std::int64_t>((k - 1) * 100));
      for (std::size_t i = k; i < msgs.size(); ++i) REQUIRE(b.add(msgs[i], static_cast<std::int64_t>(i) * 100).err == SessionErr::ok);
      rest_b = canon_of(b.take());
      CHECK(!rest_a.empty());
      CHECK(rest_b == rest_a);
      a.adt_export(end);
      REQUIRE(end.groups.size() >= 2);
      REQUIRE(end.placements.size() >= 5);
      AdtClosedStay cs;   // frugal: REQ-084  the stays the stream closed are in the store (V2: an A03 with no A13 after it)
      REQUIRE(st->find_closed("feed-a", false, "V2", cs));
      CHECK(cs.patient == "P2");
      CHECK(cs.end_time_ns > cs.start_time_ns.value_or(cs.end_time_ns));
      REQUIRE(!end.tops.empty());
      REQUIRE(!end.visit_id_sources.empty());
      bool placeholder = false, account = false;
      for (const AdtSnapshot::Placement& p : end.placements) placeholder |= p.placeholder, account |= !p.account.empty();
      CHECK(placeholder);
      CHECK(account);
      st->save("feed-a", end, kNoPrune);
      REQUIRE(st->load("feed-a", back));
      CHECK(snap_text(back) == snap_text(end));
    }
    auto st = e.open(path);   // reopened: the schema is there, the checkpoint too
    AdtSnapshot again;
    REQUIRE(st->load("feed-a", again));
    CHECK(snap_text(again) == snap_text(end));
    CHECK_FALSE(st->load("feed-none", again));
    // save never writes the shared table: the snapshot's groups are not there (the session's put_merge calls were the only writes)
    for (const AdtSnapshot::Group& g : end.groups) {
      AdtSnapshot::Group f;
      const bool hit = st->find_group(static_cast<AdtSnapshot::Kind>(g.kind), g.aliases.at(0), f);
      CHECK((!hit || f.surviving == g.surviving));   // only as the writer's put_merge left it
    }
    auto bare = e.open(test_path(string("round_trip_bare.") + e.name));   // a store only ever saved to: no shared group at all
    bare->save("feed-a", end, kNoPrune);
    for (const AdtSnapshot::Group& g : end.groups) {
      AdtSnapshot::Group f;
      CHECK_FALSE(bare->find_group(static_cast<AdtSnapshot::Kind>(g.kind), g.aliases.at(0), f));
    }
  }
}

// frugal: verifies ISS-551
// frugal: verifies REQ-084  the fold stream in the store: for every k of a stream across a DST fall-back fold, a session that loads the
// checkpoint saved at k and is fed the rest stores the uninterrupted rows (fold times included) and ends with the same snapshot;
// the time section round-trips field by field (sorted senders, the message begun last; none: NULL columns), and a save replaces it
// (a feed's senders are its own)
TEST_CASE("adt store: the fold stream round-trips and a restore inside a DST fold continues with the same rows", "[store][req084][iss551]") {
  const auto site = emory();
  const std::vector<string> msgs = fold_stream();
  for (const Engine& e : engines()) {
    INFO(e.name);
    auto st = e.open(test_path(string("fold.") + e.name));
    for (std::size_t k = 0; k <= msgs.size(); ++k) {
      INFO("k " << k);
      Session a(site);
      a.attach_adt_store(st.get(), "fold", AdtStoreRole::writer);
      for (std::size_t i = 0; i < k; ++i) REQUIRE(a.add(msgs[i], static_cast<std::int64_t>(i)).err == SessionErr::ok);
      a.adt_checkpoint();
      AdtSnapshot saved, back;
      a.adt_export(saved);
      REQUIRE(st->load("fold", back));
      CHECK(snap_text(back) == snap_text(saved));
      (void)a.take();
      for (std::size_t i = k; i < msgs.size(); ++i) REQUIRE(a.add(msgs[i], static_cast<std::int64_t>(i)).err == SessionErr::ok);
      Session b(site);
      b.attach_adt_store(st.get(), "fold", AdtStoreRole::writer);
      REQUIRE(b.adt_load());
      for (std::size_t i = k; i < msgs.size(); ++i) REQUIRE(b.add(msgs[i], static_cast<std::int64_t>(i)).err == SessionErr::ok);
      CHECK(canon_of(b.take()) == canon_of(a.take()));
      AdtSnapshot ea, eb;
      a.adt_export(ea);
      b.adt_export(eb);
      CHECK(snap_text(eb) == snap_text(ea));
      if (k == msgs.size()) {   // the stream reached the fold states
        REQUIRE(saved.time.senders.size() == 2);
        CHECK((saved.time.senders[0].sticky && saved.time.senders[0].delay_ns > 0 && saved.time.senders[1].content_s != 0));
      }
    }
    // a section of odd values: no message begun last, empty texts; a later save of another feed leaves it
    AdtSnapshot s;
    s.time.senders.push_back({"", "", false, false, true, 0, 0, -1, 0, -1, 0, 7, 8});
    s.time.senders.push_back({"A^B", "F", true, true, false, -5, 1730613600, 60, -9, 70, 11, 0, 0});
    AdtSnapshot back;
    st->save("odd", s, kNoPrune);
    st->save("fold2", AdtSnapshot{}, kNoPrune);
    REQUIRE(st->load("odd", back));
    CHECK(!back.time.last);
    CHECK(snap_text(back) == snap_text(s));
    s.time.senders.pop_back();   // a save replaces the feed's senders
    s.time.last.emplace();
    s.time.last->msh10 = "X";
    st->save("odd", s, kNoPrune);
    REQUIRE(st->load("odd", back));
    CHECK(snap_text(back) == snap_text(s));
    REQUIRE(st->load("fold2", back));
    CHECK((back.time.senders.empty() && !back.time.last));
  }
}

// frugal: verifies REQ-084  a save that fails part way (a group of an unknown kind, rejected by the schema after the feed's placements
// were rewritten) leaves the previous checkpoint and writes no group
TEST_CASE("adt store: a failed save leaves the previous checkpoint", "[store][req084]") {
  const auto site = emory();
  const std::vector<string> msgs = stream();
  Session a(site);
  for (std::size_t i = 0; i < 120; ++i) a.add(msgs[i]);
  AdtSnapshot s1, s2;
  a.adt_export(s1);
  for (std::size_t i = 120; i < msgs.size(); ++i) a.add(msgs[i]);
  a.adt_export(s2);
  REQUIRE(snap_text(s1) != snap_text(s2));
  s2.groups.push_back({AdtSnapshot::patient, "ZS", {"ZA"}});
  s2.groups.push_back({9, "BAD", {"BAD2"}});
  for (const Engine& e : engines()) {
    INFO(e.name);
    auto st = e.open(test_path(string("atomic.") + e.name));
    AdtClosedStay old;   // frugal: REQ-084  a failed save prunes nothing (the prune is in its transaction)
    old.visit = "VOLD", old.patient = "POLD", old.end_time_ns = 5;
    st->put_closed("feed", old);
    st->save("feed", s1, kNoPrune);
    CHECK_THROWS_AS(st->save("feed", s2, 10), std::runtime_error);
    AdtClosedStay got;
    CHECK(st->find_closed("feed", false, "VOLD", got));
    AdtSnapshot back;
    REQUIRE(st->load("feed", back));
    CHECK(snap_text(back) == snap_text(s1));
    AdtSnapshot::Group g;
    CHECK_FALSE(st->find_group(AdtSnapshot::patient, "ZA", g));
    s2.groups.pop_back();   // the store still works after the failure
    st->save("feed", s2, kNoPrune);
    REQUIRE(st->load("feed", back));
    CHECK(snap_text(back) == snap_text(s2));
    CHECK_FALSE(st->find_group(AdtSnapshot::patient, "ZA", g));   // save keeps groups with the checkpoint only
    s2.groups.push_back({9, "BAD", {"BAD2"}});
  }
}

// frugal: verifies REQ-084  one writer of the shared groups: a reader's save leaves adt_group_name as the writer's put_merge left it, also
// when its checkpoint is stale ({S: a} after the writer merged S into T); load still gives the reader its own groups as saved
TEST_CASE("adt store: a reader's save, even a stale one, leaves the shared groups unchanged", "[store][req084]") {
  using V = std::vector<string>;
  for (const Engine& e : engines()) {
    INFO(e.name);
    auto st = e.open(test_path(string("stale.") + e.name));
    st->put_merge("feed-w", 1, AdtSnapshot::patient, "S", {"a"});
    st->put_merge("feed-w", 2, AdtSnapshot::patient, "T", {"S", "a"});
    AdtSnapshot stale;
    stale.groups.push_back({AdtSnapshot::patient, "S", {"a"}});
    stale.groups.push_back({AdtSnapshot::visit, "W2", {"W1"}});   // a group the writer never sent
    st->save("feed-r", stale, kNoPrune);
    for (const char* n : {"a", "S", "T"}) {
      const AdtSnapshot::Group g = group_of(*st, AdtSnapshot::patient, n);
      CHECK(g.surviving == "T");
      CHECK(g.aliases == V{"S", "a"});
    }
    AdtSnapshot::Group g;
    CHECK_FALSE(st->find_group(AdtSnapshot::visit, "W1", g));
    AdtSnapshot back;
    REQUIRE(st->load("feed-r", back));
    CHECK(snap_text(back) == snap_text(stale));
  }
}

// frugal: verifies REQ-084  put_merge maps every alias and the survivor to the survivor; a later merge re-points the names of the old
// survivor; find_group returns the survivor's whole group from any of its names; kinds are separate
TEST_CASE("adt store: put_merge and find_group, with re-pointing on a second merge", "[store][req084]") {
  using V = std::vector<string>;
  for (const Engine& e : engines()) {
    INFO(e.name);
    auto st = e.open(test_path(string("merge.") + e.name));
    AdtSnapshot::Group g;
    CHECK_FALSE(st->find_group(AdtSnapshot::patient, "A", g));
    st->put_merge("feed-w", 1, AdtSnapshot::patient, "B", {"A"});
    for (const char* n : {"A", "B"}) {
      g = group_of(*st, AdtSnapshot::patient, n);
      CHECK(g.kind == AdtSnapshot::patient);
      CHECK(g.surviving == "B");
      CHECK(g.aliases == V{"A"});
    }
    CHECK_FALSE(st->find_group(AdtSnapshot::visit, "A", g));
    CHECK_FALSE(st->find_group(AdtSnapshot::patient, "C", g));
    st->put_merge("feed-w", 2, AdtSnapshot::patient, "C", {"B"});   // B's group joins C: A follows its old survivor
    for (const char* n : {"A", "B", "C"}) {
      g = group_of(*st, AdtSnapshot::patient, n);
      CHECK(g.surviving == "C");
      CHECK(g.aliases == V{"A", "B"});
    }
    st->put_merge("feed-w", 3, AdtSnapshot::patient, "E", {"D"});
    st->put_merge("feed-w", 4, AdtSnapshot::patient, "D", {"C", "E", "A", "B"});   // the whole group, a new survivor out of the other group
    g = group_of(*st, AdtSnapshot::patient, "A");
    CHECK(g.surviving == "D");
    CHECK(g.aliases == V{"A", "B", "C", "E"});
    st->put_merge("feed-w", 5, AdtSnapshot::visit, "V2", {"V1"});
    CHECK(group_of(*st, AdtSnapshot::visit, "V1").surviving == "V2");
    CHECK(group_of(*st, AdtSnapshot::patient, "D").aliases.size() == 4);
    st->put_merge("feed-w", 6, AdtSnapshot::account, "", {});   // an empty group: nothing to find
    CHECK_FALSE(st->find_group(AdtSnapshot::account, "", g));
  }
}

// frugal: verifies ISS-552
// frugal: verifies REQ-084  merge groups versioned by (feed, seq): find_group gives the newest version; rollback_groups(feed, k) undoes
// the feed's put_merge calls above k, newest first (an earlier version is current again, a name new after k is gone, the re-pointing
// of a later merge that joined two groups is undone), leaves another feed's changes and its own at or below k, and repeats as a no-op;
// the re-fed merges then give the groups the uninterrupted run left; a save drops the feed's history at or below its checkpoint's seq
TEST_CASE("adt store: merge groups versioned by commit seq, rolled back by feed", "[store][iss552][req084]") {
  using V = std::vector<string>;
  for (const Engine& e : engines()) {
    INFO(e.name);
    auto st = e.open(test_path(string("group_rollback.") + e.name));
    const auto all = [&] {   // every name's group as one text
      string r;
      for (const char* n : {"A", "B", "C", "D", "E", "Q1", "Q2", "X1", "X2"}) {
        const AdtSnapshot::Group g = group_of(*st, AdtSnapshot::patient, n);
        r += string(n) + ":" + g.surviving;
        for (const string& a : g.aliases) r += "," + a;
        r += " ";
      }
      return r + group_of(*st, AdtSnapshot::visit, "V1").surviving;
    };
    st->put_merge("feed-w", 1, AdtSnapshot::patient, "B", {"A"});   // at or below the checkpoint (seq 2)
    st->put_merge("feed-w", 2, AdtSnapshot::patient, "E", {"D"});
    st->put_merge("feed-x", 7, AdtSnapshot::patient, "X2", {"X1"});   // another feed's history (a writer moved): never rolled back
    const string at_k = all();
    CHECK(group_of(*st, AdtSnapshot::patient, "A").surviving == "B");
    // after the checkpoint: a new group, a merge that joins B's group into C (A re-pointed), a second change of the same names in one
    // message (seq 4 twice), a visit group
    st->put_merge("feed-w", 3, AdtSnapshot::patient, "Q2", {"Q1"});
    st->put_merge("feed-w", 4, AdtSnapshot::patient, "C", {"A", "B"});
    st->put_merge("feed-w", 4, AdtSnapshot::patient, "D", {"A", "B", "C", "E"});
    st->put_merge("feed-w", 5, AdtSnapshot::visit, "V2", {"V1"});
    const string at_end = all();
    AdtSnapshot::Group g = group_of(*st, AdtSnapshot::patient, "A");   // the newest version
    CHECK(g.surviving == "D");
    CHECK(g.aliases == V{"A", "B", "C", "E"});
    st->rollback_groups("feed-w", 4);   // the seq-5 visit merge undone: V1 new again
    CHECK_FALSE(st->find_group(AdtSnapshot::visit, "V1", g));
    CHECK(group_of(*st, AdtSnapshot::patient, "A").surviving == "D");
    st->rollback_groups("feed-w", 2);   // both seq-4 merges (re-pointing included) and the seq-3 group undone
    CHECK(all() == at_k);
    g = group_of(*st, AdtSnapshot::patient, "A");
    CHECK(g.surviving == "B");
    CHECK(g.aliases == V{"A"});
    CHECK(group_of(*st, AdtSnapshot::patient, "C").surviving == "(none)");
    CHECK(group_of(*st, AdtSnapshot::patient, "Q1").surviving == "(none)");
    CHECK(group_of(*st, AdtSnapshot::patient, "X1").surviving == "X2");   // feed-x untouched
    st->rollback_groups("feed-w", 2);   // again: nothing left above 2
    st->rollback_groups("feed-none", 0);   // a feed with no history: nothing
    CHECK(all() == at_k);
    // the re-fed merges write the rest again: the groups as the uninterrupted run left them, and a second rollback still works
    st->put_merge("feed-w", 3, AdtSnapshot::patient, "Q2", {"Q1"});
    st->put_merge("feed-w", 4, AdtSnapshot::patient, "C", {"A", "B"});
    st->put_merge("feed-w", 4, AdtSnapshot::patient, "D", {"A", "B", "C", "E"});
    st->put_merge("feed-w", 5, AdtSnapshot::visit, "V2", {"V1"});
    CHECK(all() == at_end);
    st->rollback_groups("feed-w", 3);   // back to seq 3: {Q2: Q1} stays, the seq-4 re-pointing goes
    CHECK(group_of(*st, AdtSnapshot::patient, "Q1").surviving == "Q2");
    CHECK(group_of(*st, AdtSnapshot::patient, "A").surviving == "B");
    CHECK(group_of(*st, AdtSnapshot::patient, "D").surviving == "E");
    // a save of seq 3 drops the feed's history at or below 3: a rollback to 0 then undoes nothing of it
    AdtSnapshot ck;
    ck.position.seq = 3;
    st->save("feed-w", ck, kNoPrune);
    st->rollback_groups("feed-w", 0);
    CHECK(group_of(*st, AdtSnapshot::patient, "A").surviving == "B");
    CHECK(group_of(*st, AdtSnapshot::patient, "Q1").surviving == "Q2");
    CHECK(group_of(*st, AdtSnapshot::patient, "X1").surviving == "X2");
    st->rollback_groups("feed-x", 0);   // feed-x's history is its own: its seq-7 merge undone
    CHECK(group_of(*st, AdtSnapshot::patient, "X1").surviving == "(none)");
  }
}

// frugal: verifies ISS-552
// frugal: verifies REQ-084  restart with a merge-group cap on each engine: a capped writer restored on the store as the uninterrupted
// run left it (a merge after the checkpoint, and an alias of its group named before it; a later merge that re-points an evicted
// group) stores the uninterrupted rows and leaves the same groups
TEST_CASE("adt store: a capped writer restored from the store as the run left it gives the uninterrupted rows", "[store][iss552][req084]") {
  const auto site = emory();
  const std::vector<string> msgs = {adt("A40", "ZB", "", "", 0, "ZA^^^^MR"), adt("A40", "Q9", "", "", 10, "Q8^^^^MR"),
                                    adt("A08", "Q9", "", "", 20),            adt("A01", "ZQ1", bed4(0), "ZV1", 30),
                                    adt("A08", "ZA", "", "", 40),            adt("A40", "ZQ2", "", "", 50, "ZQ1^^^^MR"),
                                    adt("A40", "ZC", "", "", 60, "ZB^^^^MR"), adt("A08", "ZA", "", "", 70),
                                    adt("A02", "ZQ1", bed4(1), "ZV1", 80)};
  const std::size_t k = 3;
  SessionOptions o;
  o.adt_max_groups = 1;
  for (const Engine& e : engines()) {
    INFO(e.name);
    auto st = e.open(test_path(string("cap_restore.") + e.name));
    Session a(site, o);
    a.attach_adt_store(st.get(), "feed-a", AdtStoreRole::writer);
    for (std::size_t i = 0; i < k; ++i) REQUIRE(a.add(msgs[i]).err == SessionErr::ok);
    a.adt_checkpoint();
    REQUIRE(a.report().adt_evictions >= 1);
    (void)a.take();
    for (std::size_t i = k; i < msgs.size(); ++i) REQUIRE(a.add(msgs[i]).err == SessionErr::ok);
    const string rows_a = canon_of(a.take());
    REQUIRE(group_of(*st, AdtSnapshot::patient, "ZQ1").surviving == "ZQ2");
    REQUIRE(group_of(*st, AdtSnapshot::patient, "ZA").surviving == "ZC");
    Session b(site, o);
    b.attach_adt_store(st.get(), "feed-a", AdtStoreRole::writer);
    REQUIRE(b.adt_load());
    CHECK(group_of(*st, AdtSnapshot::patient, "ZQ1").surviving == "(none)");
    CHECK(group_of(*st, AdtSnapshot::patient, "ZA").surviving == "ZB");
    for (std::size_t i = k; i < msgs.size(); ++i) REQUIRE(b.add(msgs[i]).err == SessionErr::ok);
    CHECK(canon_of(b.take()) == rows_a);
    CHECK(group_of(*st, AdtSnapshot::patient, "ZQ1").surviving == "ZQ2");
    const AdtSnapshot::Group g = group_of(*st, AdtSnapshot::patient, "ZA");
    CHECK(g.surviving == "ZC");
    CHECK(g.aliases == std::vector<string>{"ZA", "ZB"});
  }
}

// frugal: verifies REQ-084  the feed's closed stays (owner 2026-11-29), rows versioned by commit sequence: find_closed gives the key's
// highest-seq row with every field (the placeholder flag is part of the key); a later seq is a new version, the same seq replaces its
// row; a tombstone makes the key's stay none; rollback_closed drops the feed's rows above a seq (an earlier version is current
// again), not another feed's; a save drops the feed's rows that ended before its bound (at the bound: kept; INT64_MIN: none; a
// tombstone goes with its stay), not another feed's; the rows survive a reopen of the file
TEST_CASE("adt store: closed stays: versioned find, tombstone, rollback by seq, prune at save", "[store][req084]") {
  const auto text = [](const AdtClosedStay& c) {
    return c.visit + "|" + c.patient + "|" + c.account + "|" + c.bed.hospital + "^" + c.bed.unit + "^" + c.bed.id + "|" + c.bed.raw + "|" +
           (c.start_time_ns ? std::to_string(*c.start_time_ns) : "-") + "|" + std::to_string(c.end_time_ns) + "|" +
           std::to_string(c.source) + std::to_string(c.placeholder) + "|" + std::to_string(c.seq);
  };
  const auto stay = [](const string& visit, const string& patient, std::int64_t end, std::uint64_t seq, bool ph = false) {
    AdtClosedStay c;
    c.visit = visit, c.patient = patient, c.account = ph ? "" : "AC-" + patient;
    c.bed = {"EUH", "4TN", "T410", "EUH-4TN-T410"};
    c.start_time_ns = end - 100, c.end_time_ns = end, c.source = 1, c.placeholder = ph, c.seq = seq;
    return c;
  };
  const auto tomb = [](const string& visit, std::int64_t end, std::uint64_t seq) {
    AdtClosedStay c;
    c.visit = visit, c.end_time_ns = end, c.seq = seq, c.tombstone = true;
    return c;
  };
  for (const Engine& e : engines()) {
    INFO(e.name);
    const string path = test_path(string("closed.") + e.name);
    {
      auto st = e.open(path);
      AdtClosedStay got;
      CHECK_FALSE(st->find_closed("feed", false, "V1", got));
      const AdtClosedStay v1 = stay("V1", "P1", 1000, 1), p2 = stay("", "P2", 2000, 2, true), v1b = stay("V1", "P9", 3000, 4);
      st->put_closed("feed", v1);
      st->put_closed("feed", p2);
      st->put_closed("other", v1);
      REQUIRE(st->find_closed("feed", false, "V1", got));
      CHECK(text(got) == text(v1));
      REQUIRE(st->find_closed("feed", true, "P2", got));
      CHECK(text(got) == text(p2));
      CHECK_FALSE(st->find_closed("feed", false, "P2", got));   // the placeholder flag is part of the key
      CHECK_FALSE(st->find_closed("feed", true, "V1", got));
      AdtClosedStay nostart = stay("V3", "P3", 1500, 3);
      nostart.start_time_ns.reset();
      st->put_closed("feed", nostart);
      REQUIRE(st->find_closed("feed", false, "V3", got));
      CHECK_FALSE(got.start_time_ns.has_value());
      st->put_closed("feed", v1b);   // a later close of V1 (seq 4): the current version
      REQUIRE(st->find_closed("feed", false, "V1", got));
      CHECK(text(got) == text(v1b));
      AdtClosedStay v1c = v1b;   // the same seq again: replaces its row
      v1c.patient = "P8";
      st->put_closed("feed", v1c);
      REQUIRE(st->find_closed("feed", false, "V1", got));
      CHECK(got.patient == "P8");
      st->put_closed("feed", tomb("V3", 1500, 5));   // V3 reopened at seq 5: none
      CHECK_FALSE(st->find_closed("feed", false, "V3", got));
      st->rollback_closed("feed", 4);   // the tombstone goes: V3's stay is back
      REQUIRE(st->find_closed("feed", false, "V3", got));
      CHECK(text(got) == text(nostart));
      st->rollback_closed("feed", 3);   // V1's seq-4 row goes: the seq-1 row is current again
      REQUIRE(st->find_closed("feed", false, "V1", got));
      CHECK(text(got) == text(v1));
      REQUIRE(st->find_closed("other", false, "V1", got));   // another feed: untouched
      st->put_closed("feed", v1b);
      st->put_closed("feed", tomb("V3", 1500, 5));
      AdtSnapshot s;
      st->save("feed", s, kNoPrune);
      CHECK(st->find_closed("feed", true, "P2", got));
      st->save("feed", s, 2000);   // V1 seq 1 (1000), V3 (1500) and its tombstone go; P2 ends at the bound: kept; V1 seq 4 kept
      CHECK(st->find_closed("feed", true, "P2", got));
      CHECK_FALSE(st->find_closed("feed", false, "V3", got));
      st->rollback_closed("feed", 4);   // nothing of V3 is left to come back
      CHECK_FALSE(st->find_closed("feed", false, "V3", got));
      REQUIRE(st->find_closed("feed", false, "V1", got));
      CHECK(text(got) == text(v1b));
      st->rollback_closed("feed", 3);   // V1's only row left was seq 4: none now
      CHECK_FALSE(st->find_closed("feed", false, "V1", got));
      st->put_closed("feed", v1b);
      st->save("feed", s, 2001);
      CHECK_FALSE(st->find_closed("feed", true, "P2", got));
      CHECK(st->find_closed("feed", false, "V1", got));
      CHECK(st->find_closed("other", false, "V1", got));   // another feed's row (end 1000): not this save's
      st->rollback_closed("none", 0);   // a feed with no rows: nothing
    }
    auto st = e.open(path);   // reopened: the rows are there
    AdtClosedStay got;
    REQUIRE(st->find_closed("feed", false, "V1", got));
    CHECK(got.patient == "P9");
    CHECK(got.seq == 4);
    CHECK(st->find_closed("other", false, "V1", got));
    st->rollback_closed("other", 0);   // a load with no checkpoint: the feed's rows all go
    CHECK_FALSE(st->find_closed("other", false, "V1", got));
  }
}

#ifdef HL7STORE_TEST_DUCKDB   // not under TSan (races inside the uninstrumented libduckdb; top of this file)
// frugal: verifies REQ-084  DuckDB, one process: a writer session and a reader session on two threads share one store (the writer's
// merges and both feeds' checkpoints run at once); afterwards every merge is found, a new reader meeting an alias gets the survivor,
// and each feed's checkpoint loads as its session exports it
TEST_CASE("adt store: duckdb writer and reader sessions on two threads", "[store][req084]") {
  const auto site = emory();
  hl7store::DuckDbAdtStore st(test_path("threads.duckdb"));
  constexpr int kN = 25;   // each commit syncs the file: kept small (about 1 s)
  Session w(site), r(site);
  w.attach_adt_store(&st, "feed-w", AdtStoreRole::writer, 6);
  r.attach_adt_store(&st, "feed-r", AdtStoreRole::reader, 5);
  std::atomic<int> bad{0};
  std::thread tw([&] {
    try {
      for (int i = 0; i < kN; ++i) {
        const string P = "P" + std::to_string(i);
        if (w.add(adt("A01", P, "EUH-4TN-T" + std::to_string(100 + i), "V" + std::to_string(i), i * 2)).err != SessionErr::ok) ++bad;
        if (w.add(adt("A40", P, "", "", i * 2 + 1, "Q" + std::to_string(i) + "^^^^MR")).err != SessionErr::ok) ++bad;
      }
    } catch (...) {
      bad += 1000;
    }
  });
  std::thread tr([&] {
    try {
      for (int i = 0; i < kN; ++i) {
        const string R = "R" + std::to_string(i);
        if (r.add(adt("A01", R, "EUH-5TS-T" + std::to_string(100 + i), "RV" + std::to_string(i), i * 2)).err != SessionErr::ok) ++bad;
        AdtSnapshot::Group g;
        st.find_group(AdtSnapshot::patient, "Q" + std::to_string(i), g);   // races the writer: either answer is fine
      }
    } catch (...) {
      bad += 1000;
    }
  });
  tw.join();
  tr.join();
  CHECK(bad == 0);
  for (int i = 0; i < kN; ++i) {
    const AdtSnapshot::Group g = group_of(st, AdtSnapshot::patient, "Q" + std::to_string(i));
    REQUIRE(g.surviving == "P" + std::to_string(i));
  }
  using SF = std::pair<Session*, const char*>;
  for (auto [s, feed] : {SF{&w, "feed-w"}, SF{&r, "feed-r"}}) {
    s->adt_checkpoint();
    AdtSnapshot ex, back;
    s->adt_export(ex);
    REQUIRE(st.load(feed, back));
    CHECK(snap_text(back) == snap_text(ex));
  }
  Session r2(site);
  r2.attach_adt_store(&st, "feed-r2", AdtStoreRole::reader);
  REQUIRE(r2.add(adt("A01", "Q7", "EUH-6TN-T600", "QV7", 1000)).err == SessionErr::ok);
  AdtSnapshot s;
  r2.adt_export(s);
  REQUIRE(s.placements.size() == 1);
  CHECK(s.placements[0].patient == "P7");
  REQUIRE(s.groups.size() == 1);
  CHECK(s.groups[0].surviving == "P7");
}
#endif

#ifdef HL7STORE_HAVE_SQLITE
// frugal: verifies REQ-084  SQLite, two processes on one file: a forked writer process merges while this (reader) process looks groups up
// and checkpoints its own feed at the same time (WAL: both make progress; the busy timeout covers the two writers' checkpoints);
// the reader sees the writer's first merge as soon as it is committed, and every merge after the writer exits
TEST_CASE("adt store: sqlite writer and reader in two processes on one file", "[store][req084]") {
  const auto site = emory();
  const string path = test_path("two_proc.sqlite");
  { hl7store::SqliteAdtStore init(path); }   // the schema, before the fork
  constexpr int kN = 120;
  int ready[2];
  REQUIRE(pipe(ready) == 0);
  const pid_t pid = fork();
  REQUIRE(pid >= 0);
  if (pid == 0) {   // the writer process: no Catch2 here; the exit code says how it went
    close(ready[0]);
    int code = 0;
    try {
      hl7store::SqliteAdtStore st(path);
      Session w(site);
      w.attach_adt_store(&st, "feed-w", AdtStoreRole::writer, 30);
      for (int i = 0; i < kN; ++i) {
        const string P = "P" + std::to_string(i);
        if (w.add(adt("A01", P, "EUH-4TN-T" + std::to_string(100 + i), "V" + std::to_string(i), i * 2)).err != SessionErr::ok) code = 2;
        if (w.add(adt("A40", P, "", "", i * 2 + 1, "Q" + std::to_string(i) + "^^^^MR")).err != SessionErr::ok) code = 2;
        if (i == 0 && write(ready[1], "r", 1) != 1) code = 3;
      }
      w.adt_checkpoint();
    } catch (...) {
      code = 4;
    }
    close(ready[1]);
    _exit(code);
  }
  close(ready[1]);
  char c = 0;
  REQUIRE(read(ready[0], &c, 1) == 1);   // the writer's first merge is committed
  close(ready[0]);
  hl7store::SqliteAdtStore st(path);
  Session r(site);
  r.attach_adt_store(&st, "feed-r", AdtStoreRole::reader, 10);
  REQUIRE(r.add(adt("A01", "Q0", "EUH-6TN-T600", "QV0", 5000)).err == SessionErr::ok);   // the alias: the writer's survivor
  int found = 0;
  for (int i = 1; i < kN; ++i) {   // while the writer runs
    REQUIRE(r.add(adt("A01", "R" + std::to_string(i), "EUH-5TS-T" + std::to_string(100 + i), "RV" + std::to_string(i), 5000 + i)).err ==
            SessionErr::ok);
    AdtSnapshot::Group g;
    found += st.find_group(AdtSnapshot::patient, "Q" + std::to_string(i), g) ? 1 : 0;
  }
  int status = 0;
  REQUIRE(waitpid(pid, &status, 0) == pid);
  REQUIRE(WIFEXITED(status));
  CHECK(WEXITSTATUS(status) == 0);
  INFO("merges seen while the writer ran: " << found);
  AdtSnapshot s;
  r.adt_export(s);
  REQUIRE(!s.groups.empty());
  CHECK(s.groups[0].surviving == "P0");
  bool q0 = false;
  for (const AdtSnapshot::Placement& p : s.placements) q0 |= p.visit == "QV0" && p.patient == "P0";
  CHECK(q0);
  for (int i = 0; i < kN; ++i) REQUIRE(group_of(st, AdtSnapshot::patient, "Q" + std::to_string(i)).surviving == "P" + std::to_string(i));
  AdtSnapshot wck;
  REQUIRE(st.load("feed-w", wck));   // the writer process's checkpoint
  CHECK(wck.placements.size() == kN);
  CHECK(wck.groups.size() == kN);
  r.adt_checkpoint();
  AdtSnapshot rck, ex;
  r.adt_export(ex);
  REQUIRE(st.load("feed-r", rck));
  CHECK(snap_text(rck) == snap_text(ex));
}
#endif

namespace {

// every buffer of every column (children too) of a C batch, as bytes: equal for equal rows
string c_batch_bytes(const hl7c_batch* b) {
  string r = std::to_string(hl7c_batch_row_count(b)) + "|";
  const auto add = [&](const hl7c_span& sp) {
    const auto n = static_cast<std::size_t>(sp.ptr ? sp.len * (sp.elem_size > 0 ? sp.elem_size : 1) : 0);
    r += std::to_string(n) + ":";
    if (n) r.append(static_cast<const char*>(sp.ptr), n);
  };
  for (int32_t c = 0; c < hl7c_batch_column_count(b); ++c) {
    hl7c_column_desc d{};
    REQUIRE(hl7c_column_info(b, c, -1, &d).code == HL7C_OK);
    hl7c_span sp{};
    if (d.nullable && hl7c_column_validity(b, c, &sp).code == HL7C_OK) add(sp);
    for (int32_t ch = -1; ch < d.child_count; ++ch) {
      if (hl7c_column_data(b, c, ch, &sp).code == HL7C_OK) add(sp);
      if (hl7c_column_offsets(b, c, ch, &sp).code == HL7C_OK) add(sp);
    }
  }
  return r;
}

// take() of a C session, every batch as c_batch_bytes
string c_take(hl7c_session* s) {
  std::vector<hl7c_batch*> out(static_cast<std::size_t>(hl7c_session_bed_count(s) + HL7C_SESSION_TAKE_FIXED));
  REQUIRE(hl7c_session_take(s, out.data(), static_cast<int32_t>(out.size())).code == HL7C_OK);
  string r;
  for (hl7c_batch* b : out) {
    r += c_batch_bytes(b) + "\n";
    hl7c_batch_free(b);
  }
  return r;
}

struct CEngine {
  const char* name;
  hl7c_status (*open)(const string& path, hl7c_adt_store* t, hl7store_handle** h);
};
std::vector<CEngine> c_engines() {
  std::vector<CEngine> e;
#ifdef HL7STORE_TEST_TSAN
  const bool duckdb = false;   // races inside the uninstrumented libduckdb (top of this file)
#else
  const bool duckdb = hl7store_has_duckdb() != 0;
#endif
  if (duckdb)
    e.push_back({"duckdb", [](const string& p, hl7c_adt_store* t, hl7store_handle** h) {
                   return hl7store_open_duckdb(p.data(), static_cast<int64_t>(p.size()), t, h);
                 }});
  if (hl7store_has_sqlite())
    e.push_back({"sqlite", [](const string& p, hl7c_adt_store* t, hl7store_handle** h) {
                   return hl7store_open_sqlite(p.c_str(), -1, 0, t, h);
                 }});
  return e;
}

// records what a table's load / find_group pushes (groups as "kind surviving aliases...", placements as "visit patient")
struct RecSink {
  int metas = 0;
  int32_t fail = HL7C_OK;
  std::vector<string> groups, placements, closed, times;   // times: "msh3 msh4 flags" (ISS-551)
  string last;   // frugal: ISS-551  the meta's time_last: "msh7 msh10 outcome", "-" when absent
  static RecSink& of(void* lib) { return *static_cast<RecSink*>(lib); }
  static string text(const hl7c_text& t) { return string(t.ptr ? t.ptr : "", static_cast<std::size_t>(t.len)); }
  hl7c_adt_sink table() {
    hl7c_adt_sink s{};
    s.lib = this;
    s.meta = [](void* lib, const hl7c_adt_meta* m) -> int32_t {
      RecSink& r = of(lib);
      if (r.fail != HL7C_OK) return r.fail;
      ++r.metas;
      const hl7c_adt_time_last& l = m->time_last;
      r.last = l.present ? text(l.msh7) + " " + text(l.msh10) + " " + std::to_string(l.outcome) : string("-");
      return HL7C_OK;
    };
    s.time = [](void* lib, const hl7c_adt_time* t) -> int32_t {
      of(lib).times.push_back(text(t->msh3) + " " + text(t->msh4) + " " + std::to_string(t->flags));
      return of(lib).fail;
    };
    s.group = [](void* lib, const hl7c_adt_group* g) -> int32_t {
      string r = std::to_string(g->kind) + " " + text(g->surviving);
      for (int64_t i = 0; i < g->alias_count; ++i) r += " " + text(g->aliases[i]);
      of(lib).groups.push_back(r);
      return of(lib).fail;
    };
    s.placement = [](void* lib, const hl7c_adt_placement* p) -> int32_t {
      of(lib).placements.push_back(text(p->visit) + " " + text(p->patient));
      return of(lib).fail;
    };
    s.closed = [](void* lib, const hl7c_adt_closed* c) -> int32_t {
      of(lib).closed.push_back(text(c->visit) + " " + text(c->patient) + " " + std::to_string(c->placeholder) + " seq " +
                               std::to_string(c->seq));
      return of(lib).fail;
    };
    s.top = [](void* lib, const hl7c_adt_top*) -> int32_t { return of(lib).fail; };
    return s;
  }
};

string last_error() {
  int64_t n = -1;
  const char* p = hl7store_last_error(&n);
  REQUIRE(n == static_cast<int64_t>(std::strlen(p)));
  return string(p, static_cast<std::size_t>(n));
}

}  // namespace

// frugal: verifies REQ-084  the C face (hl7store/hl7store_c.h): a table from hl7store_open_* attached to C ABI sessions. A session
// checkpointed at message k and a new session that loads it and is fed the rest take the same batches (every buffer); the position is
// the checkpoint's; a reader session resolves an alias the writer merged; a callback that breaks the protocol, and a file the engine
// refuses, report a code and the message
TEST_CASE("adt store: the C face drives a C ABI session through the vtable", "[store][req084]") {
  std::ifstream f(string(HL7CORE_PROFILES_DIR) + "/sites/emory.profile.json", std::ios::binary);
  std::stringstream ss;
  ss << f.rdbuf();
  const string js = ss.str();
  hl7c_site* site = nullptr;
  hl7c_site_error se{};
  REQUIRE(hl7c_site_load(js.data(), static_cast<int64_t>(js.size()), &site, &se).code == HL7C_OK);
  const std::vector<string> msgs = stream();
  const std::size_t k = 180;
  REQUIRE(!c_engines().empty());
  for (const CEngine& e : c_engines()) {
    INFO(e.name);
    hl7c_adt_store t{};
    hl7store_handle* h = nullptr;
    REQUIRE(e.open(test_path(string("c_face.") + e.name), &t, &h).code == HL7C_OK);
    CHECK(last_error().empty());
    REQUIRE(h != nullptr);
    CHECK(t.ctx == h);
    CHECK(t.size == sizeof(hl7c_adt_store));
    hl7c_outcome o{};
    const auto add = [&](hl7c_session* s, std::size_t i) {
      REQUIRE(hl7c_session_add(s, msgs[i].data(), static_cast<int64_t>(msgs[i].size()), static_cast<int64_t>(i) * 100, &o).code == HL7C_OK);
      REQUIRE(o.error == HL7C_SESSION_OK);
    };
    hl7c_session* a = nullptr;
    hl7c_session* b = nullptr;
    REQUIRE(hl7c_session_create(site, nullptr, 0, 0, &a).code == HL7C_OK);
    REQUIRE(hl7c_session_create(site, nullptr, 0, 0, &b).code == HL7C_OK);
    REQUIRE(hl7c_session_attach_adt_store(a, &t, "feed-a", -1, HL7C_ADT_WRITER, 0).code == HL7C_OK);
    for (std::size_t i = 0; i < k; ++i) add(a, i);
    REQUIRE(hl7c_session_adt_save(a).code == HL7C_OK);
    (void)c_take(a);
    for (std::size_t i = k; i < msgs.size(); ++i) add(a, i);
    const string rest_a = c_take(a);
    REQUIRE(hl7c_session_attach_adt_store(b, &t, "feed-a", 6, HL7C_ADT_WRITER, 0).code == HL7C_OK);
    int32_t loaded = 0;
    REQUIRE(hl7c_session_adt_load(b, &loaded).code == HL7C_OK);
    REQUIRE(loaded == 1);
    hl7c_adt_position pos{};
    REQUIRE(hl7c_session_adt_position(b, &pos).code == HL7C_OK);
    CHECK(pos.committed == 1);
    CHECK(pos.source_offset == static_cast<int64_t>((k - 1) * 100));
    CHECK(pos.has_msh_time == 1);
    CHECK(pos.control_id.len > 0);
    CHECK(pos.seq == k);   // frugal: REQ-084  the checkpoint's commit sequence
    for (std::size_t i = k; i < msgs.size(); ++i) add(b, i);
    CHECK(c_take(b) == rest_a);
    // a reader session: an alias the writer merged (A40 of P0 into X0) resolves to the survivor
    hl7c_session* r = nullptr;
    REQUIRE(hl7c_session_create(site, nullptr, 0, 0, &r).code == HL7C_OK);
    REQUIRE(hl7c_session_attach_adt_store(r, &t, "feed-r", -1, HL7C_ADT_READER, 0).code == HL7C_OK);
    const string q = adt("A01", "X0", "EUH-6TN-T600", "QV0", 5000);
    REQUIRE(hl7c_session_add(r, q.data(), static_cast<int64_t>(q.size()), 0, &o).code == HL7C_OK);
    REQUIRE(hl7c_session_adt_save(r).code == HL7C_OK);
    hl7store_handle* h2 = nullptr;
    hl7c_adt_store t2{};
    REQUIRE(e.open(test_path(string("c_face.") + e.name + "x"), &t2, &h2).code == HL7C_OK);   // a second (fresh) file: no checkpoint
    REQUIRE(hl7c_session_attach_adt_store(r, &t2, "feed-r", -1, HL7C_ADT_READER, 0).code == HL7C_OK);
    REQUIRE(hl7c_session_adt_load(r, &loaded).code == HL7C_OK);
    CHECK(loaded == 0);
    REQUIRE(hl7c_session_attach_adt_store(r, &t, "feed-r", -1, HL7C_ADT_READER, 0).code == HL7C_OK);
    REQUIRE(hl7c_session_adt_load(r, &loaded).code == HL7C_OK);
    REQUIRE(loaded == 1);
    // the table's load, through a sink of our own: the reader's checkpoint holds the writer's group {P0: X0} and its placement
    RecSink rec;
    const hl7c_adt_sink sink = rec.table();
    int32_t found = 0;
    REQUIRE(t.load(t.ctx, "feed-r", 6, &sink, &found) == HL7C_OK);
    REQUIRE(found == 1);
    CHECK(rec.metas == 1);
    CHECK(rec.groups == std::vector<string>{"1 P0 X0"});
    CHECK(rec.placements == std::vector<string>{"QV0 P0"});
    CHECK(rec.times == std::vector<string>{"APP FAC " + std::to_string(HL7C_ADT_TIME_ANCHORED)});   // frugal: ISS-551  the reader's sender
    CHECK(rec.last.rfind("202401", 0) == 0);   // its one message, begun last (MSH-7 with its offset, MSH-10, outcome)
    found = -1;
    REQUIRE(t.find_group(t.ctx, HL7C_ADT_PATIENT, "X0", 2, &sink, &found) == HL7C_OK);
    CHECK(found == 1);
    CHECK(rec.groups.back() == "1 P0 X0");
    REQUIRE(t.find_group(t.ctx, HL7C_ADT_PATIENT, "nobody", 6, &sink, &found) == HL7C_OK);
    CHECK(found == 0);
    CHECK(t.find_group(t.ctx, 9, "X0", 2, &sink, &found) == HL7C_E_ARG);
    CHECK(last_error() == "find_group: bad argument");
    // frugal: ISS-552  the merge groups through the table: put_merge carries the feed and seq; rollback_groups undoes the feed's
    // later changes (P0's group as the writer session left it again)
    const hl7c_text al[] = {{"P0", 2}, {"X0", 2}};
    REQUIRE(t.put_merge(t.ctx, "feed-a", 6, 1000, HL7C_ADT_PATIENT, "Z9", 2, al, 2) == HL7C_OK);
    REQUIRE(t.find_group(t.ctx, HL7C_ADT_PATIENT, "X0", 2, &sink, &found) == HL7C_OK);
    CHECK(rec.groups.back() == "1 Z9 P0 X0");
    REQUIRE(t.rollback_groups(t.ctx, "feed-r", 6, 0) == HL7C_OK);   // another feed: nothing
    REQUIRE(t.find_group(t.ctx, HL7C_ADT_PATIENT, "X0", 2, &sink, &found) == HL7C_OK);
    CHECK(rec.groups.back() == "1 Z9 P0 X0");
    REQUIRE(t.rollback_groups(t.ctx, "feed-a", 6, 999) == HL7C_OK);
    REQUIRE(t.find_group(t.ctx, HL7C_ADT_PATIENT, "X0", 2, &sink, &found) == HL7C_OK);
    CHECK(rec.groups.back() == "1 P0 X0");
    REQUIRE(t.find_group(t.ctx, HL7C_ADT_PATIENT, "Z9", 2, &sink, &found) == HL7C_OK);
    CHECK(found == 0);
    CHECK(t.put_merge(t.ctx, "feed-a", 6, 1001, 9, "Z9", 2, al, 2) == HL7C_E_ARG);
    CHECK(last_error() == "put_merge: bad argument");
    CHECK(t.rollback_groups(t.ctx, nullptr, 3, 0) == HL7C_E_ARG);
    CHECK(last_error() == "rollback_groups: bad argument");
    // frugal: REQ-084  the feed's closed stays through the table: the writer session sent V2's (an A03 with no A13 after it)
    REQUIRE(t.find_closed(t.ctx, "feed-a", 6, 0, "V2", 2, &sink, &found) == HL7C_OK);
    CHECK(found == 1);
    CHECK(rec.closed == std::vector<string>{"V2 P2 0 seq 27"});   // the stream's 27th message closed it
    hl7c_adt_closed tc{};   // a tombstone at seq 400: none
    tc.visit = {"V2", 2}, tc.end_time_ns = 1, tc.tombstone = 1, tc.seq = 400;
    REQUIRE(t.put_closed(t.ctx, "feed-a", 6, &tc) == HL7C_OK);
    REQUIRE(t.find_closed(t.ctx, "feed-a", 6, 0, "V2", 2, &sink, &found) == HL7C_OK);
    CHECK(found == 0);
    REQUIRE(t.rollback_closed(t.ctx, "feed-a", 6, 399) == HL7C_OK);   // the tombstone goes: V2's stay is current again
    REQUIRE(t.find_closed(t.ctx, "feed-a", 6, 0, "V2", 2, &sink, &found) == HL7C_OK);
    CHECK(found == 1);
    REQUIRE(t.rollback_closed(t.ctx, "feed-a", 6, 26) == HL7C_OK);   // back to before the 27th message: none
    REQUIRE(t.find_closed(t.ctx, "feed-a", 6, 0, "V2", 2, &sink, &found) == HL7C_OK);
    CHECK(found == 0);
    CHECK(t.put_closed(t.ctx, "feed-a", 6, nullptr) == HL7C_E_ARG);
    CHECK(last_error() == "put_closed: bad closed stay");
    rec.fail = HL7C_E_NOMEM;   // a sink that refuses: the load stops with its code
    CHECK(t.load(t.ctx, "feed-r", 6, &sink, &found) == HL7C_E_NOMEM);
    CHECK(last_error() == "load: the library rejected a record");
    hl7c_session_attach_adt_store(r, nullptr, nullptr, 0, 0, 0);
    // protocol error: put_group with no save_begin on this thread
    hl7c_adt_group bad{};
    bad.kind = HL7C_ADT_PATIENT;
    CHECK(t.put_group(t.ctx, &bad) == HL7C_E_ARG);
    CHECK(last_error() == "put_group: no save_begin on this thread");
    CHECK(string(hl7store_last_callback()) == "put_group");
    CHECK(t.save_end(t.ctx, 0) == HL7C_E_ARG);
    REQUIRE(hl7c_session_adt_save(a).code == HL7C_OK);   // a successful call clears the message
    CHECK(last_error().empty());
    CHECK(string(hl7store_last_callback()).empty());
    hl7c_session_free(r);
    hl7c_session_free(b);
    hl7c_session_free(a);
    hl7store_close(h2);
    hl7store_close(h);
  }
  // a path the engine cannot open (a directory): HL7C_E_STORE, -1 and the engine's message
  for (const CEngine& e : c_engines()) {
    INFO(e.name);
    hl7c_adt_store t{};
    hl7store_handle* h = reinterpret_cast<hl7store_handle*>(&t);
    const hl7c_status st = e.open(HL7STORE_TEST_DIR, &t, &h);
    CHECK(st.code == HL7C_E_STORE);
    CHECK(st.position == -1);
    CHECK(h == nullptr);
    CHECK(t.save_begin == nullptr);
    CHECK(last_error().rfind(string("open_") + e.name + ": ", 0) == 0);
  }
  hl7c_adt_store t{};
  hl7store_handle* h = nullptr;
  CHECK(hl7store_open_sqlite(nullptr, 0, 0, &t, &h).position == 0);
  CHECK(hl7store_open_duckdb("x", 1, nullptr, &h).position == 3);
  CHECK(hl7store_open_duckdb("x", 1, &t, nullptr).position == 4);
  hl7store_close(nullptr);
  hl7c_site_free(site);
}
