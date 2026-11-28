// hl7store (REQ-084, DES-059): the DuckDB and SQLite ADT store adapters. A synthetic ADT stream (Emory site profile; admissions,
// moves, discharges, A13 cancels, A40/A42 merges, placeholder visits) gives the snapshots. Per engine: save/load round trip and a
// restore that continues with the uninterrupted rows; a failed save leaves the previous checkpoint; put_merge / find_group with
// re-pointing. DuckDB: a writer and a reader session on two threads sharing one store. SQLite: a writer process (fork) and a
// reader process on one file.
// frugal: verifies REQ-084
#include <catch2/catch_test_macros.hpp>

#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <cstdio>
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

using namespace hl7core;
using std::string;

namespace {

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

// 300 messages over 30 patients, about 35 h of message time (the first closed stays fall out of the 24 h window)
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
  r += " pos " + t(s.position.source_offset) + " " + s.position.control_id + " " + t(s.position.msh_time_ns) + "\n";
  for (const AdtSnapshot::Group& g : s.groups) {
    r += "group " + std::to_string(g.kind) + " " + g.surviving;
    for (const string& n : g.aliases) r += " " + n;
    r += "\n";
  }
  for (const AdtSnapshot::Placement& p : s.placements)
    r += "place " + p.visit + "|" + p.patient + "|" + p.account + "|" + bed(p.bed) + "|" + t(p.time_ns) + "|" + std::to_string(p.source) +
         std::to_string(p.placeholder) + std::to_string(p.indexed) + "\n";
  for (const AdtSnapshot::ClosedStay& c : s.closed)
    r += "closed " + c.visit + "|" + c.patient + "|" + c.account + "|" + bed(c.bed) + "|" + t(c.start_time_ns) + "|" +
         std::to_string(c.end_time_ns) + "|" + std::to_string(c.source) + std::to_string(c.placeholder) + "\n";
  for (const AdtSnapshot::Top& p : s.tops) r += "top " + t(p.t1) + " " + t(p.t2) + "\n";
  return r;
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
#ifdef HL7STORE_HAVE_DUCKDB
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
      REQUIRE(!end.closed.empty());
      REQUIRE(!end.tops.empty());
      REQUIRE(!end.visit_id_sources.empty());
      bool placeholder = false, account = false;
      for (const AdtSnapshot::Placement& p : end.placements) placeholder |= p.placeholder, account |= !p.account.empty();
      CHECK(placeholder);
      CHECK(account);
      st->save("feed-a", end);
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
    bare->save("feed-a", end);
    for (const AdtSnapshot::Group& g : end.groups) {
      AdtSnapshot::Group f;
      CHECK_FALSE(bare->find_group(static_cast<AdtSnapshot::Kind>(g.kind), g.aliases.at(0), f));
    }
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
    st->save("feed", s1);
    CHECK_THROWS_AS(st->save("feed", s2), std::runtime_error);
    AdtSnapshot back;
    REQUIRE(st->load("feed", back));
    CHECK(snap_text(back) == snap_text(s1));
    AdtSnapshot::Group g;
    CHECK_FALSE(st->find_group(AdtSnapshot::patient, "ZA", g));
    s2.groups.pop_back();   // the store still works after the failure
    st->save("feed", s2);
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
    st->put_merge(AdtSnapshot::patient, "S", {"a"});
    st->put_merge(AdtSnapshot::patient, "T", {"S", "a"});
    AdtSnapshot stale;
    stale.groups.push_back({AdtSnapshot::patient, "S", {"a"}});
    stale.groups.push_back({AdtSnapshot::visit, "W2", {"W1"}});   // a group the writer never sent
    st->save("feed-r", stale);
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
    st->put_merge(AdtSnapshot::patient, "B", {"A"});
    for (const char* n : {"A", "B"}) {
      g = group_of(*st, AdtSnapshot::patient, n);
      CHECK(g.kind == AdtSnapshot::patient);
      CHECK(g.surviving == "B");
      CHECK(g.aliases == V{"A"});
    }
    CHECK_FALSE(st->find_group(AdtSnapshot::visit, "A", g));
    CHECK_FALSE(st->find_group(AdtSnapshot::patient, "C", g));
    st->put_merge(AdtSnapshot::patient, "C", {"B"});   // B's group joins C: A follows its old survivor
    for (const char* n : {"A", "B", "C"}) {
      g = group_of(*st, AdtSnapshot::patient, n);
      CHECK(g.surviving == "C");
      CHECK(g.aliases == V{"A", "B"});
    }
    st->put_merge(AdtSnapshot::patient, "E", {"D"});
    st->put_merge(AdtSnapshot::patient, "D", {"C", "E", "A", "B"});   // the whole group, a new survivor out of the other group
    g = group_of(*st, AdtSnapshot::patient, "A");
    CHECK(g.surviving == "D");
    CHECK(g.aliases == V{"A", "B", "C", "E"});
    st->put_merge(AdtSnapshot::visit, "V2", {"V1"});
    CHECK(group_of(*st, AdtSnapshot::visit, "V1").surviving == "V2");
    CHECK(group_of(*st, AdtSnapshot::patient, "D").aliases.size() == 4);
    st->put_merge(AdtSnapshot::account, "", {});   // an empty group: nothing to find
    CHECK_FALSE(st->find_group(AdtSnapshot::account, "", g));
  }
}

#ifdef HL7STORE_HAVE_DUCKDB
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
