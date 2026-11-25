// Output-hash pin (ISS-150, perf plan P0; Session since step 5 A, ISS-234): Session over a small committed slice of each synthetic corpus class
// (eval/tests/core/fixtures/perf/*.hl7, the first records of eval/benches/corpus via eval/benches/gen_corpus.py) plus a few hand-made
// rejects; every column buffer (validity, offsets, data, list children) of every output kind is hashed (FNV-1a 64)
// and compared with eval/tests/core/perf_hashes.txt. Regenerate: HL7CORE_UPDATE_HASHES=1 ./hl7core_tests "[perf_hash]".
#include <catch2/catch_test_macros.hpp>
#include "hl7core/testing/source_root.hpp"

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <map>
#include <memory>
#include <sstream>
#include <string>
#include <tuple>
#include <vector>

#include "golden_replay.hpp"
#include "hl7core/canonical.hpp"
#include "hl7core/io/split.hpp"
#include "hl7core/parse/session.hpp"

using namespace hl7core;
using std::string;

namespace {

struct Fnv {
  std::uint64_t h = 1469598103934665603ULL;
  void bytes(const void* p, std::size_t n) {
    const auto* b = static_cast<const std::uint8_t*>(p);
    for (std::size_t i = 0; i < n; ++i) h = (h ^ b[i]) * 1099511628211ULL;
  }
  void num(std::uint64_t v) { bytes(&v, sizeof v); }
};

void hash_column(Fnv& f, const Column& c) {
  f.num(static_cast<std::uint64_t>(c.length));
  f.num(c.validity.size());
  f.bytes(c.validity.data(), c.validity.size());
  f.num(c.data.size());
  f.bytes(c.data.data(), c.data.size());
  f.num(c.offsets.size());
  f.bytes(c.offsets.data(), c.offsets.size() * sizeof(std::int64_t));
  f.num(c.children.size());
  for (const Column& k : c.children) hash_column(f, k);
}

// "<kind> <rows> <hash>"
string line(const string& kind, const RecordBatch& b) {
  Fnv f;
  f.num(static_cast<std::uint64_t>(b.rows()));
  for (std::size_t i = 0; i < b.column_count(); ++i) hash_column(f, b.column(i));
  char buf[32];
  std::snprintf(buf, sizeof buf, "%016llx", static_cast<unsigned long long>(f.h));
  return kind + " " + std::to_string(b.rows()) + " " + buf;
}

void run_text(const string& cls, const string& text, std::vector<string>& out) {
  const LoadResult lr = load_site(golden::slurp(string(HL7CORE_PROFILES_DIR) + "/sites/emory.profile.json"));
  REQUIRE(lr.ok());
  Session rb(lr.site);
  RecordSplitter sp(text);
  std::string_view r;
  while (sp.next(r)) rb.add(r, static_cast<std::int64_t>(r.data() - text.data()));
  const SessionOutputs o = rb.take();
  for (std::size_t i = 0; i < o.bed.size(); ++i) out.push_back(cls + " " + line(o.bed_kinds[i], o.bed[i]));
  out.push_back(cls + " " + line("adt_event", o.adt_events));
  out.push_back(cls + " " + line("visit_to_bed", o.visit_to_bed));
  out.push_back(cls + " " + line("message_error", o.message_error));
  out.push_back(cls + " " + line("message_unrouted", o.message_unrouted));
}

// Hand-made rejects and unrouted messages: the corpus classes produce no message_error / message_unrouted rows.
string edge_text() {
  const string pid = "PID|1||MRN7^^^^MR||DOE^JANE^Q^^^^L||19800101|F||||||||||V77\r";
  const string pv1 = "PV1|1|I|EUH-4TN-T434||||||||||||||||VPV1\r";
  auto msh = [](const string& type, const string& id) {
    return "MSH|^~\\&|APP|FAC|R|R|20240102030405-0500||" + type + "|" + id + "|P|2.6\r";
  };
  string t;
  t += msh("ADT^A01", "E1") + pid + pv1 + "\n\n";                       // adt ok
  t += msh("ADT^A01", "E2") + pv1 + "\n\n";                             // adt without PID: message_error
  t += msh("ORU^R01", "E3") + pid + pv1 + "OBR|1||X|NOSUCHKIND|||20240102030405-0500\rOBX|1|NM|A^B||1|\n\n";  // unrouted
  t += msh("ORU^R01", "E4") + msh("ORU^R01", "E5") + "\n\n";            // multiple MSH
  t += string("XYZ|1\r") + "\n\n";                                      // not MSH
  t += msh("ADT^A01", "E6") + pid + pv1 + "NTE|1||caf\xC3\n\n";         // invalid UTF-8
  return t;
}

// frugal: ISS-500  "<set> <corpus> <corpus hash> <kind> <rows> <hash>" lines of one corpus file: visit_to_bed and adt_event, every
// column buffer, hashed per take of kTake messages (a fixed boundary), and the visit_to_bed counters
void run_corpus(const string& set, const string& corpus, const string& text, std::vector<string>& out) {
  constexpr std::size_t kTake = 20000;
  Fnv ch;
  ch.bytes(text.data(), text.size());
  char id[32];
  std::snprintf(id, sizeof id, "%016llx", static_cast<unsigned long long>(ch.h));
  const LoadResult lr = load_site(golden::slurp(string(HL7CORE_PROFILES_DIR) + "/sites/emory.profile.json"));
  REQUIRE(lr.ok());
  Session rb(lr.site);
  Fnv v2b, adt;
  std::uint64_t nv2b = 0, nadt = 0;
  const auto take = [&] {
    const SessionOutputs o = rb.take();
    for (auto [f, n, b] : {std::tuple{&v2b, &nv2b, &o.visit_to_bed}, std::tuple{&adt, &nadt, &o.adt_events}}) {
      *n += static_cast<std::uint64_t>(b->rows());
      f->num(static_cast<std::uint64_t>(b->rows()));
      for (std::size_t i = 0; i < b->column_count(); ++i) hash_column(*f, b->column(i));
    }
  };
  RecordSplitter sp(text);
  std::string_view r;
  for (std::size_t k = 1; sp.next(r); ++k) {
    rb.add(r, static_cast<std::int64_t>(r.data() - text.data()));
    if (k % kTake == 0) take();
  }
  take();
  const SessionReport& rep = rb.report();
  const auto& c = rep.visit_to_bed;
  Fnv cf;
  for (const std::uint64_t v : {c.obs, c.null_pid, c.null_time, c.dropped_no_pid, c.pid_conflict, c.rows, c.unchanged, c.stale, c.displaced,
                                c.merge_conflict, rep.adt_placements, rep.adt_aliases, rep.bad_utf8, c.unit_displaced, c.end_by_bed})
    cf.num(v);
  const auto hex = [](std::uint64_t h) {
    char buf[32];
    std::snprintf(buf, sizeof buf, "%016llx", static_cast<unsigned long long>(h));
    return string(buf);
  };
  const string head = set + " " + corpus + " " + id + " ";
  out.push_back(head + "visit_to_bed " + std::to_string(nv2b) + " " + hex(v2b.h));
  out.push_back(head + "adt_event " + std::to_string(nadt) + " " + hex(adt.h));
  out.push_back(head + "counters " + std::to_string(c.displaced) + " " + hex(cf.h));
}

}  // namespace

// frugal: ISS-150
TEST_CASE("perf hash pin: every output buffer of every kind over a slice of each corpus class", "[perf_hash]") {
  std::vector<string> got;
  for (const char* c : {"adt", "alarm", "lab", "vitals", "waveform"})
    run_text(c, golden::slurp(string(HL7CORE_PERF_FIXTURES_DIR) + "/" + c + ".hl7"), got);
  run_text("edge", edge_text(), got);
  REQUIRE(!got.empty());

  const string path = HL7CORE_PERF_HASHES_FILE;
  if (const char* u = std::getenv("HL7CORE_UPDATE_HASHES"); u && string(u) == "1") {
    std::ofstream f(path, std::ios::binary);
    for (const string& l : got) f << l << "\n";
    SUCCEED("regenerated " << path);
    return;
  }
  std::ifstream f(path);
  REQUIRE(f.good());
  std::vector<string> want;
  for (string l; std::getline(f, l);)
    if (!l.empty()) want.push_back(l);
  REQUIRE(got.size() == want.size());
  for (std::size_t i = 0; i < got.size(); ++i) CHECK(got[i] == want[i]);
}

// ISS-500: the visit_to_bed and adt_event rows and the counters over the 9 corpus files (eval/benches/data/{synth,synth_stays,
// synth_visits}/{vitals,adt,mixed}.hl7), pinned at HEAD before the ADT state redesign so a state change is checked for no row change.
// The corpora are generated (not committed): a corpus that is absent or whose bytes hash differently from the pinned lines is skipped
// (a regenerated corpus: re-pin). Slow: hidden from the default run, ctest label slow (core:adt_corpus_rows).
// Regenerate: cmake --build build --target adt_pins_update.
// frugal: verifies REQ-079
// frugal: verifies REQ-078
TEST_CASE("perf hash pin: visit_to_bed and adt_event over the whole synthetic corpora", "[.][adt_corpus]") {
  const string path = HL7CORE_SRC_PATH_("/eval/tests/core/adt_corpus_hashes.txt");
  std::vector<string> got;
  for (const char* set : {"synth", "synth_stays", "synth_visits"})
    for (const char* c : {"vitals", "adt", "mixed"}) {
      const string file = HL7CORE_SRC_PATH_("/eval/benches/data/") + set + "/" + c + ".hl7";
      if (!std::ifstream(file).good()) continue;
      run_corpus(set, c, golden::slurp(file), got);
    }
  if (const char* u = std::getenv("HL7CORE_UPDATE_HASHES"); u && string(u) == "1") {
    std::ofstream f(path, std::ios::binary);
    for (const string& l : got) f << l << "\n";
    SUCCEED("regenerated " << path);
    return;
  }
  std::ifstream f(path);
  REQUIRE(f.good());
  std::map<string, string> want;   // "<set> <corpus> <corpus hash> <kind>" -> the rest
  for (string l; std::getline(f, l);)
    if (const std::size_t k = l.find(' ', l.find(' ', l.find(' ', l.find(' ') + 1) + 1) + 1); !l.empty() && k != string::npos)
      want[l.substr(0, k)] = l.substr(k + 1);
  std::size_t checked = 0;
  for (const string& g : got) {
    const std::size_t k = g.find(' ', g.find(' ', g.find(' ', g.find(' ') + 1) + 1) + 1);
    const auto it = want.find(g.substr(0, k));
    if (it == want.end()) continue;   // another corpus than the pinned one
    INFO(g);
    CHECK(g.substr(k + 1) == it->second);
    ++checked;
  }
  if (checked == 0) SKIP("no pinned corpus present (" << got.size() / 3 << " corpora read)");
}

// ISS-500 (measurement only): the visit_to_bed rows of the 9 corpus files as canonical JSON lines, one file per corpus in
// $HL7CORE_ADT_DUMP_DIR (<set>-<corpus>.jsonl), and the counters (<set>-<corpus>.stats). Diffed between two builds to review a row change.
// frugal: verifies REQ-079
TEST_CASE("adt dump: visit_to_bed rows of the whole synthetic corpora", "[.][adt_dump]") {
  const char* dir = std::getenv("HL7CORE_ADT_DUMP_DIR");
  if (!dir) SKIP("HL7CORE_ADT_DUMP_DIR not set");
  const LoadResult lr = load_site(golden::slurp(string(HL7CORE_PROFILES_DIR) + "/sites/emory.profile.json"));
  REQUIRE(lr.ok());
  for (const char* set : {"synth", "synth_stays", "synth_visits"})
    for (const char* c : {"vitals", "adt", "mixed"}) {
      const string file = HL7CORE_SRC_PATH_("/eval/benches/data/") + set + "/" + c + ".hl7";
      if (!std::ifstream(file).good()) continue;
      const string text = golden::slurp(file);
      Session rb(lr.site);
      std::ofstream rows(string(dir) + "/" + set + "-" + c + ".jsonl", std::ios::binary);
      const auto take = [&] {
        string s;
        write_canonical(rb.take().visit_to_bed, s);
        rows << s;
      };
      // ISS-514: per message whose stale / end_by_bed / pid_conflict / unit_displaced count moved: "<source_offset> <the four deltas>"
      std::ofstream ev(string(dir) + "/" + set + "-" + c + ".msg", std::ios::binary);
      RecordSplitter sp(text);
      std::string_view r;
      std::uint64_t n = 0;
      for (std::size_t k = 1; sp.next(r); ++k, ++n) {
        const auto& q = rb.report().visit_to_bed;
        const std::array<std::uint64_t, 4> before{q.stale, q.end_by_bed, q.pid_conflict, q.unit_displaced};
        const std::int64_t off = static_cast<std::int64_t>(r.data() - text.data());
        rb.add(r, off);
        const std::array<std::uint64_t, 4> after{q.stale, q.end_by_bed, q.pid_conflict, q.unit_displaced};
        if (after != before)
          ev << off << " " << after[0] - before[0] << " " << after[1] - before[1] << " " << after[2] - before[2] << " "
             << after[3] - before[3] << "\n";
        if (k % 20000 == 0) take();
      }
      take();
      const SessionReport& rep = rb.report();
      const auto& p = rep.visit_to_bed;
      std::ofstream st(string(dir) + "/" + set + "-" + c + ".stats");
      st << "messages " << n << "\nobs " << p.obs << "\nrows " << p.rows << "\nunchanged " << p.unchanged << "\nstale " << p.stale
         << "\ndisplaced " << p.displaced << "\nmerge_conflict " << p.merge_conflict << "\nadt_placements " << rep.adt_placements
         << "\nadt_aliases " << rep.adt_aliases << "\nunit_displaced " << p.unit_displaced << "\nend_by_bed " << p.end_by_bed
         << "\npid_conflict " << p.pid_conflict << "\n";
    }
}
