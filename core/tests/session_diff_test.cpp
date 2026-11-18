// Differential test for the ISS-238 stages (ISS-355): the real Session and the frozen reference (session_ref.cpp, hl7core::testref)
// get the same inputs; every output batch (bed kinds, adt_event, patient_to_bed, message_unrouted, message_error) is compared
// column buffer by column buffer, with the per-message outcomes and the counter report. Inputs: the conformance fixtures
// (tests/fixtures/conformance) and the head of each synthetic corpus (eval/benches/data/synth: mixed, vitals, waveform).
// The reference and this test are deleted at stage S6. frugal: verifies ISS-355
#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <memory>
#include <sstream>
#include <string>
#include <vector>

#include "golden_replay.hpp"
#include "hl7core/corpus.hpp"
#include "hl7core/session.hpp"

namespace hl7core::testref {
// Declared identically in session_ref.cpp.
class RefSession {
 public:
  RefSession(std::shared_ptr<const Profile> profile, SessionOptions opt = {});
  ~RefSession();
  Session::Outcome add(std::string_view msg, std::int64_t source_offset = 0);
  void reset_stream();
  SessionOutputs take();
  const SessionReport& report() const;
  void reset_report();
  struct State;

 private:
  std::unique_ptr<State> s_;
};
}  // namespace hl7core::testref

using namespace hl7core;
using std::string;
namespace fs = std::filesystem;

namespace {

constexpr std::size_t kHeadBytes = 4u << 20;  // head of each synthetic corpus

std::shared_ptr<const Profile> emory() {
  const LoadResult lr = load_profile(golden::slurp(string(HL7CORE_PROFILES_DIR) + "/site/emory.profile.json"));
  REQUIRE(lr.ok());
  return lr.profile;
}

// "" when equal, else the first difference.
string diff_column(const Column& a, const Column& b) {
  if (a.length != b.length) return "length " + std::to_string(a.length) + " vs " + std::to_string(b.length);
  if (a.validity != b.validity) return "validity bytes differ";
  if (a.offsets != b.offsets) return "offsets differ";
  if (a.data.size() != b.data.size()) return "data size " + std::to_string(a.data.size()) + " vs " + std::to_string(b.data.size());
  if (!a.data.empty() && std::memcmp(a.data.data(), b.data.data(), a.data.size()) != 0) {
    std::size_t i = 0;
    while (a.data[i] == b.data[i]) ++i;
    return "data differs at byte " + std::to_string(i);
  }
  if (a.children.size() != b.children.size()) return "child count";
  for (std::size_t i = 0; i < a.children.size(); ++i)
    if (string d = diff_column(a.children[i], b.children[i]); !d.empty()) return "child " + std::to_string(i) + ": " + d;
  return {};
}

string diff_batch(const RecordBatch& a, const RecordBatch& b) {
  if (a.rows() != b.rows()) return "rows " + std::to_string(a.rows()) + " vs " + std::to_string(b.rows());
  if (a.column_count() != b.column_count()) return "column count";
  for (std::size_t c = 0; c < a.column_count(); ++c)
    if (string d = diff_column(a.column(c), b.column(c)); !d.empty())
      return "column " + std::to_string(c) + " (" + a.column(c).desc.name + "): " + d;
  return {};
}

// Empty when the two takes are byte-identical, else one line per differing batch.
string diff_outputs(const SessionOutputs& a, const SessionOutputs& b) {
  string out;
  const auto note = [&](const string& name, const string& d) {
    if (!d.empty()) out += name + ": " + d + "\n";
  };
  if (a.bed_kinds != b.bed_kinds || a.bed.size() != b.bed.size()) return "bed kind list differs\n";
  for (std::size_t i = 0; i < a.bed.size(); ++i) note(a.bed_kinds[i], diff_batch(a.bed[i], b.bed[i]));
  for (const auto& f : SessionOutputs::fixed()) note(f.name, diff_batch(a.*f.batch, b.*f.batch));
  return out;
}

string counters(const SessionReport& r, const Profile& prof) {
  string s;
  for_each_counter(r, prof, [&](std::string_view g, std::string_view k, std::int64_t v) {
    s += string(g) + "." + string(k) + "=" + std::to_string(v) + "\n";
  });
  return s;
}

string diff_outcome(const Session::Outcome& a, const Session::Outcome& b) {
  if (a.kind != b.kind) return "kind '" + a.kind + "' vs '" + b.kind + "'";
  if (a.err != b.err) return "err " + std::to_string(static_cast<int>(a.err)) + " vs " + std::to_string(static_cast<int>(b.err));
  if (a.rows != b.rows) return "rows";
  if (a.control_id != b.control_id) return "control_id";
  if (a.patient_to_bed != b.patient_to_bed) return "patient_to_bed";
  if (a.warn != b.warn) return "warn";
  return {};
}

// Feeds msgs[i] (source offset = its index) to both sessions, then compares outcomes, take() and report. The second pass runs
// the same inputs through the same sessions after take(), reset_stream() and reset_report() (reuse of the open batches).
void run_both(const string& label, const std::vector<std::string_view>& msgs, const SessionOptions& opt) {
  const auto prof = emory();
  Session real(prof, opt);
  testref::RefSession ref(prof, opt);
  for (int pass = 0; pass < 2; ++pass) {
    std::size_t bad = 0;
    string first;
    for (std::size_t i = 0; i < msgs.size(); ++i) {
      const auto a = real.add(msgs[i], static_cast<std::int64_t>(i));
      const auto b = ref.add(msgs[i], static_cast<std::int64_t>(i));
      if (const string d = diff_outcome(a, b); !d.empty() && bad++ == 0) first = "message " + std::to_string(i) + ": " + d;
    }
    INFO(label << " pass " << pass << ": " << bad << " outcome differences; first: " << first);
    CHECK(bad == 0);
    const string rc = counters(real.report(), *prof), fc = counters(ref.report(), *prof);
    INFO(label << " pass " << pass << " counters\nreal:\n" << rc << "ref:\n" << fc);
    CHECK(rc == fc);
    const string d = diff_outputs(real.take(), ref.take());
    INFO(label << " pass " << pass << " batches:\n" << d);
    CHECK(d.empty());
    real.reset_stream();
    ref.reset_stream();
    real.reset_report();
    ref.reset_report();
  }
}

// The conformance runner's message form: CRLF/LF -> CR, trailing CRs dropped.
std::vector<string> conformance_messages() {
  const string dir = string(HL7CORE_FIXTURES_DIR) + "/conformance";
  std::vector<string> names;
  for (const auto& e : fs::directory_iterator(dir))
    if (e.is_regular_file() && e.path().extension() == ".hl7") names.push_back(e.path().filename().string());
  std::sort(names.begin(), names.end());
  std::vector<string> out;
  for (const auto& n : names) {
    const string raw = golden::slurp(dir + "/" + n);
    string m;
    for (std::size_t i = 0; i < raw.size(); ++i) {
      if (raw[i] == '\r' && i + 1 < raw.size() && raw[i + 1] == '\n') continue;
      m += raw[i] == '\n' ? '\r' : raw[i];
    }
    while (!m.empty() && m.back() == '\r') m.pop_back();
    out.push_back(std::move(m));
  }
  return out;
}

string head_of(const string& path) {
  std::ifstream f(path, std::ios::binary);
  string s(kHeadBytes, '\0');
  f.read(s.data(), static_cast<std::streamsize>(s.size()));
  s.resize(static_cast<std::size_t>(f.gcount()));
  return s;
}

void corpus_head(const char* name) {
  const string path = string(HL7CORE_SYNTH_DIR) + "/" + name + ".hl7";
  if (!fs::exists(path)) SKIP("synthetic corpus missing: " << path << " (eval/benches/gen_corpus.py)");
  const string text = head_of(path);
  REQUIRE(!text.empty());
  std::vector<std::string_view> msgs;
  RecordSplitter sp(text);
  std::string_view r;
  while (sp.next(r)) msgs.push_back(r);
  REQUIRE(msgs.size() > 100);
  run_both(name, msgs, {});
}

}  // namespace

TEST_CASE("session diff: conformance fixtures, default options", "[session_diff]") {
  const auto msgs = conformance_messages();
  REQUIRE(msgs.size() >= 18);
  run_both("conformance", std::vector<std::string_view>(msgs.begin(), msgs.end()), {});
}

TEST_CASE("session diff: conformance fixtures, one kind, no adt, no patient_to_bed", "[session_diff]") {
  const auto msgs = conformance_messages();
  SessionOptions opt;
  const auto prof = emory();  // keep the Profile alive: a range over emory()->kinds dangles (ASan heap-use-after-free)
  for (const auto& k : prof->kinds)
    if (k.family == KindSpec::Family::bed) {
      opt.kinds = {k.name};
      break;
    }
  REQUIRE(opt.kinds.size() == 1);
  opt.adt = false;
  opt.patient_to_bed = false;
  run_both("conformance-narrow", std::vector<std::string_view>(msgs.begin(), msgs.end()), opt);
}

TEST_CASE("session diff: synthetic corpus head mixed", "[session_diff]") { corpus_head("mixed"); }
TEST_CASE("session diff: synthetic corpus head vitals", "[session_diff]") { corpus_head("vitals"); }
TEST_CASE("session diff: synthetic corpus head waveform", "[session_diff]") { corpus_head("waveform"); }
