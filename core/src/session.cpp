// Session (step 5e, ISS-234, REQ-068; semantics: core/include/hl7core/session.hpp): a facade over a site PlanExtractor, whose site
// layer (rejects, dispatch memo, OBR grouping, waveform walk, recipe memos, patient_to_bed, ADT and message rows) is
// core/src/extract_site.cpp (ISS-356).
#include "hl7core/session.hpp"

#include <algorithm>
#include <array>
#include <cstddef>
#include <limits>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "batch_pool.hpp"
#include "hl7core/extract.hpp"

namespace hl7core {

// frugal: ISS-356  Session's state: the site extractor (core/src/extract_site.cpp) it forwards to, and the output batches it owns
// and passes to every store_outputs call (O5)
struct Session::State {
  PlanExtractor ex{EngineContext()};
  SessionOutputs out_;
  std::shared_ptr<BatchPool> pool_;   // frugal: ISS-237  recycled output columns (take())
  std::vector<RecordBatch*> ptrs_;    // out_ in take() order (store_outputs' batches); rebuilt when out_ is refilled

  State(std::shared_ptr<const Profile> p, SessionOptions o) {
    ex.open_site(std::move(p), std::move(o));
    pool_ = std::make_shared<BatchPool>(ex.site_bed_specs().size() + kSessionFixedOutputs);
    refill(out_, pool_, ex.site_bed_names(), ex.site_bed_specs(), nullptr);
    point();
  }
  ~State() { pool_->close(); }   // frugal: ISS-237  batches still out free their columns
  void point() {
    ptrs_.clear();
    for (RecordBatch& b : out_.bed) ptrs_.push_back(&b);
    for (const SessionFixedOutput& f : SessionOutputs::fixed()) ptrs_.push_back(&(out_.*f.batch));
  }
  SessionOutputs take() {
    for (RecordBatch* b : ptrs_) b->trim_runs();   // frugal: ISS-273  the batches leave with exact buffers (ISS-357: fixed ones too)
    SessionOutputs r = take_outputs(out_, pool_, ex.site_bed_names(), ex.site_bed_specs());   // frugal: ISS-237
    point();
    return r;
  }
};

Session::Session(std::shared_ptr<const Profile> profile, SessionOptions opt)
    : s_(std::make_unique<State>(std::move(profile), std::move(opt))) {}
Session::~Session() = default;
Session::Outcome Session::add(std::string_view msg, std::int64_t source_offset) {
  return s_->ex.store_outputs(msg, source_offset, s_->ptrs_);
}
void Session::reset_stream() { s_->ex.reset_stream(); }
// frugal: ISS-269
void Session::set_debug_log(void (*fn)(void* user, const char* line), void* user) { s_->ex.site_debug_log(fn, user); }
SessionOutputs Session::take() { return s_->take(); }
// frugal: ISS-298  exact buffers, as take() gives: an open run column is sized to its capacity with uninitialised tail bytes
// (ISS-273); trimming closes the runs and the next add() reopens them.
const SessionOutputs& Session::outputs() const {
  for (RecordBatch* b : s_->ptrs_) b->trim_runs();   // frugal: ISS-357  the fixed outputs are stored in runs too
  return s_->out_;
}
const SessionReport& Session::report() const { return s_->ex.site_report(); }
void Session::reset_report() { s_->ex.reset_site_report(); }
const Profile& Session::profile() const { return s_->ex.site_profile(); }


// frugal: ISS-225
const char* session_err_name(SessionErr e) {
  static constexpr const char* kNames[] = {
#define HL7CORE_X(n, r) #n,
      HL7CORE_SESSION_ERRORS(HL7CORE_X)
#undef HL7CORE_X
  };
  static_assert(sizeof(kNames) / sizeof(kNames[0]) == static_cast<std::size_t>(kSessionErrCount));
  const auto i = static_cast<unsigned>(e);
  return i < static_cast<unsigned>(kSessionErrCount) ? kNames[i] : "?";
}

int record_id_for_name(std::string_view record) {
  if (record == "numeric_sample") return HL7C_RECORD_NUMERIC_SAMPLE;
  if (record == "alarm") return HL7C_RECORD_ALARM;
  if (record == "waveform_segment") return HL7C_RECORD_WAVEFORM_SEGMENT;
  if (record == "adt_event") return HL7C_RECORD_ADT_EVENT;
  return -1;
}

// frugal: ISS-225
const std::array<SessionFixedOutput, kSessionFixedOutputs>& SessionOutputs::fixed() {
  static const std::array<SessionFixedOutput, kSessionFixedOutputs> t{{{"adt_event", &SessionOutputs::adt_events},
                                                                        {"patient_to_bed", &SessionOutputs::patient_to_bed},
                                                                        {"message_unrouted", &SessionOutputs::message_unrouted},
                                                                        {"message_error", &SessionOutputs::message_error}}};
  return t;
}

// frugal: ISS-284
std::int32_t clamp_source_length(std::size_t n, SessionReport& rep, std::size_t msg_index) {
  constexpr std::size_t kMax = static_cast<std::size_t>(std::numeric_limits<std::int32_t>::max());
  if (n <= kMax) return static_cast<std::int32_t>(n);
  ++rep.numbers.too_wide;
  rep.first_too_wide.note(msg_index, 0);
  return std::numeric_limits<std::int32_t>::max();
}

// frugal: ISS-358  the named-outputs form of the site facade, over the Session form (open_site with options + store_outputs of every
// slot): the requested outputs, each one's slot (a bed index of site_bed_names(), or nbeds + its SessionOutputs::fixed() index), the
// batch of every slot per call (null: not written: the site never writes an output its options turned off), and a kept scratch batch
// for a message_unrouted / message_error no output names (its row is still made, so the counters, e.g. bad_utf8, are the Session's),
// replaced once it holds kScratchRows rows: no allocation per message. Here, not in extract_site.cpp: the Session's hot path is
// unchanged code.
struct PlanExtractor::SiteNamed {
  std::vector<SiteOutput> req;
  std::vector<std::size_t> slot;
  std::vector<RecordBatch*> slots;
  std::array<std::unique_ptr<RecordBatch>, 2> scratch;   // [0] message_unrouted, [1] message_error
  static constexpr std::int64_t kScratchRows = 256;
};
void PlanExtractor::SiteNamedDelete::operator()(SiteNamed* s) const noexcept { delete s; }

void PlanExtractor::open_site(std::shared_ptr<const Profile> profile, std::span<const std::string> outputs) {
  const auto& fixed = SessionOutputs::fixed();
  auto fixed_index = [&](const std::string& n) {
    std::size_t k = 0;
    for (; k < fixed.size(); ++k)
      if (n == fixed[k].name) break;
    return k;
  };
  enum : std::size_t { kAdt = 0, kP2b = 1, kUnrouted = 2 };   // SessionOutputs::fixed() order
  SessionOptions o;
  if (!outputs.empty()) {
    bool adt = false, p2b = false;
    for (std::size_t i = 0; i < outputs.size(); ++i) {
      const std::string& n = outputs[i];
      const KindSpec* k = profile->kind(n);
      const bool bed = k && k->family == KindSpec::Family::bed;
      const std::size_t f = fixed_index(n);
      bool again = false;
      for (std::size_t j = 0; j < i; ++j) again = again || outputs[j] == n;
      if ((!bed && f == fixed.size()) || again) throw SiteOutputError(i);
      if (bed) o.kinds.push_back(n);
      adt = adt || f == kAdt;
      p2b = p2b || f == kP2b;
    }
    o.no_bed = o.kinds.empty();
    o.adt = adt;
    o.patient_to_bed = p2b;
  }
  open_site(std::move(profile), std::move(o));
  auto s = std::make_unique<SiteNamed>();
  const std::vector<std::string>& beds = site_bed_names();
  const std::size_t nb = beds.size();
  std::vector<std::string> all;
  if (outputs.empty()) {   // every output in take() order
    all = beds;
    for (const SessionFixedOutput& f : fixed) all.emplace_back(f.name);
    outputs = all;
  }
  const SessionOutputs layout;   // the records of the fixed outputs
  for (const std::string& n : outputs) {
    std::size_t slot = 0;
    for (; slot < nb; ++slot)
      if (beds[slot] == n) break;
    if (slot == nb) slot += fixed_index(n);
    s->slot.push_back(slot);
    s->req.push_back({n, slot < nb ? record_id_for_name(site_bed_specs()[slot]->record) : (layout.*fixed[slot - nb].batch).kind()});
  }
  s->slots.assign(nb + fixed.size(), nullptr);
  for (std::size_t k = 0; k < s->scratch.size(); ++k) {
    bool named = false;
    for (const std::size_t sl : s->slot) named = named || sl == nb + kUnrouted + k;
    if (!named) s->scratch[k] = std::make_unique<RecordBatch>((layout.*fixed[kUnrouted + k].batch).kind());
  }
  named_.reset(s.release());
}

const std::vector<PlanExtractor::SiteOutput>& PlanExtractor::site_outputs() const { return named_->req; }

Session::Outcome PlanExtractor::store_named_outputs(std::string_view msg, std::int64_t source_offset, std::span<RecordBatch* const> outputs) {
  SiteNamed& s = *named_;
  if (outputs.size() != s.req.size()) throw std::invalid_argument("site: wrong output batch count");
  for (std::size_t i = 0; i < outputs.size(); ++i)
    if (!outputs[i] || outputs[i]->kind() != s.req[i].record) throw std::invalid_argument("site: a batch of another record");
  std::fill(s.slots.begin(), s.slots.end(), nullptr);
  for (std::size_t i = 0; i < outputs.size(); ++i) s.slots[s.slot[i]] = outputs[i];
  for (std::size_t k = 0; k < s.scratch.size(); ++k) {
    std::unique_ptr<RecordBatch>& sc = s.scratch[k];
    if (!sc) continue;
    if (sc->rows() >= SiteNamed::kScratchRows) sc = std::make_unique<RecordBatch>(sc->kind());
    s.slots[site_bed_names().size() + 2 + k] = sc.get();
  }
  return store_outputs(msg, source_offset, s.slots);
}

}  // namespace hl7core
