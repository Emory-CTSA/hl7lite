// Session (step 5e, ISS-234, REQ-068; semantics: core/parse/include/hl7core/parse/session.hpp): a facade over a site ParsePlanExtractor, whose site
// layer (rejects, dispatch memo, OBR grouping, waveform walk, recipe memos, patient_to_bed, ADT and message rows) is
// core/parse/extract_site.cpp (ISS-356).
#include "hl7core/parse/session.hpp"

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
#include "hl7core/parse/extract.hpp"

namespace hl7core {

// frugal: ISS-356  Session's state: the site extractor (core/parse/extract_site.cpp) it forwards to, and the output batches it owns
// and passes to every store_outputs call (O5)
struct Session::State {
  ParsePlanExtractor ex{EngineContext()};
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

}  // namespace hl7core
