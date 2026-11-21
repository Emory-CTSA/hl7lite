// Session (step 5e, ISS-234, REQ-068; semantics: core/parse/include/hl7core/parse/session.hpp): a facade over a site ParsePlanExtractor, whose site
// layer (rejects, dispatch memo, OBR grouping, waveform walk, recipe memos, patient_to_bed, ADT and message rows) is
// core/parse/extract_site.cpp (ISS-356).
#include "hl7core/parse/session.hpp"

#include <algorithm>
#include <array>
#include <cstddef>
#include <limits>
#include <memory>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "batch_pool.hpp"
#include "hl7core/parse/extract.hpp"

namespace hl7core {

namespace {
// frugal: ISS-237, ISS-402  (moved from records/batch_pool.cpp: the pool is a records type, SessionOutputs is not)
// take() of a builder: the outputs so far leave; out gets new batches from the pool (bed kinds `specs` named `names`, then the
// fixed outputs), each reserved like the one leaving when its slot has no spare. A builder's constructor fills out_ with
// refill(out_, ..., nullptr).
void refill(SessionOutputs& out, const std::shared_ptr<BatchPool>& pool, const std::vector<std::string>& names,
            std::span<const KindSpec* const> specs, const SessionOutputs* like) {
  const auto n = static_cast<std::uint32_t>(specs.size());
  out.bed_kinds = names;
  out.bed.clear();
  out.bed.reserve(n);
  for (std::uint32_t i = 0; i < n; ++i)
    out.bed.push_back(BatchPool::make(pool, i, record_id_for_name(specs[i]->record),
                                      like && i < like->bed.size() ? &like->bed[i] : nullptr));
  const auto& f = SessionOutputs::fixed();
  for (std::uint32_t j = 0; j < f.size(); ++j) {
    RecordBatch& b = out.*(f[j].batch);   // its kind: set at construction, kept by a move
    b = BatchPool::make(pool, n + j, b.kind(), like ? &(like->*(f[j].batch)) : nullptr);
  }
}

SessionOutputs take_outputs(SessionOutputs& out, const std::shared_ptr<BatchPool>& pool, const std::vector<std::string>& names,
                            std::span<const KindSpec* const> specs) {
  SessionOutputs o = std::move(out);
  refill(out, pool, names, specs, &o);
  return o;
}
}  // namespace

// frugal: ISS-356  Session's state: the site extractor (core/parse/extract_site.cpp) it forwards to, and the output batches it owns
// and passes to every store_outputs call (O5)
struct Session::State {
  ParsePlanExtractor ex{EngineContext()};
  SessionOutputs out_;
  std::shared_ptr<BatchPool> pool_;   // frugal: ISS-237  recycled output columns (take())
  std::vector<RecordBatch*> ptrs_;    // out_ in take() order (store_outputs' batches); rebuilt when out_ is refilled

  State(std::shared_ptr<const Site> p, SessionOptions o) {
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
  // frugal: ISS-397  per output, kScale x the running average of the rows per take (an average over about kWindow takes; the scale keeps
  // small averages exact in integers): a batch with more than kOutlier x the average rows is marked oversized, so its columns are freed
  // when it is destroyed, not kept as the pool's spare; it moves the average by at most that cap (at least one row). Under kMinRows rows
  // nothing is marked (a table that small costs less to keep than to regrow; a sporadic output would be marked on every row).
  // Rows stand for size here: a few rows of long lists (waveform samples) are not detected.
  // The running average is the derived part (it follows the stream: no literal tuned to a machine or a corpus). The other three are
  // policy (owner 2026-11-19: named and documented, values unchanged), not derived from any hardware figure:
  //   kOutlier: how far above its average a take or a message must be to count as an outlier. 8 is far outside the spread of a steady
  //     stream (a take of a few messages more or less), yet near enough that one oversized take is freed before it repeats; a
  //     smaller multiple would free ordinary bursts, a larger one would keep a spare several times too big.
  //   kWindow: how many takes or messages the average spans (the weight 1/kWindow of each new value). 16 follows a changing stream
  //     within tens of takes and absorbs one outlier (which is capped at kOutlier x the average) without a jump; a smaller window
  //     chases single takes, a larger one keeps a stale size for too long.
  //   kMinRows: the floor under which nothing is marked. 64 rows is a table that costs less to keep than to regrow. Not scaled to
  //     the row width: a sporadic output with few rows would otherwise be marked on every take.
  static constexpr std::int64_t kOutlier = 8, kWindow = 16, kScale = 256, kMinRows = 64;
  std::vector<std::int64_t> rows_avg_;
  // frugal: ISS-397  a message over kOutlier x the running average length (an average over about kWindow messages) frees the parse index
  // it grew; the next parse allocates a typical one. It moves the average by at most that cap.
  std::size_t avg_len_ = 0;
  void note_length(std::size_t len) {
    if (avg_len_ && len > static_cast<std::size_t>(kOutlier) * avg_len_) [[unlikely]] {
      ex.release_parse_index();
      len = static_cast<std::size_t>(kOutlier) * avg_len_;
    }
    avg_len_ = avg_len_ ? avg_len_ - avg_len_ / kWindow + len / kWindow : len;
  }
  SessionOutputs take() {
    rows_avg_.resize(ptrs_.size(), 0);
    for (std::size_t i = 0; i < ptrs_.size(); ++i) {
      RecordBatch* b = ptrs_[i];
      std::int64_t r = b->rows(), &a = rows_avg_[i];
      if (r == 0) continue;   // the average is over the takes that have rows
      if (a && r > kMinRows && r * kScale > kOutlier * a) {
        b->mark_oversized();
        r = std::max<std::int64_t>(1, kOutlier * a / kScale);
      }
      a = a ? a + r * kScale / kWindow - a / kWindow : r * kScale;
    }
    for (RecordBatch* b : ptrs_) b->trim_runs();   // frugal: ISS-273  the batches leave with exact buffers (ISS-357: fixed ones too)
    SessionOutputs r = take_outputs(out_, pool_, ex.site_bed_names(), ex.site_bed_specs());   // frugal: ISS-237
    point();
    return r;
  }
};

Session::Session(std::shared_ptr<const Site> profile, SessionOptions opt)
    : s_(std::make_unique<State>(std::move(profile), std::move(opt))) {}
Session::~Session() = default;
const Session::Outcome& Session::add(std::string_view msg, std::int64_t source_offset) {   // frugal: ISS-415
  const Outcome& o = s_->ex.store_outputs(msg, source_offset, s_->ptrs_);
  s_->note_length(msg.size());
  return o;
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
// frugal: ISS-407
const std::vector<std::string>& Session::bed_kinds() const { return s_->out_.bed_kinds; }
const SessionReport& Session::report() const { return s_->ex.site_report(); }
void Session::reset_report() { s_->ex.reset_site_report(); }
const Site& Session::site() const { return s_->ex.site(); }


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
