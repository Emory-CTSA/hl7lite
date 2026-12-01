// The types the site-written rows share between the extractor (extract.hpp, extract_site.cpp) and Session (session.hpp): SessionErr
// and its list, WarnKind, V2bSource, SessionOptions, SessionReport, WarnSnap, SessionFixedOutput, SessionOutputs and SessionOutcome
// (Session::Outcome is an alias). Declarations and inline code only: the definitions of session_err_name,
// SessionOutputs::fixed and record_id_for_name are in session_cold.cpp, clamp_source_length (per message) stays in session.cpp. Layer: extract (it sits below session, so the extractor never
// includes session.hpp). Moved out of session.hpp unchanged, except Outcome -> SessionOutcome at namespace scope.
// frugal: ISS-402
#pragma once

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "hl7core/parse/records/batch.hpp"
#include "hl7core/parse/parsers/report.hpp"
#include "hl7core/parse/parsers/time.hpp"
#include "hl7core/parse/sites/site.hpp"

namespace hl7core {

// Why a message stored nothing (rejects) or what was counted while keeping it (the rest). Names: session_err_name().
// The one list of codes (frugal: ISS-225): enum, count, names and the reject flag (X(name, 1): a reject; ISS-242) derive from it;
// append only (values are ABI).
#define HL7CORE_SESSION_ERRORS(X) \
  X(ok, 0) \
  X(utf8, 1) /* reject: not valid UTF-8 */ \
  X(parse, 1) /* reject: parse() failed or the first segment is not MSH */ \
  X(multiple_msh, 1) /* reject: more than one MSH */ \
  X(missing_segment, 0) /* counted: no PV1 (null bed) in a bed or ADT message */ \
  X(unknown_kind, 0) /* counted: an OBR (or an OBR-less message) whose kind has no `kinds` entry (+ a message_unrouted row) */ \
  X(delayed_kind, 0) /* counted: a patient-centric kind (no rows yet) */ \
  X(recipe, 0) /* counted: a recipe rule failed (outputs null) */ \
  X(shape, 0) /* counted: a field with repetitions (the first one is used) */ \
  X(obx_before_obr, 0) /* counted: OBX segments before the first OBR (skipped) */ \
  X(empty_channel, 0) /* counted: an empty OBX-3 (null channel, row kept) */ \
  X(missing_pid, 1) /* reject: an ADT message without PID (Q36, ISS-137); a bed message without PID only drops its PID observation (dropped_no_pid) */ \
  X(no_period, 0) /* counted (ABI 5 additive, ISS-143): a waveform sample OBX after the last period OBX of its OBR (null sample_period_ms) */ \
  X(period_unit, 0) /* counted (ISS-143): a period OBX whose OBX-6 unit is unknown or whose value is not a positive period (null) */ \
  X(skipped_obx, 0) /* counted (ISS-143): a waveform-OBR OBX that is neither a sample (OBX-2 NA) nor the period (skipped), per OBX */ \
  X(too_large, 1) /* reject (ISS-397): a message over SessionOptions::max_message_bytes (opt-in), before any parse */ \
  X(duplicate_segment, 0) /* counted (ISS-439), per segment: a bed message's repeated MSH, PID, PV1 or EVN (values not extracted); an ADT message's repeated MSH or a pair's second MRG (ISS-478: a repeated PID/PV1/EVN of an ADT message is a pair or event of its own) */ \
  X(mrg_ignored, 0) /* counted (ISS-439): an MRG segment of an ADT message (A34/A40 merges are not applied), per segment */ \
  X(adt_chain_limit, 1) /* reject (ISS-523): an ID or bed text whose ADT-state hash chain passes the probe bound (crafted collisions); the message is rolled back, one message_error row */ \
  X(ed_value, 0) /* counted (ISS-570), per OBX: a stored OBX whose OBX-2 is ED (encapsulated data: base64 is not decoded); the value is stored as before */ \
  X(rp_value, 0) /* counted (ISS-570), per OBX: a stored OBX whose OBX-2 is RP (reference pointer: not resolved); the value is stored as before */
// frugal: ISS-225
enum class SessionErr : int {
#define HL7CORE_X(n, rej) n,
  HL7CORE_SESSION_ERRORS(HL7CORE_X)
#undef HL7CORE_X
};
inline constexpr int kSessionErrCount = 0
#define HL7CORE_X(n, rej) +1
    HL7CORE_SESSION_ERRORS(HL7CORE_X)
#undef HL7CORE_X
    ;
const char* session_err_name(SessionErr e);  // fixed ASCII, static storage
constexpr bool session_err_is_reject(SessionErr e) {  // frugal: ISS-242
  constexpr bool kRej[] = {
#define HL7CORE_X(n, r) r != 0,
      HL7CORE_SESSION_ERRORS(HL7CORE_X)
#undef HL7CORE_X
  };
  return kRej[static_cast<std::size_t>(e)];
}

// frugal: ISS-242  the per-message warning counts, in ABI order (HL7C_ENUM_WARN names; SessionOutcome::warn).
// frugal: ISS-570  ed_value, rp_value appended (errors.ed_value / errors.rp_value: OBX values of a type hl7core does not decode)
enum class WarnKind : int { dropped_no_pid, pid_conflict, no_period, unknown, errors, ed_value, rp_value };
inline constexpr int kWarnCount = 7;
inline constexpr const char* kWarnNames[kWarnCount] = {"dropped_no_pid", "pid_conflict", "no_period", "unknown", "errors", "ed_value",
                                                       "rp_value"};
static_assert(static_cast<int>(SessionErr::rp_value) == static_cast<int>(SessionErr::ed_value) + 1 &&
              static_cast<int>(WarnKind::rp_value) == static_cast<int>(WarnKind::ed_value) + 1,
              "ISS-570: ED, RP in kUndecodedTypes order (batch_report.hpp)");

// visit_to_bed `source` values.
enum class V2bSource : std::uint8_t { adt = 0, pid = 1, obx = 2 };

// frugal: REQ-068
struct SessionOptions {
  std::vector<std::string> kinds;  // bed kind names to emit; empty: every bed kind of the site
  bool visit_to_bed = true;
  bool adt = true;
  bool no_bed = false;             // frugal: ISS-358  emit no bed kind (kinds must be empty): only fixed outputs are named
  std::size_t memo_entries = 0;    // frugal: ISS-410  entries per memo (recipe sets, OBX-3, dispatch); 0: the site's options.memo_entries, else derived from the site (derived_memo_entries); else at least 2
  std::uint64_t max_message_bytes = 0;  // frugal: ISS-397  a longer message is rejected as errors.too_large (message_error row); 0: no limit
  // frugal: REQ-084  the ADT closed window (owner 2026-11-29), ns of message time: with a store attached an A13 reopens a stay that
  // closed at most this long before the newest message, and a checkpoint drops the feed's older closed stays from the store.
  // Default 24 h (kAdtClosedWindowNs); negative: std::invalid_argument
  std::int64_t adt_closed_window_ns = 24LL * 3600 * 1000000000;
  // frugal: ISS-552  the cap on merge groups held in memory (REQ-080): with a store attached (either role), the least recently used
  // groups the store holds are evicted between messages down to the cap, and a later message naming one reloads it from the store.
  // 0 (default): no limit. With no store attached nothing is evicted. Negative: std::invalid_argument
  std::int64_t adt_max_groups = 0;
};

// The time counters (TimeCounter, parsers/report.hpp): TimeErr values 0..kTimeErrSlots-1 (names: time_err_name; 7, 8 retired, never
// counted), then the two non-error events. frugal: ISS-222
static_assert(static_cast<int>(TimeCounter::gap_shifted) == kTimeErrSlots, "report.hpp TimeCounter follows the TimeErr slots");

// Cumulative counters until reset_report() (docs/HL7CORE_PY.md section 2, Report). No strings: arrays indexed by enum
// (names only in for_each_counter). frugal: REQ-068, ISS-222
struct SessionReport {
  std::uint64_t messages = 0;                          // add() calls
  std::vector<std::uint64_t> rows;                     // rows stored, by site kind index (bed kinds and the ADT kind); sized by init_kinds
  std::vector<std::uint8_t> rows_touched;              // 1: the kind was stored to, even with 0 rows (the sparse rule of the enumeration)
  std::array<std::uint64_t, kSessionErrCount> errors{};  // by SessionErr (rejects and counted problems)
  std::array<std::uint64_t, kTimeCounterCount> time{};  // by TimeCounter index (TimeErr value or gap_shifted / fold_second)
  NumberCounts numbers;                                // parsed stays 0 (ParsePlanExtractor counts it)
  FirstTooWide first_too_wide;                         // index = message ordinal since reset_report (0 based), pos = field byte offset
  std::uint64_t bad_utf8 = 0;  // frugal: ISS-321  text cells with invalid UTF-8 stored as null
  void init_kinds(std::size_t n) {
    rows.assign(n, 0);
    rows_touched.assign(n, 0);
  }
  void add_rows(std::size_t kind, std::uint64_t n) {
    rows[kind] += n;
    rows_touched[kind] = 1;
  }
  struct V2b {
    // null_pid: 0 since ISS-145 (an observation without a pid is dropped, counted dropped_no_pid); kept for ABI 5
    std::uint64_t obs = 0, null_pid = 0, null_time = 0;
    std::uint64_t dropped_no_pid = 0, pid_conflict = 0;  // frugal: ISS-145
    // frugal: ISS-476  obs counts observations seen; rows the change rows stored (REQ-079); unchanged: an observation that repeats
    // the current mapping (or has no bed, or ends no stay); stale: older than the entry of the same source; displaced: an occupant
    // ended by another patient in its bed; merge_conflict (ISS-477): a merge whose survivor has a bed of its own
    std::uint64_t rows = 0, unchanged = 0, stale = 0, displaced = 0, merge_conflict = 0;
    // frugal: ISS-508  unit_displaced: displacements in a unit-only bed (bed "0"); frugal: ISS-512  end_by_bed: an A03 / A11 whose
    // visit has no placement ended the patient's placement in the PV1-3 bed
    std::uint64_t unit_displaced = 0, end_by_bed = 0;
  } visit_to_bed;
  // frugal: ISS-476  gauges of the ADT state after the last message (3.3): open placements (adt_state.placements; frugal: ISS-531),
  // alias names; frugal: ISS-524  beds known (adt_state.beds)
  std::uint64_t adt_placements = 0, adt_aliases = 0, adt_beds = 0;
  // frugal: ISS-552  merge groups evicted (adt_state.evictions) and groups the store gave on a miss (adt_state.reloads), since the
  // state was made, reset or imported
  std::uint64_t adt_evictions = 0, adt_reloads = 0;
};

// frugal: ISS-242  the counters a SessionOutcome reports, read before and after one message: WarnSnap::of(r) before add(), then
// diff(r, o.err, o.warn, o.visit_to_bed) after it.
// frugal: ISS-294  four counters only: a reject raises its own counter by exactly 1 and sets o.err, so `errors` comes from the outcome
struct WarnSnap {
  // ISS-476: visit_to_bed = the rows stored (visit_to_bed.rows; the batch's rows), no longer the observations (obs)
  // frugal: ISS-570  ed_value / rp_value are not read here: the site layer adds them to the outcome where it counts them (rare), so a
  // message without them costs nothing more (warn[5], warn[6] keep what add() wrote)
  static constexpr std::size_t kN = 5;  // dropped_no_pid, pid_conflict, no_period, unknown, visit_to_bed.rows
  std::array<std::uint64_t, kN> v{};
  static WarnSnap of(const SessionReport& r) {
    return {{r.visit_to_bed.dropped_no_pid, r.visit_to_bed.pid_conflict, r.errors[static_cast<std::size_t>(SessionErr::no_period)],
             r.errors[static_cast<std::size_t>(SessionErr::unknown_kind)], r.visit_to_bed.rows}};
  }
  // The deltas since *this, into warn[0..4] and v2b; a reject (err) counts 1 in errors.
  void diff(const SessionReport& r, SessionErr err, std::array<std::int64_t, kWarnCount>& warn, std::int64_t& v2b) const {
    const WarnSnap now = of(r);
    for (std::size_t i = 0; i < 4; ++i) warn[i] = static_cast<std::int64_t>(now.v[i] - v[i]);
    warn[static_cast<std::size_t>(WarnKind::errors)] = session_err_is_reject(err) ? 1 : 0;
    v2b = static_cast<std::int64_t>(now.v[4] - v[4]);
  }
};

// frugal: ISS-284  a message length as the int32 source_length column: above INT32_MAX it is clamped to INT32_MAX (never wrapped)
// and counted once in rep.numbers.too_wide (rep.first_too_wide: message ordinal msg_index, position 0)
std::int32_t clamp_source_length(std::size_t n, SessionReport& rep, std::size_t msg_index);

// The one counter enumeration of a Session report (ABI 6, R9; frugal: ISS-222): fn(group, key, int64) for messages (group ""),
// numbers.*, rows.*, errors.*, time.*, visit_to_bed.*; keys sorted within a group. Sparse: rows only for touched kinds,
// errors and time only when counted (so the output equals the string-map report it replaces). Kind names come from `prof`.
template <class F>
void for_each_counter(const SessionReport& r, const Site& prof, F&& fn) {
  const auto v = [](std::uint64_t x) { return static_cast<std::int64_t>(x); };
  std::vector<std::pair<std::string_view, std::int64_t>> t;
  const auto flush = [&](const char* group) {
    std::sort(t.begin(), t.end());
    for (const auto& [k, n] : t) fn(group, k, n);
    t.clear();
  };
  fn("", std::string_view("messages"), v(r.messages));
  for_each_number_counter(r.numbers, r.first_too_wide, true, fn);
  for (std::size_t i = 0; i < r.rows.size() && i < prof.kinds.size(); ++i)
    if (r.rows_touched[i]) t.emplace_back(prof.kinds[i].name, v(r.rows[i]));
  flush("rows");
  for (int i = 0; i < kSessionErrCount; ++i)
    if (r.errors[static_cast<std::size_t>(i)]) t.emplace_back(session_err_name(static_cast<SessionErr>(i)), v(r.errors[static_cast<std::size_t>(i)]));
  flush("errors");
  for (int i = 0; i < kTimeCounterCount; ++i)
    if (r.time[static_cast<std::size_t>(i)]) t.emplace_back(time_counter_name(i), v(r.time[static_cast<std::size_t>(i)]));
  flush("time");
  const auto& p = r.visit_to_bed;
  fn("visit_to_bed", std::string_view("displaced"), v(p.displaced));   // frugal: ISS-476  displaced, merge_conflict, rows, stale, unchanged
  fn("visit_to_bed", std::string_view("dropped_no_pid"), v(p.dropped_no_pid));
  fn("visit_to_bed", std::string_view("end_by_bed"), v(p.end_by_bed));   // frugal: ISS-512
  fn("visit_to_bed", std::string_view("merge_conflict"), v(p.merge_conflict));
  fn("visit_to_bed", std::string_view("null_pid"), v(p.null_pid));
  fn("visit_to_bed", std::string_view("null_time"), v(p.null_time));
  fn("visit_to_bed", std::string_view("obs"), v(p.obs));
  fn("visit_to_bed", std::string_view("pid_conflict"), v(p.pid_conflict));
  fn("visit_to_bed", std::string_view("rows"), v(p.rows));
  fn("visit_to_bed", std::string_view("stale"), v(p.stale));
  fn("visit_to_bed", std::string_view("unchanged"), v(p.unchanged));
  fn("visit_to_bed", std::string_view("unit_displaced"), v(p.unit_displaced));   // frugal: ISS-508
  fn("", std::string_view("bad_utf8"), v(r.bad_utf8));   // frugal: ISS-321
  fn("adt_state", std::string_view("aliases"), v(r.adt_aliases));   // frugal: ISS-476  gauges, a group of its own, last
  fn("adt_state", std::string_view("beds"), v(r.adt_beds));             // frugal: ISS-524
  fn("adt_state", std::string_view("evictions"), v(r.adt_evictions));   // frugal: ISS-552
  fn("adt_state", std::string_view("placements"), v(r.adt_placements));   // frugal: ISS-531  was adt_state.patients
  fn("adt_state", std::string_view("reloads"), v(r.adt_reloads));       // frugal: ISS-552
}

// The batches of take(): bed kinds in site `kinds` order, adt_event, visit_to_bed, message_unrouted, message_error.
// frugal: REQ-068
struct SessionOutputs;
// frugal: ISS-225  one fixed (non-bed-kind) output of take(): its name and member
struct SessionFixedOutput {
  const char* name;
  RecordBatch SessionOutputs::*batch;
};
inline constexpr std::size_t kSessionFixedOutputs = 4;
struct SessionOutputs {
  // The fixed outputs in take() order, after the bed kinds: adt_event, visit_to_bed, message_unrouted, message_error
  // (names = HL7C_ENUM_TAKE; count = HL7C_SESSION_TAKE_FIXED).
  static const std::array<SessionFixedOutput, kSessionFixedOutputs>& fixed();
  std::vector<std::string> bed_kinds;  // site kind names
  std::vector<RecordBatch> bed;        // bed[i]: rows of bed_kinds[i] (its generated record)
  RecordBatch adt_events{static_cast<int>(HL7C_RECORD_ADT_EVENT)};
  RecordBatch visit_to_bed{static_cast<int>(HL7C_RECORD_VISIT_TO_BED)};
  RecordBatch message_unrouted{static_cast<int>(HL7C_RECORD_MESSAGE_UNROUTED)};  // frugal: ISS-146
  RecordBatch message_error{static_cast<int>(HL7C_RECORD_MESSAGE_ERROR)};
};

// The generated record (hl7c_record) of a `kinds.<k>.record` name, or -1.
int record_id_for_name(std::string_view record);

// One message's outcome (Session::add returns it as Session::Outcome). frugal: ISS-234, ISS-402
struct SessionOutcome {
  std::string kind;      // the message's kind (the ADT kind, else the first emitted OBR's kind, else the dispatch answer)
  SessionErr err = SessionErr::ok;  // a reject code, else ok
  std::size_t rows = 0;  // bed and adt_event rows stored (visit_to_bed rows not included)
  std::string control_id;
  // frugal: ISS-242  this message's counts (deltas of the report counters around add(); a reject counts 1 in errors)
  std::int64_t visit_to_bed = 0;                    // visit_to_bed rows stored (ISS-476: one per change; report visit_to_bed.rows)
  std::array<std::int64_t, kWarnCount> warn{};        // by WarnKind
};

}  // namespace hl7core
