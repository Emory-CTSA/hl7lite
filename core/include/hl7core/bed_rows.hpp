// Bed-centric row builder (ISS-131 / H2, REQ-068; docs/HL7CORE_PY.md sections 2, 3, 7). Per message it emits, by the
// profile's `dispatch` (per OBR, Resolver::kind_for(m, seg)) and `kinds` (KindSpec), with no site literal in code:
//  - bed rows per bed kind (record numeric_sample, alarm, waveform_segment: the generated records of the same names):
//    bed_common columns, no patient columns; one row per OBX (numeric, alarm) or per sample OBX (waveform, period from
//    the same OBR);
//  - adt_event rows (record adt_event), one per ADT message;
//  - patient_to_bed observations: source 0 (ADT message, MSH-7), 1 (PID of a bed-centric message, MSH-7), 2 (vendor OBX
//    patient codes of the first `obx_codes` OBR, OBR-7). Nothing is merged; a null time is kept and counted.
//    No-pid policy (ISS-145, DV-12/DV-36, O-5): an observation whose OWN source gives no patient id (no PID segment, PID-3
//    empty, `""` or not resolved by recipe pid_3; an OBX code set without a non-empty mrn) is not stored and is counted
//    patient_to_bed.dropped_no_pid; the bed rows and the adt_event row of the message are kept. A PID id and an OBX mrn that
//    are both non-empty and differ count patient_to_bed.pid_conflict (both observations kept, DV-11).
//  - patient-centric kinds (family patient) are counted `delayed_kind`; the patient_to_segment slot has no rows.
//  - message_unrouted (ISS-146, DV-22): one row per message with an OBR (or an OBR-less message) whose dispatch names no
//    kind (`unknown_kind`); the routed OBRs of the message still give their rows. message_error: one row per rejected
//    message (utf8, parse, multiple_msh, missing_pid). Both hold the message text, cut to Profile::error_text_max_bytes on
//    a UTF-8 boundary (`truncated`); invalid UTF-8 bytes (a utf8 reject) become U+FFFD. Their MSH-7 is parsed without the
//    fold stream, so neither table moves it.
// The H2 kinds are additions to the generated schema (REQ-024 additive-only): the `common` kinds and ABI 4 stay as they were.
//
// Field rules (ISS-144): a field not parsed to a native type is stored whole (all repetitions, one string): MSH-3/4/21,
// PV1-3/6 (`bed_raw`, `prior_bed_raw`), OBR-4 (`service`), OBX-3/4/21 (`obx_id`/`obx_subid`/`obx_instance_id`), OBX-6/7/8/11,
// PID-3/5 (`patient_id_raw`, `patient_name`); no positional extras. A field parsed (recipe input, component) uses its first
// repetition and counts `shape` (Q18); a recipe that fails or is absent gives nulls (`recipe` counted only for a failing
// rule); "" and HL7 `""` are null in a nullable column (O-8). MSH-11, PV1-2, PV1-19: component 1. Times: TimeParser + one
// TimeResolver per builder (ISS-119); a bad time is null, counted by TimeErr name, `gap_shifted` (an offset-less time moved
// forward through a DST gap) and `fold_second` (the resolver took the second occurrence of a fold time). Numbers (Q17):
// float32 only, by the decode_floats token rules; numeric `value_text` = OBX-5 whole when the value is null, rounded/too wide
// or OBX-5 has more than one token; alarm `value_text` = OBX-5 whole; waveform `samples_text` = OBX-5 whole when a token is
// non-numeric or inexact. An empty OBX-5 is a null value, counted numbers.empty.
//
// Rejected (only a message_error row stored, the time stream unchanged): invalid UTF-8 (`utf8`), no MSH first or a parse
// failure (`parse`), a second MSH (`multiple_msh`), an ADT message without PID (`missing_pid`). Everything else is counted and the message kept. Not thread-safe: one builder per thread; the
// Profile is shared.
#pragma once

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <unordered_map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "hl7core/batch.hpp"
#include "hl7core/message.hpp"
#include "hl7core/profile.hpp"
#include "hl7core/recipe.hpp"
#include "hl7core/time.hpp"

namespace hl7core {

// Why a message stored nothing (rejects) or what was counted while keeping it (the rest). Names: bed_err_name().
// The one list of codes (frugal: ISS-225): enum, count, names and the reject flag (X(name, 1): a reject; ISS-242) derive from it;
// append only (values are ABI).
#define HL7CORE_BED_ERRORS(X) \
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
  X(skipped_obx, 0) /* counted (ISS-143): a waveform-OBR OBX that is neither a sample (OBX-2 NA) nor the period (skipped), per OBX */
// frugal: ISS-225
enum class BedErr : int {
#define HL7CORE_X(n, rej) n,
  HL7CORE_BED_ERRORS(HL7CORE_X)
#undef HL7CORE_X
};
inline constexpr int kBedErrCount = 0
#define HL7CORE_X(n, rej) +1
    HL7CORE_BED_ERRORS(HL7CORE_X)
#undef HL7CORE_X
    ;
const char* bed_err_name(BedErr e);  // fixed ASCII, static storage
constexpr bool bed_err_is_reject(BedErr e) {  // frugal: ISS-242
  constexpr bool kRej[] = {
#define HL7CORE_X(n, r) r != 0,
      HL7CORE_BED_ERRORS(HL7CORE_X)
#undef HL7CORE_X
  };
  return kRej[static_cast<std::size_t>(e)];
}

// frugal: ISS-242  the per-message warning counts, in ABI order (HL7C_ENUM_WARN names; Outcome::warn).
enum class WarnKind : int { dropped_no_pid, pid_conflict, no_period, unknown, errors };
inline constexpr int kWarnCount = 5;
inline constexpr const char* kWarnNames[kWarnCount] = {"dropped_no_pid", "pid_conflict", "no_period", "unknown", "errors"};

// patient_to_bed `source` values.
enum class P2bSource : std::uint8_t { adt = 0, pid = 1, obx = 2 };

// frugal: REQ-068
struct BedOptions {
  std::vector<std::string> kinds;  // bed kind names to emit; empty: every bed kind of the profile
  bool patient_to_bed = true;
  bool adt = true;
};

// The time counters (TimeCounter, report.hpp): TimeErr values 0..kTimeErrSlots-1 (names: time_err_name; 7, 8 retired, never
// counted), then the two non-error events. frugal: ISS-222
static_assert(static_cast<int>(TimeCounter::gap_shifted) == kTimeErrSlots, "report.hpp TimeCounter follows the TimeErr slots");

// Cumulative counters until reset_report() (docs/HL7CORE_PY.md section 2, Report). No strings: arrays indexed by enum
// (names only in for_each_counter). frugal: REQ-068, ISS-222
struct BedReport {
  std::uint64_t messages = 0;                          // add() calls
  std::vector<std::uint64_t> rows;                     // rows stored, by profile kind index (bed kinds and the ADT kind); sized by init_kinds
  std::vector<std::uint8_t> rows_touched;              // 1: the kind was stored to, even with 0 rows (the sparse rule of the enumeration)
  std::array<std::uint64_t, kBedErrCount> errors{};    // by BedErr (rejects and counted problems)
  std::array<std::uint64_t, kTimeCounterCount> time{};  // by TimeCounter index (TimeErr value or gap_shifted / fold_second)
  NumberCounts numbers;                                // parsed stays 0 until step 5 (PlanExtractor counts it)
  FirstTooWide first_too_wide;                         // index = message ordinal since reset_report (0 based), pos = field byte offset
  std::uint64_t bad_utf8 = 0;  // frugal: ISS-321  text cells with invalid UTF-8 stored as null (Session only; BedRowBuilder leaves 0)
  void init_kinds(std::size_t n) {
    rows.assign(n, 0);
    rows_touched.assign(n, 0);
  }
  void add_rows(std::size_t kind, std::uint64_t n) {
    rows[kind] += n;
    rows_touched[kind] = 1;
  }
  struct P2b {
    // null_pid: 0 since ISS-145 (an observation without a pid is dropped, counted dropped_no_pid); kept for ABI 5
    std::uint64_t obs = 0, null_pid = 0, null_time = 0;
    std::uint64_t dropped_no_pid = 0, pid_conflict = 0;  // frugal: ISS-145
  } patient_to_bed;
};

// frugal: ISS-242  the counters an Outcome reports, read before and after one message (both engines, same BedReport): WarnSnap::of(r) before
// add(), then diff(r, o.err, o.warn, o.patient_to_bed) after it.
// frugal: ISS-294  four counters only: a reject raises its own counter by exactly 1 and sets o.err, so `errors` comes from the outcome
struct WarnSnap {
  static constexpr std::size_t kN = 5;  // dropped_no_pid, pid_conflict, no_period, unknown, patient_to_bed.obs
  std::array<std::uint64_t, kN> v{};
  static WarnSnap of(const BedReport& r) {
    return {{r.patient_to_bed.dropped_no_pid, r.patient_to_bed.pid_conflict, r.errors[static_cast<std::size_t>(BedErr::no_period)],
             r.errors[static_cast<std::size_t>(BedErr::unknown_kind)], r.patient_to_bed.obs}};
  }
  // The deltas since *this, into warn[kWarnCount] and p2b; a reject (err) counts 1 in errors.
  void diff(const BedReport& r, BedErr err, std::array<std::int64_t, kWarnCount>& warn, std::int64_t& p2b) const {
    const WarnSnap now = of(r);
    for (std::size_t i = 0; i < 4; ++i) warn[i] = static_cast<std::int64_t>(now.v[i] - v[i]);
    warn[static_cast<std::size_t>(WarnKind::errors)] = bed_err_is_reject(err) ? 1 : 0;
    p2b = static_cast<std::int64_t>(now.v[4] - v[4]);
  }
};

// frugal: ISS-284  a message length as the int32 source_length column: above INT32_MAX it is clamped to INT32_MAX (never wrapped)
// and counted once in rep.numbers.too_wide (rep.first_too_wide: message ordinal msg_index, position 0)
std::int32_t clamp_source_length(std::size_t n, BedReport& rep, std::size_t msg_index);

// The one counter enumeration of a Session report (ABI 6, R9; frugal: ISS-222): fn(group, key, int64) for messages (group ""),
// numbers.*, rows.*, errors.*, time.*, patient_to_bed.*; keys sorted within a group. Sparse: rows only for touched kinds,
// errors and time only when counted (so the output equals the string-map report it replaces). Kind names come from `prof`.
template <class F>
void for_each_counter(const BedReport& r, const Profile& prof, F&& fn) {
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
  for (int i = 0; i < kBedErrCount; ++i)
    if (r.errors[static_cast<std::size_t>(i)]) t.emplace_back(bed_err_name(static_cast<BedErr>(i)), v(r.errors[static_cast<std::size_t>(i)]));
  flush("errors");
  for (int i = 0; i < kTimeCounterCount; ++i)
    if (r.time[static_cast<std::size_t>(i)]) t.emplace_back(time_counter_name(i), v(r.time[static_cast<std::size_t>(i)]));
  flush("time");
  const auto& p = r.patient_to_bed;
  fn("patient_to_bed", std::string_view("dropped_no_pid"), v(p.dropped_no_pid));
  fn("patient_to_bed", std::string_view("null_pid"), v(p.null_pid));
  fn("patient_to_bed", std::string_view("null_time"), v(p.null_time));
  fn("patient_to_bed", std::string_view("obs"), v(p.obs));
  fn("patient_to_bed", std::string_view("pid_conflict"), v(p.pid_conflict));
  fn("", std::string_view("bad_utf8"), v(r.bad_utf8));   // frugal: ISS-321  appended last: earlier counter indexes unchanged
}

// The batches of take(): bed kinds in profile `kinds` order, adt_event, patient_to_bed, message_unrouted, message_error.
// frugal: REQ-068
struct BedOutputs;
// frugal: ISS-225  one fixed (non-bed-kind) output of take(): its name and member
struct BedFixedOutput {
  const char* name;
  RecordBatch BedOutputs::*batch;
};
inline constexpr std::size_t kBedFixedOutputs = 4;
struct BedOutputs {
  // The fixed outputs in take() order, after the bed kinds: adt_event, patient_to_bed, message_unrouted, message_error
  // (names = HL7C_ENUM_TAKE; count = HL7C_SESSION_TAKE_FIXED).
  static const std::array<BedFixedOutput, kBedFixedOutputs>& fixed();
  std::vector<std::string> bed_kinds;  // profile kind names
  std::vector<RecordBatch> bed;        // bed[i]: rows of bed_kinds[i] (its generated record)
  RecordBatch adt_events{static_cast<int>(HL7C_RECORD_ADT_EVENT)};
  RecordBatch patient_to_bed{static_cast<int>(HL7C_RECORD_PATIENT_TO_BED)};
  RecordBatch message_unrouted{static_cast<int>(HL7C_RECORD_MESSAGE_UNROUTED)};  // frugal: ISS-146
  RecordBatch message_error{static_cast<int>(HL7C_RECORD_MESSAGE_ERROR)};
  const RecordBatch* find(std::string_view kind) const;  // a bed kind's batch, or null
};

namespace bed_detail {
struct Header;  // per-message header values (bed_rows.cpp)
struct ObxPat;  // vendor OBX patient codes of one OBR
struct Tm {
  std::optional<std::int64_t> ns;
  std::optional<std::int16_t> off;
};
// frugal: ISS-154  what the builder derives from one OBX-3 first-repetition text (recipe obx_3), cached per builder
// frugal: ISS-162  key and hash kept in the entry (flat open-addressing table, entries addressed by index)
struct Obx3 {
  std::string key;                   // the first-repetition OBX-3 text
  std::uint64_t hash = 0;
  bool ok = false;                   // the recipe resolved (outputs below); false: counted `recipe` on every row that uses it
  bool name_utf8 = false;            // frugal: ISS-163  `name` is valid UTF-8 (checked once here; rows append it trusted)
  std::string name, code;            // outputs `name` (channel) and `code` (vendor patient codes)
  const KindSpec* ct_kind = nullptr;  // channel_type below is for this kind (its table and default)
  std::string_view ct;
  const Vendor* role_vendor = nullptr;  // role below is for this vendor
  int role = -1;                        // the first matching vendor role (0..4: mrn, visit, first, last, middle; 5: name)
};
// frugal: ISS-154  one row OBX of an OBR: its segment, waveform period and fields 0..kObxFields-1 from one field walk
inline constexpr std::size_t kObxFields = 22;  // OBX-21 is the highest field read
inline constexpr std::uint32_t kObx3Unset = 0xFFFFFFFFu;  // frugal: ISS-162  ObxRow::e3 not looked up yet
inline constexpr std::uint32_t kObx3None = 0xFFFFFFFEu;   // frugal: ISS-162  no obx_3 recipe set
struct ObxRow {
  std::size_t at = 0;
  std::uint32_t e3 = kObx3Unset;  // frugal: ISS-162  the OBX-3 cache entry index (one lookup per OBX)
  bool rep = true;                // frugal: ISS-163  the segment may contain the repetition separator
  std::optional<float> period;
  std::array<std::string_view, kObxFields> f{};
};
// frugal: ISS-164  a bounded text-keyed memo (REQ-033: a builder member): flat open-addressing slots (power of two, entry
// index + 1, 0 empty) over entries in a deque, so a reference to an entry stays valid until clear()
template <class V>
struct TextMemo {
  struct Entry {
    std::string key;
    std::uint64_t hash = 0;
    V v{};
  };
  std::deque<Entry> e;
  std::vector<std::uint32_t> slot;
  V* find(std::string_view key, std::uint64_t h);
  V& add(std::string_view key, std::uint64_t h);  // key not present
  void clear();
};
// frugal: ISS-164  a header recipe result (pv1_3, pid_3, pid_5, pid_18): ok, else counted `recipe` on every use
struct HdrRes {
  bool ok = false;
  std::array<std::string, 3> out;  // the set's outputs the builder reads, in kHdrOut order
};
// frugal: ISS-164  the per-message dispatch answer of a key (kind_for result; spec: the profile's kind, or null)
struct Disp {
  std::string_view kind;
  const KindSpec* spec = nullptr;
};
// frugal: ISS-164  one emitted OBR (per OBR dispatch, Q19): segment range and bed kind
struct Obr {
  std::size_t at, end;
  const KindSpec* spec;
  std::size_t bed;
};
}  // namespace bed_detail

// The generated record (hl7c_record) of a `kinds.<k>.record` name, or -1.
int bed_schema_kind(std::string_view output);

// frugal: REQ-068
class BedRowBuilder {
 public:
  // Throws std::invalid_argument when check_site_profile() fails or an option names a kind that is not a bed kind of the profile.
  explicit BedRowBuilder(std::shared_ptr<const Profile> profile, BedOptions opt = {});
  BedRowBuilder(const BedRowBuilder&) = delete;  // tres_ points at tp_
  ~BedRowBuilder();  // frugal: ISS-237  closes pool_ (batches still out free their columns)
  BedRowBuilder& operator=(const BedRowBuilder&) = delete;

  struct Outcome {
    std::string kind;      // the message's kind (the ADT kind, else the first emitted OBR's kind, else the dispatch answer)
    BedErr err = BedErr::ok;  // a reject code, else ok
    std::size_t rows = 0;  // bed and adt_event rows stored (patient_to_bed rows not included)
    std::string control_id;
    // frugal: ISS-242  this message's counts (deltas of the report counters around add(); a reject counts 1 in errors)
    std::int64_t patient_to_bed = 0;                    // patient_to_bed rows stored
    std::array<std::int64_t, kWarnCount> warn{};        // by WarnKind
  };
  // source_offset: the message's byte offset in its source (stored in source_offset; source_length = msg.size()).
  Outcome add(std::string_view msg, std::int64_t source_offset = 0);
  // Starts a new fold-resolution stream (a new file); the builder starts with none. frugal: REQ-020
  void reset_stream() { tres_.reset(); }
  // frugal: ISS-269  the fold stream's debug sink: one line per counted fold anomaly (TimeResolver::set_debug_log); nullptr: off
  void set_debug_log(void (*fn)(void* user, const char* line), void* user) { tres_.set_debug_log(fn, user); }
  BedOutputs take();  // the batches so far; the builder starts new ones
  const BedOutputs& outputs() const { return out_; }
  const BedReport& report() const { return rep_; }
  void reset_report() {
    rep_ = {};
    rep_.init_kinds(prof_->kinds.size());
  }
  const Profile& profile() const { return *prof_; }

 private:
  using Header = bed_detail::Header;
  using ObxPat = bed_detail::ObxPat;
  using Tm = bed_detail::Tm;
  Outcome add_impl(std::string_view msg, std::int64_t source_offset);  // add() without the throw rollback (ISS-267)
  Tm time(std::string_view field);
  std::string_view first_rep(std::string_view field);
  // frugal: ISS-163  first_rep of a field of a segment whose has_rep flag is `rep` (false: the field is its only repetition)
  std::string_view first_rep(bool rep, std::string_view field) { return rep ? first_rep(field) : field; }
  std::string_view select_rep(std::string_view set, std::string_view field);  // frugal: ISS-142
  void header(Header& h);
  void count(BedErr e, std::uint64_t n = 1) { rep_.errors[static_cast<std::size_t>(e)] += n; }
  void count_time(int c) { ++rep_.time[static_cast<std::size_t>(c)]; }
  // frugal: ISS-223  a too_wide value in `field` (a slice of the message body): the first one records message ordinal + byte offset
  void note_too_wide(std::string_view field);
  void add_rows(const KindSpec& spec, std::uint64_t n) { rep_.add_rows(static_cast<std::size_t>(&spec - prof_->kinds.data()), n); }
  // frugal: ISS-164  the rows of consecutive OBRs [first, last) of one bed kind: one walk each, then the message columns
  // once and one Run for all their rows; pat: the first OBR scans the vendor patient codes (its OBR-7 in pat->obr_time)
  std::size_t oru(const bed_detail::Obr* first, const bed_detail::Obr* last, const Header& h, int& seq, std::int32_t len,
                  ObxPat* pat);
  void walk(const bed_detail::Obr& ob, ObxPat* pat);  // frugal: ISS-164  oru() phase 1: one OBR's row OBX into obx_rows_
  // frugal: ISS-164  header recipe slot s (kHdr*) of text through hmemo_; null: no such set (not counted) or failed (counted)
  const bed_detail::HdrRes* hrecipe(int s, std::string_view text);
  // frugal: ISS-164  Resolver::kind_for(msg_, seg) through disp_ (seg == segment_count(): the message-level answer); after
  // add() filled tags_ for msg_
  bed_detail::Disp dispatch(std::size_t seg);
  // frugal: ISS-162  the cache entry index of a first-repetition OBX-3 text (kObx3None: the profile has no obx_3 set);
  // obx3_of: the row's entry, looked up once per OBX
  std::uint32_t obx3(std::string_view text);
  std::uint32_t obx3_of(bed_detail::ObxRow& r);
  void obx3_clear();
  void obx_code(bed_detail::ObxRow& r, const Vendor& v, ObxPat& p);
  void put_p2b(const Header& h, P2bSource src, const ObxPat* pat, const ObxPat& cand, const Tm& t, int seq);
  void put_message(RecordBatch& b, std::string_view msg, std::int64_t source_offset, BedErr code, bool parsed);

  std::shared_ptr<const Profile> prof_;
  BedOptions opt_;
  TimeParser tp_;
  // One fold-resolution stream per builder (ISS-119): begun once per accepted message (ISS-267: the MSH-7 anchor, per sender);
  // the message's times resolve against it in any order. A rejected message leaves it as it was.
  TimeResolver tres_{tp_};
  Resolver res_;
  Message msg_;
  bool trusted_ = false;  // msg_ passed valid_utf8 and has ASCII separators: its field slices skip the check (ISS-151)
  std::vector<std::uint8_t> preset_;  // frugal: ISS-153  the columns an OBR's bulk header write filled (REQ-033: member scratch)
  // frugal: ISS-154  OBX-3 cache (REQ-033: a member, never thread_local/static): first-repetition text -> Obx3. The obx_3
  // results depend only on the text and the component separator (Resolver memo rule), so it is cleared when that changes;
  // bounded by kDefaultMemoEntries distinct texts (cleared between messages when full).
  // frugal: ISS-162  flat open-addressing table: obx3_slot_ (power of two, linear probing) holds entry index + 1 (0: empty);
  // entries are appended to obx3_ and addressed by index, so a row's index stays valid while the table grows
  std::vector<bed_detail::Obx3> obx3_;
  std::vector<std::uint32_t> obx3_slot_;
  std::uint32_t obx3_set_ = kNone;  // recipe index of obx_3
  char obx3_comp_ = 0;
  std::vector<bed_detail::ObxRow> obx_rows_;  // frugal: ISS-154  the rows of one OBR (member scratch)
  std::vector<std::uint32_t> tags_;  // frugal: ISS-163  Message::exact_tag of each segment of msg_ (member scratch, REQ-033)
  std::vector<RunCol> run_;  // frugal: ISS-161  an OBR's run column views (member scratch, REQ-033)
  // frugal: ISS-164  header recipe memo (REQ-033: members): per slot pv1_3, pid_3, pid_5, pid_18 the set index and a
  // text -> result memo; results depend only on the text and the component separator (the Resolver memo rule), so the
  // memos are cleared with the OBX-3 cache (separator change, or kDefaultMemoEntries texts, between messages)
  std::array<std::uint32_t, 4> hset_{};
  std::array<bed_detail::TextMemo<bed_detail::HdrRes>, 4> hmemo_;
  // frugal: ISS-164  dispatch memo (REQ-033: members): key = the texts of every field the dispatch rules read (disp_refs_),
  // as kind_for resolves them for a segment; used only when every rule tests components or the whole text (disp_on_)
  std::vector<FieldRef> disp_refs_;
  bool disp_on_ = false;
  bed_detail::TextMemo<bed_detail::Disp> disp_;
  std::string disp_key_;
  std::vector<bed_detail::Obr> obrs_;     // frugal: ISS-164  the emitted OBRs of a message (member scratch)
  std::vector<std::size_t> obr_rows_;     // frugal: ISS-164  row index where each OBR of a group starts, plus the end
  BedReport rep_;
  std::int32_t len32_ = 0;  // frugal: ISS-284  source_length of the message in hand (clamp_source_length)
  BedOutputs out_;
  std::vector<std::string> bed_names_;      // bed kinds, profile order (out_.bed_kinds)
  std::vector<const KindSpec*> bed_specs_;  // parallel to bed_names_
  std::shared_ptr<BatchPool> pool_;  // frugal: ISS-237  recycled output columns (take())
};

}  // namespace hl7core
