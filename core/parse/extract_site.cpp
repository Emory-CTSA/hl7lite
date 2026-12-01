// The site layer of ParsePlanExtractor (ISS-238, ISS-356, REQ-068; step 5e, ISS-234): rejects, dispatch memo, OBR grouping, waveform
// walk, recipe memos, visit_to_bed, ADT and message rows. The bed-kind rows are stored by ParsePlanExtractor::store_rows through one
// StoreBinding per bed record. Session (session.cpp; semantics: core/parse/include/hl7core/parse/session.hpp) is a facade over it.
#include "hl7core/parse/extract.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cassert>
#include <cctype>
#include <cmath>
#include <cstring>
#include <limits>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "adt_state.hpp"
#include "text_memo.hpp"
#include "hl7core/parse/parsers/text.hpp"

namespace hl7core {

namespace {

using schema::Field;
using enum schema::Field;
using F = schema::Field;
using SB = ParsePlanExtractor::StoreBinding;
constexpr std::size_t kNoCol = schema::kNoCol;
constexpr std::uint32_t kMsh = segment_tag("MSH"), kPid = segment_tag("PID"), kPv1 = segment_tag("PV1"),
                        kEvn = segment_tag("EVN"), kObr = segment_tag("OBR"), kObx = segment_tag("OBX"),
                        kMrg = segment_tag("MRG");

// HL7 explicit null `""` (O-8): no value.
std::string_view nul(std::string_view v) { return v == "\"\"" ? std::string_view() : v; }

// Component n (1-based) of a first-repetition text.
std::string_view comp(std::string_view s, std::size_t n, char sep) {
  for (std::size_t i = 1; i < n; ++i) {
    const std::size_t k = s.find(sep);
    if (k == std::string_view::npos) return {};
    s.remove_prefix(k + 1);
  }
  return s.substr(0, s.find(sep));
}

// "" and the legacy missing-name markers `""` and `U` are no name.
std::string_view name_or_empty(std::string_view v) { return v == "\"\"" || v == "U" ? std::string_view() : v; }

// The message text of message_unrouted / message_error (ISS-146): at most cap bytes on a UTF-8 boundary, invalid bytes U+FFFD.
bool error_text(std::string_view msg, std::size_t cap, std::string& out) {
  out.clear();
  if (valid_utf8(msg)) {
    if (msg.size() <= cap) {
      out.assign(msg);
      return false;
    }
    std::size_t n = cap;
    while (n > 0 && (static_cast<unsigned char>(msg[n]) & 0xC0) == 0x80) --n;
    out.assign(msg.substr(0, n));
    return true;
  }
  static constexpr std::string_view kRepl = "\xEF\xBF\xBD";
  for (std::size_t i = 0; i < msg.size();) {
    const unsigned char c = static_cast<unsigned char>(msg[i]);
    const std::size_t len = c < 0x80 ? 1 : c >= 0xC2 && c <= 0xDF ? 2 : c >= 0xE0 && c <= 0xEF ? 3 : c >= 0xF0 && c <= 0xF4 ? 4 : 0;
    const bool ok = len != 0 && i + len <= msg.size() && valid_utf8(msg.substr(i, len));
    const std::string_view piece = ok ? msg.substr(i, len) : kRepl;
    if (out.size() + piece.size() > cap) return true;
    out.append(piece);
    i += ok ? len : 1;
  }
  return false;
}

using detail::text_hash;

// A condition whose value depends only on the field text and its components: kind_for answers for it are a function of the
// dispatch field texts (the dispatch memo key).
bool text_only(const Cond& c) {
  if (c.type == Cond::Type::term) return c.term.src == Term::Src::text || c.term.src == Term::Src::component;
  for (const Cond& k : c.kids)
    if (!text_only(k)) return false;
  return true;
}

// frugal: ISS-564  true when v (at most 32 bytes) is all ASCII, by overlapping word loads: valid UTF-8 without valid_utf8's byte loop
// (a short text never reaches its SIMD blocks). false: longer, or a byte >= 0x80 (the caller runs valid_utf8).
inline bool short_ascii(std::string_view v) {
  const char* p = v.data();
  const std::size_t n = v.size();
  const auto w8 = [](const char* q) { std::uint64_t x; std::memcpy(&x, q, 8); return x; };
  const auto w4 = [](const char* q) { std::uint32_t x; std::memcpy(&x, q, 4); return std::uint64_t{x}; };
  std::uint64_t acc = 0;
  if (n >= 8) {
    if (n > 32) return false;
    for (std::size_t i = 0; i + 8 < n; i += 8) acc |= w8(p + i);
    acc |= w8(p + n - 8);
  } else if (n >= 4) {
    acc = w4(p) | w4(p + n - 4);
  } else {
    for (std::size_t i = 0; i < n; ++i) acc |= static_cast<unsigned char>(p[i]);
  }
  return (acc & 0x8080808080808080ull) == 0;
}

// Index of the first byte equal to a or b (else f.size()), 8 bytes at a time.
inline std::size_t find_either(std::string_view f, char a, char b) {
  constexpr std::uint64_t kOne = 0x0101010101010101ull, kHi = 0x8080808080808080ull;
  const std::uint64_t ka = kOne * static_cast<unsigned char>(a), kb = kOne * static_cast<unsigned char>(b);
  const std::size_t n = f.size();
  std::size_t i = 0;
  for (; i + 8 <= n; i += 8) {
    std::uint64_t w;
    std::memcpy(&w, f.data() + i, 8);
    const std::uint64_t xa = w ^ ka, xb = w ^ kb;
    const std::uint64_t z = (((xa - kOne) & ~xa) | ((xb - kOne) & ~xb)) & kHi;
    if (z) return i + static_cast<std::size_t>(std::countr_zero(z)) / 8;
  }
  for (; i < n; ++i)
    if (f[i] == a || f[i] == b) return i;
  return n;
}

struct Tm {
  std::optional<std::int64_t> ns;
  std::optional<std::int16_t> off;
};

// frugal: ISS-234  a bed column's `source:` (profiles/records/common.yaml grammar, checked by schemagen): SEG-N, SEG-N[1], SEG-N.C, " inexact"
struct Source {
  std::uint32_t tag = 0;
  unsigned field = 0;
  bool first_rep = false;
  std::uint8_t comp = 0;
  bool inexact = false;
};
Source parse_source(std::string_view s) {
  Source o;
  const std::size_t dash = s.find('-');
  if (dash == std::string_view::npos || dash < 3 || dash > 4) throw std::logic_error("session: bad column source");
  o.tag = pack_segment_tag(s.substr(0, dash));   // frugal: ISS-417
  std::size_t i = dash + 1;
  const auto num = [&] {
    unsigned v = 0;
    while (i < s.size() && s[i] >= '0' && s[i] <= '9') v = v * 10 + static_cast<unsigned>(s[i++] - '0');
    return v;
  };
  o.field = num();
  if (s.substr(i, 3) == "[1]") o.first_rep = true, i += 3;
  else if (i < s.size() && s[i] == '.') ++i, o.comp = static_cast<std::uint8_t>(num());
  if (s.substr(i) == " inexact") o.inexact = true, i = s.size();
  if (i != s.size() || o.field == 0) throw std::logic_error("session: bad column source");
  return o;
}

// frugal: ISS-234  what a fill item holds: the site layer's value for its scope instance (msg_time / msg_tz: MSH-7 decoded once per
// message by the dt engine, ParsePlanExtractor::decode_time)
enum class Fill : std::uint8_t {
  none, channel, channel_type, period, notes,   // row (notes: frugal ISS-442)
  msg_time, msg_tz, hospital, bed_unit, bed_id,  // message
  // frugal: ISS-357  the derived cells of adt_event, visit_to_bed and message_* rows (FixedVals; one row per store call)
  event_code, event_time, event_tz, patient_id, visit_id, visit18, given, family, middle, prior_hospital, prior_unit, prior_bed,
  time, source, pid_pid, pid_obx, code, text, truncated, err_time,
  kind,   // frugal: ISS-445  adt_event: the site message kind of the row
  mrg_pid, evn_seq,   // frugal: ISS-475  adt_event: MRG-1 through recipe pid_3, the EVN ordinal
  change, prior_pid, prior_bed_raw,   // frugal: ISS-476  visit_to_bed: the change row (AdtState::Row)
  start_time, prior_visit   // frugal: ISS-508 a closing row's placement time; frugal: ISS-510 a merge row's prior visit ID
};

// frugal: REQ-079
// frugal: REQ-080
// frugal: ISS-476  what an ADT event does to the ADT state (plan 3.2, the hand table of chapter 3; event = MSH-9.2, else EVN-1)
enum class AdtAction : std::uint8_t {
  observe,         // A01 A02 A04 A08 A12 A13 and any other event with a bed: a changed bed is a start or move row
  end,             // A03 discharge, A11 cancel admit: the stay ends
  planned,         // A05 A14 A15 A16 and their cancels A38 A27 A25 A26: planned beds, no state step (Q3)
  swap,            // A17: two pairs observed without displacing each other
  reopen,          // frugal: REQ-084  A13 cancel discharge: observed; a new placement may reopen the visit's closed stay
  merge_patient,   // frugal: ISS-477  A34 A40 A47: MRG-1 -> PID-3
  merge_both,      // A36: MRG-1 -> PID-3 and MRG-3 -> PID-18
  merge_account,   // A35 A41: MRG-3 -> PID-18
  merge_visit,     // A42 A50: MRG-5 -> PV1-19
  move_account,    // A44: account MRG-3 leaves patient MRG-1 for patient PID-3
};
// frugal: ISS-478  owner 2026-11-22: a missing PV1 counts missing_segment only when the event's structure has a PV1. Hand table (to be
// cross-checked by the ISS-480 generated structures): ADT_A30 (A30 A34 A35 A36 A46 A47 A48 A49) and ADT_A43 (A43 A44) have none.
bool structure_has_pv1(std::string_view e) {
  if (e.size() != 3 || e[0] != 'A' || e[1] < '0' || e[1] > '9' || e[2] < '0' || e[2] > '9') return true;
  switch ((e[1] - '0') * 10 + (e[2] - '0')) {
    case 30: case 34: case 35: case 36: case 43: case 44: case 46: case 47: case 48: case 49: return false;
    default: return true;
  }
}
AdtAction adt_action(std::string_view e) {
  if (e.size() != 3 || e[0] != 'A' || e[1] < '0' || e[1] > '9' || e[2] < '0' || e[2] > '9') return AdtAction::observe;
  switch ((e[1] - '0') * 10 + (e[2] - '0')) {
    case 3: case 11: return AdtAction::end;
    case 5: case 14: case 15: case 16: case 25: case 26: case 27: case 38: return AdtAction::planned;
    case 17: return AdtAction::swap;
    case 13: return AdtAction::reopen;
    case 34: case 40: case 47: return AdtAction::merge_patient;
    case 36: return AdtAction::merge_both;
    case 35: case 41: return AdtAction::merge_account;
    case 42: case 50: return AdtAction::merge_visit;
    case 44: return AdtAction::move_account;
    default: return AdtAction::observe;   // A39, A51 and the others: MRG logged, not applied (mrg_ignored; Q5)
  }
}

// The timestamp_ns cell at row r of column c (nullopt: null)
std::optional<std::int64_t> ts_at(const Column& c, std::size_t r) {
  if (c.desc.nullable && !((c.validity[r / 8] >> (r % 8)) & 1u)) return std::nullopt;
  std::int64_t v;
  std::memcpy(&v, c.data.data() + r * sizeof v, sizeof v);
  return v;
}

// The header recipe slots, in Site::header order (DES-056: field, recipe set and outputs come from the site)
enum : int { kHdrPv13 = 0, kHdrPid3 = 1, kHdrPid5 = 2, kHdrPid18 = 3 };
static_assert(kHeaderSlots == 4 && kHeaderOutputs == 3);

struct Obx3 {
  std::string key;
  std::uint64_t hash = 0;
  bool ok = false;
  bool name_utf8 = false;
  std::string name, code;
  const KindSpec* ct_kind = nullptr;
  std::string_view ct;
  const Vendor* role_vendor = nullptr;
  int role = -1;
};
constexpr std::uint32_t kObx3Unset = 0xFFFFFFFFu, kObx3None = 0xFFFFFFFEu;
// One row OBX of an OBR: its field lookup, the waveform period, and the site values of its fill items
// frugal: ISS-280  fields are read on demand through a FieldCursor (only OBX-2, 3, 5, 6 and 14 are read here), not copied:
// the extractor walks the OBX fields itself. The cursor points into msg_, valid for the message being added.
struct ObxRow {
  std::size_t at = 0;
  std::uint32_t e3 = kObx3Unset;
  bool rep = true;
  std::optional<float> period;
  Message::FieldCursor fc;
  std::string_view field(std::size_t n) const { return fc.field(n); }
  std::uint32_t chan = kObx3None;  // channel: the OBX-3 cache entry (an index: the cache vector may grow before the row is filled)
  std::string_view ct;             // channel_type (site text)
  bool has_ct = false;
};
struct Disp {
  std::string_view kind;
  const KindSpec* spec = nullptr;
};
struct Obr {
  std::size_t at, end;
  const KindSpec* spec;
  std::size_t bed;
};
struct Header {
  std::size_t pid = kNoCol, pv1 = kNoCol, evn = kNoCol, mrg = kNoCol;   // mrg: an ADT pair's MRG (ISS-475)
  bool dup = false;   // frugal: ISS-357  a second MSH, PID, PV1 or EVN: a field empty in the first one may be in a later one
  std::int64_t offset = 0;
  Tm msh_time;
  std::string_view hl7_type, control_id, processing_id, bed_raw, patient_class, pv119, pid3_raw, pid5_raw, event_code;
  std::string_view hospital, unit, bed;
  std::string_view bed_in;   // frugal: ISS-501  the PV1-3 recipe's input text (the ADT state's bed cache key, with the separators)
  std::string_view mrn, last, first, middle, visit18;
  std::string_view mrg_mrn;   // frugal: ISS-475  MRG-1 through the pid_3 header recipe (an ADT pair's MRG)
  const std::string* bed_over = nullptr;   // frugal: ISS-476  a change row's bed_raw text from the ADT state (not PV1-3)
};
// frugal: ISS-474  one entry of an ADT message's pair list (segment indexes, kNoCol: none); evn_only: an EVN with no pair
struct Pair {
  std::size_t evn = kNoCol, pid = kNoCol, mrg = kNoCol, pv1 = kNoCol;
  bool evn_only = false;
};
struct ObxPat {
  bool found = false;
  std::optional<std::string_view> mrn, visit, first, last, middle;
  Tm obr_time;
};
// frugal: ISS-357  the derived values of the adt_event / visit_to_bed / message_* row in hand (read by fill())
struct FixedVals {
  Tm event, time;
  std::optional<std::int64_t> err_time;
  std::string_view event_code, patient_id, visit_id, visit18, given, family, middle, pid_pid, pid_obx, code, text, kind;
  std::string_view mrg_pid;   // frugal: ISS-475
  std::string_view prior_pid, prior_bed_raw;   // frugal: ISS-476
  std::string_view prior_visit;                // frugal: ISS-510
  std::optional<std::int64_t> start_time;      // frugal: ISS-508
  std::uint8_t change = 0;
  std::array<std::string_view, 3> prior;
  bool pat_slice = false;   // patient_id .. middle are message slices (the OBX codes), not derived text
  std::uint8_t source = 0;
  std::int32_t evn_seq = 0;   // frugal: ISS-475
  bool truncated = false;
};

}  // namespace

// frugal: ISS-234
// frugal: REQ-068
// frugal: ISS-356
struct ParsePlanExtractor::SiteLayer {
  using Outcome = SessionOutcome;
  Outcome out_;   // frugal: ISS-415  the one Outcome add() fills and returns by reference (string capacity kept across messages)
  // One bed record: its binding (built once from the column sources), the fill meaning of each item, its own extractor (so the
  // prepared binding and the router caches are not rebuilt when the message kinds alternate)
  struct Bind {
    SB sb;
    std::vector<Fill> what;
    std::unique_ptr<ParsePlanExtractor> ex;
    std::size_t obr7 = kNoCol;   // the OBR-7 column (visit_to_bed's OBX-code time)
    // frugal: ISS-357  a site-written record (adt_event, visit_to_bed, message_*): its derived columns, written by fixed_cell
    // into the row store_message leaves open (not fill items: one switch per column, no ScopeFill call)
    std::vector<std::pair<std::size_t, Fill>> direct;
    // frugal: ISS-357  its text items' (tag, field), binding order: the fields store_fixed hands to store_message (header segments)
    std::vector<std::pair<std::uint32_t, unsigned>> given;
  };

  std::shared_ptr<const Site> prof_;
  SessionOptions opt_;
  TimeParser tp_;
  // frugal: ISS-234  one fold stream shared by every extractor of this session (set_time_stream); ISS-267: begun once per accepted
  // message (MSH-7 anchor, per sender), its cells resolve against that anchor in any order; a reject comes before begin_message
  TimeResolver tres_{tp_, PlanRoutingTable::builtin().time_roles()};
  std::unique_ptr<ParsePlanExtractor> hx_;   // the site-written times (decode_time): MSH-7, EVN-2, the OBR times of an OBR with no row
  BatchReport hrep_;                    // decode_time's counters (time only), merged into rep_ per call
  Resolver res_;
  Message msg_;
  std::array<Bind, schema::kRecordCount> bind_;
  BatchReport xrep_;  // the extractor's counts of one store call, merged into rep_
  std::vector<Obx3> obx3_;
  std::vector<std::uint32_t> obx3_slot_;
  std::uint32_t obx3_set_ = kNone;
  char obx3_comp_ = 0;
  std::vector<ObxRow> rows_;
  std::vector<std::uint32_t> tags_;
  std::array<std::uint32_t, 4> hset_{};
  std::array<std::array<std::uint32_t, 3>, 4> hout_{};   // [slot][i]: output index of header[s].outputs[i] in its set (kNone: none)
  std::array<unsigned, 4> hfield_{};   // frugal: DES-056  [slot]: the field number the slot's recipe reads (its segment is fixed)
  std::uint8_t rejects_ = kRejectsAll; // frugal: DES-056  Site::rejects (bit per Reject); utf8 and parse are always on
  bool reject_on(Reject r) const { return (rejects_ >> static_cast<unsigned>(r)) & 1u; }
  std::vector<FieldRef> disp_refs_;
  bool disp_on_ = false;
  std::vector<std::size_t> disp_first_;   // frugal: ISS-395  [ref]: first segment index of the ref's tag in the message in hand (ns: none; kUnresolved)
  std::size_t memo_n_;   // frugal: ISS-410  entries per memo: Session option, else site option, else derived (recipe.hpp)
  detail::TextMemo<Disp> disp_;
  std::string disp_key_;
  std::vector<Obr> obrs_;
  std::vector<Pair> pairs_;   // frugal: ISS-474  the ADT message's pair list (adt_pairs; reused)
  detail::AdtState state_;    // frugal: ISS-476  the ADT state (one per session: survives take, reset_stream, reset_report)
  // frugal: REQ-084  the last committed message (adt_export's resume position; position()): its MSH-10 in pcid_ (pcid_n_ bytes), or
  // in pos_.control_id when pcid_n_ is kPcidLong (a long one, or an imported position)
  AdtSnapshot::Position pos_;
  std::array<char, 16> pcid_{};
  static constexpr std::uint8_t kPcidLong = 0xff;
  std::uint8_t pcid_n_ = 0;
  // frugal: REQ-084
  // frugal: DES-059  the attached store (attach_adt_store; none: nullptr): its members live in detail::SiteStore, built and destroyed
  // out of line (adt_closed.cpp)
  std::unique_ptr<detail::SiteStore> store_;
  std::int32_t v2b_seq_ = 0;  // frugal: ISS-476  the next visit_to_bed row ordinal of the message in hand
  std::vector<std::string> swapped_;   // frugal: ISS-476  an A17's patients, reindexed after its pairs
  Header swap_h_;                      // frugal: ISS-529  the last A17 pair's header (swap_end's rows)
  std::vector<std::size_t> obr_rows_;
  std::vector<std::uint32_t> at_;                 // per segment: its row index (row OBX)
  std::vector<ParsePlanExtractor::RowRef> refs_;       // the group's row list
  // the group in hand (read by fill())
  const Bind* cur_ = nullptr;
  RecordBatch* curb_ = nullptr;
  const Header* curh_ = nullptr;
  const Message* curm_ = nullptr;   // frugal: ISS-442  the message of the group in hand (notes)
  std::string notes_;               // frugal: ISS-442  a notes cell of several NTE (reused)
  FixedVals fx_;          // frugal: ISS-357  the adt_event / visit_to_bed / message_* row in hand (store_fixed)
  std::string err_text_;  // frugal: ISS-401  backs fx_.text of a reject row (reused; the row is stored before the next put_message)
  std::array<std::string_view, schema::kMaxColumns> given_{};   // frugal: ISS-357  store_fixed's field texts
  const Header hnone_{};  // curh_ of a message_* row (no header)
  const Message empty_{}; // frugal: ISS-357  the message of a message_error row whose text did not parse: every text item null
  ParsePlanExtractor::ScopeFill sfill_;
  SessionReport rep_;
  // frugal: ISS-356  the caller's batches of the call in hand (O5), in take() order: bed kinds (bed_specs_ order), then the
  // SessionOutputs::fixed() outputs. The site writes only into these.
  std::span<RecordBatch* const> outs_;
  // frugal: ISS-465  the marks of the message in hand, taken at its start (sizes and counters, no batch copy): a message that leaves
  // add() by an exception cuts every output it wrote back to its row count before the first write (bmarks_, logged by group and
  // store_fixed) and restores the counters: rows and time undone from log_ (logged by add_rows and merge_time: a few entries per
  // message, time only when counted), the others copied back from rmark_
  template <class T>
  struct Log {   // an append log reused across messages: clear keeps the storage; a push is one store while it fits
    std::vector<T> v;
    std::size_t n = 0;
    void clear() { n = 0; }
    void push_back(const T& x) {
      if (n < v.size()) [[likely]] v[n++] = x;
      else grow(x);
    }
    [[gnu::noinline]] void grow(const T& x) { v.push_back(x), n = v.size(); }   // a throw leaves the log as it was
  };
  struct BatchMark {
    RecordBatch* b;
    std::int64_t rows;
  };
  Log<BatchMark> bmarks_;
  void note_rows(RecordBatch& b) { bmarks_.push_back({&b, b.rows()}); }   // before a store into b
  struct Undo {
    std::uint64_t* cell;     // a counter of rep_ and what was added to it
    std::uint64_t n;
    std::uint8_t* touched;   // rows: its rows_touched entry and the value before; else null
    std::uint8_t was;
  };
  Log<Undo> log_;
  static constexpr std::size_t kFoldN = static_cast<std::size_t>(TimeCounter::fold_unresolved) - static_cast<std::size_t>(TimeCounter::fold_out_of_order) + 1;   // frugal: ISS-499
  struct RepMark {
    std::uint64_t messages = 0, bad_utf8 = 0;
    std::array<std::uint64_t, kSessionErrCount> errors{};
    NumberCounts numbers;
    FirstTooWide first_too_wide;
    SessionReport::V2b visit_to_bed;
    std::array<std::uint64_t, kFoldN> fold{};   // frugal: ISS-499  the fold counters take_counts adds (a throwing debug sink)
  } rmark_;
  std::int32_t len32_ = 0;   // frugal: ISS-284  source_length of the message in hand (set_length)
  std::vector<std::string> bed_names_;
  std::vector<const KindSpec*> bed_specs_;
  enum : std::size_t { kOutAdt = 0, kOutV2b = 1, kOutUnrouted = 2, kOutError = 3 };   // SessionOutputs::fixed() order
  RecordBatch& fixed_out(std::size_t k) { return *outs_[bed_specs_.size() + k]; }

  // frugal: ISS-410
  static std::size_t memo_entries_of(const Site& p, const SessionOptions& o) {
    if (o.memo_entries) return std::max(o.memo_entries, kMinMemoEntries);
    return p.memo_entries ? static_cast<std::size_t>(p.memo_entries) : derived_memo_entries(p);
  }
  SiteLayer(std::shared_ptr<const Site> p, SessionOptions o)
      : prof_(std::move(p)), opt_(std::move(o)), tp_(prof_->tz), res_(prof_, memo_entries_of(*prof_, opt_)),
        memo_n_(memo_entries_of(*prof_, opt_)), disp_(memo_n_) {
    if (!check_site(*prof_).ok()) throw std::invalid_argument("session: the profile has no kinds block");
    // frugal: ISS-450  the effective limit: the session's own, else the site's options.max_message_bytes, else none
    if (!opt_.max_message_bytes) opt_.max_message_bytes = static_cast<std::uint64_t>(prof_->max_message_bytes);
    res_.set_rewrite_budget(static_cast<std::size_t>(opt_.max_message_bytes));   // frugal: ISS-392
    state_.set_visit_id_sources(prof_->visit_id_sources);   // frugal: ISS-502  options.visit_id_sources
    state_.set_closed_window(opt_.adt_closed_window_ns);    // frugal: REQ-084  negative: std::invalid_argument
    state_.set_group_cap(opt_.adt_max_groups);              // frugal: ISS-552  negative: std::invalid_argument
    for (const KindSpec& k : prof_->kinds) {
      if (k.family != KindSpec::Family::bed) continue;
      if (opt_.no_bed) continue;   // frugal: ISS-358
      if (!opt_.kinds.empty() && std::find(opt_.kinds.begin(), opt_.kinds.end(), k.name) == opt_.kinds.end()) continue;
      bed_names_.push_back(k.name);
      bed_specs_.push_back(&k);
    }
    rep_.init_kinds(prof_->kinds.size());
    hx_ =std::make_unique<ParsePlanExtractor>(EngineContext(tp_));
    hx_->set_time_stream(&tres_);
    hx_->set_time_apart(true);
    hx_->set_default_version(prof_->default_version_index());   // frugal: ISS-410
    for (const std::string& n : opt_.kinds) {
      const KindSpec* k = prof_->kind(n);
      if (!k || k->family != KindSpec::Family::bed) throw std::invalid_argument("session: an option names no bed kind");
    }
    for (const KindSpec* k : bed_specs_) {
      const int rec = record_id_for_name(k->record);
      if (rec < 0) throw std::invalid_argument("session: a bed kind has no record");
      if (!bind_[static_cast<std::size_t>(rec)].ex) make_bind(rec);
    }
    // frugal: ISS-357  the site-written records: one binding and child extractor each
    for (const int rec : {HL7C_RECORD_ADT_EVENT, HL7C_RECORD_VISIT_TO_BED, HL7C_RECORD_MESSAGE_UNROUTED, HL7C_RECORD_MESSAGE_ERROR}) make_bind(rec, true);
    obx3_set_ = res_.find("obx_3");
    for (int s = 0; s < 4; ++s) {   // frugal: DES-056  the site's `header` slots
      const HeaderSlot& hs = prof_->header[static_cast<std::size_t>(s)];
      if (hs.field.tag != (s == kHdrPv13 ? kPv1 : kPid)) throw std::invalid_argument("session: a header slot reads another segment");
      hfield_[s] = hs.field.field;
      hset_[s] = res_.find(hs.recipe);
      for (int i = 0; i < 3; ++i)
        hout_[s][i] = hset_[s] != kNone && !hs.outputs[i].empty() ? prof_->recipes[hset_[s]].output_index(hs.outputs[i]) : kNone;
    }
    rejects_ = prof_->rejects | kRejectsMandatory;   // frugal: DES-056
    disp_on_ = true;
    auto ref = [this](const FieldRef& fr) {
      for (const FieldRef& x : disp_refs_)
        if (x.tag == fr.tag && x.field == fr.field) return;
      disp_refs_.push_back(fr);
    };
    for (const DispatchRule& d : prof_->dispatch) {
      ref(d.field);
      disp_on_ = disp_on_ && text_only(d.when);
      if (d.has_requires) {
        ref(d.req_field);
        disp_on_ = disp_on_ && text_only(d.req_when);
      }
    }
    disp_first_.assign(disp_refs_.size(), kUnresolved);
    sfill_ = [this](std::size_t item, std::size_t seg) { fill(item, seg); };
  }

  // frugal: ISS-234  Q5: the binding of bed record `rec` from the generated column indexes and column sources
  void make_bind(int rec, bool direct = false) {
    Bind& bd = bind_[static_cast<std::size_t>(rec)];
    const schema::KindDesc& kd = schema::kinds[static_cast<std::size_t>(rec)];
    for (std::size_t c = 0; c < kd.column_count; ++c) {
      const schema::ColumnDesc& d = kd.columns[c];
      const char* src = schema::column_source[static_cast<std::size_t>(rec)][c];
      SB::Item it;
      it.col = c;
      it.ncols = 1;
      Fill w = Fill::none;
      if (src) {
        const Source s = parse_source(src);
        it.scope = s.tag == kObx ? SB::row : s.tag == kObr ? SB::parent : SB::message;
        if (d.type == HL7C_T_TIMESTAMP_NS && s.tag == kMsh) {  // frugal: ISS-234  MSH-7: decoded once per message (header), repeated
          if (s.field != 7) throw std::logic_error(std::string("session: no time rule for source ") + src);
          it.kind = SB::fill;
          w = Fill::msg_time;
        } else if (d.type == HL7C_T_TIMESTAMP_NS) {
          // frugal: ISS-234  REQ-055 ISS-199  a time through the dt engine (the timestamp_ns-only dt group): Session's time rule = component
          // 1 of the first repetition; an empty OBR-8 is OBR-7 (ISS-143 W11)
          if (s.first_rep || s.comp || s.inexact) throw std::logic_error(std::string("session: typed source ") + src);
          it.kind = SB::plan;
          it.tag = s.tag;
          it.field = s.field;
          it.first_rep = true;
          it.comp = 1;
          if (s.tag == kObr && s.field == 7) bd.obr7 = c;
          if (s.tag == kObr && s.field == 8) {
            for (std::size_t k = 0; k < bd.sb.items.size() && !it.empty_from; ++k)
              if (bd.sb.items[k].kind == SB::plan && bd.sb.items[k].tag == kObr && bd.sb.items[k].field == 7) it.empty_from = static_cast<std::uint16_t>(k + 1);
            if (!it.empty_from) throw std::logic_error("session: OBR-8 without an earlier OBR-7 column");
          }
        } else {
          it.tag = s.tag;
          it.field = s.field;
          it.kind = d.type == HL7C_T_STRING ? SB::text : SB::plan;
          it.first_rep = s.first_rep;
          it.comp = s.comp;
          it.when = s.inexact ? SB::inexact : SB::always;
          if (it.kind == SB::plan && (s.first_rep || s.comp || s.inexact)) throw std::logic_error(std::string("session: typed source ") + src);
        }
      } else {
        it.kind = SB::fill;
        switch (schema::field_of[static_cast<std::size_t>(rec)][c]) {
          // frugal: ISS-275  row metadata is written by the extractor (ParsePlanExtractor::RowMeta)
          case f_seq: it.kind = SB::row_ordinal; break;
          case f_obx_seg: it.kind = SB::row_segment; break;
          case f_source_offset: it.kind = SB::record_offset; break;
          case f_source_length: it.kind = SB::record_length; break;
          case f_channel: w = Fill::channel; break;
          case f_channel_type: w = Fill::channel_type; break;
          case f_sample_period_ms: w = Fill::period; break;
          case f_msg_tz_offset_min: w = Fill::msg_tz; break;
          case f_hospital: w = Fill::hospital; break;
          case f_bed_unit: w = Fill::bed_unit; break;
          case f_bed_id: w = Fill::bed_id; break;
          // frugal: ISS-357  adt_event, visit_to_bed, message_*: derived values (FixedVals)
          case f_event_code: w = Fill::event_code; break;
          case f_event_time_ns: w = Fill::event_time; break;
          case f_event_tz_offset_min: w = Fill::event_tz; break;
          case f_patient_id: w = Fill::patient_id; break;
          case f_visit_id: w = Fill::visit_id; break;
          case f_visit_id_pid18: w = Fill::visit18; break;
          case f_given_name: w = Fill::given; break;
          case f_family_name: w = Fill::family; break;
          case f_middle_initial: w = Fill::middle; break;
          case f_prior_hospital: w = Fill::prior_hospital; break;
          case f_prior_bed_unit: w = Fill::prior_unit; break;
          case f_prior_bed_id: w = Fill::prior_bed; break;
          case f_time_ns: w = Fill::time; break;
          case f_source: w = Fill::source; break;
          case f_patient_id_pid: w = Fill::pid_pid; break;
          case f_patient_id_obx: w = Fill::pid_obx; break;
          case f_code: w = Fill::code; break;
          case f_text: w = Fill::text; break;
          case f_truncated: w = Fill::truncated; break;
          case f_msg_time_ns: w = Fill::err_time; break;   // message_*: no source (the decode is rolled back, put_message)
          case f_kind: w = Fill::kind; break;   // frugal: ISS-445
          case f_notes: w = Fill::notes; break;   // frugal: ISS-442
          case f_mrg_patient_id: w = Fill::mrg_pid; break;   // frugal: ISS-475
          case f_evn_seq: w = Fill::evn_seq; break;
          case f_change: w = Fill::change; break;   // frugal: ISS-476  visit_to_bed
          case f_prior_patient_id: w = Fill::prior_pid; break;
          case f_prior_bed_raw: w = Fill::prior_bed_raw; break;   // visit_to_bed (adt_event's is the PV1-6 text item)
          case f_start_time_ns: w = Fill::start_time; break;      // frugal: ISS-508
          case f_prior_visit_id: w = Fill::prior_visit; break;    // frugal: ISS-510
          default: throw std::logic_error(std::string("session: no rule for column ") + d.name);
        }
        it.scope = w <= Fill::notes ? SB::row : SB::message;
      }
      if (direct && it.kind == SB::fill) {   // frugal: ISS-357  written by fixed_cell (MSH-7 included)
        bd.direct.emplace_back(c, w);
        continue;
      }
      if (direct && it.kind < SB::row_ordinal) {
        if (it.kind != SB::text || (it.tag != kMsh && it.tag != kPid && it.tag != kPv1 && it.tag != kEvn && it.tag != kMrg))
          throw std::logic_error(std::string("session: a site-written column with no header source: ") + d.name);
        bd.given.emplace_back(it.tag, it.field);
      }
      bd.sb.items.push_back(it);
      bd.what.push_back(w);
    }
    bd.sb.extras_col = SB::kNoExtras;
    bd.sb.store_unbound = false;
    bd.sb.version = 1;   // frugal: ISS-234  fixed for the session's life (one extractor per binding): prepared without a compare
    bd.ex =std::make_unique<ParsePlanExtractor>(EngineContext(tp_));
    bd.ex->set_time_stream(&tres_);   // frugal: ISS-234  one fold stream; time.* apart from numbers.*
    bd.ex->set_time_apart(true);
    bd.ex->set_default_version(prof_->default_version_index());   // frugal: ISS-410
  }

  void count(SessionErr e, std::uint64_t n = 1) { rep_.errors[static_cast<std::size_t>(e)] += n; }
  // frugal: ISS-465  logs what it adds (log_) before adding it: a throwing push changes nothing
  void add_rows(const KindSpec& spec, std::uint64_t n) {
    const std::size_t k = static_cast<std::size_t>(&spec - prof_->kinds.data());
    log_.push_back({&rep_.rows[k], n, &rep_.rows_touched[k], rep_.rows_touched[k]});
    rep_.add_rows(k, n);
  }

  std::string_view first_rep(std::string_view f) {
    const std::size_t k = f.find(msg_.separators().rep);
    if (k == std::string_view::npos) return f;
    count(SessionErr::shape);
    return f.substr(0, k);
  }
  std::string_view first_rep(bool rep, std::string_view f) { return rep ? first_rep(f) : f; }

  // frugal: ISS-142  the repetition of a recipe input field by the set's select rule
  std::string_view select_rep(std::string_view set, std::string_view field) {
    const RecipeSet* rs = prof_->recipe(set);
    if (!rs || rs->select_component == 0) return first_rep(field);
    const char rep = msg_.separators().rep, cs = msg_.separators().comp;
    std::string_view first = field.substr(0, field.find(rep));
    for (const std::string& want : rs->select_prefer) {
      std::string_view rest = field;
      for (;;) {
        const std::size_t k = rest.find(rep);
        const std::string_view one = rest.substr(0, k);
        if (comp(one, rs->select_component, cs) == want) return one;
        if (k == std::string_view::npos) break;
        rest.remove_prefix(k + 1);
      }
    }
    return first;
  }

  // frugal: ISS-284  the message's source_length (int32): a length above INT32_MAX is stored as INT32_MAX (clamped, never
  // wrapped) and counted once in numbers.too_wide (first_too_wide: this message, position 0)
  void set_length(std::size_t n) {
    len32_ = clamp_source_length(n, rep_, static_cast<std::size_t>(rep_.messages - 1));
  }
  void note_too_wide(std::string_view field) {
    const std::string_view body = msg_.body();
    const bool in = field.data() >= body.data() && field.data() <= body.data() + body.size();
    rep_.first_too_wide.note(static_cast<std::size_t>(rep_.messages - 1), in ? static_cast<std::uint32_t>(field.data() - body.data()) : 0);
  }

  // frugal: ISS-234  the extractor's time counters (TimeErr names, gap_shifted, fold_second) into time.*
  void merge_time(BatchReport& r) {
    std::uint64_t any = 0;   // frugal: ISS-465  mostly all zero: nothing to add or log
    for (int i = 0; i < kTimeCounterCount; ++i) any |= r.time[i];
    if (any) [[unlikely]] merge_time_log(r);
  }
  // frugal: ISS-465  each slot added is logged first (a throwing push leaves it and the later slots in r, not added)
  [[gnu::noinline]] void merge_time_log(BatchReport& r) {
    for (int i = 0; i < kTimeCounterCount; ++i)
      if (r.time[i]) {
        log_.push_back({&rep_.time[static_cast<std::size_t>(i)], r.time[i], nullptr, 0});
        rep_.time[static_cast<std::size_t>(i)] += r.time[i], r.time[i] = 0;
      }
  }

  // frugal: ISS-570  the extractor's ED / RP OBX counts into errors.ed_value / errors.rp_value (rolled back with the errors by mark())
  // and into this message's outcome warn counts (WarnSnap does not read them; roll_back clears them)
  [[gnu::cold, gnu::noinline]] void merge_undecoded_type(const BatchReport& r) {
    static_assert(kUndecodedTypeCount == 2);
    for (std::size_t j = 0; j < kUndecodedTypeCount; ++j) {
      rep_.errors[static_cast<std::size_t>(SessionErr::ed_value) + j] += r.undecoded_type[j];
      out_.warn[static_cast<std::size_t>(WarnKind::ed_value) + j] += static_cast<std::int64_t>(r.undecoded_type[j]);
    }
  }

  // Session time rule (ISS-119, ISS-199): errors.shape when the field repeats; component 1 of the first repetition.
  // frugal: ISS-234  REQ-055  ISS-199  a site-written time through the dt engine (decode_time: the field's plan, TimeErr counters,
  // gap_shifted, fold_second, the session's fold stream), as the bound time items of the bed rows
  Tm dtime(std::size_t seg, unsigned fno) {
    Tm out;
    const std::string_view field = msg_.field(seg, fno);
    const Separators& sp = msg_.separators();
    const std::size_t e = find_either(field, sp.rep, sp.comp);
    if (e < field.size() && (field[e] == sp.rep || field.find(sp.rep, e) != std::string_view::npos)) count(SessionErr::shape);
    if (e == 0) return out;
    const std::optional<TimeValue> v = hx_->decode_time(msg_, seg, fno, field.substr(0, e), hrep_);
    merge_time(hrep_);
    if (!v) return out;
    out.ns = v->utc_ns;
    out.off = static_cast<std::int16_t>(v->offset_minutes);
    return out;
  }
  void shape(bool rep, std::string_view f) {   // errors.shape of a bound time field (the rule of dtime)
    if (rep && f.find(msg_.separators().rep) != std::string_view::npos) count(SessionErr::shape);
  }

  // frugal: ISS-264  header recipe slot s through the Resolver's memo: outputs in the slot's `outputs` order (empty: none). The views stay valid for
  // the message: per slot at most two texts a message (PV1-3, PV1-6), the memo keeps the last memo_n_ - 1 of a set.
  bool hrecipe(int s, std::string_view text, std::array<std::string_view, 3>& out) {
    const std::uint32_t id = hset_[s];
    if (id == kNone) return false;
    const Result& x = res_.resolve(id, text, msg_.separators());
    if (!x.ok()) {
      count(SessionErr::recipe);
      return false;
    }
    for (int i = 0; i < 3; ++i) out[i] = x.get(hout_[s][i]);
    return true;
  }

  static constexpr std::size_t kUnresolved = ~std::size_t{0};
  // the first segment of the message with tag t (t == 0: is_segment's own rule), ns if none
  [[gnu::noinline]] std::size_t first_segment(std::uint32_t t, std::size_t ns) const {
    for (std::size_t i = 0; i < ns; ++i)
      if (t != 0 ? tags_[i] == t : msg_.is_segment(i, t)) return i;
    return ns;
  }

  Disp dispatch(std::size_t seg) {
    const Message& m = msg_;
    Disp d;
    if (!disp_on_) {
      d.kind = res_.kind_for(m, seg);
      d.spec = prof_->kind(d.kind);
      return d;
    }
    const std::size_t ns = m.segment_count();
    const std::uint32_t own = seg < ns ? m.tag(seg) : 0;
    std::string& key = disp_key_;
    key.clear();
    for (std::size_t r = 0; r < disp_refs_.size(); ++r) {
      const FieldRef& fr = disp_refs_[r];
      std::size_t at = seg;
      if (!(own && fr.tag == own)) {   // frugal: ISS-395  the ref tag's first segment index, resolved once per message (on first use)
        at = disp_first_[r];
        if (at == kUnresolved) at = disp_first_[r] = first_segment(fr.tag, ns);
      }
      if (at == ns) {
        key.push_back('\0');
        continue;
      }
      const std::string_view v = m.field(at, fr.field);
      const std::uint32_t n = static_cast<std::uint32_t>(v.size());
      key.push_back('\1');
      key.append(reinterpret_cast<const char*>(&n), sizeof n);
      key.append(v);
    }
    const std::uint64_t h = text_hash(key);
    if (const Disp* c = disp_.find(key, h)) return *c;
    d.kind = res_.kind_for(m, seg);
    d.spec = prof_->kind(d.kind);
    disp_.add(key, h) = d;
    return d;
  }

  void obx3_clear() {
    obx3_.clear();
    std::fill(obx3_slot_.begin(), obx3_slot_.end(), 0u);
  }
  std::uint32_t obx3(std::string_view text) {
    if (obx3_set_ == kNone) return kObx3None;
    const std::uint64_t h = text_hash(text);
    if (obx3_slot_.empty()) obx3_slot_.assign(64, 0u);
    std::size_t mask = obx3_slot_.size() - 1, s = static_cast<std::size_t>(h) & mask;
    for (std::uint32_t v; (v = obx3_slot_[s]) != 0; s = (s + 1) & mask) {
      const Obx3& e = obx3_[v - 1];
      if (e.hash == h && e.key == text) return v - 1;
    }
    const Result& r = res_.resolve(obx3_set_, text, msg_.separators());
    Obx3 e;
    e.key.assign(text);
    e.hash = h;
    e.ok = r.ok();
    if (e.ok) {
      e.name.assign(r.get("name"));
      e.code.assign(r.get("code"));
      e.name_utf8 = valid_utf8(e.name);
    }
    const std::uint32_t idx = static_cast<std::uint32_t>(obx3_.size());
    obx3_.push_back(std::move(e));
    // frugal: ISS-396  at the entry cap a new text gets an entry (rows of this message hold indices: no clear) but no lookup slot, so
    // the table and its probe chains stay bounded within one message (the next message start clears)
    if (idx >= memo_n_) return idx;
    if (2 * obx3_.size() > obx3_slot_.size()) {
      obx3_slot_.assign(2 * obx3_slot_.size(), 0u);
      mask = obx3_slot_.size() - 1;
      for (std::uint32_t i = 0; i < obx3_.size(); ++i) {
        std::size_t t = static_cast<std::size_t>(obx3_[i].hash) & mask;
        while (obx3_slot_[t]) t = (t + 1) & mask;
        obx3_slot_[t] = i + 1;
      }
    } else {
      obx3_slot_[s] = idx + 1;
    }
    return idx;
  }
  std::uint32_t obx3_of(ObxRow& r) {
    if (r.e3 == kObx3Unset) {
      const std::string_view f3 = r.field(3);
      r.e3 = obx3(r.rep ? f3.substr(0, f3.find(msg_.separators().rep)) : f3);
    }
    return r.e3;
  }

  // The vendor patient codes of one OBX (the first value of each role over the OBR's OBX in segment order).
  void obx_code(ObxRow& row, const Vendor& v, ObxPat& p) {
    const std::uint32_t ei = obx3_of(row);
    if (ei == kObx3None) return;
    Obx3& c = obx3_[ei];
    if (!c.ok || c.code.empty()) return;
    if (c.role_vendor != &v) {
      static constexpr const char* kRoles[] = {"mrn", "visit", "first_name", "last_name", "middle_initial", "name"};
      c.role_vendor = &v;
      c.role = -1;
      for (int i = 0; i < 6 && c.role < 0; ++i)
        if (const std::string_view code = v.code(kRoles[i]); !code.empty() && code == c.code) c.role = i;
    }
    if (c.role < 0) return;
    std::string_view val = row.field(5);
    if (const std::size_t k = row.rep ? val.find(msg_.separators().rep) : std::string_view::npos; k != std::string_view::npos)
      val = val.substr(0, k);
    p.found = true;
    std::optional<std::string_view>* const slots[] = {&p.mrn, &p.visit, &p.first, &p.last, &p.middle};
    if (c.role < 5) {
      if (!*slots[c.role]) *slots[c.role] = c.role < 2 ? val : name_or_empty(val);
      return;
    }
    const char cs = msg_.separators().comp;
    if (!p.last) p.last = name_or_empty(comp(val, 1, cs));
    if (!p.first) p.first = name_or_empty(comp(val, 2, cs));
    if (!p.middle) p.middle = name_or_empty(comp(val, 3, cs));
  }

  void header(Header& h) {
    const Message& m = msg_;
    const char cs = m.separators().comp;
    const bool r0 = m.has_rep(0);
    hx_->begin(m);
    h.msh_time = dtime(0, 7);
    state_.msg_time(h.msh_time.ns);   // frugal: REQ-084  the end time of the stays the message closes; the resume position's MSH-7
    h.hl7_type = m.field(0, 9);
    h.control_id = first_rep(r0, m.field(0, 10));  // errors.shape (the control_id text item stores the same repetition)
    h.processing_id = comp(first_rep(r0, m.field(0, 11)), 1, cs);  // errors.shape (processing_id is the MSH-11.1 text item)
    header_pair(h);
  }
  // frugal: ISS-439  the PID / PV1 values of h (h.pid, h.pv1): the message's first pair, or an A17's second pair
  void header_pair(Header& h) {
    const Message& m = msg_;
    const char cs = m.separators().comp;
    if (h.pv1 != kNoCol) {
      const bool rv = m.has_rep(h.pv1);
      h.bed_raw = m.field(h.pv1, 3);
      if (const std::string_view b = nul(first_rep(rv, hin(h.pv1, kHdrPv13, 3, h.bed_raw))); !b.empty())
        if (std::array<std::string_view, 3> o; hrecipe(kHdrPv13, b, o)) {
          h.bed_in = b;
          h.hospital = o[0];
          h.unit = o[1];
          h.bed = o[2];
        }
      h.patient_class = comp(first_rep(rv, m.field(h.pv1, 2)), 1, cs);
      h.pv119 = nul(comp(first_rep(rv, m.field(h.pv1, 19)), 1, cs));
    }
    if (h.pid != kNoCol) {
      const bool rp = m.has_rep(h.pid);
      h.pid3_raw = m.field(h.pid, 3);
      h.pid5_raw = m.field(h.pid, 5);
      std::array<std::string_view, 3> o;
      const std::string_view p3in = hin(h.pid, kHdrPid3, 3, h.pid3_raw), p5in = hin(h.pid, kHdrPid5, 5, h.pid5_raw);
      if (hrecipe(kHdrPid3, nul(rp ? select_rep(prof_->header[kHdrPid3].recipe, p3in) : p3in), o)) h.mrn = o[0];
      const std::string_view p5 = nul(rp ? select_rep(prof_->header[kHdrPid5].recipe, p5in) : p5in);
      if (hrecipe(kHdrPid5, p5, o)) {
        h.last = o[0];
        h.first = o[1];
        h.middle = o[2];
      } else {
        h.middle = comp(p5, 3, cs);
      }
      if (hrecipe(kHdrPid18, nul(first_rep(rp, m.field(h.pid, hfield_[kHdrPid18]))), o)) h.visit18 = nul(o[0]);
    }
  }
  // frugal: DES-056  the input text of header slot s in segment seg: `raw` (field def, already read) unless the site moved the slot
  std::string_view hin(std::size_t seg, int s, unsigned def, std::string_view raw) const {
    return hfield_[s] == def ? raw : msg_.field(seg, hfield_[s]);
  }

  // frugal: ISS-357  one adt_event / visit_to_bed / message_* row through its binding (make_bind): text items for the raw slices
  // (the first non-empty occurrence in the message, no unescape) and row metadata from meta by store_message; the derived values
  // (fx_, the header) by fixed_cell into the open row, then the row is ended. Text-only: nothing to add to numbers.
  // supply: h holds the message's header segments (header()) and no tag repeats (!h.dup): the first segment's field is the first
  // non-empty occurrence, so the fields are handed over (store_message with fields) instead of searched again.
  void store_fixed(RecordBatch& b, const Message& m, const Header& h, std::int32_t ordinal, std::int64_t offset, bool trusted, bool supply) {
    note_rows(b);   // frugal: ISS-465
    Bind& bd = bind_[static_cast<std::size_t>(b.kind())];
    ParsePlanExtractor::RowMeta meta;
    meta.ordinal = ordinal;
    meta.offset = offset;
    meta.length = len32_;   // frugal: ISS-284
    bd.ex->set_trusted_text(trusted);
    xrep_.bad_utf8 = 0;   // the one counter a text-only store touches
    const std::size_t rec = static_cast<std::size_t>(rep_.messages - 1);
    if (supply && !h.dup) {
      const std::size_t n = bd.given.size();
      for (std::size_t j = 0; j < n; ++j) {
        const auto [tag, fno] = bd.given[j];
        const std::size_t seg = tag == kMsh ? 0 : tag == kPid ? h.pid : tag == kPv1 ? h.pv1 : tag == kEvn ? h.evn : h.mrg;
        given_[j] = seg == kNoCol ? std::string_view() : m.field(seg, fno);
        if (h.bed_over && tag == kPv1 && fno == 3) [[unlikely]] given_[j] = *h.bed_over;   // frugal: ISS-476  a bed from the ADT state
      }
      bd.ex->store_message(m, b, bd.sb, xrep_, rec, meta, std::span<const std::string_view>(given_.data(), n));
    } else {
      bd.ex->store_message(m, b, bd.sb, xrep_, rec, meta);
    }
    rep_.bad_utf8 += xrep_.bad_utf8;   // frugal: ISS-321  an invalid slice (untrusted text): null, counted
    for (const auto& [c, w] : bd.direct) fixed_cell(b, c, w, h);
    b.end_row();
  }

  // frugal: ISS-476  the bed of h (AdtState::BedView): PV1-3 as sent, the recipe triple, and the recipe input text and the message's
  // separators (frugal: ISS-501  the bed cache's key); the state builds the compared text only on a cache miss
  detail::AdtState::BedView bed_of(const Header& h) {
    const Separators& s = msg_.separators();
    detail::AdtState::BedView v{nul(h.bed_raw), h.hospital, h.unit, h.bed, h.bed_in, {s.field, s.comp, s.rep, s.esc, s.sub}};
    return v;
  }

  // frugal: REQ-079
  // frugal: ISS-476  one visit_to_bed observation (the patient is not empty: the callers drop the others) through the ADT state:
  // the change rows it gives (none when the mapping is unchanged)
  void put_v2b(const Header& h, V2bSource src, const ObxPat* pat, const ObxPat& cand, const Tm& t, AdtAction act = AdtAction::observe) {
    SessionReport::V2b& c = rep_.visit_to_bed;
    ++c.obs;
    if (!t.ns) ++c.null_time;
    detail::AdtState::Obs o;
    o.patient = pat ? pat->mrn.value_or(std::string_view()) : h.mrn;
    o.bed = bed_of(h);
    o.account = pat ? std::string_view() : h.visit18;
    o.visit = pat ? pat->visit.value_or(std::string_view()) : h.pv119;
    o.time = t.ns;
    o.source = static_cast<std::uint8_t>(src);
    o.reopen = act == AdtAction::reopen;   // frugal: REQ-084
    const auto rows = act == AdtAction::end ? state_.end(o, c) : state_.observe(o, c, act != AdtAction::swap);
    for (const detail::AdtState::Row& r : rows) v2b_row(h, src, pat, cand, t, r);
  }
  void v2b_row(const Header& h, V2bSource src, const ObxPat* pat, const ObxPat& cand, const Tm& t, const detail::AdtState::Row& r) {
    Header hs = h;   // the message's segments, unless the row's bed or patient comes from the state
    if (r.no_pid) hs.pid = hs.pv1 = kNoCol;
    if (r.own_bed) hs.hospital = r.bed.hospital, hs.unit = r.bed.unit, hs.bed = r.bed.id, hs.bed_over = r.bed.raw;
    fx_ = {};
    fx_.event_code = h.event_code;
    fx_.patient_id = r.patient;
    fx_.visit_id = r.visit_id;
    if (!r.no_pid) {
      fx_.visit18 = h.visit18;
      fx_.pid_pid = h.mrn;
      fx_.pid_obx = cand.mrn.value_or(std::string_view());
      if (pat) {
        fx_.pat_slice = true;
        fx_.given = pat->first.value_or(std::string_view());
        fx_.family = pat->last.value_or(std::string_view());
        fx_.middle = pat->middle.value_or(std::string_view());
      } else {
        fx_.given = h.first, fx_.family = h.last, fx_.middle = h.middle;
      }
    }
    fx_.time = t;
    fx_.source = static_cast<std::uint8_t>(src);
    fx_.change = static_cast<std::uint8_t>(r.change);
    if (r.has_prior_patient) fx_.prior_pid = r.prior_patient;
    if (r.has_prior_bed) fx_.prior_bed_raw = r.prior_bed_raw;
    fx_.start_time = r.start_time;       // frugal: ISS-508
    fx_.prior_visit = r.prior_visit_id;  // frugal: ISS-510  empty (a placeholder, or no rename): null
    store_fixed(fixed_out(kOutV2b), msg_, hs, v2b_seq_++, h.offset, true, true);
    ++rep_.visit_to_bed.rows;
  }

  // frugal: ISS-439  the adt_event row and visit_to_bed observation of one PID/PV1 pair (header h);
  // frugal: ISS-474  v2b false: an EVN with no pair (its adt_event row only)
  // frugal: ISS-475  the adt_event row's seq is its ordinal in the message (`row`), evn_seq its EVN's ordinal; MRG cells from h.mrg
  // frugal: ISS-476  the observation goes through the ADT state by the event's action (planned events: none)
  void adt_rows(const Header& h, const Tm& et, const KindSpec* mspec, int row, AdtAction act, std::int32_t evn_seq, bool v2b) {
    const Message& m = msg_;
    if (opt_.adt) {   // frugal: ISS-357  through the adt_event binding (store_fixed)
      fx_ = {};
      fx_.event_code = h.event_code;
      fx_.event = et;
      fx_.kind = mspec->name;   // frugal: ISS-445  per row: a site with several adt kinds labels each row with its own
      fx_.patient_id = h.mrn;
      fx_.visit_id = state_.visit_id(h.pv119, h.visit18);   // frugal: ISS-507  the visit ID rule (as sent; REQ-078)
      fx_.visit18 = h.visit18;
      fx_.mrg_pid = h.mrg_mrn;
      fx_.evn_seq = evn_seq;
      if (h.pv1 != kNoCol)   // errors.shape and the recipe of PV1-6 (prior_bed_raw is its text item)
        if (const std::string_view p6 = nul(first_rep(m.has_rep(h.pv1), m.field(h.pv1, 6))); !p6.empty())
          if (std::array<std::string_view, 3> o; hrecipe(kHdrPv13, p6, o)) fx_.prior = o;
      store_fixed(fixed_out(kOutAdt), m, h, row, h.offset, true, true);
      ++out_.rows;
      add_rows(*mspec, 1);
    }
    if (v2b && act != AdtAction::planned && opt_.visit_to_bed && mspec->map_header) {
      if (!nul(h.mrn).empty()) put_v2b(h, V2bSource::adt, nullptr, ObxPat{}, h.msh_time, act);
      else ++rep_.visit_to_bed.dropped_no_pid;
    }
  }

  // frugal: REQ-080
  // frugal: ISS-477  the merge of an ADT pair with an MRG (plan 3.2): MRG-1 / MRG-3 / MRG-5 as their PID-3 / PID-18 / PV1-19
  // counterparts are read (recipes pid_3, pid_18; PV1-19 component 1); a moved stay is a merge row (before the pair's observation)
  void merge(const Header& h, AdtAction act) {
    const Message& m = msg_;
    const bool rep = m.has_rep(h.mrg);
    std::string_view acc;
    if (act == AdtAction::merge_both || act == AdtAction::merge_account || act == AdtAction::move_account)
      if (const std::string_view in = nul(first_rep(rep, m.field(h.mrg, 3))); !in.empty())
        if (std::array<std::string_view, 3> o; hrecipe(kHdrPid18, in, o)) acc = nul(o[0]);
    SessionReport::V2b& c = rep_.visit_to_bed;
    std::span<const detail::AdtState::Row> rows;
    const auto put = [&](std::span<const detail::AdtState::Row> rs) {
      for (const detail::AdtState::Row& r : rs) v2b_row(h, V2bSource::adt, nullptr, ObxPat{}, h.msh_time, r);
    };
    switch (act) {   // frugal: ISS-510  an account merge's rows (D15 renames) first
      case AdtAction::merge_both: put(state_.merge_account(acc, h.visit18)); [[fallthrough]];
      case AdtAction::merge_patient: rows = state_.merge_patient(h.mrg_mrn, h.mrn, c); break;
      case AdtAction::merge_account: rows = state_.merge_account(acc, h.visit18); break;
      case AdtAction::merge_visit:
        rows = state_.merge_visit(nul(comp(first_rep(rep, m.field(h.mrg, 5)), 1, m.separators().comp)), h.pv119, c);
        break;
      case AdtAction::move_account:   // the patients are live ids: their surviving forms (frugal: REQ-084  a reader: the store's)
        rows = state_.move_account(state_.patient_live(h.mrg_mrn), acc, state_.patient_live(h.mrn), h.visit18, c);
        break;
      default: break;
    }
    put(rows);
  }

  // frugal: REQ-081
  // frugal: REQ-082
  // frugal: ISS-474  the pair list of an ADT message (pairs_, message order): a PID opens a pair; an MRG and a PV1 join the open pair
  // (before any PID: the first pair); a second PV1 opens a new pair with the same PID (Q4); a pair belongs to the EVN before it (pairs
  // before any EVN: the first EVN, evn0); an EVN with no pair is an entry of its own (evn_only). No PID at all: one pair with no PID.
  // frugal: ISS-478  returns the MRGs dropped as a pair's second MRG (duplicate_segment)
  std::uint64_t adt_pairs(std::size_t nseg, std::size_t evn0) {
    pairs_.clear();
    std::uint64_t dup = 0;
    std::size_t evn = evn0, open = kNoCol;
    bool used = false, any_pid = false;   // used: the EVN block in hand has a pair
    Pair pend;                            // an MRG / PV1 before any PID
    pend.evn = evn0;
    for (std::size_t i = 1; i < nseg; ++i) {
      const std::uint32_t t = tags_[i];
      if (t == kEvn) {
        if (i == evn0) continue;
        if (!used) pairs_.push_back({evn, kNoCol, kNoCol, kNoCol, true});
        evn = i, used = false;
      } else if (t == kPid) {
        Pair p{evn, i, kNoCol, kNoCol, false};
        if (!any_pid) p.mrg = pend.mrg, p.pv1 = pend.pv1, any_pid = true;
        open = pairs_.size();
        pairs_.push_back(p);
        used = true;
      } else if (t == kMrg) {
        Pair& p = open == kNoCol ? pend : pairs_[open];
        if (p.mrg != kNoCol) ++dup;
        else p.mrg = i;
      } else if (t == kPv1) {
        if (open == kNoCol) {
          if (pend.pv1 == kNoCol) pend.pv1 = i;
        } else if (pairs_[open].pv1 == kNoCol) {
          pairs_[open].pv1 = i;
        } else {   // Q4: PID PV1 PV1 is a new pair with the same PID
          const std::size_t pid = pairs_[open].pid;
          open = pairs_.size();
          pairs_.push_back({evn, pid, kNoCol, i, false});
          used = true;
        }
      }
    }
    if (!any_pid) pend.evn = evn, pairs_.push_back(pend);
    else if (!used) pairs_.push_back({evn, kNoCol, kNoCol, kNoCol, true});
    return dup;
  }

  // frugal: REQ-078
  // frugal: REQ-081
  // frugal: ISS-474  an ADT message: one adt_event row (and visit_to_bed observation) per pair, each read from its own segments only
  // (F6: dup off, no value from another pair); EVN-2 and the EVN-1 event code per EVN block.
  // frugal: ISS-478  duplicate_segment: a repeated MSH (where the site does not reject it) and a pair's second MRG; each pair without a
  // PV1 counts missing_segment
  Outcome& adt_message(Header& h, const KindSpec* mspec, std::size_t nseg, std::uint64_t mshx, std::int64_t off) {
    const Message& m = msg_;
    const std::uint64_t dup = mshx + adt_pairs(nseg, h.evn);
    if (dup) count(SessionErr::duplicate_segment, dup);
    h.pid = h.pv1 = h.evn = kNoCol;
    header(h);   // the MSH values, once
    h.offset = off;
    h.dup = false;
    const char cs = m.separators().comp;
    const std::string_view msh = nul(comp(first_rep(m.has_rep(0), m.field(0, 9)), 2, cs));
    std::size_t evn = 0;   // the EVN block in hand (0: none yet; segment 0 is MSH)
    Tm et;
    std::string_view code;
    AdtAction act = AdtAction::observe;
    std::int32_t evn_seq = -1;   // frugal: ISS-475  the EVN blocks are contiguous in pairs_: a change of evn is the next EVN
    swapped_.clear();
    for (std::size_t k = 0; k < pairs_.size(); ++k) {
      const Pair& p = pairs_[k];
      if (p.evn != evn) {
        evn = p.evn;
        ++evn_seq;
        et = evn != kNoCol ? dtime(evn, 2) : Tm{};
        code = !msh.empty() ? msh : evn != kNoCol ? nul(comp(first_rep(m.has_rep(evn), m.field(evn, 1)), 1, cs)) : std::string_view();
        act = adt_action(code);
      }
      Header hp = h;
      hp.pid = p.pid, hp.pv1 = p.pv1, hp.evn = p.evn, hp.mrg = p.mrg, hp.event_code = code;
      if (!p.evn_only && p.pv1 == kNoCol && structure_has_pv1(code)) count(SessionErr::missing_segment);
      header_pair(hp);
      if (p.mrg != kNoCol) {   // frugal: ISS-475  MRG-1 through the PID-3 recipe (and its repetition rule)
        const std::string_view f = m.field(p.mrg, 1);
        const std::string_view in = nul(m.has_rep(p.mrg) ? select_rep(prof_->header[kHdrPid3].recipe, f) : f);
        if (std::array<std::string_view, 3> o; !in.empty() && hrecipe(kHdrPid3, in, o)) hp.mrg_mrn = o[0];
        // frugal: ISS-477  an MRG no merge applies is logged only (adt_event cells), counted
        if (act < AdtAction::merge_patient) count(SessionErr::mrg_ignored);
        else if (opt_.visit_to_bed && mspec->map_header) merge(hp, act);
      }
      adt_rows(hp, et, mspec, static_cast<int>(k), act, evn_seq, !p.evn_only);
      if (act == AdtAction::swap && !p.evn_only && !nul(hp.mrn).empty()) swapped_.emplace_back(hp.mrn), swap_h_ = hp;
    }
    if (!swapped_.empty()) swap_end(mspec->map_header);
    return out_;
  }
  // frugal: ISS-476  A17: the swapped patients reindexed after both pairs. frugal: ISS-529  then an occupant the swap left out of its
  // bed ends (rows with the last pair's header); a cold path of its own
  [[gnu::noinline]] void swap_end(bool map_header) {
    for (const std::string& s : swapped_) state_.reindex(s);
    if (!opt_.visit_to_bed || !map_header) return;
    for (const detail::AdtState::Row& r : state_.swap_end(swapped_, rep_.visit_to_bed))
      v2b_row(swap_h_, V2bSource::adt, nullptr, ObxPat{}, swap_h_.msh_time, r);
  }

  // One message_unrouted / message_error row. frugal: ISS-351  MSH-7 through the dt engine (decode_time), as an accepted row's msg_time:
  // the message is begun on the fold stream (its anchor, its sender's state) and the stream rolled back after the decode, so the row
  // advances nothing; the decode's counters are dropped (a message_* row counts no time item).
  // frugal: ISS-357  control_id and hl7_type are text items of the parsed message (none of a message that did not parse: empty_)
  void put_message(RecordBatch& b, std::string_view msg, std::int64_t source_offset, SessionErr code, bool parsed) {
    fx_ = {};
    if (parsed) {
      const Separators& sp = msg_.separators();
      const std::string_view t7 = msg_.field(0, 7);
      const std::string_view s = nul(comp(t7.substr(0, t7.find(sp.rep)), 1, sp.comp));
      if (!s.empty()) {
        const TimeResolver::Mark mk = tres_.mark();
        tres_.begin_message(msg_);
        hx_->begin(msg_);
        const std::optional<TimeValue> v = hx_->decode_time(msg_, 0, 7, s, hrep_);
        tres_.rollback(mk);
        std::fill(std::begin(hrep_.time), std::end(hrep_.time), 0);
        if (v) fx_.err_time = v->utc_ns;
      }
    }
    fx_.code = session_err_name(code);
    fx_.truncated = error_text(msg, static_cast<std::size_t>(prof_->error_text_max_bytes), err_text_);
    fx_.text = err_text_;
    store_fixed(b, parsed ? msg_ : empty_, hnone_, 0, source_offset, parsed, false);   // a reject: MSH may repeat
  }

  // frugal: ISS-234  the waveform period OBX value through the router: OBX-5 component 1 (first repetition) decoded by the first numeric
  // engine of the OBX-2 plan (ISS-353: NM, SI, IS, ...); a plan with none, or a token that does not parse, is counted bad. Counted into numbers.*.
  std::optional<float> period_value(ParsePlanExtractor& ex, std::size_t seg, const ObxRow& cur, const KindSpec& kind) {   // frugal: ISS-410
    const Message& m = msg_;
    const Separators& sp = m.separators();
    const std::string_view t = comp(first_rep(cur.rep, cur.field(5)), 1, sp.comp);
    if (t.empty()) {
      ++rep_.numbers.empty;
      return std::nullopt;
    }
    // NM (the f32 plan, the common case) is decoded here as before; any other numeric engine (SI, IS, ...) by ParsePlanExtractor::decode_number.
    // frugal: ISS-353  (this f32 body stays inline in this TU: without it the inlining of group()/Row shifts and costs ~1.5% instructions)
    const ParsePlanRef& p = ex.plan(m, seg, 5);
    bool f32 = false;
    for (unsigned k = 0; k < p.n && !f32; ++k) f32 = p.e[k].engine == static_cast<std::uint8_t>(EngineId::f32);
    float v = 0;
    ValueCount c;
    if (f32) {
      c = F32().decode(t, sp, &v, 1);
      if (c.parsed != 1) {
        ++rep_.numbers.bad;
        return std::nullopt;
      }
    } else {
      const std::optional<double> d = ex.decode_number(m, seg, 5, t, c);
      if (!d) {
        ++rep_.numbers.bad;
        return std::nullopt;
      }
      v = static_cast<float>(*d);
    }
    rep_.numbers.parsed += 1;
    rep_.numbers.rounded += c.rounded;
    if (c.too_wide) ++rep_.numbers.too_wide, note_too_wide(cur.field(5));
    // unit: OBX-6 component 1, else 2 (coded form ^ms^UCUM); empty: the kind's sample_period.unit (default ms)
    const std::string_view f6 = first_rep(cur.rep, cur.field(6));
    std::string u(comp(f6, 1, sp.comp));
    if (u.empty()) u = std::string(comp(f6, 2, sp.comp));
    for (char& ch : u) ch = static_cast<char>(ch >= 'A' && ch <= 'Z' ? ch + ('a' - 'A') : ch);   // frugal: ISS-420  ASCII only, locale-free
    // frugal: ISS-410  the unit table (Site::period_units: UCUM defaults plus the site's); an empty OBX-6 takes the kind's unit
    if (u.empty()) u = kind.sample_period_unit;
    double ms = -1;
    if (const auto it = prof_->period_units.find(u); it != prof_->period_units.end()) {
      const PeriodUnit& pu = it->second;
      if (!pu.frequency) ms = static_cast<double>(v) * pu.mul / pu.div;
      else if (v > 0) ms = pu.mul / static_cast<double>(v);
    }
    if (ms > 0 && std::isfinite(ms)) return static_cast<float>(ms);
    count(SessionErr::period_unit);
    return std::nullopt;
  }

  // The row OBX of one OBR into rows_: every OBX of a per_obx kind; waveform: the sample OBX, the period OBX
  // applying to the samples since the previous period OBX (ISS-143), skipped_obx / no_period counted.
  // vend (non-null with pat): the message's vendor, whose OBX patient codes fill pat.
  void walk(const Obr& ob, ObxPat* pat, const Vendor* vend, ParsePlanExtractor& ex) {
    const Message& m = msg_;
    const KindSpec& k = *ob.spec;
    const bool wave = k.rows == KindSpec::Rows::per_sample_obx;
    std::vector<ObxRow>& rows = rows_;
    std::size_t pending = rows.size();
    for (std::size_t j = ob.at + 1; j < ob.end; ++j) {
      if (tags_[j] != kObx) continue;
      if (!wave) {
        ObxRow& x = rows.emplace_back();
        x.at = j;
        x.rep = m.has_rep(j);
        x.fc = m.fields(j);
        if (vend) obx_code(x, *vend, *pat);
        continue;
      }
      ObxRow cur;  // per OBX: nothing carries across iterations (the period lives in pending/rows[i].period)
      cur.at = j;
      cur.rep = m.has_rep(j);
      cur.fc = m.fields(j);
      if (vend) obx_code(cur, *vend, *pat);
      const std::string_view f3 = first_rep(cur.rep, cur.field(3));
      const std::uint32_t i3 = k.sample_period_contains.empty() || f3.empty() ? kObx3None
                               : cur.e3 != kObx3Unset                          ? cur.e3
                                                                               : (cur.e3 = obx3(f3));
      const Obx3* r3 = i3 == kObx3None ? nullptr : &obx3_[i3];
      if (r3 && r3->ok && r3->name.find(k.sample_period_contains) != std::string_view::npos) {
        const std::optional<float> pv = period_value(ex, j, cur, k);
        for (std::size_t i = pending; i < rows.size(); ++i) rows[i].period = pv;
        pending = rows.size();
        continue;
      }
      if (k.sample_value_type.empty() || cur.field(2) == k.sample_value_type) rows.push_back(cur);   // frugal: ISS-354  OBX-2 whole, as the OBX-5 router reads it
      else count(SessionErr::skipped_obx);
    }
    if (wave && pending < rows.size()) count(SessionErr::no_period, rows.size() - pending);
  }

  // frugal: ISS-234  the rows of consecutive OBRs [first, last) of one bed kind: the walk, then the site values in the fold
  // order (per OBR: OBR-7, OBR-8, its rows' OBX-14) with the recipe memos, then one store_rows over the row list (message
  // items once, OBR items once per OBR, OBX items per row; fill items from fill()).
  std::size_t group(const Obr* first, const Obr* last, const Header& h, int& seq, ObxPat* pat) {
    const Message& m = msg_;
    const Separators& sp = m.separators();
    const KindSpec& k = *first->spec;
    RecordBatch& b = *outs_[first->bed];
    note_rows(b);   // frugal: ISS-465
    Bind& bd = bind_[static_cast<std::size_t>(b.kind())];
    ParsePlanExtractor& ex = *bd.ex;
    const Table* ct = k.channel_type_table != kNone ? &prof_->tables[k.channel_type_table] : nullptr;
    const bool wave = k.rows == KindSpec::Rows::per_sample_obx;
    const bool alarm = b.kind() == HL7C_RECORD_ALARM;
    if (wave) ex.begin(m);  // the period OBX's plan() below
    std::vector<ObxRow>& rows = rows_;
    rows.clear();
    obr_rows_.clear();
    const std::size_t nobr = static_cast<std::size_t>(last - first);
    // frugal: ISS-444  every OBR is scanned for the vendor patient codes; the row's OBR-7 is that of the OBR whose OBX gave the
    // first code (pat_oi; nobr: none in this group)
    std::size_t pat_oi = nobr;
    const Vendor* const vend = pat && obx3_set_ != kNone ? res_.vendor_for(m) : nullptr;
    for (const Obr* ob = first; ob != last; ++ob) {
      obr_rows_.push_back(rows.size());
      const bool had = pat && pat->found;
      walk(*ob, vend ? pat : nullptr, vend, ex);
      if (pat && !had && pat->found) pat_oi = static_cast<std::size_t>(ob - first);
    }
    obr_rows_.push_back(rows.size());
    const std::size_t total = rows.size();
    auto channel_type = [&](std::string_view name) {
      const std::vector<std::string>* row = ct->find(name);
      return row && !row->empty() ? std::string_view((*row)[0]) : std::string_view(k.channel_type_default);
    };
    cur_ = &bd;
    curb_ = &b;
    curh_ = &h;
    curm_ = &m;
    ParsePlanExtractor::RowMeta meta;   // frugal: ISS-275  the extractor writes seq, obx_seg and the source offset / length
    meta.ordinal = seq;
    meta.offset = h.offset;
    meta.length = len32_;   // frugal: ISS-284  clamped by set_length
    ex.set_trusted_text(true);   // frugal: ISS-413
    refs_.clear();
    bool pat_row = false;   // visit_to_bed's OBR-7 is the obr_start of pat_oi's first stored row
    std::size_t pat_ref = 0;   // frugal: ISS-444  that row's index in refs_
    // frugal: ISS-234  the rows so far in one store_rows call (its OBR-7 / OBR-8 / OBX-14 through the dt engine, in segment order)
    const auto flush = [&] {
      if (refs_.empty()) return;
      const std::size_t r0 = static_cast<std::size_t>(b.rows());
      xrep_ = {};
      const std::span<const ParsePlanExtractor::RowRef> rr(refs_);
      ex.store_rows(m, b, bd.sb, rr, xrep_, static_cast<std::size_t>(rep_.messages - 1), sfill_, meta);
      meta.ordinal += static_cast<std::int32_t>(refs_.size());
      rep_.numbers.add(xrep_.values);
      rep_.bad_utf8 += xrep_.bad_utf8;   // frugal: ISS-321
      if (xrep_.undecoded_type[0] | xrep_.undecoded_type[1]) merge_undecoded_type(xrep_);   // frugal: ISS-570
      if (xrep_.first_too_wide.seen()) rep_.first_too_wide.note(xrep_.first_too_wide.index, xrep_.first_too_wide.pos);
      merge_time(xrep_);
      refs_.clear();
      if (pat_row) {
        pat->obr_time.ns = bd.obr7 != kNoCol ? ts_at(b.column(bd.obr7), r0 + pat_ref) : std::nullopt;
        pat_row = false;
      }
    };
    for (std::size_t oi = 0; oi < nobr; ++oi) {
      const std::size_t obr = first[oi].at;
      const bool robr = m.has_rep(obr);
      (void)first_rep(robr, m.field(obr, 21));  // errors.shape of src (OBR-21[1])
      (void)first_rep(robr, m.field(obr, 4));   // errors.shape of service_code (OBR-4.1)
      const std::string_view o8 = m.field(obr, 8);
      const bool end8 = !nul(comp(robr ? o8.substr(0, o8.find(sp.rep)) : o8, 1, sp.comp)).empty();   // else OBR-8 is OBR-7 (ISS-143 W11)
      if (obr_rows_[oi] == obr_rows_[oi + 1]) {   // no row: its times are decoded here, in the fold order
        flush();
        const Tm st = dtime(obr, 7);
        if (end8) (void)dtime(obr, 8);
        if (oi == pat_oi) pat->obr_time = st;
        continue;
      }
      shape(robr, m.field(obr, 7));
      if (end8) shape(robr, o8);
      if (oi == pat_oi) pat_row = true, pat_ref = refs_.size();
      for (std::size_t r = obr_rows_[oi]; r < obr_rows_[oi + 1]; ++r) {
        ObxRow& x = rows[r];
        (void)first_rep(x.rep, x.field(2));  // errors.shape of value_type (OBX-2[1])
        const std::string_view f3 = nul(first_rep(x.rep, x.field(3)));
        Obx3* e = nullptr;
        if (f3.empty()) {
          count(SessionErr::empty_channel);
        } else if (const std::uint32_t ei = x.e3 != kObx3Unset ? x.e3 : (x.e3 = obx3(f3)); ei != kObx3None) {
          e = &obx3_[ei];
          if (!e->ok) count(SessionErr::recipe);
        }
        const std::string_view name = e && e->ok ? std::string_view(e->name) : std::string_view();
        x.chan = e && e->ok ? static_cast<std::uint32_t>(e - obx3_.data()) : kObx3None;
        x.has_ct = ct != nullptr;
        if (ct) {
          if (e && e->ct_kind != &k) {
            e->ct = channel_type(name);
            e->ct_kind = &k;
          }
          x.ct = e ? e->ct : channel_type(name);
        }
        shape(x.rep, x.field(14));
        if (!alarm && x.field(5).empty()) ++rep_.numbers.empty;  // an absent OBX-5 (the extractor sees no field)
        at_[x.at] = static_cast<std::uint32_t>(r);
        refs_.push_back({x.at, obr});
      }
    }
    flush();
    seq += static_cast<int>(total);
    return total;
  }

  // frugal: ISS-234  ScopeFill: one value per column of a fill item for its scope instance (seg: the row OBX, the OBR, or none)
  static void text(RecordBatch& b, std::size_t c, std::string_view v, bool trusted) {
    if (nul(v).empty()) b.append_null(c);
    else if (trusted) b.append_bytes_trusted(c, v);
    else b.append_bytes(c, v);
  }
  // frugal: ISS-234  a message cell: its value for all n rows of the store call at once (ParsePlanExtractor::fill_rows)
  // frugal: ISS-306  derived header text: invalid UTF-8 is null, not thrown
  // frugal: ISS-321  and counted in bad: one per cell (n)
  [[gnu::noinline]] static void text_n(RecordBatch& b, std::size_t c, std::string_view v, std::size_t n, std::uint64_t& bad) {  // noinline: fill stays a tail call
    if (nul(v).empty()) return b.append_null_repeat(c, n);
    if (!short_ascii(v) && !valid_utf8(v)) return bad += n, b.append_null_repeat(c, n);   // frugal: ISS-564
    b.append_bytes_repeat_trusted(c, v, n);
  }
  static void int_n(RecordBatch& b, std::size_t c, const std::optional<std::int64_t>& v, std::size_t n) {
    if (v) b.append_int_repeat(c, *v, n);
    else b.append_null_repeat(c, n);
  }
  // frugal: ISS-357  the cells of a FixedVals row (one row: fill_rows() is 1). derived: site text (a recipe output, site text):
  // frugal: ISS-322  invalid UTF-8 is null, not thrown
  // frugal: ISS-321  and counted bad_utf8; "" and `""` are null in a nullable column, kept in a non-nullable one (ISS-144, O-8)
  void derived(RecordBatch& b, std::size_t c, std::string_view v) {
    const bool ok = short_ascii(v) || valid_utf8(v);   // frugal: ISS-564  "" is ASCII
    if (!ok) ++rep_.bad_utf8, v = {};
    if (nul(v).empty() && b.column(c).desc.nullable) b.append_null(c);
    else b.append_bytes_trusted(c, v);
  }
  void slice(RecordBatch& b, std::size_t c, std::string_view v) const {   // a slice of the message (an OBX code value, event_code)
    if (nul(v).empty() && b.column(c).desc.nullable) b.append_null(c);
    else b.append_bytes_trusted(c, v);   // frugal: ISS-413
  }
  void pat_text(RecordBatch& b, std::size_t c, std::string_view v) {
    if (fx_.pat_slice) slice(b, c, v);
    else derived(b, c, v);
  }
  static std::optional<std::int64_t> tz(const Tm& t) { return t.off ? std::optional<std::int64_t>(*t.off) : std::nullopt; }

  // frugal: ISS-442  numeric_sample notes: NTE-3 W of each NTE right after the row OBX (its children, ParsePlanExtractor::
  // child_segment_tag) that has text, joined by '\n'; null when none. Message slices: trusted like the other row text (ISS-413).
  [[gnu::noinline]] void notes(RecordBatch& b, std::size_t c, std::size_t seg) {
    static constexpr std::uint32_t kChild = ParsePlanExtractor::child_segment_tag(kObx);
    const Message& m = *curm_;
    std::string_view first;
    std::size_t k = 0;
    for (std::size_t s = seg + 1; seg != ParsePlanExtractor::kNoSegment && s < m.segment_count() && m.tag(s) == kChild; ++s) {
      const std::string_view t = nul(m.field(s, 3));
      if (t.empty()) continue;
      if (k++ == 0) {
        first = t;
        continue;
      }
      if (k == 2) notes_.assign(first);
      notes_ += '\n';
      notes_ += t;
    }
    slice(b, c, k > 1 ? std::string_view(notes_) : first);
  }

  void fill(std::size_t item, std::size_t seg) {
    RecordBatch& b = *curb_;
    const std::size_t c = cur_->sb.items[item].col;
    const Header& h = *curh_;
    const std::size_t n = cur_->ex->fill_rows();
    switch (cur_->what[item]) {
      case Fill::channel: {
        const ObxRow& x = rows_[at_[seg]];
        if (x.chan == kObx3None) return b.append_null(c);
        const Obx3& e = obx3_[x.chan];
        // ISS-163: validated once at cache insert; frugal: ISS-306  an invalid name is null, not thrown; ISS-321 counted
        if (!e.name_utf8 && !e.name.empty()) ++rep_.bad_utf8;   // !ok: no name, nothing to count
        return text(b, c, e.name_utf8 ? std::string_view(e.name) : std::string_view(), true);
      }
      case Fill::channel_type: {
        const ObxRow& x = rows_[at_[seg]];
        if (x.has_ct) text(b, c, x.ct, true);  // site text: UTF-8 checked at load
        else b.append_null(c);
        return;
      }
      case Fill::period: {
        const std::optional<float>& p = rows_[at_[seg]].period;
        if (p) b.append_f32(c, *p);
        else b.append_null(c);
        return;
      }
      case Fill::notes:   // frugal: ISS-442  no NTE after the OBX (the common case): null without the call
        if (seg + 1 >= curm_->segment_count() || curm_->tag(seg + 1) != ParsePlanExtractor::child_segment_tag(kObx)) return b.append_null(c);
        return notes(b, c, seg);
      case Fill::msg_time: return int_n(b, c, h.msh_time.ns, n);
      case Fill::msg_tz: return int_n(b, c, h.msh_time.off ? std::optional<std::int64_t>(*h.msh_time.off) : std::nullopt, n);
      case Fill::hospital: return text_n(b, c, h.hospital, n, rep_.bad_utf8);
      case Fill::bed_unit: return text_n(b, c, h.unit, n, rep_.bad_utf8);
      case Fill::bed_id: return text_n(b, c, h.bed, n, rep_.bad_utf8);
      default: break;
    }
    b.append_null_repeat(c, n);
  }

  // frugal: ISS-357  one derived cell of an adt_event / visit_to_bed / message_* row (FixedVals; h: the message header)
  static void int1(RecordBatch& b, std::size_t c, const std::optional<std::int64_t>& v) {   // one cell: no repeat machinery
    if (v) b.append_int(c, *v);
    else b.append_null(c);
  }
  void fixed_cell(RecordBatch& b, std::size_t c, Fill w, const Header& h) {
    switch (w) {
      case Fill::msg_time: return int1(b, c, h.msh_time.ns);
      case Fill::msg_tz: return int1(b, c, tz(h.msh_time));
      case Fill::hospital: return derived(b, c, h.hospital);
      case Fill::bed_unit: return derived(b, c, h.unit);
      case Fill::bed_id: return derived(b, c, h.bed);
      case Fill::event_code: return slice(b, c, fx_.event_code);
      case Fill::event_time: return int1(b, c, fx_.event.ns);
      case Fill::event_tz: return int1(b, c, tz(fx_.event));
      case Fill::patient_id: return derived(b, c, fx_.patient_id);   // frugal: ISS-476  visit_to_bed: the surviving id (ADT state)
      case Fill::visit_id: return derived(b, c, fx_.visit_id);
      case Fill::given: return pat_text(b, c, fx_.given);
      case Fill::family: return pat_text(b, c, fx_.family);
      case Fill::middle: return pat_text(b, c, fx_.middle);
      case Fill::visit18: return derived(b, c, fx_.visit18);
      case Fill::prior_hospital: return derived(b, c, fx_.prior[0]);
      case Fill::prior_unit: return derived(b, c, fx_.prior[1]);
      case Fill::prior_bed: return derived(b, c, fx_.prior[2]);
      case Fill::time: return int1(b, c, fx_.time.ns);
      case Fill::source: return b.append_u8(c, fx_.source);
      case Fill::pid_pid: return derived(b, c, fx_.pid_pid);
      case Fill::pid_obx: return slice(b, c, fx_.pid_obx);
      case Fill::code: return slice(b, c, fx_.code);   // frugal: ISS-564  session_err_name: fixed ASCII
      case Fill::text: return derived(b, c, fx_.text);
      case Fill::truncated: return b.append_int(c, fx_.truncated ? 1 : 0);
      case Fill::err_time: return int1(b, c, fx_.err_time);
      case Fill::kind: return slice(b, c, fx_.kind);   // frugal: ISS-445  the site kind name; ISS-564: site text (UTF-8 checked at load)
      case Fill::mrg_pid: return derived(b, c, fx_.mrg_pid);   // frugal: ISS-475
      case Fill::evn_seq: return b.append_int(c, fx_.evn_seq);
      case Fill::change: return b.append_u8(c, fx_.change);   // frugal: ISS-476
      case Fill::prior_pid: return derived(b, c, fx_.prior_pid);
      case Fill::prior_bed_raw: return derived(b, c, fx_.prior_bed_raw);
      case Fill::start_time: return int1(b, c, fx_.start_time);   // frugal: ISS-508
      case Fill::prior_visit: return derived(b, c, fx_.prior_visit);   // frugal: ISS-510
      default: return b.append_null(c);
    }
  }

  // frugal: ISS-267  a message that leaves add() by an exception (after begin_message) rolls the fold stream back: anchor, sender,
  // statistics as before the call
  // frugal: ISS-415  the returned reference is out_: valid until the next add()
  // frugal: ISS-465  the marks of a message's start: empty logs and a copy of the report counters other than rows (no batch copy)
  void mark() {
    bmarks_.clear(), log_.clear();
    state_.mark();   // frugal: ISS-476  the ADT state's undo log
    v2b_seq_ = 0;
    RepMark& m = rmark_;
    m.messages = rep_.messages, m.bad_utf8 = rep_.bad_utf8, m.errors = rep_.errors, m.numbers = rep_.numbers;
    m.first_too_wide = rep_.first_too_wide, m.visit_to_bed = rep_.visit_to_bed;
    for (std::size_t i = 0; i < kFoldN; ++i) m.fold[i] = rep_.time[static_cast<std::size_t>(TimeCounter::fold_out_of_order) + i];   // frugal: ISS-499
  }
  // frugal: ISS-465  back to the marks: every output written cut to its row count at the start (open runs dropped), the counters restored
  [[gnu::cold, gnu::noinline]] void roll_back() noexcept {
    for (std::size_t i = bmarks_.n; i-- > 0;) bmarks_.v[i].b->truncate_rows(bmarks_.v[i].rows);   // the earliest mark last
    for (std::size_t i = log_.n; i-- > 0;) {
      const Undo& u = log_.v[i];
      *u.cell -= u.n;
      if (u.touched) *u.touched = u.was;
    }
    bmarks_.clear(), log_.clear();
    state_.roll_back();   // frugal: ISS-476
    const RepMark& m = rmark_;
    rep_.messages = m.messages, rep_.bad_utf8 = m.bad_utf8, rep_.errors = m.errors, rep_.numbers = m.numbers;
    rep_.first_too_wide = m.first_too_wide, rep_.visit_to_bed = m.visit_to_bed;
    for (std::size_t i = 0; i < kFoldN; ++i) rep_.time[static_cast<std::size_t>(TimeCounter::fold_out_of_order) + i] = m.fold[i];   // frugal: ISS-499
    // frugal: ISS-570  the message's ED / RP counts went with errors.ed_value / rp_value
    out_.warn[static_cast<std::size_t>(WarnKind::ed_value)] = out_.warn[static_cast<std::size_t>(WarnKind::rp_value)] = 0;
  }
  // frugal: ISS-465  ... and the rows and counters the message added (closed rows of any output, report counters) as at its start;
  // the exception then goes to the caller as before
  Outcome& add(std::string_view msg, std::int64_t source_offset) {
    const TimeResolver::Mark mk = tres_.mark();
    const WarnSnap snap = WarnSnap::of(rep_);  // frugal: ISS-242
    mark();
    Outcome& o = out_;
    o.kind.clear(), o.control_id.clear(), o.err = SessionErr::ok, o.rows = 0, o.visit_to_bed = 0, o.warn = {};
    try {
      add_impl(msg, source_offset);
      // frugal: ISS-269  the message's end (a reject: nothing); frugal: ISS-499  inside the try: a throwing debug sink rolls the message back
      tres_.take_counts(rep_.time.data(), static_cast<std::size_t>(rep_.messages - 1));
      state_.commit();   // frugal: ISS-504  the message's end: after its last step that may throw
      note_position(source_offset);
    } catch (...) {
      tres_.rollback(mk);
      roll_back();
      if (!chain_limit_caught()) throw;
      reject_chain_limit(msg, source_offset);   // frugal: ISS-523  a counted reject, not an exception to the caller
    }
    gauges();
    snap.diff(rep_, o.err, o.warn, o.visit_to_bed);  // frugal: ISS-242 ISS-294
    if (store_) [[unlikely]] after_commit();   // frugal: REQ-084  outside the try: the message is committed
    return o;
  }
  // frugal: REQ-084
  // frugal: DES-059  after a committed message: a writer sends the groups its merges left (put_merge), every role its closed-stay
  // rows (put_closed, carrying the commit sequence), then the checkpoint when this commit reaches checkpoint_every. A throw goes to the caller of add
  // with the message committed (its rows stay); the calls not sent are dropped (the next checkpoint carries the groups), and a
  // checkpoint that was due is tried again at the next commit.
  [[gnu::cold, gnu::noinline]] void after_commit() {
    if (store_->committed(state_, pos_.seq)) checkpoint();
  }
  [[gnu::cold, gnu::noinline]] void checkpoint() { store_->save(state_, tres_, position()); }   // frugal: ISS-551  with the fold stream
  // frugal: REQ-084  the committed message's offset, MSH-10 and MSH-7: the resume position a checkpoint carries. A short MSH-10
  // (under 16 bytes, the usual case) is one 16-byte copy into pcid_: std::string keeps at least 16 readable bytes at data() (its
  // local buffer, or a heap buffer of capacity over 15); a longer one goes to pos_.control_id. position() puts it together.
  void note_position(std::int64_t source_offset) {
    ++pos_.seq;   // frugal: REQ-084  the feed's commit sequence (the closed-stay rows this message sends carry it)
    pos_.source_offset = source_offset;
    pos_.msh_time_ns = state_.msg_time();
    const std::string& c = out_.control_id;
    if (c.size() < pcid_.size()) [[likely]] {
      std::memcpy(pcid_.data(), c.data(), pcid_.size());
      pcid_n_ = static_cast<std::uint8_t>(c.size());
    } else {
      long_position(c);
    }
  }
  [[gnu::cold, gnu::noinline]] void long_position(const std::string& c) {
    pos_.control_id.assign(c);
    pcid_n_ = kPcidLong;
  }
  AdtSnapshot::Position position() const {
    AdtSnapshot::Position p = pos_;
    if (pcid_n_ != kPcidLong) p.control_id.assign(pcid_.data(), pcid_n_);
    return p;
  }
  void gauges() {   // frugal: ISS-476  the ADT state gauges of the report
    rep_.adt_placements = state_.placements();   // frugal: ISS-531  adt_state.placements
    rep_.adt_aliases = state_.aliases();
    rep_.adt_beds = state_.beds();   // frugal: ISS-524
    rep_.adt_evictions = state_.evictions(), rep_.adt_reloads = state_.reloads();   // frugal: ISS-552
  }
  // frugal: ISS-523  inside a catch: the exception being handled is AdtChainLimit (a cold test, so add() has one handler, as before)
  [[gnu::cold, gnu::noinline]] static bool chain_limit_caught() {
    try {
      throw;
    } catch (const detail::AdtChainLimit&) {
      return true;
    } catch (...) {
      return false;
    }
  }
  // frugal: ISS-523  a message the ADT state refused (a hash chain past the probe bound), already rolled back: a counted reject with
  // one message_error row, under fresh marks (a throw here rolls back that row too)
  [[gnu::cold, gnu::noinline]] void reject_chain_limit(std::string_view msg, std::int64_t source_offset) {
    mark();
    Outcome& o = out_;
    try {
      ++rep_.messages;
      set_length(msg.size());
      o.err = SessionErr::adt_chain_limit, o.rows = 0;
      count(o.err);
      put_message(fixed_out(kOutError), msg, source_offset, o.err, true);
      state_.commit();
      note_position(source_offset);
    } catch (...) {
      roll_back();
      throw;
    }
  }
  // frugal: ISS-397  a message over SessionOptions::max_message_bytes: a counted reject before any parse (a cold path, kept out of add_impl)
  [[gnu::noinline]] Outcome& reject_too_large(std::string_view msg, std::int64_t source_offset) {
    Outcome& o = out_;
    o.err = SessionErr::too_large;
    count(o.err);
    put_message(fixed_out(kOutError), msg, source_offset, o.err, false);
    return o;
  }
  Outcome& add_impl(std::string_view msg, std::int64_t source_offset) {
    Outcome& o = out_;
    ++rep_.messages;
    set_length(msg.size());   // frugal: ISS-284
    // frugal: ISS-234  a rejected message does not advance the fold stream: every reject below comes before begin_message (ISS-267)
    // and header(), the first time decode (nothing to restore)
    auto reject = [&](SessionErr e) -> Outcome& {
      o.err = e;
      count(e);
      put_message(fixed_out(kOutError), msg, source_offset, e, e != SessionErr::utf8 && e != SessionErr::parse);
      return o;
    };
    if (opt_.max_message_bytes && msg.size() > opt_.max_message_bytes) [[unlikely]] return reject_too_large(msg, source_offset);   // frugal: ISS-397
    if (!valid_utf8(msg)) return reject(SessionErr::utf8);
    if (!parse(msg, msg_).ok() || msg_.segment_count() == 0 || !msg_.is_segment(0, kMsh)) return reject(SessionErr::parse);
    const Message& m = msg_;
    {
      const Separators& s = m.separators();
      const bool sep = s.comp != obx3_comp_;
      if (sep || obx3_.size() >= memo_n_) obx3_clear();
      if (sep) disp_.clear();
      obx3_comp_ = s.comp;
    }
    Header h;
    std::size_t first_obr = kNoCol;
    std::uint64_t extra = 0;   // frugal: ISS-439  MSH, PID, PV1, EVN after the first of its tag (a bed message's duplicate_segment)
    std::uint64_t mshx = 0;    // frugal: ISS-478  MSH after the first (an ADT message's duplicate_segment)
    bool obx_early = false;
    const std::size_t nseg = m.segment_count();
    // frugal: ISS-234  grow only (entries [0, nseg) are written before read); each array checked on its own: a failed at_ grow
    // after tags_ grew must not leave at_ short for the next message (ASan 2026-11-24, heap overflow at group())
    if (tags_.size() < nseg) tags_.resize(nseg);
    if (at_.size() < nseg) at_.resize(nseg);
    tags_[0] = kMsh;
    std::fill(disp_first_.begin(), disp_first_.end(), kUnresolved);
    for (std::size_t i = 1; i < nseg; ++i) {
      const std::uint32_t t = tags_[i] = m.exact_tag(i);
      if (t == kMsh) {
        if (reject_on(Reject::multiple_msh)) return reject(SessionErr::multiple_msh);   // frugal: DES-056
        h.dup = true;
        ++extra, ++mshx;
      } else if (t == kPid) {
        if (h.pid == kNoCol) h.pid = i;
        else h.dup = true, ++extra;
      } else if (t == kPv1) {
        if (h.pv1 == kNoCol) h.pv1 = i;
        else h.dup = true, ++extra;
      } else if (t == kEvn) {
        if (h.evn == kNoCol) h.evn = i;
        else h.dup = true, ++extra;
      } else if (t == kObr) {
        if (first_obr == kNoCol) first_obr = i;
      } else if (t == kObx && first_obr == kNoCol) {
        obx_early = true;
      }
    }
    const Disp md = dispatch(nseg);
    const std::string_view mkind = md.kind;
    const KindSpec* mspec = md.spec;
    const bool adt = mspec && mspec->family == KindSpec::Family::adt;
    if (adt && h.pid == kNoCol && reject_on(Reject::missing_pid)) return reject(SessionErr::missing_pid);   // frugal: DES-056
    {
      const std::string_view c = m.field(0, 10);
      o.control_id.assign(m.has_rep(0) ? c.substr(0, c.find(m.separators().rep)) : c);
    }
    std::vector<Obr>& obrs = obrs_;
    obrs.clear();
    bool unrouted = false;
    if (!adt) {
      if (first_obr == kNoCol) {
        const bool delayed = mspec && mspec->family == KindSpec::Family::patient;
        count(delayed ? SessionErr::delayed_kind : SessionErr::unknown_kind);
        unrouted = !delayed;
      }
      for (std::size_t i = first_obr; first_obr != kNoCol && i < nseg; ++i) {
        if (tags_[i] != kObr) continue;
        std::size_t end = i + 1;
        while (end < nseg && tags_[end] != kObr) ++end;
        const KindSpec* k = dispatch(i).spec;
        if (!k || k->family == KindSpec::Family::adt) {
          count(SessionErr::unknown_kind);
          unrouted = true;
        } else if (k->family == KindSpec::Family::patient) {
          count(SessionErr::delayed_kind);
        } else if (const auto it = std::find(bed_specs_.begin(), bed_specs_.end(), k); it != bed_specs_.end()) {
          obrs.push_back({i, end, k, static_cast<std::size_t>(it - bed_specs_.begin())});
        }
        i = end - 1;
      }
    }
    o.kind.assign(adt || obrs.empty() ? mkind : std::string_view(obrs[0].spec->name));
    if (unrouted) put_message(fixed_out(kOutUnrouted), msg, source_offset, SessionErr::unknown_kind, true);
    const bool want_adt = adt && (opt_.adt || (opt_.visit_to_bed && mspec->map_header));
    tres_.begin_message(m);   // frugal: ISS-267  after the last reject: every accepted message advances its sender
    if (!want_adt && obrs.empty()) return o;
    if (obx_early) count(SessionErr::obx_before_obr);
    if (adt) return adt_message(h, mspec, nseg, mshx, source_offset);
    if (h.pv1 == kNoCol) count(SessionErr::missing_segment);
    header(h);
    h.offset = source_offset;

    if (extra) count(SessionErr::duplicate_segment, extra);   // frugal: ISS-439
    ObxPat pat;
    bool header_obs = false;
    int seq = 0;
    for (std::size_t g = 0; g < obrs.size();) {
      std::size_t e = g + 1;
      while (e < obrs.size() && obrs[e].bed == obrs[g].bed) ++e;
      const KindSpec& spec = *obrs[g].spec;
      const bool scan = spec.map_obx_codes;   // frugal: ISS-444  every obx_codes group (the first value per role wins)
      header_obs = header_obs || spec.map_header;
      const std::size_t n = group(obrs.data() + g, obrs.data() + e, h, seq, scan ? &pat : nullptr);
      o.rows += n;
      add_rows(spec, n);
      g = e;
    }
    if (opt_.visit_to_bed) {
      const std::string_view pid_id = h.pid != kNoCol ? nul(h.mrn) : std::string_view();
      const std::string_view obx_id = pat.mrn ? nul(*pat.mrn) : std::string_view();
      const bool by_pid = header_obs && !pid_id.empty();
      if (header_obs) {
        if (by_pid) put_v2b(h, V2bSource::pid, nullptr, pat, h.msh_time);
        else ++rep_.visit_to_bed.dropped_no_pid;
      }
      if (pat.found) {
        if (obx_id.empty()) {
          ++rep_.visit_to_bed.dropped_no_pid;
        } else if (by_pid) {   // frugal: ISS-513  G9: the OBX id names the PID observation's patient (its row's patient_id_obx): one
          SessionReport::V2b& c = rep_.visit_to_bed;   // placement, not a second one in the same bed
          ++c.obs, ++c.unchanged;
          if (!pat.obr_time.ns) ++c.null_time;
        } else {
          put_v2b(h, V2bSource::obx, &pat, pat, pat.obr_time);
        }
      }
      if (!pid_id.empty() && !obx_id.empty() && pid_id != obx_id) ++rep_.visit_to_bed.pid_conflict;
    }
    return o;
  }
};

void ParsePlanExtractor::SiteLayerDelete::operator()(SiteLayer* s) const noexcept { delete s; }

// frugal: ISS-514  test access: a site extractor's ADT state
const detail::AdtState& detail::adt_state_of(const ParsePlanExtractor& x) { return x.site_->state_; }

// frugal: ISS-356  the site facade (Session's calls)
void ParsePlanExtractor::open_site(std::shared_ptr<const Site> profile, SessionOptions opt) {
  site_.reset(new SiteLayer(std::move(profile), std::move(opt)));
}
// frugal: ISS-356  one message into the caller's batches (O5): site_bed_specs() order, then SessionOutputs::fixed() order
const SessionOutcome& ParsePlanExtractor::store_outputs(std::string_view msg, std::int64_t source_offset, std::span<RecordBatch* const> outputs) {
  SiteLayer& s = *site_;
  if (outputs.size() != s.bed_specs_.size() + kSessionFixedOutputs) throw std::invalid_argument("site: wrong output batch count");
  s.outs_ = outputs;
  return s.add(msg, source_offset);
}
const std::vector<std::string>& ParsePlanExtractor::site_bed_names() const {
  assert(site_);   // frugal: ISS-539
  return site_->bed_names_;
}
const std::vector<const KindSpec*>& ParsePlanExtractor::site_bed_specs() const {
  assert(site_);   // frugal: ISS-539
  return site_->bed_specs_;
}
const SessionReport& ParsePlanExtractor::site_report() const {
  assert(site_);   // frugal: ISS-539
  return site_->rep_;
}
void ParsePlanExtractor::reset_site_report() {
  site_->rep_ = {};
  site_->rep_.init_kinds(site_->prof_->kinds.size());
  site_->gauges();   // frugal: ISS-476  gauges, not counters: the state is kept
}
// frugal: ISS-476  ISS-479  a new ADT state (3.4): the maps are cleared; take, reset_stream and reset_report keep them
void ParsePlanExtractor::reset_adt_state() {
  if (!site_) return;   // frugal: ISS-535  no site: nothing to reset
  site_->state_.clear();
  site_->gauges();
}
// frugal: REQ-084
// frugal: DES-059  the ADT state and the resume position as plain data, and back (AdtState::export_snapshot / import_snapshot).
// These and the store hooks below are cold: they leave the unit's inlining budget to the per-message paths.
[[gnu::cold]] void ParsePlanExtractor::adt_export(AdtSnapshot& out) const {
  if (!site_) {   // no site: no state
    out = AdtSnapshot{};
    return;
  }
  site_->state_.export_snapshot(out);
  out.position = site_->position();
  site_->tres_.export_state(out.time);   // frugal: ISS-551  the fold stream
}
// frugal: ISS-551  the fold stream is imported into a copy first (a rejected time section changes nothing) and replaces the session's
// once the ADT state is in (a rejected ADT snapshot leaves the fold stream as it was)
[[gnu::cold]] void ParsePlanExtractor::adt_import(const AdtSnapshot& in) {
  if (!site_) throw std::logic_error("site: adt_import needs a site extractor");
  TimeResolver tr = site_->tres_;
  tr.import_state(in.time);
  try {
    site_->state_.import_snapshot(in);
  } catch (...) {
    site_->gauges();   // a failed import leaves the state cleared (a rejected snapshot: as it was)
    throw;
  }
  site_->tres_ = std::move(tr);
  site_->pos_ = in.position;
  site_->pcid_n_ = SiteLayer::kPcidLong;   // frugal: REQ-084  the imported MSH-10 is in pos_.control_id
  site_->gauges();
}
// frugal: REQ-084
// frugal: DES-059  the store hooks (plan design 2): the state's reader / writer hooks, and checkpoints here (after commit)
[[gnu::cold]] void ParsePlanExtractor::attach_adt_store(AdtStore* store, std::string feed, AdtStoreRole role, std::uint64_t checkpoint_every) {
  if (!site_) {
    if (store) throw std::logic_error("site: attach_adt_store needs a site extractor");
    return;
  }
  SiteLayer& s = *site_;
  const bool writer = store && role == AdtStoreRole::writer;
  s.state_.set_store(nullptr, false);   // the state never points at a feed name being freed
  s.store_.reset(store ? new detail::SiteStore(store, std::move(feed), writer, checkpoint_every) : nullptr);
  if (store) s.state_.set_store(store, writer, s.store_->feed);   // frugal: REQ-084  the closed stays' feed (SiteStore owns it)
}
// frugal: REQ-084  the closed window (SessionOptions::adt_closed_window_ns); between messages
[[gnu::cold]] void ParsePlanExtractor::set_adt_closed_window(std::int64_t ns) {
  if (!site_) throw std::logic_error("site: set_adt_closed_window needs a site extractor");
  site_->state_.set_closed_window(ns);
}
// frugal: ISS-552  the merge-group cap (SessionOptions::adt_max_groups); between messages
[[gnu::cold]] void ParsePlanExtractor::set_adt_max_groups(std::int64_t n) {
  if (!site_) throw std::logic_error("site: set_adt_max_groups needs a site extractor");
  site_->state_.set_group_cap(n);
}
[[gnu::cold]] void ParsePlanExtractor::adt_checkpoint() {
  if (!site_ || !site_->store_) throw std::logic_error("site: adt_checkpoint needs an attached ADT store");
  site_->checkpoint();
}
// frugal: REQ-084  then the store's closed stays are rolled back to the commit sequence the session now has: the checkpoint's after
// an import (the re-fed messages write the later rows again, so a restored session sees what the uninterrupted one saw), the
// session's own with no checkpoint (0 for a session that has committed nothing: the feed's rows all go). frugal: ISS-552  A writer
// rolls the shared merge groups back to the same seq (a capped writer looks names up, so it must find the groups as they were then).
// A rejected checkpoint rolls nothing back.
[[gnu::cold]] bool ParsePlanExtractor::adt_load() {
  if (!site_ || !site_->store_) throw std::logic_error("site: adt_load needs an attached ADT store");
  AdtSnapshot s;
  const bool got = site_->store_->load(s);
  if (got) adt_import(s);
  site_->store_->rollback(site_->pos_.seq);
  if (got) site_->store_->since = 0;
  return got;
}
const Site& ParsePlanExtractor::site() const {
  assert(site_);   // frugal: ISS-539
  return *site_->prof_;
}
void ParsePlanExtractor::reset_stream() {
  if (!site_) return;   // frugal: ISS-535  no site: nothing to reset
  site_->tres_.reset();
}
void ParsePlanExtractor::release_parse_index() {   // frugal: ISS-397
  if (!site_) return;   // frugal: ISS-539  no site: nothing to do
  site_->msg_.release_index();
  site_->res_.release_rewrite_memory();   // frugal: ISS-392
}
void ParsePlanExtractor::site_debug_log(void (*fn)(void* user, const char* line), void* user) {
  if (!site_) return;   // frugal: ISS-539  no site: nothing to do
  site_->tres_.set_debug_log(fn, user);
}

}  // namespace hl7core
