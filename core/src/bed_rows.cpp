// Bed-centric row builder (ISS-131 / H2, REQ-068). Semantics: core/include/hl7core/bed_rows.hpp, docs/HL7CORE_PY.md.
#include "hl7core/bed_rows.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cctype>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <stdexcept>
#include <utility>

#include "hl7core/text.hpp"

namespace hl7core {

namespace {

// Every column of the generated bed_* / patient_to_bed kinds, by name; a Layout maps them to column indexes.
// frugal: ISS-144
#define HL7CORE_BED_FIELDS(X)                                                                                              \
  X(msg_time_ns) X(msg_tz_offset_min) X(control_id) X(seq) X(hl7_type) X(sending_app) X(sending_facility) X(processing_id)   \
  X(msg_profile) X(hospital) X(bed_unit) X(bed_id) X(bed_raw) X(source_offset) X(source_length) X(src) X(service)            \
  X(service_code) X(obr_start_ns) X(obr_end_ns) X(obx_time_ns) X(obx_id) X(obx_subid) X(obx_instance_id) X(channel)         \
  X(channel_type) X(value_type) X(unit) X(ref_range) X(abnormal_flag) X(status) X(obx_seg) X(value) X(value_text)           \
  X(sample_period_ms) X(samples) X(samples_text) X(event_code) X(event_time_ns) X(event_tz_offset_min) X(patient_id)        \
  X(patient_id_raw) X(visit_id) X(visit_id_pid18) X(visit_id_pv119) X(prior_hospital) X(prior_bed_unit) X(prior_bed_id)      \
  X(prior_bed_raw) X(patient_name) X(given_name) X(family_name) X(middle_initial) X(patient_class) X(time_ns) X(source)      \
  X(patient_id_pid) X(patient_id_obx) X(code) X(text) X(truncated)

enum F : std::size_t {
#define X(n) f_##n,
  HL7CORE_BED_FIELDS(X)
#undef X
  kFields
};
const char* const kFieldNames[] = {
#define X(n) #n,
    HL7CORE_BED_FIELDS(X)
#undef X
};
#undef HL7CORE_BED_FIELDS

constexpr std::size_t kNoCol = static_cast<std::size_t>(-1);

struct Layout {
  std::array<std::size_t, kFields> pos{};
  std::array<std::size_t, kFields> field{};  // frugal: ISS-161  the inverse: column -> field
};

// Built once per kind; a schema column the builder does not know is a programming error (caught by the tests).
const Layout& layout(int kind) {
  static const auto all = [] {
    std::array<Layout, HL7C_KIND_COUNT> ls{};
    for (int k = 0; k < HL7C_KIND_COUNT; ++k) {
      ls[k].pos.fill(kNoCol);
      if (k < HL7C_KIND_BED_ALARM) continue;  // the `common` kinds are not written here
      const auto& kd = schema::kinds[k];
      for (std::size_t c = 0; c < kd.column_count; ++c) {
        std::size_t f = 0;
        while (f < kFields && std::string_view(kFieldNames[f]) != kd.columns[c].name) ++f;
        if (f == kFields) throw std::logic_error("bed rows: unknown schema column");
        ls[k].pos[f] = c;
        ls[k].field[c] = f;
      }
    }
    return ls;
  }();
  return all[static_cast<std::size_t>(kind)];
}

// HL7 explicit null `""` (O-8): no value.
std::string_view nul(std::string_view v) { return v == "\"\"" ? std::string_view() : v; }

// frugal: ISS-152  waveform tokens in OBX-5 (split on rep and comp, empty ones included): separators + 1; SSE2 (x86-64 baseline)
// counts 16 bytes per compare, the scalar loop takes the tail and any other target
std::size_t sample_tokens(std::string_view s, char rep, char comp) {
  std::size_t n = 1, i = 0;
#if HL7CORE_NUMBER_WINDOW
  const __m128i vr = _mm_set1_epi8(rep), vc = _mm_set1_epi8(comp);
  for (; i + 16 <= s.size(); i += 16) {
    const __m128i v = _mm_loadu_si128(reinterpret_cast<const __m128i*>(s.data() + i));
    n += static_cast<std::size_t>(std::popcount(static_cast<unsigned>(_mm_movemask_epi8(_mm_or_si128(_mm_cmpeq_epi8(v, vr), _mm_cmpeq_epi8(v, vc))))));
  }
#endif
  for (; i < s.size(); ++i) n += s[i] == rep || s[i] == comp;
  return n;
}

// One row: values by logical field; unwritten nullable columns get null, lists close empty.
class Row {
 public:
  // trusted: the message passed valid_utf8 and its separators are ASCII, so field() slices are valid UTF-8 (ISS-151)
  Row(RecordBatch& b, int kind, bool trusted = false) : b_(b), l_(layout(kind)), n_(b.column_count()), trusted_(trusted) {
    if (n_ > kFields) throw std::logic_error("bed rows: more columns than fields");
  }
  bool has(F f) const { return l_.pos[f] != kNoCol; }
  void str(F f, std::string_view v) { put(f, v, false); }       // derived text (recipe outputs): validated
  void field(F f, std::string_view v) { put(f, v, trusted_); }  // a separator-bounded slice of the message
  void ptext(F f, std::string_view v) { put(f, v, true); }      // profile text: UTF-8 checked at load (json bad_utf8)
  void opt_str(F f, const std::optional<std::string_view>& v) {
    if (v) str(f, *v);
  }
  void ts(F f, const std::optional<std::int64_t>& v) {
    if (!has(f) || !v) return;
    b_.append_int(l_.pos[f], *v);
    done_[l_.pos[f]] = 1;
  }
  void i16(F f, const std::optional<std::int16_t>& v) {
    if (!has(f) || !v) return;
    b_.append_i16(l_.pos[f], *v);
    done_[l_.pos[f]] = 1;
  }
  void i32(F f, std::int32_t v) {
    if (!has(f)) return;
    b_.append_i32(l_.pos[f], v);
    done_[l_.pos[f]] = 1;
  }
  void i64(F f, std::int64_t v) {
    if (!has(f)) return;
    b_.append_i64(l_.pos[f], v);
    done_[l_.pos[f]] = 1;
  }
  void u8(F f, std::uint8_t v) {
    if (!has(f)) return;
    b_.append_u8(l_.pos[f], v);
    done_[l_.pos[f]] = 1;
  }
  void f32(F f, const std::optional<float>& v) {
    if (!has(f) || !v) return;
    b_.append_f32(l_.pos[f], *v);
    done_[l_.pos[f]] = 1;
  }
  void b8(F f, bool v) {
    if (!has(f)) return;
    b_.append_int(l_.pos[f], v ? 1 : 0);
    done_[l_.pos[f]] = 1;
  }
  void push_f32(F f, float v) {
    if (has(f)) b_.list_push_f32(l_.pos[f], v);
  }
  // frugal: ISS-152  n list items to fill in place, nullptr when the layout has no such column
  float* grow_f32(F f, std::size_t n) { return has(f) ? b_.list_grow_f32(l_.pos[f], n) : nullptr; }
  void trim_f32(F f, std::size_t k) {
    if (has(f)) b_.list_trim_f32(l_.pos[f], k);
  }
  void end() {
    for (std::size_t c = 0; c < n_; ++c) {
      if (done_[c]) continue;
      const hl7c_type t = b_.column(c).desc.type;
      if (t == HL7C_T_LIST || t == HL7C_T_EXTRAS) b_.end_list(c);
      else b_.append_null(c);  // throws for a non-nullable column: a builder bug
    }
    b_.end_row();
  }

 private:
  // frugal: ISS-151
  void put(F f, std::string_view v, bool trust) {  // "" and `""` -> null in a nullable column (ISS-144, O-8)
    if (!has(f)) return;
    const std::size_t c = l_.pos[f];
    if (nul(v).empty() && b_.column(c).desc.nullable) b_.append_null(c);
    else if (trust) b_.append_bytes_trusted(c, v);
    else b_.append_bytes(c, v);
    done_[c] = 1;
  }

  RecordBatch& b_;
  const Layout& l_;
  std::size_t n_;                             // column count
  std::array<std::uint8_t, kFields> done_{};  // frugal: ISS-154  fixed array (a column maps to a distinct field)
  bool trusted_;
};

// frugal: ISS-161  the per-OBX columns of an OBR's n rows with Row's value rules, written through RunCol views pre-sized
// once per OBR (bytes: the string data bound per field); the columns marked in preset hold the run's values already (Bulk).
// row(k) selects a row, end() closes its open lists (list columns take the ordinary appenders); close() finishes every run
// column, then RecordBatch::end_rows(n) checks and closes the rows.
class Run {
 public:
  Run(RecordBatch& b, int kind, bool trusted, std::size_t n, const std::vector<std::uint8_t>& preset,
      std::vector<RunCol>& rc, const std::array<std::size_t, kFields>& bytes)
      : b_(b), l_(layout(kind)), trusted_(trusted), rc_(rc) {
    const std::size_t nc = b.column_count();
    if (nc > kFields) throw std::logic_error("bed rows: more columns than fields");
    rc_.resize(nc);
    for (std::size_t c = 0; c < nc; ++c) {
      if (c < preset.size() && preset[c]) continue;
      const hl7c_type t = b.column(c).desc.type;
      if (t == HL7C_T_LIST || t == HL7C_T_EXTRAS) lists_[nl_++] = c;
      else rc_[open_[no_++] = c] = b.run_open(c, n, bytes[l_.field[c]]);
    }
  }
  bool has(F f) const { return l_.pos[f] != kNoCol; }
  void row(std::size_t k) { k_ = k; }
  void str(F f, std::string_view v) { put(f, v, false); }
  void field(F f, std::string_view v) { put(f, v, trusted_); }
  void ptext(F f, std::string_view v) { put(f, v, true); }
  void ts(F f, const std::optional<std::int64_t>& v) {
    if (has(f) && v) rc_[l_.pos[f]].put<std::int64_t>(k_, *v);
  }
  void i32(F f, std::int32_t v) {
    if (has(f)) rc_[l_.pos[f]].put<std::int32_t>(k_, v);
  }
  void f32(F f, const std::optional<float>& v) {
    if (has(f) && v) rc_[l_.pos[f]].put<float>(k_, *v);
  }
  void push_f32(F f, float v) {
    if (has(f)) b_.list_push_f32(l_.pos[f], v);
  }
  float* grow_f32(F f, std::size_t n) { return has(f) ? b_.list_grow_f32(l_.pos[f], n) : nullptr; }
  void trim_f32(F f, std::size_t k) {
    if (has(f)) b_.list_trim_f32(l_.pos[f], k);
  }
  void end() {
    for (std::size_t i = 0; i < nl_; ++i) b_.end_list(lists_[i]);
  }
  void close() {
    for (std::size_t i = 0; i < no_; ++i) b_.run_close(rc_[open_[i]]);
  }

 private:
  [[gnu::always_inline]] void put(F f, std::string_view v, bool trust) {  // "" and `""` -> null in a nullable column (ISS-144, O-8)
    if (!has(f)) return;
    RunCol& r = rc_[l_.pos[f]];
    if (r.nullable && nul(v).empty()) return;  // a row never written is null
    if (!trust && r.utf8 && !valid_utf8(v)) bad_utf8(l_.pos[f]);
    assert(!trust || !r.utf8 || valid_utf8(v));
    r.put_bytes(k_, v);
  }
  [[noreturn]] static void bad_utf8(std::size_t c) { throw std::logic_error("invalid UTF-8 (column " + std::to_string(c) + ")"); }

  RecordBatch& b_;
  const Layout& l_;
  bool trusted_;
  std::vector<RunCol>& rc_;
  std::array<std::size_t, kFields> open_, lists_;  // [0, no_) / [0, nl_) set by the constructor
  std::size_t no_ = 0, nl_ = 0, k_ = 0;
};

// frugal: ISS-153  the columns constant over a run of n rows (one OBR), one bulk write each, with Row's value rules
// ("" and `""` -> null in a nullable column, nullopt -> null); marks each written column in preset for the run's Rows.
class Bulk {
 public:
  // keep: add to the marks already in preset (frugal: ISS-164), else start them afresh
  Bulk(RecordBatch& b, int kind, bool trusted, std::size_t n, std::vector<std::uint8_t>& preset, bool keep = false)
      : b_(b), l_(layout(kind)), n_(n), trusted_(trusted), preset_(preset) {
    if (!keep) preset_.assign(b.column_count(), 0);
  }
  bool has(F f) const { return l_.pos[f] != kNoCol; }
  void str(F f, std::string_view v) { put(f, v, false); }
  void field(F f, std::string_view v) { put(f, v, trusted_); }
  void ts(F f, const std::optional<std::int64_t>& v) { num(f, v); }
  void i16(F f, const std::optional<std::int16_t>& v) { num(f, v); }
  void i32(F f, std::int32_t v) { num(f, std::optional<std::int64_t>(v)); }
  void i64(F f, std::int64_t v) { num(f, std::optional<std::int64_t>(v)); }

 private:
  template <class T>
  void num(F f, const std::optional<T>& v) {
    if (!has(f)) return;
    const std::size_t c = l_.pos[f];
    if (v) b_.append_int_repeat(c, *v, n_);
    else b_.append_null_repeat(c, n_);  // throws for a non-nullable column, as Row::end does
    preset_[c] = 1;
  }
  void put(F f, std::string_view v, bool trust) {
    if (!has(f)) return;
    const std::size_t c = l_.pos[f];
    if (nul(v).empty() && b_.column(c).desc.nullable) b_.append_null_repeat(c, n_);
    else if (trust) b_.append_bytes_repeat_trusted(c, v, n_);
    else b_.append_bytes_repeat(c, v, n_);
    preset_[c] = 1;
  }

  RecordBatch& b_;
  const Layout& l_;
  std::size_t n_;
  bool trusted_;
  std::vector<std::uint8_t>& preset_;
};

constexpr std::uint32_t kMsh = segment_tag("MSH"), kPid = segment_tag("PID"), kPv1 = segment_tag("PV1"),
                        kEvn = segment_tag("EVN"), kObr = segment_tag("OBR"), kObx = segment_tag("OBX");

// Component n (1-based) of a first-repetition text.
std::string_view comp(std::string_view s, std::size_t n, char sep) {
  for (std::size_t i = 1; i < n; ++i) {
    const std::size_t k = s.find(sep);
    if (k == std::string_view::npos) return {};
    s.remove_prefix(k + 1);
  }
  return s.substr(0, s.find(sep));
}

// "" and the legacy missing-name markers `""` and `U` (hl7lite extract_pid_from_obx) are no name.
std::string_view name_or_empty(std::string_view v) { return v == "\"\"" || v == "U" ? std::string_view() : v; }

// The message text for message_unrouted / message_error (ISS-146, O-9): at most cap bytes, cut on a UTF-8 boundary;
// an invalid byte becomes U+FFFD. Returns true when the text is shorter than the message (truncated).
bool error_text(std::string_view msg, std::size_t cap, std::string& out) {
  out.clear();
  if (valid_utf8(msg)) {
    if (msg.size() <= cap) {
      out.assign(msg);
      return false;
    }
    std::size_t n = cap;
    while (n > 0 && (static_cast<unsigned char>(msg[n]) & 0xC0) == 0x80) --n;  // msg[cap] exists: size > cap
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

}  // namespace

const char* bed_err_name(BedErr e) {
  switch (e) {
    case BedErr::ok: return "ok";
    case BedErr::utf8: return "utf8";
    case BedErr::parse: return "parse";
    case BedErr::multiple_msh: return "multiple_msh";
    case BedErr::missing_segment: return "missing_segment";
    case BedErr::unknown_kind: return "unknown_kind";
    case BedErr::delayed_kind: return "delayed_kind";
    case BedErr::recipe: return "recipe";
    case BedErr::shape: return "shape";
    case BedErr::obx_before_obr: return "obx_before_obr";
    case BedErr::empty_channel: return "empty_channel";
    case BedErr::missing_pid: return "missing_pid";
    case BedErr::no_period: return "no_period";
    case BedErr::period_unit: return "period_unit";
    case BedErr::skipped_obx: return "skipped_obx";
  }
  return "?";
}

int bed_schema_kind(std::string_view output) {
  if (output == "numeric_sample") return HL7C_KIND_BED_NUMERIC_SAMPLE;
  if (output == "alarm") return HL7C_KIND_BED_ALARM;
  if (output == "waveform_segment") return HL7C_KIND_BED_WAVEFORM_SEGMENT;
  if (output == "adt_event") return HL7C_KIND_PATIENT_ADT_EVENT;
  return -1;
}

const RecordBatch* BedOutputs::find(std::string_view kind) const {
  for (std::size_t i = 0; i < bed_kinds.size(); ++i)
    if (bed_kinds[i] == kind) return &bed[i];
  return nullptr;
}

namespace {
// frugal: ISS-164  the header recipe slots (BedRowBuilder::hset_/hmemo_): set name and the outputs read, in HdrRes::out order
enum : int { kHdrPv13 = 0, kHdrPid3 = 1, kHdrPid5 = 2, kHdrPid18 = 3 };
constexpr const char* kHdrSet[4] = {"pv1_3", "pid_3", "pid_5", "pid_18"};
constexpr const char* kHdrOut[4][3] = {
    {"hospital", "unit", "bed"}, {"mrn", nullptr, nullptr}, {"last_name", "first_name", "middle_initial"}, {"visit", nullptr, nullptr}};

// frugal: ISS-164  a condition whose value depends only on the field text and its components (no recipe outputs or
// templates, which read frame state): kind_for answers for it are a function of the dispatch field texts
bool text_only(const Cond& c) {
  if (c.type == Cond::Type::term) return c.term.src == Term::Src::text || c.term.src == Term::Src::component;
  for (const Cond& k : c.kids)
    if (!text_only(k)) return false;
  return true;
}
}  // namespace

ProfileError BedRowBuilder::check(const Profile& p) {
  ProfileError e;
  if (!p.has_kinds) {
    e.code = ProfileErr::missing_key;
    e.path = "/kinds";
  }
  return e;
}

BedRowBuilder::BedRowBuilder(std::shared_ptr<const Profile> profile, BedOptions opt)
    : prof_(std::move(profile)), opt_(std::move(opt)), tp_(*prof_), res_(prof_, HookRegistry{}) {
  if (!check(*prof_).ok()) throw std::invalid_argument("bed rows: the profile has no kinds block");
  for (const KindSpec& k : prof_->kinds) {
    if (k.family != KindSpec::Family::bed) continue;
    if (!opt_.kinds.empty() && std::find(opt_.kinds.begin(), opt_.kinds.end(), k.name) == opt_.kinds.end()) continue;
    bed_names_.push_back(k.name);
    bed_specs_.push_back(&k);
  }
  for (const std::string& n : opt_.kinds) {
    const KindSpec* k = prof_->kind(n);
    if (!k || k->family != KindSpec::Family::bed) throw std::invalid_argument("bed rows: an option names no bed kind");
  }
  obx3_set_ = res_.find("obx_3");
  // frugal: ISS-164  header recipe sets and the dispatch fields, found once
  for (int s = 0; s < 4; ++s) hset_[s] = res_.find(kHdrSet[s]);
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
  out_ = fresh();
}

BedOutputs BedRowBuilder::fresh() const {
  BedOutputs o;
  o.bed_kinds = bed_names_;
  for (const KindSpec* k : bed_specs_) o.bed.emplace_back(bed_schema_kind(k->output));
  return o;
}

BedOutputs BedRowBuilder::take() {
  BedOutputs o = std::move(out_);
  out_ = fresh();
  // frugal: ISS-154  the next batches start at the high-water mark of the ones handed out (a stream's chunks are alike)
  for (std::size_t i = 0; i < out_.bed.size() && i < o.bed.size(); ++i) out_.bed[i].reserve_like(o.bed[i]);
  out_.adt_events.reserve_like(o.adt_events);
  out_.patient_to_bed.reserve_like(o.patient_to_bed);
  out_.message_unrouted.reserve_like(o.message_unrouted);
  out_.message_error.reserve_like(o.message_error);
  return o;
}

std::string_view BedRowBuilder::first_rep(std::string_view f) {
  const std::size_t k = f.find(msg_.separators().rep);
  if (k == std::string_view::npos) return f;
  count(BedErr::shape);
  return f.substr(0, k);
}

// The repetition of `field` for recipe set `set` (ISS-142, F3/F12): with a `select` on the set, the first repetition whose
// select component equals the earliest preferred code (a prefer entry outranks repetition order), else the first; the
// choice is by design, so it is not counted as errors.shape. Without a select: first_rep().
// frugal: ISS-142
std::string_view BedRowBuilder::select_rep(std::string_view set, std::string_view field) {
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


namespace {
// frugal: ISS-160  index of the first byte equal to a or b (else f.size()), 8 bytes at a time
inline std::size_t find_either(std::string_view f, char a, char b) {
  constexpr std::uint64_t kOne = 0x0101010101010101ull, kHi = 0x8080808080808080ull;
  const std::uint64_t ka = kOne * static_cast<unsigned char>(a), kb = kOne * static_cast<unsigned char>(b);
  const std::size_t n = f.size();
  std::size_t i = 0;
  for (; i + 8 <= n; i += 8) {
    std::uint64_t w;
    std::memcpy(&w, f.data() + i, 8);
    const std::uint64_t xa = w ^ ka, xb = w ^ kb;
    // a zero byte of xa / xb sets its high bit; borrows only mark bytes above the first zero, so the lowest bit is exact
    const std::uint64_t z = (((xa - kOne) & ~xa) | ((xb - kOne) & ~xb)) & kHi;
    if (z) return i + static_cast<std::size_t>(std::countr_zero(z)) / 8;
  }
  for (; i < n; ++i)
    if (f[i] == a || f[i] == b) return i;
  return n;
}
}  // namespace

// frugal: ISS-154  one pass: the first repetition's component 1 (errors.shape when the field repeats), `""` null; the gap
// check re-parses with the applied offset from a stack buffer (no allocation for an ordinary timestamp)
// frugal: ISS-160  word-at-a-time separator scan; offset presence read from the accepted shape (+/- only at n - 5)
BedRowBuilder::Tm BedRowBuilder::time(std::string_view field) {
  Tm out;
  const Separators& sp = msg_.separators();
  const std::size_t e = find_either(field, sp.rep, sp.comp);
  if (e < field.size() && (field[e] == sp.rep || field.find(sp.rep, e) != std::string_view::npos)) count(BedErr::shape);
  const std::string_view s = nul(field.substr(0, e));
  if (s.empty()) return out;
  const TimeValue v = tp_.parse(s);
  if (!v.ok()) {
    ++rep_.time[time_err_name(v.err)];
    return out;
  }
  // an accepted value has '+'/'-' only as the offset sign at n - 5
  if (s.size() < 5 || (s[s.size() - 5] != '+' && s[s.size() - 5] != '-')) {  // offset-less: moved through a gap when the wall time differs
    char buf[64];
    std::string big;
    char* w = buf;
    if (s.size() + 5 > sizeof buf) {
      big.resize(s.size() + 5);
      w = big.data();
    }
    std::copy(s.begin(), s.end(), w);
    const int m = v.offset_minutes < 0 ? -v.offset_minutes : v.offset_minutes;
    char* p = w + s.size();
    *p++ = v.offset_minutes < 0 ? '-' : '+';
    *p++ = static_cast<char>('0' + m / 600);
    *p++ = static_cast<char>('0' + m / 60 % 10);
    *p++ = static_cast<char>('0' + m % 60 / 10);
    *p++ = static_cast<char>('0' + m % 10);
    const TimeValue g = tp_.parse(std::string_view(w, s.size() + 5));
    if (g.ok() && g.utc_ns != v.utc_ns) ++rep_.time["gap_shifted"];
  }
  const TimeValue r = tres_.resolve(v);
  if (r.utc_ns != v.utc_ns) ++rep_.time["fold_second"];
  out.ns = r.utc_ns;
  out.off = static_cast<std::int16_t>(r.offset_minutes);
  return out;
}


namespace bed_detail {

struct Header {
  std::size_t pid = kNoCol, pv1 = kNoCol, evn = kNoCol;
  std::int64_t offset = 0;  // source_offset of the message
  Tm msh_time;
  // whole fields (ISS-144): MSH-3/4/21, PV1-3, PID-3, PID-5; event_code: ADT only (MSH-9 c2 else EVN-1)
  std::string_view hl7_type, control_id, msg_profile, processing_id, sending_app, sending_facility, bed_raw, patient_class,
      pv119, pid3_raw, pid5_raw, event_code;
  // frugal: ISS-164  views of the header recipe memo entries (valid for the message) or of the message
  std::string_view hospital, unit, bed;  // pv1_3 outputs
  std::string_view mrn, last, first, middle, visit18;
};

// The OBX vendor patient codes of one OBR (hl7lite extract_pid_from_obx: the first value of each role).
struct ObxPat {
  bool found = false;  // at least one OBX carried a code of the vendor's table
  std::optional<std::string_view> mrn, visit, first, last, middle;
  Tm obr_time;
};

}  // namespace bed_detail

namespace {

// frugal: ISS-144  the message columns of a bed/ADT row except seq; W: Row (one row) or Bulk (every row of an OBR, ISS-153)
// frugal: ISS-153
template <class W>
void put_bed_common(W& w, const bed_detail::Header& h, std::size_t len) {
  w.ts(f_msg_time_ns, h.msh_time.ns);
  w.i16(f_msg_tz_offset_min, h.msh_time.off);
  w.field(f_control_id, h.control_id);
  w.field(f_hl7_type, h.hl7_type);
  w.field(f_sending_app, h.sending_app);
  w.field(f_sending_facility, h.sending_facility);
  w.field(f_processing_id, h.processing_id);
  w.field(f_msg_profile, h.msg_profile);
  w.str(f_hospital, h.hospital);
  w.str(f_bed_unit, h.unit);
  w.str(f_bed_id, h.bed);
  w.field(f_bed_raw, h.bed_raw);
  w.i64(f_source_offset, h.offset);
  w.i32(f_source_length, static_cast<std::int32_t>(len));
}

}  // namespace

void BedRowBuilder::header(Header& h) {
  const Message& m = msg_;
  const char cs = m.separators().comp;
  const bool r0 = m.has_rep(0);  // frugal: ISS-163  per-segment repetition flags: first_rep free when absent
  h.msh_time = time(m.field(0, 7));
  h.hl7_type = m.field(0, 9);
  h.control_id = first_rep(r0, m.field(0, 10));
  // frugal: ISS-144 (W1, DV-13): MSH-3/4/21 whole, MSH-11 component 1
  h.sending_app = m.field(0, 3);
  h.sending_facility = m.field(0, 4);
  h.processing_id = comp(first_rep(r0, m.field(0, 11)), 1, cs);
  h.msg_profile = m.field(0, 21);
  if (h.pv1 != kNoCol) {
    const bool rv = m.has_rep(h.pv1);
    h.bed_raw = m.field(h.pv1, 3);
    if (const std::string_view b = nul(first_rep(rv, h.bed_raw)); !b.empty())
      if (const bed_detail::HdrRes* r = hrecipe(kHdrPv13, b)) {  // frugal: ISS-164
        h.hospital = r->out[0];
        h.unit = r->out[1];
        h.bed = r->out[2];
      }
    h.patient_class = comp(first_rep(rv, m.field(h.pv1, 2)), 1, cs);
    h.pv119 = nul(comp(first_rep(rv, m.field(h.pv1, 19)), 1, cs));
  }
  if (h.pid != kNoCol) {
    // frugal: ISS-163  select_rep of a field without the repetition separator is the field itself
    const bool rp = m.has_rep(h.pid);
    h.pid3_raw = m.field(h.pid, 3);  // frugal: ISS-144 (W8)
    h.pid5_raw = m.field(h.pid, 5);
    // frugal: ISS-164  through the header recipe memo
    if (const bed_detail::HdrRes* r = hrecipe(kHdrPid3, nul(rp ? select_rep("pid_3", h.pid3_raw) : h.pid3_raw))) h.mrn = r->out[0];
    const std::string_view p5 = nul(rp ? select_rep("pid_5", h.pid5_raw) : h.pid5_raw);
    if (const bed_detail::HdrRes* r = hrecipe(kHdrPid5, p5)) {
      h.last = r->out[0];
      h.first = r->out[1];
      h.middle = r->out[2];
    } else {
      h.middle = comp(p5, 3, cs);  // PID-5 component 3 (Q29) when the recipe fails
    }
    if (const bed_detail::HdrRes* r = hrecipe(kHdrPid18, nul(first_rep(rp, m.field(h.pid, 18))))) h.visit18 = nul(r->out[0]);
  }
}

namespace {
// frugal: ISS-162  word-at-a-time multiply-xorshift hash of the whole text (every byte counts: no prefix/suffix shortcut a
// crafted feed could collide on)
inline std::uint64_t obx3_hash(std::string_view s) {
  constexpr std::uint64_t kM = 0x9E3779B97F4A7C15ull;
  std::uint64_t h = 0x243F6A8885A308D3ull ^ (s.size() * kM);
  std::size_t i = 0;
  for (; i + 8 <= s.size(); i += 8) {
    std::uint64_t w;
    std::memcpy(&w, s.data() + i, 8);
    h = (h ^ w) * kM;
    h ^= h >> 31;
  }
  if (i < s.size()) {  // the tail by fixed-size (overlapping) loads, no variable-length memcpy call
    const char* const e = s.data() + s.size();
    std::uint64_t w;
    if (s.size() >= 8) {
      std::memcpy(&w, e - 8, 8);
    } else if (s.size() >= 4) {
      std::uint32_t a, b;
      std::memcpy(&a, s.data(), 4);
      std::memcpy(&b, e - 4, 4);
      w = a | (static_cast<std::uint64_t>(b) << 32);
    } else {
      w = static_cast<unsigned char>(s[0]) | (static_cast<std::uint64_t>(static_cast<unsigned char>(s[s.size() / 2])) << 8) |
          (static_cast<std::uint64_t>(static_cast<unsigned char>(e[-1])) << 16);
    }
    h = (h ^ w) * kM;
  }
  h ^= h >> 29;
  h *= 0xBF58476D1CE4E5B9ull;
  return h ^ (h >> 32);
}
}  // namespace

// frugal: ISS-164
template <class V>
V* bed_detail::TextMemo<V>::find(std::string_view key, std::uint64_t h) {
  if (slot.empty()) return nullptr;
  const std::size_t mask = slot.size() - 1;
  for (std::size_t s = static_cast<std::size_t>(h) & mask; slot[s] != 0; s = (s + 1) & mask) {
    Entry& x = e[slot[s] - 1];
    if (x.hash == h && x.key == key) return &x.v;
  }
  return nullptr;
}

// frugal: ISS-164  load at most one half: the slots double and are refilled from the stored hashes
template <class V>
V& bed_detail::TextMemo<V>::add(std::string_view key, std::uint64_t h) {
  if (2 * (e.size() + 1) > slot.size()) {
    slot.assign(slot.empty() ? 16 : 2 * slot.size(), 0u);
    const std::size_t mask = slot.size() - 1;
    for (std::uint32_t i = 0; i < e.size(); ++i) {
      std::size_t t = static_cast<std::size_t>(e[i].hash) & mask;
      while (slot[t]) t = (t + 1) & mask;
      slot[t] = i + 1;
    }
  }
  Entry& x = e.emplace_back();
  x.key.assign(key);
  x.hash = h;
  const std::size_t mask = slot.size() - 1;
  std::size_t t = static_cast<std::size_t>(h) & mask;
  while (slot[t]) t = (t + 1) & mask;
  slot[t] = static_cast<std::uint32_t>(e.size());
  return x.v;
}

template <class V>
void bed_detail::TextMemo<V>::clear() {
  e.clear();
  std::fill(slot.begin(), slot.end(), 0u);
}

// frugal: ISS-164  one hash and probe per call; a miss resolves through the Resolver and keeps the outputs read. A failing
// result counts `recipe` on every call, as recipe() did
const bed_detail::HdrRes* BedRowBuilder::hrecipe(int s, std::string_view text) {
  const std::uint32_t id = hset_[s];
  if (id == kNone) return nullptr;  // the profile has no such recipe set: nulls, not counted
  bed_detail::TextMemo<bed_detail::HdrRes>& memo = hmemo_[s];
  const std::uint64_t h = obx3_hash(text);
  bed_detail::HdrRes* r = memo.find(text, h);
  if (!r) {
    const Result& x = res_.resolve(id, text, msg_.separators());
    r = &memo.add(text, h);
    r->ok = x.ok();
    if (r->ok)
      for (int i = 0; i < 3 && kHdrOut[s][i]; ++i) r->out[i].assign(x.get(kHdrOut[s][i]));
  }
  if (r->ok) return r;
  count(BedErr::recipe);
  return nullptr;
}

// frugal: ISS-164  the key holds each dispatch field as kind_for reads it for seg (its own segment for the segment's tag,
// else the first segment with the tag): absent, or its length and text
bed_detail::Disp BedRowBuilder::dispatch(std::size_t seg) {
  const Message& m = msg_;
  bed_detail::Disp d;
  if (!disp_on_) {
    d.kind = res_.kind_for(m, seg);
    d.spec = prof_->kind(d.kind);
    return d;
  }
  const std::size_t ns = m.segment_count();
  const std::uint32_t own = seg < ns ? m.tag(seg) : 0;
  std::string& key = disp_key_;
  key.clear();
  for (const FieldRef& fr : disp_refs_) {
    std::size_t at = ns;
    if (own && fr.tag == own) {
      at = seg;
    } else if (fr.tag != 0) {  // tags_[i] == t exactly when is_segment(i, t), for t != 0 (Message::exact_tag)
      for (std::size_t i = 0; i < ns; ++i)
        if (tags_[i] == fr.tag) {
          at = i;
          break;
        }
    } else {
      for (std::size_t i = 0; i < ns; ++i)
        if (m.is_segment(i, fr.tag)) {
          at = i;
          break;
        }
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
  const std::uint64_t h = obx3_hash(key);
  if (const bed_detail::Disp* c = disp_.find(key, h)) return *c;
  d.kind = res_.kind_for(m, seg);
  d.spec = prof_->kind(d.kind);
  disp_.add(key, h) = d;
  return d;
}

void BedRowBuilder::obx3_clear() {
  obx3_.clear();
  std::fill(obx3_slot_.begin(), obx3_slot_.end(), 0u);
}

// frugal: ISS-154  the cached obx_3 entry of a first-repetition OBX-3 text (resolved once per distinct text and component
// separator); kObx3None when the profile has no obx_3 set. No error is counted here: the callers count as before.
// frugal: ISS-162  one hash and probe per call; the table doubles at half load (entries keep their indexes)
std::uint32_t BedRowBuilder::obx3(std::string_view text) {
  if (obx3_set_ == kNone) return bed_detail::kObx3None;
  const std::uint64_t h = obx3_hash(text);
  if (obx3_slot_.empty()) obx3_slot_.assign(64, 0u);
  std::size_t mask = obx3_slot_.size() - 1, s = static_cast<std::size_t>(h) & mask;
  for (std::uint32_t v; (v = obx3_slot_[s]) != 0; s = (s + 1) & mask) {
    const bed_detail::Obx3& e = obx3_[v - 1];
    if (e.hash == h && e.key == text) return v - 1;
  }
  const Result& r = res_.resolve(obx3_set_, text, msg_.separators());
  bed_detail::Obx3 e;
  e.key.assign(text);
  e.hash = h;
  e.ok = r.ok();
  if (e.ok) {
    e.name.assign(r.get("name"));
    e.code.assign(r.get("code"));
    e.name_utf8 = valid_utf8(e.name);  // frugal: ISS-163
  }
  const std::uint32_t idx = static_cast<std::uint32_t>(obx3_.size());
  obx3_.push_back(std::move(e));
  if (2 * obx3_.size() > obx3_slot_.size()) {  // grow and reinsert by the stored hashes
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

// frugal: ISS-162  the row's OBX-3 entry: the raw first repetition (not counted here), looked up on first use only
std::uint32_t BedRowBuilder::obx3_of(bed_detail::ObxRow& r) {
  if (r.e3 == bed_detail::kObx3Unset) {
    const std::string_view f3 = r.f[3];
    r.e3 = obx3(r.rep ? f3.substr(0, f3.find(msg_.separators().rep)) : f3);
  }
  return r.e3;
}

// The vendor (Resolver::vendor_for) patient codes of one OBX, matched on the obx_3 `code` output (the first value of each
// role over the OBR's OBX in segment order).
// frugal: ISS-154  the role comes from the OBX-3 cache entry (computed once per entry and vendor)
void BedRowBuilder::obx_code(bed_detail::ObxRow& row, const Vendor& v, ObxPat& p) {
  const std::uint32_t ei = obx3_of(row);
  if (ei == bed_detail::kObx3None) return;
  bed_detail::Obx3& c = obx3_[ei];
  if (!c.ok || c.code.empty()) return;  // a failing recipe is counted when the row is built
  if (c.role_vendor != &v) {
    static constexpr const char* kRoles[] = {"mrn", "visit", "first_name", "last_name", "middle_initial", "name"};
    c.role_vendor = &v;
    c.role = -1;
    for (int i = 0; i < 6 && c.role < 0; ++i)
      if (const std::string_view code = v.code(kRoles[i]); !code.empty() && code == c.code) c.role = i;
  }
  if (c.role < 0) return;
  std::string_view val = row.f[5];
  if (const std::size_t k = row.rep ? val.find(msg_.separators().rep) : std::string_view::npos; k != std::string_view::npos)
    val = val.substr(0, k);
  p.found = true;
  std::optional<std::string_view>* const slots[] = {&p.mrn, &p.visit, &p.first, &p.last, &p.middle};
  if (c.role < 5) {
    if (!*slots[c.role]) *slots[c.role] = c.role < 2 ? val : name_or_empty(val);
    return;
  }
  const char cs = msg_.separators().comp;  // last^first^middle (R-21)
  if (!p.last) p.last = name_or_empty(comp(val, 1, cs));
  if (!p.first) p.first = name_or_empty(comp(val, 2, cs));
  if (!p.middle) p.middle = name_or_empty(comp(val, 3, cs));
}

// One patient_to_bed observation. pat: the source of the patient columns (null: the header's PID); cand: the OBX codes
// of the message (patient_id_obx on every row, Q9).
void BedRowBuilder::put_p2b(const Header& h, P2bSource src, const ObxPat* pat, const ObxPat& cand, const Tm& t, int seq) {
  Row w(out_.patient_to_bed, HL7C_KIND_PATIENT_TO_BED, trusted_);
  w.str(f_hospital, h.hospital);
  w.str(f_bed_unit, h.unit);
  w.str(f_bed_id, h.bed);
  w.field(f_bed_raw, h.bed_raw);  // frugal: ISS-144 (W8, DV-25)
  w.i64(f_source_offset, h.offset);
  w.field(f_event_code, h.event_code);
  w.field(f_patient_id_raw, h.pid3_raw);
  w.field(f_patient_name, h.pid5_raw);
  w.str(f_visit_id_pid18, h.visit18);  // the header candidates on every row (F17)
  w.field(f_visit_id_pv119, h.pv119);
  std::string_view pid, visit;
  if (pat) {  // OBX-5 slices (obx_codes)
    pid = pat->mrn.value_or(std::string_view());
    visit = pat->visit.value_or(std::string_view());
    w.field(f_patient_id, pid);
    w.field(f_visit_id, visit);
    w.field(f_given_name, pat->first.value_or(std::string_view()));
    w.field(f_family_name, pat->last.value_or(std::string_view()));
    w.field(f_middle_initial, pat->middle.value_or(std::string_view()));
  } else {
    pid = h.mrn;
    visit = !h.visit18.empty() ? std::string_view(h.visit18) : h.pv119;
    w.str(f_patient_id, pid);
    w.str(f_visit_id, visit);
    w.str(f_given_name, h.first);
    w.str(f_family_name, h.last);
    w.str(f_middle_initial, h.middle);
  }
  w.field(f_patient_class, h.patient_class);
  w.ts(f_time_ns, t.ns);
  w.u8(f_source, static_cast<std::uint8_t>(src));
  w.field(f_control_id, h.control_id);
  w.i32(f_seq, seq);
  w.str(f_patient_id_pid, h.mrn);
  w.field(f_patient_id_obx, cand.mrn.value_or(std::string_view()));
  w.end();
  ++rep_.patient_to_bed.obs;
  if (nul(pid).empty()) ++rep_.patient_to_bed.null_pid;
  if (!t.ns) ++rep_.patient_to_bed.null_time;
}

// One message_unrouted / message_error row (ISS-146). parsed: msg_ holds the message (MSH fields readable); MSH-7 is parsed
// without the fold resolver and without counting, so the time stream and report.time do not change.
// frugal: ISS-146
void BedRowBuilder::put_message(RecordBatch& b, std::string_view msg, std::int64_t source_offset, BedErr code, bool parsed) {
  Row w(b, b.kind());
  if (parsed) {
    const Separators& sp = msg_.separators();
    const std::string_view c = msg_.field(0, 10);
    w.str(f_control_id, c.substr(0, c.find(sp.rep)));
    const std::string_view t7 = msg_.field(0, 7);
    const std::string_view s = nul(comp(t7.substr(0, t7.find(sp.rep)), 1, sp.comp));
    if (!s.empty())
      if (const TimeValue v = tp_.parse(s); v.ok()) w.ts(f_msg_time_ns, v.utc_ns);
    w.str(f_hl7_type, msg_.field(0, 9));
  }
  w.str(f_code, bed_err_name(code));
  w.i64(f_source_offset, source_offset);
  w.i32(f_source_length, static_cast<std::int32_t>(msg.size()));
  std::string text;
  const bool cut = error_text(msg, static_cast<std::size_t>(prof_->error_text_max_bytes), text);
  w.str(f_text, text);
  w.b8(f_truncated, cut);
  w.end();
}

// The rows of the consecutive OBRs [first, last) of one bed kind (one batch); returns how many were stored.
// frugal: ISS-164  phase 1 walks every OBR's OBX into obx_rows_ (no time() call); phase 2 writes the message columns once
// (Bulk over all rows), opens one Run for all rows and, per OBR in segment order, resolves OBR-7, OBR-8 and then each row's
// OBX-14 (the fold stream order of one OBR at a time is kept) and bulk-writes the OBR columns
// frugal: ISS-164  phase 1 of oru(): the row OBX of one OBR appended to obx_rows_, with its counts (no time() call)
void BedRowBuilder::walk(const bed_detail::Obr& ob, ObxPat* pat) {
  const Message& m = msg_;
  const Separators& sp = m.separators();
  const KindSpec& k = *ob.spec;
  const bool wave = k.rows == KindSpec::Rows::per_sample_obx;
  // frugal: ISS-154  the vendor patient codes (obx_codes) in this same pass, over every OBX of the OBR in segment order
  const Vendor* const vend = pat && obx3_set_ != kNone ? res_.vendor_for(m) : nullptr;

  std::vector<bed_detail::ObxRow>& rows = obx_rows_;
  // frugal: ISS-143 (F1/F10/F18): a period OBX applies to the sample OBX since the previous period OBX; samples after the last
  // one get a null period (counted no_period); the value is converted to ms by the period OBX's OBX-6 unit.
  std::size_t pending = rows.size();  // rows[pending..] have no period yet
  bed_detail::ObxRow cur;
  for (std::size_t j = ob.at + 1; j < ob.end; ++j) {
    if (tags_[j] != kObx) continue;  // frugal: ISS-163  the tag found once in add()
    if (!wave) {  // frugal: ISS-163  every OBX is a row: walk straight into it (no ObxRow copy)
      bed_detail::ObxRow& x = rows.emplace_back();  // value-initialised: fields empty, e3 unset
      x.at = j;
      x.rep = m.has_rep(j);
      m.for_each_field(j, [&x](std::size_t n, std::string_view v) {
        if (n < bed_detail::kObxFields) x.f[n] = v;
      });
      if (vend) obx_code(x, *vend, *pat);
      continue;
    }
    // frugal: ISS-154  one field walk per OBX
    cur.at = j;
    cur.e3 = bed_detail::kObx3Unset;
    cur.rep = m.has_rep(j);
    cur.f.fill(std::string_view());
    m.for_each_field(j, [&cur](std::size_t n, std::string_view v) {
      if (n < bed_detail::kObxFields) cur.f[n] = v;
    });
    if (vend) obx_code(cur, *vend, *pat);
    // waveform: the period OBX (name contains the marker) and the sample OBX (OBX-2 == sample_value_type)
    const std::string_view f3 = first_rep(cur.rep, cur.f[3]);
    const std::uint32_t i3 = k.sample_period_contains.empty() || f3.empty() ? bed_detail::kObx3None
                                                                           : cur.e3 != bed_detail::kObx3Unset ? cur.e3 : (cur.e3 = obx3(f3));
    const bed_detail::Obx3* r3 = i3 == bed_detail::kObx3None ? nullptr : &obx3_[i3];
    if (r3 && r3->ok && r3->name.find(k.sample_period_contains) != std::string_view::npos) {
      const std::string_view t = comp(first_rep(cur.rep, cur.f[5]), 1, sp.comp);
      float v;
      std::optional<float> pv;
      if (t.empty()) {
        ++rep_.numbers.empty;
      } else if (const unsigned st = detail::float_token(t.data(), t.size(), v); st == detail::fs_bad) {
        ++rep_.numbers.bad;
      } else {
        rep_.numbers.rounded += st == detail::fs_rounded;
        rep_.numbers.too_wide += st == detail::fs_too_wide;
        // unit: OBX-6 component 1, else 2 (coded form ^ms^UCUM); empty: the profile's unit (ms)
        const std::string_view f6 = first_rep(cur.rep, cur.f[6]);
        std::string u(comp(f6, 1, sp.comp));
        if (u.empty()) u = std::string(comp(f6, 2, sp.comp));
        for (char& c : u) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
        double ms = -1;
        if (u.empty() || u == "ms" || u == "msec") ms = v;
        else if (u == "s" || u == "sec") ms = static_cast<double>(v) * 1000.0;
        else if (u == "us" || u == "\xC2\xB5s") ms = static_cast<double>(v) / 1000.0;
        else if (u == "hz" || u == "/s") ms = v > 0 ? 1000.0 / static_cast<double>(v) : -1;
        if (ms > 0 && std::isfinite(ms)) pv = static_cast<float>(ms);
        else count(BedErr::period_unit);
      }
      for (std::size_t i = pending; i < rows.size(); ++i) rows[i].period = pv;
      pending = rows.size();
      continue;
    }
    if (k.sample_value_type.empty() || first_rep(cur.rep, cur.f[2]) == k.sample_value_type) rows.push_back(cur);
    else count(BedErr::skipped_obx);
  }
  if (wave && pending < rows.size()) count(BedErr::no_period, rows.size() - pending);
}

// The rows of the consecutive OBRs [first, last) of one bed kind (one batch); returns how many were stored.
// frugal: ISS-164  phase 1 walks every OBR (walk()); phase 2 writes the message columns once (Bulk over all rows), opens
// one Run for all rows and, per OBR in segment order, resolves OBR-7, OBR-8, then each row's OBX-14 (the fold stream order
// of the per-OBR path) and bulk-writes the OBR columns
std::size_t BedRowBuilder::oru(const bed_detail::Obr* first, const bed_detail::Obr* last, const Header& h, int& seq,
                               std::size_t len, ObxPat* pat) {
  const Message& m = msg_;
  const Separators& sp = m.separators();
  const KindSpec& k = *first->spec;
  RecordBatch& b = out_.bed[first->bed];
  const int kind = b.kind();
  const Table* ct = k.channel_type_table != kNone ? &prof_->tables[k.channel_type_table] : nullptr;
  const bool wave = k.rows == KindSpec::Rows::per_sample_obx;
  const bool alarm = kind == HL7C_KIND_BED_ALARM;
  std::vector<bed_detail::ObxRow>& rows = obx_rows_;
  rows.clear();
  obr_rows_.clear();
  for (const bed_detail::Obr* ob = first; ob != last; ++ob) {
    obr_rows_.push_back(rows.size());
    walk(*ob, ob == first ? pat : nullptr);
  }
  obr_rows_.push_back(rows.size());

  // frugal: ISS-144 (W3-W5): whole OBX-3/4/21/6/7/8/11, status, obx_seg, value_text / samples_text; no extras
  // frugal: ISS-153  the OBR-constant columns once for all rows of an OBR (bulk), then the per-OBX columns per row
  // frugal: ISS-161  the per-OBX columns through a Run pre-sized for the rows; string data bound = the summed lengths
  // of the OBX fields each column takes
  // frugal: ISS-164  the message columns once for all rows of the group; end_rows checks every column once per group
  const std::size_t total = rows.size();
  std::array<std::size_t, kFields> bytes{};
  for (const bed_detail::ObxRow& x : rows) {
    bytes[f_value_type] += x.f[2].size();
    bytes[f_obx_id] += x.f[3].size();
    bytes[f_obx_subid] += x.f[4].size();
    bytes[f_value_text] += x.f[5].size();
    bytes[f_unit] += x.f[6].size();
    bytes[f_ref_range] += x.f[7].size();
    bytes[f_abnormal_flag] += x.f[8].size();
    bytes[f_status] += x.f[11].size();
    bytes[f_obx_instance_id] += x.f[21].size();
  }
  bytes[f_samples_text] = bytes[f_value_text];
  bytes[f_channel] = bytes[f_channel_type] = bytes[f_obx_id];  // a guess from OBX-3, not a bound: a longer value grows
  std::optional<Run> run;
  if (total) {
    Bulk w(b, kind, trusted_, total, preset_);
    put_bed_common(w, h, len);
    const Layout& l = layout(kind);  // the OBR columns are bulk-written per OBR below: not the Run's
    for (const F f : {f_src, f_service, f_service_code, f_obr_start_ns, f_obr_end_ns})
      if (l.pos[f] != kNoCol) preset_[l.pos[f]] = 1;
    run.emplace(b, kind, trusted_, total, preset_, run_, bytes);
  }
  std::size_t n = 0;
  auto channel_type = [&](std::string_view name) {
    const std::vector<std::string>* row = ct->find(name);
    return row && !row->empty() ? std::string_view((*row)[0]) : std::string_view(k.channel_type_default);
  };
  // an OBR's start: OBR-7, OBR-8 (before its rows' OBX-14), then its n rows of the OBR columns (bulk)
  auto obr_begin = [&](const bed_detail::Obr& ob, std::size_t rn) {
    const std::size_t obr = ob.at;
    const std::string_view o4 = m.field(obr, 4);  // frugal: ISS-144 (W4): `service` = OBR-4 whole
    const bool robr = m.has_rep(obr);  // frugal: ISS-163
    const std::string_view src = first_rep(robr, m.field(obr, 21));
    const Tm obr_start = time(m.field(obr, 7));
    // frugal: ISS-143 (W11): an empty OBR-8 means OBR-7 (end = start)
    const std::string_view o8 = m.field(obr, 8);
    const Tm obr_end = nul(comp(robr ? o8.substr(0, o8.find(sp.rep)) : o8, 1, sp.comp)).empty() ? obr_start : time(o8);
    if (pat && &ob == first) pat->obr_time = obr_start;
    if (rn == 0) return;
    Bulk w(b, kind, trusted_, rn, preset_, true);
    w.field(f_src, src);
    w.field(f_service, o4);
    w.field(f_service_code, comp(first_rep(robr, o4), 1, sp.comp));
    w.ts(f_obr_start_ns, obr_start.ns);
    w.ts(f_obr_end_ns, obr_end.ns);
  };
  const std::size_t nobr = static_cast<std::size_t>(last - first);
  for (std::size_t r = 0, oi = 0;; ++r) {
    for (; oi < nobr && obr_rows_[oi] == r; ++oi) obr_begin(first[oi], obr_rows_[oi + 1] - r);
    if (r == total) break;
    Run& w = *run;
    bed_detail::ObxRow& x = rows[r];
    const std::size_t j = x.at;
    w.row(n);
    w.i32(f_seq, seq++);
    w.field(f_value_type, first_rep(x.rep, x.f[2]));
    const std::string_view o3 = x.f[3];
    const std::string_view f3 = nul(first_rep(x.rep, o3));
    // frugal: ISS-154  channel and channel_type from the OBX-3 cache; a cached failing recipe counts `recipe` on each row
    // frugal: ISS-162  the entry found in the walk (nul() only empties `""`, so a non-empty f3 is the walk's key)
    bed_detail::Obx3* e = nullptr;
    if (f3.empty()) {
      count(BedErr::empty_channel);
    } else if (const std::uint32_t ei = x.e3 != bed_detail::kObx3Unset ? x.e3 : (x.e3 = obx3(f3)); ei != bed_detail::kObx3None) {
      e = &obx3_[ei];
      if (!e->ok) count(BedErr::recipe);
    }
    const std::string_view name = e && e->ok ? std::string_view(e->name) : std::string_view();
    w.field(f_obx_id, o3);
    w.field(f_obx_subid, x.f[4]);
    w.field(f_obx_instance_id, x.f[21]);
    if (e && e->ok && e->name_utf8) w.ptext(f_channel, name);  // frugal: ISS-163  validated once at cache insert
    else w.str(f_channel, name);
    if (ct) {
      if (e && e->ct_kind != &k) {
        e->ct = channel_type(name);
        e->ct_kind = &k;
      }
      w.ptext(f_channel_type, e ? e->ct : channel_type(name));
    }
    w.field(f_unit, x.f[6]);
    w.field(f_ref_range, x.f[7]);
    w.field(f_abnormal_flag, x.f[8]);
    w.field(f_status, x.f[11]);
    w.i32(f_obx_seg, static_cast<std::int32_t>(j));
    w.ts(f_obx_time_ns, time(x.f[14]).ns);
    const std::string_view f5 = nul(x.f[5]);
    if (alarm) {
      w.field(f_value_text, f5);  // the alarm text (Q17)
    } else if (!wave) {
      // value: the first token (split on rep and comp, the decode_floats rules); value_text unless it is exact and alone
      std::size_t e = 0;
      while (e < f5.size() && f5[e] != sp.rep && f5[e] != sp.comp) ++e;
      const std::string_view t = f5.substr(0, e);
      if (f5.empty()) {
        ++rep_.numbers.empty;
      } else {
        float v;
        const unsigned st = t.empty() ? detail::fs_bad : detail::float_token(t.data(), t.size(), v);
        if (st == detail::fs_bad) ++rep_.numbers.bad;
        else w.f32(f_value, v);
        rep_.numbers.rounded += st == detail::fs_rounded;
        rep_.numbers.too_wide += st == detail::fs_too_wide;
        if (st != detail::fs_ok || e < f5.size()) w.field(f_value_text, f5);
      }
    } else {
      w.f32(f_sample_period_ms, x.period);
      bool inexact = false;  // a non-numeric or inexact token: samples_text = OBX-5 whole
      // frugal: ISS-152  fast path: decode_floats straight into the list items when every token stores (no empty or bad token);
      // otherwise the items are dropped and the per-token loop below decides (NaN placeholders, empty/bad counts)
      const std::size_t nt = f5.empty() ? 0 : sample_tokens(f5, sp.rep, sp.comp);
      float* const out = nt ? w.grow_f32(f_samples, nt) : nullptr;
      NumberCount c;
      if (out && decode_floats(f5, sp, out, nt, c) == nt && c.bad == 0) {
        rep_.numbers.rounded += c.rounded;
        rep_.numbers.too_wide += c.too_wide;
        inexact = c.rounded || c.too_wide;
      } else if (f5.empty()) {
        ++rep_.numbers.empty;
      } else {
        if (out) w.trim_f32(f_samples, nt);
        for (std::size_t p = 0;;) {
          std::size_t e = p;
          while (e < f5.size() && f5[e] != sp.rep && f5[e] != sp.comp) ++e;
          const std::string_view t = f5.substr(p, e - p);
          float v = std::numeric_limits<float>::quiet_NaN();
          if (t.empty()) {
            ++rep_.numbers.empty;
          } else {
            float r;
            const unsigned st = detail::float_token(t.data(), t.size(), r);
            if (st != detail::fs_bad) v = r;
            rep_.numbers.bad += st == detail::fs_bad;
            rep_.numbers.rounded += st == detail::fs_rounded;
            rep_.numbers.too_wide += st == detail::fs_too_wide;
            inexact = inexact || st != detail::fs_ok;
          }
          w.push_f32(f_samples, v);
          if (e >= f5.size()) break;
          p = e + 1;
        }
      }
      if (inexact) w.field(f_samples_text, f5);
    }
    w.end();
    ++n;
  }
  if (run) {
    run->close();
    b.end_rows(n);
  }
  return n;
}

// frugal: REQ-068
BedRowBuilder::Outcome BedRowBuilder::add(std::string_view msg, std::int64_t source_offset) {
  Outcome o;
  ++rep_.messages;
  const TimeResolver saved = tres_;
  auto reject = [&](BedErr e) {
    o.err = e;
    count(e);
    tres_ = saved;  // a rejected message does not advance the fold stream
    // frugal: ISS-146 (DV-22/DV-37): the rejected message is kept whole in message_error
    put_message(out_.message_error, msg, source_offset, e, e != BedErr::utf8 && e != BedErr::parse);
    return o;
  };
  if (!valid_utf8(msg)) return reject(BedErr::utf8);
  if (!parse(msg, msg_).ok() || msg_.segment_count() == 0 || !msg_.is_segment(0, kMsh)) return reject(BedErr::parse);
  const Message& m = msg_;
  {  // frugal: ISS-151  a non-ASCII separator byte can cut a sequence: field slices are trusted only with ASCII ones
    const Separators& s = m.separators();
    trusted_ = ((static_cast<unsigned char>(s.field) | static_cast<unsigned char>(s.comp) | static_cast<unsigned char>(s.rep) |
                 static_cast<unsigned char>(s.esc) | static_cast<unsigned char>(s.sub)) & 0x80) == 0;
    // frugal: ISS-154  the OBX-3 cache holds results for one component separator, at most kDefaultMemoEntries texts
    // frugal: ISS-164  so do the header recipe and dispatch memos
    const bool sep = s.comp != obx3_comp_;
    if (sep || obx3_.size() >= kDefaultMemoEntries) obx3_clear();
    for (bed_detail::TextMemo<bed_detail::HdrRes>& hm : hmemo_)
      if (sep || hm.e.size() >= kDefaultMemoEntries) hm.clear();
    if (sep || disp_.e.size() >= kDefaultMemoEntries) disp_.clear();
    obx3_comp_ = s.comp;
  }
  Header h;
  std::size_t first_obr = kNoCol;
  bool obx_early = false;
  // frugal: ISS-163  one exact tag per segment (tags_), compared inline here and in oru()
  const std::size_t nseg = m.segment_count();
  tags_.resize(nseg);
  tags_[0] = kMsh;
  for (std::size_t i = 1; i < nseg; ++i) {
    const std::uint32_t t = tags_[i] = m.exact_tag(i);
    if (t == kMsh) return reject(BedErr::multiple_msh);
    if (t == kPid) {
      if (h.pid == kNoCol) h.pid = i;
    } else if (t == kPv1) {
      if (h.pv1 == kNoCol) h.pv1 = i;
    } else if (t == kEvn) {
      if (h.evn == kNoCol) h.evn = i;
    } else if (t == kObr) {
      if (first_obr == kNoCol) first_obr = i;
    } else if (t == kObx && first_obr == kNoCol) {
      obx_early = true;
    }
  }
  const bed_detail::Disp md = dispatch(nseg);  // frugal: ISS-164
  const std::string_view mkind = md.kind;
  const KindSpec* mspec = md.spec;
  const bool adt = mspec && mspec->family == KindSpec::Family::adt;
  if (adt && h.pid == kNoCol) return reject(BedErr::missing_pid);  // frugal: ISS-137 (Q36)
  {
    const std::string_view c = m.field(0, 10);
    o.control_id.assign(m.has_rep(0) ? c.substr(0, c.find(m.separators().rep)) : c);
  }

  std::vector<bed_detail::Obr>& obrs = obrs_;  // the OBRs of an emitted bed kind (per OBR dispatch, Q19)
  obrs.clear();
  bool unrouted = false;  // frugal: ISS-146: an unknown dispatch -> one message_unrouted row
  if (!adt) {
    if (first_obr == kNoCol) {
      const bool delayed = mspec && mspec->family == KindSpec::Family::patient;
      count(delayed ? BedErr::delayed_kind : BedErr::unknown_kind);
      unrouted = !delayed;
    }
    for (std::size_t i = first_obr; first_obr != kNoCol && i < nseg; ++i) {
      if (tags_[i] != kObr) continue;
      std::size_t end = i + 1;
      while (end < nseg && tags_[end] != kObr) ++end;
      const KindSpec* k = dispatch(i).spec;  // frugal: ISS-164
      if (!k || k->family == KindSpec::Family::adt) {
        count(BedErr::unknown_kind);
        unrouted = true;
      } else if (k->family == KindSpec::Family::patient) {
        count(BedErr::delayed_kind);
      } else if (const auto it = std::find(bed_specs_.begin(), bed_specs_.end(), k); it != bed_specs_.end()) {
        obrs.push_back({i, end, k, static_cast<std::size_t>(it - bed_specs_.begin())});
      }
      i = end - 1;
    }
  }
  o.kind.assign(adt || obrs.empty() ? mkind : std::string_view(obrs[0].spec->name));
  if (unrouted) put_message(out_.message_unrouted, msg, source_offset, BedErr::unknown_kind, true);
  const bool want_adt = adt && (opt_.adt || (opt_.patient_to_bed && mspec->map_header));
  if (!want_adt && obrs.empty()) return o;  // nothing to emit: counted above
  if (obx_early) count(BedErr::obx_before_obr);
  if (h.pv1 == kNoCol) count(BedErr::missing_segment);
  header(h);
  h.offset = source_offset;

  const ObxPat none;
  if (adt) {
    const char cs = m.separators().comp;
    const Tm et = h.evn != kNoCol ? time(m.field(h.evn, 2)) : Tm{};
    // frugal: ISS-144 (W10, DV-24): event_code = MSH-9 c2 else EVN-1 (Q22); also on the patient_to_bed row (F11)
    const std::string_view msh = nul(comp(first_rep(m.has_rep(0), h.hl7_type), 2, cs));
    const std::string_view evn =
        h.evn != kNoCol ? nul(comp(first_rep(m.has_rep(h.evn), m.field(h.evn, 1)), 1, cs)) : std::string_view();
    h.event_code = !msh.empty() ? msh : evn;
    if (opt_.adt) {
      Row w(out_.adt_events, HL7C_KIND_PATIENT_ADT_EVENT, trusted_);
      put_bed_common(w, h, msg.size());
      w.i32(f_seq, 0);
      w.field(f_event_code, h.event_code);
      w.ts(f_event_time_ns, et.ns);
      w.i16(f_event_tz_offset_min, et.off);
      w.str(f_patient_id, h.mrn);
      w.str(f_visit_id, !h.visit18.empty() ? std::string_view(h.visit18) : h.pv119);
      w.str(f_visit_id_pid18, h.visit18);
      w.field(f_visit_id_pv119, h.pv119);
      if (h.pv1 != kNoCol) {  // PV1-6 prior location (Q23)
        const std::string_view p6raw = m.field(h.pv1, 6);
        w.field(f_prior_bed_raw, p6raw);
        if (const std::string_view p6 = nul(first_rep(m.has_rep(h.pv1), p6raw)); !p6.empty())
          if (const bed_detail::HdrRes* r = hrecipe(kHdrPv13, p6)) {  // frugal: ISS-164
            w.str(f_prior_hospital, r->out[0]);
            w.str(f_prior_bed_unit, r->out[1]);
            w.str(f_prior_bed_id, r->out[2]);
          }
      }
      w.end();
      o.rows = 1;
      ++rep_.rows[mspec->name];
    }
    if (opt_.patient_to_bed && mspec->map_header) {  // frugal: ISS-145: no pid, no observation (the event row is kept)
      if (!nul(h.mrn).empty()) put_p2b(h, P2bSource::adt, nullptr, none, h.msh_time, 0);
      else ++rep_.patient_to_bed.dropped_no_pid;
    }
    return o;
  }

  // bed-centric: rows per OBR, the OBX codes of the first `obx_codes` OBR, then the observations
  ObxPat pat;
  bool header_obs = false, codes = false;
  int seq = 0;
  // frugal: ISS-164  consecutive OBRs of one bed kind are one group (one oru call); the first OBR of a group scans the codes
  for (std::size_t g = 0; g < obrs.size();) {
    std::size_t e = g + 1;
    while (e < obrs.size() && obrs[e].bed == obrs[g].bed) ++e;
    const KindSpec& spec = *obrs[g].spec;
    const bool scan = spec.map_obx_codes && !codes;
    codes = codes || scan;
    header_obs = header_obs || spec.map_header;
    const std::size_t n = oru(obrs.data() + g, obrs.data() + e, h, seq, msg.size(), scan ? &pat : nullptr);
    o.rows += n;
    rep_.rows[spec.name] += n;
    g = e;
  }
  // frugal: ISS-145 (DV-11, DV-12/DV-36, O-5): each observation needs a non-empty patient id from its own source (PID-3
  // for source 1, the OBX mrn code for source 2); one without is dropped and counted, the bed rows stay. Two non-empty ids
  // that differ count pid_conflict and both observations are kept.
  if (opt_.patient_to_bed) {
    const std::string_view pid_id = h.pid != kNoCol ? nul(h.mrn) : std::string_view();
    const std::string_view obx_id = pat.mrn ? nul(*pat.mrn) : std::string_view();
    int pseq = 0;
    if (header_obs) {
      if (!pid_id.empty()) put_p2b(h, P2bSource::pid, nullptr, pat, h.msh_time, pseq++);
      else ++rep_.patient_to_bed.dropped_no_pid;
    }
    if (pat.found) {
      if (!obx_id.empty()) put_p2b(h, P2bSource::obx, &pat, pat, pat.obr_time, pseq++);
      else ++rep_.patient_to_bed.dropped_no_pid;
    }
    if (!pid_id.empty() && !obx_id.empty() && pid_id != obx_id) ++rep_.patient_to_bed.pid_conflict;
  }
  return o;
}

}  // namespace hl7core
