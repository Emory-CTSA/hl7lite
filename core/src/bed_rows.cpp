// Bed-centric row builder (ISS-131 / H2, REQ-068). Semantics: core/include/hl7core/bed_rows.hpp, docs/HL7CORE_PY.md.
#include "hl7core/bed_rows.hpp"

#include <algorithm>
#include <array>
#include <cctype>
#include <cmath>
#include <limits>
#include <stdexcept>
#include <utility>

#include "hl7core/text.hpp"

namespace hl7core {

namespace {

// Every column of the generated bed_* / patient_to_bed kinds, by name; a Layout maps them to column indexes.
#define HL7CORE_BED_FIELDS(X)                                                                                              \
  X(msg_time_ns) X(msg_tz_offset_min) X(control_id) X(seq) X(hl7_type) X(profile) X(msg_profile) X(deployment) X(source_app) \
  X(hospital) X(bed_unit) X(bed_id) X(hospital_pv1) X(hospital_msh4) X(bed_raw) X(source_offset) X(source_length) X(src)     \
  X(service_code) X(service_name) X(obr_start_ns) X(obr_end_ns) X(obx_time_ns) X(channel) X(channel_id) X(channel_type)       \
  X(value_type) X(value) X(unit) X(ref_range) X(abnormal_flag) X(channel_id_obx4_21) X(channel_id_obx3) X(code)              \
  X(sample_period_ms) X(nsamp) X(samples) X(event_code) X(event_code_msh) X(event_code_evn) X(event_time_ns)                 \
  X(event_tz_offset_min) X(patient_id) X(visit_id) X(visit_id_pid18) X(visit_id_pv119) X(prior_hospital) X(prior_bed_unit)   \
  X(prior_bed_id) X(given_name) X(family_name) X(middle_initial) X(patient_class) X(time_ns) X(source) X(patient_id_pid)    \
  X(patient_id_obx) X(extras)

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
      }
    }
    return ls;
  }();
  return all[static_cast<std::size_t>(kind)];
}

struct Extra {
  std::string_view segment;
  std::int32_t set_id, field, component;
  std::string_view raw;
};

// One row: values by logical field; unwritten nullable columns get null, lists and extras close empty.
class Row {
 public:
  Row(RecordBatch& b, int kind) : b_(b), l_(layout(kind)), done_(b.column_count(), 0) {}
  bool has(F f) const { return l_.pos[f] != kNoCol; }
  void str(F f, std::string_view v) {  // "" -> null in a nullable column
    if (!has(f)) return;
    const std::size_t c = l_.pos[f];
    if (v.empty() && b_.column(c).desc.nullable) b_.append_null(c);
    else b_.append_bytes(c, v);
    done_[c] = 1;
  }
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
  void push_f32(F f, float v) {
    if (has(f)) b_.list_push_f32(l_.pos[f], v);
  }
  void extra(std::int32_t set_id, std::int32_t component, std::string_view raw) { ex_.push_back({"OBX", set_id, 5, component, raw}); }
  void msh_extra(std::int32_t field, std::string_view raw) { ex_.push_back({"MSH", 1, field, 0, raw}); }  // Q-H2-9
  void end() {
    if (has(f_extras)) {
      for (const Extra& e : ex_) b_.list_push_extra(l_.pos[f_extras], e.segment, e.set_id, e.field, 0, e.component, 0, e.raw);
    }
    for (std::size_t c = 0; c < done_.size(); ++c) {
      if (done_[c]) continue;
      const hl7c_type t = b_.column(c).desc.type;
      if (t == HL7C_T_LIST || t == HL7C_T_EXTRAS) b_.end_list(c);
      else b_.append_null(c);  // throws for a non-nullable column: a builder bug
    }
    b_.end_row();
  }

 private:
  RecordBatch& b_;
  const Layout& l_;
  std::vector<std::uint8_t> done_;
  std::vector<Extra> ex_;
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

const Result* BedRowBuilder::recipe(std::string_view set, std::string_view text) {
  const std::uint32_t i = res_.find(set);
  if (i == kNone) return nullptr;  // the profile has no such recipe set: nulls, not counted
  const Result& r = res_.resolve(i, text, msg_.separators());
  if (r.ok()) return &r;
  count(BedErr::recipe);
  return nullptr;
}

BedRowBuilder::Tm BedRowBuilder::time(std::string_view field) {
  Tm out;
  const std::string_view s = comp(first_rep(field), 1, msg_.separators().comp);
  if (s.empty()) return out;
  const TimeValue v = tp_.parse(s);
  if (!v.ok()) {
    ++rep_.time[time_err_name(v.err)];
    return out;
  }
  if (s.find_first_of("+-") == std::string_view::npos) {  // offset-less: moved through a gap when the wall time differs
    std::string w(s);
    const int m = v.offset_minutes < 0 ? -v.offset_minutes : v.offset_minutes;
    w += v.offset_minutes < 0 ? '-' : '+';
    w += static_cast<char>('0' + m / 600);
    w += static_cast<char>('0' + m / 60 % 10);
    w += static_cast<char>('0' + m % 60 / 10);
    w += static_cast<char>('0' + m % 10);
    const TimeValue e = tp_.parse(w);
    if (e.ok() && e.utc_ns != v.utc_ns) ++rep_.time["gap_shifted"];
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
  Tm msh_time;
  std::string_view hl7_type, control_id, msg_profile, deployment, source_app, msh4, bed_raw, patient_class, pv119;
  std::string_view msh_full[4];  // full text of MSH-3/4/11/21 when it has more than one component or repetition (Q-H2-9)
  std::string hospital, unit, bed;  // pv1_3 outputs
  std::string mrn, last, first, middle, visit18;
};

// The OBX vendor patient codes of one OBR (hl7lite extract_pid_from_obx: the first value of each role).
struct ObxPat {
  bool found = false;  // at least one OBX carried a code of the vendor's table
  std::optional<std::string_view> mrn, visit, first, last, middle;
  Tm obr_time;
};

}  // namespace bed_detail

namespace {

constexpr int kMshFull[4] = {3, 4, 11, 21};

void put_msh_extras(Row& w, const bed_detail::Header& h) {
  for (int i = 0; i < 4; ++i)
    if (!h.msh_full[i].empty()) w.msh_extra(kMshFull[i], h.msh_full[i]);
}

void put_bed_common(Row& w, const bed_detail::Header& h, const Profile& p, int seq, std::int64_t off, std::size_t len) {
  put_msh_extras(w, h);
  w.ts(f_msg_time_ns, h.msh_time.ns);
  w.i16(f_msg_tz_offset_min, h.msh_time.off);
  w.str(f_control_id, h.control_id);
  w.i32(f_seq, seq);
  w.str(f_hl7_type, h.hl7_type);
  w.str(f_profile, p.name);
  w.str(f_msg_profile, h.msg_profile);
  w.str(f_deployment, h.deployment);
  w.str(f_source_app, h.source_app);
  w.str(f_hospital, h.hospital);
  w.str(f_bed_unit, h.unit);
  w.str(f_bed_id, h.bed);
  w.str(f_hospital_pv1, h.hospital);
  w.str(f_hospital_msh4, h.msh4);
  w.str(f_bed_raw, h.bed_raw);
  w.i64(f_source_offset, off);
  w.i32(f_source_length, static_cast<std::int32_t>(len));
}

}  // namespace

void BedRowBuilder::header(Header& h) {
  const Message& m = msg_;
  const char cs = m.separators().comp;
  h.msh_time = time(m.field(0, 7));
  h.hl7_type = m.field(0, 9);
  h.control_id = first_rep(m.field(0, 10));
  h.source_app = comp(first_rep(m.field(0, 3)), 1, cs);
  h.msh4 = comp(first_rep(m.field(0, 4)), 1, cs);
  h.deployment = comp(first_rep(m.field(0, 11)), 1, cs);
  h.msg_profile = comp(first_rep(m.field(0, 21)), 1, cs);
  for (int i = 0; i < 4; ++i) {  // Q-H2-9
    const std::string_view f = m.field(0, static_cast<std::size_t>(kMshFull[i]));
    if (f.find(cs) != std::string_view::npos || f.find(m.separators().rep) != std::string_view::npos) h.msh_full[i] = f;
  }
  if (h.pv1 != kNoCol) {
    h.bed_raw = first_rep(m.field(h.pv1, 3));
    if (!h.bed_raw.empty())
      if (const Result* r = recipe("pv1_3", h.bed_raw)) {
        h.hospital.assign(r->get("hospital"));
        h.unit.assign(r->get("unit"));
        h.bed.assign(r->get("bed"));
      }
    h.patient_class = comp(first_rep(m.field(h.pv1, 2)), 1, cs);
    h.pv119 = comp(first_rep(m.field(h.pv1, 19)), 1, cs);
  }
  if (h.pid != kNoCol) {
    if (const Result* r = recipe("pid_3", select_rep("pid_3", m.field(h.pid, 3)))) h.mrn.assign(r->get("mrn"));
    const std::string_view p5 = select_rep("pid_5", m.field(h.pid, 5));
    if (const Result* r = recipe("pid_5", p5)) {
      h.last.assign(r->get("last_name"));
      h.first.assign(r->get("first_name"));
      h.middle.assign(r->get("middle_initial"));
    } else {
      h.middle.assign(comp(p5, 3, cs));  // PID-5 component 3 (Q29) when the recipe fails
    }
    if (const Result* r = recipe("pid_18", first_rep(m.field(h.pid, 18)))) h.visit18.assign(r->get("visit"));
  }
}

// The vendor (Resolver::vendor_for) patient codes among the OBX of one OBR, matched on the obx_3 `code` output.
void BedRowBuilder::obx_codes(std::size_t obr, std::size_t end, ObxPat& p) {
  const Message& m = msg_;
  const Vendor* v = res_.vendor_for(m);
  if (!v) return;
  const std::uint32_t o3 = res_.find("obx_3");
  if (o3 == kNone) return;
  for (std::size_t j = obr + 1; j < end; ++j) {
    if (!m.is_segment(j, kObx)) continue;
    const std::string_view f3 = m.field(j, 3);
    const std::size_t r = f3.find(m.separators().rep);
    const Result& res = res_.resolve(o3, r == std::string_view::npos ? f3 : f3.substr(0, r), m.separators());
    if (!res.ok()) continue;  // counted when the row is built
    const std::string_view code = res.get("code");
    if (code.empty()) continue;
    std::string_view val = m.field(j, 5);
    if (const std::size_t k = val.find(m.separators().rep); k != std::string_view::npos) val = val.substr(0, k);
    auto take = [&](const char* role, std::optional<std::string_view>& slot, bool name) {
      const std::string_view c = v->code(role);
      if (c.empty() || c != code) return false;
      p.found = true;
      if (!slot) slot = name ? name_or_empty(val) : val;
      return true;
    };
    if (take("mrn", p.mrn, false) || take("visit", p.visit, false) || take("first_name", p.first, true) ||
        take("last_name", p.last, true) || take("middle_initial", p.middle, true))
      continue;
    if (const std::string_view c = v->code("name"); !c.empty() && c == code) {  // last^first^middle (R-21)
      p.found = true;
      const char cs = m.separators().comp;
      if (!p.last) p.last = name_or_empty(comp(val, 1, cs));
      if (!p.first) p.first = name_or_empty(comp(val, 2, cs));
      if (!p.middle) p.middle = name_or_empty(comp(val, 3, cs));
    }
  }
}

// One patient_to_bed observation. pat: the source of the patient columns (null: the header's PID); cand: the OBX codes
// of the message (patient_id_obx on every row, Q9).
void BedRowBuilder::put_p2b(const Header& h, P2bSource src, const ObxPat* pat, const ObxPat& cand, const Tm& t, int seq) {
  Row w(out_.patient_to_bed, HL7C_KIND_PATIENT_TO_BED);
  put_msh_extras(w, h);
  w.str(f_hospital, h.hospital);
  w.str(f_bed_unit, h.unit);
  w.str(f_bed_id, h.bed);
  std::string_view pid, visit;
  if (pat) {
    pid = pat->mrn.value_or(std::string_view());
    visit = pat->visit.value_or(std::string_view());
    w.str(f_patient_id, pid);
    w.str(f_visit_id, visit);
    w.str(f_given_name, pat->first.value_or(std::string_view()));
    w.str(f_family_name, pat->last.value_or(std::string_view()));
    w.str(f_middle_initial, pat->middle.value_or(std::string_view()));
  } else {
    pid = h.mrn;
    visit = !h.visit18.empty() ? std::string_view(h.visit18) : h.pv119;
    w.str(f_patient_id, pid);
    w.str(f_visit_id, visit);
    w.str(f_visit_id_pid18, h.visit18);
    w.str(f_visit_id_pv119, h.pv119);
    w.str(f_given_name, h.first);
    w.str(f_family_name, h.last);
    w.str(f_middle_initial, h.middle);
  }
  w.str(f_patient_class, h.patient_class);
  w.ts(f_time_ns, t.ns);
  w.u8(f_source, static_cast<std::uint8_t>(src));
  w.str(f_control_id, h.control_id);
  w.i32(f_seq, seq);
  w.str(f_patient_id_pid, h.mrn);
  w.str(f_patient_id_obx, cand.mrn.value_or(std::string_view()));
  w.end();
  ++rep_.patient_to_bed.obs;
  if (pid.empty()) ++rep_.patient_to_bed.null_pid;
  if (!t.ns) ++rep_.patient_to_bed.null_time;
}

// The rows of one OBR of a bed kind; returns how many were stored.
std::size_t BedRowBuilder::oru(std::size_t obr, std::size_t end, const KindSpec& k, std::size_t bed_index, const Header& h,
                               int& seq, std::int64_t off, std::size_t len, Tm& obr_start) {
  const Message& m = msg_;
  const Separators& sp = m.separators();
  RecordBatch& b = out_.bed[bed_index];
  const int kind = b.kind();
  const std::string_view o4 = first_rep(m.field(obr, 4));
  const std::string_view src = first_rep(m.field(obr, 21));
  obr_start = time(m.field(obr, 7));
  // frugal: ISS-143 (W11): an empty OBR-8 means OBR-7 (end = start)
  const Tm obr_end = comp(m.field(obr, 8).substr(0, m.field(obr, 8).find(sp.rep)), 1, sp.comp).empty() ? obr_start : time(m.field(obr, 8));
  const Table* ct = k.channel_type_table != kNone ? &prof_->tables[k.channel_type_table] : nullptr;
  const bool wave = k.rows == KindSpec::Rows::per_sample_obx;
  const bool alarm = kind == HL7C_KIND_BED_ALARM;

  struct Obx {
    std::size_t at;
    std::int32_t ordinal;
    std::optional<float> period;  // waveform: sample_period_ms of this row
  };
  // the message-wide 1-based OBX ordinal of the OBR's first OBX
  std::int32_t ordinal = 0;
  for (std::size_t j = 0; j <= obr; ++j) ordinal += m.is_segment(j, kObx);
  std::vector<Obx> rows;
  // frugal: ISS-143 (F1/F10/F18): a period OBX applies to the sample OBX since the previous period OBX; samples after the last
  // one get a null period (counted no_period); the value is converted to ms by the period OBX's OBX-6 unit.
  std::size_t pending = 0;  // rows[pending..] have no period yet
  for (std::size_t j = obr + 1; j < end; ++j) {
    if (!m.is_segment(j, kObx)) continue;
    ++ordinal;
    if (!wave) {
      rows.push_back({j, ordinal, {}});
      continue;
    }
    // waveform: the period OBX (name contains the marker) and the sample OBX (OBX-2 == sample_value_type)
    const std::string_view f3 = first_rep(m.field(j, 3));
    const Result* r3 = k.sample_period_contains.empty() || f3.empty() ? nullptr : &res_.resolve("obx_3", f3, sp);
    if (r3 && r3->ok() && r3->get("name").find(k.sample_period_contains) != std::string_view::npos) {
      const std::string_view t = comp(first_rep(m.field(j, 5)), 1, sp.comp);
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
        const std::string_view f6 = first_rep(m.field(j, 6));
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
    if (k.sample_value_type.empty() || first_rep(m.field(j, 2)) == k.sample_value_type) rows.push_back({j, ordinal, {}});
    else count(BedErr::skipped_obx);
  }
  if (wave && pending < rows.size()) count(BedErr::no_period, rows.size() - pending);

  std::size_t n = 0;
  for (const Obx& x : rows) {
    const std::size_t j = x.at;
    Row w(b, kind);
    put_bed_common(w, h, *prof_, seq++, off, len);
    w.str(f_src, src);
    w.str(f_service_code, comp(o4, 1, sp.comp));
    w.str(f_service_name, comp(o4, 2, sp.comp));
    w.ts(f_obr_start_ns, obr_start.ns);
    w.ts(f_obr_end_ns, obr_end.ns);
    w.str(f_value_type, first_rep(m.field(j, 2)));
    const std::string_view f3 = first_rep(m.field(j, 3));
    std::string name, code;
    if (f3.empty()) {
      count(BedErr::empty_channel);
    } else if (const Result* r = recipe("obx_3", f3)) {
      name.assign(r->get("name"));
      code.assign(r->get("code"));
    }
    if (alarm) {
      w.str(f_code, f3);  // OBX-3 as written (R1)
    } else {
      w.str(f_channel, name);
    }
    std::string cid(first_rep(m.field(j, 4)));
    cid += ':';
    cid += first_rep(m.field(j, 21));
    if (!alarm) w.str(f_channel_id, cid);
    w.str(f_channel_id_obx4_21, cid);
    w.str(f_channel_id_obx3, code);
    if (ct) {
      const std::vector<std::string>* row = ct->find(name);
      w.str(f_channel_type, row && !row->empty() ? std::string_view((*row)[0]) : std::string_view(k.channel_type_default));
    }
    if (const std::string_view f6 = first_rep(m.field(j, 6)); !f6.empty())
      if (const Result* r = recipe("obx_6", f6)) w.str(f_unit, r->get("uom"));
    w.str(f_ref_range, first_rep(m.field(j, 7)));
    w.str(f_abnormal_flag, first_rep(m.field(j, 8)));
    w.ts(f_obx_time_ns, time(m.field(j, 14)).ns);
    const std::string_view f5 = m.field(j, 5);
    if (alarm) {
      if (!f5.empty()) w.extra(x.ordinal, 0, f5);  // value_text: alarm text has no column (Q17)
    } else if (!wave) {
      // value: the first token (split on rep and comp, the decode_floats rules); exact text in extras unless it is exact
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
        if (st != detail::fs_ok || e < f5.size()) w.extra(x.ordinal, 0, f5);
      }
    } else {
      w.f32(f_sample_period_ms, x.period);
      std::int32_t ns = 0;
      if (f5.empty()) {
        ++rep_.numbers.empty;
      } else {
        for (std::size_t p = 0;; ++ns) {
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
            if (st != detail::fs_ok) w.extra(x.ordinal, ns + 1, t);  // samples_text.<ns>
          }
          w.push_f32(f_samples, v);
          if (e >= f5.size()) {
            ++ns;
            break;
          }
          p = e + 1;
        }
      }
      w.i32(f_nsamp, ns);
    }
    w.end();
    ++n;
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
    return o;
  };
  if (!valid_utf8(msg)) return reject(BedErr::utf8);
  if (!parse(msg, msg_).ok() || msg_.segment_count() == 0 || !msg_.is_segment(0, kMsh)) return reject(BedErr::parse);
  const Message& m = msg_;
  Header h;
  std::size_t first_obr = kNoCol;
  bool obx_early = false;
  for (std::size_t i = 1; i < m.segment_count(); ++i) {
    if (m.is_segment(i, kMsh)) return reject(BedErr::multiple_msh);
    if (m.is_segment(i, kPid)) {
      if (h.pid == kNoCol) h.pid = i;
    } else if (m.is_segment(i, kPv1)) {
      if (h.pv1 == kNoCol) h.pv1 = i;
    } else if (m.is_segment(i, kEvn)) {
      if (h.evn == kNoCol) h.evn = i;
    } else if (m.is_segment(i, kObr)) {
      if (first_obr == kNoCol) first_obr = i;
    } else if (m.is_segment(i, kObx) && first_obr == kNoCol) {
      obx_early = true;
    }
  }
  const std::string_view mkind = res_.kind_for(m);
  const KindSpec* mspec = prof_->kind(mkind);
  const bool adt = mspec && mspec->family == KindSpec::Family::adt;
  if (adt && h.pid == kNoCol) return reject(BedErr::missing_pid);  // frugal: ISS-137 (Q36)
  {
    const std::string_view c = m.field(0, 10);
    o.control_id.assign(c.substr(0, c.find(m.separators().rep)));
  }

  struct Obr {
    std::size_t at, end;
    const KindSpec* spec;
    std::size_t bed;
  };
  std::vector<Obr> obrs;  // the OBRs of an emitted bed kind (per OBR dispatch, Q19)
  if (!adt) {
    if (first_obr == kNoCol)
      count(mspec && mspec->family == KindSpec::Family::patient ? BedErr::delayed_kind : BedErr::unknown_kind);
    for (std::size_t i = first_obr; first_obr != kNoCol && i < m.segment_count(); ++i) {
      if (!m.is_segment(i, kObr)) continue;
      std::size_t end = i + 1;
      while (end < m.segment_count() && !m.is_segment(end, kObr)) ++end;
      const KindSpec* k = prof_->kind(res_.kind_for(m, i));
      if (!k || k->family == KindSpec::Family::adt) {
        count(BedErr::unknown_kind);
      } else if (k->family == KindSpec::Family::patient) {
        count(BedErr::delayed_kind);
      } else if (const auto it = std::find(bed_specs_.begin(), bed_specs_.end(), k); it != bed_specs_.end()) {
        obrs.push_back({i, end, k, static_cast<std::size_t>(it - bed_specs_.begin())});
      }
      i = end - 1;
    }
  }
  o.kind.assign(adt || obrs.empty() ? mkind : std::string_view(obrs[0].spec->name));
  const bool want_adt = adt && (opt_.adt || (opt_.patient_to_bed && mspec->map_header));
  if (!want_adt && obrs.empty()) return o;  // nothing to emit: counted above
  if (obx_early) count(BedErr::obx_before_obr);
  if (h.pv1 == kNoCol) count(BedErr::missing_segment);
  header(h);

  const ObxPat none;
  if (adt) {
    const char cs = m.separators().comp;
    const Tm et = h.evn != kNoCol ? time(m.field(h.evn, 2)) : Tm{};
    if (opt_.adt) {
      Row w(out_.adt_events, HL7C_KIND_PATIENT_ADT_EVENT);
      put_bed_common(w, h, *prof_, 0, source_offset, msg.size());
      const std::string_view msh = comp(first_rep(h.hl7_type), 2, cs);
      const std::string_view evn = h.evn != kNoCol ? comp(first_rep(m.field(h.evn, 1)), 1, cs) : std::string_view();
      w.str(f_event_code, !msh.empty() ? msh : evn);  // Q22
      w.str(f_event_code_msh, msh);
      w.str(f_event_code_evn, evn);
      w.ts(f_event_time_ns, et.ns);
      w.i16(f_event_tz_offset_min, et.off);
      w.str(f_patient_id, h.mrn);
      w.str(f_visit_id, !h.visit18.empty() ? std::string_view(h.visit18) : h.pv119);
      w.str(f_visit_id_pid18, h.visit18);
      w.str(f_visit_id_pv119, h.pv119);
      if (h.pv1 != kNoCol)  // PV1-6 prior location (Q23)
        if (const std::string_view p6 = first_rep(m.field(h.pv1, 6)); !p6.empty())
          if (const Result* r = recipe("pv1_3", p6)) {
            w.str(f_prior_hospital, r->get("hospital"));
            w.str(f_prior_bed_unit, r->get("unit"));
            w.str(f_prior_bed_id, r->get("bed"));
          }
      w.end();
      o.rows = 1;
      ++rep_.rows[mspec->name];
    }
    if (opt_.patient_to_bed && mspec->map_header) put_p2b(h, P2bSource::adt, nullptr, none, h.msh_time, 0);
    return o;
  }

  // bed-centric: rows per OBR, the OBX codes of the first `obx_codes` OBR, then the observations
  ObxPat pat;
  bool header_obs = false, codes = false;
  int seq = 0;
  for (const Obr& ob : obrs) {
    const bool scan = ob.spec->map_obx_codes && !codes;
    if (scan) {
      codes = true;
      obx_codes(ob.at, ob.end, pat);
    }
    header_obs = header_obs || ob.spec->map_header;
    Tm start;
    const std::size_t n = oru(ob.at, ob.end, *ob.spec, ob.bed, h, seq, source_offset, msg.size(), start);
    if (scan) pat.obr_time = start;
    o.rows += n;
    rep_.rows[ob.spec->name] += n;
  }
  if (opt_.patient_to_bed && h.pid != kNoCol) {  // frugal: ISS-137 (Q36): no PID, no observation
    int pseq = 0;
    if (header_obs) put_p2b(h, P2bSource::pid, nullptr, pat, h.msh_time, pseq++);
    if (pat.found) put_p2b(h, P2bSource::obx, &pat, pat, pat.obr_time, pseq++);
  }
  return o;
}

}  // namespace hl7core
