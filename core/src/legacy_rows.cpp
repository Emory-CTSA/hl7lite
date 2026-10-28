// Legacy row layout builder (ISS-107, REQ-068). Semantics: .frugal/plans/iss107-design.md; each check below names the
// legacy behavior it reproduces (hl7lite/hl7_tokenizer.py, hl7_datatypes.py, hl7_ds.py, hl7_extractor_*.py).
#include "hl7core/legacy_rows.hpp"

#include <algorithm>
#include <cstdio>
#include <stdexcept>
#include <utility>

namespace hl7core {

namespace {

using C = ColumnDesc;
constexpr C kCols[] = {
    {"msh_time", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true},
    {"profile", HL7C_T_STRING, HL7C_T_STRING, false},
    {"hl7_type", HL7C_T_STRING, HL7C_T_STRING, false},
    {"control_id", HL7C_T_STRING, HL7C_T_STRING, true},
    {"deployment", HL7C_T_STRING, HL7C_T_STRING, true},
    {"hospital", HL7C_T_STRING, HL7C_T_STRING, false},
    {"bed_unit", HL7C_T_STRING, HL7C_T_STRING, false},
    {"bed_id", HL7C_T_STRING, HL7C_T_STRING, false},
    {"pid", HL7C_T_STRING, HL7C_T_STRING, false},
    {"visit_id", HL7C_T_STRING, HL7C_T_STRING, false},
    {"first_name", HL7C_T_STRING, HL7C_T_STRING, false},
    {"last_name", HL7C_T_STRING, HL7C_T_STRING, false},
    {"middle_initial", HL7C_T_STRING, HL7C_T_STRING, false},
    {"src", HL7C_T_STRING, HL7C_T_STRING, true},
    {"msg_type", HL7C_T_STRING, HL7C_T_STRING, false},
    {"start_t", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true},
    {"end_t", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true},
    {"channel", HL7C_T_STRING, HL7C_T_STRING, false},
    {"channel_id", HL7C_T_STRING, HL7C_T_STRING, false},
    {"channel_type", HL7C_T_STRING, HL7C_T_STRING, false},
    {"obx_start_t", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true},
    {"values", HL7C_T_LIST, HL7C_T_STRING, false},
    {"values_nested", HL7C_T_UINT8, HL7C_T_UINT8, false},
    {"value_type", HL7C_T_STRING, HL7C_T_STRING, true},
    {"UoM", HL7C_T_STRING, HL7C_T_STRING, false},
    {"ref_range", HL7C_T_STRING, HL7C_T_STRING, true},
    {"pd_samp_ms", HL7C_T_STRING, HL7C_T_STRING, true},
    {"nsamp", HL7C_T_INT32, HL7C_T_INT32, false},
};
static_assert(sizeof kCols / sizeof kCols[0] == legacy_col::kOru);

constexpr C kPatCols[] = {
    {"hospital", HL7C_T_STRING, HL7C_T_STRING, false},
    {"bed_unit", HL7C_T_STRING, HL7C_T_STRING, false},
    {"bed_id", HL7C_T_STRING, HL7C_T_STRING, false},
    {"pid", HL7C_T_STRING, HL7C_T_STRING, false},
    {"visit_id", HL7C_T_STRING, HL7C_T_STRING, false},
    {"first_name", HL7C_T_STRING, HL7C_T_STRING, false},
    {"last_name", HL7C_T_STRING, HL7C_T_STRING, false},
    {"middle_initial", HL7C_T_STRING, HL7C_T_STRING, false},
    {"start_t", HL7C_T_INT64, HL7C_T_INT64, false},
    {"end_t", HL7C_T_INT64, HL7C_T_INT64, false},
    {"source", HL7C_T_UINT8, HL7C_T_UINT8, false},
};
static_assert(sizeof kPatCols / sizeof kPatCols[0] == legacy_pat::kCount);

const char* const kKindNames[] = {"adt", "vitals", "alarm", "waveform"};

constexpr std::uint32_t kMsh = segment_tag("MSH"), kPid = segment_tag("PID"), kPv1 = segment_tag("PV1"), kObr = segment_tag("OBR"),
                        kObx = segment_tag("OBX");

bool has(std::string_view s, char c) { return s.find(c) != std::string_view::npos; }

void split(std::string_view s, char c, std::vector<std::string_view>& out) {
  out.clear();
  for (std::size_t b = 0;;) {
    const std::size_t e = s.find(c, b);
    out.push_back(s.substr(b, e == std::string_view::npos ? std::string_view::npos : e - b));
    if (e == std::string_view::npos) return;
    b = e + 1;
  }
}

// The legacy tokenizer's shape of one field (_segment_to_fields, default separators): a string, or a list whose
// elements are strings ("plain") or nested lists.
struct Shape {
  bool list = false;
  bool first_plain = true, all_plain = true;
  std::vector<std::string_view> elems;
};

void shape_of(std::string_view raw, Shape& s) {
  s.list = false;
  s.first_plain = s.all_plain = true;
  s.elems.clear();
  if (raw == "^~\\&") return;  // the MSH-2 literal is kept whole
  const bool rep = has(raw, '~'), sub = has(raw, '&'), comp = has(raw, '^');
  if (!rep && !sub && !comp) return;
  s.list = true;
  char plain_bans[2] = {0, 0};
  if (rep) {
    split(raw, '~', s.elems);
    plain_bans[0] = '^', plain_bans[1] = '&';
  } else if (sub && !comp) {
    split(raw, '&', s.elems);
  } else {
    split(raw, '^', s.elems);
    plain_bans[0] = '&';
  }
  for (std::size_t i = 0; i < s.elems.size(); ++i) {
    const bool p = !(plain_bans[0] && has(s.elems[i], plain_bans[0])) && !(plain_bans[1] && has(s.elems[i], plain_bans[1]));
    if (i == 0) s.first_plain = p;
    s.all_plain = s.all_plain && p;
  }
}

bool nested(std::string_view raw) { return has(raw, '~') || has(raw, '&'); }

// get_with_default(..., STR): '' -> ''; list of strings -> '^'.join; a nested list first -> None (nullopt); a string
// first and a list later -> TypeError (false).
bool legacy_str(std::string_view raw, Shape& s, std::optional<std::string>& out) {
  shape_of(raw, s);
  if (!s.list) {
    out.emplace(raw);
    return true;
  }
  if (!s.first_plain) {
    out.reset();
    return true;
  }
  if (!s.all_plain) return false;
  std::string j;
  for (std::size_t i = 0; i < s.elems.size(); ++i) {
    if (i) j += '^';
    j.append(s.elems[i]);
  }
  out.emplace(std::move(j));
  return true;
}

// get_with_default(..., DATETIME) then _get_time_repr's emptiness test: nullopt = NaT; false = ValueError.
bool legacy_dt(std::string_view raw, Shape& s, std::optional<std::string_view>& out) {
  out.reset();
  shape_of(raw, s);
  if (s.list) return !s.first_plain;  // a list of strings raises; a nested list first gives None -> NaT
  const auto ws = [](char c) { return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v'; };
  if (std::all_of(raw.begin(), raw.end(), ws)) return true;  // '' and whitespace-only -> NaT
  out = raw;
  return true;
}

bool digits(std::string_view s) {
  return !s.empty() && std::all_of(s.begin(), s.end(), [](char c) { return c >= '0' && c <= '9'; });
}
int num(std::string_view s) {
  int v = 0;
  for (char c : s) v = v * 10 + (c - '0');
  return v;
}

// days since 1970-01-01 of a proleptic Gregorian date; d may exceed the month (timegm normalizes the same way).
std::int64_t days_from_civil(std::int64_t y, unsigned m, std::int64_t d) {
  y -= m <= 2;
  const std::int64_t era = (y >= 0 ? y : y - 399) / 400;
  const std::int64_t yoe = y - era * 400;
  const std::int64_t doy = (153 * (m + (m > 2 ? -3 : 9)) + 2) / 5 + d - 1;
  const std::int64_t doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
  return era * 146097 + doe - 719468;
}

void civil_from_days(std::int64_t z, std::int64_t& y, unsigned& m, unsigned& d) {
  z += 719468;
  const std::int64_t era = (z >= 0 ? z : z - 146096) / 146097;
  const std::int64_t doe = z - era * 146097;
  const std::int64_t yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
  const std::int64_t doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
  const std::int64_t mp = (5 * doy + 2) / 153;
  d = static_cast<unsigned>(doy - (153 * mp + 2) / 5 + 1);
  m = static_cast<unsigned>(mp < 10 ? mp + 3 : mp - 9);
  y = yoe + era * 400 + (m <= 2);
}

}  // namespace

const char* legacy_kind_name(int kind) { return kind >= 0 && kind < kLegacyKinds ? kKindNames[kind] : nullptr; }

std::span<const ColumnDesc> legacy_columns(int kind) {
  if (kind == kLegacyPat) return {kPatCols, legacy_pat::kCount};
  if (kind < 0 || kind >= kLegacyKinds) return {};
  return {kCols, kind == static_cast<int>(LegacyKind::adt) ? legacy_col::kHeader : legacy_col::kOru};
}

const char* legacy_err_name(LegacyErr e) {
  switch (e) {
    case LegacyErr::ok: return "ok";
    case LegacyErr::parse: return "parse";
    case LegacyErr::utf8: return "utf8";
    case LegacyErr::separators: return "separators";
    case LegacyErr::missing_segment: return "missing_segment";
    case LegacyErr::multiple_msh: return "multiple_msh";
    case LegacyErr::obx_before_obr: return "obx_before_obr";
    case LegacyErr::unknown_kind: return "unknown_kind";
    case LegacyErr::shape: return "shape";
    case LegacyErr::recipe: return "recipe";
    case LegacyErr::time: return "time";
    case LegacyErr::signal_type: return "signal_type";
    case LegacyErr::obx_short: return "obx_short";
    case LegacyErr::empty_obx5: return "empty_obx5";
    case LegacyErr::profile_field: return "profile_field";
  }
  return "?";
}

struct LegacyRowBuilder::Header {
  std::size_t msh = 0, pid = 0, pv1 = 0;
  std::optional<std::int64_t> msh_time;
  std::string profile, hl7_type;
  std::optional<std::string> control_id, deployment;
  std::string hospital, bed_unit, bed_id, pid_v, visit, first, last;
};

struct LegacyRowBuilder::Row {
  std::optional<std::string> src;
  std::string msg_type;
  std::optional<std::int64_t> start_t, end_t, obx_start_t;
  std::string channel, channel_id, channel_type;
  std::vector<std::string_view> values;
  bool values_nested = false;
  std::optional<std::string> value_type;
  std::string uom;
  std::optional<std::string> ref_range, pd_samp_ms;
  std::int32_t nsamp = 1;
};

LegacyRowBuilder::LegacyRowBuilder(std::shared_ptr<const Profile> profile, LegacyOptions opt)
    : prof_(std::move(profile)), opt_(std::move(opt)), tp_(*prof_), res_(prof_, HookRegistry{}) {}

// parse_time / c_parse_time (hl7lite/parse_time_tz.pyx) after fix_time: >= 14 chars, YYYYMMDDHHMMSS (strptime ranges,
// timegm normalization), '.' + fraction (<= 9 digits here, D3), a trailing +/-HHMM used as is when the text has >= 19
// chars (fix_time snaps -0359/-0401/-0459/-0501), else local time in the profile zone (mktime; here a gap time is shifted
// forward by the gap and a fold time goes through the builder's TimeResolver, ISS-119). Trailing text that is neither is
// ignored, as in the legacy parser.
// frugal: REQ-020
LegacyErr LegacyRowBuilder::time(std::string_view ts, std::optional<std::int64_t>& out) {
  out.reset();
  if (ts.size() < 14 || !digits(ts.substr(0, 14))) return LegacyErr::time;
  const int y = num(ts.substr(0, 4)), mo = num(ts.substr(4, 2)), d = num(ts.substr(6, 2)), h = num(ts.substr(8, 2)),
            mi = num(ts.substr(10, 2)), s = num(ts.substr(12, 2));
  if (mo < 1 || mo > 12 || d < 1 || d > 31 || h > 23 || mi > 59 || s > 61) return LegacyErr::time;
  const bool has_frac = ts.size() >= 15 && ts[14] == '.';
  const bool has_tz = ts.size() >= 19 && (ts[ts.size() - 5] == '+' || ts[ts.size() - 5] == '-');
  std::int64_t frac = 0;
  if (has_frac) {
    const std::string_view f = has_tz ? ts.substr(15, ts.size() >= 20 ? ts.size() - 20 : 0) : ts.substr(15);
    if (f.size() > 9 || (!f.empty() && !digits(f))) return LegacyErr::time;
    for (std::size_t i = 0; i < 9; ++i) frac = frac * 10 + (i < f.size() ? f[i] - '0' : 0);
  }
  const std::int64_t days = days_from_civil(y, static_cast<unsigned>(mo), d);
  const std::int64_t naive = days * 86400 + h * 3600 + mi * 60 + s;
  if (has_tz) {
    std::string_view z = ts.substr(ts.size() - 5);
    if (z == "-0359") z = "-0400";
    else if (z == "-0401") z = "-0400";
    else if (z == "-0459") z = "-0500";
    else if (z == "-0501") z = "-0500";
    if (!digits(z.substr(1))) return LegacyErr::time;
    const std::int64_t off = (z[0] == '+' ? 1 : -1) * (num(z.substr(1, 2)) * 3600 + num(z.substr(3, 2)) * 60);
    TimeValue tv;  // an explicit instant: used as is, it only informs the fold stream
    tv.utc_ns = (naive - off) * 1000000000 + frac;
    tv.offset_minutes = static_cast<int>(off / 60);
    out = tres_.resolve(tv).utc_ns;
    return LegacyErr::ok;
  }
  // local time: normalize like mktime, then let the profile zone resolve it
  std::int64_t ny;
  unsigned nm, nd;
  civil_from_days(naive / 86400 - (naive % 86400 < 0), ny, nm, nd);
  const std::int64_t sod = ((naive % 86400) + 86400) % 86400;
  char buf[16];
  if (ny < 0 || ny > 9999) return LegacyErr::time;
  std::snprintf(buf, sizeof buf, "%04d%02u%02u%02d%02d%02d", static_cast<int>(ny), nm, nd, static_cast<int>(sod / 3600),
                static_cast<int>(sod / 60 % 60), static_cast<int>(sod % 60));
  TimeValue tv = tp_.parse(std::string_view(buf, 14));
  if (!tv.ok()) return LegacyErr::time;
  tv.utc_ns += frac;  // before resolving: the walk-back compares the full instants
  out = tres_.resolve(tv).utc_ns;
  return LegacyErr::ok;
}

LegacyErr LegacyRowBuilder::header(Header& hd) {
  const Message& m = msg_;
  Shape sh;
  // MSH-7
  std::optional<std::string_view> t;
  if (!legacy_dt(m.field(hd.msh, 7), sh, t)) return LegacyErr::time;
  if (t)
    if (LegacyErr e = time(*t, hd.msh_time); e != LegacyErr::ok) return e;
  // MSH-21: msh[20][0] when present
  if (m.field_count(hd.msh) >= 21) {
    const std::string_view raw = m.field(hd.msh, 21);
    shape_of(raw, sh);
    if (!sh.list) {
      if (raw.empty()) return LegacyErr::profile_field;
      const auto lead = static_cast<unsigned char>(raw[0]);
      const std::size_t n = lead < 0x80 ? 1 : lead >= 0xF0 ? 4 : lead >= 0xE0 ? 3 : 2;
      hd.profile.assign(raw.substr(0, n));
    } else {
      if (!sh.first_plain) return LegacyErr::profile_field;
      hd.profile.assign(sh.elems[0]);
    }
  }
  hd.hl7_type.assign(m.field(hd.msh, 9));
  if (!legacy_str(m.field(hd.msh, 10), sh, hd.control_id)) return LegacyErr::shape;
  if (!legacy_str(m.field(hd.msh, 11), sh, hd.deployment)) return LegacyErr::shape;

  const Separators& seps = m.separators();
  auto recipe = [&](std::string_view set, std::string_view raw) -> const Result* {
    if (nested(raw)) return nullptr;
    const Result& r = res_.resolve(set, raw, seps);
    return r.ok() ? &r : nullptr;
  };
  // PV1-3 (extract_bed_id: empty raises)
  const std::string_view pv13 = m.field(hd.pv1, 3);
  if (pv13.empty()) return LegacyErr::recipe;
  if (nested(pv13)) return LegacyErr::shape;
  if (const Result* r = recipe("pv1_3", pv13)) {
    hd.hospital.assign(r->get("hospital"));
    hd.bed_unit.assign(r->get("unit"));
    hd.bed_id.assign(r->get("bed"));
  } else {
    return LegacyErr::recipe;
  }
  // extract_pid
  for (const std::uint32_t f : {3u, 5u, 18u})
    if (nested(m.field(hd.pid, f))) return LegacyErr::shape;
  if (const Result* r = recipe("pid_3", m.field(hd.pid, 3))) hd.pid_v.assign(r->get("mrn"));
  else return LegacyErr::recipe;
  if (const Result* r = recipe("pid_5", m.field(hd.pid, 5))) {
    hd.last.assign(r->get("last_name"));
    hd.first.assign(r->get("first_name"));
  } else {
    return LegacyErr::recipe;
  }
  if (const Result* r = recipe("pid_18", m.field(hd.pid, 18))) hd.visit.assign(r->get("visit"));
  else return LegacyErr::recipe;
  if (hd.visit.empty()) {  // PV1-19 fallback; a None there raises
    std::optional<std::string> v;
    if (!legacy_str(m.field(hd.pv1, 19), sh, v) || !v) return LegacyErr::shape;
    hd.visit = std::move(*v);
  }
  return LegacyErr::ok;
}

// HL7ORUData / HL7WaveformData rows (Signal per OBR, attributes by OBX-3 name: first-insertion order, last value wins).
LegacyErr LegacyRowBuilder::rows(int kind, std::vector<Row>& out) {
  const Message& m = msg_;
  const Separators& seps = m.separators();
  const bool waveform = kind == static_cast<int>(LegacyKind::waveform);
  const bool vitals = kind == static_cast<int>(LegacyKind::vitals);
  Shape sh;
  struct Attr {
    std::string name, channel_id;
    std::optional<std::string> valtype, ref_range;
    std::optional<std::string_view> obx_time;
    std::string uom;
    std::string_view value;
  };
  std::vector<Attr> attrs;
  std::size_t obr_no = 0;
  pat_ = {};
  const Vendor* vendor = vitals ? res_.vendor_for(m) : nullptr;
  const std::size_t n = m.segment_count();
  for (std::size_t i = 0; i < n; ++i) {
    if (!m.is_segment(i, kObr)) continue;
    // Signal.__init__
    shape_of(m.field(i, 4), sh);
    if (!sh.list || !sh.first_plain || sh.elems.size() < 2) return LegacyErr::signal_type;
    const std::string_view type = sh.elems[1];
    if (has(type, '^') || has(type, '&') ||
        std::find(opt_.signal_types.begin(), opt_.signal_types.end(), type) == opt_.signal_types.end())
      return LegacyErr::signal_type;
    Row base;
    base.msg_type.assign(type);
    std::optional<std::string_view> st, et;
    if (!legacy_dt(m.field(i, 7), sh, st) || !legacy_dt(m.field(i, 8), sh, et)) return LegacyErr::time;
    if (!legacy_str(m.field(i, 21), sh, base.src)) return LegacyErr::shape;
    {
      std::optional<std::string> obr13;
      if (!legacy_str(m.field(i, 13), sh, obr13)) return LegacyErr::shape;
    }
    if (vitals && obr_no == 0 && !base.src) return LegacyErr::shape;  // extract_pid_from_obx: source[:9] of None
    attrs.clear();
    std::size_t j = i + 1;
    for (; j < n && !m.is_segment(j, kObr); ++j) {
      if (!m.is_segment(j, kObx)) continue;
      Attr a;
      if (!legacy_str(m.field(j, 2), sh, a.valtype)) return LegacyErr::shape;
      if (!legacy_dt(m.field(j, 14), sh, a.obx_time)) return LegacyErr::time;
      // extract_signal_name: a plain string or more than 3 tokens raises
      const std::string_view o3 = m.field(j, 3);
      if (nested(o3)) return LegacyErr::shape;
      if (!has(o3, '^')) return LegacyErr::recipe;
      const Result& r3 = res_.resolve("obx_3", o3, seps);
      if (!r3.ok()) return LegacyErr::recipe;
      a.name.assign(r3.get("name"));
      const std::string code(r3.get("code"));
      std::optional<std::string> o4, o21;
      if (!legacy_str(m.field(j, 4), sh, o4) || !legacy_str(m.field(j, 21), sh, o21) || !o4 || !o21) return LegacyErr::shape;
      a.channel_id = *o4 + ":" + *o21;
      const std::string_view o6 = m.field(j, 6);
      if (nested(o6)) return LegacyErr::shape;
      const Result& r6 = res_.resolve("obx_6", o6, seps);
      if (!r6.ok()) return LegacyErr::recipe;
      a.uom.assign(r6.get("uom"));
      if (m.field_count(j) < 5) return LegacyErr::obx_short;
      a.value = m.field(j, 5);
      if (vitals && obr_no == 0 && a.value.empty()) return LegacyErr::empty_obx5;
      if (!legacy_str(m.field(j, 7), sh, a.ref_range)) return LegacyErr::shape;
      if (vitals && obr_no == 0) {  // extract_pid_from_obx, on the raw OBX-5 text
        const auto is = [&](std::string_view role) {
          const std::string_view c = vendor ? vendor->code(role) : std::string_view();
          return !c.empty() && c == code;
        };
        if (is("first_name")) {
          if (pat_.first.empty()) pat_.first = a.value;
        } else if (is("last_name")) {
          if (pat_.last.empty()) pat_.last = a.value;
        } else if (is("name")) {  // never reached by the legacy keys (R-21); last^first as intended
          const std::size_t k = a.value.find('^');
          if (pat_.last.empty()) pat_.last = a.value.substr(0, k);
          if (pat_.first.empty()) pat_.first = k == std::string_view::npos ? std::string_view() : a.value.substr(k + 1, a.value.find('^', k + 1) - k - 1);
        } else if (is("mrn")) {
          pat_.pid = a.value;
        } else if (is("visit")) {
          if (pat_.visit.empty()) pat_.visit = a.value;
        }
        if (pat_.first == "\"\"" || pat_.first == "U") pat_.first = {};
        if (pat_.last == "\"\"" || pat_.last == "U") pat_.last = {};
      }
      auto it =std::find_if(attrs.begin(), attrs.end(), [&](const Attr& x) { return x.name == a.name; });
      if (it != attrs.end()) *it = std::move(a);
      else attrs.push_back(std::move(a));
    }
    // OBR times are parsed for every OBR (signal_common), OBX times only for the rows emitted
    if (LegacyErr e = st ? time(*st, base.start_t) : LegacyErr::ok; e != LegacyErr::ok) return e;
    if (LegacyErr e = et ? time(*et, base.end_t) : LegacyErr::ok; e != LegacyErr::ok) return e;
    if (obr_no == 0) pat_.start_t = base.start_t;
    auto fill_values = [&](std::string_view raw, Row& r) {
      shape_of(raw, sh);
      r.values.clear();
      if (!sh.list) {
        r.values.push_back(raw);
        r.nsamp = 1;
      } else {
        r.nsamp = static_cast<std::int32_t>(sh.elems.size());
        if (sh.all_plain) r.values = sh.elems;
        else r.values.push_back(raw), r.values_nested = true;
      }
    };
    auto type_of = [&](const std::string& ch, const std::string& dflt) {
      auto it = opt_.channel_type.find(ch);
      return it == opt_.channel_type.end() ? dflt : it->second;
    };
    if (!waveform) {
      for (const Attr& a : attrs) {
        if (a.name.empty()) continue;
        Row r = base;
        r.channel = a.name;
        r.channel_id = a.channel_id;
        r.channel_type = type_of(a.name, opt_.oru_default_type);
        if (a.obx_time)
          if (LegacyErr e = time(*a.obx_time, r.obx_start_t); e != LegacyErr::ok) return e;
        fill_values(a.value, r);
        r.nsamp = 1;
        r.value_type = a.valtype;
        r.uom = a.uom;
        r.ref_range = a.ref_range;
        out.push_back(std::move(r));
      }
    } else {
      Row r = base;
      r.values.clear();
      r.nsamp = 0;
      r.ref_range.emplace();
      r.value_type.emplace();
      const Attr* na = nullptr;
      std::optional<std::string_view> samp;
      for (const Attr& a : attrs) {
        if (a.valtype && *a.valtype == opt_.waveform_value_type) na = &a;
        else if (!opt_.sample_period_marker.empty() && a.name.find(opt_.sample_period_marker) != std::string::npos)
          samp = a.value.empty() ? std::optional<std::string_view>() : std::optional<std::string_view>(a.value);
      }
      if (na) {
        r.channel = na->name;
        r.channel_id = na->channel_id;
        r.value_type = na->valtype;
        r.uom = na->uom;
        r.ref_range = na->ref_range;
        if (na->obx_time)
          if (LegacyErr e = time(*na->obx_time, r.obx_start_t); e != LegacyErr::ok) return e;
        fill_values(na->value, r);
      }
      r.channel_type = type_of(r.channel, opt_.waveform_default_type);
      if (samp) {
        shape_of(*samp, sh);
        if (sh.list) return LegacyErr::shape;  // pd.notna(list) in an if: ValueError
        r.pd_samp_ms.emplace(*samp);
      }
      out.push_back(std::move(r));
    }
    ++obr_no;
    i = j - 1;
  }
  return LegacyErr::ok;
}

LegacyRowBuilder::Outcome LegacyRowBuilder::add(std::string_view msg, std::span<RecordBatch* const> batches) {
  Outcome o;
  const TimeResolver saved = tres_;
  auto fail = [&](LegacyErr e) {
    o.err = e;
    tres_ = saved;  // a rejected message does not advance the fold stream
    return o;
  };
  if (!valid_utf8(msg)) return fail(LegacyErr::utf8);
  if (!parse(msg, msg_).ok() || msg_.segment_count() == 0 || !msg_.is_segment(0, kMsh)) return fail(LegacyErr::parse);
  const Message& m = msg_;
  const Separators& sp = m.separators();
  if (sp.field != '|' || sp.comp != '^' || sp.rep != '~' || sp.esc != '\\' || sp.sub != '&' || m.field(0, 2) != "^~\\&")
    return fail(LegacyErr::separators);
  Header hd;
  bool pid = false, pv1 = false, obr = false;
  for (std::size_t i = 0; i < m.segment_count(); ++i) {
    if (i && m.is_segment(i, kMsh)) return fail(LegacyErr::multiple_msh);
    if (m.is_segment(i, kPid)) hd.pid = i, pid = true;
    else if (m.is_segment(i, kPv1)) hd.pv1 = i, pv1 = true;
    else if (m.is_segment(i, kObr)) obr = true;
    else if (m.is_segment(i, kObx) && !obr) return fail(LegacyErr::obx_before_obr);
  }
  if (!pid || !pv1) return fail(LegacyErr::missing_segment);

  // hl7_data_factory: MSH-9[0] (a list's first element) is ORU or ADT; ORU dispatches on the first OBR's OBR-4[0]
  Shape sh;
  const std::string_view msh9 = m.field(0, 9);
  if (nested(msh9)) return fail(LegacyErr::shape);
  shape_of(msh9, sh);
  if (!sh.list) return fail(LegacyErr::unknown_kind);
  const std::string_view c1 = sh.elems[0];
  const std::string_view kname = res_.kind_for(m);
  int kind = -1;
  for (int k = 0; k < kLegacyKinds; ++k)
    if (kname == kKindNames[k]) kind = k;
  const bool adt = kind == static_cast<int>(LegacyKind::adt);
  if (kind < 0 || (adt && c1 != "ADT") || (!adt && c1 != "ORU")) return fail(LegacyErr::unknown_kind);
  o.kind = kind;
  if (!adt) {
    for (std::size_t i = 0; i < m.segment_count(); ++i)
      if (m.is_segment(i, kObr)) {
        const std::string_view obr4 = m.field(i, 4);
        if (nested(obr4)) return fail(LegacyErr::shape);
        if (!has(obr4, '^')) return fail(LegacyErr::unknown_kind);
        break;
      }
  }
  if (static_cast<std::size_t>(kind) >= batches.size() || !batches[static_cast<std::size_t>(kind)])
    throw std::invalid_argument("legacy rows: no batch for the message kind");
  RecordBatch& b = *batches[static_cast<std::size_t>(kind)];

  if (LegacyErr e = header(hd); e != LegacyErr::ok) return fail(e);
  std::vector<Row> rs;
  if (!adt)
    if (LegacyErr e = rows(kind, rs); e != LegacyErr::ok) return fail(e);

  namespace L = legacy_col;
  auto opt_str = [&](std::size_t c, const std::optional<std::string>& v) { v ? b.append_bytes(c, *v) : b.append_null(c); };
  auto opt_ts = [&](std::size_t c, const std::optional<std::int64_t>& v) { v ? b.append_int(c, *v) : b.append_null(c); };
  auto put_header = [&] {
    opt_ts(L::msh_time, hd.msh_time);
    b.append_bytes(L::profile, hd.profile);
    b.append_bytes(L::hl7_type, hd.hl7_type);
    opt_str(L::control_id, hd.control_id);
    opt_str(L::deployment, hd.deployment);
    b.append_bytes(L::hospital, hd.hospital);
    b.append_bytes(L::bed_unit, hd.bed_unit);
    b.append_bytes(L::bed_id, hd.bed_id);
    b.append_bytes(L::pid, hd.pid_v);
    b.append_bytes(L::visit_id, hd.visit);
    b.append_bytes(L::first_name, hd.first);
    b.append_bytes(L::last_name, hd.last);
    b.append_bytes(L::middle_initial, "");
  };
  if (batches.size() > static_cast<std::size_t>(kLegacyPat) && batches[kLegacyPat]) {  // get_pid_loc_mapping
    namespace P = legacy_pat;
    RecordBatch& p = *batches[kLegacyPat];
    auto entry = [&](std::string_view pid, std::string_view visit, std::string_view first, std::string_view last,
                     const std::optional<std::int64_t>& t, int source) {
      p.append_bytes(P::hospital, hd.hospital);
      p.append_bytes(P::bed_unit, hd.bed_unit);
      p.append_bytes(P::bed_id, hd.bed_id);
      p.append_bytes(P::pid, pid);
      p.append_bytes(P::visit_id, visit);
      p.append_bytes(P::first_name, first);
      p.append_bytes(P::last_name, last);
      p.append_bytes(P::middle_initial, "");
      p.append_int(P::start_t, t ? *t : P::kMissing);
      p.append_int(P::end_t, P::kMissing);
      p.append_int(P::source, source);
      p.end_row();
    };
    entry(hd.pid_v, hd.visit, hd.first, hd.last, hd.msh_time, 0);
    if (kind == static_cast<int>(LegacyKind::vitals)) entry(pat_.pid, pat_.visit, pat_.first, pat_.last, pat_.start_t, 1);
  }
  if (adt) {
    put_header();
    b.end_row();
    o.rows = 1;
    return o;
  }
  for (const Row& r : rs) {
    put_header();
    opt_str(L::src, r.src);
    b.append_bytes(L::msg_type, r.msg_type);
    opt_ts(L::start_t, r.start_t);
    opt_ts(L::end_t, r.end_t);
    b.append_bytes(L::channel, r.channel);
    b.append_bytes(L::channel_id, r.channel_id);
    b.append_bytes(L::channel_type, r.channel_type);
    opt_ts(L::obx_start_t, r.obx_start_t);
    for (std::string_view v : r.values) b.list_push_bytes(L::values, v);
    b.end_list(L::values);
    b.append_int(L::values_nested, r.values_nested ? 1 : 0);
    opt_str(L::value_type, r.value_type);
    b.append_bytes(L::uom, r.uom);
    opt_str(L::ref_range, r.ref_range);
    opt_str(L::pd_samp_ms, r.pd_samp_ms);
    b.append_int(L::nsamp, r.nsamp);
    b.end_row();
  }
  o.rows = rs.size();
  return o;
}

}  // namespace hl7core
