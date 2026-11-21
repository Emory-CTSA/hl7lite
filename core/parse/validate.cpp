#include "hl7core/parse/validate.hpp"

#include <cstring>
#include <string_view>

#include "hl7core/parse/dispatch/engines/cmp.hpp"
#include "hl7core/parse/parsers/decoders/dec.hpp"

namespace hl7core {

namespace {
constexpr const char* kCodeNames[kValidationCodeCount] = {
    "unknown_version", "version_substituted", "unknown_segment", "required_missing", "too_long", "too_many_repetitions", "too_many_components",
    "too_many_subcomponents", "bad_nm", "bad_si", "bad_dt", "bad_dtm", "bad_coded_format", "bad_sn", "bad_cq"};
constexpr bool is_warning(std::uint8_t c) {
  return c == static_cast<std::uint8_t>(ValidationCode::version_substituted) || c == static_cast<std::uint8_t>(ValidationCode::too_long);
}
}  // namespace

const char* validation_code_name(std::uint8_t code) { return code < kValidationCodeCount ? kCodeNames[code] : "?"; }
ValidationSeverity validation_severity(std::uint8_t code) { return is_warning(code) ? ValidationSeverity::warning : ValidationSeverity::error; }

// frugal: REQ-076
std::uint64_t ValidationReport::errors() const {
  std::uint64_t n = 0;
  for (std::size_t c = 0; c < kValidationCodeCount; ++c)
    if (!is_warning(static_cast<std::uint8_t>(c))) n += counts[c];
  return n;
}
std::uint64_t ValidationReport::warnings() const {
  std::uint64_t n = 0;
  for (std::size_t c = 0; c < kValidationCodeCount; ++c)
    if (is_warning(static_cast<std::uint8_t>(c))) n += counts[c];
  return n;
}

Validator::Validator(const FieldRuleTable& table) : t_(&table), tp_(TzSpec{}) {}

namespace {
using sv = std::string_view;

// One issue per (segment, field, code): `seen` is reset per field.
struct Sink {
  ValidationReport& r;
  std::uint32_t seg = 0;
  std::uint16_t field = 0;
  std::uint16_t seen = 0;
  void add(ValidationCode c, std::uint32_t off) {
    const auto code = static_cast<std::uint8_t>(c);
    if (seen >> code & 1) return;
    seen = static_cast<std::uint16_t>(seen | 1u << code);
    ++r.counts[code];
    if (r.kept < r.issues.size()) r.issues[r.kept++] = ValidationIssue{seg, off, field, code, 0};
  }
};

// ---- value checks on the raw text of one component (never empty) ---------------------------------------------------------------------------
// frugal: ISS-425
bool nm_ok(sv t) { return dec_parse(t).status != NumStatus::bad; }   // [+-]digits[.digits]; more than 18 digits is valid
bool si_ok(sv t) { return t[0] >= '0' && t[0] <= '9' && i64_parse(t).status == NumStatus::ok; }
bool dtm_ok(const TimeParser& tp, sv t) {   // out_of_range (the instant) is valid; a bad offset or second 60 is not
  const TimeErr e = tp.parse(t).err;
  return e == TimeErr::ok || e == TimeErr::out_of_range;
}
bool dt_ok(const TimeParser& tp, sv t) {
  if (t.size() != 4 && t.size() != 6 && t.size() != 8) return false;
  for (const char c : t)
    if (c < '0' || c > '9') return false;
  return tp.parse(t).ok();
}
bool coded_ok(sv t, char esc) {   // printable ASCII, no edge spaces, no escape character
  if (t.front() == ' ' || t.back() == ' ') return false;
  for (const char c : t)
    if (static_cast<unsigned char>(c) < 0x20 || static_cast<unsigned char>(c) > 0x7E || c == esc) return false;
  return true;
}

// The error code of component j (0-based) `t` under `check`, or false when it is fine or `check` has nothing to say about component j.
struct Verdict {
  bool bad = false;
  ValidationCode code = ValidationCode::bad_nm;
};
Verdict check_component(FieldCheck check, unsigned j, sv t, const TimeParser& tp, char esc) {
  if (t.empty()) return {};   // an empty component is not checked
  switch (check) {
    case FieldCheck::nm: return j == 0 && !nm_ok(t) ? Verdict{true, ValidationCode::bad_nm} : Verdict{};
    case FieldCheck::si: return j == 0 && !si_ok(t) ? Verdict{true, ValidationCode::bad_si} : Verdict{};
    case FieldCheck::dt: return j == 0 && !dt_ok(tp, t) ? Verdict{true, ValidationCode::bad_dt} : Verdict{};
    case FieldCheck::dtm:
    case FieldCheck::ts: return j == 0 && !dtm_ok(tp, t) ? Verdict{true, ValidationCode::bad_dtm} : Verdict{};
    case FieldCheck::id:
    case FieldCheck::is: return j == 0 && !coded_ok(t, esc) ? Verdict{true, ValidationCode::bad_coded_format} : Verdict{};
    case FieldCheck::sn: {
      const bool ok = j == 0 ? cmp_op(t) >= 0 : j == 1 || j == 3 ? nm_ok(t) : j == 2 ? sn_sep(t) >= 0 : true;
      return ok ? Verdict{} : Verdict{true, ValidationCode::bad_sn};
    }
    case FieldCheck::cq: return j == 0 && !nm_ok(t) ? Verdict{true, ValidationCode::bad_cq} : Verdict{};
    case FieldCheck::none: break;
  }
  return {};
}

// What a repetition is checked against. ncomp 0: components are not counted; subs null: subcomponents are not counted.
struct Shape {
  const FieldRule* rule;
  FieldCheck check;
  unsigned ncomp;
  const std::uint8_t* subs;
};

// frugal: ISS-425
// One repetition `rep` that starts `base_off` bytes into the body: length, then components, subcomponents and values in one pass.
void check_rep(Sink& s, const Shape& sh, sv rep, std::uint32_t base_off, const Separators& sep, const TimeParser& tp) {
  if (sh.rule->max_len && rep.size() > sh.rule->max_len) s.add(ValidationCode::too_long, base_off);
  if (rep.empty() || (sh.ncomp == 0 && sh.check == FieldCheck::none)) return;
  const char* const b = rep.data();
  const char* const e = b + rep.size();
  const bool has_sub = std::memchr(b, sep.sub, rep.size()) != nullptr;
  const char* p = b;
  for (unsigned j = 0;; ++j) {
    const char* const q = static_cast<const char*>(std::memchr(p, sep.comp, static_cast<std::size_t>(e - p)));
    const char* const ce = q ? q : e;
    const auto at = [&](const char* x) { return base_off + static_cast<std::uint32_t>(x - b); };
    if (sh.ncomp && j >= sh.ncomp) {
      s.add(ValidationCode::too_many_components, at(p));
      return;
    }
    if (has_sub && sh.subs) {
      const unsigned limit = sh.subs[j];
      if (limit) {
        unsigned n = 0;
        for (const char* x = p; (x = static_cast<const char*>(std::memchr(x, sep.sub, static_cast<std::size_t>(ce - x)))) != nullptr; ++x)
          if (++n >= limit) {
            s.add(ValidationCode::too_many_subcomponents, at(x + 1));
            break;
          }
      }
    }
    const Verdict v = check_component(sh.check, j, sv(p, static_cast<std::size_t>(ce - p)), tp, sep.esc);
    if (v.bad) s.add(v.code, at(p));
    if (!q) return;
    // nothing left to count or check: ncomp 0 and the check only reads components up to 3 (SN) or 1
    if (sh.ncomp == 0 && j >= (sh.check == FieldCheck::sn ? 3u : 0u)) return;
    p = q + 1;
  }
}

bool only_separators(sv f, const Separators& s) {
  for (const char c : f)
    if (c != s.comp && c != s.rep && c != s.sub) return false;
  return true;
}

// The check of OBX-5 from the type in OBX-2 (its first component), and the component count of that type (0: not counted).
FieldCheck obx5_check(sv obx2, char comp, unsigned& ncomp) {
  const sv t = obx2.substr(0, obx2.find(comp));
  ncomp = 0;
  if (t == "NM") return FieldCheck::nm;
  if (t == "SI") return FieldCheck::si;
  if (t == "DT") return FieldCheck::dt;
  if (t == "DTM") return FieldCheck::dtm;
  if (t == "TS") return ncomp = 2, FieldCheck::ts;
  if (t == "SN") return ncomp = 4, FieldCheck::sn;
  if (t == "CQ") return ncomp = 2, FieldCheck::cq;
  return FieldCheck::none;
}
}  // namespace

// frugal: REQ-076
// frugal: DES-058
// frugal: ISS-425
void Validator::validate(const Message& m, ValidationReport& r) const noexcept {
  constexpr std::uint32_t kMsh = segment_tag("MSH"), kFhs = segment_tag("FHS"), kBhs = segment_tag("BHS"), kObx = segment_tag("OBX");
  const char* const body = m.body().data();
  const auto off = [&](sv v) { return static_cast<std::uint32_t>(v.data() - body); };
  const Separators& sep = m.separators();
  Sink s{r};

  // version (MSH-12)
  const std::size_t nseg = m.segment_count();
  const bool has_msh = nseg != 0 && m.is_segment(0, kMsh);
  sv msh12;
  std::uint32_t off12 = 0;
  if (has_msh) {
    off12 = off(m.segment(0));
    if (m.field_count(0) >= 12) msh12 = m.field(0, 12), off12 = off(msh12);
  }
  s.field = 12;
  const FieldRuleTable::VersionMatch vm = t_->version_index(msh12);
  if (vm.index < 0) {
    s.add(ValidationCode::unknown_version, off12);
    return;
  }
  r.version = vm.index;
  if (!vm.exact) s.add(ValidationCode::version_substituted, off12);
  const unsigned v = static_cast<unsigned>(vm.index);

  for (std::size_t i = 0; i < nseg; ++i) {
    s.seg = static_cast<std::uint32_t>(i);
    s.field = 0;
    s.seen = 0;
    const std::uint32_t tag = m.exact_tag(i);
    const FieldRuleSeg* seg = t_->segment(v, tag);
    if (!seg) {
      const sv name = m.segment_name(i);
      if (name.empty() || name[0] != 'Z') s.add(ValidationCode::unknown_segment, off(m.segment(i)));
      continue;
    }
    const unsigned shift = tag == kFhs || tag == kBhs ? 1 : 0;   // Message numbers these one field lower than HL7
    const Message::FieldCursor cur = m.fields(i);
    const unsigned nfc = static_cast<unsigned>(m.field_count(i));
    unsigned limit = nfc + shift > seg->last_req ? nfc + shift : seg->last_req;
    if (limit > seg->nfield) limit = seg->nfield;
    const bool reps = m.has_rep(i);
    for (unsigned n = 1; n <= limit; ++n) {
      const FieldRule& rule = t_->rule(*seg, n);
      if (rule.raw()) continue;
      const unsigned mn = n - shift;
      const bool present = mn >= 1 && mn <= nfc;
      const sv f = present ? cur.field(mn) : sv{};
      s.field = static_cast<std::uint16_t>(n);
      s.seen = 0;
      if (f.empty()) {
        if (rule.required()) {
          const sv whole = m.segment(i);
          s.add(ValidationCode::required_missing, present ? off(f) : off(whole) + static_cast<std::uint32_t>(whole.size()));
        }
        continue;
      }
      if (f.size() == 2 && f[0] == '"' && f[1] == '"') continue;   // the null value: present, nothing to check
      if (rule.required() && only_separators(f, sep)) {
        s.add(ValidationCode::required_missing, off(f));
        continue;
      }
      Shape sh{&rule, rule.check, 0, nullptr};
      if (tag == kObx && n == 5) {
        sh.check = obx5_check(cur.field(2), sep.comp, sh.ncomp);
      } else {
        const TypeLimits tl = t_->type(rule.type);
        sh.ncomp = tl.ncomp;
        sh.subs = tl.ncomp ? tl.subs : nullptr;
      }
      if (!reps) {
        check_rep(s, sh, f, off(f), sep, tp_);
        continue;
      }
      const char* p = f.data();
      const char* const e = p + f.size();
      for (unsigned k = 0;; ++k) {
        const char* const q = static_cast<const char*>(std::memchr(p, sep.rep, static_cast<std::size_t>(e - p)));
        const char* const re = q ? q : e;
        if (rule.max_reps && k >= rule.max_reps) s.add(ValidationCode::too_many_repetitions, static_cast<std::uint32_t>(p - body));
        check_rep(s, sh, sv(p, static_cast<std::size_t>(re - p)), static_cast<std::uint32_t>(p - body), sep, tp_);
        if (!q) break;
        p = q + 1;
      }
    }
  }
}

}  // namespace hl7core
