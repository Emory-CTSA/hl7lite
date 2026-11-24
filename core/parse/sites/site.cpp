#include "hl7core/parse/sites/site.hpp"

#include <algorithm>
#include <cmath>
#include <cctype>
#include <initializer_list>
#include <string>

#include "hl7core/parse/records/batch.hpp"
#include "hl7core/parse/dispatch/engines/registry.hpp"
#include "hl7core/generated/hl7/routing_tables.hpp"
#include "hl7core/parse/sites/json.hpp"
#include "hl7core/parse/dispatch/plan_routing.hpp"
#include "matcher.hpp"
#include "site_loader.hpp"

namespace hl7core {

// frugal: REQ-036
const char* site_err_name(SiteErr e) {
  static constexpr const char* kNames[] = {
#define HL7CORE_X(n) #n,
      HL7CORE_PROFILE_ERRORS(HL7CORE_X)
#undef HL7CORE_X
  };
  static_assert(sizeof(kNames) / sizeof(kNames[0]) == static_cast<std::size_t>(kSiteErrCount));
  const auto i = static_cast<unsigned>(e);
  return i < static_cast<unsigned>(kSiteErrCount) ? kNames[i] : "unknown";
}

const std::vector<std::string>* Table::find(std::string_view key) const {
  auto it = std::lower_bound(rows.begin(), rows.end(), key,
                             [](const auto& r, std::string_view k) { return std::string_view(r.first) < k; });
  return it != rows.end() && it->first == key ? &it->second : nullptr;
}

// frugal: ISS-410  UCUM: the unit `s` (second) with the prefixes m (10^-3) and u or the micro sign (10^-6). The ms of one unit is
// 10^(3 + exponent): the factor is kept as mul / div so that the conversion is v * mul / div, as the unit spellings always were.
std::map<std::string, PeriodUnit, std::less<>> default_period_units() {
  struct Prefix {
    const char* name;
    int exp10;
  };
  static constexpr Prefix kPrefixes[] = {{"m", -3}, {"u", -6}, {"\xC2\xB5", -6}, {"", 0}};
  std::map<std::string, PeriodUnit, std::less<>> t;
  for (const Prefix& p : kPrefixes) {
    PeriodUnit u;
    for (int e = 3 + p.exp10; e > 0; --e) u.mul *= 10;
    for (int e = 3 + p.exp10; e < 0; ++e) u.div *= 10;
    t[std::string(p.name) + "s"] = u;
  }
  t["msec"] = t["ms"];
  t["sec"] = t["s"];
  PeriodUnit hz;   // 1 Hz is one cycle a second: 1000 ms / v
  hz.mul = 1000;
  hz.frequency = true;
  t["hz"] = t["/s"] = hz;
  return t;
}

// frugal: ISS-410
unsigned Site::default_version_index() const {
  const PlanRoutingTable& rt = PlanRoutingTable::builtin();
  return default_version.empty() ? rt.latest_version() : rt.version_index(default_version);
}

std::uint32_t Site::table_index(std::string_view n) const {
  for (std::size_t i = 0; i < tables.size(); ++i)
    if (tables[i].name == n) return static_cast<std::uint32_t>(i);
  return kNone;
}
std::uint32_t Site::recipe_index(std::string_view n) const {
  for (std::size_t i = 0; i < recipes.size(); ++i)
    if (recipes[i].name == n) return static_cast<std::uint32_t>(i);
  return kNone;
}
const Table* Site::table(std::string_view n) const {
  const auto i = table_index(n);
  return i == kNone ? nullptr : &tables[i];
}
const RecipeSet* Site::recipe(std::string_view n) const {
  const auto i = recipe_index(n);
  return i == kNone ? nullptr : &recipes[i];
}
const KindSpec* Site::kind(std::string_view n) const {
  for (const auto& k : kinds)
    if (k.name == n) return &k;
  return nullptr;
}
std::uint32_t Site::max_call_depth() const {
  std::uint32_t d = 0;
  for (const auto& r : recipes) d = std::max(d, r.call_depth);
  return d;
}

// frugal: REQ-019
// frugal: DES-021
bool regex_in_subset(std::string_view p) { return rx::compile(p, false) != nullptr; }

namespace site_impl {

// The key of a `kinds` entry naming its output record: one constant, so a rename touches one line.
inline constexpr std::string_view kKindRecordKey = "record";   // frugal: ISS-208  R22 (was "output", ABI 5)

// ---- sections ------------------------------------------------------------------------------------------------------

// frugal: REQ-019
bool Loader::fields(Value obj, std::initializer_list<Fld> fs) {
  for (const Fld& f : fs) {
    if (f.present) *f.present = false;
    const Value v = obj.find(f.key);
    Seg s(*this, f.key);
    if (!v) {
      if (f.required) return fail(SiteErr::missing_key);
      continue;
    }
    switch (f.t) {
      case Fld::T::text:
      case Fld::T::any_text:
        if (!want(v, Kind::string)) return false;
        if (f.t == Fld::T::text && v.as_string().empty()) return fail(SiteErr::bad_value);
        static_cast<std::string*>(f.dst)->assign(v.as_string());
        break;
      case Fld::T::flag:
        if (!want(v, Kind::boolean)) return false;
        *static_cast<bool*>(f.dst) = v.as_bool();
        break;
      case Fld::T::whole:
        if (!v.is_int()) return fail(SiteErr::wrong_type);
        if (v.as_int() < f.lo || v.as_int() > f.hi) return fail(SiteErr::bad_value);
        *static_cast<std::int64_t*>(f.dst) = v.as_int();
        break;
    }
    if (f.present) *f.present = true;
  }
  return true;
}

// frugal: ISS-146
bool Loader::options(Value v) {
  bool has_ver = false;
  if (!object_with(v, {"error_text_max_bytes", "default_version", "memo_entries", "period_units", "max_message_bytes",
                       "visit_id_sources"}) ||
      !fields(v, {Fld::whole("error_text_max_bytes", p_.error_text_max_bytes, 0, 0x7fffffff),
                  Fld::text("default_version", p_.default_version, false, &has_ver),
                  Fld::whole("memo_entries", p_.memo_entries, 2, 0x7fffffff),   // frugal: ISS-410
                  Fld::whole("max_message_bytes", p_.max_message_bytes, 1, INT64_MAX)}))   // frugal: ISS-450
    return false;
  if (has_ver && PlanRoutingTable::builtin().version_find(p_.default_version) < 0) {   // frugal: ISS-410
    Seg s(*this, "default_version");
    return fail(SiteErr::bad_value);
  }
  // frugal: ISS-502  visit_id_sources: a non-empty list of distinct "PV1-19" / "PID-18" (owner 2026-11-23)
  if (const Value vs = v.find("visit_id_sources")) {
    Seg s(*this, "visit_id_sources");
    if (!want(vs, Kind::array)) return false;
    p_.visit_id_sources.clear();
    if (!each_item(vs, [&](Value e) {
          if (!e.is_string()) return fail(SiteErr::wrong_type);
          const std::string_view t = e.as_string();
          const std::uint8_t k = t == "PV1-19" ? 0 : t == "PID-18" ? 1 : 2;
          if (k == 2 || std::find(p_.visit_id_sources.begin(), p_.visit_id_sources.end(), k) != p_.visit_id_sources.end())
            return fail(SiteErr::bad_value);
          p_.visit_id_sources.push_back(k);
          return true;
        }))
      return false;
    if (p_.visit_id_sources.empty()) return fail(SiteErr::bad_value);
  }
  // frugal: ISS-410  period_units: name -> ms per unit (a number > 0), or {"frequency": n} (ms = n / v, n > 0)
  if (const Value pu = v.find("period_units")) {
    Seg s(*this, "period_units");
    if (!want(pu, Kind::object)) return false;
    return each_named(pu, [&](std::string_view name, Value e) {
      std::string key(name);
      for (char& c : key) c = static_cast<char>(c >= 'A' && c <= 'Z' ? c + ('a' - 'A') : c);
      if (key.empty()) return fail(SiteErr::bad_value);
      PeriodUnit u;
      if (e.is_number()) {
        u.mul = e.as_double();
      } else if (want(e, Kind::object)) {
        if (!object_with(e, {"frequency"})) return false;
        const Value f = e.find("frequency");
        Seg s2(*this, "frequency");
        if (!f.is_number()) return fail(SiteErr::wrong_type);
        u.mul = f.as_double();
        u.frequency = true;
      } else {
        return false;
      }
      if (!(u.mul > 0) || !std::isfinite(u.mul)) return fail(SiteErr::bad_value);
      p_.period_units[key] = u;
      return true;
    });
  }
  return true;
}


// frugal: ISS-267
bool Loader::tz(Value v) {
  if (!object_with(v, {"zone", "fixed_offset_minutes", "repair", "ambiguous_walkback_minutes", "max_message_delay_minutes",
                       "fold_anchor_window_minutes", "ambiguous_default", "sender_stats_half_life_hours"}))
    return false;
  p_.has_tz = true;
  std::int64_t wb = p_.tz.ambiguous_walkback_minutes, fx = 0, md = p_.tz.max_message_delay_minutes,
               aw = p_.tz.fold_anchor_window_minutes, hl = p_.tz.sender_stats_half_life_hours;
  std::string ad = p_.tz.ambiguous_second ? "second" : "first";
  bool has_zone, has_fx, has_ad = false;
  if (!fields(v, {Fld::whole("ambiguous_walkback_minutes", wb, 0, 60),  // frugal: REQ-020
                  Fld::whole("max_message_delay_minutes", md, 0, 60),
                  Fld::whole("fold_anchor_window_minutes", aw, 0, 1440),
                  Fld::whole("sender_stats_half_life_hours", hl, 1, 8760),
                  Fld::text("ambiguous_default", ad, false, &has_ad),
                  Fld::text("zone", p_.tz.zone, false, &has_zone),
                  Fld::whole("fixed_offset_minutes", fx, -1439, 1439, false, &has_fx)}))
    return false;
  if (has_ad) {
    if (ad != "first" && ad != "second") {
      Seg s(*this, "ambiguous_default");
      return fail(SiteErr::bad_value);
    }
    p_.tz.ambiguous_second = ad == "second";
  }
  p_.tz.ambiguous_walkback_minutes = static_cast<int>(wb);
  p_.tz.max_message_delay_minutes = static_cast<int>(md);
  p_.tz.fold_anchor_window_minutes = static_cast<int>(aw);
  p_.tz.sender_stats_half_life_hours = static_cast<int>(hl);
  if (has_fx) {
    p_.tz.fixed = true;
    p_.tz.fixed_offset_minutes = static_cast<int>(fx);
  }
  if (has_zone == has_fx) return fail(SiteErr::bad_value);  // exactly one of zone / fixed offset
  const Value rep = v.find("repair");
  if (!rep) return true;
  Seg s(*this, "repair");
  if (!want(rep, Kind::array)) return false;
  return each_item(rep, [&](Value e) {
    std::int64_t sn = 0;
    // 1..7: the nearest 15-minute grid point is unique
    if (!object_with(e, {"snap_offset_minutes"}) || !fields(e, {Fld::whole("snap_offset_minutes", sn, 1, 7, true)})) return false;
    p_.tz.repair.push_back({static_cast<int>(sn)});
    return true;
  });
}

bool Loader::tables(Value v) {
  if (!want(v, Kind::object)) return false;
  return each_named(v, [&](std::string_view name, Value t) {
    if (name.empty()) return fail(SiteErr::bad_value);
    if (!want(t, Kind::object)) return false;
    Table tb;
    tb.name = std::string(name);
    if (!each_named(t, [&](std::string_view key, Value row) {
          std::vector<std::string> vals;
          if (!string_list(row, vals, false)) return false;
          tb.rows.emplace_back(std::string(key), std::move(vals));
          return true;
        }))
      return false;
    std::sort(tb.rows.begin(), tb.rows.end(), [](const auto& a, const auto& b) { return a.first < b.first; });
    p_.tables.push_back(std::move(tb));
    return true;
  });
}

bool Loader::recipe_headers(Value v) {
  if (!want(v, Kind::object)) return false;
  std::size_t i = 0;
  bool ok = true;
  v.each_member([&](std::string_view name, Value rs) {
    if (!ok) return;
    Seg s(*this, i++, true);
    if (name.empty()) {
      ok = fail(SiteErr::bad_value);
      return;
    }
    if (!want(rs, Kind::object) || !check_keys(rs, {"outputs", "max_components", "select", "rules", "post"})) {
      ok = false;
      return;
    }
    RecipeSet set;
    set.name = std::string(name);
    set.max_components = static_cast<std::uint32_t>(kMaxComponents);
    if (const Value sel = rs.find("select")) {  // frugal: ISS-142
      Seg s2(*this, "select");
      if (!want(sel, Kind::object) || !check_keys(sel, {"component", "prefer"})) {
        ok = false;
        return;
      }
      const Value comp = sel.find("component");
      const Value pref = sel.find("prefer");
      if (!comp || !pref) {
        ok = fail(SiteErr::missing_key);
        return;
      }
      Seg s3(*this, "component");
      if (!comp.is_int()) {
        ok = fail(SiteErr::wrong_type);
        return;
      }
      if (comp.as_int() < 1 || comp.as_int() > static_cast<std::int64_t>(kMaxComponents)) {
        ok = fail(SiteErr::bad_value);
        return;
      }
      set.select_component = static_cast<std::uint32_t>(comp.as_int());
      Seg s4(*this, "prefer");
      if (!string_list(pref, set.select_prefer)) {
        ok = false;
        return;
      }
      if (set.select_prefer.empty()) {
        ok = fail(SiteErr::bad_value);
        return;
      }
    }
    if (const Value mc = rs.find("max_components")) {
      Seg s2(*this, "max_components");
      if (!mc.is_int()) {
        ok = fail(SiteErr::wrong_type);
        return;
      }
      if (mc.as_int() < 1 || mc.as_int() > static_cast<std::int64_t>(kMaxComponents)) {
        ok = fail(SiteErr::bad_value);
        return;
      }
      set.max_components = static_cast<std::uint32_t>(mc.as_int());
    }
    const Value outs = rs.find("outputs");
    Seg s2(*this, "outputs");
    if (!outs) {
      ok = fail(SiteErr::missing_key);
      return;
    }
    if (!string_list(outs, set.outputs)) {
      ok = false;
      return;
    }
    if (set.outputs.empty()) {
      ok = fail(SiteErr::bad_value);
      return;
    }
    for (std::size_t a = 0; a < set.outputs.size(); ++a) {
      Seg s3(*this, a);
      if (!is_ident(set.outputs[a])) {
        ok = fail(SiteErr::bad_value);
        return;
      }
      if (reserved_output_name(set.outputs[a])) {
        ok = fail(SiteErr::reserved_name);
        return;
      }
      for (std::size_t b = 0; b < a; ++b)
        if (set.outputs[b] == set.outputs[a]) {
          ok = fail(SiteErr::duplicate_id);
          return;
        }
    }
    p_.recipes.push_back(std::move(set));
  });
  return ok;
}

bool Loader::recipe_bodies(Value v) {
  std::size_t i = 0;
  bool ok = true;
  v.each_member([&](std::string_view, Value rs) {
    if (!ok) return;
    const std::uint32_t si = static_cast<std::uint32_t>(i);
    Seg s(*this, i++, true);
    if (const Value rules = rs.find("rules")) {
      Seg s2(*this, "rules");
      if (!want(rules, Kind::array)) {
        ok = false;
        return;
      }
      std::vector<Value> whens;
      std::size_t k = 0;
      rules.each([&](Value r) {
        if (!ok) return;
        Seg s3(*this, k);
        if (!rule(r, si, k, whens)) ok = false;
        ++k;
      });
      if (!ok) return;
    }
    if (const Value post = rs.find("post")) {
      Seg s2(*this, "post");
      if (!then_list(post, si, p_.recipes[si].post)) ok = false;
    }
  });
  return ok;
}

bool Loader::vendors(Value v) {
  if (!want(v, Kind::array)) return false;
  return each_item(v, [&](Value e) {
    if (!object_with(e, {"id", "match", "default", "codes"})) return false;
    Vendor vd;
    if (!fields(e, {Fld::text("id", vd.id)}) || !unique_id(p_.vendors, vd.id) || !fields(e, {Fld::flag("default", vd.is_default)}))
      return false;
    if (const Value m = e.find("match")) {
      Seg s2(*this, "match");
      if (!want(m, Kind::object) || !field_at(m, "field", vd.field) || !matchers(m, vd.match, nullptr, false, "field")) return false;
    } else if (!vd.is_default) {
      Seg s2(*this, "match");
      return fail(SiteErr::missing_key);
    }
    if (const Value cd = e.find("codes")) {
      Seg s2(*this, "codes");
      if (!want(cd, Kind::object)) return false;
      if (!each_named(cd, [&](std::string_view role, Value code) {
            if (role.empty()) return fail(SiteErr::bad_value);
            if (!want(code, Kind::string)) return false;
            vd.codes.emplace_back(std::string(role), std::string(code.as_string()));
            return true;
          }))
        return false;
    }
    p_.vendors.push_back(std::move(vd));
    return true;
  });
}

bool Loader::dispatch(Value v) {
  if (!want(v, Kind::array)) return false;
  return each_item(v, [&](Value e) {
    if (!object_with(e, {"id", "field", "when", "kind", "requires"})) return false;
    DispatchRule d;
    std::string field;
    if (!fields(e, {Fld::text("id", d.id), Fld::text("field", field), Fld::text("kind", d.kind)}) || !unique_id(p_.dispatch, d.id))
      return false;
    {
      Seg s2(*this, "field");
      if (!field_ref(field, d.field)) return false;
    }
    if (const Value w = e.find("when"); w && !cond_at(w, "when", d.when)) return false;
    if (const Value rq = e.find("requires")) {
      Seg s2(*this, "requires");
      if (!object_with(rq, {"field", "when"}) || !field_at(rq, "field", d.req_field)) return false;
      if (const Value w = rq.find("when"); w && !cond_at(w, "when", d.req_when)) return false;
      d.has_requires = true;
    }
    p_.dispatch.push_back(std::move(d));
    return true;
  });
}

// `kinds`: kind name -> {<kKindRecordKey>, family?, rows?, map?, channel_type?, sample_value_type?, sample_period?}. Defaults by record.
bool Loader::kinds(Value v) {
  if (!want(v, Kind::object)) return false;
  p_.has_kinds = true;
  return each_named(v, [&](std::string_view name, Value e) {
    if (name.empty()) return fail(SiteErr::bad_value);
    if (!object_with(e, {kKindRecordKey, "family", "rows", "map", "channel_type", "sample_value_type", "sample_period"})) return false;
    KindSpec k;
    k.name = std::string(name);
    if (!fields(e, {Fld::text(kKindRecordKey, k.record)})) return false;
    using F = KindSpec::Family;
    using R = KindSpec::Rows;
    if (k.record == "adt_event") k.family = F::adt, k.rows = R::per_message;
    else if (k.record == "lab_result") k.family = F::patient, k.rows = R::per_obx;
    else if (k.record == "waveform_segment") k.rows = R::per_sample_obx;
    else if (k.record != "numeric_sample" && k.record != "alarm") {
      Seg s2(*this, kKindRecordKey);
      return fail(SiteErr::bad_value);
    }
    std::string t;
    bool present = false;
    if (!fields(e, {Fld::text("family", t, false, &present)})) return false;
    if (present) {
      const F want_f = k.family;
      k.family = t == "bed" ? F::bed : t == "adt" ? F::adt : t == "patient" ? F::patient : static_cast<F>(255);
      if (k.family != want_f) {  // the family follows the output; a different value is a contradiction
        Seg s2(*this, "family");
        return fail(SiteErr::bad_value);
      }
    }
    if (!fields(e, {Fld::text("rows", t, false, &present)})) return false;
    if (present) {
      const R r = t == "per_obx" ? R::per_obx : t == "per_sample_obx" ? R::per_sample_obx : t == "per_message" ? R::per_message
                                                                                                           : static_cast<R>(255);
      if (r != k.rows) {  // one row granularity per output (docs/HL7CORE_PY.md 3.3-3.6)
        Seg s2(*this, "rows");
        return fail(SiteErr::bad_value);
      }
    }
    if (const Value m = e.find("map")) {
      Seg s2(*this, "map");
      std::vector<std::string> ms;
      if (m.kind() == Kind::string) ms.emplace_back(m.as_string());
      else if (!string_list(m, ms)) return false;
      for (std::size_t j = 0; j < ms.size(); ++j) {
        Seg s3(*this, j);
        if (ms[j] == "header") k.map_header = true;
        else if (ms[j] == "obx_codes" && k.family == F::bed) k.map_obx_codes = true;
        else return fail(SiteErr::bad_value);
      }
    }
    if (const Value ct = e.find("channel_type")) {
      Seg s2(*this, "channel_type");
      std::string tn;
      if (k.family != F::bed) return fail(SiteErr::unknown_key);
      if (!object_with(ct, {"table", "default"}) ||
          !fields(ct, {Fld::text("table", tn), Fld::any_text("default", k.channel_type_default, false)}))
        return false;
      k.channel_type_table = p_.table_index(tn);
      if (k.channel_type_table == kNone) {
        Seg s3(*this, "table");
        return fail(SiteErr::unknown_table);
      }
    }
    const bool wave = k.record == "waveform_segment";
    if (e.find("sample_value_type") && !wave) {
      Seg s2(*this, "sample_value_type");
      return fail(SiteErr::unknown_key);
    }
    if (!fields(e, {Fld::text("sample_value_type", k.sample_value_type, false)})) return false;
    if (const Value sp = e.find("sample_period")) {
      Seg s2(*this, "sample_period");
      if (!wave) return fail(SiteErr::unknown_key);
      std::string unit;
      if (!object_with(sp, {"name_contains", "unit"}) ||
          !fields(sp, {Fld::text("name_contains", k.sample_period_contains), Fld::text("unit", unit, false, &present)}))
        return false;
      if (present) {  // frugal: ISS-410  the unit of an empty OBX-6: a name of the unit table (options.period_units)
        for (char& c : unit) c = static_cast<char>(c >= 'A' && c <= 'Z' ? c + ('a' - 'A') : c);
        Seg s3(*this, "unit");
        if (p_.period_units.find(unit) == p_.period_units.end()) return fail(SiteErr::bad_value);
        k.sample_period_unit = unit;
      }
    }
    p_.kinds.push_back(std::move(k));
    return true;
  });
}

// frugal: REQ-055
bool Loader::value_rules(Value v) {
  if (!want(v, Kind::array)) return false;
  return each_item(v, [&](Value e) {
    if (!object_with(e, {"id", "engine", "plan", "fields", "tests"})) return false;
    ValueRule r;
    std::string engine, plan;
    const bool has_plan = static_cast<bool>(e.find("plan"));
    if (has_plan && e.find("engine")) {   // one key or the other
      Seg s2(*this, "plan");
      return fail(SiteErr::bad_value);
    }
    if (!fields(e, {Fld::text("id", r.id), has_plan ? Fld::text("plan", plan) : Fld::text("engine", engine)}) ||
        !unique_id(p_.value_rules, r.id))
      return false;
    if (has_plan) {
      Seg s2(*this, "plan");
      // a plan that is unknown, is `none`, or uses an engine that is not built (nm_i64, sn_cmp, ...) is a load error
      const PlanRoutingTable& rt = PlanRoutingTable::builtin();
      const int pid = rt.plan_id(plan);
      if (pid <= 0 || rt.plan(static_cast<unsigned>(pid)).none()) return fail(SiteErr::bad_value);
      // a plan whose target has no schema column cannot be stored (REQ-062)
      // frugal: REQ-062
      for (const ParsePlanEntry& pe : rt.plan(static_cast<unsigned>(pid)))
        if (pe.target >= std::size(generated::kPlanRoutingTargets) || target_columns(generated::kPlanRoutingTargets[pe.target]).n == 0)
          return fail(SiteErr::bad_value);
      r.plan_id = static_cast<std::uint8_t>(pid);
      r.engine = static_cast<std::uint8_t>(rt.plan(static_cast<unsigned>(pid)).single_engine());
    } else {
      Seg s2(*this, "engine");
      const EngineId id = engine_from_name(engine);   // an engine that is unknown or not instantiated (i64) is a load error
      if (id == EngineId::none || !engine_instantiated(id)) return fail(SiteErr::bad_value);
      r.engine = static_cast<std::uint8_t>(id);
    }
    if (const Value fl = e.find("fields")) {
      Seg s2(*this, "fields");
      std::vector<std::string> names;
      if (!string_list(fl, names)) return false;
      for (const auto& n : names) {
        FieldRef f;
        if (!field_ref(n, f)) return false;
        r.fields.push_back(f);
      }
    }
    if (r.fields.empty()) r.fields.push_back(FieldRef{segment_tag("OBX"), 5});
    const Value ts = e.find("tests");
    Seg s2(*this, "tests");
    if (!ts) return fail(SiteErr::missing_key);
    if (!want(ts, Kind::array)) return false;
    if (!each_item(ts, [&](Value te) {
          ValueTest t;
          std::string field;
          if (!object_with(te, {"field", "when"}) || !fields(te, {Fld::text("field", field)})) return false;
          {
            Seg s4(*this, "field");
            if (!field_ref(field, t.field)) return false;
          }
          if (const Value w = te.find("when"); w && !cond_at(w, "when", t.when)) return false;
          r.tests.push_back(std::move(t));
          return true;
        }))
      return false;
    if (r.tests.empty()) return fail(SiteErr::bad_value);
    p_.value_rules.push_back(std::move(r));
    return true;
  });
}

bool Loader::coding(Value v) {
  if (!want(v, Kind::array)) return false;
  return each_item(v, [&](Value e) {
    if (!object_with(e, {"id", "version", "sha256", "file"})) return false;
    CodingRef c;
    if (!fields(e, {Fld::text("id", c.id), Fld::text("version", c.version), Fld::text("sha256", c.sha256),
                    Fld::text("file", c.file, false)}))
      return false;
    bool hex = c.sha256.size() == 64;
    for (char ch : c.sha256) hex = hex && ((ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f'));
    if (!hex) {
      Seg s2(*this, "sha256");
      return fail(SiteErr::bad_value);
    }
    p_.coding.push_back(std::move(c));
    return true;
  });
}

// `header` (DES-056): any of the fixed slots; an omitted slot keeps its default. Runs after the recipes are compiled.
// frugal: DES-056
bool Loader::header(Value v) {
  if (!want(v, Kind::object)) return false;
  if (!check_keys(v, {"pv1_3", "pid_3", "pid_5", "pid_18"})) return false;
  for (HeaderSlot& slot : p_.header) {
    const Value s = v.find(slot.name);
    if (!s) continue;
    Seg sg(*this, slot.name);
    if (!object_with(s, {"field", "recipe", "outputs"})) return false;
    if (!field_at(s, "field", slot.field)) return false;
    if (!fields(s, {Fld::text("recipe", slot.recipe)})) return false;
    const RecipeSet* rs = p_.recipe(slot.recipe);
    {
      Seg sr(*this, "recipe");
      if (!rs) return fail(SiteErr::unknown_recipe);
    }
    const Value o = s.find("outputs");
    Seg so(*this, "outputs");
    if (!o) return fail(SiteErr::missing_key);
    std::vector<std::string> names;
    if (!string_list(o, names)) return false;
    if (names.empty() || names.size() > kHeaderOutputs) return fail(SiteErr::bad_value);
    for (std::size_t i = 0; i < kHeaderOutputs; ++i) {
      slot.outputs[i] = i < names.size() ? names[i] : std::string();
      if (i < names.size() && rs->output_index(names[i]) == kNone) {
        Seg si(*this, i);
        return fail(SiteErr::undefined_output);
      }
    }
  }
  return true;
}

// `rejects` (DES-056): the reject codes that apply. utf8 and parse are mandatory (missing_key); multiple_msh and missing_pid may
// be left out.
// frugal: DES-056
bool Loader::rejects(Value v) {
  std::vector<std::string> codes;
  if (!string_list(v, codes)) return false;
  static constexpr std::string_view kNames[] = {"utf8", "parse", "multiple_msh", "missing_pid"};
  std::uint8_t mask = 0;
  for (std::size_t i = 0; i < codes.size(); ++i) {
    unsigned k = 0;
    while (k < 4 && codes[i] != kNames[k]) ++k;
    Seg s(*this, i);
    if (k == 4 || (mask >> k & 1u)) return fail(SiteErr::bad_value);
    mask = static_cast<std::uint8_t>(mask | 1u << k);
  }
  if ((mask & kRejectsMandatory) != kRejectsMandatory) return fail(SiteErr::missing_key);
  p_.rejects = mask;
  return true;
}

// frugal: DES-021
bool Loader::cycles() {
  const std::size_t n = p_.recipes.size();
  std::vector<std::uint8_t> color(n, 0);
  struct Dfs {
    Loader& l;
    std::vector<std::uint8_t>& color;
    bool visit(std::uint32_t i) {
      color[i] = 1;
      std::uint32_t depth = 0;
      for (std::uint32_t c : l.p_.recipes[i].calls) {
        if (color[c] == 1) {
          Seg s(l, "recipes");
          Seg s2(l, i, true);
          return l.fail(SiteErr::recipe_cycle);
        }
        if (color[c] == 0 && !visit(c)) return false;
        depth = std::max(depth, 1 + l.p_.recipes[c].call_depth);
      }
      l.p_.recipes[i].call_depth = depth;
      color[i] = 2;
      return true;
    }
  } dfs{*this, color};
  for (std::uint32_t i = 0; i < n; ++i)
    if (color[i] == 0 && !dfs.visit(i)) return false;
  return true;
}

bool Loader::run(Value root) {
  if (!want(root, Kind::object)) return false;
  if (!check_keys(root, {"profile_format", "name", "layers", "tz", "tables", "recipes", "vendors", "dispatch", "kinds",
                         "value_rules", "examples", "coding", "options", "header", "rejects"}))  // frugal: ISS-286  `examples` is accepted and ignored (the profile tool reads it)
    return false;
  {
    Seg s(*this, "profile_format");
    const Value pf = root.find("profile_format");
    if (!pf) return fail(SiteErr::missing_key);
    if (!pf.is_int()) return fail(SiteErr::wrong_type);
    if (pf.as_int() != kProfileFormat) return fail(SiteErr::bad_format);
  }
  if (!req_string(root, "name", p_.name)) return false;
  auto sect = [&](const char* key, bool (Loader::*fn)(Value)) {
    const Value v = root.find(key);
    if (!v) return true;
    Seg s(*this, key);
    return (this->*fn)(v);
  };
  if (const Value ly = root.find("layers")) {
    Seg s(*this, "layers");
    if (!string_list(ly, p_.layers)) return false;
  }
  if (!sect("tz", &Loader::tz) || !sect("options", &Loader::options) || !sect("tables", &Loader::tables) || !sect("recipes", &Loader::recipe_headers))
    return false;
  if (p_.layers.size() >= 2 && !p_.has_tz) {  // a site (layered over base layers) must name its zone (ISS-119) frugal: REQ-020
    Seg s(*this, "tz");
    return fail(SiteErr::missing_key);
  }
  if (const Value rc = root.find("recipes")) {
    Seg s(*this, "recipes");
    if (!recipe_bodies(rc)) return false;
  }
  return sect("header", &Loader::header) && sect("rejects", &Loader::rejects) &&  // frugal: DES-056
         sect("vendors", &Loader::vendors) && sect("dispatch", &Loader::dispatch) && sect("kinds", &Loader::kinds) &&
         sect("value_rules", &Loader::value_rules) &&
         sect("coding", &Loader::coding) && cycles();
}

}  // namespace site_impl

using site_impl::Loader;


// frugal: DES-020
// frugal: REQ-019
LoadResult load_site(std::string_view text) {
  LoadResult r;
  json::Document doc;
  const json::Error je = doc.parse(text);
  if (!je.ok()) {
    r.error.code = SiteErr::json_syntax;
    r.error.offset = je.offset;
    r.error.json_error = json::error_name(je.code);
    return r;
  }
  auto prof = std::make_shared<Site>();
  Loader ld(*prof);
  if (!ld.run(doc.root())) {
    r.error = ld.take_error();
    return r;
  }
  r.site = std::move(prof);
  return r;
}

// frugal: ISS-288
SiteError check_site(const Site& p) {
  SiteError e;
  if (!p.has_kinds) {
    e.code = SiteErr::missing_key;
    e.path = "/kinds";
  }
  return e;
}

}  // namespace hl7core
