// Benchmark number / time / equal-work hooks (ISS-289): the former direct C++ calls of bindings/python/src/bench.cpp.
#include "hl7core/eval/benches/c/eq_c.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <new>
#include <string_view>
#include <vector>

#include "hl7core/parse/extract.hpp"
#include "hl7core/parse/parsers/message.hpp"
#include "hl7core/parse/sites/profile.hpp"
#include "hl7core/parse/parsers/separators.hpp"
#include "hl7core/parse/parsers/text.hpp"
#include "hl7core/parse/parsers/time.hpp"

namespace {
inline hl7c_status st(int32_t code, int64_t pos = 0) { return hl7c_status{code, pos}; }
}  // namespace

struct hl7cb_eq {
  std::unique_ptr<hl7core::ParsePlanExtractor> ex;
  hl7core::Message msg;
  std::vector<float> f32;  // scratch
  std::vector<double> f64;  // scratch
  struct Arr {
    int32_t kind;
    std::size_t off, n;  // into pool32 / pool64
  };
  std::vector<Arr> arrs;
  std::vector<float> pool32;
  std::vector<double> pool64;
};

extern "C" {

// frugal: ISS-289
hl7c_status hl7cb_decode_f64(const char* text, int64_t len, char comp, char rep, double* out, int64_t cap, int64_t* n) {
  if (!text && len) return st(HL7C_E_ARG, 1);
  if (!out) return st(HL7C_E_ARG, 5);
  if (!n) return st(HL7C_E_ARG, 7);
  if (len < 0 || cap < 0) return st(HL7C_E_RANGE);
  hl7core::Separators seps;
  seps.comp = comp;
  seps.rep = rep;
  hl7core::NumberCounts c;
  *n = static_cast<int64_t>(hl7core::decode_numbers_f64(std::string_view(text, static_cast<std::size_t>(len)), seps, out,
                                                        static_cast<std::size_t>(cap), c));
  return st(HL7C_OK);
}

// frugal: ISS-289
hl7c_status hl7cb_epoch_ns(const char* text, int64_t len, int64_t* ns, int32_t* ok) {
  if (!text && len) return st(HL7C_E_ARG, 1);
  if (!ns) return st(HL7C_E_ARG, 3);
  if (!ok) return st(HL7C_E_ARG, 4);
  static const hl7core::TimeParser tp{hl7core::Profile{}};
  const hl7core::TimeValue r = tp.parse(std::string_view(text, static_cast<std::size_t>(len)));
  *ns = r.ok() ? r.utc_ns : 0;
  *ok = r.ok() ? 1 : 0;
  return st(HL7C_OK);
}

// frugal: ISS-289
hl7c_status hl7cb_eq_open(const char* profile_json, int64_t len, hl7cb_eq** out) {
  if (!profile_json) return st(HL7C_E_ARG, 1);
  if (!out) return st(HL7C_E_ARG, 3);
  const hl7core::LoadResult lr = hl7core::load_profile(std::string_view(profile_json, static_cast<std::size_t>(len)));
  if (!lr.ok()) return st(HL7C_E_SITE, -1);
  try {
    auto h = std::make_unique<hl7cb_eq>();
    h->ex = std::make_unique<hl7core::ParsePlanExtractor>(hl7core::EngineContext{});
    h->ex->set_value_rules(lr.profile);
    *out = h.release();
  } catch (const std::bad_alloc&) {
    return st(HL7C_E_NOMEM);
  }
  return st(HL7C_OK);
}

void hl7cb_eq_close(hl7cb_eq* h) { delete h; }

// frugal: ISS-289
// The route of the C++ runner's process_eq (eval/benches/runners/hl7core/hl7core_runner.cpp).
hl7c_status hl7cb_eq_run(hl7cb_eq* h, const char* msg, int64_t len, uint64_t* touched, int64_t* tokens, int64_t* arrays) {
  if (!h) return st(HL7C_E_ARG, 1);
  if (!msg && len) return st(HL7C_E_ARG, 2);
  if (!touched || !tokens || !arrays) return st(HL7C_E_ARG, 4);
  const std::string_view text(msg, static_cast<std::size_t>(len));
  hl7core::Message& m = h->msg;
  const auto pr = hl7core::parse(text, m, hl7core::ParseOptions{true});
  if (!pr.ok()) return st(HL7C_E_PARSE, 0);
  const hl7core::Separators& sp = m.separators();
  static constexpr std::uint32_t kObx = hl7core::segment_tag("OBX"), kPid = hl7core::segment_tag("PID"),
                                 kPv1 = hl7core::segment_tag("PV1"), kObr = hl7core::segment_tag("OBR");
  h->arrs.clear();
  h->pool32.clear();
  h->pool64.clear();
  std::uint64_t t = 0;
  std::int64_t tok = 0;
  try {
    h->ex->begin(m);
    for (std::size_t i = 0, n = m.segment_count(); i < n; ++i) {
      const std::uint32_t tg = m.tag(i);
      if (tg == kObx && m.is_segment(i, kObx)) {
        const std::string_view v = m.field(i, 5);
        if (v.empty()) continue;
        tok += 1 + std::count(v.begin(), v.end(), '~') + std::count(v.begin(), v.end(), '^');
        const std::string_view ty = m.field(i, 2);
        if (ty != "NM" && ty != "NA") continue;
        const hl7core::ParsePlanRef& plan = h->ex->plan(m, i, 5);
        if (plan.n != 1 || plan.e[0].comp != 0) continue;
        const std::uint8_t eng = plan.e[0].engine;
        if (eng == static_cast<std::uint8_t>(hl7core::EngineId::f32)) {
          h->f32.resize(v.size() / 2 + 1);
          hl7core::NumberCounts nc;
          const std::size_t k = hl7core::decode_numbers(v, sp, h->f32.data(), h->f32.size(), nc);
          h->arrs.push_back({HL7CB_EQ_F32, h->pool32.size(), k});
          h->pool32.insert(h->pool32.end(), h->f32.begin(), h->f32.begin() + static_cast<std::ptrdiff_t>(k));
        } else if (eng == static_cast<std::uint8_t>(hl7core::EngineId::f64)) {
          h->f64.clear();
          hl7core::for_each_number_f64(v, sp, [&](double d) { h->f64.push_back(d); });
          h->arrs.push_back({HL7CB_EQ_F64, h->pool64.size(), h->f64.size()});
          h->pool64.insert(h->pool64.end(), h->f64.begin(), h->f64.end());
        }
      } else if ((tg == kPid || tg == kPv1 || tg == kObr) && m.is_segment(i, tg)) {
        m.for_each_field(i, [&](std::size_t, std::string_view f) { t += f.size(); });
      }
    }
  } catch (const std::bad_alloc&) {
    return st(HL7C_E_NOMEM);
  }
  *touched = t;
  *tokens = tok;
  *arrays = static_cast<int64_t>(h->arrs.size());
  return st(HL7C_OK);
}

// frugal: ISS-289
hl7c_status hl7cb_eq_array(const hl7cb_eq* h, int64_t i, int32_t* kind, const void** data, int64_t* n) {
  if (!h) return st(HL7C_E_ARG, 1);
  if (!kind || !data || !n) return st(HL7C_E_ARG, 3);
  if (i < 0 || static_cast<std::size_t>(i) >= h->arrs.size()) return st(HL7C_E_RANGE, i);
  const auto& a = h->arrs[static_cast<std::size_t>(i)];
  *kind = a.kind;
  *n = static_cast<int64_t>(a.n);
  *data = a.kind == HL7CB_EQ_F32 ? static_cast<const void*>(h->pool32.data() + a.off) : static_cast<const void*>(h->pool64.data() + a.off);
  return st(HL7C_OK);
}

}  // extern "C"
