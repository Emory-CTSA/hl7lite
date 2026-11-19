// Micro-benchmark of OBX-5 engine dispatch (ISS-217, decision R2 of docs/API_REVIEW.md section 5; plan .frugal/plans/r2-r23-bench.md A).
// The same OBX-5 fields of the same parsed messages are decoded several ways:
//   a_direct    what the old builder did (bed_rows.cpp:1100-1160 at e309b39, deleted at 5f): detail::float_token on the first token of an NM field,
//               sample_tokens + decode_floats for an NA field (the OBX-2 text picks the path, standing in for the bed kind)
//   b_fixed     no lookup: the v251 NM / NA plan picked by the same OBX-2 compare as a_direct, then the engine decode() (engine cost alone)
//   b_routed    obx5_parse_plan(version, OBX-2) per OBX (version once per message), then the plan's engine decode() (F32 / F64)
//   b_cached    as b_routed, the plan cached per (MSH-9 message type, OBX-2) in a small direct-mapped table across messages
//   b_extobx5   ParsePlanExtractor::begin + ParsePlanExtractor::obx5 (the extractor's own type cache), then the engine decode()
//   c_store     ParsePlanExtractor::store_rows (one row per OBX) with bed-kind-like StoreBindings: MSH-7 dt, OBX-14 dt, OBX-5 as f32
//               (vitals) or the sibling group f32 + list<f32> picked by OBX-2 (waveform, ISS-231), extras; the binding is picked
//               per message outside the timed region
//   c_store0    as c_store with store_unbound = false (unbound fields skipped, not stored in extras; ISS-229)
// Messages are split (RecordSplitter) and parsed (parse()) before timing; every variant walks the same segments. Values go to an
// output array (a, b) or a RecordBatch (c); a checksum over the stored values (order-independent, plus the count) is compared
// across variants: PARITY same/different.
// Output: per group (vitals: no NA OBX; wave: any NA OBX) and variant, min over reps of ns/message and ns/OBX (ns/sample for wave),
// the delta to a_direct, and the checksum.
// Usage: hl7core_dispatch_bench [--reps=N] [--min-ms=M] [--cpu=N] [--synth=N] [FILE.hl7 ...]
//   no FILE: eval/benches/data/synth/vitals.hl7 and eval/benches/data/synth/waveform.hl7 when they exist, else N (default 2000) in-memory
//   synthetic ORU^R01 messages (half vitals NM, half waveform NA).
// Build: -DHL7CORE_BUILD_MICROBENCH=ON (target hl7core_dispatch_bench).
#include <algorithm>
#include <bit>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <functional>
#include <limits>
#include <memory>
#include <sstream>
#include <string>
#include <string_view>
#include <vector>

#include <sched.h>

#include "hl7core/parse/records/batch.hpp"
#include "hl7core/parse/framing/framing.hpp"
#include "hl7core/parse/dispatch/engines/registry.hpp"
#include "hl7core/parse/extract.hpp"
#include "hl7core/generated/hl7/routing_tables.hpp"
#include "hl7core/parse/parsers/message.hpp"
#include "hl7core/parse/sites/profile.hpp"
#include "hl7core/parse/dispatch/plan_routing.hpp"
#include "hl7core/parse/parsers/text.hpp"
#include "hl7core/parse/parsers/time.hpp"

#if HL7CORE_NUMBER_WINDOW
#include <emmintrin.h>
#endif

namespace {

using namespace hl7core;

constexpr std::uint32_t kObx = segment_tag("OBX");
constexpr std::uint8_t kTFloat = 5, kTList = 12;   // indexes into generated::kPlanRoutingTargets
static_assert(std::string_view(generated::kPlanRoutingTargets[kTFloat]) == "float" && std::string_view(generated::kPlanRoutingTargets[kTList]) == "float_list");

struct Rng {  // splitmix64
  std::uint64_t s;
  explicit Rng(std::uint64_t seed) : s(seed) {}
  std::uint64_t next() {
    std::uint64_t z = (s += 0x9e3779b97f4a7c15ull);
    z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ull;
    z = (z ^ (z >> 27)) * 0x94d049bb133111ebull;
    return z ^ (z >> 31);
  }
  unsigned below(unsigned n) { return static_cast<unsigned>((next() >> 33) % n); }
};

// ---- copies of the bed_rows.cpp helpers (e309b39) ------------------------------------------------------------------------------
std::string_view nul(std::string_view v) { return v == "\"\"" ? std::string_view() : v; }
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

// ---- synthetic corpus ------------------------------------------------------------------------------------------------------------------
std::string num_token(Rng& r, bool wave) {
  char b[32];
  if (wave) {
    const int v = static_cast<int>(r.below(4096)) - 2048;
    if (r.below(2)) std::snprintf(b, sizeof b, "%d", v);
    else std::snprintf(b, sizeof b, "%d.%02u", v, r.below(100));
  } else {
    const unsigned v = 30 + r.below(170);
    if (r.below(3) == 0) std::snprintf(b, sizeof b, "%u", v);
    else std::snprintf(b, sizeof b, "%u.%u", v, r.below(10));
  }
  return b;
}

std::vector<std::string> synth(unsigned n) {
  static const char* const kNm[] = {"HR^Heart rate", "SPO2^SpO2", "RR^Resp rate", "TEMP^Temp", "NBPS^NBP sys", "NBPD^NBP dia"};
  static const char* const kNa[] = {"ECGII^ECG II", "PLETH^Pleth", "RESP^Resp", "ART^Arterial"};
  std::vector<std::string> out;
  Rng r(217);
  for (unsigned i = 0; i < n; ++i) {
    const bool wave = i % 2 == 1;
    std::string m = "MSH|^~\\&|MON|ICU|RCV|HOSP|20240102030405.123||ORU^R01|" + std::to_string(100000 + i) + "|P|2.5.1\r";
    m += "PV1|1|I|ICU^" + std::to_string(1 + r.below(20)) + "^BED" + std::to_string(1 + r.below(30)) + "\r";
    m += "OBR|1|||" + std::string(wave ? "WAVE" : "VITALS") + "|||20240102030405\r";
    const unsigned nobx = wave ? 1 + r.below(2) : 1 + r.below(4);
    for (unsigned k = 0; k < nobx; ++k) {
      m += "OBX|" + std::to_string(k + 1) + (wave ? "|NA|" : "|NM|") + (wave ? kNa[r.below(4)] : kNm[r.below(6)]) + "||";
      if (wave) {
        const unsigned ns = 125 + r.below(376);
        for (unsigned s = 0; s < ns; ++s) {
          if (s) m += '^';
          m += num_token(r, true);
        }
      } else {
        m += num_token(r, false);
      }
      m += wave ? "|mV" : "|bpm";
      m += "|||||F|||20240102030405\r";
    }
    out.push_back(std::move(m));
  }
  return out;
}

// ---- checksum ---------------------------------------------------------------------------------------------------------------------------
struct Sum {
  std::uint64_t h = 0, n = 0;
  void add(float v) {
    std::uint32_t b;
    std::memcpy(&b, &v, 4);
    std::uint64_t z = b + 0x9e3779b97f4a7c15ull;
    z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ull;
    z = (z ^ (z >> 27)) * 0x94d049bb133111ebull;
    h += z ^ (z >> 31);
    ++n;
  }
  bool operator==(const Sum& o) const { return h == o.h && n == o.n; }
};

// ---- the message group -------------------------------------------------------------------------------------------------------------------
struct Group {
  std::string name;
  std::vector<std::unique_ptr<Message>> msgs;
  std::size_t obx = 0, nm = 0, samples = 0, out_cap = 0;   // OBX segments, NA samples, the output bound of the a/b variants
};

// ---- variants a, b: values into `out`, returns the count ------------------------------------------------------------------------------
struct Counts {
  std::size_t bad = 0, empty = 0, rounded = 0, too_wide = 0, text = 0;
};

// frugal: ISS-217
// (a) bed_rows.cpp:1100-1160 (e309b39) for one OBX-5 (no batch writes: values to `out`)
inline float* direct_obx(std::string_view obx2, std::string_view f5raw, const Separators& sp, float* out, Counts& c) {
  const std::string_view f5 = nul(f5raw);
  const bool nm = obx2.size() == 2 && obx2[0] == 'N' && obx2[1] == 'M';
  const bool na = obx2.size() == 2 && obx2[0] == 'N' && obx2[1] == 'A';
  if (nm) {
    std::size_t e = 0;
    while (e < f5.size() && f5[e] != sp.rep && f5[e] != sp.comp) ++e;
    const std::string_view t = f5.substr(0, e);
    if (f5.empty()) {
      ++c.empty;
    } else {
      float v;
      const unsigned st = t.empty() ? detail::fs_bad : detail::float_token(t.data(), t.size(), v);
      if (st == detail::fs_bad) ++c.bad;
      else *out++ = v;
      c.rounded += st == detail::fs_rounded;
      c.too_wide += st == detail::fs_too_wide;
      c.text += st != detail::fs_ok || e < f5.size();
    }
  } else if (na) {
    const std::size_t nt = f5.empty() ? 0 : sample_tokens(f5, sp.rep, sp.comp);
    NumberCounts k;
    if (nt && decode_floats(f5, sp, out, nt, k) == nt && k.bad == 0) {
      out += nt;
      c.rounded += k.rounded;
      c.too_wide += k.too_wide;
    } else if (f5.empty()) {
      ++c.empty;
    } else {   // the per-token fallback (NaN placeholders); not reached on clean data
      for (std::size_t p = 0;;) {
        std::size_t e = p;
        while (e < f5.size() && f5[e] != sp.rep && f5[e] != sp.comp) ++e;
        const std::string_view t = f5.substr(p, e - p);
        float v = std::numeric_limits<float>::quiet_NaN();
        if (t.empty()) {
          ++c.empty;
        } else {
          float r;
          const unsigned st = detail::float_token(t.data(), t.size(), r);
          if (st != detail::fs_bad) v = r;
          c.bad += st == detail::fs_bad;
        }
        *out++ = v;
        if (e >= f5.size()) break;
        p = e + 1;
      }
    }
  } else {
    ++c.text;
  }
  return out;
}

// (b) the plan's engine on one OBX-5: a scalar float target keeps the first value, a float_list target every value
inline float* routed_obx(const ParsePlanRef& p, std::string_view f5, const Separators& sp, float* out, Counts& c) {
  if (p.n != 1 || p.e[0].comp != 0) {
    ++c.text;
    return out;
  }
  const ParsePlanEntry& e = p.e[0];
  ValueCount k;
  if (e.engine == static_cast<std::uint8_t>(EngineId::f32)) {
    if (e.target == kTFloat) {
      float v;
      k = F32{}.decode(f5, sp, &v, 1);
      if (k.parsed) *out++ = v;
    } else if (e.target == kTList) {
      const std::size_t cap = (f5.size() + 1) / 2 + 1;
      k = F32{}.decode(f5, sp, out, cap);
      out += std::min(k.parsed, cap);
    } else {
      ++c.text;
    }
  } else if (e.engine == static_cast<std::uint8_t>(EngineId::f64) && e.target != kTList) {
    double d;
    k = F64{}.decode(f5, sp, &d, 1);
    if (k.parsed) *out++ = static_cast<float>(d);
  } else {
    ++c.text;
  }
  c.bad += k.bad, c.rounded += k.rounded, c.too_wide += k.too_wide;
  return out;
}

// (b_cached) per (MSH-9, OBX-2) plan cache, persistent across messages; the version is re-looked up only when MSH-12 changes
struct PlanCache {
  struct Slot {
    std::uint64_t mt = 0;
    std::uint32_t ty = 0;
    ParsePlanRef plan;
  };
  static constexpr unsigned kSlots = 16;
  Slot s[kSlots];
  unsigned ver = 0;
  std::uint64_t last_v = ~0ull;
  std::uint64_t mt = 0;
  static std::uint64_t pack8(std::string_view v) { return v.size() <= 8 ? ParsePlanExtractor::pack8(v.data(), v.size()) | (std::uint64_t{v.size()} << 60) : 0; }
  static std::uint64_t fnv(std::string_view v) {   // message type key: MSH-9 whole ("ORU^R01^ORU_R01" is longer than 8 bytes)
    std::uint64_t h = 0xcbf29ce484222325ull;
    for (const char ch : v) h = (h ^ static_cast<unsigned char>(ch)) * 0x100000001b3ull;
    return h | 1;
  }
  void begin(const Message& m) {
    const std::string_view v = m.field(0, 12);
    const std::uint64_t k = pack8(v);
    if (k == 0 || k != last_v) {
      const unsigned nv = plan_routing_version_index(v);
      if (nv != ver) *this = PlanCache{};
      ver = nv;
      last_v = k;
    }
    mt = fnv(m.field(0, 9));
  }
  const ParsePlanRef& plan(std::string_view obx2) {
    const std::uint32_t ty = plan_routing_key(obx2);
    Slot& x = s[static_cast<unsigned>((mt * 0x9E3779B97F4A7C15ull ^ ty) >> 59) & (kSlots - 1)];
    if (x.mt != mt || x.ty != ty || mt == 0 || ty == 0) {
      x.mt = mt;
      x.ty = ty;
      x.plan = obx5_parse_plan(ver, obx2);
    }
    return x.plan;
  }
};

enum class V { a_direct, b_fixed, b_routed, b_cached, b_extobx5, c_store, c_store0 };
const char* vname(V v) {
  switch (v) {
    case V::a_direct: return "a_direct";
    case V::b_fixed: return "b_fixed";
    case V::b_routed: return "b_routed";
    case V::b_cached: return "b_cached";
    case V::b_extobx5: return "b_extobx5";
    case V::c_store: return "c_store";
    case V::c_store0: return "c_store0";
  }
  return "?";
}

// ---- variant c: store_rows ----------------------------------------------------------------------------------------------------------------
constexpr ColumnDesc kExtras = {"ex", HL7C_T_EXTRAS, HL7C_T_EXTRAS, false};
constexpr ColumnDesc kVit[] = {{"msh7", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true}, {"msh7_p", HL7C_T_UINT8, HL7C_T_UINT8, true},
                               {"msh7_z", HL7C_T_INT16, HL7C_T_INT16, true},             {"obx14", HL7C_T_TIMESTAMP_NS, HL7C_T_TIMESTAMP_NS, true},
                               {"obx14_p", HL7C_T_UINT8, HL7C_T_UINT8, true},             {"obx14_z", HL7C_T_INT16, HL7C_T_INT16, true},
                               {"value", HL7C_T_FLOAT32, HL7C_T_FLOAT32, true},           kExtras};
// ISS-231: the waveform batch has OBX-5 as a sibling group: `value` (f32: the NM period OBX of a waveform message) and
// `samples` (list<f32>: NA); the OBX-2 plan picks the column per OBX
constexpr ColumnDesc kWav[] = {kVit[0], kVit[1], kVit[2], kVit[3], kVit[4], kVit[5], kVit[6], {"samples", HL7C_T_LIST, HL7C_T_FLOAT32, false}, kExtras};
constexpr std::size_t kValCol = 6, kSamplesCol = 7;

// frugal: ISS-231
ParsePlanExtractor::StoreBinding binding(bool wave, bool store_unbound) {
  ParsePlanExtractor::StoreBinding sb;
  sb.items = {{segment_tag("MSH"), 7, 0, 3}, {kObx, 14, 3, 3}, {kObx, 5, kValCol, 1}};
  if (wave) sb.items.push_back({kObx, 5, kSamplesCol, 1});
  sb.extras_col = wave ? 8 : 7;
  sb.store_unbound = store_unbound;
  return sb;
}

void sum_batch(const RecordBatch& b, Sum& s) {
  for (const std::size_t col : {kValCol, kSamplesCol}) {
    if (col + 1 >= b.column_count()) break;   // the last column is extras
    const Column& c = b.column(col);
    for (std::int64_t r = 0; r < b.rows(); ++r) {
      const auto row = static_cast<std::size_t>(r);
      if (c.desc.type == HL7C_T_LIST) {
        for (auto j = c.offsets[row]; j < c.offsets[row + 1]; ++j) {
          float v;
          std::memcpy(&v, c.children[0].data.data() + static_cast<std::size_t>(j) * 4, 4);
          s.add(v);
        }
      } else if (c.validity.empty() || (c.validity[row / 8] >> (row % 8) & 1)) {
        float v;
        std::memcpy(&v, c.data.data() + row * 4, 4);
        s.add(v);
      }
    }
  }
}

bool is_wave(const Message& m) {
  for (std::size_t i = 0; i < m.segment_count(); ++i)
    if (m.tag(i) == kObx && m.field(i, 2) == "NA") return true;
  return false;
}

struct Bench {
  std::shared_ptr<const Profile> prof;
  std::unique_ptr<TimeParser> tp;
  std::unique_ptr<EngineContext> ctx;
  std::unique_ptr<ParsePlanExtractor> ex;
  std::vector<float> out;
  ParsePlanRef plan_nm = obx5_parse_plan(plan_routing_version_index("2.5.1"), "NM"), plan_na = obx5_parse_plan(plan_routing_version_index("2.5.1"), "NA"), plan_none;
  Bench() {
    const LoadResult lr = load_profile(R"({"profile_format":1,"name":"bench","tz":{"zone":"UTC"}})");
    if (!lr.ok()) {
      std::fprintf(stderr, "profile load failed\n");
      std::exit(1);
    }
    prof = lr.profile;
    tp = std::make_unique<TimeParser>(*prof);
    ctx = std::make_unique<EngineContext>(*tp);
    ex = std::make_unique<ParsePlanExtractor>(*ctx);
  }

  // One pass over the group; returns elapsed ns and fills `s` with the stored values.
  std::uint64_t pass(V v, const Group& g, Sum& s, Counts& c, PlanCache& pc, std::unique_ptr<RecordBatch>& vb, std::unique_ptr<RecordBatch>& wb) {
    using clk = std::chrono::steady_clock;
    if (v == V::c_store || v == V::c_store0) {
      const bool unbound = v == V::c_store;   // c_store0: store_unbound = false (ISS-229), the cost without the unbound-field extras
      const ParsePlanExtractor::StoreBinding sbv = binding(false, unbound), sbw = binding(true, unbound);
      auto nvb = std::make_unique<RecordBatch>(std::span<const ColumnDesc>(kVit));
      auto nwb = std::make_unique<RecordBatch>(std::span<const ColumnDesc>(kWav));
      if (vb) nvb->reserve_like(*vb), nwb->reserve_like(*wb);
      std::vector<RecordBatch*> dst;
      std::vector<const ParsePlanExtractor::StoreBinding*> bnd;
      dst.reserve(g.msgs.size());
      bnd.reserve(g.msgs.size());
      for (const auto& m : g.msgs) {
        const bool w = is_wave(*m);
        dst.push_back(w ? nwb.get() : nvb.get());
        bnd.push_back(w ? &sbw : &sbv);
      }
      BatchReport rep;
      ex->reset_time_stream();
      const auto t0 = clk::now();
      for (std::size_t i = 0; i < g.msgs.size(); ++i) ex->store_rows(*g.msgs[i], *dst[i], *bnd[i], kObx, rep, i);
      const auto t1 = clk::now();
      sum_batch(*nvb, s);
      sum_batch(*nwb, s);
      c.bad += rep.values.bad;
      vb = std::move(nvb), wb = std::move(nwb);
      return static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count());
    }
    float* const base = out.data();
    float* o = base;
    const auto t0 = clk::now();
    for (const auto& mp : g.msgs) {
      const Message& m = *mp;
      const Separators& sp = m.separators();
      const std::size_t ns = m.segment_count();
      switch (v) {
        case V::a_direct:
          for (std::size_t i = 0; i < ns; ++i)
            if (m.tag(i) == kObx) o = direct_obx(m.field(i, 2), m.field(i, 5), sp, o, c);
          break;
        case V::b_fixed:   // no lookup: the NM / NA plan picked by the same OBX-2 compare as a_direct (engine cost alone)
          for (std::size_t i = 0; i < ns; ++i) {
            if (m.tag(i) != kObx) continue;
            const std::string_view t = m.field(i, 2);
            const ParsePlanRef& p = t == "NM" ? plan_nm : t == "NA" ? plan_na : plan_none;
            o = routed_obx(p, m.field(i, 5), sp, o, c);
          }
          break;
        case V::b_routed: {
          const unsigned ver = plan_routing_version_index(m.field(0, 12));
          for (std::size_t i = 0; i < ns; ++i)
            if (m.tag(i) == kObx) o = routed_obx(obx5_parse_plan(ver, m.field(i, 2)), m.field(i, 5), sp, o, c);
          break;
        }
        case V::b_cached:
          pc.begin(m);
          for (std::size_t i = 0; i < ns; ++i)
            if (m.tag(i) == kObx) o = routed_obx(pc.plan(m.field(i, 2)), m.field(i, 5), sp, o, c);
          break;
        case V::b_extobx5:
          ex->begin(m);
          for (std::size_t i = 0; i < ns; ++i)
            if (m.tag(i) == kObx) o = routed_obx(ex->obx5(m.field(i, 2)).plan, m.field(i, 5), sp, o, c);
          break;
        default: break;
      }
    }
    const auto t1 = clk::now();
    for (const float* p = base; p < o; ++p) s.add(*p);
    return static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count());
  }
};

void load_file(const std::string& path, std::vector<std::string>& texts) {
  std::ifstream f(path, std::ios::binary);
  if (!f) {
    std::fprintf(stderr, "cannot read %s\n", path.c_str());
    std::exit(2);
  }
  std::ostringstream ss;
  ss << f.rdbuf();
  texts.push_back(ss.str());
}

std::string cpu_model() {
  std::ifstream f("/proc/cpuinfo");
  std::string line;
  while (std::getline(f, line))
    if (line.rfind("model name", 0) == 0) return line.substr(line.find(':') + 2);
  return "?";
}

std::string plan_desc(std::string_view ty) {
  const ParsePlanRef p = obx5_parse_plan(plan_routing_version_index("2.5.1"), ty);
  if (p.none()) return std::string(ty) + "=none";
  char b[96];
  std::snprintf(b, sizeof b, "%.*s=%.*s(n%u eng%u %s)", static_cast<int>(ty.size()), ty.data(), static_cast<int>(PlanRoutingTable::builtin().plan_name(p.id).size()),
                PlanRoutingTable::builtin().plan_name(p.id).data(), p.n, p.e[0].engine, generated::kPlanRoutingTargets[p.e[0].target]);
  return b;
}

}  // namespace

// frugal: ISS-217
int main(int argc, char** argv) {
  int reps = 5, cpu = -1;
  double min_ms = 20;
  unsigned nsynth = 2000;
  bool synth_set = false;
  std::vector<std::string> files;
  for (int i = 1; i < argc; ++i) {
    const std::string a = argv[i];
    if (a.rfind("--reps=", 0) == 0) reps = std::max(1, std::atoi(a.c_str() + 7));
    else if (a.rfind("--min-ms=", 0) == 0) min_ms = std::atof(a.c_str() + 9);
    else if (a.rfind("--cpu=", 0) == 0) cpu = std::atoi(a.c_str() + 6);
    else if (a.rfind("--synth=", 0) == 0) nsynth = static_cast<unsigned>(std::atoi(a.c_str() + 8)), synth_set = true;
    else if (a.rfind("--", 0) == 0) {
      std::fprintf(stderr, "usage: %s [--reps=N] [--min-ms=M] [--cpu=N] [--synth=N] [FILE.hl7 ...]\n", argv[0]);
      return 2;
    } else files.push_back(a);
  }
  if (cpu >= 0) {
    cpu_set_t set;
    CPU_ZERO(&set);
    CPU_SET(cpu, &set);
    if (sched_setaffinity(0, sizeof set, &set) != 0) std::perror("sched_setaffinity");
  }
  if (files.empty() && !synth_set) {
    for (const char* d : {"eval/benches/data/synth/vitals.hl7", "eval/benches/data/synth/waveform.hl7"})
      if (std::ifstream(d)) files.emplace_back(d);
  }
  // records: views into `texts` (file contents) or the synthetic strings
  std::vector<std::string> texts;
  std::vector<std::string_view> recs;
  std::string source;
  if (files.empty()) {
    texts = synth(nsynth);
    for (const std::string& t : texts) recs.emplace_back(t);
    source = "synthetic " + std::to_string(nsynth);
  } else {
    texts.reserve(files.size());
    for (const std::string& p : files) {
      load_file(p, texts);
      source += (source.empty() ? "" : " ") + p;
    }
    for (const std::string& t : texts) {
      RecordSplitter sp(t);
      std::string_view r;
      while (sp.next(r)) recs.push_back(r);
    }
  }
  Group gv{"vitals", {}}, gw{"wave", {}};
  std::size_t failed = 0;
  for (const std::string_view r : recs) {
    auto m = std::make_unique<Message>();
    if (!parse(r, *m).ok()) {
      ++failed;
      continue;
    }
    Group& g = is_wave(*m) ? gw : gv;
    for (std::size_t i = 0; i < m->segment_count(); ++i) {
      if (m->tag(i) != kObx) continue;
      ++g.obx;
      const std::string_view f5 = m->field(i, 5);
      g.out_cap += (f5.size() + 1) / 2 + 2;
      g.nm += m->field(i, 2) == "NM";
      if (m->field(i, 2) == "NA") g.samples += sample_tokens(f5, m->separators().rep, m->separators().comp);
    }
    g.msgs.push_back(std::move(m));
  }
  std::printf("dispatch_bench: %s; %zu records, %zu parse failures; cpu %s\n", source.c_str(), recs.size(), failed, cpu_model().c_str());
  std::printf("plans (v251): %s %s\n", plan_desc("NM").c_str(), plan_desc("NA").c_str());
  std::printf("%-6s %-10s %10s %10s %12s %9s %6s  %s\n", "group", "variant", "msgs", "ns/msg", "ns/obx|smp", "d_vs_a", "d%", "checksum");
  Bench bench;
  bool all_same = true;
  for (Group* gp : {&gv, &gw}) {
    Group& g = *gp;
    if (g.msgs.empty()) continue;
    bench.out.assign(g.out_cap, 0.f);
    const double unit = g.name == "wave" ? static_cast<double>(g.samples) : static_cast<double>(g.obx);
    // passes per rep so that one rep of a_direct takes at least min_ms
    unsigned iters = 1;
    {
      Sum s;
      Counts c;
      PlanCache pc;
      std::unique_ptr<RecordBatch> vb, wb;
      bench.pass(V::a_direct, g, s, c, pc, vb, wb);   // warm
      const std::uint64_t t = bench.pass(V::a_direct, g, s, c, pc, vb, wb);
      iters = static_cast<unsigned>(std::max(1.0, min_ms * 1e6 / std::max<double>(1, static_cast<double>(t))));
    }
    double base_msg = 0, base_unit = 0;
    Sum ref;
    bool same = true;
    std::string diff;
    // variants interleaved within each rep (round-robin), so clock or load drift hits every variant alike; min over reps
    constexpr V kAll[] = {V::a_direct, V::b_fixed, V::b_routed, V::b_cached, V::b_extobx5, V::c_store, V::c_store0};
    constexpr std::size_t kN = sizeof kAll / sizeof kAll[0];
    double bests[kN];
    Sum sums[kN];
    PlanCache pcs[kN];
    std::unique_ptr<RecordBatch> vbs[kN], wbs[kN];
    std::fill(bests, bests + kN, 1e300);
    for (int k = -1; k < reps; ++k) {   // one warm-up rep
      for (std::size_t vi = 0; vi < kN; ++vi) {
        std::uint64_t tot = 0;
        for (unsigned it = 0; it < iters; ++it) {
          Sum s;
          Counts c;
          tot += bench.pass(kAll[vi], g, s, c, pcs[vi], vbs[vi], wbs[vi]);
          sums[vi] = s;
        }
        if (k >= 0) bests[vi] = std::min(bests[vi], static_cast<double>(tot) / iters);
      }
    }
    for (std::size_t vi = 0; vi < kN; ++vi) {
      const V v = kAll[vi];
      const double best = bests[vi];
      const Sum& s0 = sums[vi];
      const double per_msg = best / static_cast<double>(g.msgs.size()), per_unit = best / unit;
      if (v == V::a_direct) {
        base_msg = per_msg, base_unit = per_unit, ref = s0;
        std::printf("%-6s %-10s %10zu %10.1f %12.2f %9s %6s  %016llx/%llu\n", g.name.c_str(), vname(v), g.msgs.size(), per_msg, per_unit, "-", "-",
                    static_cast<unsigned long long>(s0.h), static_cast<unsigned long long>(s0.n));
      } else {
        std::printf("%-6s %-10s %10zu %10.1f %12.2f %+9.2f %+5.1f%%  %016llx/%llu\n", g.name.c_str(), vname(v), g.msgs.size(), per_msg, per_unit,
                    per_unit - base_unit, 100.0 * (per_msg - base_msg) / base_msg, static_cast<unsigned long long>(s0.h),
                    static_cast<unsigned long long>(s0.n));
        if (!(s0 == ref)) {   // ISS-231: c_store's sibling group types the NM OBX of a waveform message too (no known-gap exemption)
          same = false;
          diff += std::string(diff.empty() ? "" : ",") + vname(v);
        }
      }
    }
    std::printf("PARITY %s: %s%s (%zu obx, %zu NM obx, %zu samples, %u passes/rep, min of %d reps)\n", g.name.c_str(), same ? "same" : "different: ",
                diff.c_str(), g.obx, g.nm, g.samples, iters, reps);
    all_same = all_same && same;
  }
  return all_same ? 0 : 1;
}
