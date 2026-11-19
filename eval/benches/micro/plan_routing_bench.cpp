// Router micro-benchmark (D14/D15, REQ-055/064): the plan lookup (engine_parse_plan, OBX.2 type hash) and the slicer (scalar machine, method A,
// method B, dispatcher) per field class. Output: id  field-bytes  min cycles per call (TSC reference cycles, minimum over reps).
// Lookups run over a pre-drawn random query list (no branch pattern), slices over a list of random fields of the class. Every slicer
// row is checked against the scalar machine before timing. Usage: hl7core_plan_routing_bench [--reps=N] [--filter=S] [--cpu=N] [--list]
// Build: -DHL7CORE_BUILD_MICROBENCH=ON (target hl7core_plan_routing_bench). Pin and quiet the machine to measure (taskset -c N, setarch -R).
#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <string_view>
#include <vector>

#include <sched.h>
#include <x86intrin.h>

#include "hl7core/parse/dispatch/plan_routing.hpp"
#include "hl7core/parse/dispatch/slicer.hpp"

namespace {
using namespace hl7core;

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

constexpr int kQueries = 4096;

// ---- lookups ------------------------------------------------------------------------------------------------------------------------

struct Query {
  unsigned v;
  std::uint32_t tag;
  unsigned field;
};

__attribute__((noinline)) unsigned lookup_field(const PlanRoutingTable& t, const Query& q) { return t.field_plan_id(q.v, q.tag, q.field); }
__attribute__((noinline)) unsigned lookup_plan(const PlanRoutingTable& t, const Query& q) { return t.engine_parse_plan(q.v, q.tag, q.field).n; }
__attribute__((noinline)) unsigned lookup_type(const PlanRoutingTable& t, unsigned v, std::string_view s) { return t.type_plan_id(v, s); }
__attribute__((noinline)) unsigned lookup_cached(const PlanRoutingTable& t, const std::uint8_t* ent, unsigned f) { return t.entry_plan_id(ent, f); }

template <class F>
double time_loop(int reps, int n, F&& f) {
  std::size_t sink = 0;
  double best = 1e300;
  for (int k = -2; k < reps; ++k) {
    const std::uint64_t t0 = __rdtsc();
    for (int i = 0; i < n; ++i) sink += f(i);
    const std::uint64_t t1 = __rdtsc();
    if (k >= 0) best = std::min(best, static_cast<double>(t1 - t0));
  }
  if (sink == 1) std::fputc(0, stderr);
  return best / n;
}

// ---- slicing ------------------------------------------------------------------------------------------------------------------------

struct Class {
  std::string id;
  std::vector<ParsePlanEntry> plan;
  std::vector<std::string> fields;
};

ParsePlanEntry pe(unsigned comp, unsigned sub = 0) { return ParsePlanEntry{static_cast<std::uint8_t>(comp), static_cast<std::uint8_t>(sub), 4, 5}; }

std::string digits(Rng& r, unsigned n) {
  std::string s;
  for (unsigned i = 0; i < n; ++i) s += static_cast<char>('0' + r.below(10));
  return s;
}
std::string text(Rng& r, unsigned n) {
  std::string s;
  for (unsigned i = 0; i < n; ++i) s += static_cast<char>('A' + r.below(26));
  return s;
}

std::vector<Class> classes() {
  Rng r(42);
  std::vector<Class> v;
  const auto add = [&](const char* id, std::vector<ParsePlanEntry> plan, auto gen) {
    Class c{id, std::move(plan), {}};
    for (int i = 0; i < 512; ++i) c.fields.push_back(gen());
    v.push_back(std::move(c));
  };
  add("nm_stream", {pe(0)}, [&] { return digits(r, 1 + r.below(6)) + "." + digits(r, 2); });
  add("ts_c1/tz", {pe(1)}, [&] { return "2024" + digits(r, 10) + "+0100"; });
  add("ts_c1/prec", {pe(1)}, [&] { return "2024" + digits(r, 10) + "^S"; });
  add("cq_f32", {pe(1)}, [&] { return digits(r, 3) + "." + digits(r, 1) + "^" + text(r, 2) + "&" + text(r, 6); });
  add("cp_f64", {pe(1, 1), pe(3), pe(4)}, [&] { return digits(r, 3) + "." + digits(r, 2) + "&USD^TP^" + digits(r, 1) + "^" + digits(r, 2); });
  add("sn_f32", {pe(1), pe(2), pe(4)}, [&] { return ">^" + digits(r, 2) + "^-^" + digits(r, 2); });
  add("xcn_dates/1rep", {pe(17, 1), pe(17, 2), pe(19, 1), pe(20, 1)},
      [&] { return digits(r, 5) + "^" + text(r, 8) + "^" + text(r, 6) + "^^^^^^^^^^^^^^" + digits(r, 8) + "&" + digits(r, 8) + "^^" + digits(r, 8) + "&Y^" + digits(r, 8); });
  add("xcn_dates/3rep", {pe(17, 1), pe(17, 2), pe(19, 1), pe(20, 1)}, [&] {
    std::string f;
    for (int k = 0; k < 3; ++k) f += (k ? "~" : "") + digits(r, 5) + "^" + text(r, 8) + "^" + text(r, 6) + "^^^^^^^^^^^^^^^^^^" + digits(r, 8);
    return f;
  });
  add("xcn_name_only", {pe(2)}, [&] { return digits(r, 5) + "^" + text(r, 8) + "^" + text(r, 6) + "^^^^MD^^^^^^^^^^^^^^^"; });
  add("c1/long300", {pe(1)}, [&] { return digits(r, 300); });
  add("c1/rep20", {pe(1)}, [&] {
    std::string f;
    for (int k = 0; k < 20; ++k) f += (k ? "~" : "") + digits(r, 4) + "^" + text(r, 3);
    return f;
  });
  return v;
}

enum How { kScalar, kA, kB, kDispatch };
const char* const kHow[] = {"scalar", "A", "B", "dispatch"};

struct Count {
  std::size_t n = 0, bytes = 0;
  bool operator()(std::uint32_t, std::uint8_t, std::string_view t) { ++n; bytes += t.size(); return true; }
};

__attribute__((noinline)) std::size_t slice_one(How how, std::string_view f, ParsePlanRef p, const Separators& s) {
  Count c;
  switch (how) {
    case kScalar: detail::slice_scalar(f, p, s, c); break;
    case kA: detail::slice_a(f, p, s, c); break;
    case kB: detail::slice_b(f, p, s, c); break;
    default: slice_field(f, p, s, false, c); break;
  }
  return c.n * 1000003 + c.bytes;
}

ParsePlanRef ref(const Class& c) { return ParsePlanRef{c.plan.data(), static_cast<std::uint8_t>(c.plan.size()), 255, parse_plan_shape(c.plan.data(), c.plan.size()), parse_plan_maxc(c.plan.data(), c.plan.size())}; }

bool all_c1(const Class& c) {
  for (const auto& e : c.plan)
    if (!(e.comp == 1 && e.sub == 0)) return false;
  return true;
}

}  // namespace

int main(int argc, char** argv) {
  int reps = 200, cpu = -1;
  bool list = false;
  std::string filter;
  for (int i = 1; i < argc; ++i) {
    const std::string a = argv[i];
    if (a.rfind("--reps=", 0) == 0) reps = std::atoi(a.c_str() + 7);
    else if (a.rfind("--filter=", 0) == 0) filter = a.substr(9);
    else if (a.rfind("--cpu=", 0) == 0) cpu = std::atoi(a.c_str() + 6);
    else if (a == "--list") list = true;
    else { std::fprintf(stderr, "usage: %s [--reps=N] [--filter=S] [--cpu=N] [--list]\n", argv[0]); return 2; }
  }
  if (cpu >= 0) {
    cpu_set_t set;
    CPU_ZERO(&set);
    CPU_SET(cpu, &set);
    sched_setaffinity(0, sizeof set, &set);
  }
  const auto want = [&](const std::string& id) { return filter.empty() || id.find(filter) != std::string::npos; };
  const auto emit = [&](const std::string& id, double bytes, double cycles) {
    if (list) std::printf("%s\n", id.c_str());
    else std::printf("%-28s %6.1f B  %7.1f cycles\n", id.c_str(), bytes, cycles);
  };

  const PlanRoutingTable& t = PlanRoutingTable::builtin();
  const unsigned v251 = t.version_index("2.5.1");
  // queries: tags and fields that exist (hit), random version mix, and misses (a tag not in the table)
  static const char* const kSegs[] = {"MSH", "PID", "PV1", "OBR", "OBX", "ORC", "NK1", "IN1", "DG1", "AL1", "EVN", "RXA"};
  std::vector<Query> hit, miss, same_ver;
  Rng r(7);
  for (int i = 0; i < kQueries; ++i) {
    const std::uint32_t tag = plan_routing_key(kSegs[r.below(12)]);
    hit.push_back({r.below(t.version_count()), tag, 1 + r.below(30)});
    same_ver.push_back({v251, tag, 1 + r.below(30)});
    miss.push_back({v251, plan_routing_key("Z") | (0x41u + r.below(26)) << 8 | 0x5A0000u, 1 + r.below(30)});
  }
  if (want("lookup/field_plan_id/hit")) emit("lookup/field_plan_id/hit", 0, time_loop(reps, kQueries, [&](int i) { return lookup_field(t, hit[i]); }));
  if (want("lookup/field_plan_id/v251")) emit("lookup/field_plan_id/v251", 0, time_loop(reps, kQueries, [&](int i) { return lookup_field(t, same_ver[i]); }));
  if (want("lookup/field_plan_id/miss")) emit("lookup/field_plan_id/miss", 0, time_loop(reps, kQueries, [&](int i) { return lookup_field(t, miss[i]); }));
  if (want("lookup/engine_parse_plan/v251")) emit("lookup/engine_parse_plan/v251", 0, time_loop(reps, kQueries, [&](int i) { return lookup_plan(t, same_ver[i]); }));
  {
    static const char* const kTypes[] = {"NM", "ST", "CWE", "SN", "TS", "NA", "ED", "DT"};
    if (want("lookup/type_plan_id/obx2")) emit("lookup/type_plan_id/obx2", 0, time_loop(reps, kQueries, [&](int i) { return lookup_type(t, v251, kTypes[hit[i].field & 7]); }));
    const std::uint8_t* ent = t.seg_entry(v251, plan_routing_key("PV1"));
    if (want("lookup/entry_plan_id/cached")) emit("lookup/entry_plan_id/cached", 0, time_loop(reps, kQueries, [&](int i) { return lookup_cached(t, ent, 1 + (same_ver[i].field % 60)); }));
  }

  const Separators seps;
  for (const Class& c : classes()) {
    double total = 0;
    for (const auto& f : c.fields) total += f.size();
    const double avg = total / c.fields.size();
    for (const How h : {kScalar, kA, kB, kDispatch}) {
      if (h == kB && !all_c1(c)) continue;
      const std::string id = "slice/" + c.id + "/" + kHow[h];
      if (!want(id)) continue;
      for (const auto& f : c.fields)   // checked against the scalar machine before timing
        if (slice_one(h, f, ref(c), seps) != slice_one(kScalar, f, ref(c), seps)) {
          std::fprintf(stderr, "MISMATCH %s on '%s'\n", id.c_str(), f.c_str());
          return 1;
        }
      const int n = static_cast<int>(c.fields.size());
      emit(id, avg, time_loop(reps, n, [&](int i) { return slice_one(h, c.fields[i], ref(c), seps); }));
    }
  }
  return 0;
}
