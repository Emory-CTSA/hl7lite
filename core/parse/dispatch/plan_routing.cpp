// H7FE2 routing table: loader, runtime builder and the built-in view (REQ-064, DES-044). Layout: tools/codegen/gen_routing_tables.py.
#include "hl7core/parse/dispatch/plan_routing.hpp"

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <map>
#include <set>

#include "hl7core/parse/dispatch/sha256.hpp"
#include "hl7core/generated/hl7/routing_tables.hpp"

namespace hl7core {

static_assert(std::endian::native == std::endian::little, "H7FE2 is read in place, little endian");

namespace {

constexpr std::size_t kRoleRec = 8;   // frugal: ISS-268
constexpr std::size_t kHdr = 48, kPlanRec = 20, kPlanEntry = 4, kVerRec = 32, kSegEnt = detail::kRoutingSegEnt, kTypeEnt = detail::kRoutingTypeEnt;
constexpr char kMagic[8] = {'H', '7', 'F', 'E', '2', 0, 0, 0};
// frugal: ISS-418  plan ids are 0..254: id 255 means "made from a profile engine key" (a 256th plan would collide with it)
constexpr unsigned kMaxPlans = 255;

template <class T>
T rd(const std::uint8_t* p) {
  T v;
  std::memcpy(&v, p, sizeof v);
  return v;
}
template <class T>
void wr(std::vector<std::uint8_t>& o, T v) {
  const auto* p = reinterpret_cast<const std::uint8_t*>(&v);
  o.insert(o.end(), p, p + sizeof v);
}

using detail::routing_mix;   // frugal: ISS-417  the one hash mix (plan_routing.hpp)
std::uint32_t bucket_of(std::uint32_t k, std::uint32_t nb) { return routing_mix(k ^ 0x5BD1E995u) % nb; }
std::uint32_t slot_of(std::uint32_t k, std::uint32_t d, std::uint32_t m) { return routing_mix(k + d * 0x9E3779B1u) % m; }

struct Phf {
  std::uint32_t m = 0, nb = 0;
  std::vector<std::uint16_t> disp;
  std::map<std::uint32_t, std::uint32_t> pos;
};

// Hash-and-displace perfect hash of distinct non-zero keys; smallest m from n up (same search as the generator).
bool make_phf(const std::vector<std::uint32_t>& keys, Phf& out) {
  const std::uint32_t n = static_cast<std::uint32_t>(keys.size());
  out = {};
  if (n == 0) return true;
  const std::uint32_t nb = std::max<std::uint32_t>(1, (n + 1) / 2);
  for (std::uint32_t m = n; m < 2 * n + 8; ++m) {
    std::vector<std::vector<std::uint32_t>> bk(nb);
    for (const std::uint32_t k : keys) bk[bucket_of(k, nb)].push_back(k);
    std::vector<std::uint32_t> order(nb);
    for (std::uint32_t i = 0; i < nb; ++i) order[i] = i;
    std::sort(order.begin(), order.end(), [&](std::uint32_t a, std::uint32_t b) { return bk[a].size() != bk[b].size() ? bk[a].size() > bk[b].size() : a < b; });
    Phf p;
    p.m = m;
    p.nb = nb;
    p.disp.assign(nb, 0);
    std::set<std::uint32_t> used;
    bool ok = true;
    for (const std::uint32_t i : order) {
      if (bk[i].empty()) continue;
      bool found = false;
      for (std::uint32_t d = 0; d < (1u << 16) && !found; ++d) {
        std::set<std::uint32_t> s;
        bool good = true;
        for (const std::uint32_t k : bk[i]) {
          const std::uint32_t sl = slot_of(k, d, m);
          if (used.count(sl) || !s.insert(sl).second) {
            good = false;
            break;
          }
        }
        if (!good) continue;
        p.disp[i] = static_cast<std::uint16_t>(d);
        used.insert(s.begin(), s.end());
        for (const std::uint32_t k : bk[i]) p.pos[k] = slot_of(k, d, m);
        found = true;
      }
      if (!found) {
        ok = false;
        break;
      }
    }
    if (ok) {
      out = std::move(p);
      return true;
    }
  }
  return false;
}

std::string name16(const std::uint8_t* p) {
  std::size_t n = 0;
  while (n < 16 && p[n]) ++n;
  return std::string(reinterpret_cast<const char*>(p), n);
}

}  // namespace

const char* plan_routing_err_name(PlanRoutingErr e) {
  switch (e) {
    case PlanRoutingErr::ok: return "ok";
    case PlanRoutingErr::truncated: return "truncated";
    case PlanRoutingErr::bad_magic: return "bad_magic";
    case PlanRoutingErr::bad_hash: return "bad_hash";
    case PlanRoutingErr::bad_layout: return "bad_layout";
  }
  return "unknown";
}

// frugal: REQ-064
// frugal: ISS-268
PlanRoutingErr PlanRoutingTable::load(std::span<const std::uint8_t> bytes, PlanRoutingTable& out, bool copy) {
  if (bytes.size() < kHdr + 32) return PlanRoutingErr::truncated;
  if (std::memcmp(bytes.data(), kMagic, 8) != 0) return PlanRoutingErr::bad_magic;
  const std::uint8_t* p = bytes.data();
  const std::size_t body = bytes.size() - 32;
  {
    Sha256 h;
    h.update(p, body);
    std::uint8_t d[32];
    h.final(d);
    if (std::memcmp(d, p + body, 32) != 0) return PlanRoutingErr::bad_hash;
  }
  const unsigned nver = rd<std::uint16_t>(p + 8), nplan = rd<std::uint16_t>(p + 10), nent = rd<std::uint16_t>(p + 12);
  const std::uint64_t plans_off = rd<std::uint32_t>(p + 16), ents_off = rd<std::uint32_t>(p + 20), pool_off = rd<std::uint32_t>(p + 24),
                      pool_len = rd<std::uint32_t>(p + 28), vers_off = rd<std::uint32_t>(p + 32), blocks_off = rd<std::uint32_t>(p + 36),
                      body_len = rd<std::uint32_t>(p + 40);
  const unsigned nrole = rd<std::uint16_t>(p + 14);
  const std::uint64_t roles_off = rd<std::uint32_t>(p + 44);
  const auto fits = [&](std::uint64_t off, std::uint64_t len) { return off >= kHdr && off + len <= body; };
  if (body_len != body || nplan < 1 || nplan > kMaxPlans || !fits(plans_off, std::uint64_t{kPlanRec} * nplan) || !fits(ents_off, std::uint64_t{kPlanEntry} * nent) ||
      !fits(pool_off, pool_len) || !fits(vers_off, std::uint64_t{kVerRec} * nver) || blocks_off > body)
    return PlanRoutingErr::bad_layout;
  // role block (older files: both fields 0): after the blocks, inside the body
  if (nrole == 0 ? roles_off != 0 : (roles_off < blocks_off || !fits(roles_off, std::uint64_t{kRoleRec} * nrole))) return PlanRoutingErr::bad_layout;

  PlanRoutingTable t;
  if (copy) {
    t.own_.assign(bytes.begin(), bytes.end());
    t.b_ = t.own_.data();
  } else {
    t.b_ = p;
  }
  t.pool_ = t.b_ + pool_off;

  t.entries_.resize(nent);
  for (unsigned i = 0; i < nent; ++i) std::memcpy(&t.entries_[i], p + ents_off + kPlanEntry * i, kPlanEntry);
  t.plans_.resize(nplan);
  for (unsigned i = 0; i < nplan; ++i) {
    const std::uint8_t* r = p + plans_off + kPlanRec * i;
    Plan& pl = t.plans_[i];
    pl.name = name16(r);
    const unsigned first = rd<std::uint16_t>(r + 16), cnt = r[18], flags = r[19];
    if (first + cnt > nent || (i == 0 && cnt != 0) || pl.name.empty()) return PlanRoutingErr::bad_layout;
    pl.narrowing = flags >> 1 & 1;
    pl.unbuilt = flags & 1;
    for (unsigned k = 0; k < cnt; ++k) {
      const ParsePlanEntry& e = t.entries_[first + k];
      // an engine this build does not instantiate (or the file marks 255) is an unbuilt plan, whatever the flag says
      if (e.engine >= kEngineIdCount || !engine_instantiated(static_cast<EngineId>(e.engine))) pl.unbuilt = true;
    }
    pl.ref = pl.unbuilt || cnt == 0 ? ParsePlanRef{nullptr, 0, static_cast<std::uint8_t>(i)} : ParsePlanRef{t.entries_.data() + first, static_cast<std::uint8_t>(cnt), static_cast<std::uint8_t>(i), parse_plan_shape(t.entries_.data() + first, cnt), parse_plan_maxc(t.entries_.data() + first, cnt)};
  }
  for (std::uint64_t i = 0; i < pool_len; ++i)
    if (p[pool_off + i] >= nplan) return PlanRoutingErr::bad_layout;

  t.vers_.resize(nver);
  for (unsigned i = 0; i < nver; ++i) {
    const std::uint8_t* r = p + vers_off + kVerRec * i;
    Ver& v = t.vers_[i];
    v.name = name16(r);
    v.seg_off = rd<std::uint32_t>(r + 16);
    v.seg_m = rd<std::uint16_t>(r + 20);
    v.seg_nb = rd<std::uint16_t>(r + 22);
    v.typ_off = rd<std::uint32_t>(r + 24);
    v.typ_m = rd<std::uint16_t>(r + 28);
    v.typ_nb = rd<std::uint16_t>(r + 30);
    if (v.seg_off < blocks_off || v.typ_off < blocks_off || !fits(v.seg_off, std::uint64_t{v.seg_m} * kSegEnt + 2u * v.seg_nb) ||
        !fits(v.typ_off, std::uint64_t{v.typ_m} * kTypeEnt + 2u * v.typ_nb) || (v.seg_m && !v.seg_nb) || (v.typ_m && !v.typ_nb))
      return PlanRoutingErr::bad_layout;
    for (unsigned s = 0; s < v.seg_m; ++s) {
      const std::uint8_t* e = p + v.seg_off + kSegEnt * s;
      if (rd<std::uint32_t>(e) == 0) continue;
      const unsigned lo_n = std::popcount(rd<std::uint64_t>(e + 8)), hi_n = std::popcount(rd<std::uint32_t>(e + 16));
      if (e[6] != lo_n || std::uint64_t{rd<std::uint16_t>(e + 4)} + lo_n + hi_n > pool_len) return PlanRoutingErr::bad_layout;
    }
    for (unsigned s = 0; s < v.typ_m; ++s) {
      const std::uint8_t* e = p + v.typ_off + kTypeEnt * s;
      if (rd<std::uint32_t>(e) != 0 && e[4] >= nplan) return PlanRoutingErr::bad_layout;
    }
  }
  t.roles_.resize(nrole);
  for (unsigned i = 0; i < nrole; ++i) {
    const std::uint8_t* r = p + roles_off + kRoleRec * i;
    if (rd<std::uint32_t>(r) == 0 || r[4] < 1 || r[4] > kPlanRoutingMaxField || (r[5] != 1 && r[5] != 2) || rd<std::uint16_t>(r + 6) != 0) return PlanRoutingErr::bad_layout;
    t.roles_[i] = TimeRole{rd<std::uint32_t>(r), r[4], static_cast<TimeRoleKind>(r[5])};
  }
  out = std::move(t);
  return PlanRoutingErr::ok;
}

const PlanRoutingTable& PlanRoutingTable::builtin() {
  static const PlanRoutingTable t = [] {
    PlanRoutingTable r;
    // frugal: ISS-408  the built-in bytes are compiled in: a load failure is a corrupted binary or a stale generation, never a state to
    // run in. Abort (not throw): an exception would be caught by the C ABI / bindings or by callers' catch (...) and could be read as
    // "no routing"; an empty table would silently route every field to the none plan and store nothing.
    if (const PlanRoutingErr e = load({generated::kPlanRoutingFile, generated::kPlanRoutingFileSize}, r, false); e != PlanRoutingErr::ok) {
      std::fprintf(stderr, "hl7core: built-in H7FE2 routing table failed to load (%s); the binary is corrupted or built from stale generated files\n", plan_routing_err_name(e));
      std::abort();
    }
    return r;
  }();
  return t;
}

// frugal: ISS-410  the table of the MSH-12 text, or -1 when none has that name
int PlanRoutingTable::version_find(std::string_view msh12) const {
  char want[8] = {'v'};
  std::size_t n = 1;
  for (const char c : msh12) {
    if (c == '.') continue;
    if (c < '0' || c > '9' || n + 1 >= sizeof want) break;
    want[n++] = c;
  }
  const std::string_view w(want, n);
  for (unsigned i = 0; i < vers_.size(); ++i)
    if (w == vers_[i].name) return static_cast<int>(i);
  return -1;
}

// frugal: ISS-410
unsigned PlanRoutingTable::version_index(std::string_view msh12, unsigned fallback) const {
  const int i = version_find(msh12);
  return i >= 0 ? static_cast<unsigned>(i) : fallback;
}

int PlanRoutingTable::plan_id(std::string_view name) const {
  for (unsigned i = 0; i < plans_.size(); ++i)
    if (plans_[i].name == name) return static_cast<int>(i);
  return -1;
}

// frugal: ISS-411  a default-constructed table (b_ null) has an empty spec
PlanRoutingSpec PlanRoutingTable::spec() const {
  PlanRoutingSpec s;
  if (b_ == nullptr) return s;
  // the pool offset of a run orders the segments the way the generator first used them, so build_plan_routing(spec()) reproduces the bytes
  for (unsigned i = 0; i < plans_.size(); ++i) {
    ParsePlanSpec ps;
    ps.name = plans_[i].name;
    ps.unbuilt = plans_[i].unbuilt;
    ps.narrowing = plans_[i].narrowing;
    s.plans.push_back(std::move(ps));
  }
  // raw entries, including those of unbuilt plans
  const std::uint8_t* plans_at = b_ + rd<std::uint32_t>(b_ + 16);
  for (unsigned i = 0; i < plans_.size(); ++i) {
    const std::uint8_t* r = plans_at + kPlanRec * i;
    const unsigned first = rd<std::uint16_t>(r + 16), cnt = r[18];
    s.plans[i].entries.assign(entries_.begin() + first, entries_.begin() + first + cnt);
    s.plans[i].unbuilt = r[19] & 1;
  }
  for (const Ver& v : vers_) {
    PlanRoutingVersionSpec vs;
    vs.name = v.name;
    std::vector<std::pair<unsigned, PlanRoutingSegSpec>> segs;
    for (unsigned k = 0; k < v.seg_m; ++k) {
      const std::uint8_t* e = b_ + v.seg_off + kSegEnt * k;
      const std::uint32_t tag = rd<std::uint32_t>(e);
      if (tag == 0) continue;
      PlanRoutingSegSpec sg;
      sg.tag = tag;
      for (unsigned f = 1; f <= kPlanRoutingMaxField; ++f)
        if (const std::uint8_t id = entry_plan_id(e, f)) sg.fields.emplace_back(f, id);
      segs.emplace_back(rd<std::uint16_t>(e + 4), std::move(sg));
    }
    std::stable_sort(segs.begin(), segs.end(), [](const auto& a, const auto& b) { return a.first < b.first; });
    for (auto& g : segs) vs.segs.push_back(std::move(g.second));
    for (unsigned k = 0; k < v.typ_m; ++k) {
      const std::uint8_t* e = b_ + v.typ_off + kTypeEnt * k;
      if (const std::uint32_t key = rd<std::uint32_t>(e)) vs.types.emplace_back(key, e[4]);
    }
    s.versions.push_back(std::move(vs));
  }
  s.roles = roles_;
  return s;
}

// frugal: REQ-064
// frugal: DES-044
PlanRoutingErr build_plan_routing(const PlanRoutingSpec& spec, std::vector<std::uint8_t>& out) {
  const auto bad = PlanRoutingErr::bad_layout;
  const std::size_t nplan = spec.plans.size();
  if (nplan < 1 || nplan > kMaxPlans || !spec.plans[0].entries.empty() || spec.versions.size() > 0xFFFF) return bad;
  std::vector<std::uint8_t> pool;
  std::map<std::string, std::uint32_t> pool_at;   // std::string keys: byte-wise compare without the vector three-way-compare warning in GCC 13
  std::vector<std::vector<std::uint8_t>> blocks;
  std::map<std::string, std::size_t> block_at;
  struct VerOut {
    std::string name;
    std::size_t sblk, tblk;
    std::uint32_t sm, snb, tm, tnb;
  };
  std::vector<VerOut> vers;
  const auto add_block = [&](std::vector<std::uint8_t> d) {
    const std::string key(d.begin(), d.end());
    const auto it = block_at.find(key);
    if (it != block_at.end()) return it->second;
    block_at.emplace(key, blocks.size());
    blocks.push_back(std::move(d));
    return blocks.size() - 1;
  };
  for (const PlanRoutingVersionSpec& v : spec.versions) {
    if (v.name.size() > 16) return bad;
    std::vector<const PlanRoutingSegSpec*> segs;
    std::vector<std::uint32_t> keys;
    for (const PlanRoutingSegSpec& s : v.segs) {
      if (s.tag == 0) return bad;
      bool any = false;
      for (const auto& f : s.fields) {
        if (f.first < 1 || f.first > kPlanRoutingMaxField || f.second >= nplan) return bad;
        any = any || f.second != 0;
      }
      if (!any) continue;   // an all-none segment has no entry
      segs.push_back(&s);
      keys.push_back(s.tag);
    }
    Phf ph;
    if (std::set<std::uint32_t>(keys.begin(), keys.end()).size() != keys.size() || !make_phf(keys, ph)) return bad;
    std::vector<std::uint8_t> sblk(std::size_t{ph.m} * kSegEnt, 0);
    for (const PlanRoutingSegSpec* s : segs) {
      std::map<unsigned, std::uint8_t> fl;
      std::uint64_t lo = 0;
      std::uint32_t hi = 0;
      for (const auto& f : s->fields) {
        if (f.second == 0) continue;
        if (!fl.emplace(f.first, f.second).second) return bad;
        if (f.first <= 64) lo |= std::uint64_t{1} << (f.first - 1);
        else hi |= std::uint32_t{1} << (f.first - 65);
      }
      std::string run;
      for (const auto& f : fl) run.push_back(static_cast<char>(f.second));
      auto it = pool_at.find(run);
      if (it == pool_at.end()) {
        it = pool_at.emplace(run, static_cast<std::uint32_t>(pool.size())).first;
        pool.insert(pool.end(), run.begin(), run.end());
      }
      if (it->second + run.size() - 1 > 0xFFFF) return bad;
      std::vector<std::uint8_t> ent;
      wr<std::uint32_t>(ent, s->tag);
      wr<std::uint16_t>(ent, static_cast<std::uint16_t>(it->second));
      wr<std::uint8_t>(ent, static_cast<std::uint8_t>(std::popcount(lo)));
      wr<std::uint8_t>(ent, 0);
      wr<std::uint64_t>(ent, lo);
      wr<std::uint32_t>(ent, hi);
      std::memcpy(sblk.data() + std::size_t{ph.pos[s->tag]} * kSegEnt, ent.data(), kSegEnt);
    }
    for (const std::uint16_t d : ph.disp) wr(sblk, d);

    std::vector<std::uint32_t> tk;
    for (const auto& t : v.types) {
      if (t.first == 0 || t.second >= nplan) return bad;
      tk.push_back(t.first);
    }
    Phf tp;
    if (std::set<std::uint32_t>(tk.begin(), tk.end()).size() != tk.size() || !make_phf(tk, tp)) return bad;
    std::vector<std::uint8_t> tblk(std::size_t{tp.m} * kTypeEnt, 0);
    for (const auto& t : v.types) {
      std::vector<std::uint8_t> ent;
      wr<std::uint32_t>(ent, t.first);
      wr<std::uint8_t>(ent, t.second);
      std::memcpy(tblk.data() + std::size_t{tp.pos[t.first]} * kTypeEnt, ent.data(), kTypeEnt);
    }
    for (const std::uint16_t d : tp.disp) wr(tblk, d);
    const std::size_t si = add_block(std::move(sblk));
    const std::size_t ti = add_block(std::move(tblk));
    vers.push_back({v.name, si, ti, ph.m, ph.nb, tp.m, tp.nb});
  }
  if (pool.size() > 0x10000) return bad;
  std::vector<std::uint8_t> role_bytes;   // frugal: ISS-268
  for (const TimeRole& r : spec.roles) {
    if (r.tag == 0 || r.field < 1 || r.field > kPlanRoutingMaxField || (r.role != TimeRoleKind::start && r.role != TimeRoleKind::end)) return bad;
    wr<std::uint32_t>(role_bytes, r.tag);
    wr<std::uint8_t>(role_bytes, r.field);
    wr<std::uint8_t>(role_bytes, static_cast<std::uint8_t>(r.role));
    wr<std::uint16_t>(role_bytes, 0);
  }
  if (spec.roles.size() > 0xFFFF) return bad;

  std::vector<std::uint8_t> plan_recs, entry_bytes;
  std::size_t nent = 0;
  for (const ParsePlanSpec& p : spec.plans) {
    if (p.name.empty() || p.name.size() > 16 || p.entries.size() > 255 || nent > 0xFFFF) return bad;
    char nm[16] = {};
    std::memcpy(nm, p.name.data(), p.name.size());
    plan_recs.insert(plan_recs.end(), nm, nm + 16);
    wr<std::uint16_t>(plan_recs, static_cast<std::uint16_t>(nent));
    wr<std::uint8_t>(plan_recs, static_cast<std::uint8_t>(p.entries.size()));
    wr<std::uint8_t>(plan_recs, static_cast<std::uint8_t>((p.unbuilt ? 1 : 0) | (p.narrowing ? 2 : 0)));
    for (const ParsePlanEntry& e : p.entries) {
      entry_bytes.insert(entry_bytes.end(), {e.comp, e.sub, e.engine, e.target});
      ++nent;
    }
  }
  if (nent > 0xFFFF) return bad;
  const std::uint64_t plans_off = kHdr, ents_off = plans_off + plan_recs.size(), pool_off = ents_off + entry_bytes.size(), vers_off = pool_off + pool.size(),
                      blocks_off = vers_off + kVerRec * vers.size();
  std::vector<std::uint64_t> at;
  std::uint64_t cur = blocks_off;
  for (const auto& b : blocks) {
    at.push_back(cur);
    cur += b.size();
  }
  const std::uint64_t roles_at = role_bytes.empty() ? 0 : cur;
  cur += role_bytes.size();
  if (cur > 0xFFFFFFFFull) return bad;
  std::vector<std::uint8_t> o;
  o.insert(o.end(), kMagic, kMagic + 8);
  wr<std::uint16_t>(o, static_cast<std::uint16_t>(vers.size()));
  wr<std::uint16_t>(o, static_cast<std::uint16_t>(nplan));
  wr<std::uint16_t>(o, static_cast<std::uint16_t>(nent));
  wr<std::uint16_t>(o, static_cast<std::uint16_t>(spec.roles.size()));
  for (const std::uint64_t x : {plans_off, ents_off, pool_off, std::uint64_t{pool.size()}, vers_off, blocks_off, cur, roles_at}) wr<std::uint32_t>(o, static_cast<std::uint32_t>(x));
  o.insert(o.end(), plan_recs.begin(), plan_recs.end());
  o.insert(o.end(), entry_bytes.begin(), entry_bytes.end());
  o.insert(o.end(), pool.begin(), pool.end());
  for (const VerOut& v : vers) {
    char nm[16] = {};
    std::memcpy(nm, v.name.data(), v.name.size());
    o.insert(o.end(), nm, nm + 16);
    wr<std::uint32_t>(o, static_cast<std::uint32_t>(at[v.sblk]));
    wr<std::uint16_t>(o, static_cast<std::uint16_t>(v.sm));
    wr<std::uint16_t>(o, static_cast<std::uint16_t>(v.snb));
    wr<std::uint32_t>(o, static_cast<std::uint32_t>(at[v.tblk]));
    wr<std::uint16_t>(o, static_cast<std::uint16_t>(v.tm));
    wr<std::uint16_t>(o, static_cast<std::uint16_t>(v.tnb));
  }
  for (const auto& b : blocks) o.insert(o.end(), b.begin(), b.end());
  o.insert(o.end(), role_bytes.begin(), role_bytes.end());
  Sha256 h;
  h.update(o.data(), o.size());
  std::uint8_t d[32];
  h.final(d);
  o.insert(o.end(), d, d + 32);
  out = std::move(o);
  return PlanRoutingErr::ok;
}

}  // namespace hl7core
