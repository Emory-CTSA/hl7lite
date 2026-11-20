#include "hl7core/parse/dispatch/field_rules.hpp"

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <utility>

#include "hl7core/parse/dispatch/sha256.hpp"

namespace hl7core {

const char* field_rule_err_name(FieldRuleErr e) {
  switch (e) {
    case FieldRuleErr::ok: return "ok";
    case FieldRuleErr::truncated: return "truncated";
    case FieldRuleErr::bad_magic: return "bad_magic";
    case FieldRuleErr::bad_hash: return "bad_hash";
    case FieldRuleErr::bad_layout: return "bad_layout";
  }
  return "?";
}

namespace {
constexpr std::size_t kHdr = 64, kVerRec = 24, kSegRec = 12, kRuleRec = 12, kTypeRec = 4;
constexpr char kMagic[8] = {'H', '7', 'F', 'R', '1', 0, 0, 0};

template <class T>
T rd(const std::uint8_t* p) {
  T v;
  std::memcpy(&v, p, sizeof v);
  return v;
}

// "v27" -> 270, "v251" -> 251; 0 for any other name.
unsigned name_key(std::string_view n) {
  if (n.size() < 3 || n.size() > 4 || n[0] != 'v') return 0;
  unsigned k = 0, d = 0;
  for (std::size_t i = 1; i < n.size(); ++i) {
    if (n[i] < '0' || n[i] > '9') return 0;
    k = k * 10 + static_cast<unsigned>(n[i] - '0');
    ++d;
  }
  return d == 2 ? k * 10 : k;
}
}  // namespace

// frugal: DES-058
FieldRuleErr FieldRuleTable::load(std::span<const std::uint8_t> bytes, FieldRuleTable& out) {
  if (bytes.size() < kHdr + 32) return FieldRuleErr::truncated;
  if (std::memcmp(bytes.data(), kMagic, 8) != 0) return FieldRuleErr::bad_magic;
  const std::uint8_t* p = bytes.data();
  const std::size_t body = bytes.size() - 32;
  {
    Sha256 h;
    h.update(p, body);
    std::uint8_t d[32];
    h.final(d);
    if (std::memcmp(d, p + body, 32) != 0) return FieldRuleErr::bad_hash;
  }
  const unsigned nver = rd<std::uint16_t>(p + 8);
  const std::uint64_t vers_off = rd<std::uint32_t>(p + 12), segs_off = rd<std::uint32_t>(p + 16), nseg = rd<std::uint32_t>(p + 20),
                      pool_off = rd<std::uint32_t>(p + 24), npool = rd<std::uint32_t>(p + 28), rules_off = rd<std::uint32_t>(p + 32),
                      nrule = rd<std::uint32_t>(p + 36), types_off = rd<std::uint32_t>(p + 40), ntype = rd<std::uint32_t>(p + 44),
                      subs_off = rd<std::uint32_t>(p + 48), nsub = rd<std::uint32_t>(p + 52), body_len = rd<std::uint32_t>(p + 56);
  const auto fits = [&](std::uint64_t off, std::uint64_t len) { return off >= kHdr && off + len <= body; };
  if (body_len != body || nver < 1 || nrule < 1 || ntype < 2 || !fits(vers_off, kVerRec * std::uint64_t{nver}) || !fits(segs_off, kSegRec * nseg) ||
      !fits(pool_off, 2 * npool) || !fits(rules_off, kRuleRec * nrule) || !fits(types_off, kTypeRec * ntype) || !fits(subs_off, nsub))
    return FieldRuleErr::bad_layout;

  FieldRuleTable t;
  t.rules_.resize(nrule);
  for (std::uint64_t i = 0; i < nrule; ++i) {
    const std::uint8_t* r = p + rules_off + kRuleRec * i;
    FieldRule& f = t.rules_[i];
    f.max_len = rd<std::uint32_t>(r);
    f.max_reps = rd<std::uint16_t>(r + 4);
    f.type = rd<std::uint16_t>(r + 6);
    if (f.type >= ntype || r[8] >= generated::kFieldCheckCount) return FieldRuleErr::bad_layout;
    f.check = static_cast<FieldCheck>(r[8]);
    f.flags = r[9];
  }
  t.types_.resize(ntype);
  for (std::uint64_t i = 0; i < ntype; ++i) {
    const std::uint8_t* r = p + types_off + kTypeRec * i;
    Type& y = t.types_[i];
    y.first = rd<std::uint16_t>(r);
    y.ncomp = r[2];
    if (y.first + std::uint64_t{y.ncomp} > nsub) return FieldRuleErr::bad_layout;
  }
  t.subs_.assign(p + subs_off, p + subs_off + nsub);
  t.pool_.resize(npool);
  for (std::uint64_t i = 0; i < npool; ++i) {
    t.pool_[i] = rd<std::uint16_t>(p + pool_off + 2 * i);
    if (t.pool_[i] >= nrule) return FieldRuleErr::bad_layout;
  }
  t.segs_.resize(nseg);
  for (std::uint64_t i = 0; i < nseg; ++i) {
    const std::uint8_t* r = p + segs_off + kSegRec * i;
    FieldRuleSeg& s = t.segs_[i];
    s.tag = rd<std::uint32_t>(r);
    s.pool_first = rd<std::uint32_t>(r + 4);
    s.nfield = r[8];
    s.last_req = r[9];
    if (s.tag == 0 || s.last_req > s.nfield || s.pool_first + std::uint64_t{s.nfield} > npool) return FieldRuleErr::bad_layout;
  }
  t.vers_.resize(nver);
  for (unsigned i = 0; i < nver; ++i) {
    const std::uint8_t* r = p + vers_off + kVerRec * i;
    Ver& v = t.vers_[i];
    std::size_t n = 0;
    while (n < 16 && r[n] != 0) ++n;
    v.name.assign(reinterpret_cast<const char*>(r), n);
    v.key = name_key(v.name);
    v.first = rd<std::uint32_t>(r + 16);
    v.count = rd<std::uint32_t>(r + 20);
    if (v.key == 0 || v.first + std::uint64_t{v.count} > nseg) return FieldRuleErr::bad_layout;
    for (unsigned j = 0; j < i; ++j)
      if (t.vers_[j].name == v.name || t.vers_[j].key == v.key) return FieldRuleErr::bad_layout;
    for (std::uint32_t j = v.first + 1; j < v.first + v.count; ++j)
      if (t.segs_[j - 1].tag >= t.segs_[j].tag) return FieldRuleErr::bad_layout;   // sorted, no repeat
  }
  out = std::move(t);
  return FieldRuleErr::ok;
}

const FieldRuleTable& FieldRuleTable::builtin() {
  static const FieldRuleTable t = [] {
    FieldRuleTable r;
    // The built-in bytes are compiled in: a load failure is a corrupted binary or a stale generation, never a state to run in (as ISS-408).
    if (const FieldRuleErr e = load({generated::kFieldRulesFile, generated::kFieldRulesFileSize}, r); e != FieldRuleErr::ok) {
      std::fprintf(stderr, "hl7core: built-in H7FR1 field-rule table failed to load (%s); the binary is corrupted or built from stale generated files\n",
                   field_rule_err_name(e));
      std::abort();
    }
    return r;
  }();
  return t;
}

// frugal: DES-058
FieldRuleTable::VersionMatch FieldRuleTable::version_index(std::string_view msh12) const {
  char digits[4];
  std::size_t n = 0;
  for (const char c : msh12) {
    if (c == '.') continue;
    if (c < '0' || c > '9') break;
    if (n < 3) digits[n] = c;
    ++n;
  }
  if (n == 0) return {};
  const std::size_t used = n < 3 ? n : 3;
  unsigned key = 0;
  for (std::size_t i = 0; i < used; ++i) key = key * 10 + static_cast<unsigned>(digits[i] - '0');
  if (used == 2) key *= 10;
  if (used == 1) key *= 100;
  VersionMatch m;
  unsigned best = 0;
  for (std::size_t i = 0; i < vers_.size(); ++i)
    if (vers_[i].key <= key && vers_[i].key >= best) best = vers_[i].key, m.index = static_cast<int>(i);
  if (m.index >= 0) {
    const std::string& name = vers_[static_cast<std::size_t>(m.index)].name;
    m.exact = n == used && name.size() == used + 1 && std::memcmp(name.data() + 1, digits, used) == 0;
  }
  return m;
}

const FieldRuleSeg* FieldRuleTable::segment(unsigned v, std::uint32_t tag) const {
  if (v >= vers_.size() || tag == 0) return nullptr;
  const Ver& r = vers_[v];
  const FieldRuleSeg* b = segs_.data() + r.first;
  const FieldRuleSeg* e = b + r.count;
  const FieldRuleSeg* at = std::lower_bound(b, e, tag, [](const FieldRuleSeg& s, std::uint32_t t) { return s.tag < t; });
  return at != e && at->tag == tag ? at : nullptr;
}

}  // namespace hl7core
