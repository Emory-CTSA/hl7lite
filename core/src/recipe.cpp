#include "hl7core/recipe.hpp"
#include "hl7core/router.hpp"

#include <algorithm>
#include <cctype>
#include <iterator>

namespace hl7core {

// frugal: REQ-036
const char* code_name(Code c) {
  switch (c) {
    case Code::ok: return "ok";
    case Code::no_match: return "no_match";
    case Code::rule_failed: return "rule_failed";
    case Code::hook_failed: return "hook_failed";
    case Code::input_too_wide: return "input_too_wide";
    case Code::unknown_recipe: return "unknown_recipe";
    case Code::not_ready: return "not_ready";
  }
  return "unknown";
}

bool HookRegistry::add(std::string name, HookFn fn) {
  if (name.empty() || !fn || find(name)) return false;
  fns_.emplace_back(std::move(name), fn);
  return true;
}
HookFn HookRegistry::find(std::string_view name) const {
  for (const auto& f : fns_)
    if (f.first == name) return f.second;
  return nullptr;
}
std::vector<std::string> HookRegistry::names() const {
  std::vector<std::string> out;
  for (const auto& f : fns_) out.push_back(f.first);
  return out;
}

namespace {

inline char lc(char c) { return static_cast<char>(std::tolower(static_cast<unsigned char>(c))); }

// `lowered` is already lower case (the loader lowers icase operands).
bool ci_equals(std::string_view s, std::string_view lowered) {
  if (s.size() != lowered.size()) return false;
  for (std::size_t i = 0; i < s.size(); ++i)
    if (lc(s[i]) != lowered[i]) return false;
  return true;
}
bool ci_starts(std::string_view s, std::string_view p) { return s.size() >= p.size() && ci_equals(s.substr(0, p.size()), p); }
bool ci_ends(std::string_view s, std::string_view p) {
  return s.size() >= p.size() && ci_equals(s.substr(s.size() - p.size()), p);
}
bool ci_contains(std::string_view s, std::string_view p) {
  if (p.empty()) return true;
  for (std::size_t i = 0; i + p.size() <= s.size(); ++i)
    if (ci_equals(s.substr(i, p.size()), p)) return true;
  return false;
}

bool is_ws(char c) { return c == ' ' || c == '\t' || c == '\r' || c == '\n' || c == '\f' || c == '\v'; }

}  // namespace

Resolver::Resolver(std::shared_ptr<const Profile> profile, const HookRegistry& hooks, std::size_t memo_entries)
    : prof_(std::move(profile)), cap_(memo_entries) {
  for (const ValueRule& r : prof_->value_rules) {
    PlanEntry e;
    e.engine = r.engine;
    switch (static_cast<EngineId>(r.engine)) {   // index into kRoutingTargets
      case EngineId::i16: e.target = 1; break;
      case EngineId::i32: e.target = 2; break;
      case EngineId::i64: e.target = 3; break;
      case EngineId::u16: e.target = 4; break;
      case EngineId::f32: e.target = 5; break;
      case EngineId::f64: e.target = 6; break;
      case EngineId::dt: e.target = 7; break;
      case EngineId::dec: e.target = 15; break;
      default: break;
    }
    rule_single_.push_back(e);
    test_base_.push_back(static_cast<std::uint32_t>(ntests_));
    ntests_ += r.tests.size();
  }
  test_cache_.assign(ntests_, 0);
  frames_.resize(2 + prof_->max_call_depth());  // +1: a dispatch `test` may call recipe()
  for (std::size_t i = 0; i < frames_.size(); ++i) frames_[i].depth = i;
  memos_.resize(prof_->recipes.size());
  hook_fn_.resize(prof_->recipes.size());
  for (std::size_t s = 0; s < prof_->recipes.size(); ++s) {
    const auto& rules = prof_->recipes[s].rules;
    hook_fn_[s].assign(rules.size(), nullptr);
    for (std::size_t r = 0; r < rules.size(); ++r) {
      if (rules[r].hook.empty()) continue;
      hook_fn_[s][r] = hooks.find(rules[r].hook);
      if (!hook_fn_[s][r]) {
        ready_ = false;
        unbound_hook_ = rules[r].hook;
      }
    }
  }
  not_ready_.code = Code::not_ready;
  unknown_.code = Code::unknown_recipe;
}

void Resolver::split(Frame& f, std::string_view text, char sep) {
  f.text = text;
  std::uint32_t n = 0;
  std::size_t b = 0;
  for (;;) {
    const std::size_t p = text.find(sep, b);
    const std::size_t e = p == std::string_view::npos ? text.size() : p;
    if (n < kMaxComponents) f.comp[n] = text.substr(b, e - b);
    ++n;
    if (p == std::string_view::npos) break;
    b = p + 1;
  }
  f.ncomp = n;
}

bool Resolver::match(const Matcher& m, std::string_view s, Frame& f, bool store) {
  using Op = Matcher::Op;
  switch (m.op) {
    case Op::equals: return m.icase ? ci_equals(s, m.text) : s == m.text;
    case Op::starts_with: return m.icase ? ci_starts(s, m.text) : s.starts_with(m.text);
    case Op::ends_with: return m.icase ? ci_ends(s, m.text) : s.ends_with(m.text);
    case Op::contains: return m.icase ? ci_contains(s, m.text) : s.find(m.text) != std::string_view::npos;
    case Op::one_of:
      for (const auto& e : m.list)
        if (m.icase ? ci_equals(s, e) : s == e) return true;
      return false;
    case Op::in_table: return prof_->tables[m.table].find(s) != nullptr;
    case Op::regex: {
      const char* b = s.data() ? s.data() : "";
      try {
        if (!std::regex_search(b, b + s.size(), f.work, m.re)) return false;
      } catch (const std::regex_error&) {  // matcher gave up (complexity or stack): treated as no match, never thrown
        return false;
      }
      if (store) {
        f.cap_subj.assign(s);
        f.cap.clear();
        for (std::size_t g = 0; g < f.work.size(); ++g) {
          const auto& sub = f.work[g];
          if (sub.matched) f.cap.emplace_back(static_cast<int>(sub.first - b), static_cast<int>(sub.length()));
          else f.cap.emplace_back(-1, 0);
        }
        f.has_cap = true;
      }
      return true;
    }
  }
  return false;
}

bool Resolver::eval(const Cond& c, Frame& f, bool store) {
  switch (c.type) {
    case Cond::Type::and_:
      for (const auto& k : c.kids)
        if (!eval(k, f, store)) return false;
      return true;
    case Cond::Type::or_:
      for (const auto& k : c.kids)
        if (eval(k, f, store)) return true;
      return false;
    case Cond::Type::not_: return !eval(c.kids[0], f, false);
    case Cond::Type::count: return std::find(c.counts.begin(), c.counts.end(), f.ncomp) != c.counts.end();
    case Cond::Type::term: {
      const Term& t = c.term;
      std::string_view subject;
      switch (t.src) {
        case Term::Src::text: subject = f.text; break;
        case Term::Src::component:
          subject = t.index <= f.ncomp && t.index <= kMaxComponents ? f.comp[t.index - 1] : std::string_view();
          break;
        case Term::Src::output: subject = f.res.get(t.index); break;
        case Term::Src::expr: {
          // the expression may call recipe(), which needs the frame below this one
          if (!render(t.expr, f, f.depth, f.subj)) return false;
          subject = f.subj;
          break;
        }
      }
      for (const auto& m : t.tests)
        if (!match(m, subject, f, store)) return false;
      return true;
    }
  }
  return false;
}

void Resolver::emit(const std::vector<Part>& parts, Frame& f, std::string& dst) {
  for (const Part& p : parts) {
    switch (p.kind) {
      case Part::Kind::literal: dst += p.text; break;
      case Part::Kind::component:
        if (p.n == 0) dst += f.text;
        else if (p.n <= f.ncomp && p.n <= kMaxComponents) dst += f.comp[p.n - 1];
        break;
      case Part::Kind::output: dst += f.res.outputs[p.n]; break;
      case Part::Kind::capture:
        if (f.has_cap && p.n < f.cap.size() && f.cap[p.n].first >= 0)
          dst.append(f.cap_subj, static_cast<std::size_t>(f.cap[p.n].first), static_cast<std::size_t>(f.cap[p.n].second));
        break;
    }
  }
}

bool Resolver::render(const Template& t, Frame& f, std::size_t depth, std::string& dst) {
  dst.clear();
  emit(t.head, f, dst);
  for (const Step& s : t.steps) {
    using Op = Step::Op;
    switch (s.op) {
      case Op::trim: {
        std::size_t b = 0, e = dst.size();
        while (b < e && is_ws(dst[b])) ++b;
        while (e > b && is_ws(dst[e - 1])) --e;
        dst.erase(e);
        dst.erase(0, b);
        break;
      }
      case Op::upper:
        for (char& c : dst) c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
        break;
      case Op::lower:
        for (char& c : dst) c = lc(c);
        break;
      case Op::prefix:
        f.arg.clear();
        emit(s.arg, f, f.arg);
        dst.insert(0, f.arg);
        break;
      case Op::suffix:
        f.arg.clear();
        emit(s.arg, f, f.arg);
        dst += f.arg;
        break;
      case Op::replace: {
        f.tmp.clear();
        std::size_t b = 0;
        for (;;) {
          const std::size_t p = dst.find(s.a, b);
          if (p == std::string::npos) {
            f.tmp.append(dst, b, std::string::npos);
            break;
          }
          f.tmp.append(dst, b, p - b);
          f.tmp += s.b;
          b = p + s.a.size();
        }
        dst.swap(f.tmp);
        break;
      }
      case Op::regex_rewrite:
        f.tmp.clear();
        try {
          std::regex_replace(std::back_inserter(f.tmp), dst.begin(), dst.end(), s.re, s.b);
        } catch (const std::regex_error&) {
          return false;
        }
        dst.swap(f.tmp);
        break;
      case Op::zero_pad:
        if (dst.size() < s.n) dst.insert(0, s.n - dst.size(), '0');
        break;
      case Op::int_pad: {
        const bool digits = !dst.empty() && dst.size() <= 18 &&
                            std::all_of(dst.begin(), dst.end(), [](char c) { return c >= '0' && c <= '9'; });
        if (digits) {
          std::size_t z = 0;
          while (z + 1 < dst.size() && dst[z] == '0') ++z;
          dst.erase(0, z);
          if (dst.size() < s.n) dst.insert(0, s.n - dst.size(), '0');
        }
        break;
      }
      case Op::take_before: {
        const auto p = dst.find(s.a);
        if (p != std::string::npos) dst.erase(p);
        break;
      }
      case Op::take_after: {
        const auto p = dst.find(s.a);
        if (p == std::string::npos) dst.clear();
        else dst.erase(0, p + s.a.size());
        break;
      }
      case Op::table_lookup: {
        const auto* row = prof_->tables[s.ref].find(dst);
        if (row && s.n < row->size()) {
          dst = (*row)[s.n];
        } else {
          f.tmp.clear();
          emit(s.arg, f, f.tmp);
          dst.swap(f.tmp);
        }
        break;
      }
      case Op::recipe: {
        if (depth + 1 >= frames_.size()) return false;  // unreachable: the loader bounds the call chain
        const Code c = exec(s.ref, dst, depth + 1);
        Frame& g = frames_[depth + 1];
        if (c == Code::ok) {
          dst.assign(g.res.outputs[s.out]);
        } else if (s.has_default) {
          f.tmp.clear();
          emit(s.arg, f, f.tmp);
          dst.swap(f.tmp);
        } else {
          return false;
        }
        break;
      }
    }
  }
  return true;
}

bool Resolver::apply(const std::vector<Assign>& as, Frame& f, std::size_t depth) {
  for (const Assign& a : as) {
    if (!render(a.value, f, depth, f.val)) return false;
    f.res.outputs[a.out].assign(f.val);
  }
  return true;
}

bool Resolver::run_then(const std::vector<ThenStep>& steps, Frame& f, std::size_t depth) {
  for (const ThenStep& t : steps) {
    f.has_cap = false;
    if (!eval(t.when, f, true)) continue;
    if (!apply(t.set, f, depth)) return false;
  }
  return true;
}

// frugal: DES-021
// frugal: REQ-021
Code Resolver::exec(std::uint32_t si, std::string_view text, std::size_t depth) {
  Frame& f = frames_[depth];
  const RecipeSet& set = prof_->recipes[si];
  Result& res = f.res;
  res.set = &set;
  res.rule_id = {};
  res.outputs.resize(set.outputs.size());
  for (auto& o : res.outputs) o.clear();
  auto done = [&](Code c) {
    res.code = c;
    return c;
  };
  split(f, text, comp_sep_);
  if (f.ncomp > kMaxComponents) return done(Code::input_too_wide);
  for (std::size_t i = 0; i < set.rules.size(); ++i) {
    const Rule& r = set.rules[i];
    f.has_cap = false;
    if (!eval(r.when, f, true)) continue;
    res.rule_id = r.id;
    if (r.fail) return done(Code::rule_failed);
    if (!apply(r.take, f, depth)) return done(Code::rule_failed);
    if (const HookFn fn = hook_fn_[si][i]) {
      HookOutputs ho(res);
      HookArgs args{std::span<const std::string_view>(f.comp.data(), f.ncomp), text, ho};
      if (!fn(args)) return done(Code::hook_failed);
    }
    if (!run_then(r.then, f, depth) || !run_then(set.post, f, depth)) return done(Code::rule_failed);
    return done(Code::ok);
  }
  return done(Code::no_match);
}

// frugal: DES-021
// frugal: REQ-018
const Result& Resolver::resolve(std::uint32_t id, std::string_view text, const Separators& seps) {
  if (!ready_) return not_ready_;
  if (id >= memos_.size()) return unknown_;
  if (seps.comp != comp_sep_) {
    for (auto& m : memos_) {
      m.map.clear();
      m.ring.clear();
      m.head = 0;
    }
    comp_sep_ = seps.comp;
  }
  Memo& memo = memos_[id];
  if (cap_) {
    const auto it = memo.map.find(text);
    if (it != memo.map.end()) {
      ++hits_;
      return it->second;
    }
  }
  ++misses_;
  exec(id, text, 0);
  Frame& f = frames_[0];
  if (!cap_) return f.res;
  if (memo.map.size() >= cap_) {
    const std::string* old = memo.ring[memo.head];
    memo.map.erase(memo.map.find(std::string_view(*old)));
  }
  const auto ins = memo.map.emplace(std::string(text), f.res);
  const std::string* key = &ins.first->first;
  if (memo.ring.size() < cap_) {
    memo.ring.push_back(key);
  } else {
    memo.ring[memo.head] = key;
    memo.head = (memo.head + 1) % cap_;
  }
  return ins.first->second;
}

// frugal: DES-020
std::string_view Resolver::kind_for(const Message& m) { return kind_for(m, m.segment_count()); }

// seg == segment_count(): every rule reads the first segment with its tag.
std::string_view Resolver::kind_for(const Message& m, std::size_t seg) {
  Frame& f = frames_[0];
  const std::uint32_t own = seg < m.segment_count() ? m.tag(seg) : 0;
  auto holds = [&](const FieldRef& fr, const Cond& when) {
    std::size_t at = m.segment_count();
    if (own && fr.tag == own) {
      at = seg;
    } else {
      for (std::size_t i = 0; i < m.segment_count(); ++i)
        if (m.is_segment(i, fr.tag)) {
          at = i;
          break;
        }
    }
    if (at == m.segment_count()) return false;
    split(f, m.field(at, fr.field), m.separators().comp);
    return f.ncomp <= kMaxComponents && eval(when, f, false);
  };
  for (const DispatchRule& d : prof_->dispatch)
    if (holds(d.field, d.when) && (!d.has_requires || holds(d.req_field, d.req_when))) return d.kind;
  return {};
}

// frugal: DES-041
// frugal: REQ-055
const ValueRule* Resolver::rule_for(const Message& m, std::size_t seg, std::uint32_t field, std::size_t* index) {
  const std::uint32_t tag = m.tag(seg);
  Frame& f = frames_[0];
  for (const ValueRule& r : prof_->value_rules) {
    bool named = false;
    for (const FieldRef& fr : r.fields) named = named || (fr.tag == tag && fr.field == field);
    if (!named) continue;
    bool all = true;
    const std::size_t ri = static_cast<std::size_t>(&r - prof_->value_rules.data());
    for (const ValueTest& t : r.tests) {
      std::size_t at = m.segment_count();
      std::uint8_t* memo = nullptr;   // tests on another segment depend only on the message: once per message (begin_message)
      if (t.field.tag == tag) {
        at = seg;
      } else if (cache_msg_ == &m && cache_gen_ == m.generation()) {
        memo = &test_cache_[test_base_[ri] + static_cast<std::size_t>(&t - r.tests.data())];
        if (*memo) {
          all = *memo == 1;
          if (!all) break;
          continue;
        }
      }
      if (t.field.tag != tag) {
        for (std::size_t i = 0; i < m.segment_count(); ++i)
          if (m.is_segment(i, t.field.tag)) {
            at = i;
            break;
          }
      }
      if (at == m.segment_count()) {
        all = false;
        if (memo) *memo = 2;
        break;
      }
      split(f, m.field(at, t.field.field), m.separators().comp);
      all = f.ncomp <= kMaxComponents && eval(t.when, f, false);
      if (memo) *memo = all ? 1 : 2;
      if (!all) break;
    }
    if (all) {
      *index = static_cast<std::size_t>(&r - prof_->value_rules.data());
      return &r;
    }
  }
  return nullptr;
}

void Resolver::begin_message(const Message& m) {
  if (ntests_) std::fill(test_cache_.begin(), test_cache_.end(), std::uint8_t{0});
  cache_msg_ = &m;
  cache_gen_ = m.generation();
}

// frugal: DES-041
// frugal: REQ-055
PlanRef Resolver::plan_for(const Message& m, std::size_t seg, std::uint32_t field) {
  std::size_t at = 0;
  if (const ValueRule* r = rule_for(m, seg, field, &at))
    return r->plan_id != 255 ? RoutingTable::builtin().plan(r->plan_id) : PlanRef{&rule_single_[at], 1, 255};
  const RoutingTable& rt = RoutingTable::builtin();
  const unsigned v = rt.version_index(m.segment_count() ? m.field(0, 12) : std::string_view());
  const std::uint32_t tag = m.tag(seg);
  if (tag == segment_tag("OBX") && field == 5) return rt.type_plan(v, m.field(seg, 2));
  return rt.engine_plan(v, tag, field);
}

// frugal: DES-041
// frugal: REQ-055
EngineId Resolver::engine_for(const Message& m, std::size_t seg, std::uint32_t field) {
  return plan_for(m, seg, field).single_engine();
}

// frugal: DES-020
// frugal: REQ-018
const Vendor* Resolver::vendor_for(const Message& m) {
  Frame& f = frames_[0];
  const Vendor* fallback = nullptr;
  for (const Vendor& v : prof_->vendors) {
    if (v.is_default && !fallback) fallback = &v;
    if (v.match.empty()) continue;
    for (std::size_t i = 0; i < m.segment_count(); ++i) {
      if (!m.is_segment(i, v.field.tag)) continue;
      const std::string_view text = m.field(i, v.field.field);
      bool all = true;
      for (const Matcher& mt : v.match) all = all && match(mt, text, f, false);
      if (all) return &v;
      break;
    }
  }
  return fallback;
}

// frugal: DES-021
std::vector<ExampleFailure> check_examples(std::shared_ptr<const Profile> profile, const HookRegistry& hooks) {
  std::vector<ExampleFailure> bad;
  Resolver r(profile, hooks, 0);
  for (std::size_t i = 0; i < profile->examples.size(); ++i) {
    const Example& x = profile->examples[i];
    const Result& res = r.resolve(x.set, x.input);
    if (x.expect_code != code_name(res.code)) {
      bad.push_back({ExampleFailure::What::code, i});
      continue;
    }
    if (!x.expect_rule.empty() && x.expect_rule != res.rule_id) {
      bad.push_back({ExampleFailure::What::rule, i});
      continue;
    }
    for (const auto& [o, v] : x.out)
      if (res.get(o) != v) {
        bad.push_back({ExampleFailure::What::output, i});
        break;
      }
  }
  return bad;
}

}  // namespace hl7core
