#include "hl7core/parse/sites/recipe.hpp"
#include "hl7core/parse/dispatch/plan_routing.hpp"
#include "matcher.hpp"
#include "text_memo.hpp"

#include <algorithm>
#include <cctype>

namespace hl7core {

// frugal: REQ-036
const char* code_name(Code c) {
  switch (c) {
    case Code::ok: return "ok";
    case Code::no_match: return "no_match";
    case Code::rule_failed: return "rule_failed";
    case Code::input_too_wide: return "input_too_wide";
    case Code::unknown_recipe: return "unknown_recipe";
  }
  return "unknown";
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

}  // namespace

// frugal: ISS-410
std::size_t derived_memo_entries(const Site& p) {
  std::size_t n = p.vendors.size() + p.dispatch.size() + p.value_rules.size();
  for (const Table& t : p.tables) n += t.rows.size();
  return std::max(n, kMinMemoEntries);
}

// frugal: ISS-410  memo_entries: kMemoDerived (the default): the site's `options.memo_entries`, else derived_memo_entries
Resolver::Resolver(std::shared_ptr<const Site> profile, std::size_t memo_entries)
    : prof_(std::move(profile)),
      cap_(memo_entries != kMemoDerived ? memo_entries
           : prof_->memo_entries         ? static_cast<std::size_t>(prof_->memo_entries)
                                         : derived_memo_entries(*prof_)) {
  for (const ValueRule& r : prof_->value_rules) {
    ParsePlanEntry e;
    e.engine = r.engine;
    switch (static_cast<EngineId>(r.engine)) {   // index into kPlanRoutingTargets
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
  ptest_cache_.assign(ntests_, 0);   // frugal: ISS-443
  frames_.resize(2 + prof_->max_call_depth());  // +1: a dispatch `test` may call recipe()
  for (std::size_t i = 0; i < frames_.size(); ++i) frames_[i].depth = i;
  if (cap_) memos_.assign(prof_->recipes.size(), detail::TextMemo<Result>(cap_));
  rx_ = std::make_unique<rx::Scratch>(prof_->regexes);  // sized for the largest pattern: a memo miss does not allocate to match
  unknown_.code = Code::unknown_recipe;
}

Resolver::~Resolver() = default;

// frugal: ISS-392
void Resolver::set_rewrite_budget(std::size_t bytes) { rx_->dead_budget = bytes; }
void Resolver::release_rewrite_memory() { rx_->release_dead(); }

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
    case Op::regex: {  // frugal: ISS-392  DFA first; the Pike VM fills the groups only on a hit
      const rx::Prog& p = *prof_->regexes[m.rx];
      if (!rx::search(*rx_, m.rx, p, s)) return false;
      if (store) {
        f.cap_subj.assign(s);
        rx::captures(*rx_, p, s, f.cap);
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
      case Op::take_before: {
        const auto p = dst.find(s.text);
        if (p != std::string::npos) dst.erase(p);
        break;
      }
      case Op::regex_rewrite:  // frugal: ISS-392
        rx::replace_all(*rx_, s.rx, *prof_->regexes[s.rx], *s.fmt, dst, f.tmp);
        dst.swap(f.tmp);
        break;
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
    if (!run_then(r.then, f, depth) || !run_then(set.post, f, depth)) return done(Code::rule_failed);
    return done(Code::ok);
  }
  return done(Code::no_match);
}

// frugal: DES-021
// frugal: REQ-018
const Result& Resolver::resolve(std::uint32_t id, std::string_view text, const Separators& seps) {
  if (id >= prof_->recipes.size()) return unknown_;
  if (seps.comp != comp_sep_) {
    for (auto& m : memos_) m.clear();
    comp_sep_ = seps.comp;
  }
  if (!cap_) {
    ++misses_;
    exec(id, text, 0);
    return frames_[0].res;
  }
  // frugal: ISS-264  one probe per call; a miss runs the rules and swaps the result into the entry (a reused entry's buffers go
  // back to the frame)
  detail::TextMemo<Result>& memo = memos_[id];
  const std::uint64_t h = detail::text_hash(text);
  if (Result* r = memo.find(text, h)) {
    ++hits_;
    return *r;
  }
  ++misses_;
  exec(id, text, 0);
  Result& r = memo.add(text, h);
  std::swap(r, frames_[0].res);
  return r;
}

// frugal: DES-020
std::string_view Resolver::kind_for(const Message& m) { return kind_for(m, m.segment_count()); }

// seg == segment_count(): every rule reads the first segment with its tag.
// frugal: ISS-451  the first segment of a rule field's tag is looked up once per message, not per call
std::string_view Resolver::kind_for(const Message& m, std::size_t seg) {
  Frame& f = frames_[0];
  const std::size_t ns = m.segment_count();
  const std::uint32_t own = seg < ns ? m.tag(seg) : 0;
  if (kind_msg_ != &m || kind_gen_ != m.generation()) {
    kind_first_.assign(2 * prof_->dispatch.size(), kNoParent);
    kind_msg_ = &m;
    kind_gen_ = m.generation();
  }
  auto holds = [&](const FieldRef& fr, const Cond& when, std::size_t& first) {
    std::size_t at = seg;
    if (!(own && fr.tag == own)) {
      if (first == kNoParent) {
        first = ns;
        for (std::size_t i = 0; i < ns; ++i)
          if (m.is_segment(i, fr.tag)) {
            first = i;
            break;
          }
      }
      at = first;
    }
    if (at == ns) return false;
    split(f, m.field(at, fr.field), m.separators().comp);
    return f.ncomp <= kMaxComponents && eval(when, f, false);
  };
  std::size_t* first = kind_first_.data();
  for (const DispatchRule& d : prof_->dispatch) {
    if (holds(d.field, d.when, first[0]) && (!d.has_requires || holds(d.req_field, d.req_when, first[1]))) return d.kind;
    first += 2;
  }
  return {};
}

// frugal: DES-041
// frugal: REQ-055
const ValueRule* Resolver::rule_for(const Message& m, std::size_t seg, std::uint32_t field, std::size_t* index) {
  const std::uint32_t tag = m.tag(seg);
  const std::uint32_t ptag = parent_segment_tag(tag);   // frugal: ISS-443  a test on it reads the segment's own parent (OBX -> OBR)
  const bool cached = cache_msg_ == &m && cache_gen_ == m.generation();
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
      const std::size_t slot = test_base_[ri] + static_cast<std::size_t>(&t - r.tests.data());
      const bool parent = ptag && t.field.tag == ptag;
      if (t.field.tag == tag) {
        at = seg;
      } else if (parent) {   // frugal: ISS-443  once per parent: the memo holds the tests of one parent at a time
        at = parent_of(m, seg, ptag);
        if (cached) {
          if (ptest_par_ != at) std::fill(ptest_cache_.begin(), ptest_cache_.end(), std::uint8_t{0}), ptest_par_ = at;
          memo = &ptest_cache_[slot];
        }
      } else if (cached) {
        memo = &test_cache_[slot];
      }
      if (memo && *memo) {
        all = *memo == 1;
        if (!all) break;
        continue;
      }
      if (t.field.tag != tag && !parent) {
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
  ptest_par_ = kNoParent, par_q_ = 0, par_at_ = kNoParent, par_tag_ = 0;   // frugal: ISS-443
  kind_msg_ = nullptr;   // frugal: ISS-451  another Message at the same address may share its generation
  std::fill(rkey_first_.begin(), rkey_first_.end(), kNoParent);   // frugal: ISS-570
}

// frugal: ISS-443
// The nearest segment of tag ptag before seg (m.segment_count(): none). For the begun message, ascending queries scan each segment once.
std::size_t Resolver::parent_of(const Message& m, std::size_t seg, std::uint32_t ptag) {
  if (cache_msg_ != &m || cache_gen_ != m.generation()) {
    for (std::size_t i = seg; i-- > 0;)
      if (m.tag(i) == ptag) return i;
    return m.segment_count();
  }
  if (seg < par_q_ || par_tag_ != ptag) par_q_ = 0, par_at_ = kNoParent, par_tag_ = ptag;
  for (; par_q_ < seg; ++par_q_)
    if (m.tag(par_q_) == ptag) par_at_ = par_q_;
  return par_at_ == kNoParent ? m.segment_count() : par_at_;
}

// frugal: ISS-570
std::optional<ParsePlanRef> Resolver::rule_plan_for(const Message& m, std::size_t seg, std::uint32_t field) {
  std::size_t at = 0;
  const ValueRule* r = rule_for(m, seg, field, &at);
  if (!r) return std::nullopt;
  return r->plan_id != 255 ? PlanRoutingTable::builtin().plan(r->plan_id) : ParsePlanRef{&rule_single_[at], 1, 255};
}

// frugal: DES-041
// frugal: REQ-055
ParsePlanRef Resolver::plan_for(const Message& m, std::size_t seg, std::uint32_t field) {
  if (const std::optional<ParsePlanRef> p = rule_plan_for(m, seg, field)) return *p;
  const PlanRoutingTable& rt = PlanRoutingTable::builtin();
  const unsigned v = rt.version_index(m.segment_count() ? m.field(0, 12) : std::string_view(), prof_->default_version_index());   // frugal: ISS-410
  const std::uint32_t tag = m.tag(seg);
  if (tag == segment_tag("OBX") && field == 5) return rt.type_plan(v, m.field(seg, 2));
  return rt.engine_parse_plan(v, tag, field);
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

}  // namespace hl7core
