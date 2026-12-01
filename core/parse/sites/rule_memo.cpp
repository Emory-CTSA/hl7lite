// frugal: ISS-570  Resolver::rule_plan_memo (see recipe.hpp). Its own translation unit: in recipe.cpp the added code reached GCC's
// inline-unit-growth limit and took inlining from Resolver::resolve (the Session's recipe path).
#include <algorithm>
#include <functional>

#include "hl7core/parse/sites/recipe.hpp"

namespace hl7core {

namespace {
// a condition whose answer depends only on its field's text (and the component separator): memoizable
bool text_only(const Cond& c) {
  if (c.type == Cond::Type::term) return c.term.src == Term::Src::text || c.term.src == Term::Src::component;
  for (const Cond& k : c.kids)
    if (!text_only(k)) return false;
  return true;
}
}  // namespace

// frugal: ISS-570
bool Resolver::enable_rule_memo() {
  rkey_refs_.clear();
  rslots_.clear();
  for (const ValueRule& r : prof_->value_rules)
    for (const ValueTest& t : r.tests) {
      if (!text_only(t.when)) {
        rkey_refs_.clear();
        return false;
      }
      const bool seen = std::any_of(rkey_refs_.begin(), rkey_refs_.end(),
                                    [&](const FieldRef& f) { return f.tag == t.field.tag && f.field == t.field.field; });
      if (!seen) rkey_refs_.push_back(t.field);
    }
  rkey_first_.assign(rkey_refs_.size(), kNoParent);
  rslots_.resize(kRuleSlots);
  return true;
}

// frugal: ISS-570
void Resolver::clear_rule_memo() {
  for (RuleSlot& s : rslots_) s.used = false;
}

// frugal: ISS-570
std::optional<ParsePlanRef> Resolver::rule_plan_memo(const Message& m, std::size_t seg, std::uint32_t field) {
  if (rslots_.empty() || cache_msg_ != &m || cache_gen_ != m.generation()) return rule_plan_for(m, seg, field);
  const std::uint32_t tag = m.tag(seg), ptag = parent_segment_tag(tag);
  const std::size_t ns = m.segment_count();
  const auto put32 = [this](std::uint32_t v) { rkey_.append(reinterpret_cast<const char*>(&v), 4); };
  rkey_.clear();
  put32(tag);
  put32(field);
  rkey_.push_back(m.separators().comp);
  for (std::size_t i = 0; i < rkey_refs_.size(); ++i) {
    const FieldRef& fr = rkey_refs_[i];
    std::size_t at;
    if (fr.tag == tag) {
      at = seg;
    } else if (ptag && fr.tag == ptag) {
      at = parent_of(m, seg, ptag);
    } else {
      if (rkey_first_[i] == kNoParent) {
        rkey_first_[i] = ns;
        for (std::size_t k = 0; k < ns; ++k)
          if (m.is_segment(k, fr.tag)) {
            rkey_first_[i] = k;
            break;
          }
      }
      at = rkey_first_[i];
    }
    if (at >= ns) {
      put32(0xFFFFFFFFu);   // no such segment (the test fails): not the same as an empty field
      continue;
    }
    const std::string_view t = m.field(at, fr.field);
    put32(static_cast<std::uint32_t>(t.size()));
    rkey_.append(t);
  }
  const std::uint64_t h = std::hash<std::string_view>{}(rkey_);
  RuleSlot& s = rslots_[(h ^ (h >> 29)) & (kRuleSlots - 1)];
  if (s.used && s.h == h && s.key == rkey_) return s.hit ? std::optional<ParsePlanRef>(s.plan) : std::nullopt;
  const std::optional<ParsePlanRef> r = rule_plan_for(m, seg, field);
  s.used = true, s.h = h, s.key = rkey_, s.hit = r.has_value(), s.plan = r.value_or(ParsePlanRef{});
  return r;
}

}  // namespace hl7core
