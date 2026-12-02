// frugal: ISS-570  Resolver::rule_for (value_rules) in its own translation unit: grown in recipe.cpp (the per-test text answers) it
// took inlining from Resolver::resolve, the Session's recipe path (+0.1..0.3% instructions on the Session rows, 2026-12-02).
#include "hl7core/parse/sites/recipe.hpp"

namespace hl7core {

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
      const std::string_view txt = m.field(at, t.field.field);
      const char sep = m.separators().comp;
      if (ttext_[slot]) {   // frugal: ISS-570  a text-only test: its last text's answer (OBX-2 types and OBR-4 codes repeat)
        TextAnswer& ta = tanswer_[slot];
        if (ta.res && ta.sep == sep && ta.text == txt) {
          all = ta.res == 1;
        } else {
          split(f, txt, sep);
          all = f.ncomp <= kMaxComponents && eval(t.when, f, false);
          ta.text.assign(txt), ta.sep = sep, ta.res = all ? 1 : 2;
        }
      } else {
        split(f, txt, sep);
        all = f.ncomp <= kMaxComponents && eval(t.when, f, false);
      }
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

}  // namespace hl7core
