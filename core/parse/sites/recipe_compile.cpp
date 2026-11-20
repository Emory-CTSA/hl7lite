#include <cctype>

#include "hl7core/parse/dispatch/engines/registry.hpp"
#include "hl7core/generated/hl7/routing_tables.hpp"
#include "matcher.hpp"
#include "site_loader.hpp"

namespace hl7core::site_impl {

// frugal: ISS-392
bool Loader::regex(std::string_view pat, bool icase, std::uint32_t& id) {
  for (std::size_t i = 0; i < p_.regexes.size(); ++i)
    if (p_.regexes[i]->icase == icase && p_.regexes[i]->source == pat) {
      id = static_cast<std::uint32_t>(i);
      return true;
    }
  auto prog = rx::compile(pat, icase);
  if (!prog) return fail(SiteErr::bad_regex);
  id = static_cast<std::uint32_t>(p_.regexes.size());
  p_.regexes.push_back(std::move(prog));
  return true;
}

bool Loader::field_ref(std::string_view s, FieldRef& out) {
  const auto dot = s.find('.');
  if (dot == std::string_view::npos || dot == 0 || dot > 4) return fail(SiteErr::bad_value);
  std::uint32_t tag = 0;
  for (std::size_t i = 0; i < dot; ++i) {
    const char c = s[i];
    if (!((c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9'))) return fail(SiteErr::bad_value);
    tag |= static_cast<std::uint32_t>(static_cast<unsigned char>(c)) << (8 * i);
  }
  std::uint32_t f;
  if (!parse_uint(s.substr(dot + 1), f) || f == 0 || f > 9999) return fail(SiteErr::bad_value);
  out.tag = tag;
  out.field = f;
  return true;
}

// ---- matchers ------------------------------------------------------------------------------------------------------

bool Loader::matchers(Value spec, std::vector<Matcher>& out, CondInfo* info, bool neg, std::string_view skip_key) {
  if (spec.kind() == Kind::string) {
    Matcher m;
    m.op = Matcher::Op::equals;
    m.text = std::string(spec.as_string());
    out.push_back(std::move(m));
    return true;
  }
  if (!want(spec, Kind::object)) return false;
  bool icase = false;
  if (const Value ic = spec.find("icase")) {
    Seg s(*this, "icase");
    if (!want(ic, Kind::boolean)) return false;
    icase = ic.as_bool();
  }
  bool ok = true;
  std::size_t i = 0;
  const std::size_t before = out.size();
  spec.each_member([&](std::string_view k, Value v) {
    if (!ok) return;
    const std::size_t idx = i++;
    if (k == "icase" || (!skip_key.empty() && k == skip_key)) return;
    const bool known = k == "equals" || k == "starts_with" || k == "ends_with" || k == "contains" || k == "regex" ||
                       k == "one_of" || k == "in_table";
    Seg s(*this, k, idx, known);
    Matcher m;
    m.icase = icase;
    if (k == "equals" || k == "starts_with" || k == "ends_with" || k == "contains") {
      if (!want(v, Kind::string)) {
        ok = false;
        return;
      }
      m.op = k == "equals"        ? Matcher::Op::equals
             : k == "starts_with" ? Matcher::Op::starts_with
             : k == "ends_with"   ? Matcher::Op::ends_with
                                  : Matcher::Op::contains;
      m.text = std::string(v.as_string());
      if (icase)
        for (char& ch : m.text) ch = static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
    } else if (k == "regex") {
      if (!want(v, Kind::string)) {
        ok = false;
        return;
      }
      m.op = Matcher::Op::regex;
      m.text = std::string(v.as_string());
      if (!regex(m.text, icase, m.rx)) {
        ok = false;
        return;
      }
      if (info && !neg) info->groups = static_cast<int>(p_.regexes[m.rx]->groups());  // the last positive regex provides %n
    } else if (k == "one_of") {
      m.op = Matcher::Op::one_of;
      if (!string_list(v, m.list, false)) {
        ok = false;
        return;
      }
      if (icase)
        for (auto& e : m.list)
          for (char& ch : e) ch = static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
    } else if (k == "in_table") {
      if (!want(v, Kind::string)) {
        ok = false;
        return;
      }
      m.op = Matcher::Op::in_table;
      m.table = p_.table_index(v.as_string());
      if (m.table == kNone) {
        ok = fail(SiteErr::unknown_table);
        return;
      }
    } else {
      ok = fail(SiteErr::unknown_key);
      return;
    }
    out.push_back(std::move(m));
  });
  if (!ok) return false;
  if (out.size() == before) return fail(SiteErr::bad_predicate);
  return true;
}

// ---- conditions ----------------------------------------------------------------------------------------------------

bool Loader::term_of(Value spec, const Ctx& c, Term& t, CondInfo& info, bool neg) {
  if (!want(spec, Kind::object)) return false;
  const Value of = spec.find("of");
  if (!of) {
    Seg s(*this, "of");
    return fail(SiteErr::missing_key);
  }
  {
    Seg s(*this, "of");
    if (!want(of, Kind::string)) return false;
    // inside a `when`, $n is bounded by the set's declared maximum and no %n exists yet
    Ctx wc = c;
    wc.groups = -1;
    t.src = Term::Src::expr;
    if (!tmpl(of.as_string(), wc, t.expr)) return false;
  }
  return matchers(spec, t.tests, &info, neg, "of");
}

bool Loader::cond(Value w, const Ctx& c, Cond& out, CondInfo& info, bool neg) {
  if (!want(w, Kind::object)) return false;
  out.type = Cond::Type::and_;
  const RecipeSet* set = c.set == kNone ? nullptr : &p_.recipes[c.set];
  bool ok = true;
  std::size_t i = 0;
  w.each_member([&](std::string_view k, Value v) {
    if (!ok) return;
    const std::size_t idx = i++;
    Seg s(*this, k, idx,
          k == "components" || k == "text" || k == "all" || k == "any" || k == "not" || k == "test" ||
              (k.size() > 1 && k[0] == 'c' && all_digits(k.substr(1))));
    Cond kid;
    if (k == "components") {
      kid.type = Cond::Type::count;
      auto one = [&](Value e) {
        if (!e.is_int() || e.as_int() < 1 || e.as_int() > static_cast<std::int64_t>(kMaxComponents)) {
          ok = fail(e.is_int() ? SiteErr::bad_value : SiteErr::wrong_type);
          return;
        }
        kid.counts.push_back(static_cast<std::uint32_t>(e.as_int()));
        if (!neg) info.count_bound = std::max(info.count_bound, kid.counts.back());
      };
      if (v.is_array()) {
        if (v.size() == 0) ok = fail(SiteErr::bad_value);
        std::size_t j = 0;
        v.each([&](Value e) {
          if (!ok) return;
          Seg s2(*this, j++);
          one(e);
        });
      } else {
        one(v);
      }
    } else if (k == "all" || k == "any") {
      if (!want(v, Kind::array)) {
        ok = false;
        return;
      }
      kid.type = k == "all" ? Cond::Type::and_ : Cond::Type::or_;
      if (v.size() == 0) {
        ok = fail(SiteErr::bad_predicate);
        return;
      }
      std::size_t j = 0;
      v.each([&](Value e) {
        if (!ok) return;
        Seg s2(*this, j++);
        Cond sub;
        if (!cond(e, c, sub, info, neg)) {
          ok = false;
          return;
        }
        kid.kids.push_back(std::move(sub));
      });
    } else if (k == "not") {
      kid.type = Cond::Type::not_;
      Cond sub;
      if (!cond(v, c, sub, info, true)) {
        ok = false;
        return;
      }
      kid.kids.push_back(std::move(sub));
    } else if (k == "test") {
      // one `of` object, or an array of them (all must hold)
      Cond all;
      all.type = Cond::Type::and_;
      auto one = [&](Value e) {
        Cond leaf;
        leaf.type = Cond::Type::term;
        if (!term_of(e, c, leaf.term, info, neg)) return false;
        all.kids.push_back(std::move(leaf));
        return true;
      };
      if (v.is_array()) {
        if (v.size() == 0) {
          ok = fail(SiteErr::bad_predicate);
          return;
        }
        std::size_t j = 0;
        v.each([&](Value e) {
          if (!ok) return;
          Seg s2(*this, j++);
          if (!one(e)) ok = false;
        });
      } else if (!one(v)) {
        ok = false;
      }
      kid = std::move(all);
    } else {
      kid.type = Cond::Type::term;
      Term& t = kid.term;
      if (k == "text") {
        t.src = Term::Src::text;
      } else if (k.size() > 1 && k[0] == 'c' && all_digits(k.substr(1))) {
        std::uint32_t n;
        if (!parse_uint(k.substr(1), n) || n < 1 || n > kMaxComponents) {
          ok = fail(SiteErr::bad_predicate);
          return;
        }
        t.src = Term::Src::component;
        t.index = n;
      } else {
        const std::uint32_t o = set ? set->output_index(k) : kNone;
        if (o == kNone || !c.readable) {
          ok = fail(SiteErr::undefined_output);
          return;
        }
        t.src = Term::Src::output;
        t.index = o;
      }
      if (!matchers(v, t.tests, &info, neg, {})) {
        ok = false;
        return;
      }
    }
    if (ok) out.kids.push_back(std::move(kid));
  });
  return ok;
}

// ---- templates -----------------------------------------------------------------------------------------------------

// Parses literal text with $n, {name} and %n. With pipe_ends a single '|' stops the head (used = its position);
// "||" is a literal pipe. Doubled $$, {{, }}, %% are literal.
bool Loader::head(std::string_view s, const Ctx& c, std::vector<Part>& out, bool pipe_ends, std::size_t& used) {
  std::string lit;
  auto flush = [&] {
    if (!lit.empty()) {
      Part p;
      p.kind = Part::Kind::literal;
      p.text = std::move(lit);
      out.push_back(std::move(p));
      lit.clear();
    }
  };
  const RecipeSet* set = c.set == kNone ? nullptr : &p_.recipes[c.set];
  std::size_t i = 0;
  for (; i < s.size(); ++i) {
    const char ch = s[i];
    const char nx = i + 1 < s.size() ? s[i + 1] : '\0';
    if (ch == '|' && pipe_ends) {
      if (nx == '|') {
        lit += '|';
        ++i;
        continue;
      }
      break;
    }
    if (ch == '$') {
      if (nx == '$') {
        lit += '$';
        ++i;
        continue;
      }
      std::size_t j = i + 1;
      while (j < s.size() && s[j] >= '0' && s[j] <= '9') ++j;
      std::uint32_t n;
      if (j == i + 1 || !parse_uint(s.substr(i + 1, j - i - 1), n)) return fail(SiteErr::bad_template);
      if (n > c.comp_bound) return fail(SiteErr::component_range);
      flush();
      Part p;
      p.kind = Part::Kind::component;
      p.n = n;
      out.push_back(std::move(p));
      i = j - 1;
    } else if (ch == '{') {
      if (nx == '{') {
        lit += '{';
        ++i;
        continue;
      }
      const auto close = s.find('}', i);
      if (close == std::string_view::npos) return fail(SiteErr::bad_template);
      const std::string_view name = s.substr(i + 1, close - i - 1);
      if (!is_ident(name)) return fail(SiteErr::bad_template);
      const std::uint32_t o = set ? set->output_index(name) : kNone;
      if (o == kNone || o >= c.avail.size() || !c.avail[o]) return fail(SiteErr::undefined_output);
      flush();
      Part p;
      p.kind = Part::Kind::output;
      p.n = o;
      out.push_back(std::move(p));
      i = close;
    } else if (ch == '}') {
      if (nx != '}') return fail(SiteErr::bad_template);
      lit += '}';
      ++i;
    } else if (ch == '%') {
      if (nx == '%') {
        lit += '%';
        ++i;
        continue;
      }
      if (nx < '0' || nx > '9') return fail(SiteErr::bad_template);
      if (c.groups < 0 || nx - '0' > c.groups) return fail(SiteErr::bad_capture);
      flush();
      Part p;
      p.kind = Part::Kind::capture;
      p.n = static_cast<std::uint32_t>(nx - '0');
      out.push_back(std::move(p));
      ++i;
    } else {
      lit += ch;
    }
  }
  flush();
  used = i;
  return true;
}

namespace {
struct Arg {
  std::string text;
  bool quoted = false;
};

// "name(arg, 'arg')" -> name and args. Quoted args: \\ -> \, \' -> ', any other backslash pair is kept verbatim.
bool split_call(std::string_view seg, std::string_view& name, std::vector<Arg>& args, bool& ok) {
  ok = true;
  seg = trim(seg);
  const auto open = seg.find('(');
  if (open == std::string_view::npos) {
    name = seg;
    return true;
  }
  name = trim(seg.substr(0, open));
  if (seg.back() != ')') {
    ok = false;
    return true;
  }
  std::string_view body = seg.substr(open + 1, seg.size() - open - 2);
  std::size_t i = 0;
  bool first = true;
  for (;;) {
    while (i < body.size() && (body[i] == ' ' || body[i] == '\t')) ++i;
    if (i >= body.size() && first) break;  // "name()"
    first = false;
    Arg a;
    if (i < body.size() && body[i] == '\'') {
      a.quoted = true;
      ++i;
      bool closed = false;
      while (i < body.size()) {
        const char ch = body[i];
        if (ch == '\\' && i + 1 < body.size() && (body[i + 1] == '\\' || body[i + 1] == '\'')) {
          a.text += body[i + 1];
          i += 2;
        } else if (ch == '\'') {
          ++i;
          closed = true;
          break;
        } else {
          a.text += ch;
          ++i;
        }
      }
      if (!closed) {
        ok = false;
        return true;
      }
      while (i < body.size() && (body[i] == ' ' || body[i] == '\t')) ++i;
    } else {
      const std::size_t b = i;
      while (i < body.size() && body[i] != ',') ++i;
      a.text = std::string(trim(body.substr(b, i - b)));
    }
    args.push_back(std::move(a));
    if (i >= body.size()) break;
    if (body[i] != ',') {
      ok = false;
      return true;
    }
    ++i;
  }
  return true;
}
}  // namespace

bool Loader::step(std::string_view seg, const Ctx& c, Step& s) {
  std::string_view name;
  std::vector<Arg> args;
  bool ok;
  split_call(seg, name, args, ok);
  if (!ok) return fail(SiteErr::bad_template);
  auto arity = [&](std::size_t lo, std::size_t hi) {
    return args.size() >= lo && args.size() <= hi ? true : fail(SiteErr::bad_template);
  };
  auto arg_head = [&](const Arg& a, std::vector<Part>& dst) {
    std::size_t used;
    return head(a.text, c, dst, false, used);
  };
  // the fixed vocabulary (R7): take_before, regex_rewrite, table_lookup, recipe; any other name is unknown_transform
  using Op = Step::Op;
  if (name == "regex_rewrite") {
    s.op = Op::regex_rewrite;
    if (!arity(2, 2)) return false;
    if (!regex(args[0].text, false, s.rx)) return false;
    s.text = args[1].text;
    s.fmt = std::make_shared<const rx::Format>(rx::parse_format(s.text));
    return true;
  }
  if (name == "take_before") {
    s.op = Op::take_before;
    if (!arity(1, 1)) return false;
    if (args[0].text.empty()) return fail(SiteErr::bad_value);
    s.text = args[0].text;
    return true;
  }
  if (name == "table_lookup") {
    s.op = Op::table_lookup;
    if (!arity(1, 3)) return false;
    s.ref = p_.table_index(args[0].text);
    if (s.ref == kNone) return fail(SiteErr::unknown_table);
    s.has_default = true;
    if (args.size() > 1 && !arg_head(args[1], s.arg)) return false;
    if (args.size() > 2) {
      std::uint32_t col;
      if (args[2].quoted || !parse_uint(args[2].text, col)) return fail(SiteErr::bad_template);
      if (col > 1000) return fail(SiteErr::bad_value);
      s.n = col;
    }
    return true;
  }
  if (name == "recipe") {
    s.op = Op::recipe;
    if (!arity(2, 3)) return false;
    s.ref = p_.recipe_index(args[0].text);
    if (s.ref == kNone) return fail(SiteErr::unknown_recipe);
    s.out = p_.recipes[s.ref].output_index(args[1].text);
    if (s.out == kNone) return fail(SiteErr::undefined_output);
    if (args.size() > 2) {
      s.has_default = true;
      if (!arg_head(args[2], s.arg)) return false;
    }
    if (c.set != kNone) {
      auto& calls = p_.recipes[c.set].calls;
      if (std::find(calls.begin(), calls.end(), s.ref) == calls.end()) calls.push_back(s.ref);
    }
    return true;
  }
  return fail(SiteErr::unknown_transform);
}

bool Loader::steps(std::string_view s, const Ctx& c, std::vector<Step>& out) {
  // split at '|' outside single quotes
  std::size_t b = 0;
  bool q = false;
  for (std::size_t i = 0; i <= s.size(); ++i) {
    if (i < s.size()) {
      const char ch = s[i];
      if (ch == '\\' && q && i + 1 < s.size()) {
        ++i;
        continue;
      }
      if (ch == '\'') q = !q;
      if (ch != '|' || q) continue;
    } else if (q) {
      return fail(SiteErr::bad_template);
    }
    const std::string_view seg = trim(s.substr(b, i - b));
    if (seg.empty()) return fail(SiteErr::bad_template);
    Step st;
    if (!step(seg, c, st)) return false;
    out.push_back(std::move(st));
    b = i + 1;
  }
  return true;
}

// frugal: DES-021
bool Loader::tmpl(std::string_view src, const Ctx& c, Template& out) {
  std::size_t used = 0;
  if (!head(src, c, out.head, true, used)) return false;
  if (used >= src.size()) return true;
  // blanks before the '|' that starts the transforms are not part of the head
  if (!out.head.empty() && out.head.back().kind == Part::Kind::literal) {
    std::string& t = out.head.back().text;
    while (!t.empty() && (t.back() == ' ' || t.back() == '\t')) t.pop_back();
    if (t.empty()) out.head.pop_back();
  }
  return steps(src.substr(used + 1), c, out.steps);
}

bool Loader::assigns(Value obj, std::uint32_t set, const Ctx& base, std::vector<Assign>& out, bool progressive) {
  if (!want(obj, Kind::object)) return false;
  Ctx c = base;
  const RecipeSet& rs = p_.recipes[set];
  std::size_t i = 0;
  bool ok = true;
  obj.each_member([&](std::string_view k, Value v) {
    if (!ok) return;
    Seg s(*this, i++, true);
    const std::uint32_t o = rs.output_index(k);
    if (o == kNone) {
      ok = fail(SiteErr::undefined_output);
      return;
    }
    if (!want(v, Kind::string)) {
      ok = false;
      return;
    }
    Assign a;
    a.out = o;
    if (!tmpl(v.as_string(), c, a.value)) {
      ok = false;
      return;
    }
    if (progressive) c.avail[o] = 1;
    out.push_back(std::move(a));
  });
  return ok;
}

bool Loader::then_list(Value v, std::uint32_t set, std::vector<ThenStep>& out) {
  if (!want(v, Kind::array)) return false;
  std::size_t i = 0;
  bool ok = true;
  v.each([&](Value e) {
    if (!ok) return;
    Seg s(*this, i++);
    if (!want(e, Kind::object) || !check_keys(e, {"when", "set", "note"})) {
      ok = false;
      return;
    }
    const RecipeSet& rs = p_.recipes[set];
    Ctx c;
    c.set = set;
    c.readable = true;
    c.avail.assign(rs.outputs.size(), 1);
    c.comp_bound = rs.max_components;
    ThenStep t;
    CondInfo info;
    if (const Value w = e.find("when")) {
      Seg sw(*this, "when");
      if (!cond(w, c, t.when, info, false)) {
        ok = false;
        return;
      }
    }
    c.groups = info.groups;
    const Value set_v = e.find("set");
    Seg ss(*this, "set");
    if (!set_v) {
      ok = fail(SiteErr::missing_key);
      return;
    }
    if (!assigns(set_v, set, c, t.set, false)) {
      ok = false;
      return;
    }
    if (t.set.empty()) {
      ok = fail(SiteErr::bad_value);
      return;
    }
    out.push_back(std::move(t));
  });
  return ok;
}

bool Loader::rule(Value r, std::uint32_t set, std::size_t k, std::vector<Value>& whens) {
  if (!want(r, Kind::object) || !check_keys(r, {"id", "when", "take", "then", "fail", "note"})) return false;
  RecipeSet& rs = p_.recipes[set];
  Rule out;
  if (!req_string(r, "id", out.id)) return false;
  for (std::size_t j = 0; j < k; ++j)
    if (rs.rules[j].id == out.id) {
      Seg s(*this, "id");
      return fail(SiteErr::duplicate_id);
    }
  Ctx c;
  c.set = set;
  c.readable = false;
  c.avail.assign(rs.outputs.size(), 0);
  c.comp_bound = rs.max_components;
  CondInfo info;
  const Value w = r.find("when");
  if (w) {
    Seg s(*this, "when");
    if (!cond(w, c, out.when, info, false)) return false;
  }
  for (std::size_t j = 0; j < whens.size(); ++j) {
    const Value a = whens[j];
    const bool same = (!a && !w) || (!a && w.is_object() && w.size() == 0) || (!w && a.is_object() && a.size() == 0) ||
                      (a && w && json::equal(a, w));
    if (same) return fail(SiteErr::shadowed_rule);
  }
  whens.push_back(w);
  if (const Value f = r.find("fail")) {
    Seg s(*this, "fail");
    if (!want(f, Kind::boolean)) return false;
    out.fail = f.as_bool();
  }
  const Value take = r.find("take"), then = r.find("then");
  if (out.fail && (take || then)) return fail(SiteErr::bad_value);
  if (!out.fail && !take) return fail(SiteErr::bad_value);
  c.comp_bound = info.count_bound ? info.count_bound : rs.max_components;
  c.groups = info.groups;
  if (take) {
    Seg s(*this, "take");
    if (!assigns(take, set, c, out.take, true)) return false;
  }
  if (then) {
    Seg s(*this, "then");
    if (!then_list(then, set, out.then)) return false;
  }
  rs.rules.push_back(std::move(out));
  return true;
}

}  // namespace hl7core::site_impl
