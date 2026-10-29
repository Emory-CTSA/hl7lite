#include "hl7core/profile.hpp"

#include <algorithm>
#include <cctype>
#include <initializer_list>
#include <string>

#include "hl7core/batch.hpp"
#include "hl7core/engine.hpp"
#include "hl7core/generated/routing_tables.hpp"
#include "hl7core/json.hpp"
#include "hl7core/router.hpp"

namespace hl7core {

// frugal: REQ-036
const char* profile_err_name(ProfileErr e) {
  switch (e) {
    case ProfileErr::ok: return "ok";
    case ProfileErr::json_syntax: return "json_syntax";
    case ProfileErr::wrong_type: return "wrong_type";
    case ProfileErr::missing_key: return "missing_key";
    case ProfileErr::unknown_key: return "unknown_key";
    case ProfileErr::bad_format: return "bad_format";
    case ProfileErr::bad_value: return "bad_value";
    case ProfileErr::reserved_name: return "reserved_name";
    case ProfileErr::unknown_table: return "unknown_table";
    case ProfileErr::unknown_recipe: return "unknown_recipe";
    case ProfileErr::duplicate_id: return "duplicate_id";
    case ProfileErr::shadowed_rule: return "shadowed_rule";
    case ProfileErr::bad_regex: return "bad_regex";
    case ProfileErr::unknown_transform: return "unknown_transform";
    case ProfileErr::unknown_hook: return "unknown_hook";
    case ProfileErr::undefined_output: return "undefined_output";
    case ProfileErr::component_range: return "component_range";
    case ProfileErr::bad_capture: return "bad_capture";
    case ProfileErr::bad_template: return "bad_template";
    case ProfileErr::bad_predicate: return "bad_predicate";
    case ProfileErr::recipe_cycle: return "recipe_cycle";
    case ProfileErr::coding_missing: return "coding_missing";
    case ProfileErr::coding_hash_mismatch: return "coding_hash_mismatch";
    case ProfileErr::coding_version_mismatch: return "coding_version_mismatch";
  }
  return "unknown";
}

const std::vector<std::string>* Table::find(std::string_view key) const {
  auto it = std::lower_bound(rows.begin(), rows.end(), key,
                             [](const auto& r, std::string_view k) { return std::string_view(r.first) < k; });
  return it != rows.end() && it->first == key ? &it->second : nullptr;
}

std::uint32_t Profile::table_index(std::string_view n) const {
  for (std::size_t i = 0; i < tables.size(); ++i)
    if (tables[i].name == n) return static_cast<std::uint32_t>(i);
  return kNone;
}
std::uint32_t Profile::recipe_index(std::string_view n) const {
  for (std::size_t i = 0; i < recipes.size(); ++i)
    if (recipes[i].name == n) return static_cast<std::uint32_t>(i);
  return kNone;
}
const Table* Profile::table(std::string_view n) const {
  const auto i = table_index(n);
  return i == kNone ? nullptr : &tables[i];
}
const RecipeSet* Profile::recipe(std::string_view n) const {
  const auto i = recipe_index(n);
  return i == kNone ? nullptr : &recipes[i];
}
const KindSpec* Profile::kind(std::string_view n) const {
  for (const auto& k : kinds)
    if (k.name == n) return &k;
  return nullptr;
}
std::uint32_t Profile::max_call_depth() const {
  std::uint32_t d = 0;
  for (const auto& r : recipes) d = std::max(d, r.call_depth);
  return d;
}

// frugal: REQ-019
// frugal: DES-021
bool regex_in_subset(std::string_view p) {
  bool in_class = false;
  for (std::size_t i = 0; i < p.size(); ++i) {
    const char c = p[i];
    if (c == '\\') {
      if (i + 1 >= p.size()) return false;
      const char d = p[i + 1];
      if (!in_class && ((d >= '1' && d <= '9') || d == 'k')) return false;  // backreference
      ++i;
      continue;
    }
    if (in_class) {
      if (c == ']') in_class = false;
      continue;
    }
    if (c == '[') {
      in_class = true;
    } else if (c == '(' && i + 1 < p.size() && p[i + 1] == '?') {
      if (i + 2 >= p.size() || p[i + 2] != ':') return false;  // lookaround, named group, inline flags
    }
  }
  return true;
}

using json::Kind;
using json::Value;

namespace {

bool is_ident(std::string_view s) {
  if (s.empty()) return false;
  for (std::size_t i = 0; i < s.size(); ++i) {
    const char c = s[i];
    const bool alpha = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_';
    if (!(alpha || (i > 0 && c >= '0' && c <= '9'))) return false;
  }
  return true;
}

bool all_digits(std::string_view s) {
  if (s.empty()) return false;
  for (char c : s)
    if (c < '0' || c > '9') return false;
  return true;
}

bool reserved_output_name(std::string_view n) {
  return n == "components" || n == "text" || n == "all" || n == "any" || n == "not" || n == "test" || n == "of" ||
         (n.size() > 1 && n[0] == 'c' && all_digits(n.substr(1)));
}

std::string_view trim(std::string_view s) {
  while (!s.empty() && (s.front() == ' ' || s.front() == '\t')) s.remove_prefix(1);
  while (!s.empty() && (s.back() == ' ' || s.back() == '\t')) s.remove_suffix(1);
  return s;
}

bool parse_uint(std::string_view s, std::uint32_t& out) {
  if (!all_digits(s) || s.size() > 9) return false;
  std::uint32_t v = 0;
  for (char c : s) v = v * 10 + static_cast<std::uint32_t>(c - '0');
  out = v;
  return true;
}

struct Ctx {
  std::uint32_t set = kNone;  // recipe set being compiled (kNone: dispatch and vendor conditions)
  bool readable = false;      // `when` may test outputs (then and post only)
  std::vector<char> avail;    // per output: may be read by {name}
  std::uint32_t comp_bound = kMaxComponents;
  int groups = -1;            // regex groups the rule's `when` provides for %n (-1: no regex)
};

struct CondInfo {
  int groups = -1;                // groups of the last positive regex predicate in document order (-1: none)
  std::uint32_t count_bound = 0;  // largest positive `components` value
};

// Walks the parsed JSON once and fills the Profile; the first defect stops it (REQ-019).
// frugal: DES-020
// frugal: REQ-019
class Loader {
 public:
  Loader(const LoadOptions& o, Profile& p) : opt_(o), p_(p) {}

  bool run(Value root);
  ProfileError take_error() { return std::move(err_); }

 private:
  struct Seg {
    Loader& l;
    std::size_t n;
    Seg(Loader& ld, std::string_view word) : l(ld), n(ld.path_.size()) {
      l.path_ += '/';
      l.path_ += word;
    }
    Seg(Loader& ld, std::size_t i, bool member = false) : l(ld), n(ld.path_.size()) {
      l.path_ += '/';
      if (member) l.path_ += '[';
      l.path_ += std::to_string(i);
      if (member) l.path_ += ']';
    }
    // A schema keyword when fixed, else (an author-chosen name) its member index.
    Seg(Loader& ld, std::string_view word, std::size_t i, bool fixed) : l(ld), n(ld.path_.size()) {
      l.path_ += '/';
      if (fixed) {
        l.path_ += word;
      } else {
        l.path_ += '[';
        l.path_ += std::to_string(i);
        l.path_ += ']';
      }
    }
    ~Seg() { l.path_.resize(n); }
    Seg(const Seg&) = delete;
    Seg& operator=(const Seg&) = delete;
  };

  // Records the code and the current path only; a path segment is a schema word or an index, never profile text.
  // frugal: REQ-036
  bool fail(ProfileErr c) {
    if (err_.code == ProfileErr::ok) {
      err_.code = c;
      err_.path = path_;
    }
    return false;
  }

  // ---- generic readers
  bool want(Value v, Kind k, const char* what_unused = nullptr) {
    (void)what_unused;
    return v.kind() == k ? true : fail(ProfileErr::wrong_type);
  }
  bool check_keys(Value obj, std::initializer_list<std::string_view> allowed) {
    std::size_t i = 0;
    bool ok = true;
    obj.each_member([&](std::string_view k, Value) {
      if (ok && std::find(allowed.begin(), allowed.end(), k) == allowed.end()) {
        Seg s(*this, i, true);
        ok = fail(ProfileErr::unknown_key);
      }
      ++i;
    });
    return ok;
  }
  // Optional string member. Returns false only on an error.
  bool opt_string(Value obj, std::string_view key, std::string& out, bool& present, bool nonempty = true) {
    present = false;
    const Value v = obj.find(key);
    if (!v) return true;
    Seg s(*this, key);
    if (!want(v, Kind::string)) return false;
    if (nonempty && v.as_string().empty()) return fail(ProfileErr::bad_value);
    out = std::string(v.as_string());
    present = true;
    return true;
  }
  bool req_string(Value obj, std::string_view key, std::string& out, bool nonempty = true) {
    bool present;
    if (!opt_string(obj, key, out, present, nonempty)) return false;
    if (!present) {
      Seg s(*this, key);
      return fail(ProfileErr::missing_key);
    }
    return true;
  }
  bool string_list(Value v, std::vector<std::string>& out, bool nonempty = true) {
    if (!want(v, Kind::array)) return false;
    std::size_t i = 0;
    bool ok = true;
    v.each([&](Value e) {
      if (!ok) return;
      Seg s(*this, i++);
      if (!want(e, Kind::string)) {
        ok = false;
        return;
      }
      if (nonempty && e.as_string().empty()) {
        ok = fail(ProfileErr::bad_value);
        return;
      }
      out.emplace_back(e.as_string());
    });
    return ok;
  }

  // ---- sections
  bool tz(Value v);
  bool options(Value v);
  bool tables(Value v);
  bool recipe_headers(Value v);
  bool recipe_bodies(Value v);
  bool vendors(Value v);
  bool dispatch(Value v);
  bool kinds(Value v);
  bool value_rules(Value v);
  bool examples(Value v);
  bool coding(Value v);
  bool check_hook(std::string_view name);
  bool cycles();

  // ---- recipe pieces
  bool regex(std::string_view pat, bool icase, std::regex& re);
  bool matchers(Value spec, std::vector<Matcher>& out, CondInfo* info, bool neg, std::string_view skip_key);
  bool cond(Value w, const Ctx& c, Cond& out, CondInfo& info, bool neg);
  bool term_of(Value spec, const Ctx& c, Term& t, CondInfo& info, bool neg);
  bool tmpl(std::string_view src, const Ctx& c, Template& out);
  bool head(std::string_view s, const Ctx& c, std::vector<Part>& out, bool pipe_ends, std::size_t& used);
  bool steps(std::string_view s, const Ctx& c, std::vector<Step>& out);
  bool step(std::string_view seg, const Ctx& c, Step& out);
  bool assigns(Value obj, std::uint32_t set, const Ctx& base, std::vector<Assign>& out, bool progressive);
  bool then_list(Value v, std::uint32_t set, std::vector<ThenStep>& out);
  bool rule(Value r, std::uint32_t set, std::size_t k, std::vector<Value>& whens);
  bool field_ref(std::string_view s, FieldRef& out);

  const LoadOptions& opt_;
  Profile& p_;
  std::string path_;
  ProfileError err_;
};

bool Loader::check_hook(std::string_view name) {
  if (std::find(opt_.known_hooks.begin(), opt_.known_hooks.end(), name) == opt_.known_hooks.end())
    return fail(ProfileErr::unknown_hook);
  return true;
}

bool Loader::regex(std::string_view pat, bool icase, std::regex& re) {
  if (!regex_in_subset(pat)) return fail(ProfileErr::bad_regex);
  try {
    auto flags = std::regex::ECMAScript;
    if (icase) flags |= std::regex::icase;
    re.assign(pat.data(), pat.size(), flags);
  } catch (const std::regex_error&) {
    return fail(ProfileErr::bad_regex);
  }
  return true;
}

bool Loader::field_ref(std::string_view s, FieldRef& out) {
  const auto dot = s.find('.');
  if (dot == std::string_view::npos || dot == 0 || dot > 4) return fail(ProfileErr::bad_value);
  std::uint32_t tag = 0;
  for (std::size_t i = 0; i < dot; ++i) {
    const char c = s[i];
    if (!((c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9'))) return fail(ProfileErr::bad_value);
    tag |= static_cast<std::uint32_t>(static_cast<unsigned char>(c)) << (8 * i);
  }
  std::uint32_t f;
  if (!parse_uint(s.substr(dot + 1), f) || f == 0 || f > 9999) return fail(ProfileErr::bad_value);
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
      if (!regex(m.text, icase, m.re)) {
        ok = false;
        return;
      }
      if (info && !neg) info->groups = static_cast<int>(m.re.mark_count());  // the last positive regex provides %n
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
        ok = fail(ProfileErr::unknown_table);
        return;
      }
    } else {
      ok = fail(ProfileErr::unknown_key);
      return;
    }
    out.push_back(std::move(m));
  });
  if (!ok) return false;
  if (out.size() == before) return fail(ProfileErr::bad_predicate);
  return true;
}

// ---- conditions ----------------------------------------------------------------------------------------------------

bool Loader::term_of(Value spec, const Ctx& c, Term& t, CondInfo& info, bool neg) {
  if (!want(spec, Kind::object)) return false;
  const Value of = spec.find("of");
  if (!of) {
    Seg s(*this, "of");
    return fail(ProfileErr::missing_key);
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
          ok = fail(e.is_int() ? ProfileErr::bad_value : ProfileErr::wrong_type);
          return;
        }
        kid.counts.push_back(static_cast<std::uint32_t>(e.as_int()));
        if (!neg) info.count_bound = std::max(info.count_bound, kid.counts.back());
      };
      if (v.is_array()) {
        if (v.size() == 0) ok = fail(ProfileErr::bad_value);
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
        ok = fail(ProfileErr::bad_predicate);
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
          ok = fail(ProfileErr::bad_predicate);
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
          ok = fail(ProfileErr::bad_predicate);
          return;
        }
        t.src = Term::Src::component;
        t.index = n;
      } else {
        const std::uint32_t o = set ? set->output_index(k) : kNone;
        if (o == kNone || !c.readable) {
          ok = fail(ProfileErr::undefined_output);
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
      if (j == i + 1 || !parse_uint(s.substr(i + 1, j - i - 1), n)) return fail(ProfileErr::bad_template);
      if (n > c.comp_bound) return fail(ProfileErr::component_range);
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
      if (close == std::string_view::npos) return fail(ProfileErr::bad_template);
      const std::string_view name = s.substr(i + 1, close - i - 1);
      if (!is_ident(name)) return fail(ProfileErr::bad_template);
      const std::uint32_t o = set ? set->output_index(name) : kNone;
      if (o == kNone || o >= c.avail.size() || !c.avail[o]) return fail(ProfileErr::undefined_output);
      flush();
      Part p;
      p.kind = Part::Kind::output;
      p.n = o;
      out.push_back(std::move(p));
      i = close;
    } else if (ch == '}') {
      if (nx != '}') return fail(ProfileErr::bad_template);
      lit += '}';
      ++i;
    } else if (ch == '%') {
      if (nx == '%') {
        lit += '%';
        ++i;
        continue;
      }
      if (nx < '0' || nx > '9') return fail(ProfileErr::bad_template);
      if (c.groups < 0 || nx - '0' > c.groups) return fail(ProfileErr::bad_capture);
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
  if (!ok) return fail(ProfileErr::bad_template);
  auto arity = [&](std::size_t lo, std::size_t hi) {
    return args.size() >= lo && args.size() <= hi ? true : fail(ProfileErr::bad_template);
  };
  auto arg_head = [&](const Arg& a, std::vector<Part>& dst) {
    std::size_t used;
    return head(a.text, c, dst, false, used);
  };
  auto width = [&](const Arg& a) {
    std::uint32_t w;
    if (a.quoted || !parse_uint(a.text, w)) return fail(ProfileErr::bad_template);
    if (w < 1 || w > 256) return fail(ProfileErr::bad_value);
    s.n = w;
    return true;
  };
  using Op = Step::Op;
  if (name == "trim" || name == "upper" || name == "lower") {
    s.op = name == "trim" ? Op::trim : name == "upper" ? Op::upper : Op::lower;
    return arity(0, 0);
  }
  if (name == "prefix" || name == "suffix") {
    s.op = name == "prefix" ? Op::prefix : Op::suffix;
    return arity(1, 1) && arg_head(args[0], s.arg);
  }
  if (name == "replace") {
    s.op = Op::replace;
    if (!arity(2, 2)) return false;
    if (args[0].text.empty()) return fail(ProfileErr::bad_value);
    s.a = args[0].text;
    s.b = args[1].text;
    return true;
  }
  if (name == "regex_rewrite") {
    s.op = Op::regex_rewrite;
    if (!arity(2, 2)) return false;
    if (!regex(args[0].text, false, s.re)) return false;
    s.b = args[1].text;
    return true;
  }
  if (name == "zero_pad" || name == "int_pad") {
    s.op = name == "zero_pad" ? Op::zero_pad : Op::int_pad;
    return arity(1, 1) && width(args[0]);
  }
  if (name == "take_before" || name == "take_after") {
    s.op = name == "take_before" ? Op::take_before : Op::take_after;
    if (!arity(1, 1)) return false;
    if (args[0].text.empty()) return fail(ProfileErr::bad_value);
    s.a = args[0].text;
    return true;
  }
  if (name == "table_lookup") {
    s.op = Op::table_lookup;
    if (!arity(1, 3)) return false;
    s.ref = p_.table_index(args[0].text);
    if (s.ref == kNone) return fail(ProfileErr::unknown_table);
    s.has_default = true;
    if (args.size() > 1 && !arg_head(args[1], s.arg)) return false;
    if (args.size() > 2) {
      std::uint32_t col;
      if (args[2].quoted || !parse_uint(args[2].text, col)) return fail(ProfileErr::bad_template);
      if (col > 1000) return fail(ProfileErr::bad_value);
      s.n = col;
    }
    return true;
  }
  if (name == "recipe") {
    s.op = Op::recipe;
    if (!arity(2, 3)) return false;
    s.ref = p_.recipe_index(args[0].text);
    if (s.ref == kNone) return fail(ProfileErr::unknown_recipe);
    s.out = p_.recipes[s.ref].output_index(args[1].text);
    if (s.out == kNone) return fail(ProfileErr::undefined_output);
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
  return fail(ProfileErr::unknown_transform);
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
      return fail(ProfileErr::bad_template);
    }
    const std::string_view seg = trim(s.substr(b, i - b));
    if (seg.empty()) return fail(ProfileErr::bad_template);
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
      ok = fail(ProfileErr::undefined_output);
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
      ok = fail(ProfileErr::missing_key);
      return;
    }
    if (!assigns(set_v, set, c, t.set, false)) {
      ok = false;
      return;
    }
    if (t.set.empty()) {
      ok = fail(ProfileErr::bad_value);
      return;
    }
    out.push_back(std::move(t));
  });
  return ok;
}

bool Loader::rule(Value r, std::uint32_t set, std::size_t k, std::vector<Value>& whens) {
  if (!want(r, Kind::object) || !check_keys(r, {"id", "when", "take", "then", "hook", "fail", "note"})) return false;
  RecipeSet& rs = p_.recipes[set];
  Rule out;
  if (!req_string(r, "id", out.id)) return false;
  for (std::size_t j = 0; j < k; ++j)
    if (rs.rules[j].id == out.id) {
      Seg s(*this, "id");
      return fail(ProfileErr::duplicate_id);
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
    if (same) return fail(ProfileErr::shadowed_rule);
  }
  whens.push_back(w);
  if (const Value f = r.find("fail")) {
    Seg s(*this, "fail");
    if (!want(f, Kind::boolean)) return false;
    out.fail = f.as_bool();
  }
  const Value take = r.find("take"), hook = r.find("hook"), then = r.find("then");
  if (out.fail && (take || hook || then)) return fail(ProfileErr::bad_value);
  if (!out.fail && !take && !hook) return fail(ProfileErr::bad_value);
  c.comp_bound = info.count_bound ? info.count_bound : rs.max_components;
  c.groups = info.groups;
  if (take) {
    Seg s(*this, "take");
    if (!assigns(take, set, c, out.take, true)) return false;
  }
  if (hook) {
    Seg s(*this, "hook");
    if (!want(hook, Kind::string)) return false;
    if (hook.as_string().empty()) return fail(ProfileErr::bad_value);
    out.hook = std::string(hook.as_string());
    if (!check_hook(out.hook)) return false;
  }
  if (then) {
    Seg s(*this, "then");
    if (!then_list(then, set, out.then)) return false;
  }
  rs.rules.push_back(std::move(out));
  return true;
}

// ---- sections ------------------------------------------------------------------------------------------------------

// frugal: ISS-146
bool Loader::options(Value v) {
  if (!want(v, Kind::object) || !check_keys(v, {"error_text_max_bytes"})) return false;
  if (const Value m = v.find("error_text_max_bytes")) {
    Seg s(*this, "error_text_max_bytes");
    if (!m.is_int()) return fail(ProfileErr::wrong_type);
    if (m.as_int() < 0 || m.as_int() > 0x7fffffff) return fail(ProfileErr::bad_value);
    p_.error_text_max_bytes = m.as_int();
  }
  return true;
}

bool Loader::tz(Value v) {
  if (!want(v, Kind::object) || !check_keys(v, {"zone", "fixed_offset_minutes", "repair", "ambiguous_walkback_minutes"})) return false;
  p_.has_tz = true;
  if (const Value wb = v.find("ambiguous_walkback_minutes")) {  // frugal: REQ-020
    Seg s(*this, "ambiguous_walkback_minutes");
    if (!wb.is_int()) return fail(ProfileErr::wrong_type);
    if (wb.as_int() < 0 || wb.as_int() > 60) return fail(ProfileErr::bad_value);
    p_.tz.ambiguous_walkback_minutes = static_cast<int>(wb.as_int());
  }
  bool has_zone;
  if (!opt_string(v, "zone", p_.tz.zone, has_zone)) return false;
  const Value fx = v.find("fixed_offset_minutes");
  if (fx) {
    Seg s(*this, "fixed_offset_minutes");
    if (!fx.is_int()) return fail(ProfileErr::wrong_type);
    if (fx.as_int() <= -1440 || fx.as_int() >= 1440) return fail(ProfileErr::bad_value);
    p_.tz.fixed = true;
    p_.tz.fixed_offset_minutes = static_cast<int>(fx.as_int());
  }
  if (has_zone == static_cast<bool>(fx)) return fail(ProfileErr::bad_value);  // exactly one of zone / fixed offset
  if (const Value rep = v.find("repair")) {
    Seg s(*this, "repair");
    if (!want(rep, Kind::array)) return false;
    std::size_t i = 0;
    bool ok = true;
    rep.each([&](Value e) {
      if (!ok) return;
      Seg s2(*this, i++);
      if (!want(e, Kind::object) || !check_keys(e, {"snap_offset_minutes"})) {
        ok = false;
        return;
      }
      const Value sn = e.find("snap_offset_minutes");
      Seg s3(*this, "snap_offset_minutes");
      if (!sn) {
        ok = fail(ProfileErr::missing_key);
        return;
      }
      if (!sn.is_int()) {
        ok = fail(ProfileErr::wrong_type);
        return;
      }
      if (sn.as_int() < 1 || sn.as_int() > 7) {  // 1..7: the nearest 15-minute grid point is unique
        ok = fail(ProfileErr::bad_value);
        return;
      }
      p_.tz.repair.push_back({static_cast<int>(sn.as_int())});
    });
    return ok;
  }
  return true;
}

bool Loader::tables(Value v) {
  if (!want(v, Kind::object)) return false;
  std::size_t i = 0;
  bool ok = true;
  v.each_member([&](std::string_view name, Value t) {
    if (!ok) return;
    Seg s(*this, i++, true);
    if (name.empty()) {
      ok = fail(ProfileErr::bad_value);
      return;
    }
    if (!want(t, Kind::object)) {
      ok = false;
      return;
    }
    Table tb;
    tb.name = std::string(name);
    std::size_t j = 0;
    t.each_member([&](std::string_view key, Value row) {
      if (!ok) return;
      Seg s2(*this, j++, true);
      std::vector<std::string> vals;
      if (!string_list(row, vals, false)) {
        ok = false;
        return;
      }
      tb.rows.emplace_back(std::string(key), std::move(vals));
    });
    if (!ok) return;
    std::sort(tb.rows.begin(), tb.rows.end(), [](const auto& a, const auto& b) { return a.first < b.first; });
    p_.tables.push_back(std::move(tb));
  });
  return ok;
}

bool Loader::recipe_headers(Value v) {
  if (!want(v, Kind::object)) return false;
  std::size_t i = 0;
  bool ok = true;
  v.each_member([&](std::string_view name, Value rs) {
    if (!ok) return;
    Seg s(*this, i++, true);
    if (name.empty()) {
      ok = fail(ProfileErr::bad_value);
      return;
    }
    if (!want(rs, Kind::object) || !check_keys(rs, {"outputs", "max_components", "select", "rules", "post"})) {
      ok = false;
      return;
    }
    RecipeSet set;
    set.name = std::string(name);
    set.max_components = static_cast<std::uint32_t>(kMaxComponents);
    if (const Value sel = rs.find("select")) {  // frugal: ISS-142
      Seg s2(*this, "select");
      if (!want(sel, Kind::object) || !check_keys(sel, {"component", "prefer"})) {
        ok = false;
        return;
      }
      const Value comp = sel.find("component");
      const Value pref = sel.find("prefer");
      if (!comp || !pref) {
        ok = fail(ProfileErr::missing_key);
        return;
      }
      Seg s3(*this, "component");
      if (!comp.is_int()) {
        ok = fail(ProfileErr::wrong_type);
        return;
      }
      if (comp.as_int() < 1 || comp.as_int() > static_cast<std::int64_t>(kMaxComponents)) {
        ok = fail(ProfileErr::bad_value);
        return;
      }
      set.select_component = static_cast<std::uint32_t>(comp.as_int());
      Seg s4(*this, "prefer");
      if (!string_list(pref, set.select_prefer)) {
        ok = false;
        return;
      }
      if (set.select_prefer.empty()) {
        ok = fail(ProfileErr::bad_value);
        return;
      }
    }
    if (const Value mc = rs.find("max_components")) {
      Seg s2(*this, "max_components");
      if (!mc.is_int()) {
        ok = fail(ProfileErr::wrong_type);
        return;
      }
      if (mc.as_int() < 1 || mc.as_int() > static_cast<std::int64_t>(kMaxComponents)) {
        ok = fail(ProfileErr::bad_value);
        return;
      }
      set.max_components = static_cast<std::uint32_t>(mc.as_int());
    }
    const Value outs = rs.find("outputs");
    Seg s2(*this, "outputs");
    if (!outs) {
      ok = fail(ProfileErr::missing_key);
      return;
    }
    if (!string_list(outs, set.outputs)) {
      ok = false;
      return;
    }
    if (set.outputs.empty()) {
      ok = fail(ProfileErr::bad_value);
      return;
    }
    for (std::size_t a = 0; a < set.outputs.size(); ++a) {
      Seg s3(*this, a);
      if (!is_ident(set.outputs[a])) {
        ok = fail(ProfileErr::bad_value);
        return;
      }
      if (reserved_output_name(set.outputs[a])) {
        ok = fail(ProfileErr::reserved_name);
        return;
      }
      for (std::size_t b = 0; b < a; ++b)
        if (set.outputs[b] == set.outputs[a]) {
          ok = fail(ProfileErr::duplicate_id);
          return;
        }
    }
    p_.recipes.push_back(std::move(set));
  });
  return ok;
}

bool Loader::recipe_bodies(Value v) {
  std::size_t i = 0;
  bool ok = true;
  v.each_member([&](std::string_view, Value rs) {
    if (!ok) return;
    const std::uint32_t si = static_cast<std::uint32_t>(i);
    Seg s(*this, i++, true);
    if (const Value rules = rs.find("rules")) {
      Seg s2(*this, "rules");
      if (!want(rules, Kind::array)) {
        ok = false;
        return;
      }
      std::vector<Value> whens;
      std::size_t k = 0;
      rules.each([&](Value r) {
        if (!ok) return;
        Seg s3(*this, k);
        if (!rule(r, si, k, whens)) ok = false;
        ++k;
      });
      if (!ok) return;
    }
    if (const Value post = rs.find("post")) {
      Seg s2(*this, "post");
      if (!then_list(post, si, p_.recipes[si].post)) ok = false;
    }
  });
  return ok;
}

bool Loader::vendors(Value v) {
  if (!want(v, Kind::array)) return false;
  std::size_t i = 0;
  bool ok = true;
  v.each([&](Value e) {
    if (!ok) return;
    Seg s(*this, i++);
    if (!want(e, Kind::object) || !check_keys(e, {"id", "match", "default", "codes"})) {
      ok = false;
      return;
    }
    Vendor vd;
    if (!req_string(e, "id", vd.id)) {
      ok = false;
      return;
    }
    for (const auto& o : p_.vendors)
      if (o.id == vd.id) {
        Seg s2(*this, "id");
        ok = fail(ProfileErr::duplicate_id);
        return;
      }
    if (const Value d = e.find("default")) {
      Seg s2(*this, "default");
      if (!want(d, Kind::boolean)) {
        ok = false;
        return;
      }
      vd.is_default = d.as_bool();
    }
    if (const Value m = e.find("match")) {
      Seg s2(*this, "match");
      if (!want(m, Kind::object)) {
        ok = false;
        return;
      }
      const Value f = m.find("field");
      if (!f) {
        Seg s3(*this, "field");
        ok = fail(ProfileErr::missing_key);
        return;
      }
      {
        Seg s3(*this, "field");
        if (!want(f, Kind::string) || !field_ref(f.as_string(), vd.field)) {
          ok = false;
          return;
        }
      }
      if (!matchers(m, vd.match, nullptr, false, "field")) {
        ok = false;
        return;
      }
    } else if (!vd.is_default) {
      Seg s2(*this, "match");
      ok = fail(ProfileErr::missing_key);
      return;
    }
    if (const Value cd = e.find("codes")) {
      Seg s2(*this, "codes");
      if (!want(cd, Kind::object)) {
        ok = false;
        return;
      }
      std::size_t j = 0;
      cd.each_member([&](std::string_view role, Value code) {
        if (!ok) return;
        Seg s3(*this, j++, true);
        if (role.empty() || !want(code, Kind::string)) {
          ok = role.empty() ? fail(ProfileErr::bad_value) : false;
          return;
        }
        vd.codes.emplace_back(std::string(role), std::string(code.as_string()));
      });
      if (!ok) return;
    }
    p_.vendors.push_back(std::move(vd));
  });
  return ok;
}

bool Loader::dispatch(Value v) {
  if (!want(v, Kind::array)) return false;
  std::size_t i = 0;
  bool ok = true;
  v.each([&](Value e) {
    if (!ok) return;
    Seg s(*this, i++);
    if (!want(e, Kind::object) || !check_keys(e, {"id", "field", "when", "kind", "requires"})) {
      ok = false;
      return;
    }
    DispatchRule d;
    std::string field;
    if (!req_string(e, "id", d.id) || !req_string(e, "field", field) || !req_string(e, "kind", d.kind)) {
      ok = false;
      return;
    }
    for (const auto& o : p_.dispatch)
      if (o.id == d.id) {
        Seg s2(*this, "id");
        ok = fail(ProfileErr::duplicate_id);
        return;
      }
    {
      Seg s2(*this, "field");
      if (!field_ref(field, d.field)) {
        ok = false;
        return;
      }
    }
    if (const Value w = e.find("when")) {
      Seg s2(*this, "when");
      Ctx c;
      CondInfo info;
      if (!cond(w, c, d.when, info, false)) {
        ok = false;
        return;
      }
    }
    if (const Value rq = e.find("requires")) {
      Seg s2(*this, "requires");
      std::string rf;
      if (!want(rq, Kind::object) || !check_keys(rq, {"field", "when"}) || !req_string(rq, "field", rf)) {
        ok = false;
        return;
      }
      {
        Seg s3(*this, "field");
        if (!field_ref(rf, d.req_field)) {
          ok = false;
          return;
        }
      }
      if (const Value w = rq.find("when")) {
        Seg s3(*this, "when");
        Ctx c;
        CondInfo info;
        if (!cond(w, c, d.req_when, info, false)) {
          ok = false;
          return;
        }
      }
      d.has_requires = true;
    }
    p_.dispatch.push_back(std::move(d));
  });
  return ok;
}

// `kinds`: kind name -> {output, family?, rows?, map?, channel_type?, sample_value_type?, sample_period?}. Defaults by output.
bool Loader::kinds(Value v) {
  if (!want(v, Kind::object)) return false;
  p_.has_kinds = true;
  std::size_t i = 0;
  bool ok = true;
  v.each_member([&](std::string_view name, Value e) {
    if (!ok) return;
    Seg s(*this, i++, true);
    if (name.empty()) {
      ok = fail(ProfileErr::bad_value);
      return;
    }
    if (!want(e, Kind::object) ||
        !check_keys(e, {"output", "family", "rows", "map", "channel_type", "sample_value_type", "sample_period"})) {
      ok = false;
      return;
    }
    KindSpec k;
    k.name = std::string(name);
    if (!req_string(e, "output", k.output)) {
      ok = false;
      return;
    }
    using F = KindSpec::Family;
    using R = KindSpec::Rows;
    if (k.output == "adt_event") k.family = F::adt, k.rows = R::per_message;
    else if (k.output == "lab_result") k.family = F::patient, k.rows = R::per_obx;
    else if (k.output == "waveform_segment") k.rows = R::per_sample_obx;
    else if (k.output != "numeric_sample" && k.output != "alarm") {
      Seg s2(*this, "output");
      ok = fail(ProfileErr::bad_value);
      return;
    }
    std::string t;
    bool present = false;
    if (!opt_string(e, "family", t, present)) {
      ok = false;
      return;
    }
    if (present) {
      const F want_f = k.family;
      k.family = t == "bed" ? F::bed : t == "adt" ? F::adt : t == "patient" ? F::patient : static_cast<F>(255);
      if (k.family != want_f) {  // the family follows the output; a different value is a contradiction
        Seg s2(*this, "family");
        ok = fail(ProfileErr::bad_value);
        return;
      }
    }
    if (!opt_string(e, "rows", t, present)) {
      ok = false;
      return;
    }
    if (present) {
      const R r = t == "per_obx" ? R::per_obx : t == "per_sample_obx" ? R::per_sample_obx : t == "per_message" ? R::per_message
                                                                                                           : static_cast<R>(255);
      if (r != k.rows) {  // one row granularity per output (docs/HL7CORE_PY.md 3.3-3.6)
        Seg s2(*this, "rows");
        ok = fail(ProfileErr::bad_value);
        return;
      }
    }
    if (const Value m = e.find("map")) {
      Seg s2(*this, "map");
      std::vector<std::string> ms;
      if (m.kind() == Kind::string) {
        ms.emplace_back(m.as_string());
      } else if (!string_list(m, ms)) {
        ok = false;
        return;
      }
      for (std::size_t j = 0; j < ms.size(); ++j) {
        Seg s3(*this, j);
        if (ms[j] == "header") k.map_header = true;
        else if (ms[j] == "obx_codes" && k.family == F::bed) k.map_obx_codes = true;
        else {
          ok = fail(ProfileErr::bad_value);
          return;
        }
      }
    }
    if (const Value ct = e.find("channel_type")) {
      Seg s2(*this, "channel_type");
      std::string tn;
      if (k.family != F::bed) {
        ok = fail(ProfileErr::unknown_key);
        return;
      }
      if (!want(ct, Kind::object) || !check_keys(ct, {"table", "default"}) || !req_string(ct, "table", tn) ||
          !opt_string(ct, "default", k.channel_type_default, present, false)) {
        ok = false;
        return;
      }
      k.channel_type_table = p_.table_index(tn);
      if (k.channel_type_table == kNone) {
        Seg s3(*this, "table");
        ok = fail(ProfileErr::unknown_table);
        return;
      }
    }
    const bool wave = k.output == "waveform_segment";
    if (e.find("sample_value_type") && !wave) {
      Seg s2(*this, "sample_value_type");
      ok = fail(ProfileErr::unknown_key);
      return;
    }
    if (!opt_string(e, "sample_value_type", k.sample_value_type, present)) {
      ok = false;
      return;
    }
    if (const Value sp = e.find("sample_period")) {
      Seg s2(*this, "sample_period");
      std::string unit;
      if (!wave) {
        ok = fail(ProfileErr::unknown_key);
        return;
      }
      if (!want(sp, Kind::object) || !check_keys(sp, {"name_contains", "unit"}) ||
          !req_string(sp, "name_contains", k.sample_period_contains) || !opt_string(sp, "unit", unit, present)) {
        ok = false;
        return;
      }
      if (present && unit != "ms") {  // the column is sample_period_ms; other units are not converted
        Seg s3(*this, "unit");
        ok = fail(ProfileErr::bad_value);
        return;
      }
    }
    p_.kinds.push_back(std::move(k));
  });
  return ok;
}

// frugal: REQ-055
bool Loader::value_rules(Value v) {
  if (!want(v, Kind::array)) return false;
  std::size_t i = 0;
  bool ok = true;
  v.each([&](Value e) {
    if (!ok) return;
    Seg s(*this, i++);
    if (!want(e, Kind::object) || !check_keys(e, {"id", "engine", "plan", "fields", "tests"})) {
      ok = false;
      return;
    }
    ValueRule r;
    std::string engine, plan;
    const bool has_plan = static_cast<bool>(e.find("plan"));
    if (has_plan && e.find("engine")) {   // one key or the other
      Seg s2(*this, "plan");
      ok = fail(ProfileErr::bad_value);
      return;
    }
    if (!req_string(e, "id", r.id) || !req_string(e, has_plan ? "plan" : "engine", has_plan ? plan : engine)) {
      ok = false;
      return;
    }
    for (const auto& o : p_.value_rules)
      if (o.id == r.id) {
        Seg s2(*this, "id");
        ok = fail(ProfileErr::duplicate_id);
        return;
      }
    if (has_plan) {
      Seg s2(*this, "plan");
      // a plan that is unknown, is `none`, or uses an engine that is not built (nm_i64, sn_cmp, ...) is a load error
      const RoutingTable& rt = RoutingTable::builtin();
      const int pid = rt.plan_id(plan);
      if (pid <= 0 || rt.plan(static_cast<unsigned>(pid)).none()) {
        ok = fail(ProfileErr::bad_value);
        return;
      }
      // a plan whose target has no schema column cannot be stored (REQ-062)
      // frugal: REQ-062
      for (const PlanEntry& pe : rt.plan(static_cast<unsigned>(pid))) {
        if (pe.target >= std::size(generated::kRoutingTargets) || target_columns(generated::kRoutingTargets[pe.target]).n == 0) {
          ok = fail(ProfileErr::bad_value);
          return;
        }
      }
      r.plan_id = static_cast<std::uint8_t>(pid);
      r.engine = static_cast<std::uint8_t>(rt.plan(static_cast<unsigned>(pid)).single_engine());
    } else {
      Seg s2(*this, "engine");
      const EngineId id = engine_from_name(engine);   // an engine that is unknown or not instantiated (i64) is a load error
      if (id == EngineId::none || !engine_instantiated(id)) {
        ok = fail(ProfileErr::bad_value);
        return;
      }
      r.engine = static_cast<std::uint8_t>(id);
    }
    if (const Value fl = e.find("fields")) {
      Seg s2(*this, "fields");
      std::vector<std::string> names;
      if (!string_list(fl, names)) {
        ok = false;
        return;
      }
      for (const auto& n : names) {
        FieldRef f;
        if (!field_ref(n, f)) {
          ok = false;
          return;
        }
        r.fields.push_back(f);
      }
    }
    if (r.fields.empty()) r.fields.push_back(FieldRef{segment_tag("OBX"), 5});
    const Value ts = e.find("tests");
    if (!ts) {
      Seg s2(*this, "tests");
      ok = fail(ProfileErr::missing_key);
      return;
    }
    Seg s2(*this, "tests");
    if (!want(ts, Kind::array)) {
      ok = false;
      return;
    }
    std::size_t k = 0;
    ts.each([&](Value te) {
      if (!ok) return;
      Seg s3(*this, k++);
      ValueTest t;
      std::string field;
      if (!want(te, Kind::object) || !check_keys(te, {"field", "when"}) || !req_string(te, "field", field)) {
        ok = false;
        return;
      }
      {
        Seg s4(*this, "field");
        if (!field_ref(field, t.field)) {
          ok = false;
          return;
        }
      }
      if (const Value w = te.find("when")) {
        Seg s4(*this, "when");
        Ctx c;
        CondInfo info;
        if (!cond(w, c, t.when, info, false)) {
          ok = false;
          return;
        }
      }
      r.tests.push_back(std::move(t));
    });
    if (!ok) return;
    if (r.tests.empty()) {
      ok = fail(ProfileErr::bad_value);
      return;
    }
    p_.value_rules.push_back(std::move(r));
  });
  return ok;
}

bool Loader::examples(Value v) {
  if (!want(v, Kind::array)) return false;
  std::size_t i = 0;
  bool ok = true;
  v.each([&](Value e) {
    if (!ok) return;
    Seg s(*this, i++);
    if (!want(e, Kind::object) || !check_keys(e, {"id", "set", "in", "code", "rule", "out"})) {
      ok = false;
      return;
    }
    Example x;
    std::string set_name;
    bool present;
    if (!opt_string(e, "id", x.id, present)) {
      ok = false;
      return;
    }
    if (present)
      for (const auto& o : p_.examples)
        if (o.id == x.id) {
          Seg s2(*this, "id");
          ok = fail(ProfileErr::duplicate_id);
          return;
        }
    if (!req_string(e, "set", set_name)) {
      ok = false;
      return;
    }
    x.set = p_.recipe_index(set_name);
    if (x.set == kNone) {
      Seg s2(*this, "set");
      ok = fail(ProfileErr::unknown_recipe);
      return;
    }
    // "in" may be empty text (the empty-field case)
    if (!req_string(e, "in", x.input, false)) {
      ok = false;
      return;
    }
    if (!opt_string(e, "code", x.expect_code, present)) {
      ok = false;
      return;
    }
    if (present && x.expect_code != "ok" && x.expect_code != "no_match" && x.expect_code != "rule_failed" &&
        x.expect_code != "hook_failed") {
      Seg s2(*this, "code");
      ok = fail(ProfileErr::bad_value);
      return;
    }
    if (!present) x.expect_code = "ok";
    if (!opt_string(e, "rule", x.expect_rule, present)) {
      ok = false;
      return;
    }
    if (const Value out = e.find("out")) {
      Seg s2(*this, "out");
      if (!want(out, Kind::object)) {
        ok = false;
        return;
      }
      std::size_t j = 0;
      out.each_member([&](std::string_view name, Value val) {
        if (!ok) return;
        Seg s3(*this, j++, true);
        const std::uint32_t o = p_.recipes[x.set].output_index(name);
        if (o == kNone) {
          ok = fail(ProfileErr::undefined_output);
          return;
        }
        if (!want(val, Kind::string)) {
          ok = false;
          return;
        }
        x.out.emplace_back(o, std::string(val.as_string()));
      });
      if (!ok) return;
    }
    p_.examples.push_back(std::move(x));
  });
  return ok;
}

bool Loader::coding(Value v) {
  if (!want(v, Kind::array)) return false;
  std::size_t i = 0;
  bool ok = true;
  v.each([&](Value e) {
    if (!ok) return;
    Seg s(*this, i++);
    if (!want(e, Kind::object) || !check_keys(e, {"id", "version", "sha256", "file"})) {
      ok = false;
      return;
    }
    CodingRef c;
    bool present;
    if (!req_string(e, "id", c.id) || !req_string(e, "version", c.version) || !req_string(e, "sha256", c.sha256) ||
        !opt_string(e, "file", c.file, present)) {
      ok = false;
      return;
    }
    bool hex = c.sha256.size() == 64;
    for (char ch : c.sha256) hex = hex && ((ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f'));
    if (!hex) {
      Seg s2(*this, "sha256");
      ok = fail(ProfileErr::bad_value);
      return;
    }
    p_.coding.push_back(std::move(c));
  });
  return ok;
}

// frugal: DES-021
bool Loader::cycles() {
  const std::size_t n = p_.recipes.size();
  std::vector<std::uint8_t> color(n, 0);
  struct Dfs {
    Loader& l;
    std::vector<std::uint8_t>& color;
    bool visit(std::uint32_t i) {
      color[i] = 1;
      std::uint32_t depth = 0;
      for (std::uint32_t c : l.p_.recipes[i].calls) {
        if (color[c] == 1) {
          Seg s(l, "recipes");
          Seg s2(l, i, true);
          return l.fail(ProfileErr::recipe_cycle);
        }
        if (color[c] == 0 && !visit(c)) return false;
        depth = std::max(depth, 1 + l.p_.recipes[c].call_depth);
      }
      l.p_.recipes[i].call_depth = depth;
      color[i] = 2;
      return true;
    }
  } dfs{*this, color};
  for (std::uint32_t i = 0; i < n; ++i)
    if (color[i] == 0 && !dfs.visit(i)) return false;
  return true;
}

bool Loader::run(Value root) {
  if (!want(root, Kind::object)) return false;
  if (!check_keys(root, {"profile_format", "name", "layers", "tz", "tables", "recipes", "vendors", "dispatch", "kinds",
                         "value_rules", "hooks", "examples", "coding", "options"}))
    return false;
  {
    Seg s(*this, "profile_format");
    const Value pf = root.find("profile_format");
    if (!pf) return fail(ProfileErr::missing_key);
    if (!pf.is_int()) return fail(ProfileErr::wrong_type);
    if (pf.as_int() != kProfileFormat) return fail(ProfileErr::bad_format);
  }
  if (!req_string(root, "name", p_.name)) return false;
  auto sect = [&](const char* key, bool (Loader::*fn)(Value)) {
    const Value v = root.find(key);
    if (!v) return true;
    Seg s(*this, key);
    return (this->*fn)(v);
  };
  if (const Value ly = root.find("layers")) {
    Seg s(*this, "layers");
    if (!string_list(ly, p_.layers)) return false;
  }
  if (const Value hk = root.find("hooks")) {
    Seg s(*this, "hooks");
    if (!string_list(hk, p_.hooks)) return false;
    for (std::size_t i = 0; i < p_.hooks.size(); ++i) {
      Seg s2(*this, i);
      if (!check_hook(p_.hooks[i])) return false;
    }
  }
  if (!sect("tz", &Loader::tz) || !sect("options", &Loader::options) || !sect("tables", &Loader::tables) || !sect("recipes", &Loader::recipe_headers))
    return false;
  if (p_.layers.size() >= 2 && !p_.has_tz) {  // a site profile (layered over base layers) must name its zone (ISS-119) frugal: REQ-020
    Seg s(*this, "tz");
    return fail(ProfileErr::missing_key);
  }
  if (const Value rc = root.find("recipes")) {
    Seg s(*this, "recipes");
    if (!recipe_bodies(rc)) return false;
  }
  return sect("vendors", &Loader::vendors) && sect("dispatch", &Loader::dispatch) && sect("kinds", &Loader::kinds) &&
         sect("value_rules", &Loader::value_rules) &&
         sect("examples", &Loader::examples) && sect("coding", &Loader::coding) && cycles();
}

}  // namespace

// frugal: DES-020
// frugal: REQ-019
LoadResult load_profile(std::string_view text, const LoadOptions& opt) {
  LoadResult r;
  json::Document doc;
  const json::Error je = doc.parse(text);
  if (!je.ok()) {
    r.error.code = ProfileErr::json_syntax;
    r.error.offset = je.offset;
    r.error.json_error = json::error_name(je.code);
    return r;
  }
  auto prof = std::make_shared<Profile>();
  Loader ld(opt, *prof);
  if (!ld.run(doc.root())) {
    r.error = ld.take_error();
    return r;
  }
  r.profile = std::move(prof);
  return r;
}

}  // namespace hl7core
