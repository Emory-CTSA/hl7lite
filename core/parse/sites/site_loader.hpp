// Internal to the profile loader (site.cpp: sections, recipe_compile.cpp: the recipe DSL compiler). Not installed.
#pragma once

#include <algorithm>
#include <cstdint>
#include <initializer_list>
#include <string>
#include <vector>

#include "hl7core/parse/sites/json.hpp"
#include "hl7core/parse/sites/site.hpp"
#include "hl7core/parse/sites/recipe.hpp"

namespace hl7core::site_impl {

using json::Kind;
using json::Value;

inline bool is_ident(std::string_view s) {
  if (s.empty()) return false;
  for (std::size_t i = 0; i < s.size(); ++i) {
    const char c = s[i];
    const bool alpha = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_';
    if (!(alpha || (i > 0 && c >= '0' && c <= '9'))) return false;
  }
  return true;
}

inline bool all_digits(std::string_view s) {
  if (s.empty()) return false;
  for (char c : s)
    if (c < '0' || c > '9') return false;
  return true;
}

inline bool reserved_output_name(std::string_view n) {
  return n == "components" || n == "text" || n == "all" || n == "any" || n == "not" || n == "test" || n == "of" ||
         (n.size() > 1 && n[0] == 'c' && all_digits(n.substr(1)));
}

inline std::string_view trim(std::string_view s) {
  while (!s.empty() && (s.front() == ' ' || s.front() == '\t')) s.remove_prefix(1);
  while (!s.empty() && (s.back() == ' ' || s.back() == '\t')) s.remove_suffix(1);
  return s;
}

inline bool parse_uint(std::string_view s, std::uint32_t& out) {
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

// One scalar member of a section object, read, type- and range-checked by Loader::fields() (the loader table of REQ-019).
// frugal: REQ-019
struct Fld {
  enum class T : std::uint8_t { text, any_text, flag, whole };  // text: non-empty string; any_text: string, may be empty;
                                                                // flag: boolean; whole: integer in [lo, hi]
  std::string_view key;
  T t;
  bool required;
  void* dst;
  std::int64_t lo = 0, hi = 0;
  bool* present = nullptr;  // set to whether the member was there

  static Fld text(std::string_view k, std::string& d, bool req = true, bool* pres = nullptr) {
    return {k, T::text, req, &d, 0, 0, pres};
  }
  static Fld any_text(std::string_view k, std::string& d, bool req = true, bool* pres = nullptr) {
    return {k, T::any_text, req, &d, 0, 0, pres};
  }
  static Fld flag(std::string_view k, bool& d) { return {k, T::flag, false, &d, 0, 0, nullptr}; }
  static Fld whole(std::string_view k, std::int64_t& d, std::int64_t lo, std::int64_t hi, bool req = false, bool* pres = nullptr) {
    return {k, T::whole, req, &d, lo, hi, pres};
  }
};

// Walks the parsed JSON once and fills the Site; the first defect stops it (REQ-019).
// frugal: DES-020
// frugal: REQ-019
class Loader {
 public:
  explicit Loader(Site& p) : p_(p) {}

  bool run(Value root);
  SiteError take_error() { return std::move(err_); }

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
  bool fail(SiteErr c) {
    if (err_.code == SiteErr::ok) {
      err_.code = c;
      err_.path = path_;
    }
    return false;
  }

  // ---- generic readers
  bool want(Value v, Kind k, const char* what_unused = nullptr) {
    (void)what_unused;
    return v.kind() == k ? true : fail(SiteErr::wrong_type);
  }
  bool check_keys(Value obj, std::initializer_list<std::string_view> allowed) {
    std::size_t i = 0;
    bool ok = true;
    obj.each_member([&](std::string_view k, Value) {
      if (ok && std::find(allowed.begin(), allowed.end(), k) == allowed.end()) {
        Seg s(*this, i, true);
        ok = fail(SiteErr::unknown_key);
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
    if (nonempty && v.as_string().empty()) return fail(SiteErr::bad_value);
    out = std::string(v.as_string());
    present = true;
    return true;
  }
  bool req_string(Value obj, std::string_view key, std::string& out, bool nonempty = true) {
    bool present;
    if (!opt_string(obj, key, out, present, nonempty)) return false;
    if (!present) {
      Seg s(*this, key);
      return fail(SiteErr::missing_key);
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
        ok = fail(SiteErr::bad_value);
        return;
      }
      out.emplace_back(e.as_string());
    });
    return ok;
  }

  // ---- section helpers (site.cpp)
  bool fields(Value obj, std::initializer_list<Fld> fs);
  bool object_with(Value v, std::initializer_list<std::string_view> keys) { return want(v, Kind::object) && check_keys(v, keys); }
  // Calls f(element) per array element (path /i) or f(name, member) per object member (path /[i]); f returns false after
  // recording an error, which stops the walk.
  template <class F> bool each_item(Value arr, F&& f) {
    std::size_t i = 0;
    bool ok = true;
    arr.each([&](Value e) {
      if (!ok) return;
      Seg s(*this, i++);
      ok = f(e);
    });
    return ok;
  }
  template <class F> bool each_named(Value obj, F&& f) {
    std::size_t i = 0;
    bool ok = true;
    obj.each_member([&](std::string_view name, Value e) {
      if (!ok) return;
      Seg s(*this, i++, true);
      ok = f(name, e);
    });
    return ok;
  }
  template <class T> bool unique_id(const std::vector<T>& have, const std::string& id) {
    for (const T& o : have)
      if (o.id == id) {
        Seg s(*this, "id");
        return fail(SiteErr::duplicate_id);
      }
    return true;
  }
  // The required string member `key` of obj as a field reference (error path .../key).
  bool field_at(Value obj, std::string_view key, FieldRef& out) {
    std::string t;
    if (!fields(obj, {Fld::text(key, t)})) return false;
    Seg s(*this, key);
    return field_ref(t, out);
  }
  bool cond_at(Value w, std::string_view key, Cond& out) {  // a section-level condition (no recipe context)
    Seg s(*this, key);
    Ctx c;
    CondInfo info;
    return cond(w, c, out, info, false);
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
  bool coding(Value v);
  bool header(Value v);
  bool rejects(Value v);
  bool cycles();

  // ---- recipe pieces
  // Compiles the pattern once per distinct (text, icase) into p_.regexes; id is its index. bad_regex outside the subset.
  bool regex(std::string_view pat, bool icase, std::uint32_t& id);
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

  Site& p_;
  std::string path_;
  SiteError err_;
};

}  // namespace hl7core::site_impl
