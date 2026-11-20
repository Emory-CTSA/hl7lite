#include "profile_yaml.hpp"

#include <yaml-cpp/yaml.h>

#include <algorithm>
#include <cctype>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <regex>
#include <set>
#include <sstream>
#include <unordered_set>

#include "coding_compile.hpp"
#include "coding.hpp"
#include "hl7core/parse/sites/json.hpp"

namespace hl7core::profile_tool {

namespace fs = std::filesystem;

// ---- plain-scalar coercion check ---------------------------------------------------------------------------------------

// frugal: REQ-019
bool yaml_coercible(const std::string& t) {
  if (t.empty() || t == "~") return true;
  std::string l;
  for (char c : t) l.push_back(static_cast<char>(std::tolower(static_cast<unsigned char>(c))));
  static const char* words[] = {"null", "true", "false", "yes", "no", "on", "off", "y", "n"};
  for (const char* w : words)
    if (l == w) return true;
  if (l == ".nan" || l == ".inf" || l == "+.inf" || l == "-.inf") return true;
  static const std::regex num(
      "^[-+]?[0-9][0-9_,]*$"                       // ints, leading zeros, underscores, 1,000
      "|^[-+]?0x[0-9a-f_]+$|^[-+]?0o[0-7_]+$|^[-+]?0b[01_]+$"
      "|^[-+]?[0-9][0-9_]*\\.[0-9_]*(e[-+]?[0-9]+)?$"  // 1.5 1. 1.5e3
      "|^[-+]?\\.[0-9][0-9_]*(e[-+]?[0-9]+)?$"         // .5
      "|^[-+]?[0-9][0-9_]*e[-+]?[0-9]+$"               // 1e3
      "|^[-+]?[0-9][0-9_]*(:[0-5]?[0-9])+(\\.[0-9_]*)?$"  // sexagesimal 1:30
      "|^[0-9]{4}-[0-9]{1,2}-[0-9]{1,2}([t ].*)?$");      // timestamp
  return std::regex_match(l, num);
}

namespace {

struct Throw {
  ToolError e;
};

// ---- typed tree ------------------------------------------------------------------------------------------------------

struct Val {
  enum class K : std::uint8_t { str, integer, boolean, seq, map } k = K::str;
  std::string s;
  long long i = 0;
  bool b = false;
  std::vector<Val> seq;
  std::vector<std::pair<std::string, Val>> map;

  static Val str(std::string v) {
    Val x;
    x.s = std::move(v);
    return x;
  }
  static Val array() {
    Val x;
    x.k = K::seq;
    return x;
  }
  static Val object() {
    Val x;
    x.k = K::map;
    return x;
  }
  Val* get(const std::string& key) {
    for (auto& m : map)
      if (m.first == key) return &m.second;
    return nullptr;
  }
  void set(const std::string& key, Val v) {
    if (Val* p = get(key)) *p = std::move(v);
    else map.emplace_back(key, std::move(v));
  }
  void erase(const std::string& key) {
    map.erase(std::remove_if(map.begin(), map.end(), [&](const auto& m) { return m.first == key; }), map.end());
  }
};

// ---- YAML node -> typed tree -----------------------------------------------------------------------------------------

// yaml-cpp reports quoted scalars with Tag "!" and plain scalars with Tag "?". Plain scalars in a string position must
// not be something a YAML reader would coerce; in an integer or boolean position they must be one.
class Conv {
 public:
  explicit Conv(std::string file) : file_(std::move(file)) {}

  Val doc(const YAML::Node& root) {
    if (!root.IsMap()) fail("wrong_type");
    return map(root, false, [&](const std::string& key, const YAML::Node& v) -> Val {
      if (key == "profile_format") return int_val(v);
      if (key == "extends" || key == "layers") return seq(v, [&](const YAML::Node& n) { return str(n); });
      if (key == "tz") return tz(v);
      if (key == "options") return map(v, true, [&](const std::string&, const YAML::Node& x) { return int_val(x); });  // frugal: ISS-146
      if (key == "tables")
        return map(v, true, [&](const std::string&, const YAML::Node& t) {
          return map(t, true, [&](const std::string&, const YAML::Node& row) {
            return seq(row, [&](const YAML::Node& n) { return str(n); });
          });
        });
      if (key == "recipes") return map(v, true, [&](const std::string&, const YAML::Node& s) { return recipe_set(s); });
      if (key == "vendors") return seq(v, [&](const YAML::Node& n) { return vendor(n); });
      if (key == "dispatch") return seq(v, [&](const YAML::Node& n) { return dispatch(n); });
      if (key == "kinds") return map(v, true, [&](const std::string&, const YAML::Node& k) { return kind(k); });
      if (key == "value_rules") return seq(v, [&](const YAML::Node& n) { return value_rule(n); });
      if (key == "examples") return seq(v, [&](const YAML::Node& n) { return example(n); });
      if (key == "coding")
        return seq(v, [&](const YAML::Node& n) {
          return map(n, false, [&](const std::string&, const YAML::Node& x) { return str(x); });
        });
      if (key == "name") return str(v);
      return generic(v);
    });
  }

 private:
  [[noreturn]] void fail(const char* code) {
    ToolError e;
    e.code = code;
    e.file = file_;
    e.path = path();
    throw Throw{e};
  }
  std::string path() const {
    std::string p;
    for (const std::string& s : path_) p += "/" + s;
    return p;
  }
  struct Seg {
    Conv& c;
    Seg(Conv& cc, std::string s) : c(cc) { c.path_.push_back(std::move(s)); }
    ~Seg() { c.path_.pop_back(); }
  };

  enum class Style { plain, quoted };
  Style style(const YAML::Node& n) {
    const std::string& t = n.Tag();
    if (t == "?") return Style::plain;
    if (t == "!" || t == "tag:yaml.org,2002:str") return Style::quoted;
    fail("unsupported_tag");
  }

  std::string key_text(const YAML::Node& k) {
    if (!k.IsScalar() && !k.IsNull()) fail("wrong_type");
    if (k.IsNull()) fail("unquoted_coercible_scalar");
    if (style(k) == Style::plain && yaml_coercible(k.Scalar())) fail("unquoted_coercible_scalar");
    return k.Scalar();
  }

  Val str(const YAML::Node& n) {
    if (n.IsNull()) fail("unquoted_coercible_scalar");
    if (!n.IsScalar()) return generic(n);
    if (style(n) == Style::plain && yaml_coercible(n.Scalar())) fail("unquoted_coercible_scalar");
    return Val::str(n.Scalar());
  }

  Val int_val(const YAML::Node& n) {
    if (n.IsNull()) fail("bad_scalar_type");
    if (!n.IsScalar()) return generic(n);
    if (style(n) == Style::quoted) return Val::str(n.Scalar());  // the loader reports wrong_type
    const std::string& s = n.Scalar();
    static const std::regex re("^(0|-?[1-9][0-9]{0,17})$");
    if (!std::regex_match(s, re)) fail("bad_scalar_type");
    Val v;
    v.k = Val::K::integer;
    v.i = std::stoll(s);
    return v;
  }

  Val bool_val(const YAML::Node& n) {
    if (n.IsNull()) fail("bad_scalar_type");
    if (!n.IsScalar()) return generic(n);
    if (style(n) == Style::quoted) return Val::str(n.Scalar());
    const std::string& s = n.Scalar();
    if (s != "true" && s != "false") fail("bad_scalar_type");
    Val v;
    v.k = Val::K::boolean;
    v.b = s == "true";
    return v;
  }

  Val generic(const YAML::Node& n) {
    if (n.IsSequence()) return seq(n, [&](const YAML::Node& x) { return generic(x); });
    if (n.IsMap()) return map(n, false, [&](const std::string&, const YAML::Node& x) { return generic(x); });
    return str(n);
  }

  template <class F>
  Val seq(const YAML::Node& n, F&& f) {
    if (!n.IsSequence()) return generic(n);
    Val v = Val::array();
    std::size_t i = 0;
    for (const YAML::Node& e : n) {
      Seg s(*this, std::to_string(i++));
      v.seq.push_back(f(e));
    }
    return v;
  }

  // `named`: the members are author-chosen names, reported in paths as their index "[i]" (REQ-036).
  template <class F>
  Val map(const YAML::Node& n, bool named, F&& f) {
    if (!n.IsMap()) return generic(n);
    Val v = Val::object();
    std::unordered_set<std::string> seen;
    std::size_t i = 0;
    for (auto it = n.begin(); it != n.end(); ++it) {
      Seg s(*this, named ? "[" + std::to_string(i) + "]" : std::string());
      const std::string key = key_text(it->first);
      if (!named) path_.back() = key;
      if (!seen.insert(key).second) fail("duplicate_key");
      v.map.emplace_back(key, f(key, it->second));
      ++i;
    }
    return v;
  }

  Val tz(const YAML::Node& n) {
    return map(n, false, [&](const std::string& key, const YAML::Node& v) -> Val {
      if (key == "zone" || key == "ambiguous_default") return str(v);
      if (key == "fixed_offset_minutes" || key == "ambiguous_walkback_minutes" || key == "max_message_delay_minutes" ||
          key == "fold_anchor_window_minutes" || key == "sender_stats_half_life_hours")
        return int_val(v);
      if (key == "repair")
        return seq(v, [&](const YAML::Node& r) {
          return map(r, false, [&](const std::string& k, const YAML::Node& x) -> Val {
            return k == "snap_offset_minutes" ? int_val(x) : generic(x);
          });
        });
      return generic(v);
    });
  }

  Val recipe_set(const YAML::Node& n) {
    return map(n, false, [&](const std::string& key, const YAML::Node& v) -> Val {
      if (key == "outputs") return seq(v, [&](const YAML::Node& x) { return str(x); });
      if (key == "max_components") return int_val(v);
      if (key == "select")
        return map(v, false, [&](const std::string& k, const YAML::Node& x) -> Val {
          if (k == "component") return int_val(x);
          if (k == "prefer") return seq(x, [&](const YAML::Node& y) { return str(y); });
          return generic(x);
        });
      if (key == "rules") return seq(v, [&](const YAML::Node& r) { return rule(r); });
      if (key == "post") return seq(v, [&](const YAML::Node& r) { return then_step(r); });
      return generic(v);
    });
  }

  Val rule(const YAML::Node& n) {
    return map(n, false, [&](const std::string& key, const YAML::Node& v) -> Val {
      if (key == "when") return pred(v);
      if (key == "take") return map(v, true, [&](const std::string&, const YAML::Node& x) { return str(x); });
      if (key == "then") return seq(v, [&](const YAML::Node& r) { return then_step(r); });
      if (key == "fail") return bool_val(v);
      return str(v);  // id, note, op, before
    });
  }

  Val then_step(const YAML::Node& n) {
    return map(n, false, [&](const std::string& key, const YAML::Node& v) -> Val {
      if (key == "when") return pred(v);
      if (key == "set") return map(v, true, [&](const std::string&, const YAML::Node& x) { return str(x); });
      return str(v);
    });
  }

  Val pred(const YAML::Node& n) {
    return map(n, false, [&](const std::string& key, const YAML::Node& v) -> Val {
      if (key == "components") {
        if (v.IsSequence()) return seq(v, [&](const YAML::Node& x) { return int_val(x); });
        return int_val(v);
      }
      if (key == "all" || key == "any") return seq(v, [&](const YAML::Node& x) { return pred(x); });
      if (key == "not") return pred(v);
      if (key == "test") {
        if (v.IsSequence()) return seq(v, [&](const YAML::Node& x) { return test_obj(x); });
        return test_obj(v);
      }
      return stest(v);  // text, cN, or an output name
    });
  }

  Val stest_key(const std::string& key, const YAML::Node& v) {
    if (key == "icase") return bool_val(v);
    if (key == "one_of") return seq(v, [&](const YAML::Node& x) { return str(x); });
    return str(v);
  }
  Val stest(const YAML::Node& n) {
    if (!n.IsMap()) return str(n);
    return map(n, false, [&](const std::string& k, const YAML::Node& v) { return stest_key(k, v); });
  }
  Val test_obj(const YAML::Node& n) {
    return map(n, false, [&](const std::string& k, const YAML::Node& v) { return stest_key(k, v); });
  }

  Val vendor(const YAML::Node& n) {
    return map(n, false, [&](const std::string& key, const YAML::Node& v) -> Val {
      if (key == "match")
        return map(v, false, [&](const std::string& k, const YAML::Node& x) { return stest_key(k, x); });
      if (key == "default") return bool_val(v);
      if (key == "codes") return map(v, true, [&](const std::string&, const YAML::Node& x) { return str(x); });
      return str(v);
    });
  }

  Val dispatch(const YAML::Node& n) {
    return map(n, false, [&](const std::string& key, const YAML::Node& v) -> Val {
      if (key == "requires")
        return map(v, false, [&](const std::string& k2, const YAML::Node& x) -> Val { return k2 == "when" ? pred(x) : str(x); });
      return key == "when" ? pred(v) : str(v);
    });
  }

  // kinds.<name>: strings, `map` a string or a list of strings, `channel_type` / `sample_period` maps of strings (REQ-068).
  Val kind(const YAML::Node& n) {
    return map(n, false, [&](const std::string& key, const YAML::Node& v) -> Val {
      if (key == "map" && v.IsSequence()) return seq(v, [&](const YAML::Node& x) { return str(x); });
      if (key == "channel_type" || key == "sample_period")
        return map(v, false, [&](const std::string&, const YAML::Node& x) { return str(x); });
      return str(v);
    });
  }

  Val value_rule(const YAML::Node& n) {
    return map(n, false, [&](const std::string& key, const YAML::Node& v) -> Val {
      if (key == "fields") return seq(v, [&](const YAML::Node& x) { return str(x); });
      if (key == "tests")
        return seq(v, [&](const YAML::Node& x) {
          return map(x, false, [&](const std::string& k2, const YAML::Node& y) -> Val { return k2 == "when" ? pred(y) : str(y); });
        });
      return str(v);
    });
  }

  Val example(const YAML::Node& n) {
    return map(n, false, [&](const std::string& key, const YAML::Node& v) -> Val {
      if (key == "out") return map(v, true, [&](const std::string&, const YAML::Node& x) { return str(x); });
      return str(v);
    });
  }

  std::string file_;
  std::vector<std::string> path_;
};

// ---- layer merge -------------------------------------------------------------------------------------------------------

struct Merger {
  std::string file;      // the layer being merged, for errors
  std::string base;      // JSON-pointer prefix of the list being merged

  [[noreturn]] void fail(const char* code, std::size_t item) const {
    ToolError e;
    e.code = code;
    e.file = file;
    e.path = base + "/" + std::to_string(item);
    throw Throw{e};
  }

  static const std::string* id_of(Val& v) {
    if (v.k != Val::K::map) return nullptr;
    Val* id = v.get("id");
    return id && id->k == Val::K::str ? &id->s : nullptr;
  }
  static std::size_t find_id(std::vector<Val>& list, const std::string& id) {
    for (std::size_t i = 0; i < list.size(); ++i) {
      const std::string* x = id_of(list[i]);
      if (x && *x == id) return i;
    }
    return list.size();
  }

  // Applies one layer's list items to `target`. Items carry an optional `op`:
  //   (none) / append  rules: add at the end; ids/vendors/dispatch/examples: replace the entry with that id, else add
  //   replace          the entry with the item's `id` is replaced in place
  //   disable          the entry with the item's `id` is removed
  //   insert_before    the item (own id) goes in front of the entry whose id is `before`
  // frugal: REQ-018
  void apply(std::vector<Val>& target, std::vector<Val>& items, bool rules) const {
    for (std::size_t n = 0; n < items.size(); ++n) {
      Val& item = items[n];
      if (item.k != Val::K::map) {  // not a rule object: the loader reports it
        target.push_back(std::move(item));
        continue;
      }
      std::string op;
      if (Val* o = item.get("op")) {
        if (o->k != Val::K::str) fail("bad_merge_op", n);
        op = o->s;
      }
      std::string before;
      bool has_before = false;
      if (Val* b = item.get("before")) {
        if (b->k != Val::K::str) fail("bad_merge_op", n);
        before = b->s;
        has_before = true;
      }
      item.erase("op");
      item.erase("before");
      const std::string* id = id_of(item);
      if (op.empty() || op == "append") {
        if (has_before) fail("bad_merge_op", n);
        if (!rules && id) {
          const std::size_t at = find_id(target, *id);
          if (at < target.size()) {
            target[at] = std::move(item);
            continue;
          }
        }
        target.push_back(std::move(item));
      } else if (op == "replace" || op == "disable") {
        if (has_before || !id) fail("bad_merge_op", n);
        const std::size_t at = find_id(target, *id);
        if (at == target.size()) fail("missing_rule_target", n);
        if (op == "replace") {
          target[at] = std::move(item);
        } else {
          for (const auto& m : item.map)
            if (m.first != "id" && m.first != "note") fail("bad_merge_op", n);
          target.erase(target.begin() + static_cast<std::ptrdiff_t>(at));
        }
      } else if (op == "insert_before") {
        if (!has_before) fail("bad_merge_op", n);
        const std::size_t at = find_id(target, before);
        if (at == target.size()) fail("missing_rule_target", n);
        target.insert(target.begin() + static_cast<std::ptrdiff_t>(at), std::move(item));
      } else {
        fail("bad_merge_op", n);
      }
    }
  }
};

void merge_layer(Val& acc, Val&& layer, const std::string& file) {
  auto wrong = [&](const char* where) {
    ToolError e;
    e.code = "wrong_type";
    e.file = file;
    e.path = where;
    throw Throw{e};
  };
  for (auto& [key, v] : layer.map) {
    if (key == "extends" || key == "layers") continue;
    if (key == "tables") {
      if (v.k != Val::K::map) wrong("/tables");
      Val* t = acc.get("tables");
      if (!t) {
        acc.set("tables", std::move(v));
        continue;
      }
      for (auto& [tname, tab] : v.map) {
        Val* old = t->get(tname);
        if (!old || old->k != Val::K::map || tab.k != Val::K::map) {
          t->set(tname, std::move(tab));
          continue;
        }
        for (auto& [k, row] : tab.map) old->set(k, std::move(row));
      }
    } else if (key == "options") {  // by key: a later key replaces (ISS-146)
      if (v.k != Val::K::map) wrong("/options");
      Val* t = acc.get("options");
      if (!t) {
        acc.set("options", std::move(v));
        continue;
      }
      for (auto& [k, x] : v.map) t->set(k, std::move(x));
    } else if (key == "kinds") {  // by kind name, then by key: a later key replaces (REQ-068)
      if (v.k != Val::K::map) wrong("/kinds");
      Val* t = acc.get("kinds");
      if (!t) {
        acc.set("kinds", std::move(v));
        continue;
      }
      for (auto& [kname, kv] : v.map) {
        Val* old = t->get(kname);
        if (!old || old->k != Val::K::map || kv.k != Val::K::map) {
          t->set(kname, std::move(kv));
          continue;
        }
        for (auto& [k, x] : kv.map) old->set(k, std::move(x));
      }
    } else if (key == "recipes") {
      if (v.k != Val::K::map) wrong("/recipes");
      Val* r = acc.get("recipes");
      if (!r) {
        acc.set("recipes", Val::object());
        r = acc.get("recipes");
      }
      std::size_t si = 0;
      for (auto& [sname, set] : v.map) {
        Merger m{file, "/recipes/[" + std::to_string(si++) + "]/rules"};
        Val* old = r->get(sname);
        if (!old || old->k != Val::K::map || set.k != Val::K::map) {
          if (set.k == Val::K::map) {  // a new set: its rules still go through the op engine against an empty list
            if (Val* rules = set.get("rules"); rules && rules->k == Val::K::seq) {
              std::vector<Val> out;
              m.apply(out, rules->seq, true);
              rules->seq = std::move(out);
            }
          }
          r->set(sname, std::move(set));
          continue;
        }
        for (auto& [k, x] : set.map) {
          if (k == "rules" && x.k == Val::K::seq) {
            Val* orules = old->get("rules");
            if (!orules || orules->k != Val::K::seq) {
              std::vector<Val> out;
              m.apply(out, x.seq, true);
              old->set("rules", Val::array());
              old->get("rules")->seq = std::move(out);
            } else {
              m.apply(orules->seq, x.seq, true);
            }
          } else {
            old->set(k, std::move(x));  // outputs, max_components, post, ...: the later layer replaces
          }
        }
      }
    } else if (key == "vendors" || key == "dispatch" || key == "value_rules" || key == "examples") {
      if (v.k != Val::K::seq) wrong(key == "vendors" ? "/vendors" : key == "dispatch" ? "/dispatch" : key == "value_rules" ? "/value_rules" : "/examples");
      Val* l = acc.get(key);
      if (!l) {
        acc.set(key, Val::array());
        l = acc.get(key);
      }
      Merger m{file, "/" + key};
      m.apply(l->seq, v.seq, false);
    } else if (key == "coding") {
      if (v.k != Val::K::seq) wrong("/coding");
      Val* l = acc.get("coding");
      if (!l) {
        acc.set("coding", std::move(v));
        continue;
      }
      for (Val& e : v.seq) l->seq.push_back(std::move(e));  // same id again = an overlay of the earlier table
    } else {
      acc.set(key, std::move(v));  // name, profile_format, tz and unknown keys: the later layer wins
    }
  }
}

// ---- canonical JSON ----------------------------------------------------------------------------------------------------

void json_string(const std::string& s, std::string& out) {
  out.push_back('"');
  for (unsigned char c : s) {
    switch (c) {
      case '"': out += "\\\""; break;
      case '\\': out += "\\\\"; break;
      case '\n': out += "\\n"; break;
      case '\r': out += "\\r"; break;
      case '\t': out += "\\t"; break;
      default:
        if (c < 0x20) {
          static const char* hex = "0123456789abcdef";
          out += "\\u00";
          out.push_back(hex[c >> 4]);
          out.push_back(hex[c & 15]);
        } else {
          out.push_back(static_cast<char>(c));
        }
    }
  }
  out.push_back('"');
}

// Object members are sorted bytewise, except the members of `take` and `set`, whose order is meaning (assignment order).
void emit(const Val& v, std::string& out, bool keep_order) {
  switch (v.k) {
    case Val::K::str: json_string(v.s, out); break;
    case Val::K::integer: out += std::to_string(v.i); break;
    case Val::K::boolean: out += v.b ? "true" : "false"; break;
    case Val::K::seq: {
      out.push_back('[');
      for (std::size_t i = 0; i < v.seq.size(); ++i) {
        if (i) out.push_back(',');
        emit(v.seq[i], out, false);
      }
      out.push_back(']');
      break;
    }
    case Val::K::map: {
      std::vector<const std::pair<std::string, Val>*> m;
      for (const auto& e : v.map) m.push_back(&e);
      if (!keep_order)
        std::stable_sort(m.begin(), m.end(), [](const auto* a, const auto* b) { return a->first < b->first; });
      out.push_back('{');
      for (std::size_t i = 0; i < m.size(); ++i) {
        if (i) out.push_back(',');
        json_string(m[i]->first, out);
        out.push_back(':');
        emit(m[i]->second, out, (m[i]->first == "take" || m[i]->first == "set") && m[i]->second.k == Val::K::map);
      }
      out.push_back('}');
      break;
    }
  }
}

// ---- layer resolution ------------------------------------------------------------------------------------------------

bool layer_name_ok(const std::string& n) {
  if (n.empty() || n.front() == '/' || n.back() == '/') return false;
  for (char c : n)
    if (!(std::isalnum(static_cast<unsigned char>(c)) || c == '_' || c == '-' || c == '.' || c == '/')) return false;
  std::size_t pos = 0;
  while (pos <= n.size()) {  // no empty, "." or ".." segment
    const std::size_t e = n.find('/', pos);
    const std::string seg = n.substr(pos, e == std::string::npos ? std::string::npos : e - pos);
    if (seg.empty() || seg == "." || seg == "..") return false;
    if (e == std::string::npos) break;
    pos = e + 1;
  }
  return true;
}

struct Resolver_ {
  std::vector<std::string> dirs;
  std::vector<std::string> stack;
  std::set<std::string> applied;
  std::vector<std::string> layers;
  Val acc = Val::object();

  [[noreturn]] static void fail(const char* code, const std::string& file, const std::string& path) {
    ToolError e;
    e.code = code;
    e.file = file;
    e.path = path;
    throw Throw{e};
  }

  void layer(const std::string& file, const std::string& display, bool root) {
    std::error_code ec;
    const std::string canon = fs::weakly_canonical(file, ec).string();
    if (std::find(stack.begin(), stack.end(), canon) != stack.end()) fail("extends_cycle", file, "/extends");
    if (!applied.insert(canon).second) return;  // already merged through another path
    stack.push_back(canon);

    YAML::Node n;
    try {
      n = YAML::LoadFile(file);
    } catch (const YAML::BadFile&) {
      fail("unreadable_file", file, "");
    } catch (const YAML::Exception& e) {
      ToolError te;
      te.code = "yaml_syntax";
      te.file = file;
      te.detail = "line " + std::to_string(e.mark.line + 1) + " column " + std::to_string(e.mark.column + 1);
      throw Throw{te};
    }
    Val doc = Conv(file).doc(n);

    if (Val* ex = doc.get("extends")) {
      if (ex->k != Val::K::seq) fail("wrong_type", file, "/extends");
      for (std::size_t i = 0; i < ex->seq.size(); ++i) {
        const Val& e = ex->seq[i];
        const std::string where = "/extends/" + std::to_string(i);
        if (e.k != Val::K::str || !layer_name_ok(e.s)) fail("unknown_extends", file, where);
        std::string found;
        std::vector<std::string> cand;
        cand.push_back(fs::path(file).parent_path().string());
        cand.insert(cand.end(), dirs.begin(), dirs.end());
        for (const std::string& d : cand) {
          const fs::path p = fs::path(d.empty() ? "." : d) / (e.s + ".yaml");
          if (fs::is_regular_file(p, ec)) {
            found = p.string();
            break;
          }
        }
        if (found.empty()) fail("unknown_extends", file, where);
        layer(found, e.s, false);
      }
    }
    std::string name = display;
    if (root) {
      const Val* nm = doc.get("name");
      name = nm && nm->k == Val::K::str ? nm->s : fs::path(file).stem().string();
    }
    // The root layer over base layers is a site profile: it names its own tz (ISS-119); extended layers may omit it.
    const bool site_without_tz = root && doc.get("extends") && !doc.get("tz");  // frugal: REQ-020
    merge_layer(acc, std::move(doc), file);
    if (site_without_tz) fail("missing_key", file, "/tz");
    layers.push_back(std::move(name));
    stack.pop_back();
  }
};

std::vector<std::string> default_dirs(const std::string& root_file, const Options& opt) {
  if (!opt.search_dirs.empty()) return opt.search_dirs;
  fs::path d = fs::path(root_file).parent_path();
  if (d.empty()) d = ".";
  return {d.string(), (d / "..").string()};  // the file's directory and its parent (profiles/ for profiles/sites/x.yaml)
}

ToolError from_profile_error(const SiteError& pe) {
  ToolError e;
  e.code = site_err_name(pe.code);
  e.path = pe.path;
  if (pe.code == SiteErr::json_syntax) e.detail = pe.json_error;
  return e;
}

// frugal: ISS-403  the pin loader's code and path, as before (the coding_* names are tool codes)
ToolError from_pin_error(const PinError& pe) {
  ToolError e;
  e.code = pe.code;
  e.path = pe.path;
  return e;
}

}  // namespace

// ---- public API -------------------------------------------------------------------------------------------------------

// frugal: DES-020
// frugal: REQ-019
ToolError compile_yaml(const std::string& path, const Options& opt, Compiled& c) {
  try {
    Resolver_ r;
    r.dirs = default_dirs(path, opt);
    r.layer(path, "", true);
    Val& acc = r.acc;
    if (!acc.get("profile_format")) {
      Val one;
      one.k = Val::K::integer;
      one.i = kProfileFormat;
      acc.set("profile_format", std::move(one));
    }
    Val ly = Val::array();
    for (const std::string& n : r.layers) ly.seq.push_back(Val::str(n));
    acc.set("layers", std::move(ly));
    c.layers = r.layers;
    // frugal: ISS-286  the compiled JSON carries no examples; they travel in c.examples_doc for the tool
    c.examples_doc.clear();
    if (const Val* ex = acc.get("examples")) {
      c.examples_doc = "{\"examples\":";
      emit(*ex, c.examples_doc, false);
      c.examples_doc.push_back('}');
      acc.erase("examples");
    }
    c.json.clear();
    emit(acc, c.json, false);
    c.json.push_back('\n');
    return {};
  } catch (const Throw& t) {
    return t.e;
  }
}

// Parses the examples of `doc`; runs them when asked. frugal: ISS-286
static ToolError finish_examples(Compiled& c, std::string_view doc, const Options& opt) {
  c.examples.clear();
  c.examples_run = 0;
  if (doc.empty()) return {};
  if (ToolError e = parse_examples(*c.profile, doc, c.examples); !e.ok()) return e;
  if (!opt.run_examples) return {};
  c.examples_run = c.examples.size();
  const std::vector<ExampleFailure> fails = check_examples(c.profile, c.examples);
  if (fails.empty()) return {};
  ToolError e;
  e.code = "example_mismatch";
  e.path = "/examples/" + std::to_string(fails.front().index);
  e.detail = c.examples[fails.front().index].id;
  return e;
}

// frugal: REQ-019
// frugal: REQ-038
ToolError check_yaml(const std::string& path, const Options& opt, Compiled& c) {
  if (ToolError e = compile_yaml(path, opt, c); !e.ok()) return e;
  LoadResult lr = load_site(c.json);
  if (!lr.ok()) return from_profile_error(lr.error);
  c.profile = lr.site;
  const std::vector<std::string> dirs = default_dirs(path, opt);
  LoadedCoding lc;
  if (PinError pe = load_pinned_coding(*c.profile, dirs, lc); !pe.ok()) return from_pin_error(pe);
  return finish_examples(c, c.examples_doc, opt);
}

ToolError load_any(const std::string& path, const Options& opt, Compiled& c) {
  if (path.size() > 5 && path.compare(path.size() - 5, 5, ".json") == 0) {
    std::ifstream f(path, std::ios::binary);
    if (!f) {
      ToolError e;
      e.code = "unreadable_file";
      e.file = path;
      return e;
    }
    c.json.assign(std::istreambuf_iterator<char>(f), {});
    LoadResult lr = load_site(c.json);
    if (!lr.ok()) {
      ToolError e = from_profile_error(lr.error);
      e.file = path;
      return e;
    }
    c.profile = lr.site;
    const fs::path d = fs::path(path).parent_path();
    LoadedCoding lc;
    std::vector<std::string> dirs = opt.search_dirs;
    if (dirs.empty()) dirs = {d.empty() ? "." : d.string(), (d / "..").string()};
    if (PinError pe = load_pinned_coding(*c.profile, dirs, lc); !pe.ok()) return from_pin_error(pe);
    c.examples_doc = c.json;  // frugal: ISS-286  a compiled JSON may still carry `examples` (older files)
    ToolError e = finish_examples(c, c.examples_doc, opt);
    if (!e.ok()) e.file = path;
    return e;
  }
  return check_yaml(path, opt, c);
}

// frugal: ISS-286
// frugal: REQ-019
ToolError parse_examples(const Site& p, std::string_view doc, std::vector<Example>& out) {
  using json::Kind;
  using json::Value;
  out.clear();
  ToolError err;
  std::string path = "/examples";
  auto fail = [&](SiteErr c) {
    if (err.ok()) {
      err.code = site_err_name(c);
      err.path = path;
    }
    return false;
  };
  // Optional string member; path gets /key while reading. Returns false only on an error.
  auto opt_string = [&](Value obj, const char* key, std::string& dst, bool& present, bool nonempty) {
    present = false;
    const Value v = obj.find(key);
    if (!v) return true;
    const std::size_t n = path.size();
    path += std::string("/") + key;
    bool ok = v.kind() == Kind::string ? true : fail(SiteErr::wrong_type);
    if (ok && nonempty && v.as_string().empty()) ok = fail(SiteErr::bad_value);
    if (ok) {
      dst = std::string(v.as_string());
      present = true;
      path.resize(n);
    }
    return ok;
  };
  json::Document d;
  if (!d.parse(doc).ok()) {
    err.code = "json_syntax";
    return err;
  }
  const Value root = d.root();
  const Value list = root ? root.find("examples") : Value();
  if (!list) return {};
  if (list.kind() != Kind::array) {
    fail(SiteErr::wrong_type);
    return err;
  }
  std::unordered_set<std::string> ids;
  std::size_t i = 0;
  bool ok = true;
  list.each([&](Value e) {
    if (!ok) return;
    const std::size_t base = path.size();
    path += "/" + std::to_string(i++);
    auto done = [&](bool r) {
      ok = r;
      if (r) path.resize(base);
    };
    if (e.kind() != Kind::object) return done(fail(SiteErr::wrong_type));
    {
      static constexpr std::string_view allowed[] = {"id", "set", "in", "code", "rule", "out"};
      std::size_t k = 0;
      e.each_member([&](std::string_view key, Value) {
        if (err.ok() && std::find(std::begin(allowed), std::end(allowed), key) == std::end(allowed)) {
          path += "/[" + std::to_string(k) + "]";
          fail(SiteErr::unknown_key);
        }
        ++k;
      });
      if (!err.ok()) return done(false);
    }
    Example x;
    std::string set_name;
    bool present;
    if (!opt_string(e, "id", x.id, present, true)) return done(false);
    if (present && !ids.insert(x.id).second) {
      path += "/id";
      return done(fail(SiteErr::duplicate_id));
    }
    if (!opt_string(e, "set", set_name, present, true)) return done(false);
    if (!present) {
      path += "/set";
      return done(fail(SiteErr::missing_key));
    }
    for (std::size_t r = 0; r < p.recipes.size(); ++r)
      if (p.recipes[r].name == set_name) x.set = static_cast<std::uint32_t>(r);
    if (x.set == kNone) {
      path += "/set";
      return done(fail(SiteErr::unknown_recipe));
    }
    if (!opt_string(e, "in", x.input, present, false)) return done(false);  // "in" may be empty (the empty-field case)
    if (!present) {
      path += "/in";
      return done(fail(SiteErr::missing_key));
    }
    if (!opt_string(e, "code", x.expect_code, present, true)) return done(false);
    if (present && x.expect_code != "ok" && x.expect_code != "no_match" && x.expect_code != "rule_failed") {
      path += "/code";
      return done(fail(SiteErr::bad_value));
    }
    if (!present) x.expect_code = "ok";
    if (!opt_string(e, "rule", x.expect_rule, present, true)) return done(false);
    if (const Value o = e.find("out")) {
      path += "/out";
      if (o.kind() != Kind::object) return done(fail(SiteErr::wrong_type));
      std::size_t j = 0;
      bool oo = true;
      o.each_member([&](std::string_view name, Value val) {
        if (!oo) return;
        const std::size_t n = path.size();
        path += "/[" + std::to_string(j++) + "]";
        const std::uint32_t idx = p.recipes[x.set].output_index(name);
        if (idx == kNone) {
          oo = fail(SiteErr::undefined_output);
        } else if (val.kind() != Kind::string) {
          oo = fail(SiteErr::wrong_type);
        } else {
          x.out.emplace_back(idx, std::string(val.as_string()));
          path.resize(n);
        }
      });
      if (!oo) return done(false);
    }
    out.push_back(std::move(x));
    done(true);
  });
  return err;
}

// frugal: DES-021
std::vector<ExampleFailure> check_examples(std::shared_ptr<const Site> profile, const std::vector<Example>& examples) {
  std::vector<ExampleFailure> bad;
  Resolver r(profile, 0);
  for (std::size_t i = 0; i < examples.size(); ++i) {
    const Example& x = examples[i];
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

// frugal: REQ-039
ToolError run_examples(const Compiled& c, const Options&, std::vector<ExampleFailure>& fails) {
  fails = check_examples(c.profile, c.examples);
  return {};
}

}  // namespace hl7core::profile_tool
