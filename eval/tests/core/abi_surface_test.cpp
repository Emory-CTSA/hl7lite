// C ABI surface lock for hl7core_c.h (ISS-185, REQ-027). Dependency-free.
//
// The surface is rebuilt on every run from (1) the text of hl7core_c.h and hl7core_schema.h (function declarations
// with parameter names dropped, struct fields, enumerators, #define values), (2) a compiled probe (sizeof / alignof /
// offsetof of every struct) and (3) `nm` of the built library (exported hl7c_* symbols). It is compared with
// eval/tests/core/abi_surface.txt. Differences are classified: additive (new item) or breaking (removed/changed item);
// a changed HL7C_ABI_VERSION also fails until the snapshot is regenerated.
//
// usage: abi_surface_test check [LIB NM]      compare with the snapshot (LIB/NM: also check exported symbols)
//        abi_surface_test update [--allow-breaking] [LIB NM]   rewrite the snapshot (refuses breaking changes
//                                              without an ABI version bump unless --allow-breaking)
//        abi_surface_test selftest            in-process negative test: altered snapshots must be reported
//        abi_surface_test compat [--selftest] CLIENT PINNED_HDR PINNED_SCHEMA [LIB NM]
//                                             ISS-186: the surface of the PINNED baseline header (eval/tests/core/compat/abiN/;
//                                             struct layouts from `CLIENT layout`, compiled against it) must still exist in the live
//                                             header (and LIB's exports) unchanged; new items are fine (additive), removed or
//                                             changed items are BREAKING. --selftest: altered live surfaces must be reported.
#include <cstddef>
#include "hl7core/testing/source_root.hpp"
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iostream>
#include <map>
#include <regex>
#include <set>
#include <sstream>
#include <string>
#include <vector>

#include "hl7core/cabi/hl7core_c.h"


namespace {

using Surface = std::map<std::string, std::string>;   // "category key" -> value; map order = snapshot order

std::string slurp(const std::string& path) {
  std::ifstream f(path, std::ios::binary);
  if (!f) {
    std::cerr << "abi_surface: cannot read " << path << "\n";
    std::exit(2);
  }
  std::stringstream ss;
  ss << f.rdbuf();
  return ss.str();
}

std::string strip_comments(const std::string& s) {
  std::string out;
  for (size_t i = 0; i < s.size();) {
    if (s.compare(i, 2, "/*") == 0) {
      size_t e = s.find("*/", i + 2);
      i = e == std::string::npos ? s.size() : e + 2;
      out += ' ';
    } else if (s.compare(i, 2, "//") == 0) {
      while (i < s.size() && s[i] != '\n') ++i;
    } else {
      out += s[i++];
    }
  }
  return out;
}

std::string trim(const std::string& s) {
  size_t b = s.find_first_not_of(" \t\r\n"), e = s.find_last_not_of(" \t\r\n");
  return b == std::string::npos ? "" : s.substr(b, e - b + 1);
}

bool is_id(char c) { return std::isalnum(static_cast<unsigned char>(c)) || c == '_'; }

// Identifier / '*' tokens joined canonically: "const char* const*".
std::vector<std::string> tokens(const std::string& s) {
  std::vector<std::string> t;
  for (size_t i = 0; i < s.size();) {
    if (is_id(s[i])) {
      size_t j = i;
      while (j < s.size() && is_id(s[j])) ++j;
      t.push_back(s.substr(i, j - i));
      i = j;
    } else {
      if (s[i] == '*' || s[i] == '[' || s[i] == ']') t.push_back(std::string(1, s[i]));
      ++i;
    }
  }
  return t;
}

std::string join(const std::vector<std::string>& t, size_t n) {
  std::string out;
  for (size_t i = 0; i < n; ++i) {
    bool word = is_id(t[i][0]);
    if (i > 0 && word && t[i - 1] != "[") out += ' ';
    out += t[i];
  }
  return out;
}

// "int32_t col" -> "int32_t"; "const char* const* kinds" -> "const char* const*"; "void" -> "void".
std::string drop_param_name(const std::string& p) {
  auto t = tokens(p);
  size_t n = t.size();
  if (n >= 2 && is_id(t[n - 1][0]) && (t[n - 2] == "*" || is_id(t[n - 2][0]))) --n;
  return join(t, n);
}

std::string normalize_params(const std::string& list);

// One parameter: a function pointer "void (*fn)(void*, const char*)" -> "void (*)(void*, const char*)"; else drop_param_name.
std::string normalize_param(const std::string& p) {
  size_t star = p.find("(*");
  if (star == std::string::npos) return drop_param_name(p);
  size_t close = p.find(')', star), lp = p.find('(', close), rp = p.rfind(')');
  if (close == std::string::npos || lp == std::string::npos || rp < lp) return drop_param_name(p);
  return join(tokens(p.substr(0, star)), tokens(p.substr(0, star)).size()) + " (*)(" +
         normalize_params(p.substr(lp + 1, rp - lp - 1)) + ")";
}

// Split at paren depth 0 only (a callback parameter's own commas stay inside it), normalize each, join with ", ".
std::string normalize_params(const std::string& list) {
  std::string out, cur;
  int depth = 0;
  auto flush = [&] { out += (out.empty() ? "" : ", ") + normalize_param(cur); cur.clear(); };
  for (char c : list) {
    if (c == '(') ++depth;
    else if (c == ')') --depth;
    if (c == ',' && depth == 0) flush();
    else cur += c;
  }
  flush();
  return out;
}

// frugal: ISS-185
Surface header_surface(const std::string& hdr_path, const std::string& schema_path, bool with_defines_and_funcs) {
  Surface s;
  for (const auto& path : {hdr_path, schema_path}) {
    bool main_hdr = path == hdr_path;
    std::string text = strip_comments(slurp(path));
    std::string pp, body;   // preprocessor lines / the rest
    std::istringstream is(text);
    for (std::string line; std::getline(is, line);) {
      (trim(line).rfind('#', 0) == 0 ? pp : body) += line + "\n";
    }
    if (main_hdr) {
      std::regex def(R"(#\s*define\s+(\w+)[ \t]+([^\n]*))");
      for (std::sregex_iterator it(pp.begin(), pp.end(), def), end; it != end; ++it) {
        std::string name = (*it)[1], val = trim((*it)[2]);
        if (name == "HL7C_ABI_VERSION") s["abi_version"] = val;
        else if (name != "HL7C_API" && with_defines_and_funcs) s["define " + name] = val;
      }
    }
    std::regex en(R"(typedef\s+enum\s+(\w+)\s*\{([^}]*)\}\s*(\w+)\s*;)");
    for (std::sregex_iterator it(body.begin(), body.end(), en), end; it != end; ++it) {
      std::string ename = (*it)[1], list = (*it)[2];
      s["enum " + ename] = "";
      std::istringstream ls(list);
      for (std::string item; std::getline(ls, item, ',');) {
        item = trim(item);
        if (item.empty()) continue;
        size_t eq = item.find('=');
        std::string n = trim(item.substr(0, eq)), v = eq == std::string::npos ? "?" : trim(item.substr(eq + 1));
        s["enumerator " + ename + "." + n] = v;
      }
    }
    if (!main_hdr) continue;
    std::regex st(R"(typedef\s+struct\s+(\w+)\s*\{([^}]*)\}\s*(\w+)\s*;)");
    for (std::sregex_iterator it(body.begin(), body.end(), st), end; it != end; ++it) {
      std::string sname = (*it)[1], fields = (*it)[2];
      s["struct " + sname] = "";
      std::istringstream fs(fields);
      for (std::string decl; std::getline(fs, decl, ';');) {
        decl = trim(decl);
        if (decl.empty()) continue;
        // frugal: REQ-084  a function-pointer field "int32_t (*load)(void* ctx, ...)": name load, type "int32_t (*)(void*, ...)"
        if (size_t fp = decl.find("(*"); fp != std::string::npos) {
          size_t close = decl.find(')', fp);
          s["field " + sname + "." + trim(decl.substr(fp + 2, close - fp - 2))] = normalize_param(decl);
          continue;
        }
        std::vector<std::string> parts;
        std::istringstream ds(decl);
        for (std::string p; std::getline(ds, p, ',');) parts.push_back(p);
        auto t = tokens(parts[0]);
        // "type name" or "type name[256]": the name is the last identifier before an optional [N]
        size_t nm = t.size();
        std::string suffix;
        size_t br = decl.find('[');
        if (br != std::string::npos) {
          suffix = decl.substr(br, decl.find(']', br) - br + 1);
          t = tokens(parts[0].substr(0, parts[0].find('[')));
          nm = t.size();
        }
        std::string type = join(t, nm - 1) + suffix;
        s["field " + sname + "." + t[nm - 1]] = type;
        for (size_t i = 1; i < parts.size(); ++i) s["field " + sname + "." + trim(parts[i])] = type;
      }
    }
    std::regex opaque(R"(typedef\s+struct\s+(\w+)\s+(\w+)\s*;)");
    for (std::sregex_iterator it(body.begin(), body.end(), opaque), end; it != end; ++it)
      s["opaque " + std::string((*it)[1])] = "";
    if (!with_defines_and_funcs) continue;
    std::regex fn(R"(HL7C_API\s+([^;{]*);)");
    for (std::sregex_iterator it(body.begin(), body.end(), fn), end; it != end; ++it) {
      std::string d = (*it)[1];
      size_t lp = d.find('('), rp = d.rfind(')');
      auto head = tokens(d.substr(0, lp));
      std::string name = head.back(), ret = join(head, head.size() - 1);
      std::string params = normalize_params(d.substr(lp + 1, rp - lp - 1));
      s["func " + name] = ret + " (" + params + ")";
    }
  }
  return s;
}

#define F(S, f) {#f, offsetof(S, f)}
struct Probe {
  const char* name;
  size_t size, align;
  std::vector<std::pair<const char*, size_t>> fields;
};

// Every struct of the header must be listed here with all its fields (checked against the header text).
std::vector<Probe> probes() {
  return {
      {"hl7c_status", sizeof(hl7c_status), alignof(hl7c_status), {F(hl7c_status, code), F(hl7c_status, position)}},
      {"hl7c_span", sizeof(hl7c_span), alignof(hl7c_span), {F(hl7c_span, ptr), F(hl7c_span, len), F(hl7c_span, elem_size)}},
      {"hl7c_column_desc", sizeof(hl7c_column_desc), alignof(hl7c_column_desc),
       {F(hl7c_column_desc, name), F(hl7c_column_desc, type), F(hl7c_column_desc, elem_type), F(hl7c_column_desc, nullable),
        F(hl7c_column_desc, is_list), F(hl7c_column_desc, child_count), F(hl7c_column_desc, elem_width)}},
      {"hl7c_column_spec", sizeof(hl7c_column_spec), alignof(hl7c_column_spec),
       {F(hl7c_column_spec, name), F(hl7c_column_spec, type), F(hl7c_column_spec, elem_type), F(hl7c_column_spec, nullable)}},
      {"hl7c_site_error", sizeof(hl7c_site_error), alignof(hl7c_site_error),
       {F(hl7c_site_error, code), F(hl7c_site_error, name), F(hl7c_site_error, offset), F(hl7c_site_error, path)}},
      {"hl7c_kind_info", sizeof(hl7c_kind_info), alignof(hl7c_kind_info),
       {F(hl7c_kind_info, name), F(hl7c_kind_info, record), F(hl7c_kind_info, family), F(hl7c_kind_info, record_id)}},
      {"hl7c_outcome", sizeof(hl7c_outcome), alignof(hl7c_outcome),
       {F(hl7c_outcome, kind), F(hl7c_outcome, kind_len), F(hl7c_outcome, control_id), F(hl7c_outcome, control_id_len),
        F(hl7c_outcome, error), F(hl7c_outcome, rows), F(hl7c_outcome, visit_to_bed), F(hl7c_outcome, warn)}},
      {"hl7c_validate_issue", sizeof(hl7c_validate_issue), alignof(hl7c_validate_issue),   // ABI 8 (REQ-076)
       {F(hl7c_validate_issue, segment), F(hl7c_validate_issue, offset), F(hl7c_validate_issue, field), F(hl7c_validate_issue, code),
        F(hl7c_validate_issue, reserved)}},
      // ABI 10: the ADT store (REQ-084)
      {"hl7c_text", sizeof(hl7c_text), alignof(hl7c_text), {F(hl7c_text, ptr), F(hl7c_text, len)}},
      {"hl7c_adt_position", sizeof(hl7c_adt_position), alignof(hl7c_adt_position),
       {F(hl7c_adt_position, committed), F(hl7c_adt_position, has_msh_time), F(hl7c_adt_position, source_offset),
        F(hl7c_adt_position, msh_time_ns), F(hl7c_adt_position, control_id), F(hl7c_adt_position, seq)}},
      {"hl7c_adt_time_last", sizeof(hl7c_adt_time_last), alignof(hl7c_adt_time_last),   // ISS-551
       {F(hl7c_adt_time_last, present), F(hl7c_adt_time_last, outcome), F(hl7c_adt_time_last, flags),
        F(hl7c_adt_time_last, fold_seconds), F(hl7c_adt_time_last, msh3), F(hl7c_adt_time_last, msh4), F(hl7c_adt_time_last, msh7),
        F(hl7c_adt_time_last, msh10), F(hl7c_adt_time_last, a_ns), F(hl7c_adt_time_last, first_ns), F(hl7c_adt_time_last, pre_ns),
        F(hl7c_adt_time_last, pre_s)}},
      {"hl7c_adt_meta", sizeof(hl7c_adt_meta), alignof(hl7c_adt_meta),
       {F(hl7c_adt_meta, format_version), F(hl7c_adt_meta, visit_id_source_count), F(hl7c_adt_meta, hash_rule),
        F(hl7c_adt_meta, visit_id_sources), F(hl7c_adt_meta, position), F(hl7c_adt_meta, time_last)}},
      {"hl7c_adt_group", sizeof(hl7c_adt_group), alignof(hl7c_adt_group),
       {F(hl7c_adt_group, kind), F(hl7c_adt_group, reserved), F(hl7c_adt_group, surviving), F(hl7c_adt_group, aliases),
        F(hl7c_adt_group, alias_count)}},
      {"hl7c_adt_bed", sizeof(hl7c_adt_bed), alignof(hl7c_adt_bed),
       {F(hl7c_adt_bed, hospital), F(hl7c_adt_bed, unit), F(hl7c_adt_bed, id), F(hl7c_adt_bed, raw)}},
      {"hl7c_adt_placement", sizeof(hl7c_adt_placement), alignof(hl7c_adt_placement),
       {F(hl7c_adt_placement, visit), F(hl7c_adt_placement, patient), F(hl7c_adt_placement, account), F(hl7c_adt_placement, bed),
        F(hl7c_adt_placement, time_ns), F(hl7c_adt_placement, has_time), F(hl7c_adt_placement, source),
        F(hl7c_adt_placement, placeholder), F(hl7c_adt_placement, indexed)}},
      {"hl7c_adt_closed", sizeof(hl7c_adt_closed), alignof(hl7c_adt_closed),
       {F(hl7c_adt_closed, visit), F(hl7c_adt_closed, patient), F(hl7c_adt_closed, account), F(hl7c_adt_closed, bed),
        F(hl7c_adt_closed, start_time_ns), F(hl7c_adt_closed, end_time_ns), F(hl7c_adt_closed, has_start_time),
        F(hl7c_adt_closed, source), F(hl7c_adt_closed, placeholder), F(hl7c_adt_closed, tombstone), F(hl7c_adt_closed, seq)}},
      {"hl7c_adt_top", sizeof(hl7c_adt_top), alignof(hl7c_adt_top),
       {F(hl7c_adt_top, source), F(hl7c_adt_top, has_t1), F(hl7c_adt_top, has_t2), F(hl7c_adt_top, reserved), F(hl7c_adt_top, t1),
        F(hl7c_adt_top, t2)}},
      {"hl7c_adt_time", sizeof(hl7c_adt_time), alignof(hl7c_adt_time),   // ISS-551
       {F(hl7c_adt_time, msh3), F(hl7c_adt_time, msh4), F(hl7c_adt_time, flags), F(hl7c_adt_time, reserved), F(hl7c_adt_time, last_ns),
        F(hl7c_adt_time, sticky_s), F(hl7c_adt_time, delay_ns), F(hl7c_adt_time, delay_at_ns), F(hl7c_adt_time, gap_ns),
        F(hl7c_adt_time, gap_at_ns), F(hl7c_adt_time, content_ns), F(hl7c_adt_time, content_s)}},
      {"hl7c_adt_sink", sizeof(hl7c_adt_sink), alignof(hl7c_adt_sink),
       {F(hl7c_adt_sink, lib), F(hl7c_adt_sink, meta), F(hl7c_adt_sink, group), F(hl7c_adt_sink, placement), F(hl7c_adt_sink, closed),
        F(hl7c_adt_sink, top), F(hl7c_adt_sink, time)}},
      {"hl7c_adt_store", sizeof(hl7c_adt_store), alignof(hl7c_adt_store),
       {F(hl7c_adt_store, size), F(hl7c_adt_store, reserved), F(hl7c_adt_store, ctx), F(hl7c_adt_store, save_begin),
        F(hl7c_adt_store, put_group), F(hl7c_adt_store, put_placement), F(hl7c_adt_store, put_top), F(hl7c_adt_store, save_end),
        F(hl7c_adt_store, load), F(hl7c_adt_store, find_group), F(hl7c_adt_store, put_merge), F(hl7c_adt_store, put_closed),
        F(hl7c_adt_store, find_closed), F(hl7c_adt_store, rollback_closed), F(hl7c_adt_store, put_time),
        F(hl7c_adt_store, rollback_groups)}},
  };
}

std::vector<std::string> exported(const std::string& lib, const std::string& nm) {
  bool archive = lib.size() > 2 && lib.compare(lib.size() - 2, 2, ".a") == 0;
  std::string cmd = nm + (archive ? " -g --defined-only " : " -D --defined-only ") + lib + " 2>&1";
  FILE* p = popen(cmd.c_str(), "r");
  std::vector<std::string> out;
  if (!p) return out;
  char buf[512];
  while (fgets(buf, sizeof buf, p)) {
    std::istringstream ls(buf);
    std::string addr, type, name;
    if ((ls >> addr >> type >> name) && type.size() == 1 && std::strchr("TDBR", type[0]) && name.rfind("hl7c_", 0) == 0)
      out.push_back(name);
  }
  pclose(p);
  return out;
}

// Defined dynamic symbols of a shared library that are not hl7c_* (ISS-312: libhl7core-c exports the C ABI only). Version nodes
// (type A) are not symbols of the code. An archive has no dynamic table: empty.
// frugal: ISS-312
std::vector<std::string> foreign_exports(const std::string& lib, const std::string& nm) {
  std::vector<std::string> out;
  if (lib.size() > 2 && lib.compare(lib.size() - 2, 2, ".a") == 0) return out;
  FILE* p = popen((nm + " -D --defined-only " + lib + " 2>&1").c_str(), "r");
  if (!p) return out;
  char buf[512];
  while (fgets(buf, sizeof buf, p)) {
    std::istringstream ls(buf);
    std::string addr, type, name;
    if ((ls >> addr >> type >> name) && type.size() == 1 && type != "A" && name.rfind("hl7c_", 0) != 0) out.push_back(name);
  }
  pclose(p);
  return out;
}

// Problems that are not drift of the surface (probe out of date, exports differ from the header).
// frugal: ISS-185
Surface current_surface(const std::string& lib, const std::string& nm, std::vector<std::string>& problems) {
  Surface s = header_surface(HL7C_ABI_HEADER, HL7C_ABI_SCHEMA_HEADER, true);
  // layouts from the compiled probe, cross-checked with the parsed struct fields
  std::set<std::string> probed;
  for (const auto& p : probes()) {
    probed.insert(p.name);
    s["layout " + std::string(p.name)] = "size " + std::to_string(p.size) + " align " + std::to_string(p.align);
    std::set<std::string> pf;
    for (const auto& f : p.fields) {
      s["offset " + std::string(p.name) + "." + f.first] = std::to_string(f.second);
      pf.insert(f.first);
    }
    std::string prefix = "field " + std::string(p.name) + ".";
    std::set<std::string> hf;
    for (auto it = s.lower_bound(prefix); it != s.end() && it->first.rfind(prefix, 0) == 0; ++it)
      hf.insert(it->first.substr(prefix.size()));
    if (hf != pf) problems.push_back("probe table of " + std::string(p.name) + " does not list the header's fields: update probes() in abi_surface_test.cpp");
  }
  for (const auto& kv : s)
    if (kv.first.rfind("struct ", 0) == 0 && !probed.count(kv.first.substr(7)))
      problems.push_back("struct " + kv.first.substr(7) + " has no entry in probes() (abi_surface_test.cpp)");
  if (std::to_string(HL7C_ABI_VERSION) != s["abi_version"]) problems.push_back("HL7C_ABI_VERSION parse mismatch");
  if (!lib.empty()) {
    std::set<std::string> ex;
    for (auto& n : exported(lib, nm)) ex.insert(n);
    if (ex.empty()) problems.push_back("no hl7c_* symbols found in " + lib + " (nm failed?)");
    for (const auto& n : ex)
      if (!s.count("func " + n)) problems.push_back("exported but not declared in hl7core_c.h: " + n);
    for (const auto& kv : s)
      if (kv.first.rfind("func ", 0) == 0 && !ex.count(kv.first.substr(5)) && !ex.empty())
        problems.push_back("declared in hl7core_c.h but not exported by the library: " + kv.first.substr(5));
    for (const auto& n : foreign_exports(lib, nm)) problems.push_back("shared library exports a non-hl7c_* symbol: " + n);
  }
  return s;
}

std::string render(const Surface& s) {
  std::string out =
      "# hl7core_c.h ABI surface (ISS-185). Generated; do not edit by hand.\n"
      "# Differences fail ctest `abi_surface`. Additive items: regenerate (cmake --build <dir> --target abi_surface_update)\n"
      "# and record them in docs/ABI_CHANGES.md. Removals / layout changes need an HL7C_ABI_VERSION bump.\n";
  for (const auto& kv : s) out += kv.first + " = " + kv.second + "\n";
  return out;
}

Surface parse_snapshot(const std::string& text) {
  Surface s;
  std::istringstream is(text);
  for (std::string line; std::getline(is, line);) {
    if (trim(line).empty() || line[0] == '#') continue;
    size_t eq = line.find(" = ");
    if (eq == std::string::npos) continue;
    s[line.substr(0, eq)] = line.substr(eq + 3);
  }
  return s;
}

enum class Verdict { Same, Additive, Breaking, VersionChanged };

struct Cmp {
  Verdict verdict = Verdict::Same;
  std::string report;
};

bool ends_with(const std::string& s, const std::string& e) { return s.size() >= e.size() && s.compare(s.size() - e.size(), e.size(), e) == 0; }

// frugal: ISS-185
Cmp compare(const Surface& snap, const Surface& cur) {
  Cmp r;
  bool breaking = false, additive = false;
  int shown = 0;
  auto note = [&](const std::string& m) {
    if (++shown <= 40) r.report += "  " + m + "\n";
  };
  for (const auto& kv : snap) {
    if (kv.first == "abi_version") continue;
    auto it = cur.find(kv.first);
    if (it == cur.end()) {
      breaking = true;
      note("- removed: " + kv.first + " = " + kv.second);
    } else if (it->second != kv.second) {
      // the kind count grows with every new kind: additive, like the kind itself
      bool count = ends_with(kv.first, "_COUNT");
      (count ? additive : breaking) = true;
      note("~ changed" + std::string(count ? " (count)" : "") + ": " + kv.first + ": " + kv.second + " -> " + it->second);
    }
  }
  for (const auto& kv : cur)
    if (kv.first != "abi_version" && !snap.count(kv.first)) {
      additive = true;
      note("+ added: " + kv.first + " = " + kv.second);
    }
  if (shown > 40) r.report += "  ... " + std::to_string(shown - 40) + " more\n";
  std::string sv = snap.count("abi_version") ? snap.at("abi_version") : "?", cv = cur.at("abi_version");
  if (sv != cv) {
    r.verdict = Verdict::VersionChanged;
    r.report = "ABI VERSION CHANGED: snapshot " + sv + ", header " + cv +
               ". Regenerate the snapshot (target abi_surface_update) and record the change in docs/ABI_CHANGES.md.\n" + r.report;
  } else if (breaking) {
    r.verdict = Verdict::Breaking;
    r.report = "BREAKING ABI change without an HL7C_ABI_VERSION bump (removed or changed item). Bump the version, then regenerate the "
               "snapshot and record it in docs/ABI_CHANGES.md; or revert.\n" + r.report;
  } else if (additive) {
    r.verdict = Verdict::Additive;
    r.report = "ADDITIVE ABI change (new item, version unchanged). If intended: regenerate the snapshot (target abi_surface_update) "
               "and record it in docs/ABI_CHANGES.md (additive in ABI " + cv + ").\n" + r.report;
  }
  return r;
}

int fail_problems(const std::vector<std::string>& problems) {
  for (const auto& p : problems) std::cerr << "abi_surface: PROBLEM: " << p << "\n";
  return problems.empty() ? 0 : 1;
}

// frugal: verifies ISS-185
int run_check(const std::string& lib, const std::string& nm) {
  std::vector<std::string> problems;
  Surface cur = current_surface(lib, nm, problems);
  if (int rc = fail_problems(problems)) return rc;
  Cmp c = compare(parse_snapshot(slurp(HL7C_ABI_SNAPSHOT)), cur);
  if (c.verdict == Verdict::Same) {
    std::cout << "abi_surface: ok (" << cur.size() << " items, ABI " << cur.at("abi_version") << (lib.empty() ? ", exports not checked" : "") << ")\n";
    return 0;
  }
  std::cerr << "abi_surface: FAIL\n" << c.report;
  return 1;
}

int run_update(bool allow_breaking, const std::string& lib, const std::string& nm) {
  std::vector<std::string> problems;
  Surface cur = current_surface(lib, nm, problems);
  if (int rc = fail_problems(problems)) return rc;
  std::ifstream have(HL7C_ABI_SNAPSHOT);
  if (have) {
    Cmp c = compare(parse_snapshot(slurp(HL7C_ABI_SNAPSHOT)), cur);
    if (c.verdict == Verdict::Breaking && !allow_breaking) {
      std::cerr << "abi_surface: refusing to record a breaking change without a version bump (use --allow-breaking)\n" << c.report;
      return 1;
    }
    if (c.verdict != Verdict::Same) std::cout << c.report;
  }
  std::ofstream(HL7C_ABI_SNAPSHOT, std::ios::binary) << render(cur);
  std::cout << "abi_surface: wrote " << HL7C_ABI_SNAPSHOT << " (" << cur.size() << " items)\n";
  return 0;
}

// frugal: verifies ISS-185
int run_selftest() {
  std::vector<std::string> problems;
  Surface cur = current_surface("", "", problems);
  if (int rc = fail_problems(problems)) return rc;
  Surface base = parse_snapshot(render(cur));   // render/parse round trip
  int bad = 0;
  auto expect = [&](const char* what, const Surface& snap, Verdict v) {
    Cmp c = compare(snap, cur);
    if (c.verdict != v) {
      std::cerr << "selftest FAIL: " << what << ": verdict " << static_cast<int>(c.verdict) << ", expected " << static_cast<int>(v) << "\n";
      ++bad;
    }
  };
  expect("identical", base, Verdict::Same);
  auto first = [&](const char* prefix) {
    for (const auto& kv : base)
      if (kv.first.rfind(prefix, 0) == 0) return kv.first;
    return std::string();
  };
  {   // the header gained a function: snapshot lacks it
    Surface s = base;
    s.erase(first("func "));
    expect("new function", s, Verdict::Additive);
  }
  {   // the header lost a function
    Surface s = base;
    s["func hl7c_removed_function"] = "void ()";
    expect("removed function", s, Verdict::Breaking);
  }
  {   // signature drift
    Surface s = base;
    s[first("func ")] = "int8_t (void*)";
    expect("signature change", s, Verdict::Breaking);
  }
  {   // struct layout drift
    Surface s = base;
    s[first("layout ")] = "size 1 align 1";
    expect("layout change", s, Verdict::Breaking);
    s = base;
    s[first("offset ")] = "999";
    expect("offset change", s, Verdict::Breaking);
  }
  {   // enumerator / define value drift
    Surface s = base;
    s[first("enumerator ")] = "12345";
    expect("enumerator change", s, Verdict::Breaking);
    s = base;
    s[first("define ")] = "12345";
    expect("define change", s, Verdict::Breaking);
  }
  {   // version bump with an unchanged snapshot
    Surface s = base;
    s["abi_version"] = "0";
    expect("version mismatch", s, Verdict::VersionChanged);
  }
  {   // the report names the item
    Surface s = base;
    s["func hl7c_removed_function"] = "void ()";
    if (compare(s, cur).report.find("hl7c_removed_function") == std::string::npos) {
      std::cerr << "selftest FAIL: report does not name the removed item\n";
      ++bad;
    }
  }
  {   // function-pointer parameter: nested comma kept, callback parameter name dropped
    const std::string want = "hl7c_session*, void (*)(void*, const char*), void*";
    for (const char* cb : {"fn", "other_name"}) {
      std::string got = normalize_params(std::string("hl7c_session* s, void (*") + cb + ")(void* u, const char* m), void* ud");
      if (got != want) {
        std::cerr << "selftest FAIL: function-pointer parameter (" << cb << "): got '" << got << "'\n";
        ++bad;
      }
    }
  }
  if (bad == 0) std::cout << "abi_surface selftest: ok\n";
  return bad ? 1 : 0;
}

// The pinned baseline: header text + the layout lines printed by the client compiled against it.
// frugal: ISS-186
Surface pinned_surface(const std::string& client, const std::string& hdr, const std::string& schema, std::vector<std::string>& problems) {
  Surface s = header_surface(hdr, schema, true);
  FILE* p = popen((client + " layout 2>&1").c_str(), "r");
  std::string out;
  if (p) {
    char buf[512];
    while (fgets(buf, sizeof buf, p)) out += buf;
    if (pclose(p) != 0) problems.push_back("`" + client + " layout` failed: " + out);
  } else {
    problems.push_back("cannot run " + client);
  }
  for (const auto& kv : parse_snapshot(out)) s[kv.first] = kv.second;
  for (const auto& kv : s) {   // the client's frozen struct table must cover the pinned header exactly
    if (kv.first.rfind("struct ", 0) == 0 && !s.count("layout " + kv.first.substr(7)))
      problems.push_back("compat client prints no layout of " + kv.first.substr(7));
    if (kv.first.rfind("field ", 0) == 0 && !s.count("offset " + kv.first.substr(6)))
      problems.push_back("compat client prints no offset of " + kv.first.substr(6));
    if (kv.first.rfind("offset ", 0) == 0 && !s.count("field " + kv.first.substr(7)))
      problems.push_back("compat client prints an offset of a field the pinned header lacks: " + kv.first.substr(7));
  }
  return s;
}

// frugal: ISS-186
Cmp compat_compare(const Surface& pinned, const Surface& live) {
  Cmp c = compare(pinned, live);
  if (c.verdict == Verdict::Breaking || c.verdict == Verdict::VersionChanged)
    c.report = "COMPAT BREAK: a client built against the pinned header would fail against the live library/header.\n" +
               c.report.substr(c.report.find('\n') + 1);
  return c;
}

// frugal: verifies ISS-186
int run_compat(bool selftest, const std::string& client, const std::string& hdr, const std::string& schema, const std::string& lib,
               const std::string& nm) {
  std::vector<std::string> problems;
  Surface pinned = pinned_surface(client, hdr, schema, problems);
  Surface live = current_surface("", "", problems);   // live header text + live layout probe
  if (!lib.empty()) {   // every function the pinned header declares is still exported
    std::set<std::string> ex;
    for (auto& n : exported(lib, nm)) ex.insert(n);
    if (ex.empty()) problems.push_back("no hl7c_* symbols found in " + lib + " (nm failed?)");
    for (const auto& kv : pinned)
      if (kv.first.rfind("func ", 0) == 0 && !ex.count(kv.first.substr(5)) && !ex.empty())
        problems.push_back("pinned function not exported by the library: " + kv.first.substr(5));
  }
  if (int rc = fail_problems(problems)) return rc;
  if (selftest) {
    int bad = 0;
    auto expect = [&](const char* what, const Surface& l, Verdict v, const char* names) {
      Cmp c = compat_compare(pinned, l);
      if (c.verdict != v || (names && c.report.find(names) == std::string::npos)) {
        std::cerr << "compat selftest FAIL: " << what << ": verdict " << static_cast<int>(c.verdict) << "\n" << c.report;
        ++bad;
      }
    };
    auto first = [&](const Surface& m, const char* prefix) {
      for (const auto& kv : m)
        if (kv.first.rfind(prefix, 0) == 0) return kv.first;
      return std::string();
    };
    // frugal: ISS-245  the pinned surface against itself: an additive item in the live ABI (allowed, checked by the _surface test)
    // must not fail the selftest of the comparison
    expect("identical", pinned, Verdict::Same, nullptr);
    { Surface l = live; l["func hl7c_new_additive"] = "void ()"; l["define HL7C_NEW"] = "1"; l["layout hl7c_new"] = "size 8 align 8";
      expect("additive items", l, Verdict::Additive, "hl7c_new_additive"); }
    { Surface l = live; std::string k = first(pinned, "func "); l.erase(k);
      expect("removed function", l, Verdict::Breaking, k.c_str()); }
    { Surface l = live; std::string k = first(pinned, "func "); l[k] = "int8_t (void*)";
      expect("changed signature", l, Verdict::Breaking, k.c_str()); }
    { Surface l = live; std::string k = first(pinned, "layout "); l[k] = "size 1 align 1";
      expect("grown/shrunk struct", l, Verdict::Breaking, k.c_str()); }
    { Surface l = live; std::string k = first(pinned, "offset "); l[k] = "999";
      expect("moved field", l, Verdict::Breaking, k.c_str()); }
    { Surface l = live; std::string k = first(pinned, "enumerator "); l[k] = "12345";
      expect("renumbered enumerator", l, Verdict::Breaking, k.c_str()); }
    { Surface l = live; std::string k = first(pinned, "define HL7C_SESSION_"); l.erase(k);
      expect("removed define", l, Verdict::Breaking, k.c_str()); }
    { Surface l = live; l["abi_version"] = "99";
      expect("version bump", l, Verdict::VersionChanged, nullptr); }
    if (bad == 0) std::cout << "abi compat selftest: ok\n";
    return bad ? 1 : 0;
  }
  Cmp c = compat_compare(pinned, live);
  if (c.verdict == Verdict::Same || c.verdict == Verdict::Additive) {
    std::cout << "abi_compat: ok (pinned ABI " << pinned.at("abi_version") << ", " << pinned.size() << " items still present"
              << (c.verdict == Verdict::Additive ? "; live header has additive items" : "") << ")\n";
    if (c.verdict == Verdict::Additive) std::cout << c.report;
    return 0;
  }
  std::cerr << "abi_compat: FAIL\n" << c.report;
  return 1;
}

}  // namespace

int main(int argc, char** argv) {
  std::vector<std::string> a(argv + 1, argv + argc);
  if (a.empty()) {
    std::cerr << "usage: abi_surface_test check|update [--allow-breaking]|selftest [LIB NM]\n";
    return 2;
  }
  bool allow = false;
  std::vector<std::string> rest;
  bool self = false;
  for (size_t i = 1; i < a.size(); ++i) {
    if (a[i] == "--allow-breaking") allow = true;
    else if (a[i] == "--selftest") self = true;
    else rest.push_back(a[i]);
  }
  if (a[0] == "compat") {
    if (rest.size() < 3) { std::cerr << "usage: abi_surface_test compat [--selftest] CLIENT PINNED_HDR PINNED_SCHEMA [LIB NM]\n"; return 2; }
    return run_compat(self, rest[0], rest[1], rest[2], rest.size() > 3 ? rest[3] : "", rest.size() > 4 ? rest[4] : "nm");
  }
  std::string lib = rest.size() > 0 ? rest[0] : "", nm = rest.size() > 1 ? rest[1] : "nm";
  if (a[0] == "selftest") return run_selftest();
  if (a[0] == "check") return run_check(lib, nm);
  if (a[0] == "update") return run_update(allow, lib, nm);
  std::cerr << "unknown mode " << a[0] << "\n";
  return 2;
}
