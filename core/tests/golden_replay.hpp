// Replays the Emory goldens (tests/fixtures/profile/*.json, generated from the legacy Python by
// tools/gen_profile_goldens.py) through a Resolver. Header-only: used by hl7core_tests (compiled JSON, no YAML) and by
// hl7core_profile_tests (YAML compiled on the fly). Synthetic location strings only.
#pragma once

#include <cstddef>
#include <cstdio>
#include <fstream>
#include <iterator>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "hl7core/json.hpp"
#include "hl7core/message.hpp"
#include "hl7core/profile.hpp"
#include "hl7core/recipe.hpp"

namespace golden {

inline std::string slurp(const std::string& path) {
  std::ifstream f(path, std::ios::binary);
  return std::string(std::istreambuf_iterator<char>(f), {});
}

struct Replay {
  std::size_t total = 0;       // cases replayed
  std::size_t expect_ok = 0;   // cases whose golden is a value
  std::size_t expect_err = 0;  // cases whose golden is an error
  std::size_t bad = 0;         // cases that differ
  std::vector<std::string> samples;  // the first few differences (synthetic inputs)
};

// Every case of `text` (a golden file) whose index i has i % stride == phase. A value golden must resolve ok with its
// outputs EXACTLY equal (compared over the golden's outputs); an error golden must not resolve ok (any code).
// frugal: REQ-021
inline Replay replay(std::shared_ptr<const hl7core::Profile> prof, const std::string& text, std::size_t stride = 1,
                     std::size_t phase = 0) {
  using namespace hl7core;
  Replay out;
  json::Document doc;
  if (!doc.parse(text).ok()) {
    out.bad = 1;
    out.samples.push_back("golden file does not parse");
    return out;
  }
  const json::Value root = doc.root();
  const std::string_view file_set = root.find("set").as_string();
  static const HookRegistry none;
  Resolver r(prof, none);
  std::size_t i = 0;
  root.find("cases").each([&](json::Value c) {
    const std::size_t idx = i++;
    if (idx % stride != phase) return;
    ++out.total;
    const json::Value sv = c.find("set");
    const std::string_view set = sv ? sv.as_string() : file_set;
    const std::string_view in = c.find("in").as_string();
    const Result& res = r.resolve(set, in);
    bool same = true;
    const json::Value o = c.find("out");
    if (o) {
      ++out.expect_ok;
      same = res.ok();
      std::size_t k = 0;
      o.each([&](json::Value v) {
        if (same && res.get(k) != v.as_string()) same = false;
        ++k;
      });
    } else {
      ++out.expect_err;
      same = !res.ok();
    }
    if (!same) {
      ++out.bad;
      if (out.samples.size() < 5) {
        std::string s = "set=" + std::string(set) + " in=[" + std::string(in) + "] expected ";
        if (o) {
          s += "ok";
          o.each([&](json::Value v) { s += " [" + std::string(v.as_string()) + "]"; });
        } else {
          s += "error";
        }
        s += " got ";
        s += code_name(res.code);
        if (res.ok())
          for (std::size_t k = 0; k < (o ? o.size() : 1); ++k) s += " [" + std::string(res.get(k)) + "]";
        out.samples.push_back(s);
      }
    }
  });
  return out;
}

inline std::string obr_message(const std::string& obr4, const std::string& obr21) {
  std::string obr = "OBR";
  for (int f = 1; f <= 21; ++f) {
    obr += '|';
    if (f == 4) obr += obr4;
    if (f == 21) obr += obr21;
  }
  return "MSH|^~\\&|A|B|C|D|20240101||ORU^R01|1|P|2.3\r" + obr + "\r";
}

// vendor.json: the code table of the vendor selected by OBR.21 equals the intended table (and the legacy lookup where
// the legacy key matched). Returns the number of cases and appends a line per difference.
inline std::size_t check_vendors(std::shared_ptr<const hl7core::Profile> prof, const std::string& text,
                                 std::vector<std::string>& fails) {
  using namespace hl7core;
  json::Document doc;
  if (!doc.parse(text).ok()) {
    fails.push_back("vendor golden does not parse");
    return 0;
  }
  static const HookRegistry none;
  Resolver r(prof, none);
  Message m;
  std::size_t n = 0;
  doc.root().find("cases").each([&](json::Value c) {
    ++n;
    const std::string src(c.find("obr21").as_string());
    const std::string msg = obr_message("1^x^y", src);
    if (!parse(msg, m).ok()) {
      fails.push_back("parse failed for a vendor case");
      return;
    }
    const Vendor* v = r.vendor_for(m);
    if (!v) {
      fails.push_back("no vendor for [" + src + "]");
      return;
    }
    const bool deliberate = c.find("deliberate").as_bool();
    c.find("expect").each_member([&](std::string_view role, json::Value want) {
      if (v->code(role) != want.as_string()) fails.push_back("vendor [" + src + "] role " + std::string(role) + " differs");
    });
    if (!deliberate)
      c.find("legacy").each_member([&](std::string_view role, json::Value want) {
        if (v->code(role) != want.as_string()) fails.push_back("vendor [" + src + "] role " + std::string(role) + " differs from legacy");
      });
  });
  return n;
}

}  // namespace golden
