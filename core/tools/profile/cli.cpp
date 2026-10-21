// hl7core-profile command line (logic in the library so tests drive it with streams).
#include <algorithm>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <iterator>
#include <sstream>
#include <string>
#include <vector>

#include "hl7core/coding.hpp"
#include "profile_yaml.hpp"

namespace hl7core::profile_tool {

namespace fs = std::filesystem;

namespace {

const char* kUsage =
    "usage: hl7core-profile <command> ...\n"
    "  check FILE.yaml [--profiles DIR] [--hook NAME]...        validate (compile to memory, load, run examples)\n"
    "  compile FILE.yaml -o OUT.json [--profiles DIR] [--hook NAME]...   write the canonical compiled profile\n"
    "  examples FILE.(yaml|json) [--profiles DIR]                run the profile's examples; exit 1 on any difference\n"
    "  resolve PROFILE --set RECIPE_SET LIST.txt [--out CSV] [--show] [--first N] [--profiles DIR]\n"
    "                                                            one input per line; counts and positions (values only with --show/--out)\n"
    "  table compile SRC.csv -o OUT.h7ct [--version N] [--force]       compile a sorted CSV coding table\n"
    "  table overlay-compile SRC.csv -o OUT.h7ct [--version N] [--force]   same, for an overlay source\n"
    "  table verify FILE.h7ct [--expect-sha256 HEX] [--expect-version N]   recompute the body hash\n"
    "exit: 0 ok, 1 a defect was found, 2 usage or I/O error\n";

struct Args {
  std::vector<std::string> pos;
  std::vector<std::string> hooks;
  std::string profiles, out_file, set, csv_out, expect_sha, bad;
  long long version = 1, first = 10, expect_version = -1;
  bool show = false, force = false;
};

bool parse_int(const std::string& s, long long& v) {
  if (s.empty() || s.size() > 12) return false;
  for (char c : s)
    if (c < '0' || c > '9') return false;
  v = std::stoll(s);
  return true;
}

bool parse_args(int argc, const char* const* argv, int from, Args& a) {
  for (int i = from; i < argc; ++i) {
    const std::string s = argv[i];
    auto val = [&](std::string& dst) {
      if (i + 1 >= argc) { a.bad = s; return false; }
      dst = argv[++i];
      return true;
    };
    std::string tmp;
    if (s == "-o") { if (!val(a.out_file)) return false; }
    else if (s == "--profiles") { if (!val(a.profiles)) return false; }
    else if (s == "--set") { if (!val(a.set)) return false; }
    else if (s == "--out") { if (!val(a.csv_out)) return false; }
    else if (s == "--hook") { if (!val(tmp)) return false; a.hooks.push_back(tmp); }
    else if (s == "--expect-sha256") { if (!val(a.expect_sha)) return false; }
    else if (s == "--version") { if (!val(tmp) || !parse_int(tmp, a.version)) { a.bad = s; return false; } }
    else if (s == "--first") { if (!val(tmp) || !parse_int(tmp, a.first)) { a.bad = s; return false; } }
    else if (s == "--expect-version") { if (!val(tmp) || !parse_int(tmp, a.expect_version)) { a.bad = s; return false; } }
    else if (s == "--show") a.show = true;
    else if (s == "--force") a.force = true;
    else if (s.size() > 1 && s[0] == '-') { a.bad = s; return false; }
    else a.pos.push_back(s);
  }
  return true;
}

bool read_file(const std::string& path, std::string& data) {
  std::ifstream f(path, std::ios::binary);
  if (!f) return false;
  data.assign(std::istreambuf_iterator<char>(f), {});
  return true;
}

void print_error(std::ostream& err, const ToolError& e) {
  err << "error: " << e.code;
  if (!e.path.empty()) err << " path=" << e.path;
  if (!e.file.empty()) err << " file=" << e.file;
  if (!e.detail.empty()) err << " (" << e.detail << ")";
  err << "\n";
}

Options make_options(const Args& a) {
  Options o;
  if (!a.profiles.empty()) o.search_dirs = {a.profiles};
  o.extra_known_hooks = a.hooks;
  return o;
}

void csv_cell(std::ostream& o, const std::string& s) {
  if (s.find_first_of(",\"\r\n") == std::string::npos) {
    o << s;
    return;
  }
  o << '"';
  for (char c : s) {
    if (c == '"') o << '"';
    o << c;
  }
  o << '"';
}

// frugal: REQ-019
int cmd_check(const Args& a, bool write, std::ostream& out, std::ostream& err) {
  if (a.pos.size() != 1 || (write && a.out_file.empty())) {
    err << kUsage;
    return 2;
  }
  Options o = make_options(a);
  Compiled c;
  const ToolError e = check_yaml(a.pos[0], o, c);
  if (!e.ok()) {
    print_error(err, e);
    return 1;
  }
  if (write) {
    std::ofstream f(a.out_file, std::ios::binary | std::ios::trunc);
    f.write(c.json.data(), static_cast<std::streamsize>(c.json.size()));
    if (!f) {
      err << "error: cannot write the output file\n";
      return 2;
    }
  }
  out << "ok: " << c.profile->name << ", layers " << c.layers.size() << ", examples "
      << (c.examples_skipped ? std::string("skipped (hook not registered)") : std::to_string(c.examples_run)) << "\n";
  return 0;
}

// frugal: REQ-039
int cmd_examples(const Args& a, std::ostream& out, std::ostream& err) {
  if (a.pos.size() != 1) {
    err << kUsage;
    return 2;
  }
  Options o = make_options(a);
  o.run_examples = false;
  Compiled c;
  if (ToolError e = load_any(a.pos[0], o, c); !e.ok()) {
    print_error(err, e);
    return 1;
  }
  std::vector<ExampleFailure> fails;
  if (ToolError e = run_examples(c, o, fails); !e.ok()) {
    print_error(err, e);
    return 2;
  }
  static const char* what[] = {"code", "rule", "output"};
  for (const ExampleFailure& f : fails) {
    const std::string& id = c.profile->examples[f.index].id;
    err << "FAIL example " << (id.empty() ? "#" + std::to_string(f.index) : id) << ": " << what[static_cast<int>(f.what)]
        << " differs\n";
  }
  out << c.profile->examples.size() << " examples, " << fails.size() << " failed\n";
  return fails.empty() ? 0 : 1;
}

int cmd_resolve(const Args& a, std::ostream& out, std::ostream& err) {
  if (a.pos.size() != 2 || a.set.empty()) {
    err << kUsage;
    return 2;
  }
  Options o = make_options(a);
  o.run_examples = false;
  Compiled c;
  if (ToolError e = load_any(a.pos[0], o, c); !e.ok()) {
    print_error(err, e);
    return 1;
  }
  static const HookRegistry none;
  Resolver r(c.profile, none);
  if (!r.ready()) {
    err << "error: hook_unbound (the profile names a hook this tool cannot run)\n";
    return 2;
  }
  const std::uint32_t set = r.find(a.set);
  if (set == kNone) {
    err << "error: unknown_recipe\n";
    return 2;
  }
  std::ifstream in(a.pos[1], std::ios::binary);
  if (!in) {
    err << "error: cannot read the list file\n";
    return 2;
  }
  std::ofstream csv;
  const RecipeSet& rs = c.profile->recipes[set];
  if (!a.csv_out.empty()) {
    csv.open(a.csv_out, std::ios::binary | std::ios::trunc);
    if (!csv) {
      err << "error: cannot write the --out file\n";
      return 2;
    }
    csv << "line,code,rule";
    for (const std::string& n : rs.outputs) csv << ',' << n;
    csv << "\n";
  }
  std::size_t lines = 0, resolved = 0, no_match = 0, errors = 0;
  std::vector<std::size_t> first_nm, first_err;
  std::string line;
  while (std::getline(in, line)) {
    if (!line.empty() && line.back() == '\r') line.pop_back();
    ++lines;
    const Result& res = r.resolve(set, line);
    if (res.ok()) {
      ++resolved;
    } else if (res.code == Code::no_match) {
      ++no_match;
      if (first_nm.size() < static_cast<std::size_t>(a.first)) first_nm.push_back(lines);
    } else {
      ++errors;
      if (first_err.size() < static_cast<std::size_t>(a.first)) first_err.push_back(lines);
    }
    if (csv.is_open()) {
      csv << lines << ',' << code_name(res.code) << ',';
      csv_cell(csv, std::string(res.rule_id));
      for (std::size_t i = 0; i < rs.outputs.size(); ++i) {
        csv << ',';
        csv_cell(csv, res.ok() ? std::string(res.get(i)) : std::string());
      }
      csv << "\n";
    }
    if (a.show) {
      out << lines << '\t' << code_name(res.code) << '\t' << res.rule_id;
      for (std::size_t i = 0; i < rs.outputs.size(); ++i) out << '\t' << (res.ok() ? res.get(i) : std::string_view());
      out << '\t' << line << "\n";
    }
  }
  out << "lines=" << lines << " resolved=" << resolved << " no_match=" << no_match << " error=" << errors << "\n";
  auto list = [&](const char* label, const std::vector<std::size_t>& v) {
    if (v.empty()) return;
    out << label;
    for (std::size_t p : v) out << ' ' << p;
    out << "\n";
  };
  list("first no_match lines:", first_nm);
  list("first error lines:", first_err);
  return 0;
}

// frugal: REQ-038
int cmd_table_compile(const Args& a, std::ostream& out, std::ostream& err) {
  if (a.pos.size() != 1 || a.out_file.empty() || a.version < 0 || a.version > 0xFFFFFFFFll) {
    err << kUsage;
    return 2;
  }
  std::string csv;
  if (!read_file(a.pos[0], csv)) {
    err << "error: cannot read the source file\n";
    return 2;
  }
  std::error_code ec;
  if (fs::exists(a.out_file, ec) && !a.force) {
    err << "error: output exists; a table is immutable, write a new file (or pass --force)\n";
    return 2;
  }
  std::string bytes;
  const CsvError e = compile_coding_csv(csv, static_cast<std::uint32_t>(a.version), bytes);
  if (!e.ok()) {
    err << "error: " << csv_err_name(e.code);
    if (e.row) err << " row=" << e.row;
    err << "\n";
    return 1;
  }
  fs::remove(a.out_file, ec);  // a --force replacement is a new file, never an in-place edit
  {
    std::ofstream f(a.out_file, std::ios::binary | std::ios::trunc);
    f.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    if (!f) {
      err << "error: cannot write the output file\n";
      return 2;
    }
  }
  fs::permissions(a.out_file, fs::perms::owner_read | fs::perms::group_read | fs::perms::others_read, ec);
  CodingTable t;
  if (t.open(a.out_file.c_str()) != CodingErr::ok) {
    err << "error: the written table does not open\n";
    return 2;
  }
  out << "ok: version " << t.version() << ", rows " << t.size() << ", sha256 " << t.body_sha256() << "\n";
  return 0;
}

int cmd_table_verify(const Args& a, std::ostream& out, std::ostream& err) {
  if (a.pos.size() != 1) {
    err << kUsage;
    return 2;
  }
  CodingExpect ex;
  ex.sha256 = a.expect_sha;
  if (a.expect_version >= 0) {
    ex.check_version = true;
    ex.version = static_cast<std::uint32_t>(a.expect_version);
  }
  CodingTable t;
  CodingErr ce = t.open(a.pos[0].c_str(), ex);
  if (ce == CodingErr::ok) ce = t.verify();
  if (ce != CodingErr::ok) {
    err << "error: " << coding_err_name(ce) << "\n";
    return ce == CodingErr::missing ? 2 : 1;
  }
  out << "ok: version " << t.version() << ", rows " << t.size() << ", columns " << t.columns() << ", keys "
      << t.key_columns() << ", sha256 " << t.body_sha256() << "\n";
  return 0;
}

}  // namespace

int cli_main(int argc, const char* const* argv, std::ostream& out, std::ostream& err) {
  if (argc < 2) {
    err << kUsage;
    return 2;
  }
  const std::string cmd = argv[1];
  Args a;
  int from = 2;
  std::string sub;
  if (cmd == "table") {
    if (argc < 3) {
      err << kUsage;
      return 2;
    }
    sub = argv[2];
    from = 3;
  }
  if (!parse_args(argc, argv, from, a)) {
    err << "error: bad option " << a.bad << "\n" << kUsage;
    return 2;
  }
  if (cmd == "check") return cmd_check(a, false, out, err);
  if (cmd == "compile") return cmd_check(a, true, out, err);
  if (cmd == "examples") return cmd_examples(a, out, err);
  if (cmd == "resolve") return cmd_resolve(a, out, err);
  if (cmd == "table" && (sub == "compile" || sub == "overlay-compile")) return cmd_table_compile(a, out, err);
  if (cmd == "table" && sub == "verify") return cmd_table_verify(a, out, err);
  err << kUsage;
  return 2;
}

}  // namespace hl7core::profile_tool
