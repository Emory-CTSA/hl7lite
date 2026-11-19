// hl7core-profile library: YAML authoring form -> layered merge -> canonical JSON -> S1 loader (REQ-019, REQ-039).
// Everything the CLI does is a function here so the Catch2 tests call it directly. This library may use yaml-cpp;
// the core never does. Errors are values: a class name, a JSON-pointer-like path and the file it was found in; never
// text from the profile's strings.
#pragma once

#include <cstdint>
#include <iosfwd>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "hl7core/parse/sites/profile.hpp"
#include "hl7core/parse/sites/recipe.hpp"

namespace hl7core::profile_tool {

// One executable example of a profile (REQ-039). The runtime profile does not carry them: the tool reads them from the
// authored YAML or from a compiled JSON's `examples` key. frugal: ISS-286
struct Example {
  std::string id;
  std::uint32_t set = kNone;
  std::string input;
  std::string expect_code = "ok";                          // Code name expected from the resolver
  std::string expect_rule;                                 // optional rule id
  std::vector<std::pair<std::uint32_t, std::string>> out;  // output index -> expected value
};

// Runs examples and reports the ones that disagree (an example index and what differed).
struct ExampleFailure {
  enum class What : std::uint8_t { code, rule, output } what;
  std::size_t index;
};
std::vector<ExampleFailure> check_examples(std::shared_ptr<const Profile> profile, const std::vector<Example>& examples);

struct ToolError {
  std::string code;    // a class name: unquoted_coercible_scalar, unknown_extends, ... or a ProfileErr / CodingErr name
  std::string path;    // JSON-pointer-like, indexes only
  std::string file;    // the authored file the defect is in (empty for the merged document)
  std::string detail;  // optional fixed text (for example the example id)
  bool ok() const { return code.empty(); }
};

struct Options {
  std::vector<std::string> search_dirs;       // where `extends` names and coding `file`s are looked up; empty = derive
  bool run_examples = true;                    // compile/check also run the profile's examples (REQ-039)
};

struct Compiled {
  std::string json;                  // canonical JSON of the merged profile
  std::vector<std::string> layers;   // layer names in application order
  std::shared_ptr<const Profile> profile;  // loaded from `json` (set when validation passed)
  std::string examples_doc;          // a JSON document whose root `examples` key holds the examples (empty: none)
  std::vector<Example> examples;     // parsed from examples_doc once the profile loaded
  std::size_t examples_run = 0;
};

// Parses and validates the root `examples` array of the JSON document `doc` against `profile` (same error codes and
// /examples/i/... paths the runtime loader used to give). A duplicate id is checked in O(n). frugal: ISS-286
ToolError parse_examples(const Profile& profile, std::string_view doc, std::vector<Example>& out);

// YAML file -> merged tree -> canonical JSON (no validation beyond the YAML layer). Sets c.json and c.layers.
ToolError compile_yaml(const std::string& path, const Options& opt, Compiled& c);

// compile_yaml + load_profile + coding pins + examples (parsed always, run when opt.run_examples). On success c.profile is set. `check` is this without writing.
ToolError check_yaml(const std::string& path, const Options& opt, Compiled& c);

// A compiled .json or authored .yaml profile, loaded and validated, its examples parsed (and run when opt.run_examples).
ToolError load_any(const std::string& path, const Options& opt, Compiled& c);

// Runs the profile's examples. Failures name the example id (author's text) or its index only; never inputs.
ToolError run_examples(const Compiled& c, const Options& opt, std::vector<ExampleFailure>& fails);

// True for a plain scalar that a YAML 1.1 or 1.2 reader would turn into a non-string (bool, null, number, date ...).
bool yaml_coercible(const std::string& text);

// The command line. Returns the process exit code: 0 ok, 1 a defect was found, 2 usage or I/O error.
int cli_main(int argc, const char* const* argv, std::ostream& out, std::ostream& err);

}  // namespace hl7core::profile_tool
