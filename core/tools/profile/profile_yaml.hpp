// hl7core-profile library: YAML authoring form -> layered merge -> canonical JSON -> S1 loader (REQ-019, REQ-039).
// Everything the CLI does is a function here so the Catch2 tests call it directly. This library may use yaml-cpp;
// the core never does. Errors are values: a class name, a JSON-pointer-like path and the file it was found in; never
// text from the profile's strings.
#pragma once

#include <iosfwd>
#include <memory>
#include <string>
#include <vector>

#include "hl7core/profile.hpp"
#include "hl7core/recipe.hpp"

namespace hl7core::profile_tool {

struct ToolError {
  std::string code;    // a class name: unquoted_coercible_scalar, unknown_extends, ... or a ProfileErr / CodingErr name
  std::string path;    // JSON-pointer-like, indexes only
  std::string file;    // the authored file the defect is in (empty for the merged document)
  std::string detail;  // optional fixed text (for example the example id)
  bool ok() const { return code.empty(); }
};

struct Options {
  std::vector<std::string> search_dirs;       // where `extends` names and coding `file`s are looked up; empty = derive
  std::vector<std::string> extra_known_hooks;  // names accepted by validation although nothing is registered
  const HookRegistry* hooks = nullptr;         // registered hooks: their names are known and examples can run
  bool run_examples = true;                    // compile/check also run the profile's examples (REQ-039)
};

struct Compiled {
  std::string json;                  // canonical JSON of the merged profile
  std::vector<std::string> layers;   // layer names in application order
  std::shared_ptr<const Profile> profile;  // loaded from `json` (set when validation passed)
  bool examples_skipped = false;     // examples not run because a hook named by the profile is not registered
  std::size_t examples_run = 0;
};

// YAML file -> merged tree -> canonical JSON (no validation beyond the YAML layer). Sets c.json and c.layers.
ToolError compile_yaml(const std::string& path, const Options& opt, Compiled& c);

// compile_yaml + load_profile + coding pins + examples. On success c.profile is set. `check` is this without writing.
ToolError check_yaml(const std::string& path, const Options& opt, Compiled& c);

// A compiled .json or authored .yaml profile, loaded and validated (for `examples` and `resolve`).
ToolError load_any(const std::string& path, const Options& opt, Compiled& c);

// Runs the profile's examples. Failures name the example id (author's text) or its index only; never inputs.
// A profile naming a hook that is not registered cannot run them: the error code is hook_unbound.
ToolError run_examples(const Compiled& c, const Options& opt, std::vector<ExampleFailure>& fails);

// True for a plain scalar that a YAML 1.1 or 1.2 reader would turn into a non-string (bool, null, number, date ...).
bool yaml_coercible(const std::string& text);

// The command line. Returns the process exit code: 0 ok, 1 a defect was found, 2 usage or I/O error.
int cli_main(int argc, const char* const* argv, std::ostream& out, std::ostream& err);

}  // namespace hl7core::profile_tool
