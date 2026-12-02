"""rowmap: which gate rows a set of changed source files can reach (ISS-349), shared by eval/perf/gate.py and eval/benches/gate_ab.py.

Changed files come from `--changed FILE...` or, by default, `git diff --name-only HEAD` (working tree vs HEAD).
classify(files) -> (set of classes, reason): classes are "python" (Python binding), "session" (Session only), "extract" (the plan
extractor), "store" (the C ABI), "validate" (validate) and "all" (message parse, kernels, engine, anything unknown); an empty set
means no timed code changed. CLASS_ROWS: the rows of eval/perf/pstat.py (pstat.kind of the row name) each class reaches.
frugal: ISS-349, ISS-435
"""
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

# frugal: ISS-349  first match wins; a path not listed here is "all" (safe default)
RULES = (
    (("eval/benches/runners/hl7core/",), "all"),   # the timed runner itself
    # frugal: ISS-435  message parse reaches every row (each parses): an explicit "all", the same as the default
    (("core/parse/parsers/message.cpp", "core/parse/parsers/include/hl7core/parse/parsers/message.hpp", "core/parse/parsers/include/hl7core/parse/parsers/kernels/"), "all"),
    (("bindings/python/",), "python"),   # the Python binding is not in the runner: no row
    # frugal: ISS-435  the C ABI is the store row's code (the runner's --c-store links it); the Python binding goes through it too (gate_ab --python)
    (("cabi/src/c_api.cpp", "cabi/include/hl7core/cabi/hl7core_c.h"), "store"),
    (("core/parse/session.cpp", "core/parse/extract_site.cpp", "core/parse/extract_named.cpp", "core/parse/include/hl7core/parse/session.hpp"), "session"),
    # frugal: ISS-435  the plan extractor: Session (new engine), the bed rows and the store row; not parse, get or validate
    (("core/parse/extract.cpp", "core/parse/extract_decode.cpp", "core/parse/extract_prepare.cpp", "core/parse/extract_put.cpp",
      "core/parse/extract_internal.hpp", "core/parse/include/hl7core/parse/extract.hpp"), "extract"),
    # frugal: ISS-435  validate and its field rules: the validate rows only
    (("core/parse/validate.cpp", "core/parse/include/hl7core/parse/validate.hpp", "core/parse/dispatch/field_rules.cpp",
      "core/parse/dispatch/include/hl7core/parse/dispatch/field_rules.hpp", "core/generated/hl7/include/hl7core/generated/hl7/field_rules.hpp"), "validate"),
    # frugal: ISS-454  eval/tests/ as a whole (core C++ tests, support, python, fixtures, bindings): tests are not timed code
    (("eval/benches/", "eval/perf/", "tools/", "docs/", "eval/tests/", ".frugal/", ".claude/", ".opencode/", "README.md", "AGENTS.md"), None),
)


# frugal: ISS-435  the pstat row kinds a class reaches ("all" reaches every row; "python" none)
# frugal: ISS-570  the plan extractor also reaches the rules row (ParsePlanExtractor::plan with value_rules); the site rule files are "all"
CLASS_ROWS = {"session": {"new"}, "extract": {"new", "bed", "store", "rules"}, "store": {"store"}, "validate": {"validate"}}


def file_class(path):
    """'python' | 'session' | 'extract' | 'store' | 'validate' | 'all' | None (not timed code)."""
    for prefixes, cls in RULES:
        if any(path == p or (p.endswith("/") and path.startswith(p)) for p in prefixes):
            return cls
    return "all"


def classify(files):
    got = {f: file_class(f) for f in files}
    classes = {c for c in got.values() if c}
    if not got:   # e.g. a committed change gated against an older base: diff vs HEAD is empty -> time everything
        return {"all"}, "no changed files found (pass --changed); all rows"
    if not classes:
        return classes, f"only non-timed files changed ({len(got)})"
    why = sorted(f for f, c in got.items() if c)
    return classes, f"{', '.join(sorted(classes))}: {', '.join(why[:3])}{' ...' if len(why) > 3 else ''}"


def changed_files(given=None):
    if given:
        return list(given)
    run = lambda *c: subprocess.run(["git", *c], cwd=ROOT, capture_output=True, text=True, check=True).stdout.split()
    return run("diff", "--name-only", "HEAD") + run("ls-files", "--others", "--exclude-standard")   # untracked new files too
