"""rowmap: which gate rows a set of changed source files can reach (ISS-349), shared by eval/perf/gate.py and eval/benches/gate_ab.py.

Changed files come from `--changed FILE...` or, by default, `git diff --name-only HEAD` (working tree vs HEAD).
classify(files) -> (set of classes, reason): classes are "python" (C ABI / Python binding), "session" (Session only) and
"all" (kernels, engine, anything unknown); an empty set means no timed code changed.
frugal: ISS-349
"""
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

# frugal: ISS-349  first match wins; a path not listed here is "all" (safe default)
RULES = (
    (("eval/benches/runners/hl7core/",), "all"),   # the timed runner itself
    (("cabi/src/c_api.cpp", "cabi/include/hl7core/cabi/hl7core_c.h", "bindings/python/"), "python"),
    (("core/parse/session.cpp", "core/parse/extract_site.cpp", "core/parse/extract_named.cpp", "core/parse/include/hl7core/parse/session.hpp"), "session"),
    (("eval/benches/", "eval/perf/", "tools/", "docs/", "eval/tests/python/", "eval/tests/fixtures/", "eval/tests/bindings/", ".frugal/", ".claude/", ".opencode/", "README.md", "AGENTS.md"), None),
)


def file_class(path):
    """'python' | 'session' | 'all' | None (not timed code)."""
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
