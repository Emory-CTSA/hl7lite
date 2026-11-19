"""Select the hl7core Python package for pytest: the one staged by a local CMake build (default), or the installed one.

HL7CORE_PY_BUILD names the build tree (default `build`); `installed` opts out. The staged package
<tree>/python/hl7core is symlinks to bindings/python/hl7core plus the built extensions (bindings/python/CMakeLists.txt);
<tree>/python/hl7core_testing and hl7core_bench are links staged with the optional extensions and checked with them.
Used by the root conftest.py before anything imports hl7core.
"""
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
SHARED_SOURCES = ("core/generated", "core/parse", "cabi/include", "cabi/src","bindings/python/src/batch_handle.hpp")
SOURCE_SUFFIXES = {".cpp", ".hpp", ".h", ".c", ".cc"}
MODULES = ("_core",)
# Optional modules, checked only when staged: _bench with HL7CORE_BUILD_BENCH (ISS-313), _testing with the tests.
OPTIONAL_MODULES = ("_bench", "_testing")
# The wrapper package staged next to hl7core with each optional extension (ISS-347, bindings/python/CMakeLists.txt): a symlink.
WRAPPERS = {"_bench": "hl7core_bench", "_testing": "hl7core_testing"}
# What each module is built from (bindings/python/CMakeLists.txt) beyond SHARED_SOURCES; paths are dirs or files.
MODULE_SOURCES = {"_core": ("bindings/python/src/bindings.cpp",),
                  "_bench": ("bindings/python/src/bench.cpp", "bindings/python/src/extras_view.hpp", "eval/benches/c"),
                  "_testing": ("bindings/python/src/testing.cpp",)}


def _newest_source(root, module):
    best, best_t = None, -1.0
    for d in SHARED_SOURCES + MODULE_SOURCES[module]:
        base = root / d
        for p in (base.rglob("*") if base.is_dir() else [base]):
            if p.suffix in SOURCE_SUFFIXES and p.is_file():
                t = p.stat().st_mtime
                if t > best_t:
                    best, best_t = p, t
    return best, best_t


# frugal: REQ-073
# frugal: ISS-389
def check(tree, root=ROOT):
    """Return None if the staged build under `tree` is fresh, else a one-line failure message."""
    tree = Path(tree)
    if not tree.is_absolute():
        tree = root / tree
    stage = tree / "python" / "hl7core"
    cmd = f"cmake --build {os.path.relpath(tree, root)}"
    mods = []
    for m in MODULES:
        found = sorted(stage.glob(m + ".*.so")) + sorted(stage.glob(m + ".*.pyd"))
        if not found:
            return (f"hl7core.{m} missing in {stage} (tree not configured with -DHL7CORE_BUILD_PYTHON=ON, or not built): "
                    f"run `{cmd}` (or set HL7CORE_PY_BUILD=installed)")
        mods.append(found[0])
    names = list(MODULES)
    for m in OPTIONAL_MODULES:   # checked only when staged
        found = sorted(stage.glob(m + ".*.so")) + sorted(stage.glob(m + ".*.pyd"))
        if found:
            link = stage.parent / WRAPPERS[m]
            if not link.exists():   # exists() follows the link: a missing or dangling one
                return (f"{WRAPPERS[m]} missing or dangling in {stage.parent} (staged with hl7core.{m}): "
                        f"run `{cmd}` (or set HL7CORE_PY_BUILD=installed)")
            names.append(m)
            mods.append(found[0])
    for m, mod in zip(names, mods):
        src, src_t = _newest_source(root, m)
        if src is not None and src_t > mod.stat().st_mtime:
            return f"{mod.name} is older than {src.relative_to(root)}: run `{cmd}` (or set HL7CORE_PY_BUILD=installed)"
    return None


def _drop_editable_finders():
    sys.meta_path[:] = [f for f in sys.meta_path
                        if not (type(f).__name__ == "ScikitBuildRedirectingFinder"
                                and "hl7core" in getattr(f, "known_source_files", {}))]
    for name in [n for n in sys.modules if n == "hl7core" or n.startswith("hl7core.")]:
        del sys.modules[name]


# frugal: REQ-073
def select(env=None, root=ROOT):
    """Bind hl7core to the staged build. Returns the staged dir, or None for `installed`. Raises RuntimeError if stale."""
    env = os.environ if env is None else env
    tree = env.get("HL7CORE_PY_BUILD", "build")
    if tree == "installed":
        return None
    msg = check(tree, root)
    if msg:
        raise RuntimeError(msg)
    tree = Path(tree)
    stage = (tree if tree.is_absolute() else root / tree) / "python"
    if str(stage) in sys.path:   # both conftests (repo root and eval/tests/bindings/python) may call this: bind once
        return stage
    _drop_editable_finders()
    sys.path.insert(0, str(stage))
    # subprocesses (bench CLIs run with sys.executable) bind to the same staged build, _bench included
    env["PYTHONPATH"] = os.pathsep.join(p for p in (str(stage), env.get("PYTHONPATH", "")) if p)
    return stage


# frugal: REQ-073
def select_or_error(env=None, root=ROOT):
    """select() for a conftest at import time: (stage, None), (None, None) for `installed`, or (None, message) if stale."""
    try:
        return select(env, root), None
    except RuntimeError as e:
        return None, str(e)
