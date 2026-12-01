#!/usr/bin/env python3
"""Stage the self-contained source tree of a Python distribution and build its sdist (REQ-069, ISS-561).

Both pyprojects build from sources outside their own directory (hl7core: cmake.source-dir = the repo root; hl7core-store: the
hl7store adapters, store.cpp and a few hl7core headers), which an sdist made in place would not carry. This copies what each needs
into a new tree whose pyproject points inside it.

  python tools/stage_sdist.py core|store DST              stage the tree into DST (a new directory)
  python tools/stage_sdist.py --sdist core|store OUT_DIR  stage into a temporary tree and write the sdist into OUT_DIR

core:  hl7core (bindings/python): core/, cabi/, eval/benches/c, cmake/ and the root CMakeLists.txt; no store code.
store: hl7core-store (bindings/python-store): its pyproject, CMakeLists.txt and hl7core_store/, plus under hl7src/ (the repo
       layout, so tools/store/CMakeLists.txt finds the headers at ../..) tools/store without its tests, bindings/python/src/store.cpp,
       the hl7core headers hl7store uses (types only: no libhl7core code), hl7core's pyproject.toml (the version source) and
       cmake/JccAlign.cmake (HL7CORE_JCC_ALIGN, ISS-571).
"""
# frugal: ISS-561
import argparse
import shutil
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

# hl7core headers the store needs (hl7store/hl7store_c.h, adt_store.hpp and their includes): declarations and inline types only
STORE_HEADERS = ("cabi/include/hl7core/cabi/hl7core_c.h",
                 "core/generated/records/include/hl7core/generated/records/hl7core_schema.h",
                 "core/parse/include/hl7core/parse/adt_snapshot.hpp",
                 "core/parse/parsers/include/hl7core/parse/parsers/time_state.hpp")


def stage_core(dst: Path):
    """hl7core's tree (the wheel project's cmake.source-dir is the repo root). Only the top-level tests/bench/tools of each copied
    root go; the _bench extension's scan_c.h header (eval/benches/c/include/hl7core/eval/benches/c) stays. No tools/store: the
    store is hl7core-store's (ISS-561)."""
    for d in ("core", "cabi", "eval/benches/c", "cmake"):
        top = ROOT / d

        def skip(path, names, top=top):
            drop = {"__pycache__"} | ({"tests", "bench", "tools"} if Path(path) == top else set())
            return [n for n in names if n in drop]

        shutil.copytree(top, dst / d, ignore=skip)
    shutil.copy(ROOT / "CMakeLists.txt", dst)
    py = ROOT / "bindings/python"
    for n in ("src", "hl7core"):
        shutil.copytree(py / n, dst / n, ignore=shutil.ignore_patterns("__pycache__"))
    pp = (py / "pyproject.toml").read_text().replace('cmake.source-dir = "../.."', 'cmake.source-dir = "."')
    (dst / "pyproject.toml").write_text(pp)
    (dst / "bindings/python").mkdir(parents=True)
    shutil.copytree(py / "src", dst / "bindings/python/src")
    (dst / "bindings/python/CMakeLists.txt").write_text((py / "CMakeLists.txt").read_text())


def stage_store(dst: Path):
    """hl7core-store's tree: bindings/python-store at the top, its outside sources under hl7src/ at their repo paths."""
    ps = ROOT / "bindings/python-store"
    dst.mkdir(parents=True, exist_ok=True)
    shutil.copy(ps / "CMakeLists.txt", dst)
    shutil.copytree(ps / "hl7core_store", dst / "hl7core_store", ignore=shutil.ignore_patterns("__pycache__"))
    old = 'input = "../python/pyproject.toml"'
    pp = (ps / "pyproject.toml").read_text()
    if old not in pp:
        sys.exit(f"stage_sdist: {ps / 'pyproject.toml'} has no `{old}`")
    (dst / "pyproject.toml").write_text(pp.replace(old, 'input = "hl7src/bindings/python/pyproject.toml"'))
    src = dst / "hl7src"
    shutil.copytree(ROOT / "tools/store", src / "tools/store", ignore=shutil.ignore_patterns("__pycache__", "tests"))
    for f in STORE_HEADERS + ("bindings/python/src/store.cpp", "bindings/python/pyproject.toml", "cmake/JccAlign.cmake"):
        (src / f).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(ROOT / f, src / f)


STAGE = {"core": stage_core, "store": stage_store}


def build_sdist(which: str, out: Path) -> Path:
    """Stage `which` into a temporary tree and build its sdist into `out`; -> the sdist path."""
    import os
    from scikit_build_core.build import build_sdist as _build
    out = out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=f"hl7core-sdist-{which}-") as tmp:
        tree = Path(tmp) / "tree"
        STAGE[which](tree)
        cwd = os.getcwd()
        os.chdir(tree)
        try:
            name = _build(str(out))
        finally:
            os.chdir(cwd)
    return out / name


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--sdist", action="store_true", help="build the sdist into DST instead of staging the tree there")
    ap.add_argument("which", choices=sorted(STAGE))
    ap.add_argument("dst", type=Path)
    a = ap.parse_args()
    if a.sdist:
        print(build_sdist(a.which, a.dst))
    else:
        if a.dst.exists() and any(a.dst.iterdir()):
            sys.exit(f"stage_sdist: {a.dst} is not empty")
        STAGE[a.which](a.dst)
        print(a.dst)


if __name__ == "__main__":
    main()
