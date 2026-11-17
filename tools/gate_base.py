"""Gate setup helpers (ISS-376): the timing lock, reused base trees, equal-length runner copies.

    tools/gate_base.py build [cmake --build args ...]   # a build under the SHARED timing lock (same as tools/build.sh)

 - Timing lock: build/meas/timing.lock (flock). A gate takes it EXCLUSIVE around its timed part (timing_lock()); a build takes
   it SHARED (locked_build(), tools/build.sh), so builds run together but never while a gate times. The gate no longer needs an
   external `flock` (a nested one would deadlock).
 - base_tree(sha): build/cmp/<sha>/{src,build}: `git archive <sha>`, a Release configure with the HL7CORE_* options of
   build/release/CMakeCache.txt (BENCH ON; PYTHON as asked), only the runner (or, for python, everything) built; reused when
   the recorded options match and the products exist.
 - equal_length_copies(): the runner (it links core statically; NEEDED libs are system ones, no RPATH) or the python package
   copied under temp dirs whose full paths have the same length, so path length cannot shift stack/env alignment.
frugal: ISS-376
"""
import contextlib
import fcntl
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
LOCK = ROOT / "build/meas/timing.lock"
RUNNER_REL = Path("bench/runners/hl7core/hl7core_runner")
RELEASE = ROOT / "build/release"


@contextlib.contextmanager
def timing_lock(exclusive=True, path=None, log=print):
    """Hold the timing lock (default build/meas/timing.lock) exclusive (a gate's timed part) or shared (a build)."""
    p = Path(path or LOCK)
    p.parent.mkdir(parents=True, exist_ok=True)
    with open(p, "a") as f:
        mode = fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH
        try:
            fcntl.flock(f, mode | fcntl.LOCK_NB)
        except BlockingIOError:
            log(f"waiting for the timing lock ({'exclusive' if exclusive else 'shared'}) ...", flush=True)
            fcntl.flock(f, mode)
        try:
            yield
        finally:
            fcntl.flock(f, fcntl.LOCK_UN)


def locked_build(args, run=subprocess.run, lock=timing_lock):
    """cmake --build ARGS under the shared timing lock; -> return code."""
    with lock(exclusive=False):
        return run(["cmake", "--build", *args]).returncode


# ---------------------------------------------------------------- reused base trees
def release_options(cache=None):
    """The HL7CORE_* entries (name, type, value) of a CMake cache, minus FILEPATH ones (found per tree)."""
    out = {}
    for line in Path(cache or RELEASE / "CMakeCache.txt").read_text().splitlines():
        m = re.match(r"(HL7CORE_\w+):(\w+)=(.*)$", line)
        if m and m.group(2) not in ("FILEPATH", "INTERNAL"):
            out[m.group(1)] = (m.group(2), m.group(3))
    return out


def base_options(python, cache=None):
    opts = release_options(cache)
    opts["HL7CORE_BUILD_BENCH"] = ("BOOL", "ON")
    opts["HL7CORE_BUILD_PYTHON"] = ("BOOL", "ON" if python else "OFF")
    return opts


def product_exists(tree, python):
    return any((tree / "python/hl7core").glob("_core*.so")) if python else (tree / RUNNER_REL).exists()


def reusable(tree, opts, python):
    """True when tree was configured with exactly opts (recorded in tree/gate-options.json) and its product exists."""
    rec = tree / "gate-options.json"
    try:
        same = json.loads(rec.read_text()) == {k: list(v) for k, v in opts.items()}
    except (OSError, ValueError):
        return False
    return same and product_exists(tree, python)


def base_tree(sha, python=False, cmp_dir=None, cache=None, run=subprocess.run, build=locked_build, log=print):
    """The build tree of commit sha under build/cmp/<sha>/build, made once and reused; -> the tree Path."""
    top = Path(cmp_dir or ROOT / "build/cmp") / sha
    src, tree = top / "src", top / "build"
    opts = base_options(python, cache)
    if reusable(tree, opts, python):
        log(f"base tree {sha}: reused", flush=True)
        return tree
    log(f"base tree {sha}: building", flush=True)
    if not (src / "CMakeLists.txt").exists():
        src.mkdir(parents=True, exist_ok=True)
        arc = run(["git", "-C", str(ROOT), "archive", sha], capture_output=True, check=True).stdout
        run(["tar", "-x", "-C", str(src)], input=arc, check=True)
    flags = [f"-D{k}:{t}={v}" for k, (t, v) in sorted(opts.items())]
    gen = ["-G", "Ninja"] if shutil.which("ninja") else []
    run(["cmake", "-S", str(src), "-B", str(tree), *gen, "-DCMAKE_BUILD_TYPE=Release", *flags], check=True)
    rc = build([str(tree)] if python else [str(tree), "--target", "hl7core_runner"])
    if rc:
        raise RuntimeError(f"base tree {sha}: build failed ({rc})")
    (tree / "gate-options.json").write_text(json.dumps({k: list(v) for k, v in opts.items()}))
    return tree


# ---------------------------------------------------------------- equal-length copies
@contextlib.contextmanager
def equal_length_copies(a, b, parent=None, python=False):
    """Copy the two runners (python: the two <tree>/python dirs) under temp dirs of equal full-path length; yield the two
    copies' paths (python: the dirs to put on PYTHONPATH); delete the dirs after."""
    par = Path(parent or ROOT / "build/meas")
    par.mkdir(parents=True, exist_ok=True)
    dirs = []
    try:
        out = []
        for tag, src in (("a", a), ("b", b)):
            d = Path(tempfile.mkdtemp(prefix=f"gate-{tag}-", dir=par))   # fixed-length random suffix
            dirs.append(d)
            if python:
                shutil.copytree(Path(src), d / "python", symlinks=False)
                out.append(d / "python")
            else:
                shutil.copy2(src, d / "runner")
                out.append(d / "runner")
        assert len(str(out[0])) == len(str(out[1]))
        yield tuple(out)
    finally:
        for d in dirs:
            shutil.rmtree(d, ignore_errors=True)


if __name__ == "__main__":
    if sys.argv[1:2] == ["build"]:
        sys.exit(locked_build(sys.argv[2:]))
    sys.exit("usage: gate_base.py build [cmake --build args ...]")
