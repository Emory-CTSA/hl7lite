"""Gate setup helpers (ISS-376): the timing lock, reused base trees, equal-length runner copies.

    eval/perf/gate_base.py build [cmake --build args ...]   # a build under the SHARED timing lock (same as tools/build.sh)

 - Timing lock: build/meas/timing.lock (flock). A gate takes it EXCLUSIVE around its timed part (timing_lock()); a build takes
   it SHARED (locked_build(), tools/build.sh), so builds run together but never while a gate times. The gate no longer needs an
   external `flock` (a nested one would deadlock).
 - base_tree(sha): build/cmp/<sha>/{src,build}: `git archive <sha>`, a Release configure with the HL7CORE_* options of
   build/release/CMakeCache.txt (BENCH ON; PYTHON as asked), only the runner (or, for python, everything) built; reused when
   the recorded options match and the products exist.
 - equal_length_copies(): the runner (it links core statically; NEEDED libs are system ones, no RPATH) or the python package
   copied under temp dirs whose full paths have the same length, so path length cannot shift stack/env alignment.
 - layout_band() (ISS-367): this host's link-order spread for a row. relinks() relinks the base runner from its own tree
   (`ninja -t commands`, every in-tree archive rebuilt by `ar` in a seeded shuffled member order; seed 0 = archive order
   must reproduce the runner byte for byte); the gate times base vs each relink with its own pairs. Cached per (CPU
   model, tree, row) in build/meas/layout_band.json, remeasured when missing or older than the tree.
 - record_gate() (ISS-548): gate.py and gate_ab.py append one JSON line per completed run to eval/benches/results/gates.jsonl;
   pstat.py screens too (ISS-549; the ledger's other tools, phase2.py / block.py / mstat.py / custom, are reconstructed only).
frugal: ISS-376, ISS-367, ISS-548, ISS-549
"""
import contextlib
import fcntl
import json
import os
import platform
import random
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def main_checkout(root=ROOT):
    """The main checkout of a repo (the parent of the git common dir), also from a linked worktree; root itself when git cannot say."""
    try:
        out = subprocess.run(["git", "-C", str(root), "rev-parse", "--git-common-dir"], capture_output=True, text=True, timeout=30)
        if out.returncode == 0 and out.stdout.strip():
            return (Path(root) / out.stdout.strip()).resolve().parent
    except (OSError, subprocess.SubprocessError):
        pass
    return Path(root)


LOCK = main_checkout() / "build/meas/timing.lock"  # frugal: ISS-376  one lock for the main checkout and its linked worktrees
RUNNER_REL = Path("eval/benches/runners/hl7core/hl7core_runner")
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
                # frugal: ISS-482  a stale staged link (a module or file since removed) is skipped, not an error
                shutil.copytree(Path(src), d / "python", symlinks=False, ignore_dangling_symlinks=True)
                out.append(d / "python")
            else:
                shutil.copy2(src, d / "runner")
                out.append(d / "runner")
        assert len(str(out[0])) == len(str(out[1]))
        yield tuple(out)
    finally:
        for d in dirs:
            shutil.rmtree(d, ignore_errors=True)


# ---------------------------------------------------------------- layout band (ISS-367)
class LayoutUnavailable(RuntimeError):
    """The base tree cannot be relinked (no build.ninja, no in-tree archive, or seed 0 does not reproduce the runner)."""


def cpu_model(text=None):
    """The host CPU model name (/proc/cpuinfo 'model name'), or the machine type when absent."""
    try:
        text = Path("/proc/cpuinfo").read_text() if text is None else text
    except OSError:
        text = ""
    for ln in text.splitlines():
        if ln.startswith("model name"):
            return ln.split(":", 1)[1].strip()
    return os.uname().machine


# ---------------------------------------------------------------- gate verdict ledger (ISS-548)
GATES = ROOT / "eval/benches/results/gates.jsonl"  # frugal: ISS-548  tests redirect this constant to a temp file


def side_label(path):
    """frugal: ISS-548  A base/head runner or tree as the ledger names it: the sha of a build/cmp/<sha>/ tree; a checkout's own
    build/ product: that checkout's HEAD short sha (+"-dirty" with tracked changes); else the path relative to the checkout."""
    p = Path(path).resolve()
    for root in dict.fromkeys((ROOT, main_checkout())):
        try:
            rel = p.relative_to(root)
        except ValueError:
            continue
        parts = rel.parts
        if parts[:2] == ("build", "cmp") and len(parts) > 2:
            return parts[2]
        if parts[:1] == ("build",):
            git = ["git", "-C", str(root)]
            sha = subprocess.run([*git, "rev-parse", "--short", "HEAD"], capture_output=True, text=True).stdout.strip()
            dirty = subprocess.run([*git, "status", "--porcelain", "--untracked-files=no"], capture_output=True, text=True).stdout.strip()
            return (sha + ("-dirty" if dirty else "")) if sha else str(rel)
        return str(rel)
    return p.name


def record_gate(tool, mode, base, head, corpora, rows, verdict, note=None, path=None):
    """frugal: ISS-548  Append one gate run (schema gate/1, source "run") to the ledger GATES; called after a completed run only."""
    line = {"schema": "gate/1", "ts": datetime.now(timezone.utc).isoformat(timespec="seconds"), "tool": tool, "mode": mode,
            "machine": {"cpu_model": cpu_model(), "cores": os.cpu_count() or 1, "os": f"{platform.system()} {platform.release()}"},
            "base": base, "head": head, "corpora": list(corpora), "rows": rows, "verdict": verdict, "source": "run"}
    if note:
        line["note"] = note
    path = Path(path or GATES)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(line) + "\n")
    return line


def link_command(tree, run=subprocess.run):
    """frugal: ISS-367  The runner's link command in a ninja tree (`ninja -t commands`, last line, the `&&` part with -o)."""
    if not (Path(tree) / "build.ninja").exists():
        raise LayoutUnavailable(f"{tree}: no build.ninja")
    out = run(["ninja", "-C", str(tree), "-t", "commands", str(RUNNER_REL)], capture_output=True, text=True,
              check=True).stdout
    segs = [[]]
    for tok in shlex.split(out.strip().splitlines()[-1]):
        if tok == "&&":
            segs.append([])
        else:
            segs[-1].append(tok)
    cmd = next((s for s in segs if "-o" in s), None)
    if not cmd:
        raise LayoutUnavailable(f"{tree}: no link command for {RUNNER_REL}")
    return cmd


def shuffled(members, seed):
    """Archive member order for one seed: seed 0 keeps the archive's order (the control), others a seeded shuffle."""
    out = list(members)
    if seed:
        random.Random(seed).shuffle(out)
    return out


@contextlib.contextmanager
def relinks(tree, base_runner, seeds, parent=None, run=subprocess.run):
    """frugal: ISS-367  Relink the tree's runner from its own objects once per seed, every in-tree archive of the link
    rebuilt with its members in shuffled(members, seed) order; yield {seed: runner path}. Each runner sits at
    <parent>/gate-l-XXXXXXXX/runner (the same path length as equal_length_copies). Seed 0 (archive order) must reproduce
    base_runner byte for byte, else LayoutUnavailable. Temp dirs are deleted after."""
    tree = Path(tree)
    cmd = link_command(tree, run)
    archives = [i for i, t in enumerate(cmd) if t.endswith(".a") and (tree / t).is_file()]
    if not archives:
        raise LayoutUnavailable(f"{tree}: the link uses no in-tree archive")
    par = Path(parent or ROOT / "build/meas")
    par.mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix="layout-", dir=par))
    dirs = [work]
    try:
        members = {}
        for i in archives:
            x = work / f"x{i}"
            x.mkdir()
            names = run(["ar", "t", str((tree / cmd[i]).resolve())], capture_output=True, text=True,
                        check=True).stdout.split()
            if len(set(names)) != len(names):
                raise LayoutUnavailable(f"{cmd[i]}: duplicate member names")
            run(["ar", "x", str((tree / cmd[i]).resolve())], cwd=x, check=True)
            members[i] = names
        out = {}
        for seed in [0, *[s for s in seeds if s]]:
            d = Path(tempfile.mkdtemp(prefix="gate-l-", dir=par))
            dirs.append(d)
            c = list(cmd)
            for i in archives:
                a = d / f"lib{i}.a"
                run(["ar", "rcsD", str(a), *shuffled(members[i], seed)], cwd=work / f"x{i}", check=True)
                c[i] = str(a)
            c[c.index("-o") + 1] = str(d / "runner")
            run(c, cwd=tree, check=True, capture_output=True)
            out[seed] = d / "runner"
        if out[0].read_bytes() != Path(base_runner).read_bytes():
            raise LayoutUnavailable("seed 0 relink does not reproduce the base runner")
        yield {s: p for s, p in out.items() if s in seeds}
    finally:
        for d in dirs:
            shutil.rmtree(d, ignore_errors=True)


def tree_time(tree):
    """Newest mtime of the tree's runner and archives: a band older than this is stale."""
    tree = Path(tree)
    return max([p.stat().st_mtime for p in [tree / RUNNER_REL, *tree.glob("core/*.a")] if p.exists()], default=0.0)


def _load(path):
    try:
        return json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return {}


def cached_band(tree, key, cache=None, model=None):
    """frugal: ISS-545  The cached layout band (lo, hi) of a row on this host and base tree (layout_band's cache, not older
    than the tree), or None: nothing is measured."""
    hit = _load(cache or ROOT / "build/meas/layout_band.json").get(model or cpu_model(), {}).get(str(Path(tree).resolve()), {}).get(key)
    return (hit["lo"], hit["hi"]) if hit and hit.get("time", 0) >= tree_time(tree) else None


def cycles_flag(ratio, band):
    """frugal: ISS-545  Text when a head/base cycles ratio is above the row's noise band top (hi + (hi - lo), as the gate's
    layout verdict), else None; no band -> None."""
    if band is None:
        return None
    lo, hi = band
    top = hi + (hi - lo)
    return f"cycles: needs gate.py timed pairs ({ratio:.3f} above band top {top:.3f})" if ratio > top else None


def layout_band(tree, base_runner, key, time_relink, n, cache=None, relink=relinks, model=None, clock=time.time,
                log=print):
    """frugal: ISS-367  This host's link-order spread for one row: (lo, hi) of the cycles ratio relink/base over n
    shuffled seeds and the shipped order (1.0, itself one layout). time_relink(path) -> median ratio, or None (no quiet
    pairs: no band). Cached per (CPU model, tree, row) in build/meas/layout_band.json with a timestamp; remeasured when
    missing or older than the tree (tree_time). -> (lo, hi) or None."""
    path = Path(cache or ROOT / "build/meas/layout_band.json")
    model, tkey = model or cpu_model(), str(Path(tree).resolve())
    data = _load(path)
    hit = data.get(model, {}).get(tkey, {}).get(key)
    if hit and hit.get("time", 0) >= tree_time(tree):
        return hit["lo"], hit["hi"]
    seeds = list(range(1, n + 1))
    log(f"{key}: layout band: relinking the base with {n} shuffled archive orders", flush=True)
    ratios = []
    with relink(tree, base_runner, seeds) as runners:
        for s in seeds:
            r = time_relink(runners[s])
            if r is None:
                log(f"{key}: layout band: no quiet pairs (seed {s}); no band", flush=True)
                return None
            ratios.append(r)
    lo, hi = min(1.0, *ratios), max(1.0, *ratios)
    data = _load(path)  # re-read: another gate may have written meanwhile
    data.setdefault(model, {}).setdefault(tkey, {})[key] = {"lo": lo, "hi": hi, "ratios": ratios, "seeds": seeds,
                                                            "time": clock()}
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=1))
    tmp.replace(path)
    log(f"{key}: layout band {lo:.4f}..{hi:.4f} (seeds {', '.join(f'{r:.4f}' for r in ratios)})", flush=True)
    return lo, hi


def band_corpus(corpus):
    """frugal: ISS-546  The layout-band corpus of a screen corpus: its name without a trailing repeat count (vitals20 ->
    vitals, the band gate.py keys); a name without one is its own."""
    return corpus.rstrip("0123456789") or corpus


def screen_band(tree, base_runner, key, time_relink, n, cache=None, **kw):
    """frugal: ISS-546  The row's layout band for the pstat screen: the cached one, else (missing or older than the tree)
    measured and cached by layout_band, as gate.py does. -> (lo, hi), or None (no quiet pairs, or the base cannot be relinked)."""
    try:
        return layout_band(tree, base_runner, key, time_relink, n, cache=cache, **kw)
    except (LayoutUnavailable, subprocess.CalledProcessError, OSError) as e:
        print(f"{key}: no layout band: {e}", flush=True)
        return None


if __name__ == "__main__":
    if sys.argv[1:2] == ["build"]:
        sys.exit(locked_build(sys.argv[2:]))
    sys.exit("usage: gate_base.py build [cmake --build args ...]")
