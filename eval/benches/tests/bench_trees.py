"""Rebuild of the build trees the bench tests run against (the dev loop never rebuilds them, so a core or profile change
leaves them stale). A tree that was never configured (no build.ninja) is skipped, as the tests skip when it is absent."""
import fcntl
import os
import re
import shutil
import subprocess
from pathlib import Path


def _jobs():
    """Build jobs: half the CPUs this process may use (min 1), so a rebuild never runs full width beside other work."""
    try:
        n = len(os.sched_getaffinity(0))
    except AttributeError:
        n = os.cpu_count() or 1
    return str(max(1, n // 2))


def bench_tree_commands(root: Path):
    """[argv, ...] for the configured trees: the C++ runner (build/release) and the glue (core tree build/a-glue, then build/glue)."""
    cmds = []
    if (root / "build" / "release" / "build.ninja").exists():
        cmds.append(["cmake", "--build", str(root / "build" / "release"), "--target", "hl7core_runner", "--parallel", _jobs()])
    if (root / "build" / "glue" / "build.ninja").exists():
        if (root / "build" / "a-glue" / "build.ninja").exists():
            cmds.append(["cmake", "--build", str(root / "build" / "a-glue"), "--target", "hl7core", "hl7core_split", "--parallel", _jobs()])
        cmds.append(["cmake", "--build", str(root / "build" / "glue"), "--parallel", _jobs()])
    return cmds


def empty_dep_objects(tree: Path):
    """Objects whose `ninja -t deps` record lists no dependency (`#deps 0`): a depfile lost to a concurrent ninja in the tree, so a header
    change never rebuilds them. [] when ninja is absent or the tree has no deps log. frugal: ISS-537"""
    if shutil.which("ninja") is None:
        return []
    p = subprocess.run(["ninja", "-C", str(tree), "-t", "deps"], capture_output=True, text=True)
    return re.findall(r"^(\S.*?): #deps 0,", p.stdout, re.M) if p.returncode == 0 else []


def rebuild_bench_trees(root: Path, run=subprocess.run):
    """Run each build (a no-op when current), under a lock on the tree so concurrent builds of one tree do not overlap; objects with an
    empty dependency record are cleaned first so they rebuild. Returns "rebuild failed: <cmd>" of the first failing build, else None. frugal: ISS-537"""
    for cmd in bench_tree_commands(root):
        tree = Path(cmd[2])
        with open(tree / ".bench_rebuild.lock", "w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            stale = empty_dep_objects(tree)
            if stale:
                run(["ninja", "-C", str(tree), "-t", "clean", *stale], capture_output=True)
            if run(cmd, capture_output=True).returncode != 0:
                return "rebuild failed: " + " ".join(cmd)
    return None
