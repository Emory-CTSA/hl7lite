"""ISS-219 (R23): Python glue overhead over the C ABI: _core (nanobind), nanobind (_core_nb), cffi ABI mode.

Build first (see .frugal/plans/night/iss-219.md), then:  taskset -c 2 .venv/bin/python eval/benches/glue/glue_bench.py
Per glue and corpus: add per message (group 1), add_list in groups of 100, then take() building numpy views of every
column; min of REPEATS wall times, us/message. Overhead = glue - C reference (build/glue/c_ref: the same hl7c_* calls
from a C loop, no Python). PARITY compares digests of add outputs, take() column bytes and report() across glues.
"""

from __future__ import annotations

import argparse
import hashlib
import os
import platform
import subprocess
import sys
import time

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.abspath(os.path.join(HERE, "..", "..", ".."))
BUILD = os.path.join(REPO, "build", "glue")
sys.path.insert(0, HERE)
sys.path.insert(0, BUILD)

import cffi_glue  # noqa: E402


def _ext_path(mod) -> str:
    return os.path.abspath(mod.__file__)


# ---- adapters: same four operations, same output layout ----------------------------------------------------------


class PybindAdapter:
    name = "_core (nanobind)"

    def __init__(self, js: str):
        from hl7core import _core

        prof, status, path, _ = _core.site_load(js)
        if prof is None:
            raise ValueError(f"profile: {status} {path}")
        self.s = _core.Session(prof)

    def add(self, m, i):  # frugal: ISS-296  the glues' 4 fields; _core adds the ISS-242 warn counts
        return self.s.add(m, i)[:4]

    def add_list(self, ms, base):  # the glues' 5 lists; _core adds the ISS-242 warn array
        return self.s.add_list(ms, None, base)[:5]

    def take(self):
        res = []
        for b in self.s.take():
            cols = []
            for c, d in enumerate(b.column_infos()):
                arrs = [b.validity(c), b.data(c, -1), b.offsets(c, -1)]
                for k in range(d["child_count"]):
                    arrs.append(b.data(c, k))
                    arrs.append(b.offsets(c, k))
                cols.append(arrs)
            res.append((b, cols))
        return res

    def report(self):
        return self.s.report()


class NanobindAdapter:
    name = "nanobind"

    def __init__(self, js: str):
        import _core_nb

        self.s = _core_nb.Session(js)
        self.add = self.s.add
        self.add_list = self.s.add_list
        self.take = self.s.take
        self.report = self.s.report


class CffiAdapter:
    name = "cffi"

    def __init__(self, js: str):
        self.s = cffi_glue.Session(js)
        self.add = self.s.add
        self.add_list = self.s.add_list
        self.take = self.s.take
        self.report = self.s.report


GLUES = [PybindAdapter, NanobindAdapter, CffiAdapter]

# ---- measurement ---------------------------------------------------------------------------------------------------


def run_single(cls, js, msgs):
    s = cls(js)
    add = s.add
    t0 = time.perf_counter()
    for i, m in enumerate(msgs):
        add(m, i)
    return time.perf_counter() - t0


def run_group(cls, js, chunks):
    s = cls(js)
    add_list = s.add_list
    t0 = time.perf_counter()
    for base, ch in chunks:
        add_list(ch, base)
    t1 = time.perf_counter()
    res = s.take()
    t2 = time.perf_counter()
    del res
    return t1 - t0, t2 - t1


def digest(cls, js, msgs, chunks) -> str:
    """Digest of add outputs (group 1 and 100), every take() view (dtype, length, bytes) and report()."""
    h = hashlib.blake2b(digest_size=12)
    s = cls(js)
    for i, m in enumerate(msgs):
        h.update(repr(s.add(m, i)).encode())
    s = cls(js)
    for base, ch in chunks:
        h.update(repr(s.add_list(ch, base)).encode())
    taken = s.take()
    for _, cols in taken:
        for arrs in cols:
            for a in arrs:
                a = np.asarray(a)
                if a.size and a.flags.writeable:
                    raise AssertionError(f"{cls.name}: take() view is writeable")
                h.update(f"{a.dtype.str}:{a.size};".encode())
                h.update(a.tobytes())
    h.update(repr(sorted(_flat(s.report()))).encode())
    del taken
    return h.hexdigest()


def _flat(d, pre=""):
    for k, v in d.items():
        if isinstance(v, dict):
            yield from _flat(v, f"{pre}{k}.")
        elif not (int(v) == -1 and k.startswith("first_")):  # frugal: ISS-296  -1 "none" pairs: _core omits them (ISS-223)
            yield (f"{pre}{k}", int(v))


def c_reference(profile, corpus, n, repeats):
    exe = os.path.join(BUILD, "c_ref")
    out = subprocess.run([exe, profile, corpus, str(n), str(repeats)], check=True, capture_output=True, text=True)
    return {k: float(v) for k, v in (p.split("=") for p in out.stdout.split())}


IMPORT_SNIPPET = (
    "import sys,time,importlib.util,numpy;sys.path[:0]={paths!r};t=time.perf_counter();"
    "{stmt};print(time.perf_counter()-t)"
)


def import_time(stmt: str, paths: list[str], repeats: int) -> float:
    """Fresh interpreter, numpy preloaded (all three need it), min of repeats; seconds."""
    code = IMPORT_SNIPPET.format(paths=paths, stmt=stmt)
    best = 1e9
    for _ in range(repeats):
        out = subprocess.run([sys.executable, "-c", code], check=True, capture_output=True, text=True)
        best = min(best, float(out.stdout.strip()))
    return best


def load_ext_stmt(name: str, path: str) -> str:
    return (
        f"s=importlib.util.spec_from_file_location({name!r},{path!r});m=importlib.util.module_from_spec(s);"
        "s.loader.exec_module(m)"
    )


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--n", type=int, default=20000, help="first N messages per corpus")
    ap.add_argument("--repeats", type=int, default=5)
    ap.add_argument("--profile", default=os.path.join(REPO, "profiles", "sites", "emory.profile.json"))
    ap.add_argument("--corpus", nargs="+", default=[os.path.join(REPO, "eval", "benches", "data", "synth", f) for f in
                                                     ("vitals.hl7", "waveform.hl7")])
    args = ap.parse_args()
    with open(args.profile, encoding="utf-8") as f:
        js = f.read()

    cpu = next((ln.split(":", 1)[1].strip() for ln in open("/proc/cpuinfo") if ln.startswith("model name")), "?")
    aff = sorted(os.sched_getaffinity(0))
    print(f"cpu: {cpu}; affinity {aff}; python {platform.python_version()}; repeats {args.repeats}")

    parity_ok = True
    for corpus in args.corpus:
        with open(corpus, "rb") as f:
            msgs = cffi_glue.split_blank(f.read(), args.n)
        n = len(msgs)
        chunks = [(k, msgs[k : k + 100]) for k in range(0, n, 100)]
        ref = c_reference(args.profile, corpus, n, args.repeats)
        ref_take_ms = ref["take_us"] * n / 1e3
        print(f"\n{os.path.basename(corpus)}: {n} messages; C ref: add {ref['single_us']:.3f} us/msg, "
              f"add+report {ref['group_us']:.3f} us/msg, take {ref_take_ms:.4f} ms")
        print(f"{'glue':<17} {'g1 us':>8} {'g1 ovh':>7} {'g100 us':>8} {'g100 ovh':>8} {'take ms':>8} {'take ovh':>8}")
        tiny = [b"X"] * n
        tiny_chunks = [(k, tiny[k : k + 100]) for k in range(0, n, 100)]
        inf = float("inf")
        best = {cls.name: {"g1": inf, "g100": inf, "take": inf, "t1": inf, "t100": inf} for cls in GLUES}
        for _ in range(args.repeats):  # interleaved: drift (thermal, turbo) hits every glue alike
            for cls in GLUES:
                b = best[cls.name]
                b["g1"] = min(b["g1"], run_single(cls, js, msgs))
                g, t = run_group(cls, js, chunks)
                b["g100"], b["take"] = min(b["g100"], g), min(b["take"], t)
                b["t1"] = min(b["t1"], run_single(cls, js, tiny))
                b["t100"] = min(b["t100"], run_group(cls, js, tiny_chunks)[0])
        for cls in GLUES:
            b = best[cls.name]
            g1, g100, tk = b["g1"] * 1e6 / n, b["g100"] * 1e6 / n, b["take"] * 1e3
            print(f"{cls.name:<17} {g1:8.3f} {g1 - ref['single_us']:7.3f} {g100:8.3f} {g100 - ref['group_us']:8.3f} "
                  f"{tk:8.4f} {tk - ref_take_ms:8.4f}")
        print(f"isolated call cost (1-byte reject message; C ref add {ref['tiny_single_us']:.3f}, "
              f"add+report {ref['tiny_group_us']:.3f} us/msg):")
        print(f"{'glue':<17} {'g1 us':>8} {'g1 ovh':>7} {'g100 us':>8} {'g100 ovh':>8}")
        for cls in GLUES:
            b = best[cls.name]
            t1, t100 = b["t1"] * 1e6 / n, b["t100"] * 1e6 / n
            print(f"{cls.name:<17} {t1:8.3f} {t1 - ref['tiny_single_us']:7.3f} {t100:8.3f} "
                  f"{t100 - ref['tiny_group_us']:8.3f}")
        digests = {cls.name: digest(cls, js, msgs, chunks) for cls in GLUES}
        same = len(set(digests.values())) == 1
        parity_ok &= same
        print("digests: " + ", ".join(f"{k}={v}" for k, v in digests.items()))

    print("\nimport (fresh interpreter, numpy preloaded, min of 5) and size:")
    from hl7core import _core

    import _core_nb

    clib = os.path.join(BUILD, "libhl7core_c.so")
    rows = [
        ("_core (nanobind)", load_ext_stmt("_core", _ext_path(_core)), [_ext_path(_core)], "core linked in"),
        ("nanobind", load_ext_stmt("_core_nb", _ext_path(_core_nb)), [_ext_path(_core_nb), clib], "+ libhl7core_c.so"),
        ("cffi", "import cffi_glue", [os.path.join(HERE, "cffi_glue.py"), clib], "+ libhl7core_c.so"),
    ]
    for name, stmt, files, note in rows:
        t = import_time(stmt, [HERE, BUILD], 5)
        sizes = [os.path.getsize(p) for p in files]
        print(f"{name:<17} import {t * 1e3:6.2f} ms  glue {sizes[0] / 1024:7.1f} KiB  total {sum(sizes) / 1024:7.1f} KiB "
              f"({note})")
    print(f"\nPARITY {'same' if parity_ok else 'different'}")
    return 0 if parity_ok else 1


if __name__ == "__main__":
    sys.exit(main())
