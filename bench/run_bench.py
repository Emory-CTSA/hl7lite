#!/usr/bin/env python
"""hl7bench orchestrator (ISS-004; contract in bench/SPEC.md).

Runs the Python contestants (hl7lite, python-hl7, hl7apy) and any external runners listed in
bench/runners/manifest.json, one fresh subprocess per (contestant, task, file, threads) so peak RSS is clean,
and merges all rows into one report (schema hl7bench/1). Reports carry numbers only: no field values, no free text,
no exception messages. Python contestants parallelise with processes (fork); `threads` = worker processes.

  python bench/run_bench.py --task tokenize extract --corpus bench/corpus/*.hl7 --out bench/results/python.json
"""
import argparse
import json
import os
import platform
import re
import resource
import shlex
import statistics
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SCHEMA = "hl7bench/1"
ROW_KEYS = ("schema", "contestant", "version", "task", "class", "messages", "bytes", "passes", "seconds", "msgs_per_s",
            "mb_per_s", "p50_us", "p99_us", "peak_rss_kb", "threads", "errors", "checks", "machine",
            "skipped", "skip_reason", "msgs_subset")
CHECK_KEYS = ("segments", "obx", "values")
SKIP_REASONS = ("missing_runner", "import_failed", "failed", "timeout", "bad_output", "unsupported_task")
PY_CONTESTANTS = ("hl7lite", "python-hl7", "hl7apy")
EQUIV_PREFIX = 100
MSG_SEP = re.compile(r"\r\n\r\n|\r\n\n|\n\n")
NUMERIC = ("NM", "NA", "SN")

_ACC = [0.0]  # keeps numeric work observable


# ---------------------------------------------------------------- corpus
def load_records(path):
    with open(path, "r", newline="", encoding="latin-1") as f:
        text = f.read()
    return [r for r in MSG_SEP.split(text) if r.strip()]


# ---------------------------------------------------------------- contestants
# each fn(msg: str) -> (segments, obx, values|None); raises on parse failure (counted, never printed).
def _num(tokens, typ):
    acc = 0.0
    if typ in NUMERIC:
        for t in tokens:
            if t:
                acc += float(t)
    _ACC[0] += acc


def _make_hl7lite(task):
    import numpy as _np
    from hl7lite.hl7_tokenizer import tokenize_hl7_message
    from hl7lite.hl7_ds import HierarchicalMessage, hl7_data_factory

    def tok(m):
        parsed, _ = tokenize_hl7_message(m)
        return len(parsed), sum(1 for s in parsed if s[0] == "OBX"), None

    def extract(m):
        parsed, names = tokenize_hl7_message(m)
        h = HierarchicalMessage(parsed, names)
        _ = (h.pid[3] if len(h.pid) > 3 else None, h.pv1[3] if len(h.pv1) > 3 else None)
        nvals = 0
        for o in h.obrs:
            _ = o["obr"][4]
            for obx in o["obx"]:
                v = obx[5]
                toks = [v] if isinstance(v, str) else v
                nvals += (1 if v else 0) if isinstance(v, str) else len(v)
                _num(toks, obx[2])
        return len(parsed), len(h.all.get("OBX", ())), nvals

    def extract_np(m):
        # same traversal and checks as extract, but numeric OBX.5 values are converted with numpy
        parsed, names = tokenize_hl7_message(m)
        h = HierarchicalMessage(parsed, names)
        _ = (h.pid[3] if len(h.pid) > 3 else None, h.pv1[3] if len(h.pv1) > 3 else None)
        nvals = 0
        for o in h.obrs:
            _ = o["obr"][4]
            for obx in o["obx"]:
                v = obx[5]
                toks = [v] if isinstance(v, str) else v
                nvals += (1 if v else 0) if isinstance(v, str) else len(v)
                if obx[2] in NUMERIC and toks:
                    try:
                        _ACC[0] += float(_np.array(toks, dtype=_np.float64).sum())
                    except ValueError:  # empty sample strings: fall back to the skip-empty loop
                        _num(toks, obx[2])
        return len(parsed), len(h.all.get("OBX", ())), nvals

    def full(m):
        parsed, names = tokenize_hl7_message(m)
        h = HierarchicalMessage(parsed, names)
        d = hl7_data_factory(h)
        d.to_row_dicts()
        return len(parsed), len(h.all.get("OBX", ())), None

    return {"tokenize": tok, "extract": extract, "extract-np": extract_np, "full": full}.get(task)


def _make_python_hl7(task):
    import hl7

    def tok(m):
        msg = hl7.parse(m)
        return len(msg), sum(1 for s in msg if str(s[0]) == "OBX"), None

    def _tokens(field):
        out = []
        for item in field:
            if isinstance(item, str):
                out.append(item)
                continue
            for c in item:
                out.append(c if isinstance(c, str) else (str(c[0]) if len(c) else ""))
        if len(out) == 1 and not out[0]:
            return []
        return out

    def extract(m):
        msg = hl7.parse(m)
        nobx = nvals = 0
        for s in msg:
            n = str(s[0])
            if n == "OBX":
                nobx += 1
                toks = _tokens(s[5])
                nvals += len(toks)
                _num(toks, str(s[2]))
            elif n == "PID" or n == "PV1":
                _ = s[3]
            elif n == "OBR":
                _ = s[4]
        return len(msg), nobx, nvals

    return {"tokenize": tok, "extract": extract}.get(task)


def _make_hl7apy(task):
    from hl7apy.parser import parse_message

    def parse(m):
        return parse_message(m, find_groups=False, validation_level=2)

    def tok(m):
        msg = parse(m)
        ch = msg.children
        return len(ch), sum(1 for c in ch if c.name == "OBX"), None

    def extract(m):
        msg = parse(m)
        ch = msg.children
        nobx = nvals = 0
        for c in ch:
            n = c.name
            if n == "PID":
                _ = c.pid_3
            elif n == "PV1":
                _ = c.pv1_3
            elif n == "OBR":
                _ = c.obr_4
            elif n == "OBX":
                nobx += 1
                typ = c.obx_2.to_er7() if c.obx_2 else ""
                toks = []
                for f in c.obx_5:
                    kids = f.children
                    if len(kids) > 1:
                        toks.extend(k.to_er7() for k in kids)
                    else:
                        e = f.to_er7()
                        toks.append(e)
                if len(toks) == 1 and not toks[0]:
                    toks = []
                nvals += len(toks)
                _num(toks, typ)
        return len(ch), nobx, nvals

    return {"tokenize": tok, "extract": extract}.get(task)


MAKERS = {"hl7lite": _make_hl7lite, "python-hl7": _make_python_hl7, "hl7apy": _make_hl7apy}


def contestant_version(name):
    from importlib import metadata
    try:
        if name == "hl7lite":
            try:
                return metadata.version("hl7lite")
            except Exception:
                import hl7lite
                return getattr(hl7lite, "__version__", "dev")
        return metadata.version({"python-hl7": "hl7", "hl7apy": "hl7apy"}[name])
    except Exception:
        return "unknown"


def machine_info():
    cpu = "unknown"
    try:
        for line in open("/proc/cpuinfo"):
            if line.startswith("model name"):
                cpu = line.split(":", 1)[1].strip()
                break
    except OSError:
        cpu = platform.processor() or "unknown"
    return {"cpu_model": cpu, "cores": os.cpu_count() or 1, "os": platform.platform()}


# ---------------------------------------------------------------- timing core
_RECS = []  # inherited by forked workers
_FN = None


def _work(span):
    a, b = span
    fn, recs = _FN, _RECS
    seg = obx = vals = errs = 0
    times = []
    pc = time.perf_counter
    for i in range(a, b):
        t0 = pc()
        try:
            s, o, v = fn(recs[i])
            seg += s
            obx += o
            vals += v or 0
        except Exception:
            errs += 1
        times.append(pc() - t0)
    return seg, obx, vals, errs, times


def _spans(n, parts):
    step = max(1, -(-n // parts))
    return [(i, min(n, i + step)) for i in range(0, n, step)]


def _merge(results):
    seg = sum(r[0] for r in results)
    obx = sum(r[1] for r in results)
    vals = sum(r[2] for r in results)
    errs = sum(r[3] for r in results)
    times = [t for r in results for t in r[4]]
    return seg, obx, vals, errs, times


def run_pass(n, pool, procs):
    t0 = time.perf_counter()
    if pool is None:
        res = [_work((0, n))]
    else:
        res = pool.map(_work, _spans(n, procs * 4))
    return time.perf_counter() - t0, _merge(res)


def child_run(a):
    """Run one (contestant, task, file, threads); write {row, equiv} to a.out."""
    global _FN, _RECS
    fn = MAKERS[a.contestant](a.task)
    if fn is None:
        raise SystemExit(3)
    recs = load_records(a.corpus)
    nbytes_total = os.path.getsize(a.corpus)
    _FN, _RECS = fn, recs
    equiv_n = min(EQUIV_PREFIX, len(recs))
    eq = _work((0, equiv_n))
    equiv = {"prefix_messages": equiv_n, "checks": dict(zip(CHECK_KEYS, eq[:3]))}

    # probe (also first warm-up) on a prefix of <= 1 MB to size the working set under the time budget
    probe_n, pb = 0, 0
    while probe_n < len(recs) and pb < 1_000_000:
        pb += len(recs[probe_n]) + 2
        probe_n += 1
    t0 = time.perf_counter()
    _work((0, probe_n))
    probe_t = max(time.perf_counter() - t0, 1e-6)
    rate = pb / probe_t / (a.threads if a.threads > 1 else 1)  # bytes/s (assume ~linear speedup)
    allowed = rate * a.budget / 4.0  # warm-up + >=3 passes
    n, cum = len(recs), 0
    if allowed < nbytes_total:
        n, cum = 0, 0
        while n < len(recs) and cum < allowed:
            cum += len(recs[n]) + 2
            n += 1
        n = max(n, min(len(recs), 10))
    subset = n < len(recs)
    nbytes = nbytes_total if not subset else sum(len(r) + 2 for r in recs[:n])

    pool = None
    if a.threads > 1:
        import multiprocessing as mp
        pool = mp.get_context("fork").Pool(a.threads)
    try:
        run_pass(n, pool, a.threads)  # warm-up
        walls, last, passes, total = [], None, 0, 0.0
        while passes < 3 or total < 2.0:
            w, r = run_pass(n, pool, a.threads)
            walls.append((w, r))
            total += w
            passes += 1
        walls.sort(key=lambda x: x[0])
        w, (seg, obx, vals, errs, times) = walls[len(walls) // 2]
    finally:
        if pool is not None:
            pool.close()
            pool.join()
    times.sort()
    p50 = times[len(times) // 2] * 1e6
    p99 = times[min(len(times) - 1, int(len(times) * 0.99))] * 1e6
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    if a.threads > 1:
        rss += resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
    row = {
        "schema": SCHEMA, "contestant": a.contestant, "version": contestant_version(a.contestant), "task": a.task,
        "class": Path(a.corpus).stem, "messages": n, "bytes": nbytes, "passes": passes, "seconds": round(w, 6),
        "msgs_per_s": round(n / w, 2), "mb_per_s": round(nbytes / 1e6 / w, 3), "p50_us": round(p50, 2),
        "p99_us": round(p99, 2), "peak_rss_kb": rss, "threads": a.threads, "errors": errs,
        "checks": {"segments": seg, "obx": obx, "values": vals if a.task == "extract" else None},
        "machine": machine_info(), "msgs_subset": subset,
    }
    Path(a.out).write_text(json.dumps({"row": row, "equiv": equiv}))


# ---------------------------------------------------------------- orchestrator
def skipped_row(name, task, cls, reason):
    return {"schema": SCHEMA, "contestant": name, "task": task, "class": cls, "skipped": True, "skip_reason": reason}


def clean_row(r):
    return {k: r[k] for k in ROW_KEYS if k in r} if isinstance(r, dict) else None


def run_child(args, contestant, task, corpus, threads, tmpdir):
    out = Path(tmpdir) / f"{contestant}.{task}.{Path(corpus).stem}.{threads}.json"
    cmd = [sys.executable, str(Path(__file__).resolve()), "--child", "--contestant", contestant, "--task", task,
           "--corpus", str(corpus), "--threads", str(threads), "--budget", str(args.budget), "--out", str(out)]
    try:
        p = subprocess.run(cmd, capture_output=True, timeout=args.budget * 4 + 300)
    except subprocess.TimeoutExpired:
        return None, skipped_row(contestant, task, Path(corpus).stem, "timeout")
    if p.returncode == 3:
        return None, skipped_row(contestant, task, Path(corpus).stem, "unsupported_task")
    if p.returncode != 0 or not out.exists():
        return None, skipped_row(contestant, task, Path(corpus).stem, "failed")
    d = json.loads(out.read_text())
    return d, None


def load_manifest():
    mp = ROOT / "bench" / "runners" / "manifest.json"
    if not mp.exists():
        return {}
    try:
        d = json.loads(mp.read_text())
    except Exception:
        return {}
    if isinstance(d, dict) and isinstance(d.get("runners"), list):  # {"runners": [{"name":..., "cmd":...}]}
        d = {r["name"]: r for r in d["runners"] if isinstance(r, dict) and "name" in r and "cmd" in r}
    return {k: v for k, v in d.items() if isinstance(v, dict) and "cmd" in v} if isinstance(d, dict) else {}


def run_external(args, name, spec, task, corpus, threads, tmpdir):
    cls = Path(corpus).stem
    if task not in spec.get("tasks", ["tokenize", "extract"]):
        return [skipped_row(name, task, cls, "unsupported_task")]
    tmpl = spec["cmd"] if isinstance(spec["cmd"], list) else shlex.split(spec["cmd"])
    exe = Path(tmpl[0]) if os.path.isabs(tmpl[0]) else ROOT / tmpl[0]
    if "/" in tmpl[0] and not exe.exists():
        return [skipped_row(name, task, cls, "missing_runner")]
    out = Path(tmpdir) / f"{name}.{task}.{cls}.{threads}.json"
    sub = {"task": task, "corpus": str(corpus), "out": str(out), "threads": str(threads)}
    cmd = [str(exe) if "/" in tmpl[0] else tmpl[0]] + [t.format(**sub) for t in tmpl[1:]]
    try:
        p = subprocess.run(cmd, capture_output=True, cwd=str(ROOT), timeout=args.budget * 8 + 300)
    except FileNotFoundError:
        return [skipped_row(name, task, cls, "missing_runner")]
    except subprocess.TimeoutExpired:
        return [skipped_row(name, task, cls, "timeout")]
    if p.returncode != 0 or not out.exists():
        return [skipped_row(name, task, cls, "failed")]
    try:
        rows = json.loads(out.read_text())
        rows = [clean_row(r) for r in (rows if isinstance(rows, list) else [rows])]
        rows = [r for r in rows if r]
    except Exception:
        return [skipped_row(name, task, cls, "bad_output")]
    return rows or [skipped_row(name, task, cls, "bad_output")]


def compare(rows, equivs):
    """Mismatch records (counts only): same class/task, same message set => checks must agree."""
    out = []
    groups = {}
    for r in rows:
        if r.get("skipped") or not r.get("checks"):
            continue
        groups.setdefault((r["class"], r["task"], r["messages"], r.get("msgs_subset", False)), []).append(r)
    for (cls, task, n, _), rs in groups.items():
        for key in CHECK_KEYS:
            vals = {r["contestant"]: r["checks"].get(key) for r in rs if r["checks"].get(key) is not None}
            if len(set(vals.values())) > 1:
                out.append({"scope": "full", "class": cls, "task": task, "check": key, "values": vals})
    eg = {}
    for e in equivs:
        eg.setdefault((e["class"], e["task"], e["prefix_messages"]), []).append(e)
    for (cls, task, n), es in eg.items():
        for key in CHECK_KEYS:
            vals = {e["contestant"]: e["checks"].get(key) for e in es if e["checks"].get(key) is not None}
            if len(set(vals.values())) > 1:
                out.append({"scope": f"prefix{n}", "class": cls, "task": task, "check": key, "values": vals})
    return out


def orchestrate(a):
    import tempfile
    corpus = [Path(c) for c in a.corpus]
    tasks = a.task
    nthreads = a.threads or os.cpu_count() or 1
    manifest = load_manifest()
    names = a.contestants or [*PY_CONTESTANTS, *manifest]
    rows, equivs = [], []
    with tempfile.TemporaryDirectory(prefix="hl7bench-") as tmp:
        for name in names:
            safe = True if name in PY_CONTESTANTS else bool(manifest.get(name, {}).get("threads_safe", True))
            tlist = [1] + ([nthreads] if safe and nthreads > 1 else [])
            for task in tasks:
                for c in corpus:
                    for th in tlist:
                        if name in PY_CONTESTANTS:
                            d, skip = run_child(a, name, task, c, th, tmp)
                            if skip:
                                rows.append(skip)
                                print(f"{name} {task} {c.stem} t={th}: skipped ({skip['skip_reason']})", flush=True)
                                continue
                            rows.append(d["row"])
                            equivs.append({"contestant": name, "class": c.stem, "task": task,
                                           "prefix_messages": d["equiv"]["prefix_messages"],
                                           "checks": d["equiv"]["checks"]})
                            r = d["row"]
                            print(f"{name} {task} {c.stem} t={th}: {r['msgs_per_s']:.0f} msg/s {r['mb_per_s']:.2f} MB/s"
                                  f" n={r['messages']} err={r['errors']}", flush=True)
                        elif name in manifest:
                            for r in run_external(a, name, manifest[name], task, c, th, tmp):
                                rows.append(r)
                                st = "skipped (%s)" % r.get("skip_reason") if r.get("skipped") else \
                                    f"{r.get('msgs_per_s', 0):.0f} msg/s"
                                print(f"{name} {task} {c.stem} t={th}: {st}", flush=True)
    mism = compare(rows, equivs)
    Path(a.out).parent.mkdir(parents=True, exist_ok=True)
    Path(a.out).write_text(json.dumps(rows, indent=1) + "\n")
    eq_path = Path(a.out).with_suffix(".equiv.json")
    eq_path.write_text(json.dumps({"mismatches": mism, "prefix_checks": equivs}, indent=1) + "\n")
    print(f"wrote {a.out} ({len(rows)} rows); equivalence mismatches: {len(mism)} (see {eq_path.name})")
    return 0


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--task", nargs="+", default=["tokenize", "extract"], choices=["tokenize", "extract", "extract-np", "full"])
    ap.add_argument("--corpus", nargs="+", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--threads", type=int, default=0, help="parallel level N (default os.cpu_count()); threads=1 always run")
    ap.add_argument("--contestants", nargs="*", help="subset (python: hl7lite python-hl7 hl7apy; plus manifest names)")
    ap.add_argument("--budget", type=float, default=60.0, help="per-run time budget (s); big files are cut to a prefix")
    ap.add_argument("--child", action="store_true", help=argparse.SUPPRESS)
    ap.add_argument("--contestant", help=argparse.SUPPRESS)
    a = ap.parse_args(argv)
    missing = [c for c in a.corpus if not Path(c).is_file()]
    if missing and not a.child:
        sys.exit(f"error: {len(missing)} corpus file(s) not found, first: {missing[0]}")
    if a.child:
        a.task, a.corpus = a.task[0], a.corpus[0]
        return child_run(a)
    return orchestrate(a)


if __name__ == "__main__":
    sys.exit(main())
