#!/usr/bin/env python3
"""Measure the parse amplification (AMP) of the contestants that reuse a parsed stream (ISS-372, SPEC.md "Parse reuse").

AMP = (peak RSS of a row that parses a synthetic slice and keeps the parsed set) - (peak RSS of the same row on a tiny slice), divided
by the raw bytes of the slice; the maximum over the operations and classes measured. The orchestrator's memory guard is
stream_bytes x copies x AMP <= MemAvailable / 2 (run_bench.reuse_parsed_for). Peak RSS is that of the whole child process tree
(`/usr/bin/time -f %M`: its own RSS is ~1 MB, a Python wrapper's would be the floor of every run), so a runtime's own heap growth counts.

  python eval/benches/measure_amp.py [--classes adt waveform] [--bytes N] [--write] [NAME ...]

Prints `NAME AMP` per contestant (`NAME not measured: why` when a row skipped). --write stores `amp` in eval/benches/runners/manifest.json
(external runners) and prints the PY_META values for run_bench.py (Python contestants; edit them in by hand).
No benchmark timing is involved: one pass, budget 0.

frugal: ISS-372
"""
import argparse
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import run_bench  # noqa: E402

DEFAULT_CLASSES = ("adt", "waveform")  # small segments, and long OBX-5 values: the two extremes of eval/benches/corpus
DEFAULT_BYTES = 2_000_000  # record bytes of the measured slice (the tiny slice is one record)
_PEAKS = []


def _launch_measured(cmd, core=None, **kw):
    """run_bench._launch replacement: the command runs under /usr/bin/time, which writes its peak RSS (KB) to a file."""
    fd, peak = tempfile.mkstemp(prefix="amp_peak_")
    os.close(fd)
    p = subprocess.run(["/usr/bin/time", "-f", "%M", "-o", peak, *cmd], **kw)
    try:
        _PEAKS.append(int(Path(peak).read_text().split()[-1]))
    except (ValueError, IndexError):
        _PEAKS.append(0)
    finally:
        os.unlink(peak)
    return p


def _peak_of(args, name, spec, task, group, tmp):
    """-> peak RSS (KB) of one reuse row of (name, task) on `group`, or the skip reason."""
    _PEAKS.clear()
    if name in run_bench.PY_CONTESTANTS:
        d, skip = run_bench.run_child(args, name, task, group, 1, tmp, None, reuse=True)
        rows = [skip] if skip else [d["row"]]
    else:
        rows = run_bench.run_external(args, name, spec, task, group, 1, tmp, None, reuse=True)
    bad = [r for r in rows if r.get("skipped")]
    if bad or not _PEAKS:
        return None, bad[0].get("skip_reason", "failed") if bad else "no peak"
    return _PEAKS[-1], None


def measure(name, spec, classes, nbytes, tmp):
    """-> (amp or None, note). Max over the operations the contestant runs and the classes."""
    meta = run_bench.contestant_meta(name, {name: spec} if spec else None)
    tasks = [t for t in run_bench.PREPARSED
             if (t in run_bench.PY_TASKS.get(name, ()) if name in run_bench.PY_CONTESTANTS else t in (spec or {}).get("tasks", []))]
    if not meta.get("reuse_parsed") or not tasks:
        return None, "not eligible for reuse"
    args = argparse.Namespace(budget=0, min_passes=1)
    best = 0.0
    for cls in classes:
        src = run_bench.ROOT / "eval" / "benches" / "corpus" / f"{cls}.hl7"
        sl = run_bench.make_slice(src, nbytes, Path(tmp) / f"{cls}.big.hl7") or src
        tiny = Path(tmp) / f"{cls}.tiny.hl7"
        tiny.write_bytes(("\n\n".join(run_bench.load_records(str(src))[:1]) + "\n\n").encode("latin-1"))
        raw = sum(len(r) for r in run_bench.load_records(str(sl)))
        for task in tasks:
            peaks = []
            for f in (tiny, sl):
                grp = (cls, run_bench.write_list(f"{cls}.{f.stem}", [f], tmp), [f])
                kb, why = _peak_of(args, name, spec, task, grp, tmp)
                if kb is None:
                    return None, f"{task}/{cls}: {why}"
                peaks.append(kb)
            best = max(best, (peaks[1] - peaks[0]) * 1024 / raw)
    return round(best, 2), ""


def set_manifest_amp(text, name, amp):
    """Insert or replace `"amp": X,` in the manifest block of runner `name` (the file's layout stays as it is)."""
    m = re.search(r'(\n *)"name": "%s",' % re.escape(name), text)
    if not m:
        raise KeyError(name)
    end = text.index("\n  }", m.end())
    block = text[m.start():end]
    if '"amp":' in block:
        block2 = re.sub(r'"amp": [0-9.]+', f'"amp": {amp}', block)
    else:
        block2 = block.replace(m.group(0), f'{m.group(0)}{m.group(1)}"amp": {amp},', 1)
    return text[:m.start()] + block2 + text[end:]


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("names", nargs="*")
    ap.add_argument("--classes", nargs="+", default=list(DEFAULT_CLASSES))
    ap.add_argument("--bytes", type=int, default=DEFAULT_BYTES)
    ap.add_argument("--write", action="store_true")
    a = ap.parse_args(argv)
    run_bench._launch = _launch_measured
    manifest = run_bench.load_manifest()
    names = a.names or [n for n in (*run_bench.PY_CONTESTANTS, *manifest) if run_bench.contestant_meta(n, manifest).get("reuse_parsed")]
    mpath = run_bench.ROOT / "eval" / "benches" / "runners" / "manifest.json"
    text = mpath.read_text()
    with tempfile.TemporaryDirectory() as tmp:
        for n in names:
            amp, why = measure(n, manifest.get(n), a.classes, a.bytes, tmp)
            if amp is None:
                print(f"{n} not measured: {why}", flush=True)
                continue
            print(f"{n} {amp}", flush=True)
            if a.write and n in manifest:
                text = set_manifest_amp(text, n, amp)
    if a.write:
        mpath.write_text(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
