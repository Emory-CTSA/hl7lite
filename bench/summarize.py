#!/usr/bin/env python
"""Write docs/BENCHMARKS.md from hl7bench report JSON(s) (schema hl7bench/1).

  python bench/summarize.py [report.json ...] [--out docs/BENCHMARKS.md]
Default inputs: bench/results/python.json and bench/results/external.json (fixtures, logs are never read). Only
whitelisted numeric fields are read; the report never contains message content. For each report, the sibling
`<name>.equiv.json` is consulted for one number: the length of its `mismatches` list (prefix checks of subset rows).
"""
import argparse
import json
import sys
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CLASSES = ["adt", "vitals", "alarm", "waveform", "lab", "mixed"]
TASKS = ["tokenize", "extract", "extract-np", "full"]
BASE = "hl7lite"
DEFAULTS = [ROOT / "bench" / "results" / "python.json", ROOT / "bench" / "results" / "external.json"]
CHECKS = ["segments", "obx", "values"]
TASK_DOC = {"tokenize": "split records into segments/fields only",
            "extract": "also read PID, PV1, OBR and every OBX.5 value (numeric types converted)",
            "extract-np": "as extract, but numeric OBX.5 converted with numpy; hl7lite only (no gain: see notes)",
            "full": "typed-record extraction (hl7_data_factory + to_row_dicts); hl7lite only"}


def class_order(rows):
    """known synthetic classes first, then any other class label (e.g. user --group labels) alphabetically"""
    seen = {r["class"] for r in rows}
    return [c for c in CLASSES if c in seen] + sorted(seen - set(CLASSES))


def fmt(x, nd=0):
    if x is None:
        return "-"
    return f"{x:,.{nd}f}"


def table(rows):
    base = {r["threads"]: r for r in rows if r["contestant"] == BASE}
    out = ["| contestant | version | threads | msgs/s | MB/s | p50 us | p99 us | peak RSS MB | vs hl7lite | notes |",
           "|---|---|--:|--:|--:|--:|--:|--:|--:|---|"]
    for r in sorted(rows, key=lambda r: (r["contestant"] != BASE, r["contestant"], r["threads"])):
        b = base.get(r["threads"])
        sp = "1.0x" if r is b else (f"{r['mb_per_s'] / b['mb_per_s']:.{3 if r['mb_per_s'] / b['mb_per_s'] < 0.1 else 2}f}x" if b and b["mb_per_s"] else "-")
        notes = []
        if r.get("msgs_subset"):
            notes.append(f"first {r['messages']} msgs only (time budget)")
        if r.get("errors"):
            notes.append(f"{r['errors']} errors")
        out.append(f"| {r['contestant']} | {r.get('version', '')} | {r['threads']} | {fmt(r['msgs_per_s'])} | "
                   f"{fmt(r['mb_per_s'], 2)} | {fmt(r['p50_us'], 1)} | {fmt(r['p99_us'], 1)} | "
                   f"{fmt(r['peak_rss_kb'] / 1024, 0)} | {sp} | {'; '.join(notes)} |")
    return out


def error_section(ok):
    bad = sorted((r for r in ok if r.get("errors")), key=lambda r: (r["contestant"], r["task"], r["class"], r["threads"]))
    L = ["## Rows with errors", ""]
    if not bad:
        return L + ["none", ""]
    L += ["| contestant | task | class | threads | errors | messages | share of messages (%) |", "|---|---|---|--:|--:|--:|--:|"]
    for r in bad:
        share = 100.0 * r["errors"] / r["messages"] if r.get("messages") else None
        L.append(f"| {r['contestant']} | {r['task']} | {r['class']} | {r['threads']} | {r['errors']} | "
                 f"{r.get('messages', '-')} | {fmt(share, 2)} |")
    L += ["", "Failed messages abort partway and cost less than complete ones, so throughput on those rows is slightly "
          "overstated (not measured)."]
    if any(r["contestant"] == BASE and r["task"] == "full" for r in bad):
        L.append("In the current data these are hl7lite `full` rows failing on empty OBX.5 (known bug R-04 / ISS-014).")
    return L + [""]


def _positions(r):
    """well-formed [file_index, record_index, bytes, segments] entries of a row (anything else is ignored)"""
    v = r.get("error_positions")
    return [tuple(e) for e in v if isinstance(e, list) and len(e) == 4
            and all(isinstance(x, int) and not isinstance(x, bool) and x >= 0 for x in e)] if isinstance(v, list) else []


def failing_section(ok):
    bad = sorted((r for r in ok if r.get("errors")), key=lambda r: (r["contestant"], r["task"], r["class"], r["threads"]))
    L = ["## Failing records", ""]
    if not bad:
        return L + ["none", ""]
    multi = defaultdict(dict)  # (class, file, record) -> {contestant: (bytes, segments)}
    for r in bad:
        pos = _positions(r)
        head = f"{r['contestant']} / {r['task']} / {r['class']} / {r['threads']} threads: "
        if not pos:
            L.append(f"- {head}{r['errors']} errors, no positions recorded (older report or runner without locator)")
            continue
        n = f"first {len(pos)} of {r['errors']}" if len(pos) < r["errors"] else f"all {r['errors']}"
        L.append(f"- {head}{n}")
        L += [f"  - file {f} record {i} ({b} bytes, {sg} {'segment' if sg == 1 else 'segments'})" for f, i, b, sg in pos]
        for f, i, b, sg in pos:
            multi[(r["class"], f, i)][r["contestant"]] = (b, sg)
    L += ["", "### Records failing in more than one contestant", ""]
    shared = sorted((k, v) for k, v in multi.items() if len(v) > 1)
    if shared:
        for (cls, f, i), v in shared:
            b, sg = next(iter(v.values()))
            L.append(f"- {cls} file {f} record {i} ({b} bytes, {sg} {'segment' if sg == 1 else 'segments'}): {', '.join(sorted(v))}")
    else:
        L.append("none")
    L += ["", "`file` is the 0-based index in the natural-order file list of that class's paths (same `--corpus`/`--group`/"
          "`--glob`/`--no-recursive` flags); `record` is the 0-based index within the file. Positions come from the first "
          "measured pass, at most 20 per row. `bench/inspect_record.py` shows a record's structure.", ""]
    return L


EQUIV_PREFIX = 100  # keep in sync with run_bench.EQUIV_PREFIX / EQUIV_PREFIX_BYTES (a test asserts it)
EQUIV_PREFIX_BYTES = 1048576
PREFIX_TEXT = (f"first {EQUIV_PREFIX} records or {EQUIV_PREFIX_BYTES:,} bytes of the stream, whichever comes first")


def prefix_section(ok, sub, prefix_mism):
    """prefix_checks (bounded stream prefix, see PREFIX_TEXT) compared across ALL contestants per class and task, subset
    contestants included. Rows without the field are not compared."""
    L = [f"### Prefix checks ({PREFIX_TEXT}, all contestants)", ""]
    grp = defaultdict(lambda: defaultdict(set))  # (task, class, check) -> contestant -> values
    for r in ok:
        for ck, v in (r.get("prefix_checks") or {}).items():
            if v is not None and ck in CHECKS:
                grp[(r["task"], r["class"], ck)][r["contestant"]].add(v)
    L.append("Subset contestants (time-budget prefix): " + (", ".join(f"`{c}`" for c in sub) or "none") + ".")
    if not grp:
        return L + ["", "No row carries `prefix_checks`; nothing compared."
                    + (f" `.equiv.json` lists {prefix_mism} mismatches." if prefix_mism is not None else ""), ""]
    keys = sorted(grp, key=lambda k: (TASKS.index(k[0]) if k[0] in TASKS else 99, k[1], CHECKS.index(k[2])))
    bad = [k for k in keys if len({v for vs in grp[k].values() for v in vs}) > 1]
    cells = defaultdict(list)
    for k in keys:
        cells[(k[0], k[1])].append(k)
    L += ["", f"{len(cells) - len({(k[0], k[1]) for k in bad})} of {len(cells)} (task, class) pairs agree on every check "
          f"across all contestants that report them.", "",
          "| task | class | contestants | segments | obx | values | verdict |", "|---|---|--:|--:|--:|--:|---|"]
    for (task, cls), ks in cells.items():
        n = len({c for k in ks for c in grp[k]})
        cols = {k[2]: "/".join(str(x) for x in sorted({v for vs in grp[k].values() for v in vs})) for k in ks}
        ok_ = not any(k in bad for k in ks)
        L.append(f"| {task} | {cls} | {n} | {cols.get('segments', '-')} | {cols.get('obx', '-')} | "
                 f"{cols.get('values', '-')} | {'agree' if ok_ else 'DISAGREE'} |")
    L += ["", "Prefix disagreements:", ""]
    if bad:
        L += ["| task | class | check | per-contestant counts |", "|---|---|---|---|"]
        for t, c, k in bad:
            L.append(f"| {t} | {c} | {k} | " + ", ".join(f"{n}={'/'.join(str(x) for x in sorted(v))}"
                                                         for n, v in sorted(grp[(t, c, k)].items())) + " |")
    else:
        L.append("none")
    return L + [""]


def cross_section(ok, prefix_mism):
    full = [r for r in ok if not r.get("msgs_subset")]
    sub = sorted({r["contestant"] for r in ok if r.get("msgs_subset")})
    L = ["## Cross-contestant equivalence", "",
         "Compared per class and task on full-file rows only (rows flagged `msgs_subset` excluded; rows with errors "
         "excluded because their counts are partial). Checks with no value (`-`) are not compared. Each contestant's "
         "own rows (all thread counts) must also agree with themselves.", ""]
    agree, dis = [], []
    for task in TASKS:
        for cls in class_order(full):
            grp = [r for r in full if r["task"] == task and r["class"] == cls and not r.get("errors")]
            if not grp:
                continue
            for ck in CHECKS:
                vals = defaultdict(set)
                for r in grp:
                    v = (r.get("checks") or {}).get(ck)
                    if v is not None:
                        vals[r["contestant"]].add(v)
                if not vals:
                    continue
                flat = {v for vs in vals.values() for v in vs}
                if len(flat) == 1 and len(vals) >= 1:
                    agree.append((task, cls, ck, len(vals), next(iter(flat))))
                else:
                    dis.append((task, cls, ck, {c: sorted(vs) for c, vs in sorted(vals.items())}))
    multi = [a for a in agree if a[3] > 1]
    L.append(f"Agreement: {len(multi)} of {len(multi) + len(dis)} multi-contestant (class, task, check) groups agree; "
             f"{len(agree) - len(multi)} further groups have a single contestant (nothing to compare).")
    L.append("")
    if multi:
        L += ["| task | class | check | contestants | count |", "|---|---|---|--:|--:|"]
        L += [f"| {t} | {c} | {k} | {n} | {fmt(v)} |" for t, c, k, n, v in multi]
        L.append("")
    L.append("Disagreements:")
    L.append("")
    if dis:
        L += ["| task | class | check | per-contestant counts |", "|---|---|---|---|"]
        for t, c, k, vs in dis:
            L.append(f"| {t} | {c} | {k} | " + ", ".join(f"{n}={'/'.join(str(x) for x in v)}" for n, v in vs.items()) + " |")
        if any(k == "values" for _, _, k, _ in dis):
            L += ["", "`values` is defined lexically in `bench/SPEC.md` (0 if OBX.5 is empty, else 1 + count of `~` and `^`). "
                  "A disagreement is a real difference, or a runner that has not yet adopted the definition."]
    else:
        L.append("none")
    L += [""] + prefix_section(ok, sub, prefix_mism)
    return L


# frugal: REQ-030
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("reports", nargs="*")
    ap.add_argument("--synthetic", action="store_true",
                    help="describe the data as the synthetic corpus even when report paths are given")
    ap.add_argument("--out", default=None,
                    help="default: docs/BENCHMARKS.md for the default reports, else <first report>.md beside it")
    a = ap.parse_args()
    docs_md = ROOT / "docs" / "BENCHMARKS.md"
    out = Path(a.out) if a.out else (Path(a.reports[0]).with_suffix(".md") if a.reports else docs_md)
    paths = [Path(p) for p in a.reports] or [p for p in DEFAULTS if p.exists()]
    rows, mism, have_eq = [], 0, False
    for p in paths:
        rows += json.loads(p.read_text())
        eq = p.with_suffix(".equiv.json")
        if eq.exists():
            have_eq = True
            mism += len(json.loads(eq.read_text()).get("mismatches", []))
    ok = [r for r in rows if not r.get("skipped")]
    skipped = [r for r in rows if r.get("skipped")]
    mach = ok[0]["machine"] if ok else {}
    synthetic = a.synthetic or not a.reports   # explicit report paths are user-supplied data unless --synthetic
    srcs = ", ".join(f"`{p.name}`" for p in paths)
    if synthetic:
        head = ("**Synthetic data only.** Every number below comes from the seeded synthetic corpus produced by "
                "`bench/gen_corpus.py` (fake identifiers, no PHI). Throughput on real data will differ; treat these as "
                "relative comparisons between parsers on the same inputs, not absolute figures. Results on real "
                "clinical streams (numbers only) are in `docs/BENCHMARKS_REALDATA.md`. Generated by "
                f"`bench/summarize.py` from {srcs}.")
        corpus = ("- Corpus: one ~22 MB file per class (`adt` ~1 KB/msg, `vitals` 5-20 KB, `alarm` 2-5 KB, `waveform` "
                  "50-200 KB, `lab` 2-5 KB) plus `mixed`; includes Z-segments, escape sequences, repeated OBX analytes "
                  "and empty fields.")
        streams = []
    else:
        head = ("**User-supplied data.** The numbers come from the streams listed under Streams, run on this machine; "
                "file names are not recorded anywhere. Treat them as relative comparisons between parsers on the same "
                f"inputs. Generated by `bench/summarize.py` from {srcs}.")
        corpus = ("- Streams: each class is an ordered list of files read one at a time (see Streams); with `--threads N` "
                  "up to N files are processed at once, one per worker.")
        by = {}
        for r in ok:
            s = by.setdefault(r["class"], {"files": 0, "bytes": 0, "msgs": 0})
            s["files"] = max(s["files"], r.get("stream_files") or 0)
            s["bytes"] = max(s["bytes"], r.get("stream_bytes") or 0)
            s["msgs"] = max(s["msgs"], r.get("messages") or 0)
        streams = ["## Streams", "", "| class | files | size MB | messages (largest count in any row) |", "|---|--:|--:|--:|"]
        for cls in class_order(ok):
            s = by[cls]
            streams.append(f"| {cls} | {s['files'] or '-'} | {s['bytes'] / 1e6:,.1f} | {s['msgs']:,} |" if s["bytes"]
                           else f"| {cls} | - | - | {s['msgs']:,} |")
        streams += ["", "The message count is exact only if some contestant processed the whole stream (a row without a "
                    "`first N msgs only` note); otherwise it is a lower bound.", ""]
    L = ["# hl7lite parser benchmarks (hl7bench)", "", head, "",
         "## Machine", "",
         f"- CPU: {mach.get('cpu_model', '?')} ({mach.get('cores', '?')} logical cores)",
         f"- OS: {mach.get('os', '?')}", "", *streams,
         "## Method", "",
         corpus,
         "- Per run: one warm-up pass, then full passes until at least 2 s and 3 passes; the median pass is reported. "
         "p50/p99 are per-message latencies in that pass. Each run is a fresh process.",
         "- Python contestants parallelise with processes (fork, `threads` = worker processes); the GIL prevents "
         "thread-level scaling. Speedup is the MB/s ratio against hl7lite at the same thread count.",
         "- Equivalence checks per file: segment count, OBX count, `values` (lexical: 0 for an empty OBX.5, else 1 + number of `~` and `^`). "
         "Mismatches are listed below, never hidden.", "",
         "Tasks: " + "; ".join(f"`{t}` = {d}" for t, d in TASK_DOC.items()) + ".", "",
         "## Caveats", "",
         "- `msgs_subset` rows: a contestant that cannot finish a pass within the per-pass time budget (`--budget`) runs "
         "a time-budget prefix of the stream (the row notes give the message count): python-hl7, hl7apy and HAPI on "
         "the synthetic corpus, and on a large stream any contestant. Their MB/s and msgs/s are rates over that prefix, "
         "so rows of different contestants cover different parts of the stream and are comparable only if the data is "
         "homogeneous (MB/s is the safer rate); their checks are not comparable with full-stream counts.",
         "- Parallelism changed: synthetic reports in docs/BENCHMARKS.md were produced before the file-level "
         "parallelism change (multi-thread rows then used record-level parallelism within one file); multi-thread "
         "rows from now on use whole files per worker (`threads` = effective workers, min(N, files)).",
         "- `values` is now defined lexically for every runner (0 if OBX.5 is empty, else 1 + the number of `~` and `^` "
         "characters) and rows carry `prefix_checks`; reports produced before that change count `values` per runner "
         "(externals: `~` tokens; Python: components), so their `values` disagreements on waveform and mixed are an "
         "artifact of the old definitions and clear on a re-run.",
         "- Peak RSS includes the in-memory corpus; for threads > 1 it is the parent plus the largest worker, so it is "
         "not a per-parser memory cost.",
         "- HAPI (`java-hapi-hl7v2`): generic parser (no profile-specific model), warm JVM (the warm-up pass covers JIT), "
         "one parser per thread. It timed out on the 100 KB waveform messages (see Skipped).",
         "- Go (`go-esequiel378-hl7`): `ParseGeneric` allocates a 1 MiB scanner buffer per message, which dominates "
         "small messages and depresses Go numbers on `adt`/`alarm`/`lab`. Go also does not scale with workers on a "
         "many-file stream (a 400-file test: 6.4k msg/s at 1 worker, 5.0k at 8, with per-message p50 rising from "
         "130 to 350 us); allocation or GC contention is suspected, not profiled.",
         "- External baselines are not equal-work comparisons where noted in `bench/RESULTS_NOTES.md`: "
         "`cpp-split-baseline` is a string_view split, not an HL7 library (native lower bound); the Rust and Go "
         "libraries and HAPI each use their own segment/field model and normalise separators, so their `extract` work "
         "differs from hl7lite's.", ""]
    for task in TASKS:
        trows = [r for r in ok if r["task"] == task]
        if not trows:
            continue
        L += [f"## Task: {task}", ""]
        for cls in class_order(trows):
            crow = [r for r in trows if r["class"] == cls]
            if crow:
                L += [f"### {task} / {cls}", ""] + table(crow) + [""]
    L += error_section(ok)
    L += failing_section(ok)
    L += cross_section(ok, mism if have_eq else None)
    L += ["## Skipped", ""]
    if skipped:
        agg = defaultdict(set)
        for r in skipped:
            why = r.get("skip_reason", "?") + (f" ({r['skip_detail']})" if r.get("skip_detail") else "")
            agg[(r["contestant"], r["task"], why)].add(r.get("class", "?"))
        L += ["| contestant | task | reason | classes |", "|---|---|---|---|"]
        for (c, t, why), cls in sorted(agg.items()):
            L.append(f"| {c} | {t} | {why} | {', '.join(sorted(cls))} |")
        L += ["", "`unsupported_task`: the contestant has no `full` (typed-record) implementation. `timeout`: the run "
              "exceeded its time limit."]
    else:
        L.append("None.")
    L.append("")
    if out.resolve() == docs_md.resolve() and not ok:
        sys.exit(f"refusing to overwrite {docs_md.name} with a report that has no successful rows")
    out.write_text("\n".join(L))
    print(f"wrote {out}: {len(ok)} rows, {len(skipped)} skipped, {mism} sidecar equivalence mismatches")


if __name__ == "__main__":
    main()
