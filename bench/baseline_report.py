"""Baseline report (ISS-296): throughput, latency, memory from the ledger rows of one step5_baseline --note, plus the earlier
comparable numbers (ISS-228). Usage: .venv/bin/python bench/baseline_report.py NOTE [LEDGER] > bench/results/<name>.md
The bridge section of bench/results/pre_refactor_baseline.md was appended by hand (task full on bench/corpus).
frugal: ISS-296
"""
import json
import statistics as st
import sys
from collections import defaultdict

NOTE = sys.argv[1]
LEDGER = sys.argv[2] if len(sys.argv) > 2 else "bench/results/ledger.jsonl"
LAYER = {"hl7core": "C++ runner", "hl7core-cffi": "C ABI (cffi)", "hl7core-nb": "C ABI (nanobind)", "hl7core-py": "Python"}
# ISS-228 (.frugal/plans/night/step5-bench.md:19-36): C++ runner, median msgs/s of 5, same synth corpora, commit 99c01f2, taskset -c 2,
# shared host ("indicative only"). extract-bed there is the 5.0 binding with store_unbound=1 (before 5a-5c changed it): not comparable.
ISS228 = {("mixed", 1): 28802, ("mixed", 100): 97787, ("vitals", 1): 37192, ("vitals", 100): 174562,
          ("waveform", 1): 28380, ("waveform", 100): 80512}

rows = [json.loads(l) for l in open(LEDGER) if l.strip()]
mine = [r for r in rows if r.get("corpus_note") == NOTE]
if not mine:
    sys.exit(f"no ledger rows with corpus_note {NOTE!r}")
cells = defaultdict(list)
for r in mine:
    cells[(r["class"], r["contestant"], r["task"], r.get("store_unbound"), r.get("group"))].append(r)


def med(rs, k):
    v = [r[k] for r in rs if r.get(k) is not None]
    return st.median(v) if v else None


def fmt(x, nd=0):
    return "-" if x is None else f"{x:,.{nd}f}"


def key_sort(k):
    c, cont, task, u, g = k
    return (c, list(LAYER).index(cont) if cont in LAYER else 9, task, -1 if u is None else u, g or 0)


r0 = mine[0]
out = [f"# Pre-refactor throughput baseline (ISS-296)\n",
       f"Ledger rows with corpus_note \"{NOTE}\" in `{LEDGER}`: {len(mine)} rows, commit {r0['git_commit'][:7]}"
       f"{' (dirty tree)' if r0.get('git_dirty') else ''}, harness {r0['harness_version']}, one pinned core, one thread, "
       f"N = {max(len(v) for v in cells.values())} repeats per cell. Synthetic corpora bench/data/synth (g1 Python and C ABI cells on "
       f"a calibrated prefix; see `messages`).\n",
       "Latency is per timed call: a gN call covers N messages, so per message = value / N. Peak RSS is the whole process.\n"]
for corpus in sorted({k[0] for k in cells}):
    out.append(f"\n## {corpus}\n")
    out.append("| layer | task | u | group | messages | msgs/s best | msgs/s median | MB/s median | p50 us/call | p99 us/call | "
               "p50 us/msg | peak RSS MB | earlier (msgs/s median) |")
    out.append("|---|---|---|---|---|---|---|---|---|---|---|---|---|")
    for k in sorted((k for k in cells if k[0] == corpus), key=key_sort):
        rs = cells[k]
        _, cont, task, u, g = k
        best = max(r["msgs_per_s"] for r in rs)
        p50 = med(rs, "p50_us")
        rss = max((r["peak_rss_kb"] for r in rs if r.get("peak_rss_kb")), default=None)
        earlier = "-"
        if cont == "hl7core" and task == "full-take" and (corpus, g) in ISS228:
            m = med(rs, "msgs_per_s")
            e = ISS228[(corpus, g)]
            earlier = f"ISS-228 {e:,} ({m / e:.2f}x)"
        elif cont == "hl7core" and task == "extract-bed" and g in (1, 100):
            earlier = "not comparable: binding changed in 5a-5c"
        out.append(f"| {LAYER.get(cont, cont)} | {task} | {'' if u is None else int(u)} | {g} | {rs[0]['messages']:,} | {fmt(best)} | "
                   f"{fmt(med(rs, 'msgs_per_s'))} | {fmt(med(rs, 'mb_per_s'), 1)} | {fmt(p50, 1)} | {fmt(med(rs, 'p99_us'), 1)} | "
                   f"{fmt(None if p50 is None or not g else p50 / g, 2)} | {fmt(None if rss is None else rss / 1024, 1)} | {earlier} |")
print("\n".join(out))
