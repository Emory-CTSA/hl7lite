"""Baseline report (ISS-296): throughput, latency, memory from the ledger rows of one step5_baseline --note, plus the earlier
comparable numbers (ISS-228). Usage: .venv/bin/python eval/benches/baseline_report.py NOTE [LEDGER] [--baseline BASE_NOTE] > eval/benches/results/<name>.md
The bridge section of eval/benches/results/pre_refactor_baseline.md was appended by hand (task full on eval/benches/corpus).

Compare mode (ISS-299, `--baseline BASE_NOTE`): each NOTE row also shows the baseline median msgs/s, the ratio NOTE/baseline and the
G-reg verdict (.frugal/plans/step5-refactor.md: a median below baseline median minus the baseline min-max spread is a regression).
Rows pair by (corpus, layer, task, store_unbound, group); they are compared only when semantics, corpus_id, threads, host and
harness_version also match (.frugal/plans/pre-refactor-baseline.md 'Comparability'), else "not comparable: <reason>".
Engine mapping: the ledger rows name the layer, not the engine. In the pre-refactor baseline, full-take (C++ runner, cffi, nanobind,
Python) and full-rows ran hl7c_session / hl7core.Session, which then held BedRowBuilder; 5f (ISS-235) deleted BedRowBuilder and renamed
the new engine to Session behind the same entry points. So those baseline rows map to the after-run Session rows with the same
corpus, layer, task and group (no semantics bump: R25 changes outputs, not the work). extract-bed is ParsePlanExtractor::store_rows in both.
frugal: ISS-296
"""
import argparse
import json
import statistics as st
import sys
from collections import defaultdict

LAYER = {"hl7core": "C++ runner", "hl7core-cffi": "C ABI (cffi)", "hl7core-nb": "C ABI (nanobind)", "hl7core-py": "Python"}
# ISS-228 (.frugal/plans/night/step5-bench.md:19-36): C++ runner, median msgs/s of 5, same synth corpora, commit 99c01f2, taskset -c 2,
# shared host ("indicative only"). extract-bed there is the 5.0 binding with store_unbound=1 (before 5a-5c changed it): not comparable.
ISS228 = {("mixed", 1): 28802, ("mixed", 100): 97787, ("vitals", 1): 37192, ("vitals", 100): 174562,
          ("waveform", 1): 28380, ("waveform", 100): 80512}
# Fields that must match between an after-run cell and its baseline cell, beyond the cell key (ISS-299).
COMPARE_FIELDS = ("semantics", "corpus_id", "threads", "host", "harness_version")


def load_cells(ledger, note, skipped=None):
    """(class, contestant, task, store_unbound, group) -> rows with corpus_note == note. Rows without msgs_per_s (skipped
    cells) are not cells: they go to `skipped` when given (ISS-296)."""
    cells = defaultdict(list)
    with open(ledger) as f:
        for line in f:
            if line.strip():
                r = json.loads(line)
                if r.get("corpus_note") == note:
                    if "msgs_per_s" not in r:
                        if skipped is not None:
                            skipped.append(r)
                        continue
                    cells[(r["class"], r["contestant"], r["task"], r.get("store_unbound"), r.get("group"))].append(r)
    return cells


def med(rs, k):
    v = [r[k] for r in rs if r.get(k) is not None]
    return st.median(v) if v else None


def fmt(x, nd=0):
    return "-" if x is None else f"{x:,.{nd}f}"


def key_sort(k):
    c, cont, task, u, g = k
    return (c, list(LAYER).index(cont) if cont in LAYER else 9, task, -1 if u is None else u, g or 0)


def g_reg(rs, base):
    """frugal: ISS-299  (baseline median, ratio, verdict) for one cell vs its baseline cell, or (None, None, "not comparable: ...")."""
    if not base:
        return None, None, "not comparable: no baseline row"
    for f in COMPARE_FIELDS:
        now, was = {r.get(f) for r in rs}, {r.get(f) for r in base}
        if len(now) > 1 or now != was:
            return None, None, f"not comparable: {f} differs"
    bv = [r["msgs_per_s"] for r in base]
    bmed, m = st.median(bv), med(rs, "msgs_per_s")
    regressed = m < bmed - (max(bv) - min(bv))
    return bmed, m / bmed, "REGRESSION" if regressed else "pass"


def report(note, ledger, cells, base_note=None, base_cells=None, skipped=()):
    mine = [r for rs in cells.values() for r in rs]
    r0 = mine[0]
    title = f"After-run vs \"{base_note}\" (ISS-299)" if base_note else "Pre-refactor throughput baseline (ISS-296)"
    out = [f"# {title}\n",
           f"Ledger rows with corpus_note \"{note}\" in `{ledger}`: {len(mine)} rows, commit {r0['git_commit'][:7]}"
           f"{' (dirty tree)' if r0.get('git_dirty') else ''}, harness {r0['harness_version']}, one pinned core, one thread, "
           f"N = {max(len(v) for v in cells.values())} repeats per cell. Synthetic corpora eval/benches/data/synth (g1 Python and C ABI cells on "
           f"a calibrated prefix; see `messages`).\n",
           "Latency is per timed call: a gN call covers N messages, so per message = value / N. Peak RSS is the whole process.\n"]
    if base_note:
        out.append("G-reg: REGRESSION when the median is below baseline median minus the baseline min-max spread (msgs/s). "
                   "Baseline BedRowBuilder rows (full-take, full-rows) map to the Session rows of the same corpus, layer, task, group.\n")
    head = ("| layer | task | u | group | messages | msgs/s best | msgs/s median | MB/s median | p50 us/call | p99 us/call | "
            "p50 us/msg | peak RSS MB | earlier (msgs/s median) |")
    if base_note:
        head += " baseline median | ratio | G-reg |"
    ncol = head.count("|") - 1
    for corpus in sorted({k[0] for k in cells}):
        out.append(f"\n## {corpus}\n")
        out.append(head)
        out.append("|---" * ncol + "|")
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
            line = (f"| {LAYER.get(cont, cont)} | {task} | {'' if u is None else int(u)} | {g} | {rs[0]['messages']:,} | {fmt(best)} | "
                    f"{fmt(med(rs, 'msgs_per_s'))} | {fmt(med(rs, 'mb_per_s'), 1)} | {fmt(p50, 1)} | {fmt(med(rs, 'p99_us'), 1)} | "
                    f"{fmt(None if p50 is None or not g else p50 / g, 2)} | {fmt(None if rss is None else rss / 1024, 1)} | {earlier} |")
            if base_note:
                bmed, ratio, verdict = g_reg(rs, base_cells.get(k))
                line += f" {fmt(bmed)} | {'-' if ratio is None else f'{ratio:.3f}'} | {verdict} |"
            out.append(line)
    if base_note:
        missing = sorted((k for k in base_cells if k not in cells), key=key_sort)
        if missing:
            out.append("\nBaseline cells without an after-run row: " + ", ".join(
                f"{c} {LAYER.get(cont, cont)} {t}{'' if u is None else f' u{int(u)}'} g{g}" for c, cont, t, u, g in missing) + ".")
    if skipped:
        why = defaultdict(list)
        for r in skipped:
            why[(r.get("class"), r.get("contestant"), r.get("task"), r.get("skip_reason"))].append(r.get("group"))
        out.append(f"\nSkipped rows (no msgs_per_s, excluded from the tables): {len(skipped)}.\n")
        out.append("| corpus | layer | task | skip_reason | groups |")
        out.append("|---|---|---|---|---|")
        for (c, cont, t, why_), gs in sorted(why.items(), key=str):
            out.append(f"| {c} | {LAYER.get(cont, cont)} | {t} | {why_} | {', '.join(str(g) for g in sorted(set(gs), key=lambda x: (x is None, x)))} ({len(gs)} rows) |")
    return "\n".join(out)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("note")
    ap.add_argument("ledger", nargs="?", default="eval/benches/results/ledger.jsonl")
    ap.add_argument("--baseline", metavar="BASE_NOTE", help="compare mode (ISS-299): G-reg verdict per row against this note")
    a = ap.parse_args(argv)
    skipped = []
    cells = load_cells(a.ledger, a.note, skipped)
    if not cells:
        sys.exit(f"no ledger rows with corpus_note {a.note!r}")
    base_cells = None
    if a.baseline:
        base_cells = load_cells(a.ledger, a.baseline)
        if not base_cells:
            sys.exit(f"no ledger rows with corpus_note {a.baseline!r}")
    print(report(a.note, a.ledger, cells, a.baseline, base_cells, skipped))


if __name__ == "__main__":
    main()
