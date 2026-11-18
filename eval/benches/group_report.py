#!/usr/bin/env python
"""Throughput vs group size and per-call overhead from a `run_bench.py --group-size ...` report (ISS-166; ISS-183: task
full-take, group = messages per take(), the fitted call term = per-take overhead).

  python eval/benches/group_report.py REPORT.json [REPORT.json ...]

Per (contestant, task, class, threads): one line per group size (msg/s, ns per message, p50/p99 per call in us), then the
least-squares fit  ns_per_message = work_ns + call_ns / group  over the measured group sizes: `call_ns` = the fixed cost of
one call (binding crossing, argument handling, result tuple, timer pair), `work_ns` = the per-message work at infinite group.
Numbers only; no message content.
"""
import json
import sys
from collections import defaultdict


# frugal: ISS-166
def fit_overhead(points):
    """points = [(group, ns_per_message)] -> (work_ns, call_ns) of ns = work + call / group; None with fewer than 2 sizes."""
    pts = sorted(set(points))
    if len({g for g, _ in pts}) < 2:
        return None
    xs = [1.0 / g for g, _ in pts]
    ys = [ns for _, ns in pts]
    n = len(pts)
    mx, my = sum(xs) / n, sum(ys) / n
    sxx = sum((x - mx) ** 2 for x in xs)
    call = sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / sxx
    return my - call * mx, call


# frugal: ISS-166
def sweep_table(rows):
    """-> {(contestant, task, class, threads): [row sorted by group]} for the groups with more than one group size."""
    by = defaultdict(dict)
    for r in rows:
        if r.get("skipped") or not r.get("msgs_per_s"):
            continue
        by[(r["contestant"], r["task"], r["class"], r.get("threads"))][r.get("group") or 1] = r
    return {k: [v[g] for g in sorted(v)] for k, v in by.items() if len(v) > 1}


# frugal: ISS-183
def fit_line(task, f):
    """The fit as one line; full-take (ISS-183): group = messages per take(), so the per-call term is the per-take overhead."""
    if not f:
        return "  fit: needs 2+ group sizes"
    if task == "full-take":
        return f"  fit: per-message cost {f[0] / 1e3:.2f} us (add + share of take at infinite batch), per-take overhead {f[1]:.0f} ns"
    return f"  fit: per-message work {f[0]:.0f} ns, per-call overhead {f[1]:.0f} ns"


def main(argv=None):
    paths = sys.argv[1:] if argv is None else argv
    if not paths:
        print(__doc__)
        return 2
    rows = []
    for p in paths:
        d = json.loads(open(p).read())
        rows += d if isinstance(d, list) else [d.get("row", d)]
    tab = sweep_table(rows)
    if not tab:
        print("no group sweep in the report (need rows of one combination with different `group`)")
        return 1
    for (c, t, cls, th), rs in tab.items():
        print(f"{c} {t} {cls} t={th}")
        print("  group    msg/s  ns/msg  p50_us/call  p99_us/call")
        for r in rs:
            g = r.get("group") or 1
            print(f"  {g:5d} {r['msgs_per_s']:8.0f} {1e9 / r['msgs_per_s']:7.0f} {r['p50_us']:12.2f} {r['p99_us']:12.2f}")
        f = fit_overhead([(r.get("group") or 1, 1e9 / r["msgs_per_s"]) for r in rs])
        print(fit_line(t, f))
    return 0


if __name__ == "__main__":
    sys.exit(main())
