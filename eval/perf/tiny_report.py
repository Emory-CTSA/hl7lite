#!/usr/bin/env python3
"""Markdown tables from `hl7core_simd_bench --filter=tiny/` output files (S3a: numeric fields under 16 bytes).

usage: eval/perf/tiny_report.py RUN.txt [RUN.txt ...]
Each cell is the minimum cycles per field (TSC reference cycles) over the given runs. APIs: cb = for_each_number_f64 (callback), bulk =
decode_numbers_f64, f32 = decode_floats, i16 / i32 = decode_ints. Also: cycles per token (tokens per field known per setup), and the
fixed cost per field and cost per token of each API from a least-squares line through the t<n>d1 sweep (n one-digit tokens).
"""
import re
import sys

PAT = re.compile(r"tiny/(\S+?)/(\S+)\s+tok=\d+\s+warm\s+[\d.]+ ns\s+([\d.]+) cyc")
APIS = ["cb", "bulk", "f32", "i16", "i32"]
TOKENS = {"t1d1": 1, "t1i3": 1, "t1i3s": 1, "t1i6": 1, "t1x4": 1, "t1x5s": 1, "t1x6": 1, "t1x12": 1, "t2i2": 2, "t2x3": 2, "tbad": 1,
          "t1d1_": 1, "t2d1": 2, "t3d1": 3, "t4d1": 4, "t5d1": 5, "t6d1": 6, "t8d1": 8, "t8d1m": 8}
SWEEP = ["t1d1", "t2d1", "t3d1", "t4d1", "t5d1", "t6d1", "t8d1"]
ORDER = ["t1d1", "t1i3", "t1i3s", "t1i6", "t1x4", "t1x5s", "t1x6", "t1x12", "t2i2", "t2x3", "t2d1", "t3d1", "t4d1", "t5d1", "t6d1", "t8d1", "t8d1m", "tbad", "tmix"]


def load(files):
    d = {}
    for f in files:
        for line in open(f):
            m = PAT.match(line)
            if m:
                k = (m[1], m[2])
                d[k] = min(d.get(k, 1e9), float(m[3]))
    return d


def table(rows, header, fmt="{:.1f}"):
    out = ["| " + " | ".join(header) + " |", "|---|" + "---:|" * (len(header) - 1)]
    for label, vals in rows:
        out.append(f"| {label} | " + " | ".join("-" if v is None else fmt.format(v) for v in vals) + " |")
    return "\n".join(out) + "\n"


def fit(d, api):
    pts = [(TOKENS[s], d[(s, api)]) for s in SWEEP if (s, api) in d]
    if len(pts) < 2:
        return None, None
    n = len(pts)
    sx = sum(x for x, _ in pts)
    sy = sum(y for _, y in pts)
    sxx = sum(x * x for x, _ in pts)
    sxy = sum(x * y for x, y in pts)
    slope = (n * sxy - sx * sy) / (n * sxx - sx * sx)
    return (sy - slope * sx) / n, slope


def main():
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    d = load(sys.argv[1:])
    rows = [(s, [d.get((s, a)) for a in APIS]) for s in ORDER if any((s, a) in d for a in APIS)]
    print("**Cycles per field** (minimum over the runs)\n")
    print(table(rows, ["setup"] + APIS))
    pt = [(s, [None if v is None or s not in TOKENS else v / TOKENS[s] for v in vals]) for s, vals in rows]
    print("**Cycles per token** (fields with a fixed token count)\n")
    print(table([r for r in pt if r[0] in TOKENS], ["setup"] + APIS))
    fits = [fit(d, a) for a in APIS]
    print("**Line through the one-digit n-token sweep (t1d1 .. t8d1): fixed cost per field and cost per token**\n")
    print(table([("fixed per field", [f[0] for f in fits]), ("per token", [f[1] for f in fits])], ["", *APIS]))
    gap = [(s, [None if (s, "bulk") not in d or (s, "cb") not in d else d[(s, "bulk")] - d[(s, "cb")]]) for s in ORDER if (s, "cb") in d]
    print("**decode_numbers_f64 minus for_each_number_f64, cycles per field**\n")
    print(table(gap, ["setup", "bulk - cb"]))


if __name__ == "__main__":
    main()
