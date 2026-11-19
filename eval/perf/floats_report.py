#!/usr/bin/env python3
"""Markdown tables from `hl7core_simd_bench --filter=floats/` output files (S3b: decimal text to float).

usage: eval/perf/floats_report.py RUN.txt [RUN.txt ...]
Each cell is the minimum cycles/token (TSC) over the given runs. Uniform setups are listed by digit count (sign excluded), cycles per
token and per digit; mixed-length setups list the length-given (+k) and the length-from-compare-chain rows with the added length cost.
Columns are the scalar converters (from_chars, byte loop, SWAR with dot removal) and, from step B1 on, decode_floats rows (prod_*).
"""
import re
import sys

PAT = re.compile(r"floats/(\S+?)(\+kd|\+k)?/(\S+)\s+tok=\d+\s+warm\s+[\d.]+ ns\s+([\d.]+) cyc")
SCALAR = ["from_chars", "byte", "swar"]
PROD = ["prod_f32_scalar", "prod_f32"]
UNIFORM = [("fu", range(2, 9), "Unsigned"), ("fs", range(2, 9), "Half the tokens '-'"), ("fn", range(4, 9), "Every token '-' (3 fraction digits)"),
           ("fl", (9, 12), "Beyond the exact-float limit (fallback tier)")]
MIXED = [("fmix-i1-4", 4.0), ("fmix-var", 4.0), ("fmix-di", 4.0), ("fover", 6.0)]  # name, nominal digits per token


def load(files):
    d = {}
    for f in files:
        for line in open(f):
            m = PAT.match(line)
            if m:
                k = (m[1], m[2] or "", m[3])
                d[k] = min(d.get(k, 1e9), float(m[4]))
    return d


def table(rows, header, fmt="{:.1f}", mark=True):
    out = ["| " + " | ".join(header) + " |", "|---|" + "---:|" * (len(header) - 1)]
    for label, vals in rows:
        best = min((v for v in vals if v is not None), default=None)
        cells = ["-" if v is None else (f"**{fmt.format(v)}**" if mark and v == best else fmt.format(v)) for v in vals]
        out.append(f"| {label} | " + " | ".join(cells) + " |")
    return "\n".join(out) + "\n"


def cell(d, setup, col):  # production rows are whole-buffer (+kd), the scalar candidates are length-given (+k)
    return d.get((setup, "+kd" if col in PROD else "+k", col))


def uniform(d, prefix, digits, title, cols):
    rows = [(str(n), [cell(d, f"{prefix}{n}", c) for c in cols]) for n in digits]
    perdig = [(lbl, [None if v is None else v / int(lbl) for v in vals]) for lbl, vals in rows]
    return (f"**{title}, length given: cycles per token; rows = digits, sign excluded**\n\n" + table(rows, ["digits"] + cols) +
            "\n**Same, cycles per digit**\n\n" + table(perdig, ["digits"] + cols, "{:.2f}") + "\n")


def mixed(d, name, digits, cols):
    rows = [("given (+k)", [cell(d, name, c) for c in cols]), ("compare chain", [None if c in PROD else d.get((name, "", c)) for c in cols])]
    cost = [("added length cost", [None if a is None or b is None else b - a for a, b in zip(rows[0][1], rows[1][1])])]
    perdig = [(lbl, [None if v is None else v / digits for v in vals]) for lbl, vals in rows]
    return (f"**{name} (about {digits:g} digits per token): cycles per token**\n\n" + table(rows, ["length from"] + cols, mark=False) + "\n" +
            table(cost, ["length from"] + cols, mark=False) + f"\n**{name}: cycles per digit**\n\n" +
            table(perdig, ["length from"] + cols, "{:.2f}", mark=False) + "\n")


def main():
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    d = load(sys.argv[1:])
    cols = SCALAR + [c for c in PROD if any(k[2] == c for k in d)]
    for prefix, digits, title in UNIFORM:
        print(uniform(d, prefix, digits, title, cols))
    for name, digits in MIXED:
        print(mixed(d, name, digits, cols))


if __name__ == "__main__":
    main()
