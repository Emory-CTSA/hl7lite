#!/usr/bin/env python3
"""Markdown tables from `hl7core_simd_bench --filter=ints/` output files (T0 scalar string-to-int evaluation).

usage: eval/perf/ints_report.py RUN.txt [RUN.txt ...]
Each cell is the minimum cycles/token (TSC) over the given runs. Uniform setups are listed by digit count (sign excluded),
cycles per token and cycles per digit; mixed-length setups are listed per length mode with the added length cost.
"""
import re
import sys

PAT = re.compile(r"ints/(\S+?)(\+k16|\+kd|\+kp|\+k|\+wp|\+w|\+p)?/(\S+)\s+tok=\d+\s+warm\s+[\d.]+ ns\s+([\d.]+) cyc")
VARIANTS = ["len_only", "swar_valid", "swar_int_nochk", "swar_nov", "swar8_flat", "swar8_nx", "swar8_nx_v", "swar8_hd", "swar8_hd_v", "swar4x2",
            "t4_swar", "lut_t4", "lut_t4_v", "lut_t3", "lut_t2", "lut_p5x2", "umap"]
SIMD = ["swar_valid", "swar8_hd_v", "lut_t4_v", "simd_l8", "simd_d0", "simd_d1", "simd_d1b"]  # validating scalar vs locked-array SIMD
TYPED = ["swar_valid_16", "swar8_hd_v_16", "lut_t4_v_16", "simd16s", "simd16u"]  # 16-bit output: validating scalar vs SIMD
FLOOR = ("len_only", "umap")  # not candidates (loop floor, hash-map floor)
MIXED = {"mix1-5": 3.0, "mix1-8": 4.5, "mix1-5s": 3.0}  # mean digits per token (digit counts are uniform in the range)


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
        best = min((v for h, v in zip(header[1:], vals) if v is not None and h not in FLOOR), default=None)
        cells = []
        for h, v in zip(header[1:], vals):
            if v is None:
                cells.append("-")
                continue
            c = fmt.format(v)
            cells.append(f"**{c}**" if mark and v == best and h not in FLOOR else c)
        out.append(f"| {label} | " + " | ".join(cells) + " |")
    return "\n".join(out) + "\n"


def uniform(d, prefix, mode, ndig, title):
    names = [f"{prefix}{n}" for n in range(1, ndig + 1)]
    header = ["digits"] + VARIANTS
    pertok = [(str(i + 1), [d.get((s, mode, v)) for v in VARIANTS]) for i, s in enumerate(names)]
    perdig = [(lbl, [None if v is None else v / int(lbl) for v in vals]) for lbl, vals in pertok]
    return (f"**{title}: cycles per token**\n\n" + table(pertok, header) + f"\n**{title}: cycles per digit**\n\n" +
            table(perdig, header, "{:.2f}") + "\n")


def simd_table(d, prefix="u", nmax=8, title="Locked uniform arrays (unsigned)"):
    names = [f"{prefix}{n}" for n in range(1, nmax + 1)]
    pertok = [(str(i + 1), [d.get((s, "+k", v)) for v in SIMD]) for i, s in enumerate(names)]
    perdig = [(lbl, [None if v is None else v / int(lbl) for v in vals]) for lbl, vals in pertok]
    header = ["digits"] + SIMD
    speed = [(lbl, [None, None, None] + [None if v is None else min(x for x in vals[:3] if x) / v for v in vals[3:]]) for lbl, vals in pertok]
    return (f"**{title}, validated: scalar vs SIMD reduction, cycles per token; rows = digits, sign excluded** (simd_l8 = 8 tokens in "
            "32-bit lanes, token length <= 4 including a sign; simd_d0/d1/d1b = the three combines for longer tokens; all include the layout test)\n\n"
            + table(pertok, header) + "\n**Same, cycles per digit**\n\n" + table(perdig, header, "{:.3f}") +
            "\n**Speedup of each SIMD column over the best validating scalar column of the row**\n\n" + table(speed, header, "{:.1f}x", mark=False) + "\n")


def typed_table(d, prefix, title, nmax=5):
    names = [f"{prefix}{n}" for n in range(1, nmax + 1)]
    pertok = [(str(i + 1), [d.get((s, "+k16", v)) for v in TYPED]) for i, s in enumerate(names)]
    perdig = [(lbl, [None if v is None else v / int(lbl) for v in vals]) for lbl, vals in pertok]
    speed = [(lbl, [None, None, None] + [None if v is None else min(x for x in vals[:3] if x) / v for v in vals[3:]]) for lbl, vals in pertok]
    header = ["digits"] + TYPED
    return (f"**16-bit output, {title}: cycles per token; rows = digits, sign excluded** (values <= 32767 so every token is in range; scalar columns "
            "convert with validity, range-test and store densely; simd16s/simd16u = two 8-token conversions, range check, pack, 16 values per store, "
            "layout test included; simd16u only for non-negative data)\n\n" + table(pertok, header) + "\n**Same, cycles per digit**\n\n" +
            table(perdig, header, "{:.3f}") + "\n**Speedup of the SIMD columns over the best scalar column of the row**\n\n" +
            table(speed, header, "{:.1f}x", mark=False) + "\n")


def mixed(d, s, digits):
    header = ["length from"] + VARIANTS
    modes = [("given (+k)", "+k"), ("window mask (+w)", "+w"), ("SIMD compare chain", "")]
    rows = [(lbl, [d.get((s, m, v)) for v in VARIANTS]) for lbl, m in modes]
    cost = []
    for lbl, m in modes[1:]:
        cost.append((f"added length cost, {lbl}",
                     [None if d.get((s, m, v)) is None or d.get((s, "+k", v)) is None else d[(s, m, v)] - d[(s, "+k", v)]
                      for v in VARIANTS]))
    perdig = [(lbl, [None if v is None else v / digits for v in vals]) for lbl, vals in rows]
    return (f"**{s} (mean {digits} digits per token): cycles per token**\n\n" + table(rows, header, mark=False) +
            "\n" + table(cost, header, mark=False) + f"\n**{s}: cycles per digit**\n\n" + table(perdig, header, "{:.2f}", mark=False) + "\n")


def main():
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    d = load(sys.argv[1:])
    print(simd_table(d))
    print(simd_table(d, "n", 7, "Locked arrays, every token '-' (constant sign)"))
    print(simd_table(d, "p", 7, "Locked arrays, every token '+' or '-' (fixed width, per-token sign)"))
    print(typed_table(d, "a", "unsigned (uint16 / int16)"))
    print(typed_table(d, "b", "every token '-' (int16)"))
    print(typed_table(d, "c", "'+' or '-' per token (int16)"))
    print(uniform(d, "u", "+k", 10, "Unsigned, length given"))
    print(uniform(d, "s", "+k", 9, "Signed (half the tokens carry '-'), length given"))
    print(uniform(d, "u", "+kp", 10, "Unsigned, length given, L1 pressure"))
    for s, digits in MIXED.items():
        print(mixed(d, s, digits))


if __name__ == "__main__":
    main()
