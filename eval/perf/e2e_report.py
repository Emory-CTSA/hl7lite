#!/usr/bin/env python3
"""Markdown tables from the reports of eval/perf/e2e_bench.sh (numbers only: class names, rates, counts, checksums).

usage: eval/perf/e2e_report.py DIR [--stats-only]   (--stats-only: the digit statistics only, ignoring any timing reports left in DIR)
Per task and class: MB/s (median over the repeats of the runner's median pass) of before, after, bulk, noesc and the ratio against before;
the equivalence checks (segments, obx, values) of every variant against before, and the checksum of the decoded numbers; the number-shape counters
of the stats build per class (share of tokens by kernel).
"""
import glob
import json
import math
import os
import re
import statistics
import sys

CLASSES = ["adt", "vitals", "alarm", "lab", "waveform", "mixed"]  # shown first, in this order; other labels follow alphabetically
VARIANTS = ["before", "f64", "f32", "noesc"]


def rows(d, c, t, v):
    out = []
    for f in sorted(glob.glob(os.path.join(d, "reports", f"{c}_{t}_{v}_*.json"))):
        out += json.load(open(f))
    return out


def pct(h, q):  # smallest k whose cumulative share of the histogram reaches q
    tot = sum(h)
    if not tot:
        return 0
    acc = 0
    for k, v in enumerate(h):
        acc += v
        if acc / tot >= q:
            return k
    return len(h) - 1


def split_cat(cat, st=None):
    """category name -> (scope, value type -> engine)"""
    s, v = split_cat0(cat)
    eng = [k[7:] for k in (st or {}) if k.startswith("engine_")]
    return s, v + (" → " + eng[0] if eng else "")


def split_cat0(cat):
    if cat == "obx5": return "OBX.5 NM/NA", "NM, NA"
    if cat.startswith("obx5_len_"): return "OBX.5 NM/NA, length " + cat[9:].replace("_", "-"), "NM, NA"
    if cat.startswith("obx5_type_"): return "OBX.5", cat[10:]
    if cat.startswith("type_"): return "parsed fields except OBX.5", cat[5:] + (" (not in table)" if cat == "type_?" else "")
    if cat == "other": return "other parsed fields (not OBX.5 NM/NA)", "-"
    return "segment " + cat[6:] + " (other parsed fields)", "-"


def cat_order(k):
    return ({"obx5": 0, "obx5_l": 1, "obx5_t": 2, "type_": 3, "other": 4}.get(k[:6] if k.startswith("obx5_") else k[:5] if k.startswith("type_") else k, 5), k)


def digits_table(d, classes):
    print("**Digit statistics** (numeric tokens; counts only; digits without leading zeros; the last bucket is 21 or more). "
          "`obx5` = OBX.5 of type NM/NA (what the benchmark decodes), `obx5_len_N` = the same by OBX.5 length in bytes (1, 2_15, 16_255, 256plus); `obx5_type_T` = OBX.5 by its value type OBX.2; `type_T` = every other field by its HL7 data type (generated tables; `?` = field not in the table). Only fields the router sends to an engine are counted (value type → engine); fields with engine none are tokenized text and are not tallied. `other` = all other parsed fields; `other_SEG` = the same per segment ID. Percentages of integer columns are of integer tokens, the rest of numeric tokens. Tokens are split at ~ ^ &; junk = not a number\n")
    stats = {}
    for c in classes:
        st = {}
        for line in open(os.path.join(d, "reports", f"{c}_digits.txt")):
            m = re.match(r"digits (\S+) (\S+) (\d+)$", line.strip())
            if m:
                st.setdefault(m[1], {})[m[2]] = int(m[3])
            m = re.match(r"digits (\S+) (example_\w+) (.+)$", line.strip())
            if m:
                st.setdefault(m[1], {})[m[2]] = m[3]
        stats[c] = st
    src = {c: stats[c].get("read", {}).get("types_from_file_segments", 0) for c in classes}
    print("**Field types:** " + ("generated HL7 structure tables (hl7spec YAML), by the message MSH-12 version (no --profile): fields it does not list are `? (not in table)`" if not any(src.values()) else
          "from the conformance profile (" + ", ".join(f"{c}: {n} segments" for c, n in src.items()) + ")") + "\n")
    print("**What was read**\n")
    print("| class | files (unreadable) | records | parse failed | segments | OBX | OBX NM/NA | NM/NA with empty value | OBX of other types (top codes) |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---|")
    for c in classes:
        st = stats[c].get("read", {})
        codes = sorted(((v, k[len("obx_type_"):]) for k, v in st.items() if k.startswith("obx_type_")), reverse=True)[:6]
        pf = ", ".join(f"{k[len('parse_fail_'):]} {v}" for k, v in st.items() if k.startswith("parse_fail_"))
        print(f"| {c} | {st.get('files', 0)} ({st.get('files_unreadable', 0)}) | {st.get('records', 0)} | {st.get('parse_failed', 0)}{' (' + pf + ')' if pf else ''} | {st.get('segments', 0)} | "
              f"{st.get('obx_segments', 0)} | {st.get('obx_numeric_type', 0)} | {st.get('obx_numeric_empty', 0)} | {', '.join(f'{k} {v}' for v, k in codes) or '-'} |")
    rows = [(c, cat) for c in classes for cat in sorted(stats[c], key=cat_order) if cat != "read" and not cat.startswith(("by_", "loc_"))]
    print("\n| class | scope | value type | tokens (numbers) | integer | decimal | exponent | junk | negative | integers fitting int16 | integers fitting int32 | float exact | integer beyond int32 (of which fit uint32) | decimal beyond float (rounded) | example needing int64 | example needing double |")
    print("|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---|")
    for c, cat in rows:
        st = stats[c][cat]
        n = st.get("kind_integer", 0) + st.get("kind_decimal", 0) + st.get("kind_exponent", 0)
        t = n or 1
        ni = st.get("kind_integer", 0) or 1
        p = lambda k: f"{100.0 * st.get(k, 0) / t:.2f}%"
        pi = lambda k: f"{100.0 * st.get(k, 0) / ni:.2f}%"
        scope, vt = split_cat(cat, st)
        print(f"| {c} | {scope} | {vt} | {st.get('tokens', 0)} ({n}) | {p('kind_integer')} | {p('kind_decimal')} | {p('kind_exponent')} | {st.get('kind_junk', 0)} | {p('negative')} | {pi('fits_i16')} | {pi('fits_i32')} | {p('float_exact')} | {st.get('int_beyond_i32', 0)} ({st.get('int_beyond_i32_fits_u32', 0)}) | {st.get('dec_beyond_float', 0)} | {st.get('example_int64', '-')} | {st.get('example_double', '-')} |")
    print("\n**Fields by the type their numbers need** (exclusive, in this order: error = an integer beyond int32; rounded = a decimal beyond float, rounded to nearest and counted; "
          "float = a decimal; int32 = integers, one beyond int16; int16 = integers within int16. Mixed = integer and decimal tokens in one field and junk = a token that is not a number are counted on top; "
          "records = records holding such a field, OBX.5 NM/NA only)\n")
    print("| class | scope | value type | fields with a number | int16 | int32 | float | rounded | error | mixed | junk | records with OBX.5 | records rounded | records error |")
    print("|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for c, cat in rows:
        st = stats[c][cat]
        k = ("int16", "int32", "float", "rounded", "error")
        n = sum(st.get(f"fields_{x}", 0) for x in k)
        if not n:
            continue
        scope, vt = split_cat(cat, st)
        print(f"| {c} | {scope} | {vt} | {n} | " + " | ".join(str(st.get(f"fields_{x}", 0)) for x in k) + f" | {st.get('fields_mixed', 0)} | {st.get('fields_junk', 0)} | "
              f"{st.get('records_with_field', '-')} | {st.get('records_rounded', '-')} | {st.get('records_error', '-')} |")
    print("\n**Tokens in those fields** (and, in mixed fields, how many tokens are integers, decimals, and integers that are zero)\n")
    print("| class | scope | value type | in int16 fields | in int32 fields | in float fields | in rounded fields | in error fields | mixed fields: integer tokens | decimal tokens | zero tokens |")
    print("|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for c, cat in rows:
        st = stats[c][cat]
        if not sum(st.get(f"fields_{x}", 0) for x in ("int16", "int32", "float", "rounded", "error")):
            continue
        scope, vt = split_cat(cat, st)
        print(f"| {c} | {scope} | {vt} | " + " | ".join(str(st.get(f"tokens_in_{x}_fields", 0)) for x in ("int16", "int32", "float", "rounded", "error"))
              + f" | {st.get('mixed_field_integer_tokens', 0)} | {st.get('mixed_field_decimal_tokens', 0)} | {st.get('mixed_field_zero_tokens', 0)} |")
    print("\n| class | scope | value type | integer digits p50 / p99 / p99.9 / max | fraction digits p50 / p99 / max | significant figures p50 / p99 / p99.9 / max | fields with 1 / 2-15 / 16-255 / 256+ tokens |")
    print("|---|---|---|---|---|---|---|")
    for c, cat in rows:
        st = stats[c][cat]
        hist = lambda n: [st.get(f"{n}_{k}", 0) for k in range(22)]
        mx = lambda h: max((k for k, v in enumerate(h) if v), default=0)
        hi, hf, hs = hist("int"), hist("frac"), hist("sig")
        f = [st.get(k, 0) for k in ("field_tokens_1", "field_tokens_2_15", "field_tokens_16_255", "field_tokens_256plus")]
        scope, vt = split_cat(cat, st)
        print(f"| {c} | {scope} | {vt} | {pct(hi, .5)} / {pct(hi, .99)} / {pct(hi, .999)} / {mx(hi)} | {pct(hf, .5)} / {pct(hf, .99)} / {mx(hf)} | "
              f"{pct(hs, .5)} / {pct(hs, .99)} / {pct(hs, .999)} / {mx(hs)} | {f[0]} / {f[1]} / {f[2]} / {f[3]} |")
    print()
    loc_tables(stats, classes)
    split_tables(stats, classes)


SPLITS = [("by_msh9", "MSH-9 (message code^trigger)"), ("by_msh3", "MSH-3 (FNV-1a hash; tools/hash_code.py)"),
          ("by_msh4", "MSH-4 (FNV-1a hash)"), ("by_obx3", "OBX.3 (FNV-1a hash)")]
METRICS = ["fields", "fields_rounded", "fields_error", "fields_mixed", "tokens_int64", "tokens_double"]


def loc_tables(stats, classes):  # frugal: REQ-063
    """Statistics per location (`loc_` categories): number locations and date/time locations (engine dt) in separate tables, each the top N by
    tokens, N = max(8, 4 * ceil(sqrt(locations))) like the split tables' top-N rule."""
    num_cols = ("tokens", "longest_token", "max_int_digits", "max_frac_digits", "max_sig_digits", "sig_over_7_tokens", "int_tokens", "decimal_tokens", "negative_tokens", "exponent_tokens", "bad_tokens")
    time_cols = ("tokens", "longest_token", "time_digits_4", "time_digits_6", "time_digits_8", "time_digits_10", "time_digits_12", "time_digits_14", "time_digits_other",
                 "time_max_frac_digits", "time_offset_tokens", "time_bad_tokens")
    for c in classes:
        allocs = {cat[4:]: st for cat, st in stats[c].items() if cat.startswith("loc_")}
        for kind, cols, head in (("number", num_cols, "| location | tokens | longest token | max int digits | max frac digits | max significant digits | tokens over 7 significant | integer | decimal | negative | exponent | bad |"),
                                 ("date/time", time_cols, "| location | tokens | longest token | 4 digits | 6 | 8 | 10 | 12 | 14 | other | max fraction digits | with offset | bad |")):
            locs = {k: st for k, st in allocs.items() if ("time_digits_4" in st) == (kind == "date/time")}
            if not locs:
                continue
            top = max(8, 4 * (math.isqrt(len(locs) - 1) + 1))
            print(f"**{kind.capitalize()} statistics by location, {c}** (top {min(top, len(locs))} of {len(locs)} locations by tokens" +
                  ("; digits without leading zeros; the longest token counts every character, sign and point included; float32 holds 7 significant digits exactly" if kind == "number" else "; leading digit count, then optional fraction and offset") + ")\n")
            print(head)
            print("|---|" + "---:|" * len(cols))
            for loc, st in sorted(locs.items(), key=lambda kv: (-kv[1].get("tokens", 0), kv[0]))[:top]:
                print(f"| {loc} | " + " | ".join(str(st.get(k, 0)) for k in cols) + " |")
            print()


def split_tables(stats, classes):
    """OBX.5 NM/NA fields split by message type / site code: one compact table per key kind; keys by events, `other` = the keys beyond the printed top N."""
    for cat, title in SPLITS:
        print(f"**OBX.5 NM/NA by {title}** (fields with a number; rounded / error / mixed fields; tokens needing int64 / double)\n")
        print("| class | key | fields | rounded | error | mixed | int64 tokens | double tokens |")
        print("|---|---|---:|---:|---:|---:|---:|---:|")
        for c in classes:
            st = stats[c].get(cat, {})
            keys = {}
            for name, v in st.items():
                if ":" in name:
                    k, m = name.rsplit(":", 1)
                    keys.setdefault(k, {})[m] = v
            if not keys:
                continue
            for k, m in sorted(keys.items(), key=lambda kv: (kv[0] == "other", -sum(kv[1].get(x, 0) for x in METRICS[1:]), -kv[1].get("fields", 0))):
                print(f"| {c} | {k} | " + " | ".join(str(m.get(x, 0)) for x in METRICS) + " |")
            print(f"| {c} | (distinct keys) | {st.get('distinct', 0)} | | | | | |")
        print()


def main():
    args = [a for a in sys.argv[1:] if a != "--stats-only"]
    if len(args) != 1:
        sys.exit(__doc__)
    d = args[0]
    found = lambda pat, rx: sorted({m[1] for f in glob.glob(os.path.join(d, "reports", pat)) for m in [re.match(rx, os.path.basename(f))] if m})
    order = lambda labels: [c for c in CLASSES if c in labels] + [c for c in sorted(labels) if c not in CLASSES]
    classes = order(found("*_tokenize_before_*.json", r"(.+)_tokenize_before_\d+\.json$"))
    digit_classes = order(found("*_digits.txt", r"(.+)_digits\.txt$"))
    if digit_classes:
        digits_table(d, digit_classes)
    if not classes or "--stats-only" in sys.argv:   # --stats-only: the digit statistics only (leftover timing reports in DIR are ignored)
        return
    for t in ("tokenize", "extract"):
        print(f"**{t}: MB/s and microseconds per message, one thread** (median of {len(rows(d, classes[0], t, 'before'))} runs of the runner's median pass)\n")
        print("| class | messages | MB/s before | f64 | ratio | f32 | ratio | noesc | ratio | us/msg before | f32 |")
        print("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
        for c in classes:
            r = {v: rows(d, c, t, v) for v in VARIANTS}
            if not r["before"]:
                continue
            mb = {v: statistics.median(x["mb_per_s"] for x in r[v]) if r[v] else None for v in VARIANTS}
            us = {v: 1e6 / statistics.median(x["msgs_per_s"] for x in r[v]) if r[v] else None for v in ("before", "f32")}

            def cell(v):
                if mb[v] is None:
                    return "-", "-"
                return f"{mb[v]:.0f}", f"{mb[v] / mb['before']:.2f}"
            a, ar = cell("f64")
            b, br = cell("f32")
            n, nr = cell("noesc")
            print(f"| {c} | {r['before'][0]['messages']} | {mb['before']:.0f} | {a} | {ar} | {b} | {br} | {n} | {nr} | {us['before']:.2f} | {'-' if us['f32'] is None else format(us['f32'], '.2f')} |")
        print()
    print("**Equivalence** (segments / obx / values of every variant against before, and the checksum of the decoded numbers)\n")
    print("| class | tokenize checks | extract checks | numbers decoded | checksum |")
    print("|---|---|---|---:|---|")
    for c in classes:
        res = []
        for t in ("tokenize", "extract"):
            before = rows(d, c, t, "before")
            if not before:
                res.append("no data")
                continue
            same = all(x["checks"] == before[0]["checks"] for v in VARIANTS for x in rows(d, c, t, v))
            res.append("agree" if same else "DISAGREE")
        cs = {}   # before = legacy tree (double bits) must equal f64 (double bits); f32 (float bits) must equal f64 cast to float
        for v in ("before", "f64", "f64cast", "f32"):
            f = os.path.join(d, "reports", f"{c}_checksum_{v}.txt")
            m = re.search(r"checksum (\w+) values (\d+)", open(f).read()) if os.path.exists(f) else None
            cs[v] = m.groups() if m else None
        if None in cs.values():
            print(f"| {c} | {res[0]} | {res[1]} | - | no data |")
            continue
        agree = cs["before"] == cs["f64"] and cs["f64cast"] == cs["f32"]
        print(f"| {c} | {res[0]} | {res[1]} | {cs['before'][1]} | {'agree' if agree else 'DISAGREE ' + str(cs)} |")
    print("\n**Number-decode shapes** (tokens by kernel, share of all decoded tokens; `--number-stats` of the extract task, all passes)\n")
    print("| class | tokens | general | 16-byte window | 32-byte window | stride | lock | lock8 |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|")
    for c in classes:
        st = {}
        for line in (open(sf) if os.path.exists(sf := os.path.join(d, "reports", f"{c}_stats.txt")) else []):
            m = re.match(r"number_stats\s+(\S+)\s+(\d+)", line)
            if m:
                st[m[1]] = int(m[2])
        tok = st.get("tokens", 0) or 1
        grp = lambda p: sum(v for k, v in st.items() if k.startswith(p))
        sh = lambda n: f"{100.0 * n / tok:.1f}%"
        print(f"| {c} | {st.get('tokens', 0)} | {sh(st.get('tok_general', 0) + st.get('tok_split', 0))} | {sh(st.get('tok_w16', 0))} | "
              f"{sh(st.get('tok_single32', 0) + st.get('tok_walk', 0))} | {sh(grp('tok_stride'))} | {sh(grp('tok_lock_'))} | {sh(grp('tok_lock8'))} |")


if __name__ == "__main__":
    main()
