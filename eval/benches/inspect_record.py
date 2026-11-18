#!/usr/bin/env python
"""Structural, PHI-safe description of ONE record of a benchmark stream (ISS-004; contract in eval/benches/SPEC.md).

Takes the same group arguments as run_bench.py so file/record indexes match the `error_positions` of a report:

  python eval/benches/inspect_record.py --corpus DIR --file-index 3 --record-index 17 [--out eval/benches/results/phi_rec.hl7]

Prints the file's path (--hide-file to omit it), then counts only (size, segment histogram for names matching
[A-Z][A-Z0-9]{2}, field maxima, byte classes); never field values or free text. --out writes the raw record
(mode 600) for private examination, never to stdout.
"""
import argparse
import os
import re
import string
import sys
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import run_bench  # noqa: E402

NAME = re.compile(r"^[A-Z][A-Z0-9]{2}$")
MSG_TYPE = re.compile(r"^[A-Z0-9]{3}(\^[A-Z0-9]{3})?(\^[A-Z0-9_]{3,8})?$")
PUNCT = set(string.punctuation)


def msh_lines(segs):
    """MSH-1, MSH-2 and MSH-9 lines; a value is printed only if it passes a strict whitelist, else a length or `other`."""
    if not segs or not segs[0].startswith("MSH"):
        return ["MSH-1 field separator: n/a (no MSH first)", "MSH-2 encoding characters: n/a (no MSH first)",
                "MSH-9 message type: n/a (no MSH first)"]
    seg = segs[0]
    fs = seg[3:4]
    if not fs:
        return ["MSH-1 field separator: absent", "MSH-2 encoding characters: absent", "MSH-9 message type: absent"]
    f = seg.split(fs)
    l1 = f"MSH-1 field separator: {fs!r}" if fs in PUNCT else "MSH-1 field separator: non-standard (length 1)"
    enc = f[1] if len(f) > 1 else ""
    if not enc:
        l2 = "MSH-2 encoding characters: absent"
    elif len(enc) <= 8 and set(enc) <= PUNCT:
        l2 = f"MSH-2 encoding characters: {enc!r}"
    else:
        l2 = f"MSH-2 encoding characters: non-standard (length {len(enc)})"
    sep = fs if fs in PUNCT else "|"
    comp = enc[0] if enc and enc[0] in PUNCT else "^"
    f = seg.split(sep)
    t = f[8] if len(f) > 8 else ""
    if not t:
        l9 = "MSH-9 message type: absent"
    else:
        t = t.replace(comp, "^") if comp != "^" and "^" not in t else t
        l9 = f"MSH-9 message type: {t}" if MSG_TYPE.match(t) else "MSH-9 message type: other"
    return [l1, l2, l9]


# frugal: REQ-030
def describe(rec):
    """-> list of output lines (numbers and 3-letter segment names only)."""
    raw = rec.encode("latin-1")
    segs = [s for s in re.split(r"[\r\n]", rec) if s]
    hist, fields, longest = Counter(), {}, 0
    names = []
    for s in segs:
        nm = s.split("|", 1)[0]
        nm = nm if NAME.match(nm) else "other"
        names.append(nm)
        hist[nm] += 1
        fields[nm] = max(fields.get(nm, 0), s.count("|") + 1)
        longest = max(longest, len(s))
    ctrl = sum(1 for b in raw if (b < 0x20 and b not in (0x0D, 0x0A)) or b == 0x7F)
    nonascii = sum(1 for b in raw if b >= 0x80)
    embedded = sum(1 for s in segs[1:] if s.startswith("MSH"))
    L = [f"bytes: {len(raw)}", f"segments: {len(segs)}",
         f"starts with MSH: {'yes' if segs and segs[0].startswith('MSH') else 'no'}",
         f"first segment name: {names[0] if names else '-'}",
         f"embedded MSH segment markers after the first: {embedded}",
         f"longest segment length: {longest}", f"control bytes (excluding CR/LF): {ctrl}", f"non-ASCII bytes: {nonascii}",
         *msh_lines(segs), "segment names (count, max fields):"]
    L += [f"  {nm}: {n}, {fields[nm]}" for nm, n in sorted(hist.items(), key=lambda kv: (kv[0] == "other", kv[0]))]
    return L


def write_private(path, rec):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        os.fchmod(fd, 0o600)
        os.write(fd, rec.encode("latin-1"))
    finally:
        os.close(fd)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--corpus", nargs="*")
    ap.add_argument("--group", nargs="+", action="append", metavar="LABEL_THEN_PATHS")
    ap.add_argument("--glob", default=run_bench.DEFAULT_GLOB, help="file pattern inside directories (default: %s)" % run_bench.DEFAULT_GLOB)
    ap.add_argument("--recursive", action=argparse.BooleanOptionalAction, default=True)
    ap.add_argument("--label", help="which group (optional if only one)")
    ap.add_argument("--file-index", type=int, required=True)
    ap.add_argument("--record-index", type=int, required=True)
    ap.add_argument("--hide-file", action="store_true", help="do not print the file's path (default: printed)")
    ap.add_argument("--out", help="write the raw record here (mode 600); inside the repo only eval/benches/results/phi_*")
    a = ap.parse_args(argv)
    if a.out:
        o = Path(a.out).resolve()
        if run_bench.ROOT in o.parents and not (o.parent == run_bench.ROOT / "eval" / "benches" / "results"
                                                and o.name.startswith("phi_")):
            sys.exit("error: --out inside the repo must be eval/benches/results/phi_* (the git-ignored pattern)")
    groups = run_bench.build_groups(a)
    if a.label is None:
        if len(groups) != 1:
            sys.exit("error: several groups; choose one with --label (%s)" % ", ".join(g[0] for g in groups))
        label, files = groups[0]
    else:
        m = [g for g in groups if g[0] == a.label]
        if not m:
            sys.exit("error: no group with that label (have: %s)" % ", ".join(g[0] for g in groups))
        label, files = m[0]
    if not 0 <= a.file_index < len(files):
        sys.exit(f"error: file index {a.file_index} out of range (group has {len(files)} files)")
    recs = run_bench.load_records(files[a.file_index])
    if not 0 <= a.record_index < len(recs):
        sys.exit(f"error: record index {a.record_index} out of range (file has {len(recs)} records)")
    rec = recs[a.record_index]
    print(f"group {label} file {a.file_index} record {a.record_index}")
    if not a.hide_file:
        print(f"file name: {files[a.file_index]}")
    print("\n".join(describe(rec)))
    if a.out:
        write_private(a.out, rec)
        print("raw record written to --out (mode 600)")


if __name__ == "__main__":
    main()
