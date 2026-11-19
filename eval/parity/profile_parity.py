#!/usr/bin/env python
"""User-run parity check of the Emory profile against the legacy Python on YOUR PV1.3 strings (REQ-021).

    python eval/parity/profile_parity.py LIST.txt [--show] [--profile P] [--tool T] [--set pv1_3]

LIST.txt holds one PV1.3 value per line, components separated by `^` (as it appears in the message). For each line the
script runs the legacy hl7lite.hl7_extractor_common.extract_bed_id and `hl7core-profile resolve P --set pv1_3`, compares
(hospital, unit, bed) exactly, and prints COUNTS ONLY: agree, differ, both_error, one_error (one side failed) and the
first 20 line numbers that disagree. A line's text and the values are printed only with --show.

The legacy code is the hl7lite v0.2.0 baseline (tools/hl7lite_ref.sh; needs numpy and pandas in this environment). The tool path comes from --tool, else the
HL7CORE_PROFILE environment variable, else build/core/tools/profile/hl7core-profile.
"""
import argparse
import csv
import logging
import os
import subprocess
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def legacy(line):
    from hl7lite.hl7_extractor_common import extract_bed_id
    try:
        return tuple(extract_bed_id(line.split("^") if "^" in line else line))
    except Exception:  # noqa: BLE001  every legacy failure is an error result
        return None


# frugal: REQ-021
def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("list_file")
    ap.add_argument("--show", action="store_true", help="also print the text and both results of the first 20 disagreements")
    ap.add_argument("--profile", default=os.path.join(ROOT, "profiles", "sites", "emory.profile.json"))
    ap.add_argument("--tool", default=os.environ.get("HL7CORE_PROFILE", os.path.join(ROOT, "build", "core", "tools", "profile", "hl7core-profile")))
    ap.add_argument("--set", default="pv1_3")
    a = ap.parse_args(argv)

    r = subprocess.run([os.path.join(ROOT, "tools", "hl7lite_ref.sh"), "0.2.0"], capture_output=True, text=True, cwd=ROOT)
    if r.returncode:
        print(f"error: hl7lite ref 0.2.0 unavailable: {r.stderr.strip()[-200:]}", file=sys.stderr)
        return 2
    sys.path.insert(0, r.stdout.strip().splitlines()[-1])  # the legacy oracle is the v0.2.0 baseline checkout
    logging.disable(logging.CRITICAL)
    with open(a.list_file, encoding="utf-8", newline="") as f:
        lines = [ln.rstrip("\r\n") for ln in f.read().split("\n")]
    if lines and lines[-1] == "":
        lines.pop()  # the newline that ends the file is not an empty input

    with tempfile.TemporaryDirectory() as tmp:
        out_csv = os.path.join(tmp, "out.csv")
        r = subprocess.run([a.tool, "resolve", a.profile, "--set", a.set, a.list_file, "--out", out_csv],
                           capture_output=True, text=True)
        if r.returncode not in (0, 1) or not os.path.exists(out_csv):
            print(f"error: {a.tool} resolve failed (rc={r.returncode})", file=sys.stderr)
            return 2
        with open(out_csv, encoding="utf-8", newline="") as f:
            rows = list(csv.reader(f))[1:]
    if len(rows) != len(lines):
        print(f"error: tool resolved {len(rows)} lines, list has {len(lines)}", file=sys.stderr)
        return 2

    counts = {"agree": 0, "differ": 0, "both_error": 0, "one_error": 0}
    bad = []
    for n, (line, row) in enumerate(zip(lines, rows), start=1):
        leg = legacy(line)
        prof = tuple(row[3:6]) if row[1] == "ok" else None
        if leg is None and prof is None:
            counts["both_error"] += 1
        elif leg is None or prof is None:
            counts["one_error"] += 1
            bad.append((n, line, leg, prof))
        elif leg == prof:
            counts["agree"] += 1
        else:
            counts["differ"] += 1
            bad.append((n, line, leg, prof))
    print(" ".join(f"{k}={v}" for k, v in counts.items()) + f" lines={len(lines)}")
    if bad:
        print("first disagreeing lines:", " ".join(str(b[0]) for b in bad[:20]))
        if a.show:
            for n, line, leg, prof in bad[:20]:
                print(f"{n}\t{line}\tlegacy={leg}\tprofile={prof}")
    return 0 if not bad else 1


if __name__ == "__main__":
    raise SystemExit(main())
