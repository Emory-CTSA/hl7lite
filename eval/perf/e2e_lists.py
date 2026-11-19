#!/usr/bin/env python3
"""List files for eval/perf/e2e_bench.sh: the same corpus arguments as eval/benches/run_bench.py (and the same expansion code).

usage: eval/perf/e2e_lists.py --out DIR [--corpus PATH ...] [--group LABEL PATH ...]... [--glob PATTERN] [--recursive | --no-recursive]
Writes DIR/<label>.list (one resolved path per line, stream order) for every class and prints the labels, one per line.
--corpus files under eval/benches/corpus are one class each (named by file); every other --corpus FILE or DIRECTORY forms ONE class `corpus`;
--group LABEL PATH... makes a class named LABEL (repeatable). Directories are searched recursively for names matching --glob (default *.hl7,
case-sensitive; files named explicitly are not filtered); --no-recursive limits to the top level; dot files and directories are skipped.
Without --corpus and --group the synthetic set eval/benches/corpus/*.hl7 is used. Labels are what reports show; file names never appear.
"""
import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "eval" / "benches"))
import run_bench  # noqa: E402  (build_groups / write_list: one expansion for every bench CLI)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", required=True)
    ap.add_argument("--corpus", nargs="*")
    ap.add_argument("--group", nargs="+", action="append", metavar="LABEL_THEN_PATHS")
    ap.add_argument("--glob", default=run_bench.DEFAULT_GLOB)
    ap.add_argument("--recursive", action=argparse.BooleanOptionalAction, default=True)
    a = ap.parse_args()
    if not a.corpus and not a.group:
        a.corpus = [str(ROOT / "eval" / "benches" / "corpus" / f"{c}.hl7") for c in ("adt", "vitals", "alarm", "lab", "waveform", "mixed")]
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    for label, files in run_bench.build_groups(a):
        run_bench.write_list(label, files, out)
        print(label)


if __name__ == "__main__":
    main()
