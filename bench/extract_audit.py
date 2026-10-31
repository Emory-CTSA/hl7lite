"""Audit hook of the equal-work `extract` task (ISS-169; definition: bench/SPEC.md "extract", glue: run_bench.py).

`python bench/extract_audit.py CONTESTANT [--limit N] FILE...` runs the contestant's extract over the first N records of each file,
sequentially and outside any timer, and prints one line per file: `CONTESTANT FILE numeric:touched:sum_bits errors`
(converted OBX-5 tokens: OBX-2 NM/NA only, extract/4; characters of every PID/PV1/OBR field read, the double sum of the converted
tokens (float32 widened for waveform-class NA, double otherwise) as 16 hex digits of its bit pattern, rejected messages). The native runners print the same line with `--extract-checksum` (their own name as first word).
hl7lite versions: put the pinned checkout (tools/hl7lite_ref.sh VERSION) on PYTHONPATH and in HL7LITE_REF.
`hl7core-py` (ISS-172) runs the equal-work Extractor path (C++ tokenize + extras build + Python read-back, as `records`); its legacy
f32 C ABI scan is the separate non-comparable task `extract-scan` and has no audit line (it cannot report these numbers).
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import run_bench  # noqa: E402

CANNOT_MEET = ()  # frugal: ISS-172  every Python contestant meets an extract definition (hl7core-py: extract/3 until ISS-206 step 5)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("contestant")
    ap.add_argument("files", nargs="+")
    ap.add_argument("--limit", type=int, default=None)
    a = ap.parse_args(argv)
    if a.contestant in CANNOT_MEET or a.contestant not in run_bench.MAKERS:
        print(f"{a.contestant}: cannot meet the extract/4 definition", file=sys.stderr)
        return 3
    if a.contestant == "hl7core-py":  # frugal: ISS-206  pending step 5: still the extract/3 rule (no OBX-2 gate)
        print("hl7core-py: PENDING extract/4 (ISS-206 step 5): this line follows extract/3, not comparable", file=sys.stderr)
    if a.contestant in run_bench.BASELINES:
        run_bench._check_ref()  # HL7LITE_REF set: hl7lite must come from that checkout
    fn = run_bench.MAKERS[a.contestant]("extract")
    for f in a.files:
        recs = run_bench.load_records(f)[:a.limit]
        ck, errs = run_bench.extract_checksum(fn, recs)
        print(a.contestant, os.path.basename(f), ck, errs)
    return 0


if __name__ == "__main__":
    sys.exit(main())
