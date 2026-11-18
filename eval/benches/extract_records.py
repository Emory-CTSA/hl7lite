#!/usr/bin/env python
"""Extract the unique failing records named by a benchmark report (ISS-004; contract in eval/benches/SPEC.md).

Takes the report written by run_bench.py and the same group arguments, so file/record indexes match its
`error_positions`:

  python eval/benches/extract_records.py --report eval/benches/results/phi_debug.json --group adt ADT_DIR --group mixed MIXED_DIR \\
      --out eval/benches/results/phi_failed.hl7

Failing records are deduplicated over every row of the report by (class, file_index, record_index). --out receives the
raw records (mode 600, sorted by class, file, record; each followed by a blank line);
OUT.index.json (mode 600, private like OUT) lists for each record its file path, position, bytes, segments, who failed
and its index in --out; the file path is the only place a file name is written.
stdout and stderr carry counts only, never record content or file names. It is for the user to run on private data; no agent or
test may run it on non-synthetic data.
"""
import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import inspect_record  # noqa: E402
import run_bench  # noqa: E402


def _int4(p):
    return isinstance(p, list) and len(p) == 4 and all(isinstance(x, int) and not isinstance(x, bool) for x in p)


def load_rows(path):
    try:
        rows = json.loads(Path(path).read_text())
    except Exception:
        sys.exit("error: --report: cannot read the report as JSON")
    if not isinstance(rows, list) or not all(isinstance(r, dict) for r in rows):
        sys.exit("error: --report: not a JSON list of rows")
    return rows


# frugal: REQ-030
def collect(rows):
    """-> (seen, unique): number of error positions in the report, and {(class, file, record): {bytes, segments,
    failed_in}} deduplicated. Malformed positions are ignored."""
    seen, unique = 0, {}
    for r in rows:
        for p in r.get("error_positions") or []:
            if not _int4(p) or not isinstance(r.get("class"), str):
                continue
            seen += 1
            u = unique.setdefault((r["class"], p[0], p[1]), {"bytes": p[2], "segments": p[3], "failed_in": set()})
            u["failed_in"].add(str(r.get("contestant")))
    return seen, unique


def check_identity(rows, groups, force):
    """Refuse (unless force) when a class's stream differs from the report's; counts only."""
    ident = {label: run_bench._identity(files) for label, files in groups}
    for label in sorted({r.get("class") for r in rows if r.get("error_positions")}):
        have = {(r["stream_files"], r["stream_bytes"]) for r in rows
                if r.get("class") == label and "stream_files" in r and "stream_bytes" in r}
        if label in ident and have and have != {ident[label]}:
            msg = f"stream identity mismatch for a class: report {sorted(have)[0]}, given groups {ident[label]}"
            if not force:
                sys.exit(f"error: {msg} (files, bytes); pass --force to extract anyway")
            print(f"warning: {msg} (--force)")


# frugal: REQ-030
def extract(unique, groups):
    """-> (records, skipped): [(key, record)] in key order for positions whose record exists and whose length and
    segment count equal the report's, and the number of positions that did not."""
    files = dict(groups)
    out, skipped = [], 0
    by_file = {}
    for key in sorted(unique):
        by_file.setdefault(key[:2], []).append(key)
    for (label, fi), keys in sorted(by_file.items()):
        recs = run_bench.load_records(files[label][fi]) if label in files and 0 <= fi < len(files[label]) else []
        for key in keys:
            ri, u = key[2], unique[key]
            if 0 <= ri < len(recs) and len(recs[ri]) == u["bytes"] and run_bench._seg_count(recs[ri]) == u["segments"]:
                out.append((key, recs[ri]))
            else:
                skipped += 1
    return out, skipped


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--report", required=True, metavar="REPORT.json")
    ap.add_argument("--corpus", nargs="*")
    ap.add_argument("--group", nargs="+", action="append", metavar="LABEL_THEN_PATHS")
    ap.add_argument("--glob", default=run_bench.DEFAULT_GLOB, help="file pattern inside directories (default: %s)" % run_bench.DEFAULT_GLOB)
    ap.add_argument("--recursive", action=argparse.BooleanOptionalAction, default=True)
    ap.add_argument("--out", required=True, help="raw records (mode 600); inside the repo only eval/benches/results/phi_*")
    ap.add_argument("--force", action="store_true", help="extract even if the stream's file count/bytes differ")
    a = ap.parse_args(argv)
    o = Path(a.out).resolve()
    if run_bench.ROOT in o.parents and not (o.parent == run_bench.ROOT / "eval" / "benches" / "results"
                                            and o.name.startswith("phi_")):
        sys.exit("error: --out inside the repo must be eval/benches/results/phi_* (the git-ignored pattern)")
    rows = load_rows(a.report)
    seen, unique = collect(rows)
    groups = run_bench.build_groups(a)
    missing = {k[0] for k in unique} - {g[0] for g in groups}
    if missing:
        sys.exit(f"error: the report has failing records in {len(missing)} class(es) with no matching "
                 "--corpus/--group; give the same groups again")
    check_identity(rows, groups, a.force)
    recs, skipped = extract(unique, groups)
    inspect_record.write_private(a.out, "".join(r + "\n\n" for _, r in recs))
    files = dict(groups)
    index = [{"out_index": i, "class": k[0], "file_index": k[1], "file": str(files[k[0]][k[1]]), "record_index": k[2],
              "bytes": unique[k]["bytes"], "segments": unique[k]["segments"],
              "failed_in": sorted(unique[k]["failed_in"])}
             for i, (k, _) in enumerate(recs)]
    inspect_record.write_private(a.out + ".index.json", json.dumps(index, indent=1) + "\n")
    print(f"error positions in report: {seen}; unique records: {len(unique)}; written: {len(recs)}; "
          f"skipped (length/segments differ or index out of range): {skipped}")
    print("raw records written to --out and the index (with file paths) to --out.index.json, both mode 600")
    return 1 if skipped else 0


if __name__ == "__main__":
    sys.exit(main())
