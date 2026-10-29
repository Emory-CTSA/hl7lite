#!/usr/bin/env python3
"""Import hl7bench report JSON files (and summarize.py Markdown, partially) into the JSONL ledger.

  import_reports.py REPORT.json... [--rescue-md FILE.md]... [--ledger PATH.jsonl] [--verified] [--note TEXT] [--dry-run]

Without --ledger (or with --dry-run) nothing is written: a per-source table of counts is printed. Output holds numbers
and report file basenames only. The only file ever modified is the ledger, by appending."""
import argparse
import datetime
import hashlib
import json
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import ledger  # noqa: E402
import run_bench  # noqa: E402

TABLE_HEAD = ("source", "rows", "ok", "skip", "=today", "cut", "no_id", "dupkey", "hv0", "hv1", "partial")
_NOTE = re.compile(r"first (\d+) msgs only \(time budget\)")
_SEC = re.compile(r"^### (\S+) / (\S+)\s*$")


def _num(s):
    s = s.strip().replace(",", "")
    if not s or s == "-":
        return None
    try:
        return float(s)
    except ValueError:
        return None


# frugal: REQ-040
def rescue_md(path, verified=False):
    """Parse a summarize.py Markdown summary into PARTIAL ledger rows (no checks, passes, seconds, bytes, identity)."""
    text = Path(path).read_text(encoding="utf-8")
    base = Path(path).name
    machine = {}
    m = re.search(r"^- CPU: (.+?) \((\d+) logical cores\)\s*$", text, re.M)
    if m:
        machine.update(cpu_model=m.group(1), cores=int(m.group(2)))
    m = re.search(r"^- OS: (.+?)\s*$", text, re.M)
    if m and machine:
        machine["os"] = m.group(1)
    ts = datetime.datetime.fromtimestamp(Path(path).stat().st_mtime, datetime.timezone.utc).isoformat()
    run_id = "import-" + hashlib.sha256(text.encode()).hexdigest()[:10]
    task = cls = None
    out = []
    for ln in text.splitlines():
        if ln.startswith("## "):
            task = cls = None
        s = _SEC.match(ln)
        if s:
            task, cls = s.groups()
            continue
        if not (task and ln.startswith("|")):
            continue
        c = [x.strip() for x in ln.strip().strip("|").split("|")]
        if len(c) not in (10, 12) or c[0] in ("contestant",) or c[0].startswith("---"):
            continue
        threads, mps, mbs = _num(c[2]), _num(c[3]), _num(c[4])
        if mbs is None or threads is None or not c[0]:
            continue
        r = {"schema": run_bench.SCHEMA, "contestant": c[0], "version": c[1], "task": task, "class": cls,
             "threads": int(threads), "mb_per_s": mbs}
        for k, i in (("msgs_per_s", 3), ("p50_us", 5), ("p99_us", 6)):
            v = _num(c[i])
            if v is not None:
                r[k] = v
        rss = _num(c[7])
        if rss is not None:
            r["peak_rss_kb"] = int(round(rss * 1024))
        n = _NOTE.search(c[-1])
        if n:
            r["messages"], r["msgs_subset"] = int(n.group(1)), True
        if machine:
            r["machine"] = dict(machine)
        r.update(run_id=run_id, ts=ts, git_commit="unknown", git_dirty=None, harness_version=ledger.LEGACY_HARNESS,
                 corpus_id="unknown", capped_bytes=None, warmup_skipped=None, source="md_rescue:" + base,
                 corpus_verified=bool(verified), partial=True)
        out.append(r)
    return out


# frugal: REQ-040
def report_rows(path, verified=False):
    """Ledger rows for one report file; None if the file is not a JSON list of rows."""
    raw = Path(path).read_bytes()
    try:
        data = json.loads(raw)
    except ValueError:
        return None
    if not isinstance(data, list):
        return None
    ts = datetime.datetime.fromtimestamp(Path(path).stat().st_mtime, datetime.timezone.utc).isoformat()
    run_id = "import-" + hashlib.sha256(raw).hexdigest()[:10]
    out = []
    for d in data:
        r = run_bench.clean_row(d)
        if not r:
            continue
        has_id = bool(r.get("stream_files")) and bool(r.get("stream_bytes"))
        if has_id:
            cid = ledger.corpus_id(r.get("class"), r["stream_files"], r["stream_bytes"])
        elif r.get("messages") and r.get("bytes") and not r.get("msgs_subset") and not r.get("skipped"):
            cid = ledger.corpus_id("legacy:" + str(r.get("class")), r["messages"], r["bytes"])
        else:
            cid = "unknown"
        hv = ledger.HARNESS_VERSION if has_id and "prefix_checks" in r else ledger.LEGACY_HARNESS
        r.update(run_id=run_id, ts=ts, git_commit="unknown", git_dirty=None, harness_version=hv, corpus_id=cid,
                 capped_bytes=None, warmup_skipped=None, source="import:" + Path(path).name,
                 corpus_verified=bool(verified))
        out.append(r)
    return out


_TODAY = {}


def today_identity(cls):
    """(messages, bytes) of bench/corpus/<cls>.hl7 as run_bench counts them, or None if the file is absent."""
    if cls not in _TODAY:
        p = run_bench.SYNTH_DIR / f"{cls}.hl7"
        if isinstance(cls, str) and re.fullmatch(r"[A-Za-z0-9._+-]+", cls) and p.is_file():
            recs = run_bench.load_records(p)
            _TODAY[cls] = (len(recs), sum(len(x) for x in recs))
        else:
            _TODAY[cls] = None
    return _TODAY[cls]


def stats(rows):
    seen, dup = set(), 0
    s = dict(rows=len(rows), ok=0, skip=0, today=0, cut=0, no_id=0, dupkey=0, hv0=0, hv1=0, partial=0)
    for r in rows:
        s["skip" if r.get("skipped") else "ok"] += 1
        if r.get("msgs_subset"):
            s["cut"] += 1
        elif not r.get("skipped") and not r.get("partial") and today_identity(r.get("class")) == (
                r.get("messages"), r.get("bytes")):
            s["today"] += 1
        if not (r.get("stream_files") and r.get("stream_bytes")):
            s["no_id"] += 1
        k = ledger.key(r)
        dup += k in seen
        seen.add(k)
        s["hv1" if r.get("harness_version") == ledger.HARNESS_VERSION else "hv0"] += 1
        s["partial"] += bool(r.get("partial"))
    s["dupkey"] = dup
    return s


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("reports", nargs="*")
    ap.add_argument("--rescue-md", action="append", default=[], metavar="FILE.md")
    ap.add_argument("--ledger")
    ap.add_argument("--verified", action="store_true")
    ap.add_argument("--note", default=None, metavar="TEXT", help="free-text corpus_note on every imported row")
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args(argv)
    if a.ledger and not a.ledger.endswith(".jsonl"):
        sys.exit("error: --ledger must end in .jsonl")
    dry = a.dry_run or not a.ledger
    sources, ignored = [], []
    for f in a.reports:
        if f.endswith(".equiv.json"):
            ignored.append(Path(f).name)
            continue
        rows = report_rows(f, a.verified)
        if rows is None:
            ignored.append(Path(f).name)
            continue
        sources.append((Path(f).name, rows))
    for f in a.rescue_md:
        sources.append((Path(f).name, rescue_md(f, a.verified)))
    if a.note:
        for _, rows in sources:
            for r in rows:
                r["corpus_note"] = a.note
    tab = [TABLE_HEAD]
    for name, rows in sources:
        s = stats(rows)
        tab.append((name, *(s[k] for k in ("rows", "ok", "skip", "today", "cut", "no_id", "dupkey", "hv0", "hv1",
                                           "partial"))))
    w = [max(len(str(r[i])) for r in tab) for i in range(len(TABLE_HEAD))]
    for r in tab:
        print("  ".join(str(x).ljust(w[0]) if i == 0 else str(x).rjust(w[i]) for i, x in enumerate(r)))
    existing = ledger.read(a.ledger) if a.ledger else []
    allrows = existing + [r for _, rows in sources for r in rows]
    counts = {}
    for r in allrows:
        counts[ledger.key(r)] = counts.get(ledger.key(r), 0) + 1
    total = sum(len(rows) for _, rows in sources)
    multi = sum(1 for n in counts.values() if n > 1)
    if ignored:
        print("ignored (not a report list or equiv sidecar): " + ", ".join(ignored))
    print(f"{'would append' if dry else 'appending'} {total} rows; {multi} keys with more than one row "
          f"(history), {len(counts)} keys total")
    if not dry:
        for _, rows in sources:
            for r in rows:
                ledger.append(a.ledger, r)
    return 0


if __name__ == "__main__":
    sys.exit(main())
