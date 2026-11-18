"""Append-only JSONL results ledger (stdlib only). Rows are whitelisted (CON-006): only run_bench.ROW_KEYS plus
PROVENANCE_KEYS may be written, and error messages name keys, never values."""
import csv
import fcntl
import hashlib
import json
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from run_bench import ROW_KEYS  # noqa: E402

HARNESS_VERSION = 1
LEGACY_HARNESS = 0
PROVENANCE_KEYS = ("run_id", "ts", "git_commit", "git_dirty", "harness_version", "corpus_id", "capped_bytes",
                   "warmup_skipped", "source", "corpus_verified", "supersedes", "partial",
                   "corpus_note", "parallel")
ALLOWED = frozenset(ROW_KEYS) | frozenset(PROVENANCE_KEYS)


def _check_value(v):
    if v is None or isinstance(v, (bool, int, float, str)):
        return True
    if isinstance(v, (list, tuple)):
        return all(_check_value(x) for x in v)
    if isinstance(v, dict):
        return all(isinstance(k, str) and _check_value(x) for k, x in v.items())
    return False


# frugal: DES-023
def corpus_id(label, stream_files, stream_bytes):
    return hashlib.sha256(f"{label}|{stream_files}|{stream_bytes}".encode()).hexdigest()[:16]


# frugal: REQ-040
def append(path, row):
    """Validate against the whitelist, then write one line under an exclusive lock, flushed and fsynced."""
    for k in row:
        if k not in ALLOWED:
            raise ValueError(f"ledger: field not allowed: {str(k)[:60]!r}")
    for k, v in row.items():
        if not _check_value(v):
            raise ValueError(f"ledger: field {k!r} holds a non-JSON value")
    line = json.dumps(row, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n"
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    with open(p, "a", encoding="utf-8") as f:
        fcntl.flock(f.fileno(), fcntl.LOCK_EX)
        try:
            f.write(line)
            f.flush()
            os.fsync(f.fileno())
        finally:
            fcntl.flock(f.fileno(), fcntl.LOCK_UN)


# frugal: REQ-040
def read(path):
    """Rows in file order. A torn (invalid JSON) final line is skipped; any other bad line raises with its number."""
    p = Path(path)
    if not p.exists():
        return []
    lines = p.read_text(encoding="utf-8").split("\n")
    while lines and not lines[-1].strip():
        lines.pop()
    rows = []
    for i, ln in enumerate(lines, 1):
        if not ln.strip():
            continue
        try:
            r = json.loads(ln)
            if not isinstance(r, dict):
                raise ValueError("not an object")
        except ValueError:
            if i == len(lines):
                continue
            raise ValueError(f"ledger: invalid line {i}") from None
        rows.append(r)
    return rows


def host(row):
    m = row.get("machine")
    if isinstance(m, dict) and m.get("cpu_model") is not None:
        return f"{m['cpu_model']}|{m.get('cores')}"
    return "unknown"


# frugal: DES-023
def key(row):
    """(corpus_id, contestant, task, class, threads, host, group) + store_unbound for extract-bed rows; a row without
    store_unbound (every older row) keeps its 7-field key (owner 2026-11-14)."""
    k = (row.get("corpus_id"), row.get("contestant"), row.get("task"), row.get("class"), row.get("threads"),
         host(row), row.get("group"))
    return k if row.get("store_unbound") is None else k + (row["store_unbound"],)


def cell(row):
    """key without group: one planned (corpus, contestant, task, class, threads, host) combination, for --resume."""
    return key(row)[:6]


# frugal: ISS-189
def cells(rows):
    """{cell: row} over current rows. A cell can hold several rows (one per group size); the per-message row (group 1 or none)
    represents it whatever the order, so --resume and the frozen-tier rule never depend on the batched row's position."""
    out = {}
    for r in rows:
        c = cell(r)
        if c not in out or (r.get("group") or 1) == 1:
            out[c] = r
    return out


# frugal: REQ-040
def current(rows):
    """Latest row per key (a later row wins, skipped or not), in first-appearance key order."""
    cur = {}
    for r in rows:
        cur[key(r)] = r  # re-assignment keeps the original insertion position
    return list(cur.values())


def history(rows, k):
    return [r for r in rows if key(r) == k]


def export_csv(rows, path):
    cols = []
    for r in rows:
        cols += [c for c in r if c not in cols]
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(cols)
        for r in rows:
            w.writerow([json.dumps(r[c], sort_keys=True) if isinstance(r.get(c), (dict, list)) else r.get(c, "")
                        for c in cols])


def export_parquet(rows, path):
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError:
        raise RuntimeError("parquet export needs pyarrow (not installed)") from None
    cols = []
    for r in rows:
        cols += [c for c in r if c not in cols]
    data = {c: [json.dumps(r[c], sort_keys=True) if isinstance(r.get(c), (dict, list)) else r.get(c) for r in rows]
            for c in cols}
    pq.write_table(pa.table(data), path)
