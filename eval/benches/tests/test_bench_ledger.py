"""JSONL benchmark ledger and report importer (eval/benches/ledger.py, eval/benches/import_reports.py).

frugal: verifies REQ-040
"""
import json
import multiprocessing
import sys
from pathlib import Path

import pytest

BENCH = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(BENCH))
import import_reports  # noqa: E402
import ledger  # noqa: E402

M1 = {"cpu_model": "CPU A", "cores": 8, "os": "Linux"}
M2 = {"cpu_model": "CPU B", "cores": 4, "os": "Linux"}


def _row(contestant="hl7core", task="tokenize", cls="adt", threads=1, machine=M1, **kw):
    r = {"schema": "hl7bench/1", "contestant": contestant, "version": "v", "task": task, "class": cls,
         "threads": threads, "mb_per_s": 100.0, "machine": machine, "corpus_id": "c1"}
    r.update(kw)
    return r


def _worker(args):
    path, w = args
    for i in range(50):
        ledger.append(path, _row(contestant=f"w{w}", threads=i, checks={"segments": i, "obx": 0, "values": 0}))


# frugal: verifies REQ-040
def test_round_trip_sorted_compact(tmp_path):
    p = tmp_path / "sub" / "l.jsonl"
    ledger.append(p, _row(mb_per_s=1.5))
    ledger.append(p, _row(threads=2))
    rows = ledger.read(p)
    assert [r["threads"] for r in rows] == [1, 2] and rows[0]["mb_per_s"] == 1.5
    line = p.read_text().split("\n")[0]
    assert ", " not in line and ": " not in line and line.index('"class"') < line.index('"contestant"')
    assert ledger.read(tmp_path / "missing.jsonl") == []


# frugal: verifies REQ-040
def test_whitelist_names_key_never_value(tmp_path):
    p = tmp_path / "l.jsonl"
    with pytest.raises(ValueError) as e:
        ledger.append(p, _row(file_name="CANARY_VALUE_123"))
    assert "file_name" in str(e.value) and "CANARY_VALUE_123" not in str(e.value)
    with pytest.raises(ValueError) as e:
        ledger.append(p, _row(source=object()))
    assert "source" in str(e.value)
    assert not p.exists() or p.read_text() == ""
    for k in ledger.PROVENANCE_KEYS:
        assert k in ledger.ALLOWED
    ledger.append(p, _row(partial=True, supersedes="r1", capped_bytes=None))


# frugal: verifies REQ-040
def test_torn_last_line_skipped_bad_middle_raises(tmp_path):
    p = tmp_path / "l.jsonl"
    ledger.append(p, _row())
    ledger.append(p, _row(threads=2))
    with open(p, "a") as f:
        f.write('{"contestant": "hl7co')
    assert len(ledger.read(p)) == 2
    q = tmp_path / "m.jsonl"
    q.write_text(json.dumps(_row()) + "\nnot json\n" + json.dumps(_row()) + "\n")
    with pytest.raises(ValueError, match="line 2"):
        ledger.read(q)


# frugal: verifies REQ-040
def test_concurrent_append_keeps_lines_intact(tmp_path):
    p = tmp_path / "l.jsonl"
    with multiprocessing.get_context("fork").Pool(4) as pool:
        pool.map(_worker, [(str(p), w) for w in range(4)])
    lines = p.read_text().split("\n")
    assert lines.pop() == "" and len(lines) == 200
    rows = [json.loads(x) for x in lines]
    assert {(r["contestant"], r["threads"]) for r in rows} == {(f"w{w}", i) for w in range(4) for i in range(50)}


# frugal: verifies DES-023
def test_current_history_supersession(tmp_path):
    a = _row(mb_per_s=1)
    b = _row(contestant="x", mb_per_s=2)
    a2 = _row(mb_per_s=3)
    other_host = _row(mb_per_s=4, machine=M2)
    skipped = _row(contestant="x", skipped=True, skip_reason="timeout")
    rows = [a, b, a2, other_host, skipped]
    cur = ledger.current(rows)
    assert cur == [a2, skipped, other_host]  # first-appearance key order; later row wins, skipped included
    assert ledger.history(rows, ledger.key(a)) == [a, a2]
    assert ledger.key(_row(machine=None)) == ("c1", "hl7core", "tokenize", "adt", 1, "unknown", None)
    assert ledger.key(a)[5] == "CPU A|8"
    assert ledger.key(_row(group=8))[-1] == 8 and ledger.key(_row(group=1)) != ledger.key(_row(group=8))  # frugal: verifies ISS-166
    assert ledger.current([skipped, b]) == [b]  # an ok row after a skipped one supersedes it
    assert ledger.corpus_id("adt", 1, 10) == ledger.corpus_id("adt", 1, 10) != ledger.corpus_id("adt", 1, 11)
    assert len(ledger.corpus_id("adt", 1, 10)) == 16


# frugal: verifies REQ-040
def test_export_csv(tmp_path):
    import csv
    out = tmp_path / "l.csv"
    ledger.export_csv([_row(checks={"segments": 3}), _row(threads=2, skipped=True)], out)
    got = list(csv.DictReader(open(out, newline="")))
    assert len(got) == 2 and json.loads(got[0]["checks"]) == {"segments": 3} and got[1]["skipped"] == "True"
    if "pyarrow" not in sys.modules:
        try:
            import pyarrow  # noqa: F401
        except ImportError:
            with pytest.raises(RuntimeError):
                ledger.export_parquet([_row()], tmp_path / "l.parquet")


def _report(tmp_path, name="rep.json"):
    full = _row(messages=10, bytes=1000, passes=3, seconds=0.5, stream_files=1, stream_bytes=1200,
                prefix_checks={"segments": 1, "obx": 0, "values": 0})
    legacy = _row(contestant="old", messages=10, bytes=1000)
    cut = _row(contestant="slow", messages=5, bytes=500, msgs_subset=True)
    skip = _row(contestant="gone", skipped=True, skip_reason="timeout")
    dup = _row(contestant="old", messages=10, bytes=1000, mb_per_s=7.0)
    junk = {"file_name": "CANARY_NAME", **_row(contestant="junk")}
    p = tmp_path / name
    p.write_text(json.dumps([full, legacy, cut, skip, dup, junk, "not a row"]))
    return p


# frugal: verifies REQ-040
def test_import_report_rows(tmp_path):
    p = _report(tmp_path)
    rows = import_reports.report_rows(p)
    assert len(rows) == 6
    full, legacy, cut, skip = rows[:4]
    assert full["harness_version"] == 1 and full["corpus_id"] == ledger.corpus_id("adt", 1, 1200)
    assert legacy["harness_version"] == 0 and legacy["corpus_id"] == ledger.corpus_id("legacy:adt", 10, 1000)
    assert cut["corpus_id"] == "unknown" and skip["corpus_id"] == "unknown"
    assert full["source"] == "import:rep.json" and str(tmp_path) not in json.dumps(rows)
    assert full["run_id"].startswith("import-") and len(full["run_id"]) == 17
    assert full["git_commit"] == "unknown" and full["git_dirty"] is None and full["corpus_verified"] is False
    assert "file_name" not in json.dumps(rows) and "CANARY_NAME" not in json.dumps(rows)
    assert import_reports.report_rows(p, verified=True)[0]["corpus_verified"] is True
    for r in rows:
        assert set(r) <= ledger.ALLOWED


# frugal: verifies REQ-040
def test_cli_dry_run_writes_nothing_and_ignores(tmp_path, capsys):
    p = _report(tmp_path)
    (tmp_path / "rep.equiv.json").write_text("[]")
    (tmp_path / "obj.json").write_text("{}")
    led = tmp_path / "out" / "l.jsonl"
    assert import_reports.main([str(p), str(tmp_path / "rep.equiv.json"), str(tmp_path / "obj.json")]) == 0
    assert import_reports.main([str(p), "--ledger", str(led), "--dry-run"]) == 0
    out = capsys.readouterr().out
    assert not led.exists() and not led.parent.exists()
    assert "would append 6 rows" in out and "rep.equiv.json" in out and "obj.json" in out
    assert "CANARY" not in out
    with pytest.raises(SystemExit):
        import_reports.main([str(p), "--ledger", str(tmp_path / "l.json")])


# frugal: verifies REQ-040
def test_cli_import_and_verified(tmp_path):
    p = _report(tmp_path)
    led = tmp_path / "l.jsonl"
    assert import_reports.main([str(p), "--ledger", str(led), "--verified"]) == 0
    rows = ledger.read(led)
    assert len(rows) == 6 and all(r["corpus_verified"] is True for r in rows)
    import_reports.main([str(p), "--ledger", str(led)])
    assert len(ledger.read(led)) == 12 and len(ledger.current(ledger.read(led))) < 12


MD = """# hl7lite parser benchmarks (hl7bench)

## Machine

- CPU: Test CPU @ 2.50GHz (8 logical cores)
- OS: Linux 6.1

## Task: tokenize

### tokenize / adt

| contestant | version | threads | msgs/s | MB/s | p50 us | p99 us | peak RSS MB | vs hl7lite | vs hl7lite-0.1.5 | vs hl7lite-0.2.0 | notes |
|---|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|---|
| hl7core | hl7core g++ -O3 | 1 | 174,860 | 1,529.84 | 4.9 | 17.8 | 55 | - | - | - | first 1259565 msgs only (time budget) |
| hl7core | hl7core g++ -O3 | 8 | 1,140,163 | 3,513.59 | 5.5 | 19.1 | 1,220 | - | - | - |  |
| broken | v | 1 | 1 | - | 1 | 1 | 1 | - | - | - |  |

## Rows with errors

none

### Prefix checks (first 100 records)

| task | class | contestants | segments | obx | values | verdict |
|---|---|--:|--:|--:|--:|---|
| tokenize | adt | 1 | 2216 | 0 | 0 | agree |
"""


# frugal: verifies REQ-040
def test_md_rescue(tmp_path, capsys):
    p = tmp_path / "sum.md"
    p.write_text(MD)
    rows = import_reports.rescue_md(p)
    assert len(rows) == 2
    a, b = rows
    assert (a["contestant"], a["task"], a["class"], a["threads"]) == ("hl7core", "tokenize", "adt", 1)
    assert a["msgs_per_s"] == 174860 and a["mb_per_s"] == 1529.84 and a["p99_us"] == 17.8
    assert a["messages"] == 1259565 and a["msgs_subset"] is True and "messages" not in b
    assert b["threads"] == 8 and b["peak_rss_kb"] == 1220 * 1024
    for k in ("checks", "passes", "seconds", "bytes", "stream_files"):
        assert k not in a
    assert a["partial"] is True and a["harness_version"] == 0 and a["source"] == "md_rescue:sum.md"
    assert a["corpus_verified"] is False and a["schema"] == "hl7bench/1" and a["corpus_id"] == "unknown"
    assert a["machine"]["cpu_model"] == "Test CPU @ 2.50GHz" and a["machine"]["cores"] == 8
    assert import_reports.rescue_md(p, verified=True)[0]["corpus_verified"] is True
    led = tmp_path / "l.jsonl"
    assert import_reports.main(["--rescue-md", str(p), "--ledger", str(led)]) == 0
    assert len(ledger.read(led)) == 2
    assert "partial" in capsys.readouterr().out


# frugal: verifies REQ-040
def test_cli_note_applies_to_every_row(tmp_path):
    p = _report(tmp_path)
    m = tmp_path / "sum.md"
    m.write_text(MD)
    led = tmp_path / "l.jsonl"
    assert import_reports.main([str(p), "--rescue-md", str(m), "--ledger", str(led), "--note", "near: +2 files"]) == 0
    rows = ledger.read(led)
    assert len(rows) == 8 and all(r["corpus_note"] == "near: +2 files" and r["corpus_verified"] is False for r in rows)
    led2 = tmp_path / "l2.jsonl"
    import_reports.main([str(p), "--ledger", str(led2)])
    assert all("corpus_note" not in r for r in ledger.read(led2))
    assert "corpus_note" in ledger.PROVENANCE_KEYS


# frugal: verifies ISS-189
def test_ledger_key_includes_group_and_cells_prefer_the_per_message_row():
    one, hundred = _row(group=1, mb_per_s=1), _row(group=100, mb_per_s=2)
    assert ledger.key(one) != ledger.key(hundred) and ledger.key(hundred)[-1] == 100
    assert ledger.current([one, hundred]) == [one, hundred]  # both modes stay current: no collision
    assert ledger.current([one, hundred, _row(group=100, mb_per_s=3)])[1]["mb_per_s"] == 3
    assert ledger.cell(one) == ledger.cell(hundred)
    sk = _row(group=100, skipped=True, skip_reason="unsupported_group")
    for rows in ([one, sk], [sk, one]):  # order of the batched row never changes the cell's representative
        assert ledger.cells(ledger.current(rows))[ledger.cell(one)] == one
    assert ledger.cells([sk])[ledger.cell(sk)] == sk


# frugal: verifies ISS-296
def test_ledger_key_tells_store_unbound_apart_and_old_rows_keep_their_key():
    old = _row(task="extract-bed", group=1)
    u0, u1 = _row(task="extract-bed", group=1, store_unbound=0), _row(task="extract-bed", group=1, store_unbound=1)
    assert ledger.key(old) == ledger.key(_row(task="extract-bed", group=1, store_unbound=None))
    assert len(ledger.key(old)) == 7 and ledger.key(u0) != ledger.key(u1) != ledger.key(old)
    assert ledger.cell(u0) == ledger.cell(u1) == ledger.cell(old)
    assert ledger.current([u0, u1]) == [u0, u1]
