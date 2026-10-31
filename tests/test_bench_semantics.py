"""Task semantics tags and group size on benchmark rows (ISS-165): summarize compares only same-semantics rows, import
carries the fields, bench/SPEC.md names exactly the tasks run_bench.py knows.

frugal: verifies ISS-165
"""
import json
import re
import sys
from pathlib import Path

BENCH = Path(__file__).resolve().parent.parent / "bench"
sys.path.insert(0, str(BENCH))
import import_reports  # noqa: E402
import ledger  # noqa: E402
import run_bench  # noqa: E402
import summarize  # noqa: E402

M = {"cpu_model": "CPU A", "cores": 8, "os": "Linux"}


def _row(contestant, task="tokenize", ts="2026-10-29T10:00:00+00:00", **kw):
    r = {"schema": "hl7bench/1", "contestant": contestant, "version": "v", "task": task, "class": "adt", "messages": 10,
         "bytes": 1000, "passes": 3, "seconds": 1.0, "msgs_per_s": 10.0, "mb_per_s": 1.0, "p50_us": 1.0, "p99_us": 2.0,
         "peak_rss_kb": 1, "threads": 1, "errors": 0, "checks": {"segments": 1, "obx": 1, "values": None},
         "prefix_checks": {"segments": 1, "obx": 1, "values": None}, "machine": M, "stream_files": 1,
         "stream_bytes": 1000, "ts": ts}
    r.update(kw)
    return r


def test_split_semantics_keeps_newest_tag_only():
    old = _row("a")  # no tag: from before ISS-165
    v1 = _row("b", semantics="tokenize/1", ts="2026-10-28T00:00:00+00:00")
    v2 = _row("c", semantics="tokenize/2", group=512)
    other_task = _row("d", task="extract")  # no tagged row for the task: kept
    kept, other = summarize.split_semantics([old, v1, v2, other_task])
    assert [r["contestant"] for r in kept] == ["c", "d"]
    assert {r["contestant"]: why for r, why in other} == {
        "a": "no semantics tag (before ISS-165), current is tokenize/2",
        "b": "superseded: tokenize/1, current is tokenize/2"}


def test_untagged_ledger_is_unchanged():
    rows = [_row("a"), _row("b")]
    kept, other = summarize.split_semantics(rows)
    assert kept == rows and other == [] and summarize.other_semantics_section(other) == []


def test_summarize_lists_other_semantics_separately(tmp_path):
    led = tmp_path / "l.jsonl"
    for r in (_row("hl7core-py", semantics="tokenize/2", group=512), _row("oldlib", semantics="tokenize/1", ts="2026-10-28T00:00:00+00:00")):
        ledger.append(led, {**{k: v for k, v in r.items() if k != "ts"}, "corpus_id": "c1", "ts": r["ts"],
                            "harness_version": 1, "source": "run"})
    out = tmp_path / "out.md"
    sys.argv = ["summarize.py", "--ledger", str(led), "--out", str(out)]
    summarize.main()
    md = out.read_text()
    head, _, tail = md.partition("## Superseded or non-comparable")
    assert tail and "superseded: tokenize/1, current is tokenize/2" in tail
    assert "oldlib" not in head.split("## Task: tokenize")[1] and "hl7core-py" in head.split("## Task: tokenize")[1]


def test_import_carries_group_and_semantics(tmp_path):
    rep = tmp_path / "rep.json"
    rep.write_text(json.dumps([_row("hl7core-py", semantics="tokenize/2", group=512), _row("legacy")]))
    rows = import_reports.report_rows(rep)
    assert (rows[0]["group"], rows[0]["semantics"]) == (512, "tokenize/2")
    assert "group" not in rows[1] and "semantics" not in rows[1]  # imported old rows are never stamped
    led = tmp_path / "l.jsonl"
    assert import_reports.main([str(rep), "--ledger", str(led)]) == 0
    assert [r.get("semantics") for r in ledger.read(led)] == ["tokenize/2", None]


def test_stamp_new_rows_only():
    r = run_bench.stamp({"task": "tokenize"}, "hl7core-py")
    assert (r["group"], r["semantics"]) == (1, "tokenize/4")  # ISS-166: per message by default
    assert run_bench.stamp({"task": "full"}, "hl7core-py")["group"] == 512
    r = run_bench.stamp({"task": "extract"}, "hl7lite")
    assert (r["group"], r["semantics"]) == (1, "extract/3")
    assert run_bench.stamp({"task": "full", "skipped": True}, "hl7core-py") == {"task": "full", "skipped": True, "layer": "app"}
    assert run_bench.stamp({"task": "full", "group": 7, "semantics": "full/9"}, "hl7core") == {
        "task": "full", "group": 7, "semantics": "full/9", "layer": "app"}
    assert {"group", "semantics"} <= set(run_bench.ROW_KEYS) <= ledger.ALLOWED


def test_spec_tasks_match_run_bench():
    spec = (BENCH / "SPEC.md").read_text()
    sect = spec.split("## Tasks (ISS-165)")[1].split("\n## ")[0]
    tasks = set(re.findall(r"^\| `([a-z-]+)` \|", sect, re.M))
    assert tasks == set(run_bench.SEMANTICS) == set(summarize.TASKS) == set(summarize.TASK_DOC)
    for t in tasks:
        assert f"`{run_bench.SEMANTICS[t]}`" in sect, t
    for t in ("full", "full-rows"):
        assert re.search(rf"^\| `{t}` .*NON-COMPARABLE", sect, re.M)
    for col in ("input", "work (timed)", "output", "error"):
        assert col in sect
