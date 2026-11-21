"""hl7core-py `tokenize` / `parse` does no value work (ISS-180, `tokenize/5`) and, since ISS-434, is `Message.parse` on one reused
`hl7core.Message` (REQ-077): one call per message, segments/OBX counted lexically after the timer. The old HL7C_SCAN_TOKENIZE
engine stays the separate NON-COMPARABLE task `tokenize-scan` (`tokenize-scan/1`); a build without the scan hooks only loses that task.
"""
import argparse
import json
import sys
from pathlib import Path

import pytest

BENCH = Path(__file__).resolve().parent.parent
FIX = Path(__file__).resolve().parents[3] / "eval" / "tests" / "fixtures"
sys.path.insert(0, str(BENCH))
import run_bench  # noqa: E402
import summarize  # noqa: E402


def _hc():
    hc = pytest.importorskip("hl7core")
    if not hasattr(hc, "Message"):
        pytest.skip("hl7core without Message (build bindings/python)")
    return hc


def _stream(tmp_path):
    recs = [r for f in ("extract_edge.hl7", "records_edge.hl7") for r in run_bench.load_records(str(FIX / f))]
    recs += ["garbage"]
    f = tmp_path / "e.hl7"
    f.write_text("\n\n".join(recs) + "\n", encoding="latin-1")
    return f, recs


def _child(task, tmp_path, f, group=1):
    lst = run_bench.write_list("g", [f], tmp_path)
    out = tmp_path / f"{task}.json"
    a = argparse.Namespace(contestant="hl7core-py", task=task, corpus=None, corpus_list=str(lst), label="g", threads=1,
                           budget=0, min_passes=1, no_warmup=True, out=str(out), child_group=group)
    run_bench.child_run(a)
    return json.loads(out.read_text())["row"]


# frugal: verifies ISS-180, verifies ISS-434
def test_tags_and_summary_know_the_tasks():
    assert run_bench.SEMANTICS["tokenize"] == "tokenize/5"
    assert run_bench.SEMANTICS["tokenize-scan"] == "tokenize-scan/1" != run_bench.SEMANTICS["tokenize"]
    assert ("hl7core-py", "tokenize-scan") in run_bench.GROUPABLE
    assert ("hl7core-py", "tokenize") not in run_bench.GROUPABLE and ("hl7core-py", "parse") not in run_bench.GROUPABLE  # ISS-434
    assert "tokenize-scan" in summarize.TASKS and "tokenize-scan" in summarize.TASK_DOC
    assert run_bench.stamp({"task": "tokenize-scan"}, "hl7core-py")["semantics"] == "tokenize-scan/1"


# frugal: verifies ISS-180, verifies ISS-434
@pytest.mark.parametrize("task", ["tokenize", "parse"])
def test_tokenize_counts_equal_lexical_and_call_message_parse_only(tmp_path, monkeypatch, task):
    hc = _hc()
    f, recs = _stream(tmp_path)
    ok = [r for r in recs if r != "garbage"]
    seg = sum(run_bench._lexical_counts(r)[0] for r in ok)
    obx = sum(run_bench._lexical_counts(r)[1] for r in ok)
    monkeypatch.setattr(run_bench, "_COUNT_FN", None)
    row = _child(task, tmp_path, f)
    assert (row["task"], row["semantics"]) == (task, run_bench.SEMANTICS[task]), row
    assert row["errors"] == 1 and row["messages"] == len(recs), row
    assert row["checks"] == {"segments": seg, "obx": obx, "values": None}, row["checks"]
    assert row["prefix_checks"] is None and row["group"] == 1  # stream below EQUIV_PREFIX_BYTES (ISS-366); one call per message
    fn = run_bench._make_hl7core_py(task)
    assert [fn(r) for r in ok[:3]] == [run_bench._NO_COUNTS] * 3  # the timed call reports no counts: no value work
    with pytest.raises(hc.MessageError):
        fn("garbage")
    assert fn(ok[0]) == run_bench._NO_COUNTS  # a rejected record leaves the reused handle usable
    old = run_bench._make_hl7core_py("tokenize-scan")  # the old engine stays reachable as its own task, counting values in C++
    if old is not None:
        assert old(ok[0])[2] > 0


# frugal: verifies ISS-184, verifies ISS-434
def test_without_bench_module_only_the_scan_tasks_are_unsupported(monkeypatch):
    """No hl7core_bench (an install without the _bench extension): the scan tasks are unsupported (None) unless the package itself
    still carries the pre-ISS-184 scan hooks; parse/tokenize/get/validate need only the Message API and are still made."""
    hc = _hc()
    monkeypatch.setitem(sys.modules, "hl7core_bench", None)  # makes `import hl7core_bench` raise ImportError
    api = run_bench._scan_api()
    assert api is (hc if hasattr(hc, "scan") else None)
    if api is None:
        for task in ("tokenize-scan", "extract-scan"):
            assert run_bench._make_hl7core_py(task) is None
    for task in ("tokenize", "parse", "get", "validate"):
        assert callable(run_bench._make_hl7core_py(task))
