"""hl7core-py `tokenize` does no value work (ISS-180, `tokenize/4`): it uses the pure scan mode "tokenize-pure" (parse + segment
count, C ABI 5 additive). An installed hl7core without the mode falls back to the old HL7C_SCAN_TOKENIZE (counts OBX-5 values in
C++) under the separate NON-COMPARABLE task `tokenize-scan` (`tokenize-scan/1`). Tests needing the mode skip when it is absent.
"""
import argparse
import json
import sys
from pathlib import Path

import pytest

BENCH = Path(__file__).resolve().parent.parent
FIX = Path(__file__).resolve().parents[3] / "eval" / "tests" / "python" / "fixtures"
sys.path.insert(0, str(BENCH))
import run_bench  # noqa: E402
import summarize  # noqa: E402


def _hc():
    hc = pytest.importorskip("hl7core")
    hb = run_bench._scan_api()  # ISS-184: hl7core_bench, else the old hl7core.scan* of an install that predates the move
    if not hasattr(getattr(hc, "Session", None), "add_list") or hb is None:
        pytest.skip("hl7core too old or without hl7core_bench (build bindings/python)")
    return hb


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


# frugal: verifies ISS-180
def test_tags_and_summary_know_the_tasks():
    assert run_bench.SEMANTICS["tokenize"] == "tokenize/5"
    assert run_bench.SEMANTICS["tokenize-scan"] == "tokenize-scan/1" != run_bench.SEMANTICS["tokenize"]
    assert ("hl7core-py", "tokenize-scan") in run_bench.GROUPABLE and ("hl7core-py", "tokenize") in run_bench.GROUPABLE
    assert "tokenize-scan" in summarize.TASKS and "tokenize-scan" in summarize.TASK_DOC
    assert run_bench.stamp({"task": "tokenize-scan"}, "hl7core-py")["semantics"] == "tokenize-scan/1"


# frugal: verifies ISS-180
def test_fallback_without_pure_mode_relabels_to_tokenize_scan(tmp_path, monkeypatch):
    """The installed ABI-5 hl7core without the mode: `tokenize` is not made, the child runs the old value-counting scan and
    labels the row `tokenize-scan` / `tokenize-scan/1`; checks carry no values (as tokenize), errors are counted."""
    _hc()
    monkeypatch.setattr(run_bench, "_pure_scan_available", lambda: False)
    monkeypatch.setattr(run_bench, "_COUNT_FN", None)
    assert run_bench._make_hl7core_py("tokenize") is None
    f, recs = _stream(tmp_path)
    row = _child("tokenize", tmp_path, f)
    assert row["task"] == "tokenize-scan" and row["semantics"] == "tokenize-scan/1", row
    assert row["errors"] == 1 and row["messages"] == len(recs) and row["checks"]["values"] is None
    assert row["checks"]["segments"] > 0 and row["group"] == 1


# frugal: verifies ISS-180
def test_pure_mode_tokenize_counts_equal_lexical_and_calls_only_the_pure_mode(tmp_path, monkeypatch):
    hc = _hc()
    if "tokenize-pure" not in getattr(hc, "SCAN_MODES", ()):
        pytest.skip("installed hl7core has no tokenize-pure scan mode (ABI 5 before ISS-180): reinstall bindings/python")
    f, recs = _stream(tmp_path)
    ok = [r for r in recs if r != "garbage"]
    seg = sum(run_bench._lexical_counts(r)[0] for r in ok)
    obx = sum(run_bench._lexical_counts(r)[1] for r in ok)
    for group in (1, 8):
        monkeypatch.setattr(run_bench, "_COUNT_FN", None)
        row = _child("tokenize", tmp_path, f, group)
        assert (row["task"], row["semantics"]) == ("tokenize", "tokenize/5"), row
        assert row["errors"] == 1 and row["messages"] == len(recs), row
        assert row["checks"] == {"segments": seg, "obx": obx, "values": None}, (group, row["checks"])
        assert row["prefix_checks"] is None  # stream below EQUIV_PREFIX_BYTES: prefix check skipped (ISS-366)
    assert run_bench._GROUP[0] == 1  # the grouped child runs above restored it
    seen = []
    real_one, real_scan = hc.scan_one, hc.scan
    monkeypatch.setattr(hc, "scan_one", lambda m, md: (seen.append(md), real_one(m, md))[1])
    monkeypatch.setattr(hc, "scan", lambda ms, md: (seen.append(md), real_scan(ms, md))[1])
    fn = run_bench._make_hl7core_py("tokenize")
    assert [fn(r) for r in ok[:3]] == [run_bench._NO_COUNTS] * 3  # the timed call reports no counts: no value work
    with pytest.raises(ValueError):
        fn("garbage")
    assert fn.batch(ok[:3] + ["garbage"]) == 1 and run_bench._drain_counts() == (0, 0, 0)
    assert set(seen) == {"tokenize-pure"}, seen
    # the old engine stays reachable as its own task, counting values in C++
    old = run_bench._make_hl7core_py("tokenize-scan")
    assert old(ok[0])[2] > 0 and seen[-1] == "tokenize"


# frugal: verifies ISS-184
def test_without_bench_module_scan_api_is_none_or_old_package(monkeypatch):
    """No hl7core_bench (an install without the _bench extension): feature detection says no pure mode, the scan tasks are
    unsupported (None) unless the package itself still carries the pre-ISS-184 scan hooks."""
    hc = pytest.importorskip("hl7core")
    if not hasattr(getattr(hc, "Session", None), "add_list"):
        pytest.skip("hl7core too old (build bindings/python)")
    monkeypatch.setitem(sys.modules, "hl7core_bench", None)  # makes `import hl7core_bench` raise ImportError
    api = run_bench._scan_api()
    assert api is (hc if hasattr(hc, "scan") else None)
    if api is None:
        assert not run_bench._pure_scan_available()
        for task in ("tokenize", "tokenize-scan", "extract-scan"):
            assert run_bench._make_hl7core_py(task) is None


# frugal: verifies ISS-186
def test_older_install_fallbacks_without_scan_modes_or_components(monkeypatch):
    """The bench harness on an OLDER install (ISS-186 feature detection): hl7core_bench present but without SCAN_MODES, or absent
    altogether, is not an error: no pure mode, tokenize unsupported (or relabelled), nothing raised at detection time."""
    hc = pytest.importorskip("hl7core")
    if not hasattr(getattr(hc, "Session", None), "add_list"):
        pytest.skip("hl7core too old (build bindings/python)")
    class OldBench:  # a bench module of a build before ISS-180: scan hooks, no SCAN_MODES
        scan = staticmethod(lambda msgs, mode: None)
    monkeypatch.setitem(sys.modules, "hl7core_bench", OldBench)
    monkeypatch.setattr(hc, "bench", OldBench, raising=False)
    assert run_bench._scan_api() is OldBench
    assert run_bench._pure_scan_available() is False
    assert run_bench._make_hl7core_py("tokenize") is None  # needs the pure mode: not made, not raised
    monkeypatch.setitem(sys.modules, "hl7core_bench", None)  # an install without the extension at all
    monkeypatch.delattr(hc, "bench", raising=False)
    assert run_bench._pure_scan_available() is False
    assert hc._core.abi_version() == hc.ABI_VERSION  # the core itself is still usable
