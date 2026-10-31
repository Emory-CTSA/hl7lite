"""Per-message calls as the primary numbers, the --group-size sweep and the per-call overhead fit (ISS-166).

frugal: verifies ISS-166
"""
import argparse
import importlib.util
import json
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
BENCH = ROOT / "bench"
sys.path.insert(0, str(BENCH))
import group_report  # noqa: E402
import run_bench  # noqa: E402

RUNNER = ROOT / "build" / "release" / "bench" / "runners" / "hl7core" / "hl7core_runner"


def _corpus(tmp_path, n=37):
    from tests.hl7core_py._msgs import adt, oru
    msgs = [oru(cid=f"C{i}", obx=("147842^HR^MDC||72~73^74|bpm", "1^X^L||7|x")) if i % 2 else adt(cid=f"A{i}")
            for i in range(n)]
    p = tmp_path / "g.hl7"
    p.write_bytes(("\n\n".join(m.replace("\r", "\n") for m in msgs) + "\n\n").encode())
    lst = tmp_path / "g.lst"
    lst.write_text(str(p) + "\n")
    return p, lst


def test_default_group_is_per_message_and_only_full_is_grouped():
    for c in ("hl7core-py", "hl7core"):
        for t in ("tokenize", "extract-scan" if c == "hl7core-py" else "extract"):  # frugal: verifies ISS-172  hl7core-py extract is equal work, per message
            assert run_bench.stamp({"task": t}, c)["group"] == 1
            assert (c, t) in run_bench.GROUPABLE
        assert run_bench.stamp({"task": "extract"}, c)["group"] == 1
        assert run_bench.stamp({"task": "full"}, c)["group"] == 512
    assert ("hl7core-py", "extract") not in run_bench.GROUPABLE
    assert ("hl7lite", "tokenize") not in run_bench.GROUPABLE
    assert run_bench.GROUP_SWEEP == (1, 8, 64, 512)


def test_group_size_needs_report_only_mode(capsys):
    for argv in (["--group-size", "1", "8", "--corpus", "x"], ["--group-size", "0", "--no-ledger", "--out", "o.json",
                                                                "--corpus", "x"]):
        with pytest.raises(SystemExit) as e:
            run_bench.main(argv)
        assert e.value.code == 2
    assert "--no-ledger --out" in capsys.readouterr().err


def test_fit_overhead_recovers_work_and_call_cost():
    pts = [(g, 700 + 1000 / g) for g in (1, 8, 64, 512)]
    work, call = group_report.fit_overhead(pts)
    assert work == pytest.approx(700) and call == pytest.approx(1000)
    assert group_report.fit_overhead([(1, 5.0), (1, 6.0)]) is None


def test_sweep_table_groups_rows_by_combination():
    def row(g, mps):
        return {"contestant": "c", "task": "tokenize", "class": "x", "threads": 1, "group": g, "msgs_per_s": mps,
                "p50_us": 1.0, "p99_us": 2.0}
    t = group_report.sweep_table([row(1, 10.0), row(8, 20.0), {"skipped": True, "contestant": "c"},
                                 {**row(1, 5.0), "task": "extract"}])
    assert list(t) == [("c", "tokenize", "x", 1)] and [r["group"] for r in t[("c", "tokenize", "x", 1)]] == [1, 8]


def test_hl7core_py_counts_agree_across_group_sizes(tmp_path):
    pytest.importorskip("hl7core")
    _, lst = _corpus(tmp_path)
    for task in ("tokenize", "extract-scan"):  # frugal: verifies ISS-172  the grouped engine is the scan task
        seen = {}
        for g in (None, 1, 8, 512):
            out = tmp_path / f"{task}{g}.json"
            run_bench.child_run(argparse.Namespace(contestant="hl7core-py", task=task, corpus=None, corpus_list=str(lst),
                                                   label="g", threads=1, budget=0, min_passes=1, child_group=g,
                                                   out=str(out)))
            r = json.loads(out.read_text())["row"]
            assert r["group"] == (g or 1) and r["errors"] == 0 and r["messages"] == 37
            seen[g] = (r["checks"], r["prefix_checks"])
        assert len({json.dumps(v, sort_keys=True) for v in seen.values()}) == 1, seen
        assert seen[1][0]["segments"] > 0 and (task == "tokenize" or seen[1][0]["values"] > 0)


def test_scan_one_matches_scan_of_one():
    hc = run_bench._scan_api()
    if hc is None or not hasattr(hc, "scan_one"):
        pytest.skip("installed hl7core has no scan_one (hl7core.bench missing; build bindings/python)")
    from tests.hl7core_py._msgs import oru
    m = oru(obx=("147842^HR^MDC||72~73^74|bpm",))
    for mode in ("tokenize", "extract"):
        assert tuple(hc.scan([m], mode)) == hc.scan_one(m, mode)
        assert hc.scan_one(m.encode(), mode) == hc.scan_one(m, mode)
    assert hc.scan_one("not hl7", "tokenize")[1] == 1  # rejected: errors = 1
    with pytest.raises(ValueError):
        hc.scan_one(m, "bogus")


@pytest.mark.skipif(not RUNNER.exists(), reason="hl7core_runner not built (cmake --build build/release --target hl7core_runner)")
def test_cpp_runner_group_sweep_same_counts(tmp_path):
    p, _ = _corpus(tmp_path)
    got = {}
    for g in (1, 8, 512):
        out = tmp_path / f"c{g}.json"
        subprocess.run([str(RUNNER), "--task", "extract", "--corpus", str(p), "--out", str(out), "--threads", "1",
                        "--budget", "0.2", "--group", str(g)], check=True, capture_output=True)
        r = json.loads(out.read_text())[0]
        assert r["group"] == g and r["errors"] == 0 and r["messages"] == 37
        got[g] = (r["checks"], r["prefix_checks"])
    assert got[1] == got[8] == got[512]
    out = tmp_path / "f.json"  # full groups on its own: the runner reports no `group`, run_bench stamps 512
    subprocess.run([str(RUNNER), "--task", "full", "--corpus", str(p), "--out", str(out), "--threads", "1", "--budget",
                    "0.2", "--group", "8"], check=True, capture_output=True)
    assert "group" not in json.loads(out.read_text())[0]


def test_full_take_registration_and_option_parsing():  # frugal: verifies ISS-183
    for c in ("hl7core-py", "hl7core"):
        assert (c, "full-take") in run_bench.GROUPABLE
        r = run_bench.stamp({"task": "full-take"}, c)
        assert r["group"] == 1 and r["semantics"] == "full-take/1" and r["layer"] == "app"
        assert run_bench.stamp({"task": "full"}, c)["group"] == 512  # the existing full rows are unchanged
        assert run_bench.SEMANTICS["full"] == "full/3"
    with pytest.raises(SystemExit) as e:  # a sweep of the new task is report-only like the others
        run_bench.main(["--task", "full-take", "--group-size", "1", "8", "--corpus", "x"])
    assert e.value.code == 2


def test_full_take_fit_line_names_the_per_take_overhead():  # frugal: verifies ISS-183
    pts = [(g, 4000 + 9000 / g) for g in (1, 8, 64, 512)]  # 4 us per message, 9 us per take
    f = group_report.fit_overhead(pts)
    line = group_report.fit_line("full-take", f)
    assert "per-message cost 4.00 us" in line and "per-take overhead 9000 ns" in line
    assert "per-call overhead" in group_report.fit_line("tokenize", f)
    assert "needs 2+" in group_report.fit_line("full-take", None)


@pytest.mark.skipif(importlib.util.find_spec("hl7core") is None, reason="hl7core not installed")
def test_hl7core_py_full_take_counts_agree_across_take_sizes(tmp_path):  # frugal: verifies ISS-183
    _, lst = _corpus(tmp_path)
    seen = {}
    for g in (None, 1, 8, 512):
        out = tmp_path / f"ft{g}.json"
        run_bench.child_run(argparse.Namespace(contestant="hl7core-py", task="full-take", corpus=None, corpus_list=str(lst),
                                               label="g", threads=1, budget=0, min_passes=1, child_group=g, out=str(out)))
        r = json.loads(out.read_text())["row"]
        assert r["group"] == (g or 1) and r["errors"] == 0 and r["messages"] == 37 and r["task"] == "full-take"
        assert r["semantics"] == "full-take/1" and r["layer"] == "app"
        seen[g] = (r["checks"], r["prefix_checks"])
    assert len({json.dumps(v, sort_keys=True) for v in seen.values()}) == 1, seen
    assert seen[1][0]["segments"] > 0


@pytest.mark.skipif(not RUNNER.exists(), reason="hl7core_runner not built (cmake --build build/release --target hl7core_runner)")
def test_cpp_runner_full_take_same_counts(tmp_path):  # frugal: verifies ISS-183
    p, _ = _corpus(tmp_path)
    got = {}
    for g in (1, 8, 512):
        out = tmp_path / f"t{g}.json"
        subprocess.run([str(RUNNER), "--task", "full-take", "--corpus", str(p), "--out", str(out), "--threads", "1",
                        "--budget", "0", "--group", str(g)], check=True, capture_output=True)
        r = json.loads(out.read_text())[0]
        assert r["group"] == g and r["errors"] == 0 and r["messages"] == 37
        got[g] = (r["checks"], r["prefix_checks"])
    assert got[1] == got[8] == got[512]
