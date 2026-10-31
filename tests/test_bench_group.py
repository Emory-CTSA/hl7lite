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


# ---------------------------------------------------------------- ISS-189 batched mode (group 100) next to per message
def _child(tmp_path, lst, contestant, task, g):
    out = tmp_path / f"{contestant}.{task}.{g}.json"
    run_bench.child_run(argparse.Namespace(contestant=contestant, task=task, corpus=None, corpus_list=str(lst), label="g",
                                           threads=1, budget=0, min_passes=1, child_group=g, out=str(out)))
    return json.loads(out.read_text())["row"]


@pytest.mark.parametrize("contestant", ["hl7lite", "python-hl7", "hl7apy", "hl7core-py"])
@pytest.mark.parametrize("task", ["tokenize", "extract", "records"])
def test_batched_row_equals_per_message_row(tmp_path, contestant, task):  # frugal: verifies ISS-189
    """137 messages = one batch of 100 + a trailing batch of 37: same messages, errors, counts and checksums as group 1."""
    if contestant == "hl7core-py":
        pytest.importorskip("hl7core")
    _, lst = _corpus(tmp_path, 137)
    rows = {}
    for g in (None, run_bench.BATCH_GROUP):
        try:
            rows[g or 1] = _child(tmp_path, lst, contestant, task, g)
        except SystemExit as e:  # the contestant has no such task on this install
            pytest.skip(f"unsupported ({e.code})")
    a, b = rows[1], rows[100]
    assert (a["group"], b["group"]) == (1, 100) and a["task"] == b["task"]
    assert a["messages"] == b["messages"] == 137
    for k in ("errors", "checks", "prefix_checks", "records_checksum"):
        assert a.get(k) == b.get(k), k


def test_looped_batch_flushes_the_partial_tail_and_keeps_failure_positions(monkeypatch):  # frugal: verifies ISS-189
    def fn(m):
        if m in ("bad5", "bad120"):
            raise ValueError("rejected")
        return 1, 2, 3
    w = run_bench._batched(fn, 100)
    sizes = []
    orig = w.batch
    w.batch = lambda chunk: (sizes.append(len(chunk)), orig(chunk))[1]
    recs = [f"bad{i}" if i in (5, 120) else f"m{i}" for i in range(137)]
    monkeypatch.setattr(run_bench, "_FN", w)
    fail = []
    seg, obx, vals, errs, times, done = run_bench._work(recs, 0, 137, None, fail)
    assert sizes == [100, 37] and len(times) == 2 and done == 137  # one timed call per batch, the tail included
    assert errs == 2 and fail == [5, 120]
    assert (seg, obx, vals) == (135, 270, 405)  # a failed message adds no counts, as per message
    sizes.clear()
    _, _, _, errs, times, done = run_bench._work(recs, 0, 137, None)  # no locator list: still the same work
    assert sizes == [100, 37] and errs == 2 and done == 137


def test_call_modes_plan_and_unsupported_group_is_explicit(tmp_path):  # frugal: verifies ISS-189
    ns = argparse.Namespace(group_size=None, call_modes=None)
    for c in ("hl7lite", "python-hl7", "hl7apy", "hl7core-py", "hl7core", "go-esequiel378-hl7"):
        for t in ("tokenize", "extract", "records", "extract-np"):
            assert run_bench.call_modes(ns, c, t) == [None, 100]  # group 1 is the default call shape
        for t in ("full", "full-rows", "full-take", "extract-scan", "tokenize-scan"):
            assert run_bench.call_modes(ns, c, t) == [None]  # diagnostic / non-comparable: unchanged
    ns.call_modes = [1]
    assert run_bench.call_modes(ns, "hl7lite", "tokenize") == [None]
    ns.call_modes, ns.group_size = None, [1, 8]
    assert run_bench.call_modes(ns, "hl7core", "extract") == [1, 8]  # the sweep wins for its own pairs
    assert run_bench.call_modes(ns, "hl7lite", "extract") == [None, 100]
    assert "unsupported_group" in run_bench.SKIP_REASONS
    man = run_bench.load_manifest()
    assert man["hl7core"]["supports_group"] is True
    for n in ("cpp-split-baseline", "go-esequiel378-hl7", "rust-hl7-parser", "java-hapi-hl7v2"):
        assert man[n]["supports_group"] is True and "group_note" not in man[n]  # pass 2: every runner takes --group
    _, lst = _corpus(tmp_path)
    args = argparse.Namespace(budget=0)
    spec = {**man["go-esequiel378-hl7"], "supports_group": False, "group_note": "group 100 not yet supported: test"}
    r, = run_bench.run_external(args, "go-esequiel378-hl7", spec, "tokenize", ("g", lst, []), 1, tmp_path, 100)
    assert r["skipped"] and r["skip_reason"] == "unsupported_group" and r["skip_detail"].endswith("test")


def test_run_one_emits_group_1_and_100_rows_and_skips_unsupported_cleanly(tmp_path, monkeypatch):  # frugal: verifies ISS-189
    p, lst = _corpus(tmp_path)
    c = ("g", lst, [p])
    monkeypatch.setattr(run_bench, "stream_for", lambda a, m, n, g, th, tmp: (g, None))
    ok = {"schema": "hl7bench/1", "contestant": "py", "task": "tokenize", "messages": 37,
          "msgs_per_s": 1.0, "mb_per_s": 1.0, "errors": 0}
    seen = []

    def child(args, name, task, group, th, tmp, *extra):
        seen.append(extra)
        return {"row": {**ok, "group": extra[0] if extra else 1}}, None
    monkeypatch.setattr(run_bench, "run_child", child)
    monkeypatch.setattr(run_bench, "PY_CONTESTANTS", ("py",))
    a = argparse.Namespace(group_size=None, call_modes=None, budget=0)
    rows = run_bench.run_one(a, {}, "py", "tokenize", c, 1, tmp_path)
    assert [r["group"] for r in rows] == [1, 100] and seen == [(), (100,)]
    spec = {"cmd": ["bench/does/not/exist"], "tasks": ["tokenize"], "supports_group": False, "group_note": "group 100 not yet supported: test"}
    rows = run_bench.run_one(a, {"ext": spec}, "ext", "tokenize", c, 1, tmp_path)
    assert [(r["group"], r["skip_reason"]) for r in rows] == [(1, "missing_runner"), (100, "unsupported_group")]
    assert rows[1]["skip_detail"] == "group 100 not yet supported: test"


@pytest.mark.skipif(not RUNNER.exists(), reason="hl7core_runner not built (cmake --build build/release --target hl7core_runner)")
@pytest.mark.parametrize("task", ["tokenize", "extract", "records"])
def test_cpp_runner_batched_equals_per_message(tmp_path, task):  # frugal: verifies ISS-189
    p, _ = _corpus(tmp_path, 137)  # 100 + trailing 37
    got = {}
    for g in (1, 100):
        out = tmp_path / f"b{task}{g}.json"
        subprocess.run([str(RUNNER), "--task", task, "--corpus", str(p), "--out", str(out), "--threads", "1",
                        "--budget", "0", "--group", str(g), "--eq"], check=True, capture_output=True)
        r = json.loads(out.read_text())[0]
        assert r["group"] == g and r["messages"] == 137
        got[g] = (r["errors"], r["checks"], r["prefix_checks"], r.get("records_checksum"))
    assert got[1] == got[100]


def _runner_cmd(name, task, lst, out, budget="0"):
    import shlex
    spec = run_bench.load_manifest()[name]
    cmd = shlex.split(spec["cmd"].format(task=task, corpus_list=lst, out=out, threads=1, budget="@"))
    k = cmd.index("--budget")
    cmd = cmd[:k] + cmd[k + 2:] if budget is None else cmd[:k + 1] + [budget] + cmd[k + 2:]  # None: flag omitted
    return cmd if (ROOT / cmd[0]).exists() or name.startswith("java") else None


@pytest.mark.parametrize("name,tasks", [("go-esequiel378-hl7", ("tokenize", "extract", "records")),
                                        ("rust-hl7-parser", ("tokenize", "extract", "records")),
                                        ("java-hapi-hl7v2", ("tokenize", "extract", "records")),
                                        ("cpp-split-baseline", ("tokenize", "extract"))])
def test_external_runners_batched_equal_per_message(tmp_path, name, tasks):  # frugal: verifies ISS-189
    _, lst = _corpus(tmp_path, 137)  # 100 + trailing 37: the tail call is flushed and timed
    for task in tasks:
        got = {}
        for g in (1, 100):
            out = tmp_path / f"{name}{task}{g}.json"
            cmd = _runner_cmd(name, task, lst, out)
            if cmd is None:
                pytest.skip(f"{name} not built")
            subprocess.run(cmd + ["--group", str(g)], check=True, capture_output=True, cwd=ROOT)
            r = json.loads(out.read_text())[0]
            assert r["group"] == g and r["messages"] == 137 and r["seconds"] > 0
            got[g] = (r["errors"], r["checks"], r["prefix_checks"], r.get("records_checksum"))
        assert got[1] == got[100], (name, task)


@pytest.mark.parametrize("name", ["go-esequiel378-hl7", "rust-hl7-parser", "java-hapi-hl7v2", "cpp-split-baseline"])
def test_external_runners_budget_zero_processes_all_records(tmp_path, name):  # frugal: verifies ISS-187
    _, lst = _corpus(tmp_path, 137)
    for g in (1, 100):
        got = {}
        for label, b in (("zero", "0"), ("default", None)):
            out = tmp_path / f"{name}{g}{label}.json"
            cmd = _runner_cmd(name, "extract", lst, out, budget=b)
            if cmd is None:
                pytest.skip(f"{name} not built")
            subprocess.run(cmd + ["--group", str(g)], check=True, capture_output=True, cwd=ROOT)
            r = json.loads(out.read_text())[0]
            assert r["messages"] == 137, (name, g, label)
            got[label] = (r["errors"], r["checks"], r["prefix_checks"], r.get("records_checksum"))
        assert got["zero"] == got["default"], (name, g)


def test_select_rerun_is_keyed_by_group(tmp_path):  # frugal: verifies ISS-189
    a = argparse.Namespace(rerun_reasons=["timeout"], groups=[("c", [])], task=["tokenize"], group_size=None, call_modes=None)
    key = {"contestant": "x", "task": "tokenize", "class": "c", "threads": 1}
    matrix = [("x", "tokenize", "c", 1)]
    ok1 = {**key, "group": 1, "messages": 5}
    ok100 = {**key, "group": 100, "messages": 5}
    to100 = {**key, "group": 100, "skipped": True, "skip_reason": "timeout"}
    # group-1 ok, group-100 timed out: retried, the whole combination is replaced (no duplicate group-1 row)
    targets, kept = run_bench.select_rerun(a, [ok1, to100], matrix)
    assert targets == matrix and kept == []
    assert all(run_bench.superseded(r, matrix[0], {"timeout"}) for r in (ok1, to100))
    # both ok: nothing to do
    assert run_bench.select_rerun(a, [ok1, ok100], matrix) == ([], [ok1, ok100])
    # group-100 skipped for a kept reason, group-1 ok: not retried
    other = {**to100, "skip_reason": "unsupported_group"}
    assert run_bench.select_rerun(a, [ok1, other], matrix) == ([], [ok1, other])
    # group-100 row missing altogether: retried
    assert run_bench.select_rerun(a, [ok1], matrix)[0] == matrix
