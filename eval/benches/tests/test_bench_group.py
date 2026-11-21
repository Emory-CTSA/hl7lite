"""Per-message calls as the primary numbers, the --group-size sweep and the per-call overhead fit (ISS-166).

frugal: verifies ISS-166
"""
import argparse

import pytest

from bench_support import group_corpus as _corpus, run_bench
import group_report  # noqa: E402  (eval/benches/ is on sys.path through eval/benches/tests/bench_support.py)

# The per-contestant group checks (hl7core-py, the C++ runner, the external runners, the batched rows) are in
# eval/benches/tests/test_bench_{hl7core_py,runner_hl7core,ext_*}.py; this file keeps the harness-level group behaviour.


def test_default_group_is_per_message_and_only_full_is_grouped():
    for c in ("hl7core-py", "hl7core"):
        for t in ("tokenize", "extract-scan" if c == "hl7core-py" else "extract"):  # frugal: verifies ISS-172  hl7core-py extract is equal work, per message
            assert run_bench.stamp({"task": t}, c)["group"] == 1
            assert ((c, t) in run_bench.GROUPABLE) == ((c, t) != ("hl7core-py", "tokenize"))  # ISS-434  hl7core-py tokenize = one Message.parse per message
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


# ---------------------------------------------------------------- ISS-189 batched mode (group 100) next to per message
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

    def child(args, name, task, group, th, tmp, *extra, reuse=False):
        seen.append(extra)
        return {"row": {**ok, "group": extra[0] if extra else 1}}, None
    monkeypatch.setattr(run_bench, "run_child", child)
    monkeypatch.setattr(run_bench, "PY_CONTESTANTS", ("py",))
    a = argparse.Namespace(group_size=None, call_modes=None, budget=0)
    rows = run_bench.run_one(a, {}, "py", "tokenize", c, 1, tmp_path)
    assert [r["group"] for r in rows] == [1, 100] and seen == [(), (100,)]
    spec = {"cmd": ["eval/benches/does/not/exist"], "tasks": ["tokenize"], "supports_group": False, "group_note": "group 100 not yet supported: test"}
    rows = run_bench.run_one(a, {"ext": spec}, "ext", "tokenize", c, 1, tmp_path)
    assert [(r["group"], r["skip_reason"]) for r in rows] == [(1, "missing_runner"), (100, "unsupported_group")]
    assert rows[1]["skip_detail"] == "group 100 not yet supported: test"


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


# frugal: verifies ISS-296
def test_full_rows_sweep_labels_and_take_interval(monkeypatch):
    import sys
    import types
    assert ("hl7core-py", "full-rows") in run_bench.GROUPABLE
    assert run_bench.stamp({"task": "full-rows"}, "hl7core-py")["group"] == 512  # un-swept: take every 512, labelled so
    ns = argparse.Namespace(group_size=list(run_bench.GROUP_SWEEP), call_modes=None)
    assert run_bench.call_modes(ns, "hl7core-py", "full-rows") == list(run_bench.GROUP_SWEEP)
    takes = []

    class Batch:
        def to_row_dicts(self, lists=None):
            takes.append(1)

    hc = types.ModuleType("hl7core")
    hc.load_site = lambda p: None
    hc.Session = lambda prof: types.SimpleNamespace(
        add=lambda m: types.SimpleNamespace(error=None),
        take=lambda: types.SimpleNamespace(bed={"a": Batch()}, adt_events=Batch(), patient_to_bed=Batch()))
    monkeypatch.setitem(sys.modules, "hl7core", hc)
    monkeypatch.delitem(sys.modules, "hl7core_bench", raising=False)

    def make(given, g):
        monkeypatch.setattr(run_bench, "_GROUP", [g])
        monkeypatch.setattr(run_bench, "_GROUP_GIVEN", [given])
        takes.clear()
        return run_bench._make_hl7core_py("full-rows")

    fn = make(False, 1)  # un-swept: 512
    for _ in range(1024):
        fn("m")
    assert len(takes) == 2 * 3 and not hasattr(fn, "batch")
    fn = make(True, 1)  # swept g1: a take per message
    for _ in range(5):
        fn("m")
    assert len(takes) == 5 * 3
    fn = make(True, 8)  # swept g8: one take per group of 8 (the trailing partial group too)
    assert fn.group == 8
    fn.batch(["m"] * 8)
    fn.batch(["m"] * 3)
    assert len(takes) == 2 * 3
