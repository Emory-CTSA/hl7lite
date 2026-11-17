"""tools/gate.py (DES-053): screen, adaptive A/B pairs, limits, exit codes, symhash short cut, corpus sizing; fake perf output.

frugal: verifies DES-053
"""
import importlib.util
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
_spec = importlib.util.spec_from_file_location("gate", ROOT / "tools/gate.py")
gate = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(gate)  # must not run perf or create temp dirs
pstat = sys.modules["pstat"]


class _Quiet:
    def __init__(self, noisy=False):
        self.noisy, self.waits = noisy, 0

    def wait(self):
        self.waits += 1
        return not self.noisy

    def share(self):
        return "0%"


def _fake(ratios, instr=None):
    """measure(side, row): base 1000 instr / 1000 cycles; head cycles = 1000 x ratios[key][pair] (last one repeats),
    head instr = 1000 x instr.get(key, 1.0). Records calls per row."""
    calls = {}

    def measure(s, row):
        k = len(row.cycles[s])
        calls.setdefault(row.key, []).append(s)
        if s == 0:
            return 1000.0, 1000.0
        seq = ratios.get(row.key, ratios.get("*"))
        return 1000.0 * (instr or {}).get(row.key, 1.0), 1000.0 * seq[min(k, len(seq) - 1)]
    return measure, calls


def _rows(mode, targets=()):
    return gate.make_rows(mode, targets)


# frugal: verifies ISS-324
def test_rows_limits_and_targets():
    rows = _rows("keep", ["new g1", "vitals/bed g100"])
    tgt = {r.key for r in rows if r.target}
    assert tgt == {f"{c}/new g1" for c in gate.CORPORA} | {"vitals/bed g100"}
    assert all(r.limit == (gate.KEEP_TARGET if r.target else gate.NO_ROW) for r in rows)
    sw = _rows("switch")
    assert {r.name for r in sw} == {"full-take g100", "full-take g1"} and len(sw) == 2 * len(gate.CORPORA)
    assert all(r.side_args == (["--old-session"], []) and r.limit == pytest.approx(1 / 0.95) for r in sw)
    old = next(r for r in rows if r.key == "mixed/old g1")
    assert old.side_args == (["--old-session"], ["--old-session"])
    pre = {"new": ["--new-session"], "old": []}  # pre-flip base runner
    post = {"new": [], "old": ["--old-session"]}
    assert all(r.side_args == ([], []) for r in gate.make_rows("switch", eng=(pre, post)))
    gone = {"new": [], "old": None}  # step 5 B: old engine deleted
    notes = []
    rows_b = gate.make_rows("reg", eng=(post, gone), log=lambda *a, **k: notes.append(a[0]))
    assert not [r for r in rows_b if r.name.startswith("old")] and notes == ["old rows skipped: a runner has no old engine (BedRowBuilder)"]
    with pytest.raises(SystemExit):
        gate.make_rows("switch", eng=(gone, gone))
    with pytest.raises(SystemExit):
        _rows("keep", ["no such row"])


# frugal: verifies ISS-324
def test_keep_screen_fails_without_cycle_pairs():
    rows = _rows("keep", ["new g1"])
    measure, calls = _fake({"*": [0.9]}, instr={f"{c}/new g1": 0.98 for c in gate.CORPORA} | {"mixed/new g1": 1.001})
    assert gate.run_gate("keep", rows, measure, _Quiet, 5) == 1
    bad = [r for r in rows if r.decision == "FAIL"]
    assert [r.key for r in bad] == ["mixed/new g1"] and bad[0].reason.startswith("screen")
    assert all(len(c) == 2 for c in calls.values())  # one run per side: the screen only


# frugal: verifies ISS-324
def test_reg_screen_allows_small_instruction_rise():
    measure, _ = _fake({"*": [1.0]}, instr={"waveform/old g1": 1.0015})
    assert gate.run_gate("reg", _rows("reg"), measure, _Quiet, 5) == 0
    measure, _ = _fake({"*": [1.0]}, instr={"waveform/old g1": 1.003})
    assert gate.run_gate("reg", _rows("reg"), measure, _Quiet, 5) == 1


# frugal: verifies ISS-324
def test_clear_rows_stop_at_min_pairs():
    rows = _rows("keep", ["new g1"])
    ratios = {"*": [1.0, 1.001, 0.999]} | {f"{c}/new g1": [0.95, 0.96, 0.97] for c in gate.CORPORA}
    measure, calls = _fake(ratios, instr={f"{c}/new g1": 0.98 for c in gate.CORPORA})
    assert gate.run_gate("keep", rows, measure, _Quiet, 9) == 0
    assert all(r.decision == "PASS" and len(r.ratios) == gate.MIN_PAIRS for r in rows)
    assert all(c == [0, 1, 1, 0, 0, 1] for c in calls.values())  # A/B order alternates per pair
    assert "PASS: clear after 3 pairs" in gate.table(rows)


# frugal: verifies ISS-324
def test_unclear_row_runs_to_max_and_is_inconclusive():
    rows = _rows("reg")
    measure, _ = _fake({"*": [1.0], "mixed/new g100": [1.0, 1.01]})  # straddles 1.005 forever
    assert gate.run_gate("reg", rows, measure, _Quiet, 5) == 2
    r = next(r for r in rows if r.key == "mixed/new g100")
    assert r.decision == "inconclusive" and len(r.ratios) == 5
    assert all(len(x.ratios) == 3 for x in rows if x is not r)  # clear rows stopped at the minimum


# frugal: verifies ISS-324
def test_clear_fail_stops_the_gate():
    rows = _rows("reg")
    measure, _ = _fake({"*": [1.0, 1.0, 1.0, 1.01], "vitals/old g100": [1.02]})
    assert gate.run_gate("reg", rows, measure, _Quiet, 9) == 1
    assert next(r for r in rows if r.key == "vitals/old g100").decision == "FAIL"
    assert max(len(r.ratios) for r in rows) == gate.MIN_FAIL_PAIRS


def test_three_pairs_above_the_limit_are_not_yet_a_fail():
    """Regression (REQ-075 timing 2026-11-17): 1.007, 1.092, 1.008 after 3 pairs FAILed a row that passed on rerun."""
    assert gate.decide([1.007, 1.092, 1.008], gate.NO_ROW) is None
    assert gate.decide([1.007, 1.092, 1.008, 1.01, 1.02], gate.NO_ROW) == "FAIL"
    assert gate.decide([0.99, 1.0, 1.001], gate.NO_ROW) == "PASS"


# frugal: verifies ISS-324
def test_noisy_row_gives_exit_2():
    measure, _ = _fake({"*": [1.0]})
    rows = _rows("reg")
    assert gate.run_gate("reg", rows, measure, lambda: _Quiet(noisy=True), 5) == 2
    assert all(r.decision == "noisy" for r in rows)


# frugal: verifies ISS-324
def test_switch_fixed_pairs_median():
    rows = _rows("switch")
    slow = [1.0, 1.2, 1.0, 1.2, 1.2, 1.0, 1.2, 1.2, 1.0]  # median 1.2 > 1/0.95
    measure, calls = _fake({"*": [1.0, 1.1, 0.9], "vitals/full-take g1": slow})
    assert gate.run_gate("switch", rows, measure, _Quiet, gate.SWITCH_PAIRS) == 1
    assert all(len(r.ratios) == 9 for r in rows)  # no screen, no early stop
    assert {r.key: r.decision for r in rows if r.decision == "FAIL"} == {"vitals/full-take g1": "FAIL"}


# frugal: verifies ISS-324
def test_identical_code_passes_without_timing(tmp_path, monkeypatch):
    for t in ("a", "b"):
        (tmp_path / t / "core").mkdir(parents=True)
        (tmp_path / t / "core" / "libhl7core.a").write_text(t)
        (tmp_path / t / "bench/runners/hl7core/CMakeFiles").mkdir(parents=True)
        (tmp_path / t / "bench/runners/hl7core/CMakeFiles/r.o").write_text("same")
        (tmp_path / t / "bench/runners/hl7core/hl7core_runner").write_text("")
    ra, rb = (tmp_path / t / "bench/runners/hl7core/hl7core_runner" for t in ("a", "b"))
    assert gate.identical(ra, rb, hash_fn=lambda p: "h")
    assert not gate.identical(ra, rb, hash_fn=lambda p: Path(p).read_text())  # libraries differ
    assert not gate.identical(ra, tmp_path / "elsewhere", hash_fn=lambda p: "h")  # no tree found
    monkeypatch.setattr(gate.shutil, "which", lambda n: "/bin/perf")
    monkeypatch.setattr(gate, "identical", lambda a, b: True)
    monkeypatch.setattr(gate.pstat, "stat", lambda *a: pytest.fail("timed despite identical code"))
    assert gate.main(["reg", str(ra), str(rb)]) == 0


def test_copied_runners_in_one_tree_are_never_identical(tmp_path):
    """Regression: two runners copied under build/meas/... both walked up to build/ and compared it with itself."""
    (tmp_path / "core").mkdir()
    (tmp_path / "core" / "libhl7core.a").write_text("x")
    meas = tmp_path / "meas" / "iss"
    meas.mkdir(parents=True)
    for n in ("runner_A", "runner_B"):
        (meas / n).write_text("")
    assert gate.tree_of(meas / "runner_A") is None
    assert not gate.identical(meas / "runner_A", meas / "runner_B", hash_fn=lambda p: "h")
    built = tmp_path / "bench/runners/hl7core"
    built.mkdir(parents=True)
    (built / "hl7core_runner").write_text("")
    assert not gate.identical(built / "hl7core_runner", built / "hl7core_runner", hash_fn=lambda p: "h")  # same tree


def test_keep_needs_target():
    with pytest.raises(SystemExit) as e:
        gate.main(["keep", "a", "b"])
    assert e.value.code == 2


# frugal: verifies ISS-325
def test_corpus_sized_by_measured_rate_cycles_past_the_end(tmp_path):
    src = tmp_path / "c.hl7"
    src.write_text("MSH|1\rPID|1\n\nMSH|2\n\nMSH|3\n")
    recs = ["MSH|1\rPID|1", "MSH|2", "MSH|3"]
    assert gate.write_cycled(src, 7, tmp_path / "o.hl7") == 7
    assert list(gate._records(str(tmp_path / "o.hl7"))) == (recs * 3)[:7]
    rows = _rows("switch")[:1]
    rows[0].path = src
    rate = 4000 / gate.PASS_S  # msgs/s: one PASS_S pass = 4000 messages
    gate.size_rows(rows, lambda r, p: rate, tmp_path, log=lambda *a, **k: None)
    assert rows[0].path != src and len(gate._records(str(rows[0].path))) == 4000


# frugal: verifies ISS-324
def test_measure_reads_fake_perf_output(tmp_path, monkeypatch):
    """pstat.stat as gate.py calls it: perf -x, output and the runner's JSON -> per-message instructions and cycles."""
    def fake_run(cmd, **kw):
        Path(cmd[cmd.index("-o") + 1]).write_text("# started\n\n4000,,instructions:u,1,100.00,,\n3000,,cycles:u,1,100.00,,\n")
        Path(cmd[cmd.index("--out") + 1]).write_text(json.dumps([{"messages": 10}]))
    monkeypatch.setattr(pstat.subprocess, "run", fake_run)
    assert pstat.stat(3, "runner", ["--task", "full-take"], "c.hl7", tmp_path) == (400.0, 300.0)


# ---------------------------------------------------------------- --rows auto (ISS-349)
def _auto(files, mode="keep"):
    rowmap = sys.modules["rowmap"]
    classes, why = rowmap.classify(files)
    rows = gate.make_rows(mode)
    return {r.name for r in gate.auto_rows(rows, mode, classes)}, why


def test_auto_rows_kernel_and_unknown_reach_all():  # frugal: verifies ISS-349
    every = {r.name for r in gate.make_rows("keep")}
    for f in ("core/include/hl7core/kernels/x.hpp", "core/src/extract.cpp", "CMakeLists.txt", "new/unknown.bin"):
        assert _auto([f])[0] == every
    assert _auto(["core/src/session.cpp", "core/src/extract.cpp"])[0] == every


def test_auto_rows_session_only_reaches_new_rows():  # frugal: verifies ISS-349
    names, _ = _auto(["core/src/session.cpp", "core/include/hl7core/session.hpp"])
    assert names and all(n.startswith("new") for n in names)
    assert _auto(["core/src/session.cpp"], "switch")[0] == {r.name for r in gate.make_rows("switch", eng=({"new": [], "old": ["--old-session"]},) * 2)}


def test_auto_rows_python_and_non_timed_reach_none():  # frugal: verifies ISS-349
    assert _auto(["core/src/c_api.cpp"])[0] == set()
    assert _auto(["bindings/python/CMakeLists.txt"])[0] == set()
    names, why = _auto(["docs/TESTING.md", "tools/gate.py", "bench/x.py", "tests/test_a.py"])
    assert names == set() and "non-timed" in why
    assert _auto([])[0] == {r.name for r in gate.make_rows("keep")}   # nothing found -> all, never a silent PASS
    assert _auto(["bench/runners/hl7core/hl7core_runner.cpp"])[0] == {r.name for r in gate.make_rows("keep")}


def test_auto_rows_reason_names_files():  # frugal: verifies ISS-349
    assert "core/src/session.cpp" in _auto(["core/src/session.cpp"])[1]


# ---------------------------------------------------------------- ISS-376: lock, base trees, equal-length copies
gb = gate.gate_base


def _try(path, mode):
    import fcntl
    with open(path, "a") as f:
        try:
            fcntl.flock(f, mode | fcntl.LOCK_NB)
            return True
        except BlockingIOError:
            return False


def test_timing_lock_exclusive_blocks_builds_shared_allows_shared(tmp_path):  # frugal: verifies ISS-376
    import fcntl
    lk = tmp_path / "m/timing.lock"
    with gb.timing_lock(True, lk):
        assert not _try(lk, fcntl.LOCK_SH) and not _try(lk, fcntl.LOCK_EX)   # no build while a gate times
    with gb.timing_lock(False, lk):
        assert _try(lk, fcntl.LOCK_SH) and not _try(lk, fcntl.LOCK_EX)       # builds overlap, a gate waits
    assert _try(lk, fcntl.LOCK_EX)


def test_locked_build_takes_shared_lock_and_forwards_args():  # frugal: verifies ISS-376
    seen = []

    @__import__("contextlib").contextmanager
    def lock(exclusive):
        seen.append(("lock", exclusive))
        yield

    class R:
        returncode = 3
    rc = gb.locked_build(["t", "--target", "x"], run=lambda c: (seen.append(c), R)[1], lock=lock)
    assert rc == 3 and seen == [("lock", False), ["cmake", "--build", "t", "--target", "x"]]
    sh = (ROOT / "tools/build.sh").read_text()
    assert "flock -s" in sh and "timing.lock" in sh and "cmake --build" in sh


def _cache(tmp_path):
    c = tmp_path / "CMakeCache.txt"
    c.write_text("HL7CORE_BUILD_BENCH:BOOL=OFF\nHL7CORE_BUILD_PYTHON:BOOL=ON\nHL7CORE_DEBUG_OPT:STRING=1\n"
                 "HL7CORE_CCACHE:FILEPATH=/usr/bin/ccache\nCMAKE_BUILD_TYPE:STRING=Release\n")
    return c


def test_base_options_copy_release_cache_and_force_bench(tmp_path):  # frugal: verifies ISS-376
    o = gb.base_options(False, _cache(tmp_path))
    assert o["HL7CORE_BUILD_BENCH"] == ("BOOL", "ON") and o["HL7CORE_BUILD_PYTHON"] == ("BOOL", "OFF")
    assert o["HL7CORE_DEBUG_OPT"] == ("STRING", "1") and "HL7CORE_CCACHE" not in o
    assert gb.base_options(True, _cache(tmp_path))["HL7CORE_BUILD_PYTHON"] == ("BOOL", "ON")


def test_base_tree_builds_once_then_reuses_while_options_match(tmp_path):  # frugal: verifies ISS-376
    calls, builds = [], []

    def run(cmd, **kw):
        calls.append(cmd)
        if cmd[0] == "git":
            return type("P", (), {"stdout": b""})
        if cmd[0] == "cmake":   # the configure creates nothing; the build step makes the runner
            assert "-DHL7CORE_BUILD_BENCH:BOOL=ON" in cmd and "-DCMAKE_BUILD_TYPE=Release" in cmd

    def build(args):
        builds.append(args)
        r = Path(args[0]) / gb.RUNNER_REL
        r.parent.mkdir(parents=True, exist_ok=True)
        r.write_text("x")
        return 0

    kw = dict(cmp_dir=tmp_path, cache=_cache(tmp_path), run=run, build=build, log=lambda *a, **k: None)
    (tmp_path / "abc/src").mkdir(parents=True)
    (tmp_path / "abc/src/CMakeLists.txt").write_text("")   # already extracted: no git archive
    t = gb.base_tree("abc", **kw)
    assert t == tmp_path / "abc/build" and builds == [[str(t), "--target", "hl7core_runner"]]
    n = len(calls)
    assert gb.base_tree("abc", **kw) == t and len(calls) == n and len(builds) == 1   # reused
    (tmp_path / "other.txt").write_text("HL7CORE_DEBUG_OPT:STRING=3\n")
    kw["cache"] = tmp_path / "other.txt"
    gb.base_tree("abc", **kw)
    assert len(builds) == 2   # options changed: reconfigure and rebuild


def test_equal_length_copies_same_length_same_content_removed(tmp_path):  # frugal: verifies ISS-376
    a, b = tmp_path / "base_runner_long_name", tmp_path / "h"
    a.write_bytes(b"AAA")
    b.write_bytes(b"BBBB")
    with gb.equal_length_copies(a, b, parent=tmp_path / "meas") as (ca, cb):
        assert len(str(ca)) == len(str(cb)) and ca != cb
        assert ca.read_bytes() == b"AAA" and cb.read_bytes() == b"BBBB"
        dirs = [ca.parent, cb.parent]
    assert not any(d.exists() for d in dirs)


def test_equal_length_copies_python_trees(tmp_path):  # frugal: verifies ISS-376
    for n in ("x", "yy"):
        (tmp_path / n / "python/hl7core").mkdir(parents=True)
        (tmp_path / n / "python/hl7core/__init__.py").write_text(n)
    with gb.equal_length_copies(tmp_path / "x/python", tmp_path / "yy/python", parent=tmp_path / "m", python=True) as (ca, cb):
        assert len(str(ca)) == len(str(cb)) and (ca / "hl7core/__init__.py").read_text() == "x"
        assert (cb / "hl7core/__init__.py").read_text() == "yy"
        d = ca.parent
    assert not d.exists()


def test_reg_base_sha_form_needs_head_only():  # frugal: verifies ISS-376
    with pytest.raises(SystemExit):
        gate.main(["reg", "--base-sha", "abc", "a", "b"])
    with pytest.raises(SystemExit):
        gate.main(["reg", "only_one"])
