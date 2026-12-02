"""eval/perf/gate.py (DES-053): screen, adaptive A/B pairs, limits, exit codes, symhash short cut, corpus sizing; fake perf output.

frugal: verifies DES-053
"""
import contextlib
import importlib.util
import json
import os
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
_spec = importlib.util.spec_from_file_location("gate", ROOT / "eval/perf/gate.py")
gate = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(gate)  # must not run perf or create temp dirs
pstat = sys.modules["pstat"]
gate_base = sys.modules["gate_base"]
gate_ab = sys.modules["gate_ab"]


@pytest.fixture(autouse=True)
def _ledger(tmp_path, monkeypatch):
    """frugal: ISS-548  Every test writes gate ledger lines to a temp file, never the tracked eval/benches/results/gates.jsonl."""
    path = tmp_path / "gates.jsonl"
    monkeypatch.setattr(gate_base, "GATES", path)
    return path


def _lines(path):
    return [json.loads(ln) for ln in path.read_text().splitlines()] if path.exists() else []


class _Quiet:
    """busy: in-run busy CPUs per pair attempt (last one repeats); above run_limit (1.0) end() discards the pair."""

    def __init__(self, noisy=False, busy=(0.0,)):
        self.noisy, self.waits, self.busy, self.discarded, self.n, self.strict = noisy, 0, busy, 0, 0, 0

    def wait(self, strict=False):
        self.waits += 1
        self.strict += strict
        return not self.noisy

    def begin(self):
        pass

    def end(self):
        b = self.busy[min(self.n, len(self.busy) - 1)]
        self.n += 1
        if b > 1.0:
            self.discarded += 1
            return False
        return True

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
    old = next(r for r in rows if r.key == "mixed/old g1")
    assert old.side_args == (["--old-session"], ["--old-session"])
    post = {"new": [], "old": ["--old-session"]}
    gone = {"new": [], "old": None}  # step 5 B: old engine deleted
    notes = []
    rows_b = gate.make_rows("reg", eng=(post, gone), log=lambda *a, **k: notes.append(a[0]))
    assert not [r for r in rows_b if r.name.startswith("old")] and notes == ["old rows skipped: a runner has no old engine (BedRowBuilder)"]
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
def test_identical_code_passes_without_timing(tmp_path, monkeypatch):
    for t in ("a", "b"):
        (tmp_path / t / "core").mkdir(parents=True)
        (tmp_path / t / "core" / "libhl7core.a").write_text(t)
        (tmp_path / t / "eval/benches/runners/hl7core/CMakeFiles").mkdir(parents=True)
        (tmp_path / t / "eval/benches/runners/hl7core/CMakeFiles/r.o").write_text("same")
        (tmp_path / t / "eval/benches/runners/hl7core/hl7core_runner").write_text("")
    ra, rb = (tmp_path / t / "eval/benches/runners/hl7core/hl7core_runner" for t in ("a", "b"))
    assert gate.identical(ra, rb, hash_fn=lambda p: "h")
    assert not gate.identical(ra, rb, hash_fn=lambda p: Path(p).read_text())  # libraries differ
    assert not gate.identical(ra, tmp_path / "elsewhere", hash_fn=lambda p: "h")  # no tree found
    monkeypatch.setattr(gate.shutil, "which", lambda n: "/bin/perf")
    monkeypatch.setattr(gate, "identical", lambda a, b: True)
    monkeypatch.setattr(gate.pstat, "stat", lambda *a: pytest.fail("timed despite identical code"))
    assert gate.main(["reg", str(ra), str(rb)]) == 0


# frugal: verifies ISS-548
def test_gate_run_appends_one_ledger_line(tmp_path, monkeypatch, _ledger):
    monkeypatch.setattr(gate.shutil, "which", lambda n: "/bin/perf")
    monkeypatch.setattr(gate, "identical", lambda a, b: True)
    assert gate.main(["reg", str(tmp_path / "a"), str(tmp_path / "b")]) == 0
    (line,) = _lines(_ledger)
    assert line["schema"] == "gate/1" and line["tool"] == "gate.py" and line["mode"] == "reg" and line["source"] == "run"
    assert line["verdict"] == "PASS" and line["rows"] == [] and line["base"] == "a" and line["head"] == "b"
    assert set(line["machine"]) == {"cpu_model", "cores", "os"} and line["ts"]
    with pytest.raises(SystemExit):
        gate.main(["--help"])
    assert len(_lines(_ledger)) == 1  # --help writes nothing


# frugal: verifies ISS-548
def test_ledger_rows_carry_decision_ratios_and_pairs():
    rows = _rows("reg")
    measure, _ = _fake({"*": [1.0]})
    assert gate.run_gate("reg", rows, measure, _Quiet, 5) == 0
    out = gate.ledger_rows(rows)
    assert len(out) == len(rows)
    assert all(o["decision"] == "PASS" and o["cycles_ratio"] == 1.0 and o["instr_ratio"] == 1.0 and o["pairs"] == 3 for o in out)
    assert not any("target" in o for o in out)  # reg mode: no target rows


# frugal: verifies ISS-548
def test_ledger_rows_mark_keep_mode_target_rows():
    rows = _rows("reg")
    rows[0].target = True
    out = gate.ledger_rows(rows)
    assert out[0]["target"] is True and all("target" not in o for o in out[1:])


# frugal: verifies ISS-548
def test_gate_ab_rows_auto_none_appends_pass_and_side_label_names_cmp_sha(_ledger):
    head = gate_base.ROOT / "x/head"
    assert gate_ab.main(["--base-sha", "abc1234", str(head), "--rows", "auto", "--changed", "docs/TESTING.md"]) == 0
    (line,) = _lines(_ledger)
    assert (line["tool"], line["mode"], line["base"], line["head"], line["verdict"]) == ("gate_ab.py", "runner", "abc1234", "x/head", "PASS")
    assert gate_base.side_label(gate_base.ROOT / "build/cmp/def5678/build/x") == "def5678"
    assert gate_base.side_label(gate_base.ROOT / "eval/x") == "eval/x"


# frugal: verifies ISS-549
def test_pstat_screen_appends_one_ledger_line(tmp_path, monkeypatch, _ledger):
    synth = tmp_path / "synth"
    synth.mkdir()
    msg = "MSH|^~\\&|A|B|C|D|20250101120000+0000||ORU^R01|1|P|2.5\rPID|1||X\r"  # synthetic
    for c in ("vitals", "mixed", "waveform"):
        (synth / f"{c}.hl7").write_text(msg)
    stays = tmp_path / "stays"   # frugal: verifies ISS-566  the synth_stays rows follow the churn ones
    stays.mkdir()
    for c in ("vitals", "mixed"):
        (stays / f"{c}.hl7").write_text(msg)
    monkeypatch.setattr(pstat, "STAYS", stays)

    class Q:
        limit, others = 2.0, {0}

        def __init__(self, *a, **k):
            pass

        def reset(self):
            pass

        def wait(self, strict=False):
            return True

        def share(self):
            return "1% run 0%"
    monkeypatch.setattr(pstat, "SYNTH", synth)
    monkeypatch.setattr(pstat.shutil, "which", lambda n: "/bin/perf")
    monkeypatch.setattr(pstat, "engines", lambda r: {"new": [], "old": None})
    monkeypatch.setattr(pstat, "has_flag", lambda r: False)
    monkeypatch.setattr(pstat, "missing_tasks", lambda rs: ["get", "parse", "validate"])
    monkeypatch.setattr(pstat, "OPS", [o for o in pstat.OPS if o[0] != "rules"])   # the extraction rows only (rules: task extract)
    monkeypatch.setattr(pstat, "build_tree", lambda r: None)
    monkeypatch.setattr(pstat, "Quiet", Q)
    monkeypatch.setattr(pstat, "stat", lambda core, runner, *a: (100.0, 50.0) if runner == "a" else (101.0, 49.0))
    pstat.main(["a", "b", "1", "nog1"])
    (line,) = _lines(_ledger)
    assert (line["schema"], line["tool"], line["mode"], line["verdict"], line["source"]) == ("gate/1", "pstat.py", "screen", None, "run")
    assert line["corpora"] == ["mixed", "stays-mixed", "stays-vitals20", "vitals20", "waveform"] and line["note"] == "best of 1"
    assert [r["row"] for r in line["rows"]] == [f"{c}/{n}" for c in ("vitals20", "mixed", "waveform", "stays-vitals20", "stays-mixed")
                                                for n in ("new g100", "bed g100")]
    r = line["rows"][0]
    assert (r["a_instr"], r["b_instr"], r["instr_ratio"], r["cycles_ratio"], r["busy"]) == (100, 101, 1.01, 0.98, "1% run 0%")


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
    built = tmp_path / "eval/benches/runners/hl7core"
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
    assert gate.write_cycled(src, 7, tmp_path / "o.hl7", shift=False) == 7
    assert list(gate._records(str(tmp_path / "o.hl7"))) == (recs * 3)[:7]
    rows = _rows("reg")[:1]
    rows[0].path = tmp_path / "ts.hl7"   # a synth corpus row shifts its copies (ISS-562): MSH-7 in the generator's shape
    rows[0].path.write_text(_feed(3))
    rate = 4000 / gate.PASS_S  # msgs/s: one PASS_S pass = 4000 messages
    gate.size_rows(rows, lambda r, p: rate, tmp_path, log=lambda *a, **k: None)
    assert rows[0].path != src and len(gate._records(str(rows[0].path))) == 4000


def _feed(n):
    """n synthetic ORU messages, one minute apart, in the synthetic generator's timestamp shape (MSH-7, OBR-7, OBX-14)."""
    return "\n\n".join(f"MSH|^~\\&|S|H|R|H|203001010{i // 60}{i % 60:02d}00-0500||ORU^R01|{i}|P|2.3\rPID|1|M{i}|M{i}\r"
                       f"OBR|1||O|C|||203001010{i // 60}{i % 60:02d}00-0500\rOBX|1|NM|C||5|u||N|||F|||203001010{i // 60}{i % 60:02d}00-0500"
                       for i in range(n)) + "\n"


def _msh7(path):
    return [pstat._wall(r.split("|")[6][:14]) for r in gate._records(str(path))]


# frugal: verifies ISS-562
def test_cycled_gate_corpus_is_one_continuous_feed(tmp_path):
    src = tmp_path / "vitals.hl7"
    src.write_text(_feed(3))
    rows = [r for r in _rows("reg") if r.key == "vitals/new g100"]
    rows[0].path = src
    gate.size_rows(rows, lambda r, p: 8 / gate.PASS_S, tmp_path, log=lambda *a, **k: None)   # 8 messages: 2 copies and a part
    t = _msh7(rows[0].path)
    assert len(t) == 8 and all(a < b for a, b in zip(t, t[1:]))   # strictly increasing across the copy boundaries
    span = pstat.time_span(src.read_bytes())
    assert [(b - a).total_seconds() for a, b in zip(t, t[3:])] == [span] * 5   # copy k: k x pstat.time_span, as continuous_feed
    data = src.read_bytes().rstrip(b"\n")
    assert gate._records(str(rows[0].path))[:6] == tuple(pstat.continuous_feed(data, 2).decode().split("\n\n"))
    out = rows[0].path.read_text()
    assert span == 121 and out.count("20300101000201-0500") == 3   # MSH-7, OBR-7 and OBX-14 of copy 1's first message all shifted
    gate.write_cycled(src, 8, tmp_path / "plain.hl7", shift=False)
    assert _msh7(tmp_path / "plain.hl7")[3] == t[0]   # shift=False (pstat.REPRO): the records repeat unchanged


# frugal: verifies ISS-562
def test_cycled_gate_corpus_has_no_stale_message(tmp_path):
    hl7core = pytest.importorskip("hl7core")
    spec = importlib.util.spec_from_file_location("gen_synth_corpus", ROOT / "eval/benches/gen_synth_corpus.py")
    gen = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(gen)
    gen.gen_file(tmp_path / "vitals.hl7", "vitals", 1, 200, gen.ChurnWard)
    src = tmp_path / "vitals.hl7"
    n = 5 * len(gate._records(str(src)))

    def stale(path):
        s = hl7core.Session(hl7core.load_site(str(ROOT / "profiles/sites/emory.profile.json")))
        for i, m in enumerate(gate._records(str(path))):
            s.add(m.encode("latin-1"), i)
        return s.report().visit_to_bed["stale"]

    gate.write_cycled(src, n, tmp_path / "shifted.hl7")
    gate.write_cycled(src, n, tmp_path / "plain.hl7", shift=False)
    assert stale(tmp_path / "shifted.hl7") == 0
    assert stale(tmp_path / "plain.hl7") > 0   # the old unshifted cycle: the copies are stale


# frugal: verifies ISS-388
def test_sizing_run_skips_the_runner_checks(tmp_path, monkeypatch):
    seen = {}
    def fake_run(cmd, **kw):
        seen["cmd"] = cmd
        Path(cmd[cmd.index("--out") + 1]).write_text(json.dumps([{"msgs_per_s": 5.0}]))
    monkeypatch.setattr(gate.subprocess, "run", fake_run)
    assert gate._rate("runner", "3", ["--task", "full-take"], "c.hl7", tmp_path / "o.json") == 5.0
    assert "--no-check" in seen["cmd"]


def test_reuse_row_rate_is_per_whole_run_and_passes_make_the_operation_dominate(tmp_path, monkeypatch):  # frugal: verifies ISS-435
    ticks = iter([0.0, 2.0, 0.0, 2.0])   # the clock: a run of 2 s
    def fake_run(cmd, **kw):
        Path(cmd[cmd.index("--out") + 1]).write_text(json.dumps([{"messages": 100, "msgs_per_s": 5000.0, "seconds": 0.5}]))
    monkeypatch.setattr(gate.subprocess, "run", fake_run)
    clock = lambda: next(ticks)
    assert gate._rate("runner", "3", ["--task", "get", "--reuse-parsed"], "c.hl7", tmp_path / "o.json", clock) == 50.0   # 100 msgs / 2 s run
    assert gate._rate("runner", "3", ["--task", "parse"], "c.hl7", tmp_path / "o.json", lambda: 0.0) == 5000.0   # other rows: the timed rate
    # run 2 s, operation 0.5 s per pass: rest 1.5 s; N = 0.75 / 0.25 x 1.5 / 0.5 = 9 passes -> operation 4.5 s of 6.0 s = OP_SHARE
    assert pstat.op_passes("3", "runner", ["--task", "get", "--reuse-parsed"], "c.hl7", tmp_path, clock=clock, run=fake_run) == 9
    assert pstat.with_passes(["--task", "get"], 9) == ["--task", "get", "--min-passes", "9"]


def test_op_passes_is_one_when_the_operation_already_dominates(tmp_path):  # frugal: verifies ISS-435
    def fake_run(cmd, **kw):
        Path(cmd[cmd.index("--out") + 1]).write_text(json.dumps([{"seconds": 0.9}]))
    ticks = iter([0.0, 1.0])
    assert pstat.op_passes("3", "runner", ["--task", "validate"], "c.hl7", tmp_path, clock=lambda: next(ticks), run=fake_run) == 1


# frugal: verifies ISS-324
def test_measure_reads_fake_perf_output(tmp_path, monkeypatch):
    """pstat.stat as gate.py calls it: perf -x, output and the runner's JSON -> per-message instructions and cycles."""
    def fake_run(cmd, **kw):
        Path(cmd[cmd.index("-o") + 1]).write_text("# started\n\n4000,,instructions:u,1,100.00,,\n3000,,cycles:u,1,100.00,,\n")
        Path(cmd[cmd.index("--out") + 1]).write_text(json.dumps([{"messages": 10, "passes": 1}]))
    monkeypatch.setattr(pstat.subprocess, "run", fake_run)
    # frugal: verifies ISS-438  per message per pass: 10 messages x (1 measured + 1 warm-up pass)
    assert pstat.stat(3, "runner", ["--task", "full-take"], "c.hl7", tmp_path) == (200.0, 150.0)


# ---------------------------------------------------------------- --rows auto (ISS-349)
def _auto(files, mode="keep"):
    rowmap = sys.modules["rowmap"]
    classes, why = rowmap.classify(files)
    rows = gate.make_rows(mode)
    return {r.name for r in gate.auto_rows(rows, mode, classes)}, why


def test_auto_rows_kernel_and_unknown_reach_all():  # frugal: verifies ISS-349
    every = {r.name for r in gate.make_rows("keep")}
    for f in ("core/parse/parsers/include/hl7core/parse/parsers/kernels/x.hpp", "core/parse/parsers/message.cpp", "CMakeLists.txt",
              "new/unknown.bin"):
        assert _auto([f])[0] == every
    assert _auto(["core/parse/session.cpp", "core/parse/parsers/message.cpp"])[0] == every


def test_auto_rows_session_only_reaches_new_rows():  # frugal: verifies ISS-349
    names, _ = _auto(["core/parse/session.cpp", "core/parse/include/hl7core/parse/session.hpp"])
    assert names and all(n.startswith("new") for n in names)
    assert _auto(["core/parse/extract_site.cpp"])[0] == names   # frugal: verifies ISS-356  the site layer's TU


def test_auto_rows_python_and_non_timed_reach_none():  # frugal: verifies ISS-349
    assert _auto(["bindings/python/CMakeLists.txt"])[0] == set()
    names, why = _auto(["docs/TESTING.md", "eval/perf/gate.py", "eval/benches/x.py", "eval/tests/python/test_a.py"])
    assert names == set() and "non-timed" in why
    assert _auto([])[0] == {r.name for r in gate.make_rows("keep")}   # nothing found -> all, never a silent PASS
    assert _auto(["eval/benches/runners/hl7core/hl7core_runner.cpp"])[0] == {r.name for r in gate.make_rows("keep")}


def test_auto_rows_core_tests_are_not_timed_code():  # frugal: verifies ISS-454
    names, why = _auto(["eval/tests/core/extract_test.cpp"])
    assert names == set() and "non-timed" in why


# ---------------------------------------------------------------- operation and store rows (ISS-435)
def _kinds(files):
    return {pstat.kind(n) for n in _auto(files)[0]}


def test_operation_rows_defined_on_their_corpora():  # frugal: verifies ISS-435
    rows = gate.make_rows("keep")
    by = {}
    for r in rows:
        by.setdefault(r.name, set()).add(r.corpus)
    for name in ("parse", "get", "validate", "store", "rules"):
        assert by[name] == set(pstat.OP_CORPORA) and "hl7-2-large" in by[name]
    assert by["new g1"] == set(gate.CORPORA) and by["bed g100"] == set(gate.CORPORA)   # extraction rows unchanged
    flags = dict(pstat.OPS)
    assert flags["parse"][:2] == ["--task", "parse"]
    assert flags["get"][:2] == ["--task", "get"] and pstat.reuses(flags["get"]) and "--min-passes" not in flags["get"]   # passes derived per row
    assert pstat.reuses(flags["validate"]) and not pstat.reuses(flags["parse"]) and not pstat.reuses(flags["store"])
    assert flags["validate"][:2] == ["--task", "validate"] and "--reuse-parsed" in flags["validate"]
    assert flags["store"][:3] == ["--task", "extract", "--c-store"]
    assert flags["rules"][:3] == ["--task", "extract", "--eq"] and not pstat.reuses(flags["rules"])   # frugal: verifies ISS-570
    assert all(a[a.index("--group") + 1] == "100" for a in flags.values())
    assert {r.key for r in gate.make_rows("keep", ["get"]) if r.target} == {"hl7-2-large/get", "mixed/get"}


def test_store_row_dropped_for_a_runner_without_c_store():  # frugal: verifies ISS-435
    notes = []
    rows = gate.make_rows("reg", store=False, log=lambda *a, **k: notes.append(a[0]))
    assert not [r for r in rows if r.name == "store"] and [r for r in rows if r.name == "validate"]
    assert notes == ["store row skipped: a runner has no --c-store"]


def _stub_runner(path, lacks):
    """A runner stub: exits 2 (usage) for `--task <lacks>`, else 0 (synthetic, no corpus read)."""
    path.write_text(f'#!/bin/sh\nfor a; do [ "$a" = "{lacks}" ] && exit 2; done\nexit 0\n')
    path.chmod(0o755)
    return path


def test_rows_of_a_task_the_base_runner_lacks_are_skipped(tmp_path):  # frugal: verifies ISS-483
    old, new = _stub_runner(tmp_path / "old", "validate"), _stub_runner(tmp_path / "new", "no-such-task")
    assert pstat.has_task(new, "validate") and not pstat.has_task(old, "validate") and pstat.has_task(old, "get")
    skip = pstat.missing_tasks((old, new))
    assert skip == ["validate"]
    notes = []
    rows = gate.make_rows("reg", skip=skip, log=lambda *a, **k: notes.append(a[0]))
    assert not [r for r in rows if r.name == "validate"] and [r for r in rows if r.name == "get"]
    assert notes == ["validate rows skipped: a runner has no --task validate"]
    assert not [n for n, _ in pstat.rows(True, skip=skip) if n == "validate"]
    assert pstat.missing_tasks((new, new)) == []


def test_hl7_2_large_corpus_is_generated_synthetic_data(tmp_path):  # frugal: verifies ISS-435
    p = pstat.corpus_file("hl7-2-large", tmp_path)
    recs = gate._records(str(p))
    assert len(recs) == 1 and recs[0].startswith("MSH|") and recs[0].count("OBX|") == 200
    big = pstat.corpus_file("hl7-2-large", tmp_path, 10 * len(recs[0]))
    assert big.read_bytes().count(b"MSH|") == 10
    assert pstat.corpus_file("mixed", tmp_path) == pstat.SYNTH / "mixed.hl7"


def test_row_corpus_follows_synth_dir(tmp_path, monkeypatch):  # frugal: verifies DES-053  HL7CORE_SYNTH_DIR (pstat.SYNTH)
    monkeypatch.setattr(pstat, "SYNTH", tmp_path)
    assert gate.Row("mixed", "r", []).path == tmp_path / "mixed.hl7"


def test_stays_rows_beside_the_churn_rows_keep_the_churn_names(tmp_path, monkeypatch):  # frugal: verifies ISS-566
    rows = gate.make_rows("reg")
    keys = {r.key for r in rows}
    for c in ("mixed", "vitals", "waveform"):   # the churn rows keep their names (ledger history, cached layout bands)
        assert {f"{c}/new g100", f"{c}/new g1", f"{c}/bed g100"} <= keys
    for c in ("stays-mixed", "stays-vitals"):
        assert {f"{c}/new g100", f"{c}/new g1", f"{c}/bed g100"} <= keys
        assert not {f"{c}/{n}" for n, _ in pstat.OPS} & keys   # operation rows stay on pstat.OP_CORPORA
    monkeypatch.setattr(pstat, "STAYS", tmp_path / "stays")
    assert gate.Row("stays-vitals", "new g1", []).path == tmp_path / "stays" / "vitals.hl7"
    assert gate.Row("vitals", "new g1", []).path == pstat.SYNTH / "vitals.hl7"
    assert gate_base.band_corpus("stays-vitals20") == "stays-vitals"   # the pstat screen row finds the gate row's layout band
    # targets: a name covers the stays rows too, a key one row
    assert {r.key for r in gate.make_rows("keep", ["new g1"]) if r.target} >= {"stays-mixed/new g1", "stays-vitals/new g1"}
    assert {r.key for r in gate.make_rows("keep", ["stays-vitals/new g100"]) if r.target} == {"stays-vitals/new g100"}


def test_auto_rows_session_and_adt_files_reach_the_stays_rows():  # frugal: verifies ISS-566
    rows = gate.make_rows("keep")
    for f in ("core/parse/session.cpp", "core/parse/adt_state.cpp", "core/parse/extract.cpp"):
        keys = {r.key for r in gate.auto_rows(rows, "keep", gate.rowmap.classify([f])[0])}
        assert {"stays-vitals/new g1", "stays-vitals/new g100", "stays-mixed/new g1", "stays-mixed/new g100"} <= keys, f
        assert {"vitals/new g1", "mixed/new g100"} <= keys, f
    keys = {r.key for r in gate.auto_rows(rows, "keep", gate.rowmap.classify(["core/parse/session.cpp"])[0])}
    assert "stays-vitals/bed g100" not in keys and "vitals/bed g100" not in keys   # session only: the new rows, as for churn


def test_stays_gate_corpus_is_shifted_like_the_churn_ones(tmp_path, monkeypatch):  # frugal: verifies ISS-566
    stays = tmp_path / "stays"
    stays.mkdir()
    (stays / "vitals.hl7").write_text("MSH|^~\\&|A|B|C|D|20250101120000+0000||ORU^R01|1|P|2.5\rPID|1||X\r\n\n"
                                      "MSH|^~\\&|A|B|C|D|20250101120009+0000||ORU^R01|2|P|2.5\rPID|1||X\r")   # synthetic
    monkeypatch.setattr(pstat, "STAYS", stays)
    row = gate.make_rows("reg", ["stays-vitals/new g1"])
    (r,) = [x for x in row if x.key == "stays-vitals/new g1"]
    gate.size_rows([r], lambda row, p: 4 / gate.PASS_S, tmp_path, log=lambda *a, **k: None)   # 4 msgs per pass: two copies
    recs = gate._records(str(r.path))
    assert len(recs) == 4 and [x.split("|")[6] for x in recs] == [
        "20250101120000+0000", "20250101120009+0000", "20250101120010+0000", "20250101120019+0000"]


def test_auto_rows_validate_files_reach_only_validate_rows():  # frugal: verifies ISS-435
    for f in ("core/parse/validate.cpp", "core/parse/include/hl7core/parse/validate.hpp", "core/parse/dispatch/field_rules.cpp",
              "core/generated/hl7/include/hl7core/generated/hl7/field_rules.hpp"):
        assert _kinds([f]) == {"validate"}, f


def test_auto_rows_c_api_reaches_only_the_store_row():  # frugal: verifies ISS-435
    assert _kinds(["cabi/src/c_api.cpp"]) == {"store"} and _kinds(["cabi/include/hl7core/cabi/hl7core_c.h"]) == {"store"}


def test_auto_rows_extract_reaches_session_bed_and_store_not_operations():  # frugal: verifies ISS-435
    for f in ("core/parse/extract.cpp", "core/parse/include/hl7core/parse/extract.hpp", "core/parse/extract_put.cpp"):
        assert _kinds([f]) == {"new", "bed", "store", "rules"}, f
    assert _kinds(["core/parse/extract.cpp", "core/parse/validate.cpp"]) == {"new", "bed", "store", "rules", "validate"}


def test_auto_rows_message_parse_and_kernels_reach_parse_and_get_rows():  # frugal: verifies ISS-435
    every = {r.name for r in gate.make_rows("keep")}
    for f in ("core/parse/parsers/message.cpp", "core/parse/parsers/include/hl7core/parse/parsers/message.hpp",
              "core/parse/parsers/include/hl7core/parse/parsers/kernels/swar.hpp"):
        names = _auto([f])[0]
        assert names == every and {"parse", "get"} <= names, f


def test_code_files_include_the_c_abi_archive(tmp_path):  # frugal: verifies ISS-435
    for rel in ("core/libhl7core.a", "core/cabi/libhl7core_c.a"):
        (tmp_path / rel).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / rel).write_bytes(b"!<arch>\n")
    assert [p.name for p in gate.code_files(tmp_path)] == ["libhl7core.a", "libhl7core_c.a"]


def test_auto_rows_reason_names_files():  # frugal: verifies ISS-349
    assert "core/parse/session.cpp" in _auto(["core/parse/session.cpp"])[1]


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


def test_equal_length_copies_python_skips_dangling_links(tmp_path):  # frugal: verifies ISS-482
    for n in ("x", "yy"):
        pkg = tmp_path / n / "python/hl7core"
        pkg.mkdir(parents=True)
        (tmp_path / n / "src.py").write_text(n)
        (pkg / "__init__.py").symlink_to(tmp_path / n / "src.py")      # a live staged link: copied as its target's content
        (pkg / "profile.py").symlink_to(tmp_path / n / "gone.py")      # a stale one (source removed): skipped
        (pkg / "bench").symlink_to(tmp_path / n / "gone_dir", target_is_directory=True)
    with gb.equal_length_copies(tmp_path / "x/python", tmp_path / "yy/python", parent=tmp_path / "m", python=True) as (ca, cb):
        for c, n in ((ca, "x"), (cb, "yy")):
            assert (c / "hl7core/__init__.py").read_text() == n and not (c / "hl7core/__init__.py").is_symlink()
            assert not os.path.lexists(c / "hl7core/profile.py") and not os.path.lexists(c / "hl7core/bench")


def test_reg_base_sha_form_needs_head_only():  # frugal: verifies ISS-376
    with pytest.raises(SystemExit):
        gate.main(["reg", "--base-sha", "abc", "a", "b"])
    with pytest.raises(SystemExit):
        gate.main(["reg", "only_one"])


# ---------------------------------------------------------------- ISS-367: layout verdict, in-run quiet, band cache
def _one(key="vitals/bed g100"):
    return [r for r in _rows("reg") if r.key == key]


def test_equal_instructions_inside_band_is_layout_exit_0():  # frugal: verifies ISS-367
    """ISS-309 case: vitals/bed g100 1.005..1.030 on identical instructions; band 0.995..1.0075 (+0.0125 -> 1.02)."""
    rows, asked = _one(), []
    measure, _ = _fake({"*": [1.005, 1.011, 1.030, 1.009, 1.012]})
    band = lambda r: asked.append(r.key) or (0.995, 1.0075)
    assert gate.run_gate("reg", rows, measure, _Quiet, 9, band=band) == 0
    assert rows[0].decision == "layout" and "0.9950..1.0075" in rows[0].reason and asked == ["vitals/bed g100"]
    assert "layout: instr equal" in gate.table(rows)


def test_outside_band_or_more_instructions_stays_fail():  # frugal: verifies ISS-367
    rows = _one()
    measure, _ = _fake({"*": [1.03]})
    assert gate.run_gate("reg", rows, measure, _Quiet, 9, band=lambda r: (0.995, 1.0075)) == 1
    assert rows[0].decision == "FAIL" and "outside layout band" in rows[0].reason
    rows, asked = _one(), []
    measure, _ = _fake({"*": [1.01]}, instr={"vitals/bed g100": 0.99})     # fewer instructions: not a layout question
    assert gate.run_gate("reg", rows, measure, _Quiet, 9, band=lambda r: asked.append(r) or (0.99, 1.02)) == 1
    assert rows[0].decision == "FAIL" and not asked


def test_inconclusive_equal_instructions_gets_layout_and_clear_rows_pay_nothing():  # frugal: verifies ISS-367
    rows, asked = _rows("reg"), []
    measure, _ = _fake({"*": [1.0], "mixed/new g100": [1.0, 1.01]})   # straddles 1.005: inconclusive
    assert gate.run_gate("reg", rows, measure, _Quiet, 5, band=lambda r: asked.append(r.key) or (0.995, 1.0075)) == 0
    assert asked == ["mixed/new g100"]   # only the suspicious row pays for relinks
    assert next(r for r in rows if r.key == "mixed/new g100").decision == "layout"
    rows = _rows("reg")
    assert gate.run_gate("reg", rows, measure, _Quiet, 5, band=lambda r: None) == 2   # no band: unchanged
    assert next(r for r in rows if r.key == "mixed/new g100").reason.endswith("no layout band")


def test_noisy_pairs_are_discarded_and_never_give_a_three_pair_pass():  # frugal: verifies ISS-367
    """Regression (ISS-367 diagnosis): pairs 0.849..1.001 at 16-29% busy gave 'PASS: clear after 3 pairs'. Busy pairs are
    discarded and retried after a strict wait; a row that cannot get quiet pairs is `noisy` (exit 2)."""
    rows = _one()
    measure, calls = _fake({"*": [0.849, 0.95, 1.001]})
    assert gate.run_gate("reg", rows, measure, lambda: _Quiet(busy=(2.0,)), 9) == 2
    r = rows[0]
    assert r.decision == "noisy" and not r.ratios and r.quiet.discarded == 10 and r.quiet.strict == 9
    rows = _one()   # two busy attempts then quiet: the busy ones leave no ratio
    measure, calls = _fake({"*": [1.0]})
    assert gate.run_gate("reg", rows, measure, lambda: _Quiet(busy=(2.0, 2.0, 0.3)), 9) == 0
    assert rows[0].decision == "PASS" and len(rows[0].ratios) == gate.MIN_PAIRS and len(calls[rows[0].key]) == 10


def test_time_pairs_median_of_kept_pairs_base_args_both_sides():  # frugal: verifies ISS-367
    row = _one("mixed/old g100")[0]
    seen = []

    def measure(s, t):
        seen.append(t.side_args[s])
        return 1000.0, 1000.0 * (1.0 if s == 0 else (1.004, 0.998, 1.006)[len(t.cycles[1])])
    assert gate.time_pairs(row, measure, _Quiet(), 3) == pytest.approx(1.004)
    assert all(a == row.side_args[0] for a in seen)
    assert gate.time_pairs(row, measure, _Quiet(busy=(5.0,)), 3) is None


def _band_env(tmp_path):
    tree = tmp_path / "tree"
    (tree / gb.RUNNER_REL).parent.mkdir(parents=True)
    (tree / gb.RUNNER_REL).write_bytes(b"x")
    made = []

    @contextlib.contextmanager
    def relink(t, base, seeds):
        made.append(list(seeds))
        yield {s: f"r{s}" for s in seeds}
    return tree, made, relink


def test_layout_band_cached_per_model_tree_row_and_refreshed_when_stale(tmp_path):  # frugal: verifies ISS-367
    tree, made, relink = _band_env(tmp_path)
    cache = tmp_path / "layout_band.json"
    ratios = {"r1": 1.0058, "r2": 0.9949, "r3": 1.0007}
    kw = dict(cache=cache, relink=relink, model="cpu X", log=lambda *a, **k: None)
    now = os.path.getmtime(tree / gb.RUNNER_REL) + 10
    band = gb.layout_band(tree, "base", "vitals/bed g100", ratios.get, 3, clock=lambda: now, **kw)
    assert band == (0.9949, 1.0058) and made == [[1, 2, 3]]
    saved = json.loads(cache.read_text())["cpu X"][str(tree.resolve())]["vitals/bed g100"]
    assert saved["ratios"] == [1.0058, 0.9949, 1.0007]
    assert saved["time"] == now and saved["seeds"] == [1, 2, 3]
    assert gb.layout_band(tree, "base", "vitals/bed g100", None, 3, **kw) == band and len(made) == 1   # cached
    assert gb.layout_band(tree, "base", "vitals/bed g100", lambda p: 1.002, 3, model="cpu Y",
                                 **{k: v for k, v in kw.items() if k != "model"}) == (1.0, 1.002)   # other host: remeasured
    assert len(made) == 2
    os.utime(tree / gb.RUNNER_REL, (now + 5, now + 5))   # base rebuilt after the band: stale
    assert gb.layout_band(tree, "base", "vitals/bed g100", lambda p: 1.001, 3, clock=lambda: now + 6,
                                 **kw) == (1.0, 1.001) and len(made) == 3
    assert gb.layout_band(tree, "base", "mixed/new g1", lambda p: None, 3, **kw) is None   # noisy: no band, not cached
    assert "mixed/new g1" not in json.loads(cache.read_text())["cpu X"][str(tree.resolve())]


def test_link_command_and_seeded_member_order(tmp_path):  # frugal: verifies ISS-367
    (tmp_path / "build.ninja").write_text("")
    out = ": && /usr/bin/c++ -O3 -DNDEBUG  a.o -o eval/benches/runners/hl7core/hl7core_runner  core/libhl7core.a && :\n"

    class R:
        stdout = "c++ -c x.cpp\n" + out
    assert gb.link_command(tmp_path, run=lambda *a, **k: R()) == [
        "/usr/bin/c++", "-O3", "-DNDEBUG", "a.o", "-o", "eval/benches/runners/hl7core/hl7core_runner", "core/libhl7core.a"]
    with pytest.raises(gb.LayoutUnavailable):
        gb.link_command(tmp_path / "none")
    m = [f"m{i}.o" for i in range(15)]
    assert gb.shuffled(m, 0) == m and sorted(gb.shuffled(m, 1)) == sorted(m)
    assert gb.shuffled(m, 1) == gb.shuffled(m, 1) != gb.shuffled(m, 2) != m
    assert gb.cpu_model("processor\t: 0\nmodel name\t: Fake CPU @ 1GHz\n") == "Fake CPU @ 1GHz"


# ---------------------------------------------------------------- ISS-545: the screen counts cycles
def test_pstat_screen_flags_cycles_above_the_band_top():  # frugal: verifies ISS-545
    gb = sys.modules["gate_base"]
    flag = gb.cycles_flag(1.03, (0.995, 1.0075))   # equal instructions are not an input; band top 1.02
    assert flag and flag.startswith("cycles: needs gate.py timed pairs") and "1.030" in flag
    assert gb.cycles_flag(1.015, (0.995, 1.0075)) is None   # within the band top
    assert gb.cycles_flag(1.03, None) is None   # no band: no flag


def test_cached_band_reads_the_cache_only(tmp_path):  # frugal: verifies ISS-545
    gb = sys.modules["gate_base"]
    tree = tmp_path / "t"
    tree.mkdir()
    cache = tmp_path / "band.json"
    assert gb.cached_band(tree, "mixed/new g1", cache=cache, model="m") is None   # no cache: nothing measured
    cache.write_text(json.dumps({"m": {str(tree.resolve()): {"mixed/new g1": {"lo": 0.99, "hi": 1.01, "time": 1e12}}}}))
    assert gb.cached_band(tree, "mixed/new g1", cache=cache, model="m") == (0.99, 1.01)
    assert gb.cached_band(tree, "mixed/new g1", cache=cache, model="other") is None
    assert pstat.build_tree(tmp_path / "x") is None


def test_screen_vitals20_row_uses_the_vitals_band():  # frugal: verifies ISS-546
    gb = sys.modules["gate_base"]
    assert [gb.band_corpus(c) for c in ("vitals20", "vitals", "mixed", "waveform", "hl7-2-large")] == [
        "vitals", "vitals", "mixed", "waveform", "hl7-2-large"]
    asked = []

    def band_for(key, _time_relink):
        asked.append(key)
        return (0.995, 1.0075)
    args = (Path("/t"), "/base", "vitals20", "new g1", [], [], 1.03, "0", set(), Path("/tmp"), Path("/c"))
    flag = pstat.cycles_check(*args, band_for=band_for)
    assert asked == ["vitals/new g1"] and flag and flag.startswith("cycles: needs gate.py timed pairs")
    assert pstat.cycles_check(*args[:6], 1.0, *args[7:], band_for=band_for) is None and len(asked) == 1   # <= 1: not measured


def test_screen_band_measures_a_missing_band_then_uses_the_cache(tmp_path):  # frugal: verifies ISS-546
    gb = sys.modules["gate_base"]
    tree, made, relink = _band_env(tmp_path)
    cache = tmp_path / "layout_band.json"
    kw = dict(cache=cache, relink=relink, model="cpu X", log=lambda *a, **k: None)
    ratios = {"r1": 1.0058, "r2": 0.9949, "r3": 1.0007}
    assert gb.cached_band(tree, "vitals/new g1", cache=cache, model="cpu X") is None
    band = gb.screen_band(tree, "base", "vitals/new g1", ratios.get, 3, clock=lambda: os.path.getmtime(tree / gb.RUNNER_REL) + 10, **kw)
    assert band == (0.9949, 1.0058) and made == [[1, 2, 3]]   # measured
    assert gb.cycles_flag(1.03, band)   # then flags
    assert gb.screen_band(tree, "base", "vitals/new g1", None, 3, **kw) == band and len(made) == 1   # fresh cache: no measuring
    assert gb.screen_band(tree, "base", "vitals/new g1", ratios.get, 3, **{**kw, "relink": None}) == band   # relink never used
    assert gb.screen_band(tmp_path / "none", "base", "vitals/new g1", None, 3, cache=tmp_path / "x.json",
                          relink=lambda *a: (_ for _ in ()).throw(gb.LayoutUnavailable("no build")), log=print) is None


# ---------------------------------------------------------------- ISS-541: gate_ab --python corpus sets
def test_python_gate_runs_every_corpus_of_the_three_sets():  # frugal: verifies ISS-541
    ab = sys.modules["gate_ab"]
    runs = ab.corpus_runs(["mixed", "vitals"], True, env={}, data=Path("/d"))
    assert [l for l, _ in runs] == [f"{s}/{c}" for s in ("synth_churn", "synth_visits", "synth_stays") for c in ("mixed", "vitals")]
    assert runs[2][1] == Path("/d/synth_visits/mixed.hl7")
    assert [l for l, _ in ab.corpus_runs(["mixed"], False, env={})] == ["mixed"]   # runner mode: the one set
    assert [l for l, _ in ab.corpus_runs(["mixed"], True, env={"HL7CORE_SYNTH_DIR": "/x"})] == ["mixed"]
