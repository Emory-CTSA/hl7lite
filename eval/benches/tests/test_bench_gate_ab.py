"""gate_ab.py: Python A/B mode builds pinned, single-thread commands and selects the package per side (ISS-246).

frugal: verifies ISS-246
"""
import os
import sys
from pathlib import Path

from bench_support import run_bench  # noqa: F401  (puts eval/benches/ on sys.path)
import gate_ab  # noqa: E402


def _args(*extra):
    import argparse
    ns = argparse.Namespace(python="--python" in extra, core="3")
    return ns


def test_python_mode_command_and_env(tmp_path):
    a = _args("--python")
    cmd = gate_ab.command(a, tmp_path / "t", ["--task", "full-take", "--group-size", "100"], Path("c.hl7"), Path("o.json"))
    assert cmd[:3] == ["taskset", "-c", "3"] and cmd[3] == sys.executable
    assert cmd[cmd.index("--contestants") + 1] == "hl7core-py"
    assert cmd[cmd.index("--threads") + 1] == "1" and cmd[cmd.index("--budget") + 1] == "0"
    assert cmd[cmd.index("--group-size") + 1] == "100"
    env = gate_ab.run_env(a, tmp_path / "t")
    assert env["PYTHONPATH"].split(os.pathsep)[0] == str(tmp_path / "t" / "python")


def test_runner_mode_unchanged(tmp_path):
    a = _args()
    cmd = gate_ab.command(a, tmp_path / "runner", ["--task", "full-take"], Path("c.hl7"), Path("o.json"))
    assert cmd[:4] == ["taskset", "-c", "3", str(tmp_path / "runner")]
    assert gate_ab.run_env(a, tmp_path / "runner") is None


# frugal: verifies ISS-295
def test_prefix_count_from_rate_clamped():
    assert gate_ab.prefix_count(2000.0, 50000, 2.0) == 4000
    assert gate_ab.prefix_count(1e9, 50, 2.0) == 50  # whole corpus at most
    assert gate_ab.prefix_count(0.1, 50, 2.0) == 1   # at least one


# frugal: verifies ISS-295
def test_write_prefix_first_n_records(tmp_path):
    src = tmp_path / "c.hl7"
    src.write_bytes(b"\r\n\r\n".join(b"MSH|^~\\&|%d\rPID|1" % i for i in range(7)) + b"\n")
    dst = tmp_path / "p.hl7"
    assert gate_ab.count_records(src) == 7
    assert gate_ab.write_prefix(src, 3, dst) == 3 and gate_ab.count_records(dst) == 3
    assert dst.read_bytes().startswith(b"MSH|^~\\&|0\rPID|1\n\nMSH|^~\\&|1")
    assert gate_ab.write_prefix(src, 99, dst) == 7


# frugal: verifies ISS-295
def test_calibrate_grows_probe_until_pass_is_long_enough(tmp_path):
    src = tmp_path / "c.hl7"
    src.write_text("\n\n".join(f"MSH|{i}" for i in range(1000)) + "\n")
    seen = []

    def measure(p):
        seen.append(gate_ab.count_records(p))
        return 100.0  # msgs/s: a pass of n takes n/100 s; stops at n/100 >= 0.25 -> n >= 25

    n = gate_ab.calibrate_prefix(src, 1000, measure, tmp_path, target_s=2.0)
    assert seen == [1, 4, 16, 64] and n == 200


def test_auto_cfg_maps_classes_to_rows():  # frugal: verifies ISS-349
    rowmap = sys.modules["rowmap"]

    def cfg(files, python=False):
        return [n for n, _ in gate_ab.auto_cfg(gate_ab.PY_CFG if python else gate_ab.CFG, python, rowmap.classify(files)[0])]
    assert cfg(["core/parse/extract.cpp"]) == [n for n, _ in gate_ab.CFG]
    assert cfg(["core/src/unknown.cpp"]) == [n for n, _ in gate_ab.CFG]
    assert cfg(["core/parse/session.cpp"]) == ["session g1", "session g100"]
    assert cfg(["cabi/src/c_api.cpp"]) == [] and cfg(["docs/A.md", "eval/perf/gate.py"]) == []
    assert cfg(["core/parse/validate.cpp"]) == []   # frugal: verifies ISS-435  validate and store rows live in eval/perf/gate.py only
    assert cfg(["cabi/src/c_api.cpp"], True) == [n for n, _ in gate_ab.PY_CFG]
    assert cfg(["docs/A.md"], True) == []


def test_row_rate_old_format():  # frugal: verifies ISS-487  old (f1e5bcf-style) rows lack msgs_per_s
    assert gate_ab.row_rate({"msgs_per_s": 500.0, "messages": 1, "seconds": 1}) == 500.0
    assert gate_ab.row_rate({"messages": 1000, "seconds": 2.0, "task": "full-take"}) == 500.0
    logged = []
    assert gate_ab.row_rate({"skipped": True, "skip_reason": "failed"}, log=logged.append) is None
    assert len(logged) == 1


def test_gate_ab_base_sha_form_needs_head_only():  # frugal: verifies ISS-376
    import pytest
    with pytest.raises(SystemExit):
        gate_ab.main(["--base-sha", "abc", "a", "b"])
    with pytest.raises(SystemExit):
        gate_ab.main(["only_one"])


def test_base_side_uses_its_own_tree_harness(tmp_path):  # frugal: verifies ISS-246  base harness and profile come from the base tree
    base = tmp_path / "cmp" / "abc" / "build"
    (tmp_path / "cmp" / "abc" / "src" / "eval/benches").mkdir(parents=True)
    (tmp_path / "cmp" / "abc" / "src" / "eval/benches/run_bench.py").write_text("")
    root = gate_ab.harness_root(base)
    assert root == (tmp_path / "cmp" / "abc" / "src").resolve()
    cmd = gate_ab.command(_args("--python"), tmp_path / "t", ["--task", "full-rows"], Path("c.hl7"), Path("o.json"), root)
    assert cmd[4] == str(root / "eval/benches/run_bench.py")  # its profiles/sites/emory.profile.json is read relative to that file
    assert gate_ab.harness_root(tmp_path / "build" / "release") == gate_ab.ROOT  # no <sha>/src beside it: this checkout


def test_corpus_dir_follows_synth_env(tmp_path, monkeypatch):  # frugal: verifies ISS-246  HL7CORE_SYNTH_DIR selects the set
    import pstat
    monkeypatch.setattr(pstat, "SYNTH", tmp_path)
    assert gate_ab.corpus_path("mixed") == tmp_path / "mixed.hl7"
