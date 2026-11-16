"""tools/pstat.py: derived core and load limit, old rows, best-of parsing; nothing runs at import (ISS-301).

frugal: verifies ISS-301
"""
import importlib.util
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
_spec = importlib.util.spec_from_file_location("pstat", ROOT / "tools/pstat.py")
pstat = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(pstat)  # must not run perf or create temp dirs


def test_core_and_load_limit_derived_from_affinity():
    assert pstat.pin_core({0, 3, 5}) == 5
    assert pstat.load_limit({0, 1, 2, 3}) == 1.0
    assert pstat.load_limit(set(range(16))) == 4.0


def test_rows_have_old_engine_and_nog1_drops_g1():
    names = [n for n, _ in pstat.rows(False)]
    assert {"new g1", "new g100", "old g1", "old g100", "bed g100"} <= set(names)
    assert not [n for n, _ in pstat.rows(True) if n.endswith(" g1")]
    assert all("--new-session" not in a for n, a in pstat.CFG if n.startswith("old"))


def test_parse_perf_and_best_spread():
    text = "# started\n\n1200,,instructions:u,100,100.00,,\n900.5,,cycles:u,100,100.00,,\n"
    assert pstat.parse_perf(text) == {"instructions": 1200.0, "cycles": 900.5}
    assert pstat.best_spread([5.0, 3.0, 4.0]) == (3.0, 2.0)


def test_command_one_run_pinned_single_thread():
    cmd = pstat.command(6, "r", ["--task", "full-take"], "c.hl7", "s", "o.json")
    assert cmd[:3] == ["taskset", "-c", "6"] and cmd[cmd.index("-r") + 1] == "1"
    assert cmd[cmd.index("--threads") + 1] == "1" and cmd[cmd.index("--budget") + 1] == "0"


# frugal: verifies ISS-301
def test_missing_perf_exits_with_one_line(monkeypatch):
    monkeypatch.setenv("PATH", "")
    with pytest.raises(SystemExit) as e:
        pstat.main(["a", "b"])
    assert e.value.code == "pstat: perf not found on PATH"
