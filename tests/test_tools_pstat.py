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


# frugal: verifies ISS-323
def test_core_and_busy_limit_derived_from_affinity():
    assert pstat.pin_core({0, 3, 5}) == 5
    for cpus in ({0, 1, 2, 3}, set(range(16)), {7}):
        assert pstat.busy_limit(cpus) == pstat.BUSY_FRACTION * len(cpus)
    q = pstat.Quiet({0, 2, 5}, 5)
    assert q.others == {0, 2} and q.limit == pstat.busy_limit({0, 2, 5})


_STAT0 = "cpu  9 9 9 9 9 9 9 9 0 0\ncpu0 100 0 0 900 0 0 0 0 0 0\ncpu1 0 0 0 1000 0 0 0 0 0 0\ncpu2 0 0 0 1000 0 0 0 0 0 0\n"
_STAT1 = "cpu  9 9 9 9 9 9 9 9 0 0\ncpu0 150 0 0 950 0 0 0 0 0 0\ncpu1 60 0 0 1000 20 0 0 20 0 0\ncpu2 0 0 0 1100 0 0 0 0 0 0\n"


# frugal: verifies ISS-323
def test_busy_cpus_from_proc_stat_window():
    a, b = pstat.cpu_jiffies(_STAT0, {0, 1}), pstat.cpu_jiffies(_STAT1, {0, 1})
    assert set(a) == {0, 1}  # cpu2 not allowed, aggregate line skipped
    assert a[0] == (100, 1000)
    # cpu0: 50 busy of 100; cpu1: user 60 + steal 20 busy, iowait 20 idle, of 100
    assert pstat.busy_cpus(a, b) == pytest.approx(0.5 + 0.8)
    reads = iter([_STAT0, _STAT1])
    assert pstat.sample_busy({2}, read=lambda: next(reads), sleep=lambda s: None) == 0.0


class _Clock:
    def __init__(self):
        self.t = 0.0

    def __call__(self):
        return self.t


def _sampler(values, clock, step):
    it = iter(values)

    def sample(others):
        clock.t += step
        return next(it)
    return sample


# frugal: verifies ISS-323
def test_wait_quiet_returns_at_once_when_quiet():
    clock, log = _Clock(), []
    busy, waited, quiet = pstat.wait_quiet({0}, 1.0, sample=_sampler([0.4], clock, 0.25), clock=clock,
                                           log=lambda *a, **k: log.append(a))
    assert (busy, waited, quiet) == (0.4, 0.0, True) and not log


# frugal: verifies ISS-323
def test_wait_quiet_waits_until_quiet_and_prints():
    clock, log = _Clock(), []
    busy, waited, quiet = pstat.wait_quiet({0}, 1.0, sample=_sampler([3.0, 2.0, 0.5], clock, 0.25), clock=clock,
                                           log=lambda *a, **k: log.append(a[0]))
    assert quiet and busy == 0.5 and waited == pytest.approx(0.75)
    assert len(log) == 2 and log[0].startswith("busy 3.0 CPUs > 1.0: waiting") and log[1].startswith("quiet after")


# frugal: verifies ISS-323
def test_wait_quiet_is_bounded_and_row_flagged_noisy():
    clock, log = _Clock(), []
    q = pstat.Quiet({0, 1, 2, 3}, 3, max_wait=10.0, sample=_sampler([5.0] * 100, clock, 1.0), clock=clock,
                    log=lambda *a, **k: log.append(a[0]))
    assert q.wait() is False and clock.t == pytest.approx(10.0)  # samples for max_wait s, then gives up
    assert log[-1].startswith("still busy after") and q.share() == f"{5.0 / 3:.0%} run 0% noisy"
    q.reset()
    assert q.share() == "0% run 0%"


def test_in_run_busy_above_one_cpu_discards_the_pair():  # frugal: verifies ISS-367
    """In-run quiet (ISS-367): /proc/stat before/after each pair; above run_limit (one CPU) the pair is discarded, while the
    pre-pair wait limit (a quarter of the CPUs) would have admitted it."""
    cpus = set(range(8))
    assert pstat.run_limit(cpus) == 1.0 < pstat.busy_limit(cpus) and pstat.run_limit({0, 1}) == pstat.busy_limit({0, 1})
    idle = "".join(f"cpu{c} 0 0 0 1000 0 0 0 0 0 0\n" for c in cpus)
    busy = "".join(f"cpu{c} 25 0 0 1075 0 0 0 0 0 0\n" for c in cpus)   # 25% busy each: 1.75 CPUs on 7 others
    calm = "".join(f"cpu{c} {10 if c == 0 else 0} 0 0 {1090 if c == 0 else 1100} 0 0 0 0 0 0\n" for c in cpus)
    reads = iter([idle, busy, idle, calm])
    q = pstat.Quiet(cpus, 7, read=lambda: next(reads))
    assert 1.75 <= pstat.busy_limit(cpus)   # the pre-pair wait would admit this load (the diagnosis case)
    q.begin()
    assert q.end() is False and q.discarded == 1
    q.begin()
    assert q.end() is True and q.run_worst == pytest.approx(0.1)
    assert q.share() == "0% run 1% 1 discarded"


def test_rows_have_old_engine_and_nog1_drops_g1():
    names = [n for n, _ in pstat.rows(False)]
    assert {"new g1", "new g100", "old g1", "old g100", "bed g100"} <= set(names)
    assert not [n for n, _ in pstat.rows(True) if n.endswith(" g1")]
    assert all("--new-session" not in a and "--old-session" not in a for _, a in pstat.CFG)  # engine flags per runner
    post5a = {"new": [], "old": ["--old-session"]}
    assert all("--old-session" in pstat.side_args(n, a, post5a) for n, a in pstat.CFG if n.startswith("old"))
    assert all("--old-session" not in pstat.side_args(n, a, post5a) for n, a in pstat.CFG if not n.startswith("old"))
    assert not [n for n, _ in pstat.rows(False, old=False) if n.startswith("old")]


def test_engines_read_from_the_runner_binary(tmp_path):
    """The runner ignores unknown flags, so the engine flags come from the binary (step 5 A flip, step 5 B removal)."""
    cases = {b"BedRowBuilder --old-session --new-session": {"new": [], "old": ["--old-session"]},
             b"BedRowBuilder --new-session": {"new": ["--new-session"], "old": []},  # pre-flip runner
             b"--new-session": {"new": [], "old": None}}  # old engine deleted
    for data, want in cases.items():
        (tmp_path / "r").write_bytes(b"\x7fELF.." + data)
        assert pstat.engines(tmp_path / "r") == want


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
