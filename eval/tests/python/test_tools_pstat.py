"""eval/perf/pstat.py: derived core and load limit, old rows, best-of parsing; nothing runs at import (ISS-301).

frugal: verifies ISS-301
"""
import datetime
import importlib.util
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
_spec = importlib.util.spec_from_file_location("pstat", ROOT / "eval/perf/pstat.py")
pstat = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(pstat)  # must not run perf or create temp dirs


def _NO_SMT(cpu):
    return set()


# frugal: verifies ISS-323
def test_core_and_busy_limit_derived_from_affinity():
    assert pstat.pin_core({0, 3, 5}, topo=_NO_SMT) == 5
    for cpus in ({0, 1, 2, 3}, set(range(16)), {7}):
        assert pstat.busy_limit(cpus) == pstat.BUSY_FRACTION * len(cpus)
    q = pstat.Quiet({0, 2, 5}, 5, topo=_NO_SMT)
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
    q = pstat.Quiet({0, 1, 2, 3}, 3, topo=_NO_SMT, max_wait=10.0, sample=_sampler([5.0] * 100, clock, 1.0), clock=clock,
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
    q = pstat.Quiet(cpus, 7, read=lambda: next(reads), topo=_NO_SMT)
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


def test_operation_rows_follow_the_extraction_rows_and_store_is_optional():  # frugal: verifies ISS-435
    names = [n for n, _ in pstat.rows(False)]
    assert names[-5:] == ["parse", "get", "validate", "store", "rules"] and names[:len(pstat.CFG)] == [n for n, _ in pstat.CFG]
    assert [n for n, _ in pstat.rows(True)][-5:] == ["parse", "get", "validate", "store", "rules"]   # nog1 drops only the g1 rows
    assert "store" not in [n for n, _ in pstat.rows(False, store=False)]
    assert [pstat.kind(n) for n in ("new g1", "old g100", "bed g100", "get", "store", "rules")] == ["new", "old", "bed", "get", "store", "rules"]
    assert all(pstat.engine(n) is None for n, _ in pstat.OPS)   # no engine flags on an operation row
    for n, a in pstat.OPS:
        assert pstat.side_args(n, a, {"new": [], "old": ["--old-session"]}) == a


def test_row_corpora_and_runner_flag_read_from_the_binary(tmp_path):  # frugal: verifies ISS-435
    assert pstat.row_corpora("get", ("a", "b")) == pstat.OP_CORPORA == ("hl7-2-large", "mixed")
    assert pstat.row_corpora("bed g100", ["a", "b"]) == ("a", "b")
    (tmp_path / "r").write_bytes(b"\x7fELF--extract-bed--c-store")
    (tmp_path / "o").write_bytes(b"\x7fELF--extract-bed")
    assert pstat.has_flag(tmp_path / "r") and not pstat.has_flag(tmp_path / "o")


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


# frugal: verifies ISS-438
def test_stat_counts_per_message_per_pass_warm_up_included(tmp_path, monkeypatch):
    def fake_run(cmd, **kw):
        Path(cmd[cmd.index("-o") + 1]).write_text("1600,,instructions:u,1,100.00,,\n800,,cycles:u,1,100.00,,\n")
        Path(cmd[cmd.index("--out") + 1]).write_text('[{"messages": 10, "passes": 3}]')   # --min-passes 3: 3 measured + 1 warm-up
    monkeypatch.setattr(pstat.subprocess, "run", fake_run)
    assert pstat.stat(3, "runner", ["--task", "get"], "c.hl7", tmp_path) == (40.0, 20.0)


# frugal: verifies ISS-534
@pytest.mark.parametrize("passes", [1, 3, 9])
def test_stat_per_message_count_does_not_depend_on_the_pass_count(tmp_path, monkeypatch, passes):
    def fake_run(cmd, **kw):   # every pass (warm-up included) costs the same: 100 instructions per message, 50 cycles
        Path(cmd[cmd.index("-o") + 1]).write_text(f"{10 * 100 * (passes + 1)},,instructions:u,1,100.00,,\n{10 * 50 * (passes + 1)},,cycles:u,1,100.00,,\n")
        Path(cmd[cmd.index("--out") + 1]).write_text('[{"messages": 10, "passes": %d}]' % passes)
    monkeypatch.setattr(pstat.subprocess, "run", fake_run)
    assert pstat.stat(3, "runner", ["--task", "full-take"], "c.hl7", tmp_path) == (100.0, 50.0)


# frugal: verifies ISS-534
def test_shift_times_exits_when_a_message_time_keeps_another_shape():
    ok = b"MSH|^~\\&|S|H|R|H|20300101000010-0500||ORU^R01|1|P|2.3\rPID|1|M1\r"
    assert pstat.shift_times(ok, 5).startswith(b"MSH|^~\\&|S|H|R|H|20300101000015-0500|")
    for bad in (b"MSH|^~\\&|S|H|R|H|20300101000010.5-0500||ORU^R01|1|P|2.3\r",   # fractional seconds
                b"MSH|^~\\&|S|H|R|H|20300101000010||ORU^R01|1|P|2.3\r"):         # no offset
        with pytest.raises(SystemExit) as e:
            pstat.shift_times(ok + b"\n\n" + bad, 5)
        assert str(e.value.code).startswith("pstat: shift_times: 1 of 2 messages") and "\n" not in e.value.code


# frugal: verifies ISS-455
def test_stat_uncounted_event_exits_with_one_line(tmp_path, monkeypatch):
    def fake_run(cmd, **kw):
        Path(cmd[cmd.index("-o") + 1]).write_text("<not counted>,,instructions:u,0,0.00,,\n800,,cycles:u,1,100.00,,\n")
        Path(cmd[cmd.index("--out") + 1]).write_text('[{"messages": 10, "passes": 3}]')
    monkeypatch.setattr(pstat.subprocess, "run", fake_run)
    with pytest.raises(SystemExit) as e:
        pstat.stat(3, "runner", ["--task", "get"], "c.hl7", tmp_path)
    assert str(e.value.code).startswith("pstat: perf did not count instructions") and "\n" not in e.value.code


def test_command_one_run_pinned_single_thread():
    cmd = pstat.command(6, "r", ["--task", "full-take"], "c.hl7", "s", "o.json")
    assert cmd[:3] == ["taskset", "-c", "6"] and cmd[cmd.index("-r") + 1] == "1"
    assert cmd[cmd.index("--threads") + 1] == "1" and cmd[cmd.index("--budget") + 1] == "0"
    assert "--no-check" in cmd   # frugal: verifies ISS-388  gate/screen runs skip the runner's untimed checks


# frugal: verifies ISS-301
def test_missing_perf_exits_with_one_line(monkeypatch):
    monkeypatch.setenv("PATH", "")
    with pytest.raises(SystemExit) as e:
        pstat.main(["a", "b"])
    assert e.value.code == "pstat: perf not found on PATH"


# frugal: verifies ISS-378
def test_parse_sibling_lists_and_topology_read(tmp_path):
    assert pstat.parse_cpu_list("6-7\n") == {6, 7}
    assert pstat.parse_cpu_list("6,7") == {6, 7}
    assert pstat.parse_cpu_list("7") == {7}
    assert pstat.parse_cpu_list("0-1,4,6-7") == {0, 1, 4, 6, 7}
    d = tmp_path / "cpu7/topology"
    d.mkdir(parents=True)
    (d / "thread_siblings_list").write_text("6-7\n")
    assert pstat.siblings_of(7, root=tmp_path) == {6}
    assert pstat.siblings_of(3, root=tmp_path) == set()  # no topology file: no SMT info


# frugal: verifies ISS-378
def test_pin_core_prefers_core_with_allowed_siblings():
    pairs = {0: {1}, 1: {0}, 2: {3}, 3: {2}, 4: {5}, 5: {4}, 6: {7}, 7: {6}}
    topo = pairs.get
    assert pstat.pin_core(set(range(8)), topo=topo) == 7
    assert pstat.pin_core({0, 1, 2, 3, 4, 5, 7}, topo=topo) == 5  # 7's sibling 6 is not allowed -> cannot be watched
    assert pstat.pin_core({0, 1, 3}, topo=topo) == 1  # 3's sibling 2 is not allowed, 1's sibling 0 is
    assert pstat.pin_core({1, 3, 6}, topo=topo) == 6  # no core fully watchable: highest allowed
    assert pstat.pin_core({0, 3, 5}, topo=_NO_SMT) == 5  # no SMT info: highest allowed


def _stat(busy):
    """8 CPUs; busy = {cpu: busy jiffies in a 100-jiffy window after a 1000-jiffy idle start} (None: the idle start)."""
    return "".join(f"cpu{c} {(busy or {}).get(c, 0)} 0 0 {1000 + (100 - (busy or {}).get(c, 0) if busy is not None else 0)}"
                   " 0 0 0 0 0 0\n" for c in range(8))


# frugal: verifies ISS-378
def test_busy_sibling_blocks_a_pair_but_other_cpu_below_limit_does_not(capsys):
    cpus = {0, 1, 2, 3, 4, 5, 6, 7}
    topo = {7: {6}}.get
    idle = _stat(None)
    for busy, kept in (({6: 50}, False), ({0: 50}, True)):  # half a CPU: under run_limit (1.0), over the sibling limit (0.25)
        reads = iter([idle, _stat(busy)])
        q = pstat.Quiet(cpus, 7, read=lambda: next(reads), topo=topo)
        assert q.sibs == {6} and q.sib_limit == pstat.busy_limit({6})
        q.begin()
        assert q.end() is kept and q.discarded == (0 if kept else 1)
    assert "SMT sibling cpu 6 busy 0.50" in capsys.readouterr().out


# frugal: verifies ISS-378
def test_busy_sibling_makes_the_pre_pair_wait_name_it_and_no_smt_falls_back():
    clock, log = _Clock(), []
    seen = []

    def sample(others):
        clock.t += 1.0
        seen.append(set(others))
        return 0.9 if others == {6} else 0.0  # sibling busy, the other CPUs quiet

    q = pstat.Quiet({0, 1, 6, 7}, 7, topo={7: {6}}.get, max_wait=3.0, sample=sample, clock=clock,
                    log=lambda *a, **k: log.append(a[0]))
    assert q.wait() is False and q.noisy and {6} in seen
    assert any(m.startswith("SMT sibling cpu [6]: busy 0.9") for m in log)
    seen.clear()
    q = pstat.Quiet({0, 1, 6, 7}, 7, topo=_NO_SMT, max_wait=3.0, sample=sample, clock=clock, log=lambda *a, **k: None)
    assert q.sibs == set() and q.wait() is True and {6} not in seen


# frugal: verifies ISS-519
def test_continuous_feed_shifts_each_copy_by_the_time_span(tmp_path):
    data = (b"MSH|^~\\&|S|H|R|H|20300101000010-0500||ORU^R01|1|P|2.3\rPID|1|M1|M1\rOBR|1||O|C|||20300101000010-0500|20300101000010-0500\r"
            b"OBX|1|NM|C||5|u||N|||F|||20300101000010-0500\n\n"
            b"MSH|^~\\&|S|H|R|H|20300101010039-0400||ORU^R01|2|P|2.3\rPID|1|M2|M2\rOBX|1|NM|C||6|u||N|||F|||20300101010039-0400")
    assert pstat.time_span(data) == 30   # 050010 UTC to 050039 UTC, plus one
    feed = pstat.continuous_feed(data, 3)
    recs = feed.split(b"\n\n")
    assert len(recs) == 6 and recs[0] == data.split(b"\n\n")[0]
    msh = [re.search(rb"MSH\|[^|]*\|[^|]*\|[^|]*\|[^|]*\|[^|]*\|(\d{14})([+-]\d{4})", r).groups() for r in recs]
    assert [m[1] for m in msh] == [b"-0500", b"-0400"] * 3   # the offsets stay
    utc = [pstat._wall(t) - datetime.timedelta(hours=int(o[:3])) for t, o in msh]
    assert all(a < b for a, b in zip(utc, utc[1:]))   # one increasing feed
    assert (utc[2] - utc[0]).total_seconds() == 30 and (utc[4] - utc[0]).total_seconds() == 60   # copy k: k x span
    assert recs[2].count(b"20300101000040-0500") == 4   # MSH-7, OBR-7, OBR-8, OBX-14 all shifted


def test_screen_corpora_add_the_stays_feeds_beside_the_churn_ones(tmp_path, monkeypatch):  # frugal: verifies ISS-566
    msg = b"MSH|^~\\&|A|B|C|D|20250101120000+0000||ORU^R01|1|P|2.5\rPID|1||X\r\n\nMSH|^~\\&|A|B|C|D|20250101120004+0000||ORU^R01|2|P|2.5\r"
    churn, stays = tmp_path / "churn", tmp_path / "stays"   # synthetic
    for d, names in ((churn, ("vitals", "mixed", "waveform")), (stays, ("vitals", "mixed"))):
        d.mkdir()
        for n in names:
            (d / f"{n}.hl7").write_bytes(msg.replace(b"|A|B|", f"|{d.name}|{n}|".encode()))
    monkeypatch.setattr(pstat, "SYNTH", churn)
    monkeypatch.setattr(pstat, "STAYS", stays)
    assert pstat.synth_path("stays-mixed") == stays / "mixed.hl7" and pstat.synth_path("mixed") == churn / "mixed.hl7"
    out = tmp_path / "out"
    out.mkdir()
    corp = pstat.screen_corpora(out)
    assert list(corp) == ["vitals20", "mixed", "waveform", "stays-vitals20", "stays-mixed"]   # churn names unchanged, stays after
    assert corp["mixed"] == churn / "mixed.hl7" and corp["stays-mixed"] == stays / "mixed.hl7"
    for c, src in (("vitals20", churn), ("stays-vitals20", stays)):
        data = corp[c].read_bytes()
        assert corp[c].parent == out and data == pstat.continuous_feed((src / "vitals.hl7").read_bytes(), 20)
        assert data.count(b"MSH|") == 40 and data.count(f"|{src.name}|vitals|".encode()) == 40
    assert all(pstat.row_corpora(n, pstat.EXTRACTION) == pstat.EXTRACTION for n in ("new g1", "new g100", "bed g100"))
    assert "stays-mixed" not in pstat.row_corpora("parse", pstat.EXTRACTION)


# frugal: verifies ISS-519
def test_vitals20_feed_has_no_stale_message(tmp_path):
    hl7core = pytest.importorskip("hl7core")
    spec = importlib.util.spec_from_file_location("gen_synth_corpus", ROOT / "eval/benches/gen_synth_corpus.py")
    gen = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(gen)
    gen.gen_file(tmp_path / "vitals.hl7", "vitals", 1, 200, gen.ChurnWard)
    data = (tmp_path / "vitals.hl7").read_bytes()

    def stale(feed):
        s = hl7core.Session(hl7core.load_site(str(ROOT / "profiles/sites/emory.profile.json")))
        for i, m in enumerate(r for r in feed.split(b"\n\n") if r.strip()):
            s.add(m.strip(b"\r\n"), i)
        return s.report().visit_to_bed["stale"]

    assert stale(pstat.continuous_feed(data, 20)) == 0
    assert stale(b"\n\n".join([data] * 20)) > 0   # the plain replay: every copy after the first is stale
