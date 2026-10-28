"""ISS-123: the vectorized time path (hl7_time_fast) gives hl7_time's results on every input (REQ-020)."""
import random
import time
from datetime import datetime, timedelta, timezone

import numpy as np
import pytest

pytest.importorskip("hl7lite.hl7_time_fast", reason="not applicable to this hl7lite ref (no hl7_time_fast)")
from hl7lite import hl7_time_fast
from hl7lite.hl7_datatypes import parse_time
from hl7lite.hl7_time import NS, TimeStream, ZoneRules, parse_legacy
from hl7lite.hl7_time_fast import parse_batch_ns

ZONES = ["America/New_York", "Australia/Sydney", "Australia/Lord_Howe"]
START = datetime(2023, 12, 1)  # ~400 days: both 2024 transitions of every zone, and New York's 2024-11 fold
DAYS = 400

pytestmark = pytest.mark.skipif(hl7_time_fast._scan is None, reason="parse_time_tz extension not built")


def _fmt(d):
    return d.strftime("%Y%m%d%H%M%S")


def _sweep(step_minutes):
    return [_fmt(START + timedelta(minutes=m)) for m in range(0, DAYS * 1440, step_minutes)]


def _around_transitions(rules, seconds=2 * 3600):
    """Every second of local time within +/- 2 h of each transition in the sweep range."""
    out, a = [], int((START - datetime(1970, 1, 1)).total_seconds())
    prev = None
    for h in range(DAYS * 24 + 1):
        o = datetime.fromtimestamp(a + h * 3600, rules.tz).utcoffset()
        if prev is not None and o != prev:
            mid = datetime(1970, 1, 1) + timedelta(seconds=a + h * 3600) + o
            out += [_fmt(mid + timedelta(seconds=s)) for s in range(-seconds, seconds)]
        prev = o
    return out


def _oracle(strs, rules):
    return np.array([parse_legacy(t, rules)[0] for t in strs], dtype=np.int64)


def _outcome(f):
    try:
        return f()
    except Exception as e:  # noqa: BLE001 - the parity is on the exception type and text too
        return (type(e), str(e))


EXPLICIT = ["20240310023000-0500", "20240310023000+0000", "20240310023000-0000", "20240715120000+0530",
            "20240715120000+0545", "20240715120000-0359", "20240715120000-0401", "20240715120000-0459",
            "20240715120000-0501", "20240715120000-0358", "20240715120000+0359", "20240715120000+9999",
            "20240715120000.5-0400", "20240715120000.-0400", "20240715120000.123456789+1030",
            "20241103013000-0400", "20241103013000-0500", "20241103011500-0500", "20240407023000+1000",
            "20240715120000junk-0400", "202407151200001-0400", "00000101000000+0000", "21000101000000+0000",
            "22620101000000+0000", "99991231235959+1400"]
OFFSETLESS = ["20240715120000", "20240715120000.1", "20240715120000.123456789", "20240715120000.",
              "20240715120000abc", "20240715120000-040", "20240229235960", "20240229235961", "20230231120000",
              "20240310020000", "20240310025959.5", "20241103010000", "20241103015959.999", "20241006021500",
              "20240407014500", "00010101000000", "00000101000000", "99991231235959", "18000101000000",
              "22630101000000", "20240101000000é"]
BAD = ["2024", "202407", "20240715", "2024071512", "202407151200", "2024071512000", "", "2024110301300x",
       "20241303120000", "20240015120000", "20240732120000", "20240700120000", "20240715240000", "20240715126000",
       "20240715120062", "20240715120000.1234567890", "20240715120000.12a", "20240715120000.1x-0400",
       "20240715120000+04x0", "20240715120000-04:0", "２０２４０７１５１２"
       "００００", None, 20240715120000, b"20240715120000", 1.5]
RULES = [ZoneRules(z) for z in ZONES] + [ZoneRules(), ZoneRules("UTC"), ZoneRules(fixed_offset_minutes=-300),
                                          ZoneRules(fixed_offset_minutes=345)]


# frugal: verifies REQ-020
@pytest.mark.parametrize("rules", RULES, ids=lambda r: r.zone or str(r.tz))
def test_every_form_matches_parse_legacy(rules):
    for t in EXPLICIT + OFFSETLESS + BAD:  # one at a time: values and errors alike
        assert _outcome(lambda: list(parse_batch_ns([t], rules))) == _outcome(lambda: list(_oracle([t], rules))), t
    ok = [t for t in EXPLICIT + OFFSETLESS if not isinstance(_outcome(lambda: _oracle([t], rules)), tuple)]
    mixed = ok * 3
    random.Random(7).shuffle(mixed)
    assert (parse_batch_ns(mixed, rules) == _oracle(mixed, rules)).all()
    assert _outcome(lambda: parse_batch_ns(ok + ["20240715"] + ok, rules)) == _outcome(
        lambda: _oracle(ok + ["20240715"] + ok, rules))
    assert (parse_batch_ns(np.array(ok), rules) == _oracle(ok, rules)).all()  # np.str_ elements


def _sweep_parity(step_minutes):
    for z in ZONES:
        rules = ZoneRules(z)
        strs = _sweep(step_minutes) + _around_transitions(rules)
        strs += [s + ".25" for s in strs[::97]]
        assert (parse_batch_ns(strs, rules) == _oracle(strs, rules)).all(), z
        off = [s + o for s, o in zip(strs[::5], ["-0500", "+1100", "+1030", "-0359", "+0000"] * len(strs))]
        assert (parse_batch_ns(off, rules) == _oracle(off, rules)).all(), z


# frugal: verifies REQ-020
def test_sweep_matches_parse_legacy():
    """Every 17th minute for 400 days and every second within 2 h of each transition, three zones."""
    _sweep_parity(17)


# frugal: verifies REQ-020
@pytest.mark.slow
def test_dense_sweep_matches_parse_legacy():
    """Every minute for 400 days and every second within 2 h of each transition, three zones."""
    _sweep_parity(1)


def _stream_inputs(rules, rng):
    """Walk-backs through each fold, gap times, explicit instants in the windows, bad input and plain times."""
    out = []
    for t in _around_transitions(rules)[::60]:  # 2 h around each transition, per minute
        out.append(t)
    fold = _around_transitions(rules)[::120]
    for _ in range(3):
        seq = list(fold)
        rng.shuffle(seq)
        out += seq[: len(seq) // 2] + sorted(seq) + seq[len(seq) // 2:]
    for z in ["-0500", "-0400", "+1100", "+1000", "+1030"]:
        out += [t + z for t in fold[::7]]
    out += ["20240715120000", "20240715120000-0400", "2024110301300x", "20240715", None]
    out += [t + ".5" for t in fold[::11]]
    return out


# frugal: verifies REQ-020
@pytest.mark.parametrize("rules", RULES, ids=lambda r: r.zone or str(r.tz))
def test_stream_batch_matches_sequential_parse(rules):
    rng = random.Random(11)
    items = _stream_inputs(ZoneRules("America/New_York") if not rules.has_folds else rules, rng)
    for trial in range(4):
        seq = list(items)
        if trial:
            rng.shuffle(seq)
        good = [t for t in seq if not isinstance(_outcome(lambda: parse_legacy(t, rules)), tuple)]
        a, b = TimeStream(rules), TimeStream(rules)
        want = [a.parse(t) for t in good]
        got = []
        for i in range(0, len(good), 37):  # several batches through one stream
            got += b.parse_batch(good[i:i + 37]).tolist()
        assert got == want and b.snapshot() == a.snapshot()
        c, d = TimeStream(rules), TimeStream(rules)  # a bad element: raised at the same place, same state
        ref = _outcome(lambda: [c.parse(t) for t in seq])
        res = _outcome(lambda: d.parse_batch(seq).tolist())
        assert res == ref and d.snapshot() == c.snapshot()


# frugal: verifies REQ-020
def test_parse_time_list_uses_the_fast_path_with_the_same_values():
    strs = _sweep(631)
    assert (parse_time(strs, as_epoch_ns=True) == _oracle(strs, ZoneRules("America/New_York"))).all()
    assert parse_time(strs[:3]).dtype == np.dtype("datetime64[ns]")
    assert parse_time([], as_epoch_ns=True).tolist() == []


def _ordinary(n):
    rng = random.Random(1)
    base = datetime(2024, 1, 1, tzinfo=timezone.utc).timestamp()
    return [datetime.fromtimestamp(base + rng.randrange(366 * 86400), timezone.utc).strftime("%Y%m%d%H%M%S")
            for _ in range(n)]


# frugal: verifies REQ-020
@pytest.mark.slow
def test_throughput_offsetless():
    """Opt-in (-m slow): 200k ordinary offset-less timestamps, fast path >= 4x the scalar path (prints both rates)."""
    rules = ZoneRules("America/New_York")
    strs = _ordinary(200_000)
    parse_batch_ns(strs[:1000], rules)  # table chunks for the year
    t = time.perf_counter()
    fast = parse_batch_ns(strs, rules)
    tf = time.perf_counter() - t
    t = time.perf_counter()
    slow = _oracle(strs, rules)
    ts = time.perf_counter() - t
    assert (fast == slow).all()
    print(f"\noffset-less: fast {len(strs) / tf:,.0f}/s, scalar {len(strs) / ts:,.0f}/s, {ts / tf:.1f}x")
    off = [s + "-0500" for s in strs]
    t = time.perf_counter()
    parse_batch_ns(off, rules)
    print(f"explicit offset: fast {len(off) / (time.perf_counter() - t):,.0f}/s")
    assert ts / tf >= 4
