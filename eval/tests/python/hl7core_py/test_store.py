"""hl7core.store and the Session ADT store calls (REQ-084, DES-059; docs/HL7CORE_PY.md 3.7). Skips when this build has no
hl7core_store (the hl7core-store package, staged in the dev tree with the CMake option HL7CORE_BUILD_STORE; ISS-561). A synthetic ADT stream (Emory site; admissions, moves, discharges, A13
cancels, A40/A42 merges, placeholder visits; the stream of eval/tests/store/adt_store_test.cpp)."""
# frugal: verifies REQ-084
import datetime as dt
import gc
import sqlite3
import sys

import pytest

import hl7core as hc

store = pytest.importorskip("hl7core.store", reason="hl7core built without HL7CORE_BUILD_STORE")

ENGINES = [pytest.param(store.DuckDBStore, "duckdb", id="duckdb",
                        marks=pytest.mark.skipif(not store.HAS_DUCKDB, reason="no DuckDB in this hl7store")),
           pytest.param(store.SQLiteStore, "sqlite", id="sqlite",
                        marks=pytest.mark.skipif(not store.HAS_SQLITE, reason="no SQLite in this hl7store"))]


def _stamp(m):
    """yyyymmddhhmm of minute m after 2024-01-02 00:00"""
    return f"202401{2 + m // 1440:02d}{(m // 60) % 24:02d}{m % 60:02d}"


def _adt(ev, pid, bed, visit, m, mrg="", acct=""):
    ts = _stamp(m)
    s = [f"MSH|^~\\&|APP|FAC|R|R|{ts}00-0500||ADT^{ev}|C{ts}{pid}|P|2.6", f"EVN|{ev}|{ts}00-0500",
         f"PID|1||{pid}^^^^MR||DOE^JANE||19800101|F" + "|" * 10 + acct]
    if mrg:
        s.append(f"MRG|{mrg}")
    if bed or visit:
        s.append(f"PV1|1|I|{bed}" + "|" * 16 + visit)
    return "\r".join(s)


def _stream():
    """300 messages over 30 patients, about 35 h of message time"""
    b4 = lambda i: f"EUH-4TN-T4{10 + i}"  # noqa: E731
    b5 = lambda i: f"EUH-5TS-T5{10 + i}"  # noqa: E731
    v = []
    for k in range(300):
        p, m = k // 10, k * 7
        P, V, Q = f"P{p}", f"V{p}", f"Q{p}"
        r = k % 10
        if r == 0:
            v.append(_adt("A01", P, b4(p % 12), V, m, "", f"AC{p}"))
        elif r == 1:
            v.append(_adt("A08", P, b4(p % 12), V, m, "", f"AC{p}"))
        elif r == 2:
            v.append(_adt("A02", P, b4((p + 5) % 12), V, m))
        elif r == 3:
            v.append(_adt("A40", P, "", "", m, f"X{p}^^^^MR") if p % 3 == 0 else _adt("A08", P, b4((p + 5) % 12), V, m))
        elif r == 4:
            v.append(_adt("A03", P, "", V, m) if p % 4 == 1 else _adt("A08", P, b4((p + 5) % 12), V, m))
        elif r == 5:
            v.append(_adt("A13", P, b4((p + 5) % 12), V, m) if p % 4 == 1 else _adt("A08", P, b4((p + 5) % 12), V, m))
        elif r == 6:
            v.append(_adt("A03", P, "", V, m) if p % 5 == 2 else _adt("A08", P, b4((p + 5) % 12), V, m))
        elif r == 7:
            v.append(_adt("A01", Q, b5(p % 6), "", m))
        elif r == 8:
            v.append(_adt("A42", P, b4((p + 5) % 12), V + "b", m, f"{P}^^^^MR||||{V}") if p % 6 == 0
                     else _adt("A08", Q, b5(p % 6), "", m))
        else:
            v.append(_adt("A03", Q, "", "", m) if p % 7 == 3 else _adt("A08", Q, b5(p % 6), "", m))
    return v


MSGS = _stream()


def _rows(out):
    """every output of a take() as row dicts, by output"""
    bs = {**out.bed, "adt_events": out.adt_events, "visit_to_bed": out.visit_to_bed,
          "message_unrouted": out.message_unrouted, "message_error": out.message_error}
    return {k: b.to_row_dicts() for k, b in bs.items()}


def _feed(s, lo, hi):
    for i in range(lo, hi):
        o = s.add(MSGS[i], i * 100)
        assert o.error is None, (i, o)


def _ns(stamp_min):
    t = dt.datetime.strptime(_stamp(stamp_min), "%Y%m%d%H%M").replace(tzinfo=dt.timezone(dt.timedelta(hours=-5)))
    return int(t.timestamp()) * 10**9


# frugal: verifies REQ-084  restart: checkpoint at message k, close the store, a new process-like Session on a newly opened store
# loads it and is fed the rest: the same rows as an uninterrupted run (and as a run with no store at all)
@pytest.mark.parametrize("Store,name", ENGINES)
def test_restart_round_trip(prof, tmp_path, Store, name):
    path = tmp_path / f"adt.{name}"
    plain = hc.Session(prof)
    for k in (1, 97, 180, 299):
        _feed(plain, 0, k)
        plain.take()
        _feed(plain, k, len(MSGS))
        rows_plain = _rows(plain.take())
        plain.reset_adt_state()

        st = Store(path)
        a = hc.Session(prof)
        a.attach_adt_store(st, f"feed-{k}", writer=True)
        _feed(a, 0, k)
        a.adt_checkpoint()
        a.take()
        _feed(a, k, len(MSGS))
        rows_a = _rows(a.take())
        del a, st  # the "process" ends: the store file is closed
        gc.collect()

        st2 = Store(path)
        b = hc.Session(prof)
        b.attach_adt_store(st2, f"feed-{k}", writer=True)
        assert b.adt_load() is True
        pos = b.adt_position
        assert pos.committed and pos.source_offset == (k - 1) * 100
        assert pos.seq == k  # the store's closed stays were rolled back to it (a's rows after k are written again)
        _feed(b, pos.source_offset // 100 + 1, len(MSGS))
        rows_b = _rows(b.take())
        assert any(rows_a.values())
        assert rows_b == rows_a
        # owner 2026-11-29: an A13 reopens a stay only through a store, so the visit_to_bed rows may differ from the run with
        # none (a reopened stay's later closing row carries its original start); every other output is the same
        assert {n: r for n, r in rows_a.items() if n != "visit_to_bed"} == {n: r for n, r in rows_plain.items() if n != "visit_to_bed"}
        del b, st2
        gc.collect()


def _fold_stream():
    """ISS-551: vitals of sender APP every 10 min across the 2024-11-03 fall-back fold of America/New_York (the Emory zone;
    offset-less MSH-7; a late message teaches a delay, then the clock walks back from 01:55 EDT to 01:00 EST: a fold step, sticky),
    and sender APP3 with no MSH-7 (rule 5 from the content) whose first message is resent at once with the same MSH-10"""
    def at(h, m):
        return f"20241103{h:02d}{m:02d}00"

    def oru(app, msh7, cid, obr7, obx):
        s = [f"MSH|^~\\&|{app}|FAC|R|R|{msh7}||ORU^R01|{cid}|P|2.6", "PID|1||MRN7^^^^MR||DOE^JANE||19800101|F",
             "PV1|1|I|EUH-4TN-T434||||||||||||||||VPV1",
             f"OBR|1||X|182777000^monitoring of patient^SCT|||{obr7}" + "|" * 14 + "DEV_1"]
        s += [f"OBX|1|NM|147842^MDC_ECG_HEART_RATE^MDC||72|bpm||||||||{t}" for t in obx]
        return "\r".join(s)

    def a(h, m, p=""):
        return oru("APP", at(h, m), f"A{h:02d}{m:02d}{p}", at(h, m), [at(h, m + 3)])

    c1 = oru("APP3", "", "C1", at(1, 50), [at(1, 58), at(1, 59), at(1, 0), at(1, 1)])
    v = [a(0, 20), a(0, 30), a(0, 40), a(0, 30, "L"), a(0, 50)] + [a(1, m) for m in range(0, 60, 10)] + [a(1, 55), c1, c1]
    v += [a(1, m, "S") for m in range(0, 40, 10)] + [oru("APP3", "", "C2", at(1, 10), [at(1, 10), at(1, 12)]), a(2, 0)]
    return v


# frugal: verifies ISS-551
# frugal: verifies REQ-084  restart inside a DST fold: the checkpoint carries the fold stream (per sender history, the message begun
# last), so a Session restored at any message of a stream across the fall-back fold, on a newly opened store, stores the rows of an
# uninterrupted run (fold times included); no new Python API
@pytest.mark.parametrize("Store,name", ENGINES)
def test_restart_round_trip_across_dst_fold(prof, tmp_path, Store, name):
    msgs = _fold_stream()
    path = tmp_path / f"fold.{name}"
    plain = hc.Session(prof)
    for i, m in enumerate(msgs):
        assert plain.add(m, i).error is None
    whole = _rows(plain.take())
    assert any(whole.values())
    for k in range(len(msgs) + 1):
        st = Store(path)
        a = hc.Session(prof)
        a.attach_adt_store(st, f"fold-{k}", writer=True)
        for i in range(k):
            assert a.add(msgs[i], i).error is None
        a.adt_checkpoint()
        del a, st  # the "process" ends
        gc.collect()
        st2 = Store(path)
        b = hc.Session(prof)
        b.attach_adt_store(st2, f"fold-{k}", writer=True)
        assert b.adt_load() is True
        assert b.adt_position.seq == k
        for i in range(k, len(msgs)):
            assert b.add(msgs[i], i).error is None
        rows_b = _rows(b.take())
        plain = hc.Session(prof)  # the uninterrupted run's rows after k
        for i, m in enumerate(msgs):
            assert plain.add(m, i).error is None
            if i == k - 1:
                plain.take()
        assert rows_b == _rows(plain.take()), k
        del b, st2
        gc.collect()


# frugal: verifies REQ-084  closed stays live in the store (owner 2026-11-29): an A13 within the window reopens the stay through the
# store, in either role (its later closing row carries A01's start); with no store, or past the window (Session(...,
# adt_closed_window_ns=)), it starts a new stay; the window must be a non-negative int
@pytest.mark.parametrize("Store,name", ENGINES)
def test_a13_reopens_through_the_store_and_the_window_option(prof, tmp_path, Store, name):
    bed = "EUH-4TN-T410"
    msgs = [_adt("A01", "P1", bed, "V1", 0), _adt("A03", "P1", "", "V1", 60), _adt("A13", "P1", bed, "V1", 120),
            _adt("A03", "P1", "", "V1", 180)]
    st = Store(tmp_path / f"a13.{name}")

    def last_start(feed=None, writer=False, **kw):
        s = hc.Session(prof, **kw)
        if feed is not None:
            s.attach_adt_store(st, feed, writer=writer)
        for m in msgs:
            assert s.add(m).error is None
        v = s.take().visit_to_bed.to_row_dicts()
        assert len(v) == 4
        if feed is not None:
            s.attach_adt_store(None)
        return v[3]["start_time_ns"]

    assert last_start("a") == _ns(0)                # a reader: reopened, A01's start
    assert last_start("w", writer=True) == _ns(0)   # a writer too
    assert last_start() == _ns(120)                 # no store: the A13's start (before ISS-496)
    hour = 3600 * 10**9
    assert last_start("b", adt_closed_window_ns=hour) == _ns(0)          # the A13 1 h after the A03: at the bound
    assert last_start("c", adt_closed_window_ns=hour // 2) == _ns(120)   # 30 min: past it
    for bad in (-1, 1.5, True, "1", 2**63):
        with pytest.raises(ValueError, match="adt_closed_window_ns"):
            hc.Session(prof, adt_closed_window_ns=bad)


# frugal: verifies ISS-552  the merge-group cap with a real store: a writer with adt_max_groups=1 evicts the older group the store
# holds ({M6: M5}) and reloads it when a message names M5 (the row carries M6), counted in adt_state.evictions / reloads; over the
# merge stream too, every output equals the uncapped writer's
@pytest.mark.parametrize("Store,name", ENGINES)
def test_merge_group_cap_evicts_and_reloads(prof, tmp_path, Store, name):
    head = [_adt("A01", "M5", "EUH-4TN-T401", "W5", 0), _adt("A40", "M6", "", "", 1, "M5^^^^MR"), _adt("A03", "M6", "", "W5", 2),
            _adt("A40", "N2", "", "", 3, "N1^^^^MR"), _adt("A08", "N2", "", "", 4)]

    def run(cap):
        st = Store(tmp_path / f"cap{cap}.{name}")
        s = hc.Session(prof, adt_max_groups=cap)
        s.attach_adt_store(st, "feed", writer=True)
        for m in head:
            assert s.add(m).error is None
        g = s.report()["adt_state"]
        assert (g["evictions"], g["reloads"]) == ((1, 0) if cap else (0, 0))
        assert s.add(_adt("A01", "M5", "EUH-4TN-T402", "W7", 5)).error is None
        assert s.report()["adt_state"]["reloads"] == (1 if cap else 0)
        assert s.take().visit_to_bed.to_row_dicts()[-1]["patient_id"] == "M6"
        for m in _stream():
            assert s.add(m).error is None
        out, g = _rows(s.take()), s.report()["adt_state"]
        s.attach_adt_store(None)
        del st
        gc.collect()
        return out, g

    rows0, g0 = run(0)
    rows1, g1 = run(1)
    assert rows1 == rows0
    assert g0["evictions"] == 0 and g1["evictions"] > 1


# frugal: verifies ISS-552
# frugal: verifies REQ-084  restart with adt_max_groups: the writer process ends after merges past its checkpoint; a new Session on the
# reopened store (as the run left it) loads, which rolls the writer's group changes after the checkpoint back, and is fed the rest:
# a message naming ZQ1 before the re-fed merge {ZQ2: ZQ1}, and ZA (its group {ZB: ZA} evicted, later joined into ZC), give the rows
# of the uninterrupted run
@pytest.mark.parametrize("Store,name", ENGINES)
def test_capped_restart_from_the_store_as_the_run_left_it(prof, tmp_path, Store, name):
    msgs = [_adt("A40", "ZB", "", "", 0, "ZA^^^^MR"), _adt("A40", "Q9", "", "", 10, "Q8^^^^MR"), _adt("A08", "Q9", "", "", 20),
            _adt("A01", "ZQ1", "EUH-4TN-T410", "ZV1", 30), _adt("A08", "ZA", "", "", 40), _adt("A40", "ZQ2", "", "", 50, "ZQ1^^^^MR"),
            _adt("A40", "ZC", "", "", 60, "ZB^^^^MR"), _adt("A08", "ZA", "", "", 70), _adt("A02", "ZQ1", "EUH-4TN-T411", "ZV1", 80)]
    k = 3
    path = tmp_path / f"caprestart.{name}"
    st = Store(path)
    a = hc.Session(prof, adt_max_groups=1)
    a.attach_adt_store(st, "feed", writer=True)
    for i in range(k):
        assert a.add(msgs[i], i).error is None
    a.adt_checkpoint()
    assert a.report()["adt_state"]["evictions"] >= 1
    a.take()
    for i in range(k, len(msgs)):
        assert a.add(msgs[i], i).error is None
    rows_a = _rows(a.take())
    assert rows_a["visit_to_bed"][0]["patient_id"] == "ZQ1"  # admitted before its merge
    del a, st  # the "process" ends after the merges past the checkpoint: they stay in the store
    gc.collect()
    st2 = Store(path)
    b = hc.Session(prof, adt_max_groups=1)
    b.attach_adt_store(st2, "feed", writer=True)
    assert b.adt_load() is True
    assert b.adt_position.seq == k
    for i in range(k, len(msgs)):
        assert b.add(msgs[i], i).error is None
    assert _rows(b.take()) == rows_a
    del b, st2
    gc.collect()


# frugal: verifies REQ-084  a writer and a reader Session sharing one store: the reader resolves an alias the writer merged
@pytest.mark.parametrize("Store,name", ENGINES)
def test_writer_and_reader_share_a_store(prof, tmp_path, Store, name):
    st = Store(tmp_path / f"shared.{name}")
    w, r = hc.Session(prof), hc.Session(prof)
    w.attach_adt_store(st, "feed-w", writer=True)
    r.attach_adt_store(st, "feed-r")  # a reader by default
    assert w.add(_adt("A01", "P1", "EUH-4TN-T401", "V1", 0)).error is None
    assert w.add(_adt("A40", "P1", "", "", 1, "X1^^^^MR")).error is None  # X1 merged into P1 (sent after the commit)
    assert r.add(_adt("A01", "X1", "EUH-5TS-T501", "XV1", 2)).error is None  # unknown to r: looked up, the writer's group
    v2b = r.take().visit_to_bed.to_row_dicts()
    assert [x["patient_id"] for x in v2b] == ["P1"]
    r.adt_checkpoint()
    r2 = hc.Session(prof)
    r2.attach_adt_store(st, "feed-r")
    assert r2.adt_load()
    assert r2.add(_adt("A08", "X1", "EUH-5TS-T501", "XV1", 3)).error is None  # same stay: no new visit_to_bed start row
    assert r2.take().visit_to_bed.rows == 0


# frugal: verifies REQ-084  adt_position: none before a message; the last committed message's source_offset, MSH-10 and MSH-7;
# the checkpoint's after adt_load; no store needed to read it
@pytest.mark.parametrize("Store,name", ENGINES)
def test_adt_position(prof, tmp_path, Store, name):
    s = hc.Session(prof)
    assert s.adt_position == hc.AdtPosition(False, None, "", None)
    m = _adt("A01", "P5", "EUH-4TN-T405", "V5", 125)
    s.add(m, source_offset=1234)
    pos = s.adt_position
    assert isinstance(pos, hc.AdtPosition)
    assert pos == (True, 1234, f"C{_stamp(125)}P5", _ns(125), 1)   # seq 1: the first committed message
    st = Store(tmp_path / f"pos.{name}")
    s.attach_adt_store(st, "f", writer=True)
    s.adt_checkpoint()
    s.add(_adt("A08", "P5", "EUH-4TN-T405", "V5", 130), source_offset=2000)
    assert s.adt_position.source_offset == 2000
    assert s.adt_position.seq == 2
    t = hc.Session(prof)
    t.attach_adt_store(st, "f")
    assert t.adt_load()
    assert t.adt_position == pos
    t.attach_adt_store(st, "nothing-saved")
    assert t.adt_load() is False
    assert t.adt_position == pos  # state unchanged


# frugal: verifies REQ-084  detach: store None; then no checkpoint or load (Error), messages go on without the store, and the
# store keeps the checkpoint made before
@pytest.mark.parametrize("Store,name", ENGINES)
def test_detach(prof, tmp_path, Store, name):
    st = Store(tmp_path / f"detach.{name}")
    s = hc.Session(prof)
    s.attach_adt_store(st, "f", writer=True, checkpoint_every=2)
    _feed(s, 0, 4)  # checkpoints after messages 1 and 3
    s.attach_adt_store(None)
    with pytest.raises(hc.Error, match="no ADT store attached"):
        s.adt_checkpoint()
    with pytest.raises(hc.Error, match="no ADT store attached"):
        s.adt_load()
    _feed(s, 4, 10)
    t = hc.Session(prof)
    t.attach_adt_store(st, "f")
    assert t.adt_load()
    assert t.adt_position.source_offset == 300
    s.attach_adt_store(None)  # detaching twice is fine
    with pytest.raises(ValueError, match="checkpoint_every"):
        s.attach_adt_store(st, "f", checkpoint_every=0)
    with pytest.raises(TypeError, match="feed"):
        s.attach_adt_store(st)
    with pytest.raises(TypeError, match="ADT store expected"):
        s.attach_adt_store(object(), "f")


# frugal: verifies REQ-084  store errors -> StoreError with the message state the C ABI documents: a writer's merge send fails
# after the commit (committed, rows kept); a reader's lookup fails before the message (rolled back: no rows, report unchanged;
# add_list gives the index); a failed checkpoint (committed None); a checkpoint the library rejects (code -1); an open failure
@pytest.mark.skipif(not store.HAS_SQLITE, reason="no SQLite in this hl7store")
def test_store_errors(prof, tmp_path):
    path = tmp_path / "broken.sqlite"
    st = store.SQLiteStore(path, busy_timeout_ms=100)
    w, r = hc.Session(prof), hc.Session(prof)
    w.attach_adt_store(st, "w", writer=True)
    r.attach_adt_store(st, "r")
    assert w.add(_adt("A01", "P1", "EUH-4TN-T401", "V1", 0)).error is None
    w.adt_checkpoint()
    w.take()
    assert r.add(_adt("A01", "R1", "EUH-5TS-T500", "RV1", 0)).error is None  # looked up (not found): r knows R1 now
    r.take()
    db = sqlite3.connect(path)
    db.execute("DROP TABLE adt_group_name")
    db.commit()

    with pytest.raises(hc.StoreError) as e:
        w.add(_adt("A40", "P1", "", "", 1, "X1^^^^MR"))
    assert e.value.committed is True and e.value.code == 8 and e.value.index is None
    assert e.value.detail.startswith("put_merge: ") and "adt_group_name" in e.value.detail
    assert "committed" in str(e.value)
    assert w.take().adt_events.rows == 1  # the A40 is stored
    assert w.adt_position.control_id == f"C{_stamp(1)}P1"

    before = r.report().messages
    with pytest.raises(hc.StoreError) as e:
        r.add(_adt("A01", "Y1", "EUH-5TS-T501", "YV1", 2))
    assert e.value.committed is False and e.value.code == 8 and e.value.detail.startswith("find_group: ")
    assert "rolled back" in str(e.value)
    assert r.report().messages == before
    assert r.take().adt_events.rows == 0
    with pytest.raises(hc.StoreError) as e:
        r.add_list([_adt("A08", "R1", "EUH-5TS-T500", "RV1", 3), _adt("A01", "Z1", "EUH-5TS-T502", "ZV1", 4)])
    assert e.value.index == 1 and e.value.committed is False and e.value.code is None
    assert r.take().adt_events.rows == 1  # message 0 stays added

    db.execute("DROP TABLE adt_placement")
    db.commit()
    with pytest.raises(hc.StoreError) as e:
        w.adt_checkpoint()
    assert e.value.committed is None and e.value.code == 8 and e.value.detail.startswith("save_end: ")
    assert isinstance(e.value, hc.Error)

    good = store.SQLiteStore(tmp_path / "good.sqlite")
    s = hc.Session(prof)
    s.attach_adt_store(good, "f", writer=True)
    s.add(MSGS[0])
    s.adt_checkpoint()
    g = sqlite3.connect(tmp_path / "good.sqlite")
    g.execute("UPDATE adt_meta SET format_version = 99")
    g.commit()
    s.add(MSGS[1], source_offset=5)
    with pytest.raises(hc.StoreError) as e:
        s.adt_load()
    assert e.value.code == -1 and e.value.committed is None
    assert s.adt_position.source_offset == 5  # another format_version: the state unchanged

    with pytest.raises(hc.StoreError) as e:
        store.SQLiteStore(tmp_path)  # a directory
    assert e.value.detail.startswith("open_sqlite: ") and e.value.code == 8
    db.close()
    g.close()


# frugal: verifies REQ-084  the store stays alive while a Session uses it: the Session holds a reference until it detaches or goes
@pytest.mark.parametrize("Store,name", ENGINES)
def test_store_stays_alive_while_attached(prof, tmp_path, Store, name):
    path = tmp_path / f"alive.{name}"
    st = Store(path)
    assert repr(st) == f"{type(st).__name__}({str(path)!r})" and st.path == str(path)
    n = sys.getrefcount(st)
    s = hc.Session(prof)
    s.attach_adt_store(st, "f", writer=True)
    assert sys.getrefcount(st) > n
    s.attach_adt_store(None)
    assert sys.getrefcount(st) == n
    s.attach_adt_store(st, "f", writer=True)
    del st
    gc.collect()
    _feed(s, 0, 50)  # merges and checkpoints through the store nobody else references
    s.adt_checkpoint()
    pos = s.adt_position
    del s
    gc.collect()  # now the store is gone and its file closed: it opens again
    t = hc.Session(prof)
    t.attach_adt_store(Store(path), "f")
    assert t.adt_load() and t.adt_position == pos


# frugal: verifies REQ-084  Store.close(): refused (hl7core.Error) while a Session has the store attached, by any number of
# sessions; then closes the file (it opens again); idempotent; a closed store refuses attach; `with` closes at the end of the block
@pytest.mark.parametrize("Store,name", ENGINES)
def test_close_and_with(prof, tmp_path, Store, name):
    path = tmp_path / f"close.{name}"
    st = Store(path)
    assert st.closed is False
    a, b = hc.Session(prof), hc.Session(prof)
    a.attach_adt_store(st, "a", writer=True)
    b.attach_adt_store(st, "b")
    b.attach_adt_store(st, "b2")  # re-attaching the same store counts once
    _feed(a, 0, 10)
    a.adt_checkpoint()
    with pytest.raises(hc.Error, match="attached to 2 session"):
        st.close()
    a.attach_adt_store(None)
    with pytest.raises(hc.Error, match="attached to 1 session"):
        st.close()
    del b  # a Session that goes detaches too
    gc.collect()
    st.close()
    assert st.closed is True
    st.close()  # idempotent
    with pytest.raises(hc.Error, match="closed"):
        a.attach_adt_store(st, "a")
    assert a.adt_position.committed  # the refused attach left the session as it was
    with pytest.raises(hc.Error, match="no ADT store attached"):
        a.adt_checkpoint()
    with pytest.raises(hc.Error, match="closed"):
        with st:
            pass

    with Store(path) as st2:  # the file was closed: it opens again, with the checkpoint
        assert st2.closed is False
        t = hc.Session(prof)
        t.attach_adt_store(st2, "a")
        assert t.adt_load() and t.adt_position.source_offset == 900
        t.attach_adt_store(None)
    assert st2.closed is True

    with pytest.raises(hc.Error, match="attached to 1 session"):
        with Store(path) as st3:
            t.attach_adt_store(st3, "a")
    t.attach_adt_store(None)
    st3.close()
    assert st3.closed


# frugal: verifies REQ-084  a store error that stops add_list carries .outcomes (messages 0..index-1): a writer whose merge sends
# fail (committed: go on at index+1) and a reader whose lookup fails (rolled back: go on at index, here without the store) both
# resume to the rows and outcomes of an uninterrupted run
@pytest.mark.skipif(not store.HAS_SQLITE, reason="no SQLite in this hl7store")
def test_add_list_store_error_outcomes_resume(prof, tmp_path):
    offs = [i * 100 for i in range(len(MSGS))]
    plain = hc.Session(prof)
    full = plain.add_list(MSGS, offs)
    rows_plain = _rows(plain.take())

    path = tmp_path / "resume.sqlite"
    st = store.SQLiteStore(path, busy_timeout_ms=100)
    db = sqlite3.connect(path)
    db.execute("DROP TABLE adt_group_name")  # every merge send fails after its commit
    db.commit()
    w = hc.Session(prof)
    w.attach_adt_store(st, "w", writer=True)
    i, got, failed = 0, {}, []
    while i < len(MSGS):
        try:
            o = w.add_list(MSGS[i:], offs[i:])
            n = len(o.kinds)
        except hc.StoreError as e:
            assert e.committed is True and e.code is None and e.detail.startswith("put_merge: ")
            o, n = e.outcomes, e.index
            assert isinstance(o, hc.session.Outcomes) and len(o.kinds) == n and o.warnings.shape == (n, 5)
            failed.append(i + n)
        for j in range(n):
            got[i + j] = o.outcome(j)
        i += n + (1 if i + n < len(MSGS) else 0)  # committed: go on after the failed message
    assert len(failed) >= 5
    assert all(got[j] == full.outcome(j) for j in got) and len(got) == len(MSGS) - len(failed)
    # the writer has a store, so its A13s reopen through it (owner 2026-11-29): its visit_to_bed rows may differ from the run with
    # none; every other output is the same
    rows_w = _rows(w.take())
    assert {n: x for n, x in rows_w.items() if n != "visit_to_bed"} == {n: x for n, x in rows_plain.items() if n != "visit_to_bed"}

    r = hc.Session(prof)
    head = r.add_list(MSGS[:5], offs[:5])  # P0 known before the store comes
    r.attach_adt_store(st, "r")  # a reader: an ID it does not know (Q0, message 7) is looked up, and the lookup fails
    with pytest.raises(hc.StoreError) as e:
        r.add_list(MSGS[5:], offs[5:])
    k = 5 + e.value.index
    assert e.value.committed is False and k == 7 and e.value.detail.startswith("find_group: ")
    mid = e.value.outcomes
    assert len(mid.kinds) == 2
    r.attach_adt_store(None)  # rolled back: go on at the failed message, here without the store
    rest = r.add_list(MSGS[k:], offs[k:])
    seq = [o.outcome(j) for o in (head, mid, rest) for j in range(len(o.kinds))]
    assert seq == [full.outcome(j) for j in range(len(MSGS))]
    assert _rows(r.take()) == rows_plain
    db.close()
