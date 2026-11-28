"""hl7core.store and the Session ADT store calls (REQ-084, DES-059; docs/HL7CORE_PY.md 3.7). Skips when this build has no
hl7core._store (CMake option HL7CORE_BUILD_STORE off). A synthetic ADT stream (Emory site; admissions, moves, discharges, A13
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
        _feed(b, pos.source_offset // 100 + 1, len(MSGS))
        rows_b = _rows(b.take())
        assert any(rows_a.values())
        assert rows_b == rows_a
        assert rows_a == rows_plain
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
    assert pos == (True, 1234, f"C{_stamp(125)}P5", _ns(125))
    st = Store(tmp_path / f"pos.{name}")
    s.attach_adt_store(st, "f", writer=True)
    s.adt_checkpoint()
    s.add(_adt("A08", "P5", "EUH-4TN-T405", "V5", 130), source_offset=2000)
    assert s.adt_position.source_offset == 2000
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
