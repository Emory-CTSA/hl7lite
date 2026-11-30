"""Free-threaded CPython and the binding's thread rules (ISS-547; docs/HL7CORE_PY.md section 2, Threads). On a free-threaded interpreter (3.14t)
importing hl7core keeps the GIL off; on any build, sessions on separate threads give the sequential rows, a shared Session or
extractor called from two threads at once raises the busy RuntimeError instead of racing, taken batches, Message and Site are
shared-safe, and one ADT store serves sessions on several threads."""
import gc
import os
import re
import subprocess
import sys
import sysconfig
import threading

import pytest

import hl7core as hc
import hl7core_testing as ht

from ._msgs import FIXTURES, ROOT

FREE_THREADED = bool(sysconfig.get_config_var("Py_GIL_DISABLED"))
CORPUS = ROOT / "eval" / "benches" / "corpus"
N_THREADS = 4

_GIL_PROBE = """
import importlib, sys
done = []
for m in sys.argv[1:]:
    try:
        importlib.import_module(m)
        done.append(m)
    except ImportError:
        pass
print(",".join(done))
print(sys._is_gil_enabled())
"""


# frugal: verifies ISS-547  importing hl7core (and every extension module this build has: _store, _testing, _bench) on a
# free-threaded CPython leaves the GIL disabled: each module is built FREE_THREADED (nanobind Py_mod_gil_not_used)
@pytest.mark.skipif(not FREE_THREADED, reason="a GIL build of CPython (the check needs python3.14t)")
def test_import_keeps_the_gil_disabled():
    env = {k: v for k, v in os.environ.items() if k != "PYTHON_GIL"}
    env["PYTHONPATH"] = os.pathsep.join(p for p in sys.path if p)
    mods = ["hl7core", "hl7core.store", "hl7core._testing", "hl7core._bench", "hl7core_testing"]
    p = subprocess.run([sys.executable, "-c", _GIL_PROBE, *mods], capture_output=True, text=True, env=env, timeout=120)
    assert p.returncode == 0, p.stderr[-2000:]
    imported, gil = p.stdout.split()[-2:]
    assert "hl7core" in imported.split(",")
    assert gil == "False", f"the GIL was re-enabled importing {imported}: {p.stderr[-2000:]}"


def _corpus(name, limit=150):
    """the first `limit` messages of a synthetic bench corpus (a prefix of the file; the cut last message dropped)"""
    path = CORPUS / f"{name}.hl7"
    if not path.exists():
        path = FIXTURES / f"{name}.hl7"
        return ht.split_messages(path.read_bytes())[:limit]
    with open(path, "rb") as f:
        head = f.read(1 << 19)
    return ht.split_messages(head)[:-1][:limit]


def _digest(out):
    parts = [(k, repr(b.to_row_dicts())) for k, b in out.bed.items()]
    return parts + [(n, repr(getattr(out, n).to_row_dicts())) for n in ("adt_events", "visit_to_bed", "message_unrouted",
                                                                          "message_error")]


def _run(prof, msgs):
    s = hc.Session(prof)
    s.add_list(msgs[: len(msgs) // 2])
    first = _digest(s.take())
    for i, m in enumerate(msgs[len(msgs) // 2:]):
        s.add(m, i)
    return first, _digest(s.take()), dict(s.report())


def _in_threads(n, fn):
    """fn(i) on n threads started together; -> results, errors"""
    got, errs = [None] * n, []
    gate = threading.Barrier(n)

    def target(i):
        try:
            gate.wait()
            got[i] = fn(i)
        except BaseException as e:  # pragma: no cover - surfaced by the caller
            errs.append(e)

    ts = [threading.Thread(target=target, args=(i,)) for i in range(n)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    return got, errs


# frugal: verifies ISS-547  one Session per thread over one shared Site, the synthetic corpora (lab, vitals, adt, alarm): every
# thread's rows, outcomes and report equal the one-thread run (GIL and free-threaded builds; truly parallel on 3.14t)
def test_sessions_on_threads_match_one_thread(prof):
    streams = [_corpus(n) for n in ("lab", "vitals", "adt", "alarm")]
    assert all(streams)
    want = [_run(prof, m) for m in streams]
    got, errs = _in_threads(2 * N_THREADS, lambda i: _run(prof, streams[i % len(streams)]))
    assert not errs, errs
    for i, g in enumerate(got):
        assert g == want[i % len(streams)], i


# frugal: verifies ISS-547  ParsePlanExtractor.open over one shared Site, one extractor per thread: the same outcomes and batches
def test_site_extractors_on_threads_match_one_thread(prof):
    msgs = _corpus("vitals", 100) + _corpus("adt", 50)
    recs = prof._records()

    def run(_i=0):
        x = hc.ParsePlanExtractor.open(prof)
        names = x.outputs()
        batches = [hc.new_batch(recs.get(n, n)) for n in names]
        outcomes = [x.store_outputs(m, batches, 100 * i) for i, m in enumerate(msgs)]
        rows = {n: hc.session.Records(b, n, recs.get(n, n)).to_row_dicts() for n, b in zip(names, batches)}
        return outcomes, repr(rows), x.report()

    want = run()
    got, errs = _in_threads(N_THREADS, run)
    assert not errs, errs
    assert all(g == want for g in got)


# frugal: verifies ISS-547  a batch stored into on one thread while others take views of it: each store and each view either
# succeeds or raises BufferError (the atomic export count / store claim), never both at once; the rows count every store that ran
def test_batch_store_and_views_on_threads(prof):
    msg = (FIXTURES / "vitals.hl7").read_bytes()
    x = hc.ParsePlanExtractor.open(prof, ["vitals"])
    b = hc.new_batch("numeric_sample")
    x.store_outputs(msg, [b])
    per = b.rows
    stored = [1]

    def run(i):
        refused = 0
        for _ in range(200):
            try:
                if i == 0:
                    x.store_outputs(msg, [b])
                    stored[0] += 1
                else:
                    bufs = b.buffers()
                    assert len(bufs) == b.column_count
                    del bufs
            except BufferError:
                refused += 1
        return refused

    got, errs = _in_threads(N_THREADS, run)
    assert not errs, errs
    gc.collect()
    assert b.exports == 0
    assert b.rows == per * stored[0]


# frugal: verifies ISS-547  sharing one Session between threads is not supported: a call that meets another thread's call on it
# raises RuntimeError ("busy") instead of racing; every add that returned is counted once (never torn state or a crash)
def test_shared_session_concurrent_calls_raise_busy_or_serialize(prof):
    msgs = _corpus("vitals", 60)
    s = hc.Session(prof)
    done = [0] * N_THREADS

    def hammer(i):
        busy = 0
        for m in msgs:
            try:
                s.add(m)
                done[i] += 1
            except RuntimeError as e:
                assert "busy" in str(e)
                busy += 1
        return busy

    got, errs = _in_threads(N_THREADS, hammer)
    assert not errs, errs
    assert s.report()["messages"] == sum(done)
    assert sum(done) + sum(got) == N_THREADS * len(msgs)
    s.take()


# frugal: verifies ISS-547  taken batches are read-only and shared-safe: rows, views and Arrow tables read on several threads at
# once agree, and every view is released at the end
def test_taken_outputs_read_on_threads(prof):
    s = hc.Session(prof)
    s.add_list(_corpus("vitals", 80) + _corpus("adt", 40))
    out = s.take()
    want = _digest(out)
    try:
        import pyarrow as pa
    except ImportError:
        pa = None

    def read(_i):
        d = _digest(out)
        if pa is not None:
            t = out.to_arrow()
            assert {k: v.num_rows for k, v in t.items()}
            del t
        return d

    got, errs = _in_threads(N_THREADS, read)
    assert not errs, errs
    assert all(g == want for g in got)
    gc.collect()
    for b in [*out.bed.values(), out.adt_events, out.visit_to_bed]:
        assert b.raw.exports == 0


# frugal: verifies ISS-547  a Message shared by threads: parse and get are serialized per object (nb::lock_self), so a get sees
# either message whole, never a freed buffer
def test_shared_message_parse_and_get(prof):
    a, b = _corpus("vitals", 2)[0], _corpus("adt", 2)[0]
    want = {hc.Message(a).get(0, 9), hc.Message(b).get(0, 9)}
    msg = hc.Message(a)

    def run(i):
        seen = set()
        for k in range(300):
            if i == 0:
                msg.parse(b if k % 2 else a)
            else:
                seen.add(msg.get(0, 9))
        return seen

    got, errs = _in_threads(N_THREADS, run)
    assert not errs, errs
    assert set().union(*got) <= want


def _renamed(msgs, tag):
    """the store test stream with every patient, visit and merge id made unique to `tag` (feeds share no identity)"""
    return [re.sub(r"(?<![A-Z])([PVQX])(\d+)", lambda m: f"{m.group(1)}{tag}_{m.group(2)}", x) for x in msgs]


@pytest.fixture(scope="module")
def store_mod():
    return pytest.importorskip("hl7core.store", reason="hl7core built without HL7CORE_BUILD_STORE")


def _engines(store_mod):
    return [(cls, n) for cls, n, ok in ((store_mod.DuckDBStore, "duckdb", store_mod.HAS_DUCKDB),
                                        (store_mod.SQLiteStore, "sqlite", store_mod.HAS_SQLITE)) if ok]


def _feed_rows(s, msgs):
    for i, m in enumerate(msgs):
        o = s.add(m, i * 100)
        assert o.error is None, (i, o)
    s.adt_checkpoint()
    out = s.take()
    return {k: b.to_row_dicts() for k, b in {**out.bed, "adt_events": out.adt_events, "visit_to_bed": out.visit_to_bed}.items()}


# frugal: verifies ISS-547  one store object (DuckDB, SQLite) shared by sessions on several threads (one feed each; the first the
# merge-group writer): each feed's rows equal its run alone on a store of its own; the checkpoints are per feed (adt_load on a new
# session restores each one's position); close() is refused while any session is attached and succeeds once all have detached
def test_shared_store_sessions_on_threads(prof, tmp_path, store_mod):
    from . import test_store as ts
    engines = _engines(store_mod)
    if not engines:
        pytest.skip("no store engine in this build")
    streams = [_renamed(ts.MSGS[:150], f"T{i}") for i in range(N_THREADS)]
    for Store, name in engines:
        want = []
        for i, msgs in enumerate(streams):
            st = Store(tmp_path / f"alone{i}.{name}")
            s = hc.Session(prof)
            s.attach_adt_store(st, f"feed{i}", writer=(i == 0))
            want.append(_feed_rows(s, msgs))
            s.attach_adt_store(None)
            st.close()
        shared = Store(tmp_path / f"shared.{name}")
        sessions = [hc.Session(prof) for _ in streams]
        for i, s in enumerate(sessions):
            s.attach_adt_store(shared, f"feed{i}", writer=(i == 0))
        got, errs = _in_threads(N_THREADS, lambda i: _feed_rows(sessions[i], streams[i]))
        assert not errs, (name, errs)
        assert got == want, name
        with pytest.raises(hc.Error, match="attached"):
            shared.close()
        for i, s in enumerate(sessions):
            b = hc.Session(prof)
            b.attach_adt_store(shared, f"feed{i}", writer=False)
            assert b.adt_load() is True
            assert b.adt_position == s.adt_position
            b.attach_adt_store(None)
            s.attach_adt_store(None)
        shared.close()
        assert shared.closed
        del sessions
        gc.collect()


# frugal: verifies ISS-547  attach and close racing on threads: every attach either succeeds (and close is then refused) or
# raises the closed-store Error; the store ends closed once every session has detached
def test_store_attach_and_close_race(prof, tmp_path, store_mod):
    engines = _engines(store_mod)
    if not engines:
        pytest.skip("no store engine in this build")
    Store, name = engines[-1]
    for rep in range(5):
        st = Store(tmp_path / f"race{rep}.{name}")
        sessions = [hc.Session(prof) for _ in range(N_THREADS)]

        def run(i):
            if i == 0:
                try:
                    st.close()
                    return "closed"
                except hc.Error:
                    return "refused"
            try:
                sessions[i].attach_adt_store(st, f"f{i}", writer=False)
                return "attached"
            except hc.Error as e:
                assert "closed" in str(e)
                return "late"

        got, errs = _in_threads(N_THREADS, run)
        assert not errs, errs
        if got[0] == "refused":
            assert "attached" in got[1:]
        for s in sessions:
            s.attach_adt_store(None)
        st.close()
        assert st.closed
