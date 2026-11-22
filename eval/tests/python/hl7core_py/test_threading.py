"""Threading contract of the hl7core bed-centric binding (REQ-033, docs/DESIGN.md; ISS-132): one immutable Site is
shared by every thread, each thread owns its Session. The binding holds the GIL (Q27), so threads serialize; the contract
pinned here is that per-thread Sessions over one shared Site give the sequential result."""
import pathlib
import re
import threading

import hl7core as hc
import hl7core_testing as ht

from ._msgs import FIXTURES, ROOT

N_THREADS = 8
REPS = 5


def _messages():
    msgs = []
    for p in sorted(FIXTURES.glob("*.hl7")):
        msgs += ht.split_messages(p.read_bytes())[:40]
    return msgs


def _digest(out: hc.Outputs):
    parts = [(k, repr(b.to_row_dicts())) for k, b in out.bed.items()]
    return parts + [("adt", repr(out.adt_events.to_row_dicts())), ("p2b", repr(out.patient_to_bed.to_row_dicts()))]


def _run(prof, msgs):
    s = hc.Session(prof)
    for _ in range(REPS):
        s.reset_stream()
        for m in msgs:
            s.add(m)
    return _digest(s.take()), dict(s.report())


# frugal: verifies REQ-033
# frugal: verifies ISS-132
def test_one_session_per_thread_over_a_shared_profile_matches_sequential(prof):
    msgs = _messages()
    want = _run(prof, msgs)
    got, errs = [None] * N_THREADS, []

    def target(i):
        try:
            got[i] = _run(prof, msgs)
        except Exception as e:  # pragma: no cover - surfaced below
            errs.append(e)

    ts = [threading.Thread(target=target, args=(i,)) for i in range(N_THREADS)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    assert not errs
    assert all(g == want for g in got)


# frugal: verifies REQ-033
def test_profile_outlives_and_is_independent_of_sessions():
    p = hc.load_site(ROOT / "profiles" / "sites" / "emory.profile.json")
    sessions = [hc.Session(p) for _ in range(3)]
    del p
    for s in sessions:
        assert s.add((FIXTURES / "vitals.hl7").read_bytes()).rows == 2


# frugal: verifies REQ-033
def test_bed_binding_source_does_not_release_the_gil():
    src = pathlib.Path(ROOT / "bindings/python/src/bindings.cpp").read_text()
    assert not re.search(r"gil_scoped_release|Py_BEGIN_ALLOW_THREADS|call_guard", src)


# frugal: verifies ISS-237
def test_outputs_dropped_on_another_thread_while_the_session_takes(prof):
    """A batch's buffers go back to its session from whichever thread drops it, also after the session is gone."""
    msgs = _messages()
    s = hc.Session(prof)

    def add_all():
        s.reset_stream()
        s.reset_adt_state()   # ISS-476: each pass from no state, so each gives the same patient_to_bed rows
        for m in msgs:
            s.add(m)

    add_all()
    want = _digest(s.take())
    for _ in range(3):
        add_all()
        held = [s.take()]
        t = threading.Thread(target=held.clear)
        t.start()
        add_all()
        got = s.take()
        t.join()
        assert _digest(got) == want
    add_all()
    held = [s.take()]
    del s
    t = threading.Thread(target=held.clear)
    t.start()
    t.join()
