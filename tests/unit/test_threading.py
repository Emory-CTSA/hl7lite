"""Thread-safety contract of the hl7core bindings (docs/DESIGN.md: immutable shared data, mutable state per thread).

The bindings never release the GIL (no gil_scoped_release in bindings/python/src/bindings.cpp), so calls into one
process serialize and a threaded Python caller gets no parallel speedup; these tests pin the contract that holds
regardless: each thread owns its Rows/Extractor/Batch, and the shared read-only data (routing tables, profile text)
gives the same result on every thread.
"""
import logging
import pathlib
import re
import threading

import pytest

from hl7lite import hl7_core_path as cp

ROOT = pathlib.Path(__file__).resolve().parents[2]
needs_core = pytest.mark.skipif(cp.hl7core is None, reason="hl7core not importable")
FILES = sorted((ROOT / "tests/fixtures").glob("*.hl7"))
N_THREADS = 8
REPS = 5


def _messages():
    msgs = []
    for p in FILES:
        msgs += cp.split_messages(p.read_text())[:40]
    return msgs


def _digest(result):
    """A hashable summary of CoreRows.extract output that ignores object identity."""
    return [(kind, err, repr(rows), repr(pats)) for kind, err, rows, pats in result]


def _run_threads(work):
    errs, out = [], [None] * N_THREADS

    def target(i):
        try:
            out[i] = work(i)
        except BaseException as e:  # noqa: BLE001 - report any failure from the thread
            errs.append(e)

    ts = [threading.Thread(target=target, args=(i,)) for i in range(N_THREADS)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    assert not errs, errs
    return out


# frugal: verifies REQ-068
@needs_core
def test_one_rows_object_per_thread_matches_sequential():
    logging.disable(logging.CRITICAL)
    try:
        msgs = _messages()
        want = _digest(cp.CoreRows().extract(msgs))
        got = _run_threads(lambda i: [_digest(cp.CoreRows().extract(msgs)) for _ in range(REPS)])
    finally:
        logging.disable(logging.NOTSET)
    assert all(d == want for per in got for d in per)


# frugal: verifies REQ-068
@needs_core
def test_extract_obx_numbers_shared_tables_agree_across_threads():
    msgs = _messages()
    want = [cp.extract_obx_numbers(m) for m in msgs]
    got = _run_threads(lambda i: [[cp.extract_obx_numbers(m) for m in msgs] for _ in range(REPS)])
    assert all(r == want for per in got for r in per)


# frugal: verifies REQ-068
@needs_core
def test_sharing_one_rows_object_is_serialized_by_the_gil_but_state_is_not_threadsafe_by_contract():
    """One CoreRows used from several threads must not crash (the GIL serializes the C calls). Its time stream is per
    object, so interleaved messages from several threads are NOT reproducible; only the crash-freedom and the row
    count per message are asserted. If the bindings ever release the GIL this test must be replaced by a lock."""
    logging.disable(logging.CRITICAL)
    try:
        msgs = _messages()
        shared = cp.CoreRows()
        want_counts = [len(r[2]) for r in cp.CoreRows().extract(msgs)]
        got = _run_threads(lambda i: [[len(r[2]) for r in shared.extract(msgs)] for _ in range(REPS)])
    finally:
        logging.disable(logging.NOTSET)
    assert all(c == want_counts for per in got for c in per)


# frugal: verifies REQ-068
def test_bindings_source_does_not_release_the_gil():
    """Guard for the contract above: a release of the GIL around a call on a shared object needs a locking design first."""
    src = (ROOT / "bindings/python/src/bindings.cpp").read_text()
    assert not re.search(r"gil_scoped_release|call_guard<[^>]*gil_scoped_release|Py_BEGIN_ALLOW_THREADS", src)
