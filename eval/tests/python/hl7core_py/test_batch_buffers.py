"""Batch.buffers(): every top-level column's (validity, offsets, data) in one call."""
import numpy as np

import hl7core as hc

from ._msgs import fixture_bytes


# frugal: verifies ISS-543
def test_buffers_equal_the_per_column_views(prof):
    s = hc.Session(prof)
    for k in ("vitals", "alarm", "waveform", "adt"):
        s.add(fixture_bytes(f"{k}.hl7"))
    out = s.take()
    seen = set()
    for b in (*out.bed.values(), out.adt_events, out.visit_to_bed):
        raw, bufs = b.raw, b.raw.buffers()
        assert len(bufs) == raw.column_count == len(b._info)
        for c, (d, (val, off, dat)) in enumerate(zip(b._info, bufs)):
            t = d["type"]
            seen.add(t)
            assert (val is None) == (not d["nullable"])
            if val is not None:
                assert np.array_equal(val, raw.validity(c))
            assert (off is None) == (t not in (7, 8, 10, 11))
            if off is not None:
                assert np.array_equal(off, raw.offsets(c))
            if t == 11:
                assert dat is None
            else:
                want = raw.data(c, 0) if t == 10 else raw.data(c)
                assert dat.dtype == want.dtype and np.array_equal(dat, want)
    assert {7, 10} <= seen  # strings and lists were covered


# frugal: verifies ISS-543
def test_buffers_of_an_empty_batch():
    b = hc.new_batch("numeric_sample")
    bufs = b.buffers()
    assert len(bufs) == b.column_count and all(len(t) == 3 for t in bufs)
    assert all(x is None or x.ndim == 1 for t in bufs for x in t)
