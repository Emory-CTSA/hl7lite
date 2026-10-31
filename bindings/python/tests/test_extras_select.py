"""Batch.extras_table (ISS-181): bulk selection over the generic Extractor's extras column. The benchmark number / timestamp decode
is tested in test_bench_extras.py (hl7core.bench, ISS-193)."""
import numpy as np  # noqa: F401
import pytest

import hl7core

pytestmark = pytest.mark.skipif(not getattr(hl7core, "HAS_EXTRAS_TABLE", False), reason="installed hl7core predates ISS-181")

HEAD = "MSH|^~\\&|A|B|C|D|20250101120000||ORU^R01|C1|P|2.5\r"


def _store(msg):
    ex = hl7core.Extractor()
    ex.set_extras(0)
    b = hl7core.new_batch([("ex", "extras")])
    ex.store_rows(b, msg, "OBX")
    return b


# frugal: verifies ISS-181
def test_extras_table_pivots_a_segment():
    b = _store(HEAD + "PID|1||123^^^X||N^M\rOBX|1|NM|x||1.5|u\rOBX|2|ST|y\rOBX|3|ST|z||abc||||||t\rOBX|4|ST\r")
    ids, fl, cols = b.extras_table(0, "OBX", (3, 5, 14, 6))
    assert ids.tolist() == [1, 2, 3] and fl.tolist() == [3, 5, 14, 6] and ids.dtype == np.int32
    assert cols == [["x", "y", "z"], ["1.5", "", "abc"], ["", "", ""], ["u", "", ""]]  # OBX 4 has no requested field: no row
    ids, fl, cols = b.extras_table(0, "OBX")
    assert fl.tolist() == sorted(fl.tolist()) and 5 in fl.tolist() and len(cols) == len(fl) and len(cols[0]) == len(ids) == 4  # all fields: every OBX with any entry
    ids, fl, cols = b.extras_table(0, "MSH", (10, 12, 2))
    assert ids.tolist() == [1] and cols == [["C1"], ["2.5"], ["^~\\&"]]
    ids, fl, cols = b.extras_table(0, "ZZZ", (1,))
    assert len(ids) == 0 and cols == [[]]


# frugal: verifies ISS-181
def test_extras_table_row_limit_and_errors():
    ex = hl7core.Extractor()
    ex.set_extras(0)
    b = hl7core.new_batch([("ex", "extras")])
    ex.store_rows(b, HEAD + "OBX|1|NM|x||1\rOBX|2|NM|y||2\r", "OBX")
    assert b.extras_table(0, "OBX", (3,))[2] == [["x", "y"]]
    assert b.extras_table(0, "OBX", (3,), row=0)[2] == [["x"]] and b.extras_table(0, "OBX", (3,), row=1)[2] == [["y"]]
    with pytest.raises(IndexError):
        b.extras_table(0, "OBX", (3,), row=9)
    with pytest.raises(ValueError):
        hl7core.new_batch([("v", "float32")]).extras_table(0, "OBX")
