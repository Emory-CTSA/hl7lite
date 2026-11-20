import gc
import pathlib
import subprocess

import numpy as np
import pytest

import hl7core
import hl7core_testing as _testing

fixture_batch = getattr(_testing, "fixture_batch", None)  # old installs predate ISS-182

# a per-test skip, not a module-level one: tests must stay collectable so selection by node id still finds them
pytestmark = pytest.mark.skipif(fixture_batch is None, reason="hl7core._testing absent (built with HL7CORE_BUILD_TESTS; ISS-182)")

ROOT = pathlib.Path(__file__).resolve().parents[4]
BUILD = ROOT / "build" / "core" / "tests"
DIGESTS = {}
for _line in (ROOT / "eval" / "tests" / "core" / "digests.txt").read_text().split("\n"):
    if _line.strip():
        _k, _s, _d = _line.split()
        DIGESTS[(_k, int(_s))] = int(_d, 16)

CASES = sorted(DIGESTS)


def _run(exe, kind, seed, tmp_path):
    path = BUILD / exe
    if not path.exists():
        pytest.skip(f"{path} absent: build the C++ tests in ./build first")
    out = tmp_path / f"{exe}_{kind}_{seed}.jsonl"
    subprocess.run([str(path), kind, str(seed), str(out)], check=True, capture_output=True)
    return out.read_bytes()


# frugal: verifies REQ-035
@pytest.mark.parametrize("kind,seed", CASES)
def test_python_matches_cpp_and_c(kind, seed, tmp_path):
    text = _testing.canonical_text(fixture_batch(kind, seed)).encode("ascii")
    assert _testing.fnv1a64(text) == DIGESTS[(kind, seed)]
    assert text == _run("canon_dump", kind, seed, tmp_path)
    assert text == _run("c_abi_test", kind, seed, tmp_path)


# frugal: verifies REQ-035
# frugal: verifies ISS-182
def test_kinds_and_schema():
    assert hl7core.record_names()[0] == "adt_event"
    assert fixture_batch(0, 1).rows == fixture_batch("adt_event", 1).rows == 64
    assert hl7core.schema_json().lstrip().startswith("{")
    with pytest.raises(ValueError):
        fixture_batch("nope", 1)
    with pytest.raises(ValueError):
        fixture_batch(999, 1)


# frugal: verifies REQ-035
def test_views_zero_copy_readonly():
    b = fixture_batch("numeric_sample", 1)
    seen = 0
    for ci in range(b.column_count):
        d = b.column_info(ci)
        arrays = [b.data(ci), b.offsets(ci), b.validity(ci)]
        for a in arrays:
            assert not a.flags.writeable
            if a.size:  # empty spans (NULL ptr) are fresh empty arrays
                assert not a.flags.owndata
                assert b.exports > 0  # ISS-390: the view's owner holds b (test_views.py)
                with pytest.raises(ValueError):
                    a[0] = 0
        if d["elem_width"]:
            assert b.data(ci).shape == (b.rows,)
            assert np.shares_memory(b.data(ci), b.data(ci))
            seen += 1
    assert seen


# frugal: verifies REQ-035
def test_validity_bits():
    b = fixture_batch("adt_event", 1)
    n = 0
    for ci in range(b.column_count):
        if b.column_info(ci)["nullable"]:
            v = b.validity(ci)
            bits = np.unpackbits(v, bitorder="little")[: b.rows]
            assert bits.tolist() == [(int(v[r // 8]) >> (r % 8)) & 1 for r in range(b.rows)]
            n += 1
    assert n


# frugal: verifies REQ-035
def test_batch_outlives_views():
    b = fixture_batch("waveform_segment", 42)
    expect = _testing.canonical_text(b)
    views = [b.data(ci) for ci in range(b.column_count)] + [b.offsets(ci) for ci in range(b.column_count)]
    snap = [v.tobytes() for v in views]
    del b
    gc.collect()
    assert [v.tobytes() for v in views] == snap
    assert _testing.canonical_text(fixture_batch("waveform_segment", 42)) == expect


# ISS-390 (S2 view lifetime, I7 zero-copy input; plan file name test_views.py, kept here so the impact policy needs no new entry)
MSG = (
    "MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\rPID|1||123||N^M||19800203|F\r"
    "OBX|1|NM|X||72.5|bpm\rOBX|2|ST|X||hello||\r"
)
COLS = [("value", "float32", True), ("obx2", "string", True), ("ex", "extras")]


def _extractor():
    e = hl7core.ParsePlanExtractor()
    e.bind("OBX", 5, 0)
    e.bind("OBX", 2, 1)
    e.set_extras(2)
    return e


def _stored(e):
    b = hl7core.new_batch(COLS)
    e.store_message(b, MSG)
    return b


# frugal: verifies ISS-390
@pytest.mark.parametrize("make", [lambda b: b.data(0), lambda b: b.validity(0), lambda b: b.offsets(1), lambda b: b.data(1)])
def test_store_with_a_live_view_raises_buffer_error(make):
    e = _extractor()
    b = _stored(e)
    assert b.exports == 0
    v = make(b)
    assert b.exports == 1
    with pytest.raises(BufferError, match="1 live views"):
        e.store_message(b, MSG)
    with pytest.raises(BufferError):
        e.store_rows(b, MSG, "OBX")
    del v
    gc.collect()
    assert b.exports == 0
    e.store_message(b, MSG)
    assert b.rows == 2


# frugal: verifies ISS-390
def test_to_arrow_table_counts_as_views():
    pytest.importorskip("pyarrow")
    from hl7core.records import Records
    prof = hl7core.load_site(ROOT / "profiles/sites/emory.profile.json")
    msg = (ROOT / "eval/tests/fixtures/vitals.hl7").read_bytes()
    x = hl7core.ParsePlanExtractor.open(prof, ["vitals"])
    b = hl7core.new_batch("numeric_sample")
    x.store_outputs(msg, [b])
    t = Records(b, "vitals", "numeric_sample").to_arrow()
    assert b.exports > 0 and t.num_rows == b.rows == 2
    with pytest.raises(BufferError):
        x.store_outputs(msg, [b])
    del t
    gc.collect()
    assert b.exports == 0
    x.store_outputs(msg, [b])
    assert b.rows == 4


# frugal: verifies ISS-390
def test_copies_and_empty_views_do_not_count():
    e = _extractor()
    b = _stored(e)
    s, c, empty = b.strings(1), b.data(0).copy(), b.data(2)   # the extras column's top-level data is absent (NULL span)
    assert s == ["NM"] and c.shape == (1,) and empty.size == 0 and not empty.flags.writeable and b.exports == 0
    e.store_message(b, MSG)


# frugal: verifies ISS-390
def test_view_keeps_its_batch_alive():
    b = _stored(_extractor())
    want = b.data(0).tolist()
    v = b.data(0)
    del b
    gc.collect()
    assert v.tolist() == want and not v.flags.writeable


# frugal: verifies ISS-390
@pytest.mark.parametrize("wrap", [bytes, bytearray, memoryview, lambda x: memoryview(b"xx" + x)[2:]])
def test_buffer_inputs_are_accepted(wrap):
    data = MSG.encode()
    e = _extractor()
    b = hl7core.new_batch(COLS)
    e.store_message(b, wrap(data))
    assert b.rows == 1 and b.data(0).tolist() == [72.5]
    s = hl7core.Session(hl7core.load_site(ROOT / "profiles/sites/emory.profile.json"))
    assert s.add(wrap(data)) == s.add(data)
    o = s.add_list([wrap(data), data])
    assert o.kinds[0] == o.kinds[1] and o.errors[0] == o.errors[1]
    with pytest.raises(TypeError):
        s.add(12)


# frugal: verifies ISS-390
def test_bytearray_export_ends_with_the_call():
    ba = bytearray(MSG.encode())
    e = _extractor()
    e.store_message(hl7core.new_batch(COLS), ba)
    ba += b"x"   # resizing would raise BufferError while exported
    assert len(ba) == len(MSG) + 1
