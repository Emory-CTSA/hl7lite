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
                assert a.base is b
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
