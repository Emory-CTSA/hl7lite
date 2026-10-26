"""Structure tables generated from the hl7spec YAML (REQ-056, ISS-068): spot checks, drift, runtime table."""
import hashlib, struct, sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tools"))
import gen_field_engines as G  # noqa: E402

SDIR = G.find_spec()
LOCK = ROOT / "schema" / "hl7_spec.lock"
HAPI = ROOT / "schema" / "hl7_structures"
pytestmark = pytest.mark.skipif(SDIR is None, reason="hl7spec YAML not found (--spec / HL7SPEC_YAML / third_party/hl7spec)")


def load_hapi(path):
    import re
    seg, rows = None, []
    for line in path.read_text().splitlines():
        m = re.match(r"^  ([A-Z][A-Z0-9]{2}):$", line)
        if m:
            seg = m[1]
        m = re.match(r"^    - \{n: (\d+), type: (\w+),", line)
        if m and seg:
            rows.append((seg, int(m[1]), m[2]))
    return rows


def fields(v):
    return {(s, n): t for s, n, t in G.load(SDIR, v)}


@pytest.mark.parametrize("v,key,t", [
    ("v251", ("PID", 7), "TS"), ("v251", ("PV1", 44), "TS"), ("v251", ("PV1", 47), "NM"), ("v251", ("OBX", 2), "ID"),
    ("v23", ("MSH", 7), "TS"), ("v28", ("MSH", 7), "DTM"), ("v251", ("MSH", 12), "VID"), ("v251", ("OBX", 3), "CE"),
    ("v28", ("OBX", 3), "CWE"), ("v291", ("PID", 7), "DTM")])
def test_known_fields(  # frugal: verifies REQ-056
v, key, t):
    assert fields(v)[key] == t


def test_drift():  # the generated tables came from the hl7spec YAML now on disk
    versions = [v for v in G.VERSION_ORDER if v in G.dirs(SDIR)]
    assert G.lock_text(SDIR, versions) == LOCK.read_text(), "hl7spec YAML changed since generation: rerun tools/gen_field_engines.py and render_field_tables.py"


def test_untyped_fields_stay_within_the_recorded_baseline():  # D12: empty dt in the spec YAML is treated as text
    n = sum(len(G.untyped(SDIR, v)) for v in G.VERSION_ORDER)
    assert n <= 2800, f"{n} fields without a type; the spec YAML got worse"


AGREE_EXCEPT = {   # fields where the engine differs between the spec YAML and the HAPI-derived YAML, each reviewed 2026-10-26
    "v251": set(), "v26": set(),
    "v281": {("AL1", 6), ("RF1", 18), ("RF1", 21), ("RF1", 22)},   # HAPI: NULLDT / XON / DTM / XTN; spec: DT / MO / ST / DTM
    "v23": {("FT1", 22), ("RXA", 1), ("RXD", 12), ("RXG", 1)}}     # HAPI: NM / ID / CQ / ID; spec: CP / NM / NM / NM
@pytest.mark.skipif(not (HAPI / "v251.yaml").exists(), reason="HAPI YAML not present")
@pytest.mark.parametrize("v", sorted(AGREE_EXCEPT))
def test_engine_rows_agree_with_the_hapi_derived_yaml(v):
    """Cross-check on common fields: the engine rows differ only in the reviewed set (D12)."""
    h = {(s, n): t for s, n, t in load_hapi(HAPI / f"{v}.yaml")}
    e = lambda s, n, t: (G.engine_row(s, n, t) or (0, 0, 0, 0))[2:]
    assert {k for k, t in fields(v).items() if k in h and e(*k, t) != e(*k, h[k])} == AGREE_EXCEPT[v]


def test_engine_rows():
    versions, rows = G.compile_tables(SDIR)
    d = {k: m for k, m in rows}
    tag = G.tag
    assert (tag("PID"), 7, G.ENGINES.index("dt"), 1) in d or (tag("PID"), 7, G.ENGINES.index("dt"), 0) in d
    assert (tag("PV1"), 47, G.ENGINES.index("f32"), 0) in d
    assert not any(t == tag("OBX") and n == 5 for (t, n, _, _), _ in rows)   # typed by OBX.2, never the table


def test_money_is_never_float32():  # frugal: verifies REQ-056
    for t in ("MO", "CP"):
        assert G.engine_row("ZZZ", 1, t)[2] == G.ENGINES.index("dec")
    f32 = G.ENGINES.index("f32")
    for v in G.VERSION_ORDER:
        assert not [1 for s, n, t in G.load(SDIR, v) if t in ("MO", "CP") and G.engine_row(s, n, t)[2] == f32]


def test_runtime_table_roundtrip():
    versions, rows = G.compile_tables(SDIR)
    b = G.table_bytes(versions, rows)
    assert b[:5] == b"H7FE1" and hashlib.sha256(b[:-32]).digest() == b[-32:]
    off = 8
    (nv,) = struct.unpack_from("<I", b, off)
    off += 4 + 16 * nv
    (n,) = struct.unpack_from("<I", b, off)
    assert n == len(rows) and len(b) == off + 4 + 12 * n + 32


def test_rendered_tables_are_current(tmp_path):  # frugal: verifies REQ-055
    import subprocess
    out = tmp_path / "t.md"
    subprocess.run([sys.executable, str(ROOT / "tools" / "render_field_tables.py"), "--spec", str(SDIR), "--out", str(out)], check=True, cwd=ROOT, capture_output=True)
    assert out.read_text() == (ROOT / "docs" / "FIELD_ENGINES.md").read_text(), "docs/FIELD_ENGINES.md is stale: rerun tools/render_field_tables.py"
