"""Structure tables generated from HAPI (REQ-056, ISS-068): spot checks, drift, runtime table."""
import hashlib, struct, sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tools"))
import gen_field_engines as G  # noqa: E402

SDIR = ROOT / "schema" / "hl7_structures"
pytestmark = pytest.mark.skipif(not (SDIR / "v25.yaml").exists(), reason="structures not generated")


def fields(v):
    return {(s, n): t for s, n, t in G.load(SDIR / f"{v}.yaml")}


@pytest.mark.parametrize("v,key,t", [
    ("v25", ("PID", 7), "TS"), ("v25", ("PV1", 44), "TS"), ("v25", ("PV1", 47), "NM"), ("v25", ("OBX", 2), "ID"),
    ("v23", ("MSH", 7), "TS"), ("v28", ("MSH", 7), "DTM"), ("v25", ("MSH", 12), "VID"), ("v251", ("OBX", 3), "CE"),
    ("v28", ("OBX", 3), "CWE")])
def test_known_fields(  # frugal: verifies REQ-056
v, key, t):
    assert fields(v)[key] == t


def test_drift():
    rec = dict(l.split() for l in (SDIR / "HASHES").read_text().split("\n") if l)
    assert rec
    for v, h in rec.items():
        assert hashlib.sha256((SDIR / f"{v}.yaml").read_bytes()).hexdigest() == h, f"{v} changed without regeneration"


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
        p = SDIR / f"{v}.yaml"
        if p.exists():
            assert not [1 for s, n, t in G.load(p) if t in ("MO", "CP") and G.engine_row(s, n, t)[2] == f32]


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
    subprocess.run([sys.executable, str(ROOT / "tools" / "render_field_tables.py"), "--structures", str(SDIR), "--out", str(out)], check=True, cwd=ROOT, capture_output=True)
    assert out.read_text() == (ROOT / "docs" / "FIELD_ENGINES.md").read_text(), "docs/FIELD_ENGINES.md is stale: rerun tools/render_field_tables.py"
