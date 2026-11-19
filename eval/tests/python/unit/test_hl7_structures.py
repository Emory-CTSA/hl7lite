"""Structure tables generated from an hl7spec YAML directory (REQ-056, ISS-068): known fields, engine rows, the runtime table, the renderer. Runs on the
synthetic spec of hl7spec_mini.py, so edits to the live hl7spec files cannot break it (those are checked by the opt-in test_hl7_spec_live.py)."""
import hashlib, struct, subprocess, sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(ROOT / "tools" / "codegen"))
sys.path.insert(0, str(Path(__file__).resolve().parent))
import gen_routing_tables as G  # noqa: E402
import hl7spec_mini  # noqa: E402


@pytest.fixture(scope="module")
def sdir(tmp_path_factory):
    return hl7spec_mini.make(tmp_path_factory.mktemp("spec"))


def fields(sdir, v):
    return {(s, n): t for s, n, t in G.load(sdir, v)}


@pytest.mark.parametrize("v,key,t", [
    ("v251", ("PID", 7), "TS"), ("v251", ("PV1", 44), "TS"), ("v251", ("PV1", 47), "NM"), ("v251", ("OBX", 2), "ID"),
    ("v23", ("MSH", 7), "TS"), ("v291", ("MSH", 7), "DTM"), ("v251", ("MSH", 12), "VID"), ("v251", ("OBX", 3), "CE"),
    ("v291", ("OBX", 3), "CWE"), ("v291", ("PID", 7), "DTM"), ("v23", ("FT1", 22), "NM"), ("v251", ("FT1", 22), "CP")])
def test_known_fields(sdir, v, key, t):  # frugal: verifies REQ-056
    assert fields(sdir, v)[key] == t


def test_loader_skips_untyped_and_non_numeric_positions(sdir):  # frugal: verifies REQ-056
    assert ("ZZZ", 1) not in fields(sdir, "v291") and G.untyped(sdir, "v291") == [("ZZZ", 1)]
    assert not any(s == "NTE" and n != 1 for s, n in fields(sdir, "v251"))   # seq "1-n" is not a field number


def test_versions_follow_the_directory(sdir):
    assert G.compile_tables(sdir)[0] == ["v23", "v25", "v251", "v26", "v291"]


def test_engine_rows(sdir):  # frugal: verifies REQ-056
    versions, rows = G.compile_tables(sdir)
    d = {k: m for k, m in rows}
    tag = G.tag
    dt, f32 = G.ENGINES.index("dt"), G.ENGINES.index("f32")
    assert d[(tag("PID"), 7, dt, 1)] == 0b00111 and d[(tag("PID"), 7, dt, 0)] == 0b11000   # TS component 1 in 2.3, 2.5, 2.5.1; the whole field in 2.6 and 2.9.1 (DTM)
    assert (tag("PV1"), 47, f32, 0) in d and d[(tag("PV1"), 47, f32, 0)] == 0b11111
    assert not any(t == tag("OBX") and n == 5 for (t, n, _, _), _ in rows)   # typed by OBX.2, never the table


def test_money_is_never_float32(sdir):  # frugal: verifies REQ-056
    for t in ("MO", "CP"):
        assert G.engine_row("ZZZ", 1, t)[2] == G.ENGINES.index("dec")
    f32 = G.ENGINES.index("f32")
    for v in ("v23", "v251", "v291"):
        assert not [1 for s, n, t in G.load(sdir, v) if t in ("MO", "CP") and G.engine_row(s, n, t)[2] == f32]


def test_runtime_table_roundtrip(sdir):
    versions, rows = G.compile_tables(sdir)
    b = G.table_bytes(versions, rows)
    assert b[:5] == b"H7FE1" and hashlib.sha256(b[:-32]).digest() == b[-32:]
    off = 8
    (nv,) = struct.unpack_from("<I", b, off)
    off += 4 + 16 * nv
    (n,) = struct.unpack_from("<I", b, off)
    assert n == len(rows) and len(b) == off + 4 + 12 * n + 32


def test_lock_text_pins_every_file_of_every_version(sdir):
    lines = G.lock_text(sdir, ["v23", "v251", "v291"]).splitlines()
    assert lines[1].startswith("hl7spec ") and len([l for l in lines if l.startswith("v")]) == 9


def test_renderer_runs_on_the_mini_spec(sdir, tmp_path):  # frugal: verifies REQ-055
    out, plans = tmp_path / "t.md", tmp_path / "p.md"
    subprocess.run([sys.executable, str(ROOT / "tools" / "codegen" / "render_field_tables.py"), "--spec", str(sdir), "--version", "v251", "--out", str(out), "--plans-out", str(plans), "--allow-lock-mismatch"],
                   check=True, cwd=ROOT, capture_output=True)
    text = out.read_text()
    assert "| PV1 | 47 | NM | f32 |" in text and "| PID | 7 | TS | dt | 1 |" in text
    p = plans.read_text()   # the plan tables: every version, plans with their state, overrides with reasons, exclusions
    assert "| PV1 | 47 | NM → nm_dec (v23-v291) |" in p and "| PID | 7 | TS → ts_c1 (v23-v251); DTM → dt_whole (v26-v291) |" in p
    assert "unbuilt: pending engine date32" in p and "| nm_f64 |" in p and "money in NM fields" in p and "names are PHI" in p


def test_plans_follow_the_policy_on_the_plain_mini_spec(sdir):  # frugal: verifies REQ-064
    b = G.Builder(sdir, G.load_policy())
    plan = lambda v, s, n: {(a, c): p for a, c, _, _, p in b.fields(v)}[(s, n)]
    assert [plan(v, "PID", 7) for v in ("v23", "v251", "v291")] == ["ts_c1", "ts_c1", "dt_whole"]   # TS is a composite in this mini 2.3
    assert [plan(v, "PV1", 47) for v in ("v23", "v251", "v291")] == ["nm_dec"] * 3                  # money in an NM field: dec, by override (ISS-098)
    assert [plan("v251", "OBX", n) for n in (2, 3, 5)] == ["code_hl7", "none", "none"] and plan("v251", "MSH", 12) == "none"
    assert plan("v251", "FT1", 22) == "cp_dec" and plan("v23", "FT1", 22) == "nm_f32" and plan("v251", "PID", 1) == "si_u16"
