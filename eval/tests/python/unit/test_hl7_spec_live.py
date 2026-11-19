"""Checks against the LIVE hl7spec YAML (REQ-055, REQ-056): the generated tables and reports are current, the lock matches, the spec agrees with the
HAPI-derived YAML. Opt-in, because the hl7spec files are still being fixed and every edit changes the answers; run after you regenerate:

    python3 tools/codegen/gen_routing_tables.py && python3 tools/codegen/render_field_tables.py && python3 tools/codegen/hl7_widths.py && python3 tools/codegen/hl7_conversions.py
    HL7SPEC_CHECK=1 python3 -m pytest -q eval/tests/python/unit/test_hl7_spec_live.py

The generator, the reports and the router tests do not depend on this file: they use the synthetic spec of hl7spec_mini.py."""
import os, re, subprocess, sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(ROOT / "tools" / "codegen"))
import gen_routing_tables as G  # noqa: E402

SDIR = G.find_spec()
LOCK = ROOT / "profiles" / "hl7" / "hl7_spec.lock"
HAPI = ROOT / "profiles" / "hl7" / "hl7_structures"
pytestmark = pytest.mark.skipif(os.environ.get("HL7SPEC_CHECK") != "1" or SDIR is None,
                                reason="opt-in: set HL7SPEC_CHECK=1 (and have the hl7spec YAML: --spec / HL7SPEC_YAML / ~/src/hl7spec/yaml)")


def load_hapi(path):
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
    ("v28", ("OBX", 3), "CWE"), ("v291", ("PID", 7), "DTM"),
    ("v25", ("PID", 7), "TS"), ("v25", ("OBR", 7), "TS"), ("v25", ("PV1", 47), "NM"), ("v25", ("OBX", 2), "ID"),
    ("v23", ("OBX", 9), "NM"), ("v23", ("OBR", 7), "TS"), ("v23", ("PV1", 44), "TS"), ("v26", ("OBX", 9), "NM"), ("v26", ("OBR", 7), "DTM"),
    ("v26", ("PV1", 44), "DTM"), ("v26", ("PV1", 47), "NM"), ("v26", ("MSH", 7), "DTM")])
def test_known_fields_live(v, key, t):  # frugal: verifies REQ-056
    assert fields(v)[key] == t


def test_drift():  # the generated tables came from the hl7spec YAML now on disk
    versions = [v for v in G.VERSION_ORDER if v in G.dirs(SDIR)]
    assert G.lock_text(SDIR, versions) == LOCK.read_text(), "hl7spec YAML changed since generation: rerun the four generators (see the module docstring)"


def test_untyped_fields_stay_within_the_recorded_baseline():  # D12: empty dt in the spec YAML is treated as text
    n = sum(len(G.untyped(SDIR, v)) for v in G.VERSION_ORDER)
    assert n <= 2800, f"{n} fields without a type; the spec YAML got worse"


AGREE_EXCEPT = {   # fields where the engine differs between the spec YAML and the HAPI-derived YAML, each reviewed 2026-10-26
    "v251": set(), "v26": set(),
    "v281": {("AL1", 6), ("RF1", 18), ("RF1", 21), ("RF1", 22),    # HAPI: NULLDT / XON / DTM / XTN; spec: DT / MO / ST / DTM
             # reviewed 2026-11-08 (owner): visible once the type map covers XCN/XPN/XAD dates (ISS-212); spec wins
             ("PV1", 52), ("RF1", 19), ("RF1", 20)},                # HAPI: NULLDT / XCN / ST; spec: XCN / XON / XCN
    "v23": {("FT1", 22), ("RXA", 1), ("RXD", 12), ("RXG", 1),      # HAPI: NM / ID / CQ / ID; spec: CP / NM / NM / NM
            # reviewed 2026-11-08 (owner): HAPI keeps the pre-2.3 CN/AD where the 2.3 spec has XCN/XAD; spec wins
            ("EVN", 5), ("RXE", 13), ("RXE", 14), ("RXO", 14), ("RXO", 15),   # HAPI: CN; spec: XCN
            ("OM1", 28), ("STF", 11), ("IN1", 30)}}                # HAPI: AD / AD / XPN; spec: XAD / XAD / XCN


@pytest.mark.skipif(not (HAPI / "v251.yaml").exists(), reason="HAPI YAML not present")
@pytest.mark.parametrize("v", sorted(AGREE_EXCEPT))
def test_engine_rows_agree_with_the_hapi_derived_yaml(v):
    """Cross-check on common fields: the engine rows differ only in the reviewed set (D12)."""
    h = {(s, n): t for s, n, t in load_hapi(HAPI / f"{v}.yaml")}
    e = lambda s, n, t: (G.engine_row(s, n, t) or (0, 0, 0, 0))[2:]
    assert {k for k, t in fields(v).items() if k in h and e(*k, t) != e(*k, h[k])} == AGREE_EXCEPT[v]


def test_money_is_never_float32_live():  # frugal: verifies REQ-056
    f32 = G.ENGINES.index("f32")
    for v in G.VERSION_ORDER:
        assert not [1 for s, n, t in G.load(SDIR, v) if t in ("MO", "CP") and G.engine_row(s, n, t)[2] == f32]


@pytest.mark.parametrize("tool,doc,extra", [("render_field_tables.py", "FIELD_ENGINES.md", []), ("hl7_widths.py", "WIDTHS.md", []), ("hl7_conversions.py", "CONVERSIONS.md", [])])
def test_generated_doc_is_current(tmp_path, tool, doc, extra):  # frugal: verifies REQ-055
    out = tmp_path / doc
    subprocess.run([sys.executable, str(ROOT / "tools" / "codegen" / tool), "--spec", str(SDIR), "--out", str(out), *extra], check=True, cwd=ROOT, capture_output=True)
    assert out.read_text() == (ROOT / "docs" / doc).read_text(), f"docs/{doc} is stale: rerun tools/codegen/{tool}"
