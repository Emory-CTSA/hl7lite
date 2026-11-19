"""Engine parity matrix: generated doc is current, and every claimed cell has existing evidence (ISS-071)."""
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(ROOT / "tools" / "codegen"))
import gen_engine_parity as G  # noqa: E402

SPEC = G.load(ROOT / "tools/codegen/data/engine_parity.yaml")
CORE = "\n".join(p.read_text(errors="replace") for p in (ROOT / "core").rglob("*") if p.suffix in (".hpp", ".cpp", ".h"))
TESTS = "\n".join(p.read_text(errors="replace") for p in (ROOT / "eval/tests/core").glob("*.cpp"))
BENCH = "\n".join((ROOT / "eval/benches/micro" / f).read_text() for f in ("simd_bench.cpp", "floats_bench.cpp", "ints_bench.cpp", "doubles_bench.cpp", "time_bench.cpp", "engines_bench.cpp"))
CELLS = [(r["id"], c) for r in SPEC["rows"] for c in SPEC["columns"]]


# frugal: verifies REQ-058
def test_doc_is_current():
    assert (ROOT / "docs/ENGINE_PARITY.md").read_text() == G.render(SPEC), "run tools/codegen/gen_engine_parity.py"


# frugal: verifies REQ-058
def test_every_cell_present_and_valid():
    for rid, c in CELLS:
        x = SPEC["cells"][rid][c]
        assert x["status"] in G.MARK, (rid, c)
        if x["status"] in ("n.a.", "unverified", "missing", "partial"):
            assert x.get("note"), (rid, c, "needs a note")


# frugal: verifies REQ-058
@pytest.mark.parametrize("rid,col", CELLS)
def test_evidence_exists(rid, col):
    x = SPEC["cells"][rid][col]
    if x["status"] not in ("done", "partial"):
        return
    assert x.get("evidence"), f"{rid}/{col}: {x['status']} without evidence"
    for e in x["evidence"]:
        kind, _, val = e.partition(":")
        if kind == "sym":
            assert re.search(r"\b" + re.escape(val) + r"\b", CORE), f"{rid}/{col}: symbol {val}"
        elif kind == "test":
            assert val in TESTS, f"{rid}/{col}: test {val}"
        elif kind == "bench":
            assert val in BENCH, f"{rid}/{col}: bench {val}"
        else:
            pytest.fail(f"{rid}/{col}: bad evidence {e}")
