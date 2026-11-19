"""The width and conversion reports (REQ-056) on the synthetic spec of hl7spec_mini.py. Their currency against the live hl7spec YAML is checked by the opt-in
eval/tests/python/unit/test_hl7_spec_live.py."""
import subprocess, sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(Path(__file__).resolve().parent))
import hl7spec_mini  # noqa: E402


@pytest.fixture(scope="module")
def sdir(tmp_path_factory):
    return hl7spec_mini.make(tmp_path_factory.mktemp("spec"))


def run(tool, sdir, out, *extra):
    subprocess.run([sys.executable, str(ROOT / "tools" / "codegen" / tool), "--spec", str(sdir), "--out", str(out), *extra], check=True, cwd=ROOT, capture_output=True)
    return out.read_text()


def test_widths_report(sdir, tmp_path):  # frugal: verifies REQ-056
    t = run("hl7_widths.py", sdir, tmp_path / "w.md")
    assert "| NM |" in t and "| SI |" in t
    nm = next(l for l in t.splitlines() if l.startswith("| NM |"))
    assert "16" in nm and "1-16" in nm   # 2.9.1 adds a minimum length
    assert "| SI | 4 |" in t


def test_conversions_report(sdir, tmp_path):  # frugal: verifies REQ-056
    t = run("hl7_conversions.py", sdir, tmp_path / "c.md", "--version", "v251")
    row = next(l for l in t.splitlines() if l.startswith("| v251 |"))
    assert row.startswith("| v251 | ")
    assert "| PV1 | 44 | TS |" in t and "timestamp: dt" in t           # time field converted
    assert "| OBX | 2 | ID | 0125 |" in t and "code index u8, 4 values (hl7 table 0125)" in t   # closed table -> code
    assert "| FT1 | 22 | CP |" in t and "composite price: dec" in t   # money in CP
