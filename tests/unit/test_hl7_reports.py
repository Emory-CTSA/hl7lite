"""Reports generated from the hl7spec YAML stay current (REQ-056): docs/WIDTHS.md and docs/CONVERSIONS.md."""
import subprocess, sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tools"))
import gen_field_engines as G  # noqa: E402

SDIR = G.find_spec()
pytestmark = pytest.mark.skipif(SDIR is None, reason="hl7spec YAML not found (--spec / HL7SPEC_YAML / third_party/hl7spec)")


@pytest.mark.parametrize("tool,doc", [("hl7_widths.py", "WIDTHS.md"), ("hl7_conversions.py", "CONVERSIONS.md")])
def test_report_is_current(tmp_path, tool, doc):  # frugal: verifies REQ-056
    out = tmp_path / doc
    subprocess.run([sys.executable, str(ROOT / "tools" / tool), "--spec", str(SDIR), "--out", str(out)], check=True, cwd=ROOT, capture_output=True)
    assert out.read_text() == (ROOT / "docs" / doc).read_text(), f"docs/{doc} is stale: rerun tools/{tool}"
