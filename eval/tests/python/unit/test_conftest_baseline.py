"""A bench file run on its own binds the hl7lite baseline (it imports hl7lite outside eval/tests/python/hl7lite)."""
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[4]


# frugal: verifies REQ-074
def test_bench_file_alone_imports_the_hl7lite_baseline():
    env = {k: v for k, v in os.environ.items() if k not in ("HL7LITE_REF", "PYTEST_ADDOPTS")}
    r = subprocess.run([sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", "-m", "bench",
                        "eval/benches/tests/test_bench_ext_python.py", "-k", "forms_matrix and hl7lite"],
                       cwd=ROOT, env=env, capture_output=True, text=True, timeout=300)
    assert r.returncode == 0, r.stdout[-1500:]
    assert "2 passed" in r.stdout, r.stdout[-500:]
