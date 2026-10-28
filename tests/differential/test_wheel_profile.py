"""Wheel ships the Emory profile and an installed hl7lite resolves it (ISS-114). Slow: builds a wheel."""
import json
import shutil
import subprocess
import sys
import venv
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


# frugal: verifies REQ-068
@pytest.mark.slow
def test_installed_wheel_finds_profile(tmp_path):
    def run(cmd, **kw):
        r = subprocess.run([str(c) for c in cmd], capture_output=True, text=True, **kw)
        assert r.returncode == 0, "\n".join((r.stdout + r.stderr).splitlines()[-20:])
        return r.stdout

    src = tmp_path / "src"
    for d in ("hl7lite", "io_utils", "emory"):
        shutil.copytree(ROOT / d, src / d, ignore=shutil.ignore_patterns("__pycache__", "*.so"))
    for f in ("pyproject.toml", "setup.py", "MANIFEST.in", "README.md", "LICENSE", "requirements.txt"):
        shutil.copy(ROOT / f, src)
    (src / "profiles/site").mkdir(parents=True)
    shutil.copy(ROOT / "profiles/site/emory.profile.json", src / "profiles/site")
    wheels = tmp_path / "wheels"
    run([sys.executable, "-m", "pip", "wheel", "--no-build-isolation", "--no-deps", "-q", "-w", wheels, src])
    wheel = next(wheels.glob("hl7lite-*.whl"))
    env = tmp_path / "venv"
    venv.create(env, with_pip=True)
    vpy = env / "bin" / "python"
    run([vpy, "-m", "pip", "install", "-q", "--disable-pip-version-check", "--no-deps", wheel])
    import numpy  # no index: numpy/pandas come from the host interpreter via a .pth (as clean_install_test.py)
    site = next((env / "lib").glob("python*/site-packages"))
    (site / "host.pth").write_text(str(Path(numpy.__file__).parent.parent) + "\n")
    out = run([vpy, "-I", "-c",
               "import json,hl7lite.hl7_core_path as p,hl7lite;"
               "print(hl7lite.__file__);print(json.loads(p.profile_json())['name'])"], cwd=tmp_path)
    loc, name = out.strip().splitlines()
    assert "site-packages" in loc and name == json.loads((ROOT / "profiles/site/emory.profile.json").read_text())["name"]
