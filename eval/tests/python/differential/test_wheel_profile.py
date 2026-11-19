"""The hl7core binding wheel builds, installs in a clean venv and loads the Emory profile (ISS-140, REQ-068).
The wheel packages no profile (load_profile takes a path), so profiles/sites/emory.profile.json is passed in.
Slow: builds the wheel (bindings/python, scikit-build-core). Replaces the deleted hl7lite wheel test (B4)."""
import json
import subprocess
import sys
import venv
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[4]
EMORY = ROOT / "profiles" / "sites" / "emory.profile.json"


# frugal: verifies REQ-068
@pytest.mark.slow
def test_installed_wheel_loads_emory_profile(tmp_path):
    def run(cmd, **kw):
        r = subprocess.run([str(c) for c in cmd], capture_output=True, text=True, **kw)
        assert r.returncode == 0, "\n".join((r.stdout + r.stderr).splitlines()[-20:])
        return r.stdout

    wheels = tmp_path / "wheels"
    # build dir overridden so the repo's bindings/python/build tree is untouched
    run([sys.executable, "-m", "pip", "wheel", "--no-build-isolation", "--no-deps", "-q", "-w", wheels,
         ROOT / "bindings/python", "-C", f"build-dir={tmp_path / 'build'}"])
    wheel = next(wheels.glob("hl7core-*.whl"))
    env = tmp_path / "venv"
    venv.create(env, with_pip=True)
    vpy = env / "bin" / "python"
    run([vpy, "-m", "pip", "install", "-q", "--disable-pip-version-check", "--no-deps", wheel])
    import numpy  # no index: numpy comes from the host interpreter via a .pth
    site = next((env / "lib").glob("python*/site-packages"))
    (site / "host.pth").write_text(str(Path(numpy.__file__).parent.parent) + "\n")
    out = run([vpy, "-I", "-c",
               "import hl7core as hc,sys;p=hc.load_profile(sys.argv[1]);print(hc.__file__);print(p.name)", EMORY],
              cwd=tmp_path)
    loc, name = out.strip().splitlines()
    assert "site-packages" in loc and name == json.loads(EMORY.read_text())["name"]
