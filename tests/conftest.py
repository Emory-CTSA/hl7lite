"""Shared pytest fixtures for all test domains."""
import os
import subprocess
import sys
from pathlib import Path

import pytest

_ROOT = Path(__file__).resolve().parent.parent
_HL7LITE_DIR = Path(__file__).resolve().parent / "hl7lite"
_REFS = ("0.1.0", "0.1.5", "0.2.0")


def pytest_addoption(parser):
    g = parser.getgroup("hl7lite")
    g.addoption("--hl7lite-ref", default=None, help="hl7lite backend for tests/hl7lite: 0.1.0|0.1.5|0.2.0|PATH "
                "(env HL7LITE_REF; default 0.2.0)")
    g.addoption("--backend", default="hl7lite", choices=("hl7lite", "hl7core"), help="backend for tests/hl7lite (hl7core: tests/hl7core_py/compat.py; run tests/hl7lite on its own)")


def _covers_hl7lite_dir(config):
    args = [a.split("::")[0] for a in config.args] or [str(config.rootpath / t) for t in config.getini("testpaths")]
    return any(Path(a).resolve().is_relative_to(_HL7LITE_DIR) or _HL7LITE_DIR.is_relative_to(Path(a).resolve()) for a in args)


def pytest_configure(config):
    if config.getoption("--backend") == "hl7core":
        # tests/hl7lite import hl7lite / io_utils / emory by name: bind those names to tests/hl7core_py/compat.py (B6, R19).
        from tests.hl7core_py import compat
        compat.install(_ROOT / "profiles" / "site" / "emory.profile.json")
        config._hl7lite_version = "hl7core"
        return
    ref = config.getoption("--hl7lite-ref") or os.environ.get("HL7LITE_REF")
    if not ref:
        if not _covers_hl7lite_dir(config):
            config._hl7lite_version = "none"  # nothing under tests/hl7lite runs: no baseline is bound
            return
        ref = "0.2.0"
    if ref in _REFS:
        r = subprocess.run([str(_ROOT / "tools" / "hl7lite_ref.sh"), ref], cwd=_ROOT, capture_output=True, text=True)
        if r.returncode:
            raise pytest.UsageError(f"hl7lite ref {ref} unavailable: {r.stderr.strip()[-300:]}")
        path = r.stdout.strip().splitlines()[-1]
        version = ref
    else:
        path, version = str(Path(ref).resolve()), "path"
    assert "hl7lite" not in sys.modules, "hl7lite imported before backend selection"
    if path:
        sys.path.insert(0, path)
        os.environ["PYTHONPATH"] = path + os.pathsep + os.environ.get("PYTHONPATH", "")
        import importlib  # pytest re-prepends rootdir later: bind every baseline package from the ref now
        for name in ("hl7lite", "io_utils", "emory"):
            m = importlib.import_module(name)
            assert Path(m.__file__).resolve().is_relative_to(Path(path).resolve()), (m.__file__, path)
    config._hl7lite_version = version


# Minimal ORU waveform message.
# OBR.4 = "69121^MDC_OBS_WAVE_CTS^MDC" → dispatches to HL7WaveformData.
# PV1.3 = "EUH-4TN-T434": dash-separated string handled by _extract_bed_id_str
#   (extract_bed_id supports list lengths 1,2,4,5,9,11 or a plain string; 3-part
#    caret-separated is NOT a supported form, so we use the string variant).
ORU_WAVEFORM_MSG = "\n".join([
    "MSH|^~\\&|CAPSULE|EUHM|RECEIVER|HOSPITAL|20230615120000-0400||ORU^R01|CTRL001|P|2.3|||NE|NE",
    "PID|1|PAT001|PAT001||DOE^JOHN||19800101|M",
    "PV1|1|I|EUH-4TN-T434",
    "OBR|1||OBS001|69121^MDC_OBS_WAVE_CTS^MDC|||20230615120000-0400|20230615120100-0400|||EUH-4TN-T434||||||||||||EUHM",
    "OBX|1|NM|MDC_ECG_LEAD_I^MDC_ECG_LEAD_I^Local||100|mV||N|||F|||20230615120000-0400",
    "OBX|2|NM|MDC_ECG_LEAD_II^MDC_ECG_LEAD_II^Local||90|mV||N|||F|||20230615120001-0400",
]) + "\n"

# Minimal ADT admit message.
ADT_MSG = "\n".join([
    "MSH|^~\\&|ADT|EUHM|RECEIVER|HOSPITAL|20230615090000-0400||ADT^A01|ADT001|P|2.3",
    "EVN|A01|20230615090000-0400",
    "PID|1|PAT001|PAT001||DOE^JOHN||19800101|M",
    "PV1|1|I|EUH-4TN-T434",
]) + "\n"


@pytest.fixture
def oru_waveform_msg():
    return ORU_WAVEFORM_MSG


@pytest.fixture
def adt_msg():
    return ADT_MSG


@pytest.fixture
def oru_file(tmp_path):
    f = tmp_path / "sample.hl7"
    f.write_text(ORU_WAVEFORM_MSG)
    return str(f)


_deselected = []


def pytest_deselected(items):
    _deselected.extend(items)


# frugal: REQ-042
def pytest_sessionfinish(session, exitstatus):
    # Naming only slow tests while 'not slow' is the default leaves nothing to run; that is not a failure.
    if exitstatus == pytest.ExitCode.NO_TESTS_COLLECTED and _deselected:
        session.exitstatus = pytest.ExitCode.OK


def pytest_collection_modifyitems(items):
    """The two hl7core runs on the 'tricky' stream take > 10 s (the runner has its own minimum timed work)."""
    for it in items:
        if it.nodeid.startswith("tests/test_bench_conformance.py::test_canonical_messages_bytes_and_positions[tricky-hl7core-"):
            it.add_marker(pytest.mark.slow)
