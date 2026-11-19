"""hl7lite baseline tests: per-version / per-backend expectations (versions.py)."""
import re

import pytest

from tests.python.hl7lite import versions


def _match(rel, pat):
    return rel == pat or rel.startswith(pat + "[") or rel.startswith(pat + "::")


def pytest_collection_modifyitems(config, items):
    v = getattr(config, "_hl7lite_version", "main")
    core = v == "hl7core"
    for it in items:
        if not it.nodeid.startswith("eval/tests/python/hl7lite/"):
            continue
        rel = it.nodeid[len("eval/tests/python/hl7lite/"):]
        for pat, reason in versions.SKIP.get(v, {}).items():
            if _match(rel, pat):
                assert not core or re.search(r"DV-\w+", reason), f"{pat}: hl7core skip must name a divergence row"
                it.add_marker(pytest.mark.skip(reason=f"not applicable to {v}: {reason}"))
        for pat, reason in versions.XFAIL.get(v, {}).items():
            if _match(rel, pat):
                assert not core or re.search(r"DV-\w+", reason), f"{pat}: hl7core xfail must name a divergence row"
                why = f"hl7core differs ({reason})" if core else f"known defect in hl7lite v{v} ({reason})"
                it.add_marker(pytest.mark.xfail(strict=True, reason=why))
        for pat, reason in getattr(versions, "XPASS", {}).get(v, {}).items():  # frugal: ISS-147
            if _match(rel, pat):
                assert re.search(r"DV-\w+", reason), f"{pat}: must name a divergence row"
                it.own_markers[:] = [m for m in it.own_markers if m.name != "xfail"]


# Minimal ORU waveform message (moved from eval/tests/python/conftest.py: only eval/tests/python/hl7lite use these; frugal: implements ISS-249).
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
