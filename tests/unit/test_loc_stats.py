"""Per-location digit statistics and their join with the spec widths (REQ-063)."""
import pathlib
import subprocess
import sys

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[2]
RUNNER = ROOT / "build/release/bench/runners/hl7core/hl7core_runner"
sys.path.insert(0, str(ROOT / "tools"))
import gen_field_engines as G  # noqa: E402
import hl7_widths as W  # noqa: E402

SECRET = "ZQXSECRETNAME"
MSG = "".join([
    "MSH|^~\\&|A|B|C|D|20240101120000||ADT^A01|1|P|2.5.1\r",
    f"PID|1||123EP^^^X||{SECRET}^M\r",
    "PV1|" + "|".join(["1", "I"] + [""] * 44 + ["-12345.67"]) + "\r",
    "OBX|1|NM|a||1.5E-3~2E5~7E~3||\r",
    "OBX|2|CQ|a||12.25^mg||\r",
    "OBX|3|ST|a||" + SECRET + "||\r",
])


def run(tmp_path):
    f = tmp_path / "m.hl7"
    f.write_text(MSG)
    out = subprocess.run([str(RUNNER), "--digit-stats", "--corpus", str(f)], check=True, capture_output=True, text=True).stdout
    t = {}
    for line in out.splitlines():
        _, cat, name, val = line.split(" ", 3)
        t.setdefault(cat, {})[name] = val
    return out, t


@pytest.mark.skipif(not RUNNER.exists(), reason="hl7core_runner not built")
def test_per_location_keys_and_no_input_text(tmp_path):  # frugal: verifies REQ-063
    out, t = run(tmp_path)
    pv = t["loc_PV1-47"]
    assert (pv["tokens"], pv["longest_token"], pv["max_int_digits"], pv["max_frac_digits"], pv["decimal_tokens"], pv["negative_tokens"]) == ("1", "9", "5", "2", "1", "1")
    nm = t["loc_OBX-5@NM"]
    assert (nm["tokens"], nm["exponent_tokens"], nm["int_tokens"], nm["bad_tokens"]) == ("4", "2", "1", "1")
    cq = t["loc_OBX-5@CQ"]
    assert cq["tokens"] == "2" and cq["max_frac_digits"] == "2" and cq["bad_tokens"] == "1"   # OBX.5 takes the whole field: the units text is a bad token
    assert "loc_OBX-5@ST" not in t and not any(SECRET in line for line in out.splitlines())


@pytest.mark.skipif(not RUNNER.exists(), reason="hl7core_runner not built")
def test_component_one_key(tmp_path):  # frugal: verifies REQ-063
    _, t = run(tmp_path)
    assert t["loc_MSH-7-1"]["tokens"] == "1" and "loc_MSH-7" not in t   # TS: the engine applies to component 1


def test_widths_stats_join(tmp_path):  # frugal: verifies REQ-063
    sdir = G.find_spec()
    if sdir is None:
        pytest.skip("hl7spec YAML not found")
    stats = tmp_path / "s.txt"
    stats.write_text("\n".join([
        "digits read files 1",
        "digits loc_PV1-47 tokens 5", "digits loc_PV1-47 longest_token 20", "digits loc_PV1-47 max_int_digits 7", "digits loc_PV1-47 max_frac_digits 2",
        "digits loc_PV1-47 decimal_tokens 5",
        "digits loc_OBX-5@NM tokens 3", "digits loc_OBX-5@NM longest_token 4", "digits loc_OBX-5@NM int_tokens 3",
        "digits loc_ZZZ-1 tokens 1", ""]))
    out = tmp_path / "o.md"
    subprocess.run([sys.executable, str(ROOT / "tools/hl7_widths.py"), "--spec", str(sdir), "--out", str(tmp_path / "w.md"), "--stats", str(stats), "--stats-out", str(out)], check=True, capture_output=True)
    rows = {r.split("|")[1].strip(): [c.strip() for c in r.split("|")[2:-1]] for r in out.read_text().splitlines() if r.startswith("| ") and not r.startswith("| location")}
    pv = rows["PV1-47"]
    assert pv[2] == "12" and pv[3] == "field len" and "decimal" in pv[8] and pv[1] == "20"   # observed 20 > spec 12
    assert rows["OBX-5@NM"][2] == "16" and "integer" in rows["OBX-5@NM"][8] and "owner approval" in rows["OBX-5@NM"][9]
    assert rows["ZZZ-1"][3] == "not in spec"
    assert "observed longer than the spec limit: 1 (PV1-47)" in out.read_text()
    assert W.spec_limit("PV1-47", {}, {})[0] is None
