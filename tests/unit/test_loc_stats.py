"""Per-location digit statistics and their join with the spec widths (REQ-063)."""
import pathlib
import subprocess
import sys

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[2]
RUNNER = ROOT / "build/release/bench/runners/hl7core/hl7core_runner"
sys.path.insert(0, str(ROOT / "tools"))
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import gen_field_engines as G  # noqa: E402
import hl7_widths as W  # noqa: E402
import hl7spec_mini  # noqa: E402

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


def stats_of(tmp_path, text):
    f = tmp_path / "v.hl7"
    f.write_text(text)
    out = subprocess.run([str(RUNNER), "--digit-stats", "--corpus", str(f)], check=True, capture_output=True, text=True).stdout
    t = {}
    for line in out.splitlines():
        _, cat, name, val = line.split(" ", 3)
        t.setdefault(cat, {})[name] = val
    return t


@pytest.mark.skipif(not RUNNER.exists(), reason="hl7core_runner not built")
@pytest.mark.parametrize("ver,loc,absent", [("2.3", "PID-7", "PID-7-1"), ("2.5", "PID-7-1", "PID-7"), ("2.5.1", "PID-7-1", "PID-7"), ("2.6", "PID-7", "PID-7-1")])
def test_each_version_has_its_own_location_keys(tmp_path, ver, loc, absent):  # frugal: verifies REQ-063
    t = stats_of(tmp_path, f"MSH|^~\\&|A|B|C|D|20240101||ADT^A01|1|P|{ver}\rPID|1||x||N||19800101\rOBX|1|NM|a||5|\r")
    assert t["loc_" + loc]["tokens"] == "1" and "loc_" + absent not in t   # 2.3 TS is a plain string; 2.5/2.5.1 TS.1; 2.6 DTM
    assert t["loc_OBX-5@NM"]["tokens"] == "1" and t["read"]["undecoded_obx"] == "0"


@pytest.mark.skipif(not RUNNER.exists(), reason="hl7core_runner not built")
def test_plan_entries_with_subcomponents_and_undecoded_obx(tmp_path):  # frugal: verifies REQ-063
    t = stats_of(tmp_path, "MSH|^~\\&|A|B|C|D|20240101||ORU^R01|1|P|2.5.1\rPV1|1|I|||||ZQX^N^^^^^^^^^^^^^^^^^^20240101&x\rOBX|1|ST|a||text|\rOBX|2|NM|a||2|\r")
    assert not any("ZQX" in k for k in t)   # numbers only
    assert any(k.startswith("loc_PV1-7-") for k in t)   # nested dates of the XCN plan are their own locations
    assert t["read"]["undecoded_obx"] == "1" and t["loc_OBX-5@NM"]["tokens"] == "1"


def test_widths_stats_join(tmp_path):  # frugal: verifies REQ-063
    sdir = hl7spec_mini.make(tmp_path / "spec")   # synthetic spec: the live hl7spec files are still changing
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
    assert pv[2] == "12" and pv[3] == "field len" and "decimal" in pv[9] and pv[1] == "20"   # observed 20 > spec 12
    assert rows["OBX-5@NM"][2] == "16" and "integer" in rows["OBX-5@NM"][9] and "owner approval" in rows["OBX-5@NM"][10]
    assert rows["ZZZ-1"][3] == "not in spec"
    assert "observed longer than the spec limit: 1 (PV1-47)" in out.read_text()
    assert W.spec_limit("PV1-47", {}, {})[0] is None


@pytest.mark.skipif(not RUNNER.exists(), reason="hl7core_runner not built")
def test_time_locations_report_shapes_not_number_metrics(tmp_path):  # frugal: verifies REQ-063
    f = tmp_path / "t.hl7"
    f.write_text("MSH|^~\\&|A|B|C|D|20240101120000.123+0100||ADT^A01|1|P|2.5.1\rPID|1||x||N||19800101~1980~junk\r")
    out = subprocess.run([str(RUNNER), "--digit-stats", "--corpus", str(f)], check=True, capture_output=True, text=True).stdout
    t = {}
    for line in out.splitlines():
        _, cat, name, val = line.split(" ", 3)
        t.setdefault(cat, {})[name] = val
    m = t["loc_MSH-7-1"]
    assert m["time_digits_14"] == "1" and m["time_max_frac_digits"] == "3" and m["time_offset_tokens"] == "1" and m["time_bad_tokens"] == "0" and "bad_tokens" not in m
    p = t["loc_PID-7-1"]
    assert (p["time_digits_8"], p["time_digits_4"], p["time_bad_tokens"]) == ("1", "1", "1") and p["tokens"] == "3"


def test_report_prints_a_date_time_table(tmp_path):  # frugal: verifies REQ-063
    r = tmp_path / "reports"
    r.mkdir()
    (r / "adt_digits.txt").write_text("digits loc_MSH-7-1 tokens 5\ndigits loc_MSH-7-1 time_digits_4 5\ndigits loc_MSH-7-1 longest_token 23\n"
                                      "digits loc_PV1-47 tokens 2\ndigits loc_PV1-47 max_int_digits 7\n")
    out = subprocess.run([sys.executable, str(ROOT / "tools/e2e_report.py"), str(tmp_path), "--stats-only"], check=True, capture_output=True, text=True).stdout
    assert "Date/time statistics by location, adt" in out and "Number statistics by location, adt" in out


def test_widths_join_lists_time_locations_separately(tmp_path):  # frugal: verifies REQ-063
    s = tmp_path / "s.txt"
    s.write_text("digits loc_MSH-7-1 tokens 4\ndigits loc_MSH-7-1 longest_token 23\ndigits loc_MSH-7-1 time_digits_4 1\ndigits loc_MSH-7-1 time_digits_14 3\n"
                 "digits loc_MSH-7-1 time_offset_tokens 3\ndigits loc_PV1-47 tokens 2\ndigits loc_PV1-47 longest_token 6\n")
    out = tmp_path / "w.md"
    subprocess.run([sys.executable, str(ROOT / "tools/hl7_widths.py"), "--stats", str(s), "--stats-out", str(out), "--out", str(tmp_path / "x.md")], check=True, capture_output=True)
    text = out.read_text()
    assert "## Date/time locations" in text and "| MSH-7-1 |" in text.split("## Date/time locations")[1] and "| MSH-7-1 |" not in text.split("## Date/time locations")[0]


@pytest.mark.skipif(not RUNNER.exists(), reason="hl7core_runner not built")
def test_significant_digits_per_location(tmp_path):  # frugal: verifies REQ-063
    f = tmp_path / "s.hl7"
    f.write_text("MSH|^~\\&|A|B|C|D|20240101||ORU^R01|1|P|2.5.1\rOBX|1|NM|a||-1234.5678~0.00123~0~12345678~1.50||\r")
    out = subprocess.run([str(RUNNER), "--digit-stats", "--corpus", str(f)], check=True, capture_output=True, text=True).stdout
    m = {l.split(" ")[2]: l.split(" ")[3] for l in out.splitlines() if l.startswith("digits loc_OBX-5@NM ")}
    # -1234.5678 has 8 significant digits, 12345678 has 8, 0.00123 has 3, 0 has 1 (by convention), 1.50 has 3 (trailing zero as written)
    assert m["max_sig_digits"] == "8" and m["sig_over_7_tokens"] == "2" and m["longest_token"] == "10" and m["max_int_digits"] == "8" and m["max_frac_digits"] == "5"
