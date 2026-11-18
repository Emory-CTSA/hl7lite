"""hl7core_runner --digit-stats: exponent syntax, value-type rows and the field-type lookup (frugal: ISS-060)."""
import pathlib
import subprocess

import pytest

RUNNER = pathlib.Path(__file__).resolve().parents[2] / "build/release/eval/benches/runners/hl7core/hl7core_runner"

MSG = "".join([
    "MSH|^~\\&|A|B|C|D|20240101120000||ADT^A01|1|P|2.5\r",
    "PID|1||123EP^^^X||N^M\r",                      # PID.3 is CX: 123EP is an identifier, not an exponent
    "PV1|" + "|".join(["1", "I"] + [""] * 44 + ["12345.67"]) + "\r",  # PV1.47 (total charges) is NM
    "OBX|1|NM|a||1.5E-3~2E5~7E~3||\r",              # two exponents, one bad exponent (junk), one integer
    "OBX|2|ST|a||12.5||\r",
])


def stats(tmp_path):
    f = tmp_path / "m.hl7"
    f.write_text(MSG)
    out = subprocess.run([str(RUNNER), "--digit-stats", "--corpus", str(f)], check=True, capture_output=True, text=True).stdout
    table = {}
    for line in out.splitlines():
        _, cat, name, val = line.split(" ", 3)
        table.setdefault(cat, {})[name] = val
    return table


@pytest.mark.skipif(not RUNNER.exists(), reason="hl7core_runner not built")
def test_exponent_needs_digits_and_value_type_rows(tmp_path):
    t = stats(tmp_path)
    assert t["obx5"]["kind_exponent"] == "2" and t["obx5"]["kind_junk"] == "1" and t["obx5"]["kind_integer"] == "1"
    assert t["obx5_type_NM"]["tokens"] == "4"
    assert "obx5_type_ST" not in t and "type_CX" not in t   # engine none: tokenized text, not tallied
    assert t["type_NM"]["kind_decimal"] == "1" and t["type_NM"]["engine_dec"] == "1"   # PV1.47 by the generated plan (nm_dec: money in an NM field, ISS-098)
    assert t["type_TS"]["engine_dt"] == "1" and t["obx5_type_NM"]["engine_f32"] == "1"  # MSH-7
    assert t["other_PV1"]["tokens"] == "2"   # PV1.1 (SI) and PV1.47 (NM)


FIELDS = "".join([
    "MSH|^~\\&|A|B|C|D|20240101120000||ADT^A01|1|P|2.5\r",
    "OBX|1|NM|a||5||\r",                 # int16
    "OBX|2|NM|a||70000||\r",             # int32
    "OBX|3|NA|a||1.5~2||\r",             # float, mixed
    "OBX|4|NM|a||4000000000||\r",        # integer beyond int32 that fits uint32: error
    "OBX|5|NM|a||20.123456||\r",         # 8 digits, mantissa above 2^24: rounded
    "OBX|6|NM|a||3~x||\r",               # int16 with a junk token
])


@pytest.mark.skipif(not RUNNER.exists(), reason="hl7core_runner not built")
def test_field_kind_counts_and_uint32_fit(tmp_path):
    f = tmp_path / "f.hl7"
    f.write_text(FIELDS)
    out = subprocess.run([str(RUNNER), "--digit-stats", "--corpus", str(f)], check=True, capture_output=True, text=True).stdout
    t = {}
    for line in out.splitlines():
        _, cat, name, val = line.split(" ", 3)
        t.setdefault(cat, {})[name] = val
    o = t["obx5"]
    assert [o[k] for k in ("fields_int16", "fields_int32", "fields_float", "fields_rounded", "fields_error")] == ["2", "1", "1", "1", "1"]
    assert o["fields_mixed"] == "1" and o["fields_junk"] == "1"
    assert o["int_beyond_i32"] == "1" and o["int_beyond_i32_fits_u32"] == "1"
    assert o["records_with_field"] == "1" and o["records_error"] == "1" and o["records_rounded"] == "1"


@pytest.mark.skipif(not RUNNER.exists(), reason="hl7core_runner not built")
def test_field_types_file_replaces_the_generated_table(tmp_path):
    f = tmp_path / "m.hl7"
    f.write_text(MSG)
    types = tmp_path / "t.tsv"
    types.write_text("PV1\t47\tZZZ\n")
    out = subprocess.run([str(RUNNER), "--digit-stats", "--field-types", str(types), "--corpus", str(f)], check=True, capture_output=True, text=True).stdout
    cats = {l.split(" ")[1] for l in out.splitlines()}
    assert "type_ZZZ" in cats and "type_NM" not in cats and "type_?" in cats


@pytest.mark.skipif(not RUNNER.exists(), reason="hl7core_runner not built")
def test_empty_field_types_file_is_an_error_and_generated_use_is_reported(tmp_path):
    f = tmp_path / "m.hl7"
    f.write_text(MSG)
    empty = tmp_path / "empty.tsv"
    empty.write_text("not a table\n")
    r = subprocess.run([str(RUNNER), "--digit-stats", "--field-types", str(empty), "--corpus", str(f)], capture_output=True, text=True)
    assert r.returncode == 2 and "no usable line" in r.stderr
    out = subprocess.run([str(RUNNER), "--digit-stats", "--corpus", str(f)], check=True, capture_output=True, text=True).stdout
    assert "digits read types_from_file_segments 0" in out


@pytest.mark.skipif(not RUNNER.exists(), reason="hl7core_runner not built")
def test_tokens_per_field_class_and_mixed_field_composition(tmp_path):
    f = tmp_path / "f.hl7"
    f.write_text("".join([
        "MSH|^~\\&|A|B|C|D|20240101120000||ADT^A01|1|P|2.5\r",
        "OBX|1|NA|a||0~0.5~1.25~0~7||\r",     # mixed float field: 3 integers (2 zeros), 2 decimals
        "OBX|2|NA|a||1~2~3||\r",              # int16 field, 3 tokens
    ]))
    out = subprocess.run([str(RUNNER), "--digit-stats", "--corpus", str(f)], check=True, capture_output=True, text=True).stdout
    o = {l.split(" ")[2]: l.split(" ")[3] for l in out.splitlines() if l.startswith("digits obx5 ")}
    assert o["tokens_in_float_fields"] == "5" and o["tokens_in_int16_fields"] == "3"
    assert (o["mixed_field_integer_tokens"], o["mixed_field_decimal_tokens"], o["mixed_field_zero_tokens"]) == ("3", "2", "2")


SPLIT = "".join([
    "MSH|^~\\&|SITEA|FACB|C|D|20240101||ORU^R01|1|P|2.5\r",
    "OBX|1|NM|CODE1||4000000000||\r",          # error, int64 token
    "OBX|2|NM|CODE1||20.123456||\r",           # rounded, double token
    "OBX|3|NM|CODE2||1~2.5||\r",               # mixed
    "\n\n",
    "MSH|^~\\&|SITEA|FACB|C|D|20240101||ADT^A01|2|P|2.5\r",
    "OBX|1|NM|CODE2||7||\r",
])


def run_split(tmp_path, env=None):
    import os
    f = tmp_path / "s.hl7"
    f.write_text(SPLIT)
    out = subprocess.run([str(RUNNER), "--digit-stats", "--corpus", str(f)], check=True, capture_output=True, text=True, env={**os.environ, **(env or {})}).stdout
    t = {}
    for line in out.splitlines():
        _, cat, name, val = line.split(" ", 3)
        t.setdefault(cat, {})[name] = val
    return out, t


@pytest.mark.skipif(not RUNNER.exists(), reason="hl7core_runner not built")
def test_msh9_split_counts(tmp_path):
    _, t = run_split(tmp_path)
    m = t["by_msh9"]
    assert m["ORU^R01:fields"] == "3" and m["ORU^R01:fields_error"] == "1" and m["ORU^R01:fields_rounded"] == "1" and m["ORU^R01:fields_mixed"] == "1"
    assert m["ORU^R01:tokens_int64"] == "1" and m["ORU^R01:tokens_double"] == "1"
    assert m["ADT^A01:fields"] == "1" and m["ADT^A01:fields_error"] == "0"


@pytest.mark.skipif(not RUNNER.exists(), reason="hl7core_runner not built")
def test_site_codes_are_hashed_and_raw_only_on_request(tmp_path):
    import importlib.util
    spec = importlib.util.spec_from_file_location("hash_code", pathlib.Path(__file__).resolve().parents[2] / "tools/hash_code.py")
    hc = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(hc)
    out, t = run_split(tmp_path)
    assert t["by_msh3"][hc.fnv1a64(b"SITEA") + ":fields"] == "4"
    assert t["by_msh4"][hc.fnv1a64(b"FACB") + ":fields"] == "4"
    assert t["by_obx3"][hc.fnv1a64(b"CODE1") + ":fields_error"] == "1"
    assert t["by_obx3"][hc.fnv1a64(b"CODE2") + ":fields"] == "2"
    for raw in ("SITEA", "FACB", "CODE1", "CODE2"):
        assert raw not in out
    out_raw, _ = run_split(tmp_path, {"HL7CORE_DIGIT_EXAMPLES": "raw"})
    assert "by_msh3 SITEA:fields" in out_raw


def test_hash_code_tool_known_vector():
    r = subprocess.run(["python3", str(pathlib.Path(__file__).resolve().parents[2] / "tools/hash_code.py"), ""], capture_output=True, text=True)
    assert r.stdout.strip() == "cbf29ce484222325"  # FNV-1a 64 offset basis (empty input)


@pytest.mark.skipif(not RUNNER.exists(), reason="hl7core_runner not built")
@pytest.mark.parametrize("version,want", [("2.3", "TS"), ("2.8", "DTM"), ("9.9", "TS"), ("", "TS")])
def test_generated_types_follow_the_message_version(tmp_path, version, want):  # MSH-7: TS up to 2.7, DTM from 2.8; unknown reads as 2.5.1
    f = tmp_path / "v.hl7"
    f.write_text("MSH|^~\\&|A|B|C|D|20240101120000||ADT^A01|1|P|%s\r" % version)
    out = subprocess.run([str(RUNNER), "--digit-stats", "--corpus", str(f)], check=True, capture_output=True, text=True).stdout
    assert "digits type_%s tokens 1" % want in out.splitlines()
