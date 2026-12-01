import numpy as np
import pytest

import hl7core
import hl7core_testing

# Same message and digests as eval/tests/core/capi_test.cpp (C++ ParsePlanExtractor reference). Synthetic, no PHI.
MSG = (
    "MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\rPID|1||123||N^M||19800203|F\r"
    "OBX|1|NM|X||72.5|bpm\rOBX|2|ST|X||hello\\F\\world||\rOBX|3|NM|Y||80|mg~x\rZXY|1|a^b|c~d\r"
)
DIGEST = {"message": 0xAB3BFAF82FF44DD1, "rows": 0xB8F97C7059887F30}
COLS = [("value", "float32", True), ("t", "timestamp_ns", True), ("p", "uint8", True), ("z", "int16", True), ("ex", "extras")]


def _run(mode):
    b = hl7core.new_batch(COLS)
    e = hl7core.ParsePlanExtractor()
    e.bind("OBX", 5, 0)
    e.bind("MSH", 7, 1, 3)
    e.set_extras(4)
    if mode == "message":
        e.store_message(b, MSG)
    else:
        e.store_rows(b, MSG.encode(), "OBX")
    return b, e


# frugal: verifies REQ-067
@pytest.mark.parametrize("mode", ["message", "rows"])
def test_extract_matches_cpp_digest(mode):
    b, e = _run(mode)
    text = hl7core_testing.canonical_text(b).encode("ascii")
    assert hl7core_testing.fnv1a64(text) == DIGEST[mode]
    r = e.report()
    assert r["rows"] == b.rows == (1 if mode == "message" else 3)
    assert r["undecoded"] > 0 and r["extras"] >= r["undecoded"]
    assert (r["rounded"], r["too_wide"], r["bad"], r["escaped_names"], r["error"]) == (0, 0, 0, 0, False)


# frugal: verifies ISS-229
def test_string_column_bind_is_a_whole_field_text_item():
    b = hl7core.new_batch([("obx2", "string", True), ("obx7", "string", True), ("ex", "extras")])
    e = hl7core.ParsePlanExtractor()
    e.bind("OBX", 2, 0)
    e.bind("OBX", 7, 1)
    e.set_extras(2)
    e.store_message(b, MSG)   # OBX-2 "NM" (first OBX); OBX-7 empty -> null
    assert b.validity(0)[0] & 1 == 1 and b.validity(1)[0] & 1 == 0
    off = b.offsets(0)
    assert b.data(0).tobytes()[off[0]:off[1]] == b"NM"
    assert e.report()["typed"] == 1


# frugal: verifies ISS-405
def test_set_extras_none_means_no_extras_column():
    cols = [("value", "float32", True), ("t", "timestamp_ns", True), ("p", "uint8", True), ("z", "int16", True)]   # no extras column
    e = hl7core.ParsePlanExtractor()
    e.bind("OBX", 5, 0)
    e.bind("MSH", 7, 1, 3)
    e.set_extras(None)
    b = hl7core.new_batch(cols)
    e.store_message(b, MSG)
    assert b.rows == 1
    e2 = hl7core.ParsePlanExtractor()   # never calling set_extras stays an error
    e2.bind("OBX", 5, 0)
    with pytest.raises(ValueError):
        e2.store_message(hl7core.new_batch(cols), MSG)
    e3 = hl7core.ParsePlanExtractor()   # a column no item covers
    e3.bind("OBX", 5, 0)
    e3.set_extras(None)
    with pytest.raises(ValueError):
        e3.store_message(hl7core.new_batch(cols), MSG)


# MSH OBR(t1) OBX OBX OBR(t2) OBX: synthetic
TWO_OBR = (
    "MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\rOBR|1|||P0|||20240103000000\r"
    "OBX|1|NM|X||1\rOBX|2|NM|X||2\rOBR|2|||P1|||20240104000000\rOBX|1|NM|X||3\r"
)


# frugal: verifies ISS-440
def test_store_rows_obr_field_comes_from_each_rows_own_obr():
    e = hl7core.ParsePlanExtractor()
    e.bind("OBR", 7, 0)
    e.bind("OBX", 5, 1)
    e.set_extras(2)
    b = hl7core.new_batch([("obr7", "string", True), ("v", "float32", True), ("ex", "extras")])
    e.store_rows(b, TWO_OBR.encode(), "OBX")
    off, raw = b.offsets(0), b.data(0).tobytes()
    assert [raw[off[i]:off[i + 1]] for i in range(3)] == [b"20240103000000", b"20240103000000", b"20240104000000"]
    assert b.data(1).view("float32").tolist() == [1.0, 2.0, 3.0]


# MSH OBR OBX NTE NTE OBX NTE: synthetic
OBX_NTE = (
    "MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\rOBR|1|||P0\r"
    "OBX|1|NM|X||1\rNTE|1||a\rNTE|2||b\rOBX|2|NM|X||2\rNTE|1||c\r"
)


# frugal: verifies ISS-442
def test_store_rows_nte_belongs_to_the_obx_before_it():
    e = hl7core.ParsePlanExtractor()
    e.bind("NTE", 3, 0)
    e.bind("OBX", 5, 1)
    e.set_extras(2)
    b = hl7core.new_batch([("n", "string", True), ("v", "float32", True), ("ex", "extras")])
    e.store_rows(b, OBX_NTE.encode(), "OBX")
    off, raw = b.offsets(0), b.data(0).tobytes()
    assert [raw[off[i]:off[i + 1]] for i in range(2)] == [b"a", b"c"]
    xo = b.offsets(2)
    assert xo[2] - xo[1] == 3 + 1  # row 1: OBX-1..3 and its own NTE-1


# frugal: verifies ISS-441
@pytest.mark.parametrize("rows", [False, True])
def test_no_extras_counts_what_an_extras_column_would_take(rows):
    def undecoded(extras):
        e = hl7core.ParsePlanExtractor()
        e.bind("OBX", 5, 0)
        e.set_extras(1 if extras else None)
        b = hl7core.new_batch([("v", "float32", True)] + ([("ex", "extras")] if extras else []))
        if rows:
            e.store_rows(b, TWO_OBR.encode(), "OBX")
        else:
            e.store_message(b, TWO_OBR)   # OBX-5 of OBX 2 and 3: not stored, counted
        return e.report()["undecoded"]

    assert undecoded(False) == undecoded(True) > 0


# frugal: verifies REQ-067
def test_typed_columns_and_extras():
    b, _ = _run("rows")
    assert b.data(0).view("float32")[[0, 2]].tolist() == [72.5, 80.0]
    assert b.validity(0)[0] & 0b111 == 0b101   # the ST row has no typed value
    assert b.data(1).view("int64").tolist() == [1704164645000000000] * 3
    off = b.offsets(4)
    assert off.shape == (4,) and np.all(np.diff(off) >= 0)
    raw = b.data(4, 6).tobytes()
    assert b"hello\\F\\world" in raw   # escapes stored raw


# frugal: verifies ISS-390
def test_to_arrow_maps_extras_column_to_list_of_struct():
    pa = pytest.importorskip("pyarrow")
    from hl7core.records import Records
    b, _ = _run("rows")
    for copy in (False, True):
        tbl = Records(b, "x", "x").to_arrow(copy=copy)
        t = tbl.schema.field("ex").type
        assert pa.types.is_large_list(t) and pa.types.is_struct(t.value_type)
        off = b.offsets(4)
        assert [len(v) for v in tbl["ex"].to_pylist()] == np.diff(off).tolist()
        assert tbl["value"].to_pylist()[0] == 72.5
    kids = [f.name for f in t.value_type]
    assert kids == [b.column_info(4, k)["name"] for k in range(b.column_info(4)["child_count"])]


# frugal: verifies REQ-067
def test_errors_are_values():
    e = hl7core.ParsePlanExtractor()
    e.bind("OBX", 5, 0)
    e.set_extras(1)
    b = hl7core.new_batch([("value", "float32", True), ("ex", "extras")])
    with pytest.raises(ValueError, match="code 6"):   # HL7C_E_PARSE
        e.store_message(b, "not hl7")
    wide = hl7core.new_batch([("value", "float32", True), ("other", "float32", True), ("ex", "extras")])
    with pytest.raises(ValueError, match="code 7 position 1"):   # HL7C_E_BINDING: column 1 uncovered
        e.store_message(wide, MSG)
    with pytest.raises(ValueError):
        hl7core.ParsePlanExtractor("{")
    with pytest.raises(ValueError):
        hl7core.new_batch([("x", "nope")])
    assert b.rows == 0
    e.reset_report()
    assert e.report()["records"] == 0


# frugal: verifies ISS-394
@pytest.mark.parametrize("elem", ["list", "extras"])
def test_new_batch_rejects_nested_list_elem(elem):
    with pytest.raises(ValueError):
        hl7core.new_batch([("x", "list", False, elem)])


# frugal: verifies REQ-067
# frugal: verifies ISS-108
def test_item_kinds_and_dictionaries():
    cols = [("c76", "uint8", True), ("r76", "string", True), ("c3", "uint16", True), ("r3", "string", True),
            ("d_msh3", "uint16", True), ("d_obx3", "uint16", True), ("ex", "extras")]

    def run(on):
        b = hl7core.new_batch(cols)
        e = hl7core.ParsePlanExtractor()
        e.bind_kind("partition_key", 0)
        e.bind_kind("dict_msh3", 4)
        e.bind_kind("dict_obx3", 5)
        e.set_extras(6)
        if on:
            e.set_dictionaries(obx3=True, msh3=True)
        e.store_message(b, MSG)
        return b, e

    b0, e0 = run(False)   # default off: dictionary columns null, nothing interned
    assert hl7core_testing.canonical_text(b0) != hl7core_testing.canonical_text(run(True)[0])
    assert e0.dictionary_text("msh3", 2) == ""
    b1, e1 = run(True)
    assert e1.dictionary_text("msh3", 2) == "APP"
    assert e1.dictionary_text("obx3", 2) == "X"
    e1.clear_dictionaries()
    assert e1.dictionary_text("msh3", 2) == ""
    with pytest.raises(ValueError):
        e1.bind_kind("nope", 0)
    with pytest.raises(Exception):
        e1.bind_kind("partition_key", -1)
    with pytest.raises(ValueError):
        e1.dictionary_text("partition_key", 0)


# frugal: verifies ISS-283
def test_row_metadata_kinds_and_source_offset():
    names = hl7core._core.item_kind_names()
    assert len(names) == 12 and names[6:] == ["text", "fill", "row_ordinal", "row_segment", "record_offset", "record_length"]
    cols = [("value", "float32", True), ("ord", "int32", False), ("seg", "int32", False), ("off", "int64", False),
            ("len", "int32", False), ("ex", "extras")]

    def run(store):
        b = hl7core.new_batch(cols)
        e = hl7core.ParsePlanExtractor()
        e.bind("OBX", 5, 0)
        for col, kind in enumerate(["row_ordinal", "row_segment", "record_offset", "record_length"], start=1):
            e.bind_kind(kind, col)
        e.set_extras(5)
        store(e, b)
        return [b.data(c).view(t).tolist() for c, t in [(1, "int32"), (2, "int32"), (3, "int64"), (4, "int32")]]

    n = len(MSG)
    assert run(lambda e, b: e.store_rows(b, MSG, "OBX", source_offset=1234)) == [[0, 1, 2], [2, 3, 4], [1234] * 3, [n] * 3]
    assert run(lambda e, b: e.store_message(b, MSG, source_offset=99)) == [[0], [-1], [99], [n]]
    assert run(lambda e, b: e.store_rows(b, MSG)) == [[0, 1, 2], [2, 3, 4], [0] * 3, [n] * 3]
    e = hl7core.ParsePlanExtractor()
    for kind in ["text", "fill"]:   # named, not bindable
        with pytest.raises(Exception):
            e.bind_kind(kind, 0)


RULES = (
    '{"profile_format":1,"name":"r","tz":{"zone":"UTC"},"value_rules":['
    '{"id":"nm64","plan":"nm_f64","tests":[{"field":"OBX.2","when":{"c1":"NM"}}]}]}'
)
BIG = "MSH|^~\\&|A|B|C|D|20240102030405||ORU^R01|1|P|2.6\rOBX|1|NM|X||123456789012.25\r"


# frugal: verifies REQ-055
def test_extractor_profile_value_rules_route_to_float64():
    e = hl7core.ParsePlanExtractor(RULES)
    e.bind("OBX", 5, 0)
    e.set_extras(1)
    b = hl7core.new_batch([("d", "float64", True), ("ex", "extras")])
    e.store_message(b, BIG)
    assert b.data(0).view("float64").tolist() == [123456789012.25]   # exact: float32 would round
    assert e.report()["too_wide"] == 0
    # no rules (default and a rule-less profile): unchanged float32 routing, the double column takes no value
    for e2 in (hl7core.ParsePlanExtractor(), hl7core.ParsePlanExtractor('{"profile_format":1,"name":"n","tz":{"zone":"UTC"}}')):
        e2.bind("OBX", 5, 0)
        e2.set_extras(1)
        b2 = hl7core.new_batch([("v", "float32", True), ("ex", "extras")])
        e2.store_message(b2, BIG)
        assert e2.report()["too_wide"] == 1 and e2.report()["error"]


ED_RP = (
    "MSH|^~\\&|A|B|C|D|20240102030405||ORU^R01|1|P|2.6\rOBX|1|ED|EDX||^AP^octet-stream^Base64^QUJD\r"
    "OBX|2|RP|R||http://img/1^IMG\rOBX|3|ED|A||^TEXT^^Base64^REVG\rOBX|4|NM|X||123456789012.25\r"
)


# frugal: verifies ISS-570
def test_extractor_value_rules_count_ed_and_rp_values_also_when_a_rule_overrides():
    rules = (
        '{"profile_format":1,"name":"r","tz":{"zone":"UTC"},"value_rules":['
        '{"id":"nm64","plan":"nm_f64","tests":[{"field":"OBX.2","when":{"c1":"NM"}}]},'
        '{"id":"edx","plan":"nm_f64","tests":[{"field":"OBX.3","when":{"c1":"EDX"}}]}]}'
    )
    e = hl7core.ParsePlanExtractor(rules)
    e.bind("OBX", 5, 0)
    e.set_extras(1)
    b = hl7core.new_batch([("d", "float64", True), ("ex", "extras")])
    e.store_rows(b, ED_RP.encode(), "OBX")
    assert b.rows == 4
    r = e.report()
    assert (r["ed_value"], r["rp_value"]) == (2, 1)
    assert b.data(0).view("float64")[3] == 123456789012.25  # the NM rule still holds


# frugal: verifies ISS-233
# frugal: verifies ISS-211
def test_na_list_keeps_positions_nan_for_bad_and_null_tokens():
    b = hl7core.new_batch([("samples", "list", False, "float32"), ("ex", "extras")])
    e = hl7core.ParsePlanExtractor()
    e.bind("OBX", 5, 0)
    e.set_extras(1)
    msg = "MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\rOBX|1|NA|X||1^2^x^-4^5\rOBX|2|NA|X||1^\"\"^3\r"
    e.store_rows(b, msg.encode(), "OBX")
    off = b.offsets(0)
    v = b.data(0, 0).view("float32")
    first = v[off[0]:off[1]]
    assert len(first) == 5 and np.isnan(first[2])
    assert first[[0, 1, 3, 4]].tolist() == [1.0, 2.0, -4.0, 5.0]
    second = v[off[1]:off[2]]
    assert len(second) == 3 and np.isnan(second[1]) and second[[0, 2]].tolist() == [1.0, 3.0]
    r = e.report()
    assert (r["bad"], r["empty"]) == (1, 1)
    assert b"x" in b.data(1, 6).tobytes()   # the bad token's text is kept in extras


def _int_nm(pid25, spm13):   # PID-25 (NM 2) -> nm_u16, SPM-13 (NM 6) -> nm_u32
    return "MSH|^~\\&|A|B|C|D|20240102030405||OUL^R22|1|P|2.6\rPID" + "|" * 25 + pid25 + "\rSPM" + "|" * 13 + spm13 + "\r"


# frugal: verifies ISS-212
def test_uint32_column_and_unsigned_integer_nm_overrides():
    assert hl7core._core.type_names()[14] == "uint32"
    b = hl7core.new_batch([("pid25", "uint16", True), ("spm13", "uint32", True), ("ex", "extras")])
    e = hl7core.ParsePlanExtractor()
    e.bind("PID", 25, 0)
    e.bind("SPM", 13, 1)
    e.set_extras(2)
    for p, s in (("12", "4294967295"), ("-1", "4294967296"), ("65535", "0")):
        e.store_message(b, _int_nm(p, s))
    assert b.data(0).dtype == np.uint16 and b.data(1).dtype == np.uint32
    assert b.data(0)[[0, 2]].tolist() == [12, 65535] and b.data(1)[[0, 2]].tolist() == [4294967295, 0]
    assert b.validity(0)[0] & 0b111 == 0b101 and b.validity(1)[0] & 0b111 == 0b101   # negative / 2^32: null
    assert e.report()["bad"] == 2
    raw = b.data(2, 6).tobytes()
    assert b"-1" in raw and b"4294967296" in raw   # the bad text is kept in extras
    assert "4294967295" in hl7core_testing.canonical_text(b)


# frugal: verifies ISS-269
def test_extractor_report_time_and_fold_debug_lines(caplog):
    prof = '{"profile_format":1,"name":"c","tz":{"zone":"America/New_York"}}'
    e = hl7core.ParsePlanExtractor(prof)
    e.bind("MSH", 7, 0, 3)
    e.set_extras(3)
    b = hl7core.new_batch([("t", "timestamp_ns", True), ("p", "uint8", True), ("z", "int16", True), ("ex", "extras")])
    assert e.report()["time"] == {}
    with caplog.at_level("DEBUG", logger="hl7core"):
        for cid, ts in (("F1", "202011010150"), ("F2", "202011010140")):   # New_York fold: first seen (rule 6), then rule 3b
            e.store_message(b, f"MSH|^~\\&|APP|FAC|A|B|{ts}||ORU^R01|{cid}|P|2.6\r")
    lines = [r.getMessage() for r in caplog.records if r.name == "hl7core"]
    assert lines == ["hl7core: fold_unresolved message 0 MSH[1]-7 (rule 6)", "hl7core: fold_out_of_order message 1 MSH[1]-7 (rule 3b)"]
    t = e.report()["time"]
    assert (t["fold_unresolved"], t["fold_out_of_order"]) == (1, 1) and "fold_ambiguous" not in t
    assert not any(k.startswith("time.") for k in e.report())


# frugal: verifies ISS-467
def test_text_decodes_of_unvalidated_bytes_replace_invalid_utf8():
    bad = b"MSH|^~\\&|APP|FAC|A|B|20240102030405||ORU^R01|1|P|2.6\rOBX|1|ST|X\xffY||bad\xfe\r"
    b = hl7core.new_batch([("d_obx3", "uint16", True), ("ex", "extras")])
    e = hl7core.ParsePlanExtractor()
    e.bind_kind("dict_obx3", 0)
    e.set_extras(1)
    e.set_dictionaries(obx3=True)
    e.store_rows(b, bad, "OBX")
    assert any("bad�" in t for t in b.strings(1, 6, text=True))   # the extras `raw` child: invalid byte -> U+FFFD
    assert any(b"bad\xfe" in x for x in b.strings(1, 6, text=False))   # bytes stay available
    assert "X�Y" in [e.dictionary_text("obx3", i) for i in range(0, 4)]


# frugal: verifies ISS-463
def test_logging_handler_reentering_the_extractor_during_store_raises_runtime_error():
    import logging
    prof = '{"profile_format":1,"name":"c","tz":{"zone":"America/New_York"}}'
    e = hl7core.ParsePlanExtractor(prof)
    e.bind("MSH", 7, 0, 3)
    e.set_extras(3)
    b = hl7core.new_batch([("t", "timestamp_ns", True), ("p", "uint8", True), ("z", "int16", True), ("ex", "extras")])
    msg = "MSH|^~\\&|APP|FAC|A|B|202011010150||ORU^R01|F1|P|2.6\r"
    seen = []

    class Reenter(logging.Handler):
        def emit(self, record):
            for call in (lambda: e.store_message(b, msg), e.report, e.reset_report, e.reset_stream):
                try:
                    call()
                except RuntimeError as x:
                    seen.append(str(x))

    h = Reenter(logging.DEBUG)
    lg = logging.getLogger("hl7core")
    old = lg.level
    lg.addHandler(h)
    lg.setLevel(logging.DEBUG)
    try:
        e.store_message(b, msg)   # one fold_unresolved debug line during this store
    finally:
        lg.removeHandler(h)
        lg.setLevel(old)
    assert len(seen) == 4 and all("busy" in x for x in seen)
    assert b.rows == 1 and e.report()["time"]["fold_unresolved"] == 1   # the outer store completed; the flag is cleared
