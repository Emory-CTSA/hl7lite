"""End-to-end tests (REQ-070, ISS-095): hand-made HL7 2.3 and 2.6 messages (no PHI) -> hl7core ParsePlanExtractor (parse, router, extract) -> batch ->
canonical text. Same messages and hand-reasoned expectations as eval/tests/core/e2e_test.cpp (seconds since epoch: 2024-01-01 = 1704067200,
+74 d = 2024-03-15, +60 d = 2024-03-01, 2023-12-25 = -7 d, 1980-02-03 = 318384000)."""
import json
import struct

import pytest

import hl7core
import hl7core_testing

N = 10**9


def seg(name, fields):
    top = max(fields)
    return name + "".join("|" + fields.get(i, "") for i in range(1, top + 1)) + "\r"


def msh(mtype, ctl, ver):
    return f"MSH|^~\\&|LAB|HOSP|||20240315083000||{mtype}|{ctl}|P|{ver}\r"


def oru(ver):
    coded = "CE" if ver == "2.3" else "CWE"   # CWE exists from 2.5
    return (
        msh("ORU^R01", "C001", ver)
        + seg("PID", {1: "1", 3: "MRN9^^^HOSP^MR", 5: "DOE^JANE", 7: "19800203"})
        + seg("OBR", {1: "1", 4: "PANEL^Panel", 7: "20240315080000"})
        + seg("OBX", {1: "1", 2: "NM", 3: "HR^Heart Rate", 5: "72.5", 6: "bpm", 11: "F", 14: "20240315083000"})
        + seg("OBX", {1: "2", 2: "ST", 3: "NOTE^Nursing note", 5: "bed\\F\\rail up", 11: "F"})
        + seg("OBX", {1: "3", 2: "NM", 3: "R1^Repeat", 5: "1~2~3", 11: "F"})
        + seg("OBX", {1: "4", 2: "NM", 3: "E1^Empty", 6: "mg", 11: "F"})
        + seg("OBX", {1: "5", 2: coded, 3: "GLU^Glucose^L", 5: "G1^Glucose^L", 11: "F"})
        + seg("OBX", {1: "6", 2: "SN", 3: "S1^Titer", 5: "<^5", 11: "F"})
    )


def adt(ver, dob="19800203"):
    pid = {1: "1", 3: "MRN123^^^HOSP^MR", 5: "DOE^JANE^Q", 7: dob, 8: "F", 11: "1 MAIN\\T\\2 ST^^TOWN^ST^12345",
           13: "555-0100~555-0101", 29: "20231225", 30: "Y"}
    if ver == "2.6":
        pid[33] = "20240301120000"   # PID-33 Last Update Date/Time: 2.5+, not in 2.3
    return (
        msh("ADT^A01", "A001", ver)
        + seg("EVN", {1: "A01", 2: "20240315083000"})
        + seg("PID", pid)
        + seg("PV1", {1: "1", 2: "I", 3: "ICU^12^B", 44: "20240314101500", 47: "1234.5"})
    )


def dt_cols(prefix):
    return [(prefix + "t", "timestamp_ns", True), (prefix + "p", "uint8", True), (prefix + "z", "int16", True)]


ORU_COLS = [("value", "float32", True)] + dt_cols("o") + dt_cols("m") + [("ex", "extras")]
ADT_COLS = dt_cols("m") + dt_cols("b") + dt_cols("d") + dt_cols("u") + dt_cols("a") + [("chg", "int64", True), ("chgs", "int8", True), ("ex", "extras")]   # PV1-47 money is dec: mantissa + scale (ISS-098)


def oru_extractor():
    e = hl7core.ParsePlanExtractor()
    e.bind("OBX", 5, 0)
    e.bind("OBX", 14, 1, 3)
    e.bind("MSH", 7, 4, 3)
    e.set_extras(7)
    return e


def adt_extractor():
    e = hl7core.ParsePlanExtractor()
    for seg_name, field, col, n in [("MSH", 7, 0, 3), ("PID", 7, 3, 3), ("PID", 29, 6, 3), ("PID", 33, 9, 3), ("PV1", 44, 12, 3),
                                    ("PV1", 47, 15, 2)]:
        e.bind(seg_name, field, col, n)
    e.set_extras(17)
    return e


def rows(batch):
    """canonical text -> list of dict rows: floats decoded from their hex bits, extras raw decoded from hex."""
    out = []
    for line in hl7core_testing.canonical_text(batch).splitlines():
        r = json.loads(line)
        for k, v in r.items():
            if k == "ex":
                for x in v:
                    x["raw"] = bytes.fromhex(x["raw"]).decode()
            elif isinstance(v, str):
                r[k] = struct.unpack(">d", bytes.fromhex(v))[0]
        out.append(r)
    return out


def at(ex, segment, set_id, field):
    return [x for x in ex if (x["segment"], x["set_id"], x["field"]) == (segment, set_id, field)]


def whole(x):
    return (x["repetition"], x["component"], x["subcomponent"]) == (-1, -1, -1)


# frugal: verifies REQ-070
@pytest.mark.parametrize("ver", ["2.3", "2.6"])
def test_oru_store_rows(ver):
    b = hl7core.new_batch(ORU_COLS)
    e = oru_extractor()
    e.store_rows(b, oru(ver).encode(), "OBX")
    r = rows(b)
    assert len(r) == 6   # one row per OBX
    # OBX.5: 72.5; ST null; "1~2~3" first repetition; empty null; coded null; SN "<^5" its number
    assert [x["value"] for x in r] == [72.5, None, 1.0, None, None, 5.0]
    # OBX.14 only on OBX 1 (2024-03-15 08:30:00 UTC = 1704067200 + 74 d + 30600 s)
    assert (r[0]["ot"], r[0]["op"], r[0]["oz"]) == (1710491400 * N, 14, 0)
    assert all(x["ot"] is None for x in r[1:])
    # MSH.7 is message-level, repeated in every row
    assert all((x["mt"], x["mp"]) == (1710491400 * N, 14) for x in r)
    rep = e.report()
    # typed: OBX1.5, OBX1.14, MSH.7, OBX3.5 (first repetition), OBX6.5 (SN number); every extra is an undecoded value
    assert rep["typed"] == 5
    assert rep["undecoded"] == rep["extras"]
    assert (rep["bad"], rep["rounded"], rep["too_wide"], rep["error"], rep["rows"], rep["records"]) == (0, 0, 0, False, 6, 1)
    e0, e1, e2, e3, e4, e5 = (x["ex"] for x in r)
    assert sorted(x["field"] for x in e0 if x["segment"] == "OBX") == [1, 2, 3, 6, 11]
    assert at(e0, "OBX", 1, 6)[0]["raw"] == "bpm"
    assert at(e0, "OBX", 1, 5) == [] and at(e0, "OBX", 1, 14) == [] and at(e0, "OBX", 1, 7) == []
    pid5 = at(e0, "PID", 1, 5)
    assert len(pid5) == 1 and pid5[0]["raw"] == "DOE^JANE" and whole(pid5[0])
    assert at(e0, "OBR", 1, 7)[0]["raw"] == "20240315080000"
    assert at(e0, "MSH", 1, 12)[0]["raw"] == ver and at(e0, "MSH", 1, 7) == []
    # ST: escape sequence kept raw, whole field; only OBX 2's five fields (1, 2, 3, 5, 11)
    st = at(e1, "OBX", 2, 5)
    assert len(st) == 1 and st[0]["raw"] == "bed\\F\\rail up" and whole(st[0])
    assert all(x["segment"] == "OBX" and x["set_id"] == 2 for x in e1) and len(e1) == 5
    # repetitions of a scalar target: 2nd and 3rd kept raw at 0-based repetition 1 and 2, component 0
    reps = at(e2, "OBX", 3, 5)
    assert [(x["raw"], x["repetition"], x["component"], x["subcomponent"]) for x in reps] == [("2", 1, 0, -1), ("3", 2, 0, -1)]
    # empty OBX.5 stores nothing; units present
    assert at(e3, "OBX", 4, 5) == [] and at(e3, "OBX", 4, 6)[0]["raw"] == "mg"
    # coded value (CE in 2.3, CWE in 2.6): text, whole field
    coded = at(e4, "OBX", 5, 5)
    assert len(coded) == 1 and coded[0]["raw"] == "G1^Glucose^L" and whole(coded[0])
    assert at(e4, "OBX", 5, 2)[0]["raw"] == ("CE" if ver == "2.3" else "CWE")
    # SN comparator has no column: kept raw at component 0
    cmp_ = at(e5, "OBX", 6, 5)
    assert len(cmp_) == 1 and cmp_[0]["raw"] == "<" and cmp_[0]["component"] == 0


# frugal: verifies REQ-070
@pytest.mark.parametrize("ver", ["2.3", "2.6"])
def test_adt_typed_and_version_specific_pid33(ver):
    v26 = ver == "2.6"
    b = hl7core.new_batch(ADT_COLS)
    e = adt_extractor()
    e.store_message(b, adt(ver))
    (r,) = rows(b)
    for p, secs, prec in [("m", 1710491400, 14), ("b", 318384000, 8), ("d", 1703462400, 8), ("a", 1710411300, 14)]:
        assert (r[p + "t"], r[p + "p"], r[p + "z"]) == (secs * N, prec, 0), p
    assert (r["chg"], r["chgs"]) == (12345, 1)   # 1234.5 as mantissa 12345, scale 1
    # PID-33 only from 2.5: typed in 2.6 (2024-03-01 12:00:00 UTC), null in 2.3
    assert r["ut"] == (1709294400 * N if v26 else None)
    rep = e.report()
    assert rep["typed"] == (6 if v26 else 5)
    assert rep["undecoded"] == rep["extras"]
    assert rep["bad"] == 0
    ex = r["ex"]
    assert at(ex, "PID", 1, 33) == []
    a = at(ex, "PID", 1, 11)
    assert len(a) == 1 and a[0]["raw"] == "1 MAIN\\T\\2 ST^^TOWN^ST^12345" and whole(a[0])   # escape and components stay raw
    ph = at(ex, "PID", 1, 13)
    assert len(ph) == 1 and ph[0]["raw"] == "555-0100~555-0101" and whole(ph[0])
    assert at(ex, "PID", 1, 5)[0]["raw"] == "DOE^JANE^Q"
    assert at(ex, "PID", 1, 30)[0]["raw"] == "Y"
    assert at(ex, "PV1", 1, 3)[0]["raw"] == "ICU^12^B"
    assert at(ex, "PID", 1, 4) == []   # empty
    assert at(ex, "EVN", 1, 2)[0]["raw"] == "20240315083000"
    assert all(at(ex, s, 1, f) == [] for s, f in [("PID", 7), ("PV1", 44), ("PV1", 47)])   # decoded: not duplicated


# frugal: verifies REQ-070
def test_adt_23_with_pid33_keeps_it_raw():
    # the 2.3 table has no PID-33: a stray one is not decoded
    b = hl7core.new_batch(ADT_COLS)
    e = adt_extractor()
    e.store_message(b, msh("ADT^A01", "A002", "2.3") + seg("PID", {1: "1", 3: "MRN123", 33: "20240301120000"}))
    (r,) = rows(b)
    assert r["ut"] is None and e.report()["typed"] == 1   # MSH-7 only
    assert at(r["ex"], "PID", 1, 33)[0]["raw"] == "20240301120000"


# frugal: verifies REQ-070
def test_batch_counters_with_garbage_and_bad_date():
    b = hl7core.new_batch(ADT_COLS)
    e = adt_extractor()
    recs = [adt("2.3"), adt("2.6"), "not hl7", adt("2.6", "1980XX03")]
    quarantined = []
    for i, text in enumerate(recs):
        try:
            e.store_message(b, text)
        except ValueError as err:
            assert "code 6" in str(err)   # HL7C_E_PARSE
            quarantined.append(i)
    assert quarantined == [2]
    rep = e.report()
    assert rep["records"] == 3 and rep["rows"] == b.rows == 3
    assert rep["typed"] == 5 + 6 + 5   # 2.3 has no PID-33; the bad date is not typed
    assert (rep["bad"], rep["rounded"], rep["too_wide"], rep["error"]) == (1, 0, 0, False)
    assert rep["undecoded"] + rep["bad"] == rep["extras"]   # the bad token is kept as an extra but counted as bad, not undecoded
    r = rows(b)
    assert [x["bt"] is None for x in r] == [False, False, True]
    assert [x["ut"] is None for x in r] == [True, False, False]
    dob = at(r[2]["ex"], "PID", 1, 7)
    assert len(dob) == 1 and dob[0]["raw"] == "1980XX03" and whole(dob[0])


# frugal: verifies REQ-070
@pytest.mark.parametrize("ver", ["2.3", "2.6"])
def test_canonical_text_small_oru(ver):
    b = hl7core.new_batch([("value", "float32", True), ("ex", "extras")])
    e = hl7core.ParsePlanExtractor()
    e.bind("OBX", 5, 0)
    e.set_extras(1)
    e.store_message(b, msh("ORU^R01", "C1", ver) + seg("OBX", {1: "1", 2: "NM", 3: "HR", 5: "72.5", 6: "bpm"}))

    def x(sg, field, raw):   # raw bytes as lowercase hex (DES-012)
        return (f'{{"segment":"{sg}","set_id":1,"field":{field},"repetition":-1,"component":-1,"subcomponent":-1,'
                f'"raw":"{raw.encode().hex()}"}}')

    # 72.5 = 1.0010001b * 2^6 -> sign 0, exponent 0x405, mantissa 0x2200000000000 -> 0x4052200000000000
    fields = [("MSH", 1, "|"), ("MSH", 2, "^~\\&"), ("MSH", 3, "LAB"), ("MSH", 4, "HOSP"), ("MSH", 7, "20240315083000"),
              ("MSH", 9, "ORU^R01"), ("MSH", 10, "C1"), ("MSH", 11, "P"), ("MSH", 12, ver), ("OBX", 1, "1"), ("OBX", 2, "NM"),
              ("OBX", 3, "HR"), ("OBX", 6, "bpm")]
    want = '{"value":"4052200000000000","ex":[' + ",".join(x(*f) for f in fields) + "]}\n"
    assert hl7core_testing.canonical_text(b) == want
