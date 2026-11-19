"""A tiny synthetic hl7spec YAML directory (versions 2.3, 2.5, 2.5.1, 2.6, 2.9.1) so the generator and report tests do not depend on the live,
still-changing hl7spec files (those are checked by the opt-in eval/tests/python/unit/test_hl7_spec_live.py)."""
import yaml


def _f(seq, name, dt, ln=None, opt="O", reps=1, table=None):
    return {"seq": seq, "name": name, "dt": dt, "len": ln, "opt": opt, "repeats": reps, "table": table}


def _segments(ver, ext=False):
    ts = {"2.3": "TS", "2.5": "TS", "2.5.1": "TS", "2.6": "DTM", "2.9.1": "DTM"}[ver]
    tl = None if ver == "2.9.1" else 26
    cp = "NM" if ver == "2.3" else "CP"
    obx3 = "CWE" if ver in ("2.6", "2.9.1") else "CE"
    segs = {
        "MSH": [_f(1, "Field Separator", "ST", 1), _f(2, "Encoding Characters", "ST", 4), _f(7, "Date/Time of Message", ts, tl), _f(12, "Version ID", "VID", 60)],
        "PID": [_f(1, "Set ID", "SI", 4), _f(3, "Patient Identifier List", "CX", 250), _f(7, "Date/Time of Birth", ts, tl)],
        "PV1": [_f(1, "Set ID", "SI", 4), _f(44, "Admit Date/Time", ts, tl), _f(47, "Total Charges", "NM", 12)],
        "OBX": [_f(1, "Set ID", "SI", 4), _f(2, "Value Type", "ID", 2, table="0125"), _f(3, "Observation Identifier", obx3, 250),
                _f(5, "Observation Value", "varies", 65536)],
        "FT1": [_f(22, "Unit Cost", cp, 12)],
        "DG1": [_f(13, "Diagnosis Priority", "NM", 2), _f(15, "Charge", "CP", 12)],
        "NTE": [_f(1, "Set ID", "SI", 4), _f("1-n", "Comment", "FT", 65536)],
    }
    if ver == "2.9.1":
        segs["ZZZ"] = [_f(1, "Untyped", "", None)]
    if ext:   # fields for the plan tests: composites with nested dates, small integers, closed tables, one segment of every plan type
        segs["PV1"] += [_f(2, "Patient Class", "IS", 1, table="0004"), _f(7, "Attending Doctor", "XCN", 250, reps="*")]
        segs["PV1"].sort(key=lambda f: f["seq"])
        segs["PID"] += [_f(5, "Patient Name", "XPN", 250), _f(8, "Sex", "IS", 1, table="0001"), _f(11, "Address", "XAD", 250), _f(24, "Multiple Birth", "ID", 1, table="0136"),
                        _f(25, "Birth Order", "NM", 2)]
        segs["PID"].sort(key=lambda f: f["seq"])
        segs["OBX"] += [_f(9, "Probability", "NM", 5)]
        segs["OBR"] = [_f(7, "Observation Date/Time", ts, tl)]
        if ver != "2.9.1":
            segs["ZZT"] = [_f(1, "Stamp typed TS", "TS", 26)]   # TS by name even where the 2.6 spec gives TS.1 no type
        segs["ZZS"] = [_f(1, "Comparator", "SN", 36), _f(2, "Quantity", "CQ", 50), _f(3, "Money", "MO", 20), _f(4, "Price", "CP", 50), _f(5, "Time", "TM", 16),
                       _f(6, "Waveform", "NA", 65536), _f(7, "Date", "DT", 8), _f(8, "Coded", obx3, 250, table="0125"), _f(9, "Range", "DR" if ver != "2.9.1" else "DTM", 53),
                       _f(10, "Seq", "SI", 4), _f(11, "Plain", "ST", 20), _f(12, "Expanded Y/N", "ID", 2, table="0532"), _f(13, "Defects", "ID", 3, table="0999"),
                       _f(14, "Untagged", "ID", 1, table="0998")]
    return {name: {"name": name, "fields": fields} for name, fields in segs.items()}


def _datatypes(ver, ext=False):
    nm = {"kind": "primitive", "max_length": 16}
    si = {"kind": "primitive", "max_length": 4}
    if ver == "2.9.1":
        nm["min_length"] = 1
        si["min_length"] = 1
    comp = lambda n, dt, ln=None: {"seq": n, "dt": dt, "len": ln, "opt": "O", "table": None}
    d = {
        "NM": nm, "SI": si, "ST": {"kind": "primitive"}, "ID": {"kind": "primitive"},
        "DT": {"kind": "primitive", "max_length": 8}, "TM": {"kind": "primitive", "max_length": 16}, "DTM": {"kind": "primitive", "max_length": 24},
        "MO": {"kind": "composite", "components": [comp(1, "NM", 16), comp(2, "ID", 3)]},
        "CP": {"kind": "composite", "components": [comp(1, "MO", 21), comp(2, "ID", 2), comp(3, "NM", 16), comp(4, "NM", 16)]},
        "CQ": {"kind": "composite", "components": [comp(1, "NM", 16), comp(2, "ST", 100)]},
        "NA": {"kind": "composite", "components": [comp(n, "NM", 16) for n in (1, 2, 3, 4)]},
        "MA": {"kind": "composite", "components": [comp(n, "NM", 16) for n in (1, 2, 3, 4)]},
        "NR": {"kind": "composite", "components": [comp(1, "NM", 16), comp(2, "NM", 16)]},
    }
    if ver == "2.9.1":
        d["TS"] = {"kind": "withdrawn"}
    else:
        d["TS"] = {"kind": "composite", "components": [comp(1, "DTM", 24), comp(2, "ID", 1)]}
        if ver == "2.6":   # the live 2.6 spec gives the TS components no type
            d["TS"] = {"kind": "composite", "components": [comp(1, ""), comp(2, "")]}
    if ext:
        d["TS"] = {"kind": "primitive", "max_length": 26} if ver == "2.3" else d["TS"]   # a plain string through 2.4
        new = ver == "2.9.1"
        dts = "DTM" if ver in ("2.6", "2.9.1") else "TS"
        pad = lambda n, dt: [comp(i, dt.get(i, "ST")) for i in range(1, n + 1)]
        d["XCN"] = {"kind": "composite", "components": pad({"2.3": 11, "2.5": 23, "2.5.1": 23, "2.6": 23, "2.9.1": 24}[ver], {17: "" if new else "DR", 19: dts, 20: dts})}
        d["XPN"] = {"kind": "composite", "components": pad({"2.3": 8, "2.5": 14, "2.5.1": 14, "2.6": 14, "2.9.1": 15}[ver], {10: "" if new else "DR", 12: dts, 13: dts})}
        d["XAD"] = {"kind": "composite", "components": pad({"2.3": 10, "2.5": 14, "2.5.1": 14, "2.6": 14, "2.9.1": 14}[ver], {12: "" if new else "DR", 13: dts, 14: dts})}
        d["SN"] = {"kind": "composite", "components": [comp(1, "ST"), comp(2, "NM"), comp(3, "ST"), comp(4, "NM")]}
        d["IS"] = {"kind": "primitive"}
        if ver == "2.6":
            d["CWE"] = {"kind": "composite", "components": [comp(n, "ST") for n in range(1, 10)]}
        if new:
            d["CWE"] = {"kind": "composite", "components": [comp(n, "ST") for n in range(1, 10)]}
            d["CE"] = {"kind": "withdrawn"}
        else:
            d["DR"] = {"kind": "composite", "components": [comp(1, "TS"), comp(2, "TS")]}
            d["CE"] = {"kind": "composite", "components": [comp(n, "ST") for n in range(1, 7)]}
    return d


def _tables(ver="2.5.1", ext=False):
    t = lambda name, kind, codes: {"name": name, "kind": kind, "values": [{"code": c, "description": c} for c in codes]}
    d = {"0125": t("Value type", "hl7", ["NM", "ST", "CWE", "TS"]), "0136": t("Yes/no indicator", "hl7", ["Y", "N"]), "0001": t("Administrative Sex", "user", ["F", "M"]),
         "0004": t("Patient class", "user", ["I", "O"])}
    if ext:   # code-table tests: a tri-state table with extra values, a table with the spec defects seen in the live files, one without a kind (2.3)
        d["0532"] = t("Expanded yes/no", "hl7", ["Y", "N", "NA", "ASKU"])
        d["0999"] = t("Defects", "hl7", ["A", "B C", "D,E", "A", "The", "of-range", "(ED)", "x" * 31, "", "Z9", "<="])
        d["0998"] = t("Not tagged", None, ["Q", "R"])
        if ver == "2.5":
            d["0125"]["values"].append({"code": "NM", "description": "repeat"})   # a repeated code
    return d


def make(root, extended=False):
    """Write the mini spec under `root` (a Path) and return it; the layout is the hl7spec one: <root>/<version>/{segments,datatypes,tables}.yaml.
    `extended` adds the composites, tables and fields the routing-plan tests need (the report tests use the plain one)."""
    for ver in ("2.3", "2.5", "2.5.1", "2.6", "2.9.1"):
        d = root / ver
        d.mkdir(parents=True)
        (d / "segments.yaml").write_text(yaml.safe_dump({"version": ver, "segments": _segments(ver, extended)}, sort_keys=False))
        (d / "datatypes.yaml").write_text(yaml.safe_dump({"version": ver, "datatypes": _datatypes(ver, extended)}, sort_keys=False))
        (d / "tables.yaml").write_text(yaml.safe_dump({"version": ver, "tables": _tables(ver, extended)}, sort_keys=False))
    return root
