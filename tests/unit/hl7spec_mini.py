"""A tiny synthetic hl7spec YAML directory (versions 2.3, 2.5.1, 2.9.1) so the generator and report tests do not depend on the live,
still-changing hl7spec files (those are checked by the opt-in tests/unit/test_hl7_spec_live.py)."""
import yaml


def _f(seq, name, dt, ln=None, opt="O", reps=1, table=None):
    return {"seq": seq, "name": name, "dt": dt, "len": ln, "opt": opt, "repeats": reps, "table": table}


def _segments(ver):
    ts = {"2.3": "TS", "2.5.1": "TS", "2.9.1": "DTM"}[ver]
    tl = None if ver == "2.9.1" else 26
    cp = {"2.3": "NM", "2.5.1": "CP", "2.9.1": "CP"}[ver]
    obx3 = "CWE" if ver == "2.9.1" else "CE"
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
    return {name: {"name": name, "fields": fields} for name, fields in segs.items()}


def _datatypes(ver):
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
    return d


def _tables():
    t = lambda name, kind, codes: {"name": name, "kind": kind, "values": [{"code": c, "description": c} for c in codes]}
    return {"0125": t("Value type", "hl7", ["NM", "ST", "CWE", "TS"]), "0136": t("Yes/no indicator", "hl7", ["Y", "N"]), "0001": t("Administrative Sex", "user", ["F", "M"])}


def make(root):
    """Write the mini spec under `root` (a Path) and return it; the layout is the hl7spec one: <root>/<version>/{segments,datatypes,tables}.yaml."""
    for ver in ("2.3", "2.5.1", "2.9.1"):
        d = root / ver
        d.mkdir(parents=True)
        (d / "segments.yaml").write_text(yaml.safe_dump({"version": ver, "segments": _segments(ver)}, sort_keys=False))
        (d / "datatypes.yaml").write_text(yaml.safe_dump({"version": ver, "datatypes": _datatypes(ver)}, sort_keys=False))
        (d / "tables.yaml").write_text(yaml.safe_dump({"version": ver, "tables": _tables()}, sort_keys=False))
    return root
