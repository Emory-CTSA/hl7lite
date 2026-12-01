#!/usr/bin/env python
"""Golden generator for the Emory profile parity tests (REQ-021). Run with the repo `.venv` python (it imports the legacy
modules, which need numpy and pandas):

    python tools/codegen/gen_profile_goldens.py [--out eval/tests/fixtures/profile]

Writes location.json, wildcard.json, pid.json, obx.json, vendor.json, time.json and time_zones.json, and the example layer
profiles/sites/emory_examples.yaml. Every expected value is produced by calling the
REAL legacy functions (extract_bed_id, _bed_id_to_wildcard, _lookup_unit_from_bed, extract_pid, extract_signal_name,
extract_signal_uom, and the `_pid_codes` lookup). Inputs are location strings derived from this repository's own
tables (emory/bed_location_mappings.json at tag hl7lite-v0.2.0) and the examples in the legacy comments, plus mutations and seeded random
beds. No patient data. Deterministic: same inputs, same files.

Record format: {"in": "a^b^c", "out": [..]} or {"in": "a^b^c", "error": true}; the file's "set" names the recipe set,
a record may override it. Location inputs are split on `^` into a list exactly as the legacy tokenizer would, and a
single component is passed as a string.
"""
import argparse
import json
import os
import random
import re
import sys
from datetime import datetime
from zoneinfo import ZoneInfo
from collections import Counter

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
import subprocess  # noqa: E402


def _ref_path(version="0.2.0"):
    """The legacy oracle is the hl7lite baseline checkout (build/refs), not the working tree."""
    r = subprocess.run([os.path.join(ROOT, "tools", "hl7lite_ref.sh"), version], capture_output=True, text=True, cwd=ROOT)
    if r.returncode:
        raise SystemExit(f"hl7lite ref {version} unavailable: {r.stderr.strip()[-300:]}")
    return r.stdout.strip().splitlines()[-1]


REF = _ref_path()
sys.path.insert(0, REF)

import logging  # noqa: E402

logging.disable(logging.CRITICAL)  # the legacy code logs errors for unmapped units; not interesting here

from hl7lite import hl7_extractor_common as C  # noqa: E402
from hl7lite import hl7_extractor_obx as O  # noqa: E402
from hl7lite.hl7_datatypes import fix_time, missing_values, parse_time_python  # noqa: E402

MAPPINGS = json.load(open(os.path.join(REF, "emory", "bed_location_mappings.json"), encoding="utf-8"))
WILD = list(MAPPINGS["bed_wildcard_to_unit"])
UNITS = list(MAPPINGS["unit_to_canonical"])
HOSP_KEYS = list(MAPPINGS["hospital_to_canonical"])
CANON_HOSP = sorted({h for h, _ in MAPPINGS["unit_to_canonical"].values()})
HOSPITALS = sorted(set(HOSP_KEYS) | set(CANON_HOSP))
HOSPITAL_NAMES = [h for h in HOSPITALS if h.endswith("Hospital")]

ERRORS = Counter()


def run(fn, *args):
    """-> ("out", value) or ("error", exception class name)."""
    try:
        return "out", fn(*args)
    except Exception as e:  # noqa: BLE001  any legacy failure is an error golden
        ERRORS[type(e).__name__] += 1
        return "error", type(e).__name__


def rec(inp, kind_val, as_list=True):
    kind, val = kind_val
    if kind == "error":
        return {"in": inp, "error": True}
    return {"in": inp, "out": list(val) if as_list else val}


def owner(inp, kind_val, expected, tag):
    """ISS-142 (W7): the recipes are total over standard field shapes. `expected` is the owner rule written here (not the
    legacy oracle); where it differs from the legacy result the case keeps `legacy` and is tagged `diff` (DV id)."""
    base = rec(inp, kind_val)
    if base == {"in": inp, "out": expected}:
        return base
    c = {"in": inp, "out": expected, "diff": tag}
    c["legacy"] = "error" if base.get("error") else base["out"]
    return c


# ---- bed ids ---------------------------------------------------------------------------------------------------------

def wild_beds(key):
    """Sample bed ids for a wildcard key: ?? -> digits, ? -> a digit."""
    outs = set()
    for two in ("01", "23", "7"):
        outs.add(key.replace("??", two).replace("?", "1"))
    outs.add(key)
    return sorted(outs)


GENERIC_BEDS = [
    "B462-01", "T434", "T434-01", "G505", "ICU7", "ICU 7", "ICU231", "CV12", "CVICU4", "CV1", "ICU", "ER12-01", "ER12",
    "PA05-01", "PA05", "NICU1-02", "NICU2A", "NICU21A", "NICU3B", "EMS3", "EMSH", "12", "7", "21", "2035", "L1",
    "4107-06", "4107-6", "4108-01", "3107-04", "PICU L10", "PICU L7", "PICU L110", "NLIC", "N28", "EDH2", "ED 12",
    "IC15-01", "IC15", "D2 01", "x", "", "A1", "AB12", "a12-01", "Z999", "Q1234", "T4A", "E512-01", "G413",
]
WILD_BEDS = sorted({b for k in WILD for b in wild_beds(k)})
BED_POOL = GENERIC_BEDS + WILD_BEDS

SPECIAL_LOCATIONS = [  # quoted in the legacy comments (hl7_extractor_common.py) and docs
    "EUHM^PICU L10", "EUHM^PICU L110", "EUHM^4107-6", "EUHM^4107-06", "EUHM^4108-01", "NLIC^2035", "POHA^11",
    "NLPACU^21", "G5ICU^G505", "EUHM^4107-06", "ESJH-ANES-CART-AD^^^^^^^^MON", "ESJH-ANES-CART-AE^^^^^^^^ANES",
    "EUH-4TN-T434^^^^^^^^MON", "10001217^EUH T444^T444-01^EUH^^^^^MON", "EJCH-3S-IC01", "EUH-4TN-T434",
    "ESJH-ANES-CART-AD", "EUHM-4107-01", "WH-TEST", "WH-TEST^^^^^^^^MON", "ICU^^ICU 7^Emory Johns Creek Hospital",
    "ED^^EDH2^Emory St Joseph's Hospital", "PV1||I|ARU^^ARU5^Emory St Joseph's Hospital|".split("|")[3],
    "ICUW^^ICU231^Emory St Joseph's Hospital", "10001021^EUH B462^B462-01^10001", "10001029^EUH ED 21^21^10001",
    "ICU^ICU 17^17^1", "10007004^X^CV12^10001", "10007004^X^288^10001", "10007004^X^cv5^10001",
    "10001021^EUH B471^B471-01^10001^R^^^^EUH 4B NORTH^^DEPID",
    "10001029^EUH ED CDU 13^CDU 13^10001^R^^^^EUH EMERGENCY^^DEPID",
    "10001041^EUH E512^E512-01^10001^R^^^^EUH 5E ICU^^DEPID", "10001056^EUH G505^G505-01^10001^R^^^^EUH 5G ICU^^DEPID",
    "10006013^EJCH IC15^IC15-01^EJCH^^^^^C6", "PACU^^12^Emory Johns Creek Hospital",
    "PACU^^12^Emory St Joseph's Hospital", "PACU^^12^Some Other Hospital", "ED^^ED12^Emory Johns Creek Hospital",
    "ED^^ER12^Emory St Joseph's Hospital", "ED^^X^Emory St Joseph's Hospital", "V EUH^ICU 1", "EUH ICU^1",
]


def build_location_inputs(rng):
    ins = []

    def add(s):
        ins.append(s)

    unit_beds = {u: [BED_POOL[(i * 7 + j * 13) % len(BED_POOL)] for j in range(4)] + ["B462-01", "T434", "21"]
                 for i, u in enumerate(UNITS)}
    for u in UNITS:
        h = MAPPINGS["unit_to_canonical"][u][0]
        for b in unit_beds[u]:
            add(f"10001021^EUH {b}^{b}^{h}^R^^^^{u}^^DEPID")                       # Epic 11
            add(f"{u}^^{b}^{HOSPITAL_NAMES[hash_i(u + b) % len(HOSPITAL_NAMES)]}")  # sjjc 4, Hospital suffix
            add(f"{u}^^{b}^{h}")                                                    # 4, no suffix: unit form
            add(f"{u}^^{b}^{h}^R")                                                  # 5
            add(f"{u}^{b}")                                                         # euh 2, unit form
            add(f"{u}^{b}^{b}^1")                                                   # sjjc plain
            add(f"{h}-{u}-{b}")                                                     # string 1
            add(f"{h}^{b}")                                                         # euh 2, hospital form
            add(f"{u}^ROOM^{b}^{h}^^^^^MON")                                        # neuron 9, not 100/CART: error
            add(f"100{abs(hash_i(u)) % 100000:05d}^EUH {b}^{b}^{h}^^^^^MON")        # neuron 9 with 100...
    # unit keys that are department numbers or look like them
    for u in UNITS:
        for b in ("CV12", "cv5", "288", "B462-01", "ICU231"):
            for h in ("10001", "EUH", "Emory Johns Creek Hospital"):
                add(f"{u}^^{b}^{h}")
                if u.startswith("100"):
                    add(f"{u}^ROOM^{b}^{h}^^^^^MON")
    # hospital keys
    for h in HOSPITALS:
        for b in BED_POOL[:: max(1, len(BED_POOL) // 40)]:
            add(f"{h}^{b}")
            add(f"{h}-ICU-{b}")
            add(f"10001029^R^{b}^{h}")
        for u in ("PACU", "ED", "ICU", "ARU", "ICUW", "CVICU", "10007004", "WH", "V EUH", "EUH 4G ICU"):
            for b in ("12", "ICU231", "CV12", "CV1", "ICU", "EDH2", "ED12", "ER12", "ICU 7", "CVICU4", "L110", "B462-01"):
                add(f"{u}^^{b}^{h}")
    # wildcard keys
    for w in WILD:
        for b in wild_beds(w):
            for h in ("EUH", "EUHM", "EJCH", "ESJH", "EDH", "10001", ""):
                add(f"{h}^{b}")
            add(f"EUH-{b}")
            add(f"EUH-ICU-{b}")
            add(f"EJCH-{b}-X1")
            add(f"EUH-{b}-01")
            add(f"ED^^{b}^Emory Johns Creek Hospital")
            add(f"ED^^{b}^Emory St Joseph's Hospital")
            add(f"ICU^^{b}^Emory Johns Creek Hospital")
            add(f"^^{b}^")
            add(f"10001021^EUH {b}^{b}^10001^R^^^^^^DEPID")
            add(f"10001021^EUH {b}^{b}^10001^R^^^^V EUH^^DEPID")
            add(f"XX^{b}")
    # string forms
    for s in ("EJCH-3S-IC01", "EUH-4TN-T434", "EUH-4TN-T4A1", "ESJH-ANES-CART-AD", "ESJH-ANES-CART", "ESJH-ANES-CART-",
              "EUHM-4107-01", "EUHM-4107-1", "EUHM-4107", "A--B", "A-4-B", "A-4B-B", "A-45-B", "A-45B-B-C", "-4107-01", "--",
              "-", "A-B", "A-B-C-D", "A-B-CART-D", "X-Y-CART-D-E", "X-Y-Z", "X-Y-Z1", "X-Y-A123", "X-Y-A1234", "X-Y-a123",
              "WH-TEST", "wh-test", "WH-TEST2", "WH-TEST-1", "EUH-5E ICU-E512", "EUH-12-ER12", "EUH-12-PA05-01",
              "EUH-28-288", "EUH-28-29", "EUH-5G-G505"):
        add(s)
        add(f"{s}^^^^^^^^MON")
    ins.extend(SPECIAL_LOCATIONS)
    # seeded random shapes
    alphabet = ["EUH", "EUHM", "EJCH", "ESJH", "ICU", "ED", "PACU", "CV", "NICU", "ER", "PA", "T4", "B4", "EMS", "N", "L",
                "-", "-", " ", "01", "02", "12", "07", "123", "A", "B", "1", "9", "100", "4107", "4TN", "CART", "V ", "Hospital"]
    for _ in range(3500):
        n = rng.choice([1, 2, 2, 4, 4, 5, 9, 9, 11, 3, 6])
        comps = ["".join(rng.choice(alphabet) for _ in range(rng.randint(0, 4))) for _ in range(n)]
        if n == 11 and rng.random() < 0.7:
            comps[10] = "DEPID"
        if n in (4, 5, 9) and rng.random() < 0.3:
            comps[3] = comps[3] + "Hospital"
        if n in (4, 5, 9) and rng.random() < 0.3:
            comps[0] = "100" + comps[0]
        if n == 9 and rng.random() < 0.3:
            comps[0] = "EUH-" + rng.choice(["4TN", "ICU", "28"]) + "-" + rng.choice(["T434", "CART-AD", "A12", "288"])
        add("^".join(comps))
    # mutations of valid shapes: truncated, extra component, empty component
    base = list(dict.fromkeys(ins))
    for s in rng.sample(base, min(1000, len(base))):
        add(s[: max(0, len(s) - rng.randint(1, 4))])
        add(s + "^x")
        add(s.replace("^", "^^", 1))
        add("^" + s)
    add("")
    add("^")
    add("^^")
    return list(dict.fromkeys(ins))


def hash_i(s):
    h = 0
    for c in s:
        h = (h * 131 + ord(c)) % 1000003
    return h


# frugal: REQ-021
def legacy_location(s):
    arg = s.split("^") if "^" in s else s
    return run(C.extract_bed_id, arg)


PACU_UNIT = {"Emory Johns Creek Hospital": "EJCH_PACU", "Emory St Joseph's Hospital": "ESJH_PACU"}


# frugal: ISS-023
def owner_location(s):
    """ISS-023 (owner 2026-11-30, DV-46): a PACU bed in the hospital-suffix form (PACU^^bed^<Johns Creek | St Joseph's>)
    is a bed of the hospital's PACU unit, bed kept: the legacy result for the same value with the unit EJCH_PACU or
    ESJH_PACU (legacy prefixed the bed with JC/SJ and lost hospital and unit). None for every other input."""
    cs = s.split("^")
    if len(cs) in (4, 5) and cs[0] == "PACU" and cs[3] in PACU_UNIT:
        return legacy_location("^".join([PACU_UNIT[cs[3]]] + cs[1:]))
    return None


def location_case(s):
    """The location.json record: the legacy result, or the owner rule tagged `diff` with the legacy result kept."""
    legacy = legacy_location(s)
    want = owner_location(s)
    if want is None or want == legacy:
        return rec(s, legacy)
    c = rec(s, want) | {"diff": "DV-46"}
    c["legacy"] = "error" if legacy[0] == "error" else list(legacy[1])
    return c


# ---- the other files -------------------------------------------------------------------------------------------------

def build_wildcard_cases(rng):
    beds = list(BED_POOL)
    beds += UNITS[:60] + [f"{h}01" for h in ("ER", "PA", "ED", "NICU", "EMS")]
    chars = ["ER", "PA", "NICU", "EMS", "T", "B", "E", "N", "C", "V", "0", "1", "2", "4", "9", "-", "A", "B", "-01", "-02", " ", "??", "x"]
    for _ in range(3000):
        beds.append("".join(rng.choice(chars) for _ in range(rng.randint(0, 6))))
    beds = [b for b in dict.fromkeys(beds) if "^" not in b]
    cases = []
    for b in beds:
        cases.append(rec(b, run(lambda x: [C._bed_id_to_wildcard(x)], b)) | {"set": "bed_wildcard"})
        cases.append(rec(b, run(lambda x: [C._lookup_unit_from_bed(x, missing_values[str])], b)) | {"set": "unit_from_bed"})
    return cases


def build_pid_cases():
    def pid_fields(f3="MRN", f5="X", f18="V"):
        p = ["PID"] + [""] * 20
        p[3], p[5], p[18] = f3, f5, f18
        return p

    def val(s):
        return s.split("^") if "^" in s else s

    cases = []
    ins3 = ["", "I", "MRN0000001", "MRN0000002^^^A^MR", "I^^^A^MR", "^^^A^MR", "a^b", "a^b^c", "a^b^c^d", "a^b^c^d^e^f", "a^b^c^d^e^f^g", "^",
            "123^^^HOSP^MR^FAC", "123^^^HOSP^MR^FAC^G^H^I", "I^^^A^MR^X"]
    ins5 = ["", "TESTPATIENT", "TESTPATIENT^SYNTHETIC^^^^^L", "TESTPATIENT^ONE", "A^B^C^D^E^F^G", "A^B^C", "A^B^C^D", "A^B^C^D^E^F", "A^B^C^D^E^F^G^H", "^^^^^^U", "^",
            "DOE^JANE^Q", "DOE^JANE^Q^JR", "A^B^C^D^E^F^G^H^I^J^K^L^M^N", "A^B^C^D^E^F^G^H^I^J^K^L^M^N^O"]
    ins18 = ["", "ACC0000001", "V1^^^A^B", "^^^A^B", "V1^a", "V1^a^b", "V1^a^b^c", "V1^a^b^c^d^e", "a^b^c^d^e^f^g", "^"]
    for s in ins3:
        k, v = run(lambda x: [C.extract_pid(pid_fields(f3=val(x)), [])[0]], s)
        cs3 = s.split("^")
        want3 = [""] if (len(cs3) == 1 and cs3[0] in ("", "I")) else [cs3[0]]  # ISS-142: c1 for any component count
        cases.append(owner(s, (k, v), want3, "DV-42") | {"set": "pid_3"})
    for s in ins5:
        k, v = run(lambda x: [C.extract_pid(pid_fields(f5=val(x)), [])[3], C.extract_pid(pid_fields(f5=val(x)), [])[2]], s)
        cs5 = s.split("^")  # ISS-142: 1..14 components give family c1, given c2
        if len(cs5) > 14:
            cases.append(rec(s, (k, v)) | {"set": "pid_5"})
        else:
            cases.append(owner(s, (k, v), [cs5[0], cs5[1] if len(cs5) > 1 else ""], "DV-29") | {"set": "pid_5"})
    for s in ins18:
        k, v = run(lambda x: [C.extract_pid(pid_fields(f18=val(x)), [])[1]], s)
        cases.append(rec(s, (k, v)) | {"set": "pid_18"})
    return cases


def build_obx_cases():
    def obx(f3=None, f6=None):
        o = ["OBX"] + [""] * 21
        if f3 is not None:
            o[3] = f3
        if f6 is not None:
            o[6] = f6
        return o

    cases = []
    # OBX.3 as a list (the legacy code raises for a plain string); one component is a one-element list
    ins3 = ["27^^CAPSULE", "67933^MDC_ATTR_PT_NAME_GIVEN^MDC", "1930^^CAPSULE", "3185^^CAPSULE", "A", "", "A^B", "^B", "A^", "^^CAPSULE",
            "^^", "A^B^C", "A^B^C^D", "a^b^c^d^e", "150456^MDC_PRESS_BLD_NONINV_SYS^MDC", "5^x^CAPSULE", "MDC_ECG_ELEC_POTL_II^^", "x^y^",
            "27^^CAPSULE^ALT^Alt text^L", "150456^MDC_PRESS_BLD_NONINV_SYS^MDC^1^x^y^z"]
    for s in ins3:
        k, v = run(lambda x: list(O.extract_signal_name(obx(f3=x.split("^")))), s)
        cs3 = s.split("^")
        if len(cs3) >= 4:  # ISS-142: 4+ components use c1..c3 as the 3-component form
            code = f"{cs3[2]}:{cs3[0]}"
            cases.append(owner(s, (k, v), [cs3[1] or code, code], "DV-43") | {"set": "obx_3"})
        else:
            cases.append(rec(s, (k, v)) | {"set": "obx_3"})
    # OBX.6: a string without separators is one component (the legacy type is list of str: the string becomes [s])
    ins6 = ["", "mmHg", "^mmHg^UCUM", "mmHg^UCUM", "a^b^c^d", "^^", "%", "bpm^^", "^bpm^", "x^y^z", "^^^", "mg^^^x^y"]
    for s in ins6:
        arg = s.split("^") if "^" in s else s
        k, v = run(lambda x: [O.extract_signal_uom(obx(f6=x))], arg)
        cs6 = s.split("^")  # ISS-142 / O-3 default: c2 when non-empty, else c1
        cases.append(owner(s, (k, v), [cs6[0] if len(cs6) == 1 else (cs6[1] or cs6[0])], "DV-44") | {"set": "obx_6"})
    return cases


# frugal: REQ-018
def build_vendor_cases():
    sources = [
        "BlinkA_5.2.0.3_TwitchView_Blink Device Company", "DatexA_5.2.17.1_CARESCAPE B850_Datex",
        "DatexA_5.3.20.34_CARESCAPE B850_Datex", "DatexOhmedaCom_5.1.11.1_Aisys CS2_Datex", "DragerMedibus_5.3.22.12_Apollo_Dr",
        "GECarescapeC_5.4.0.33_Carescape Connect_GE Healthcare", "InvivoB_5.1.6.5_Expression IP5_Invivo",
        "MasimoD_5.3.4.6_Root_Masimo", "PhilipsDataExport_5.3.19.21_IntelliVue MX750_Philips Medical Systems",
        "PhilipsDataExport_5.3.19.21_IntelliVue MX800_Philips Medical Systems",
        "PhilipsL_5.4.1.16_IntelliVue Information Center (IIC) iX (HSOI)_Philips Medical Systems",
        "PhilipsL_5.4.3.30_IntelliVue Information Center (IIC) iX (HSOI)_Philips Medical Systems",
        "SomaneticsA_5.3.5.9_InVos Cerebral/Somatic Oximeter 5100C_Somanetics", "SorinA_5.2.2.12_S5_Sorin",
        "GEUnityIS_1.0_Unity_GE Healthcare", "GEUnityISX", "GECarescap", "GECarescape", "PhillipsIIC_1", "PhilipsL", "Philips", "", "X",
    ]

    def intended_key(s):  # the table the legacy author meant for this source
        if s.startswith("GECarescape"):
            return "GECarescap"
        if s.startswith("GEUnityIS"):
            return "GEUnityIS"
        if s.startswith("PhilipsL_"):
            return "PhillipsI"
        return "defaultcodes"

    roles = ["mrn", "account", "visit", "first_name", "last_name", "middle_initial", "name"]
    cases = []
    for s in sources:
        legacy = O._pid_codes.get(s[:9], O._pid_codes["defaultcodes"])
        intended = O._pid_codes[intended_key(s)]
        cases.append({
            "obr21": s,
            "legacy": {r: legacy.get(r, "") for r in roles},
            "expect": {r: intended.get(r, "") for r in roles},
            "deliberate": legacy is not intended,
        })
    return cases


EXAMPLE_LOCATIONS = [  # (id, PV1.3): one or more per shape; expected values come from the legacy code (ISS-023 aside)
    ("epic_ward", "10001021^EUH B462^B462-01^10001^R^^^^EUH 4B NORTH^^DEPID"),
    ("epic_icu", "10001041^EUH E512^E512-01^10001^R^^^^EUH 5E ICU^^DEPID"),
    ("epic_not_depid", "10001021^EUH B462^B462-01^10001^R^^^^EUH 4B NORTH^^XXXXX"),
    ("neuron_100", "10001217^EUH T444^T444-01^EUH^^^^^MON"),
    ("neuron_100_hospital", "10001217^EUH T444^T444-01^Emory Johns Creek Hospital^^^^^MON"),
    ("neuron_cart", "ESJH-ANES-CART-AD^^^^^^^^MON"),
    ("neuron_4tn", "EUH-4TN-T434^^^^^^^^MON"),
    ("neuron_other", "X^Y^Z^W^^^^^MON"),
    ("sj_icu_suffix", "ICU^^ICU 7^Emory Johns Creek Hospital"),
    ("sj_ed", "ED^^EDH2^Emory St Joseph's Hospital"),
    ("sj_pacu_jc", "PACU^^12^Emory Johns Creek Hospital"),
    ("sj_pacu_sj", "PACU^^12^Emory St Joseph's Hospital"),
    ("sj_icuw", "ICUW^^ICU231^Emory St Joseph's Hospital"),
    ("sj_aru", "ARU^^ARU5^Emory St Joseph's Hospital"),
    ("sj_cv_short_bed", "CV^^CV1^Emory St Joseph's Hospital"),
    ("sj_dept", "10001021^EUH B462^B462-01^10001"),
    ("sj_dept_cvpods", "10007004^X^CV12^10001"),
    ("sj_dept_cvicu", "10007004^X^288^10001"),
    ("sj_plain", "ICU^ICU 17^17^1"),
    ("euh_picu_two", "EUHM^PICU L10"),
    ("euh_picu_three", "EUHM^PICU L110"),
    ("euh_icu41_short", "EUHM^4107-6"),
    ("euh_icu41", "EUHM^4107-06"),
    ("euh_hospital_bed", "EUHM^T434"),
    ("euh_nlic", "NLIC^2035"),
    ("euh_poha", "POHA^11"),
    ("euh_nlpacu", "NLPACU^21"),
    ("euh_unit_bed", "G5ICU^G505"),
    ("euh_unit_bed_4g", "4G^G505"),
    ("str_three", "EJCH-3S-IC01"),
    ("str_four_tn", "EUH-4TN-T434"),
    ("str_digit_unit", "EUHM-4107-01"),
    ("str_wh_test", "WH-TEST"),
    ("str_cart", "ESJH-ANES-CART-AD"),
    ("str_empty_unit", "A--B"),
    ("str_one_digit_unit", "A-4-B"),
    ("empty", ""),
    ("three_components", "a^b^c"),
]
EXAMPLE_WILDCARDS = [("wild_room", "T434-01"), ("wild_room_plain", "T434"), ("wild_ed_prefix", "ER12-01"),
                     ("wild_pa", "PA05-01"), ("wild_ed_bad", "ER12"), ("wild_nicu", "NICU1-02"),
                     ("wild_nicu_letter", "NICU2A"), ("wild_ems", "EMS3"), ("wild_other", "4107-06"),
                     ("wild_room_bad", "T434-02")]


# frugal: REQ-039
def write_examples(path):
    """profiles/sites/emory_examples.yaml: executable examples (REQ-039) whose expected values the legacy code produced."""
    q = json.dumps
    out = ["# GENERATED by tools/codegen/gen_profile_goldens.py from the legacy Python. Do not edit by hand.",
           "# Executable examples of profiles/sites/emory.yaml (hl7core-profile examples); one or more per PV1.3 shape.",
           "examples:"]
    for i, s in EXAMPLE_LOCATIONS:
        kind, val = owner_location(s) or legacy_location(s)  # ISS-023: sj_pacu_jc, sj_pacu_sj follow the owner rule
        if kind == "error":
            out.append(f"  - {{id: {i}, set: pv1_3, in: {q(s)}, code: rule_failed}}")
        else:
            h, u, b = val
            out.append(f"  - {{id: {i}, set: pv1_3, in: {q(s)}, out: {{hospital: {q(h)}, unit: {q(u)}, bed: {q(b)}}}}}")
    for i, s in EXAMPLE_WILDCARDS:
        kind, val = run(C._bed_id_to_wildcard, s)
        if kind == "error":
            out.append(f"  - {{id: {i}, set: bed_wildcard, in: {q(s)}, code: rule_failed}}")
        else:
            out.append(f"  - {{id: {i}, set: bed_wildcard, in: {q(s)}, out: {{wild: {q(val)}}}}}")
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        f.write("\n".join(out) + "\n")
    return len(EXAMPLE_LOCATIONS) + len(EXAMPLE_WILDCARDS)

# ---- timestamps (REQ-020) --------------------------------------------------------------------------------------------
# Legacy parse_time_python(fix_time(s), as_epoch_ns=True) over generated timestamps (no real data). Documented
# differences of the C++ parser (core/parse/parsers/include/hl7core/parse/parsers/time.hpp) are tagged "diff" with what C++ must return instead.

NY = "America/New_York"
TIME_OFFSETS = ["", "+0000", "-0400", "-0500", "+0530", "+0100", "-1200", "+1400", "+0545", "-0359", "-0401",
                "-0459", "-0501", "-0301", "+0359", "+0001", "+2400", "+0060", "+2359", "-0000",
                "-0259", "+0259", "-0544", "+0544", "+0546", "-0302", "+0010", "+0105", "-0430", "-0415", "+0615", "-0338",
                "+2345", "-2346", "+2301", "+0014", "-0016"]
TIME_FRACS = ["", ".5", ".123456", ".123456789", ".1234567891", "."]
TIME_DATES = ["20240101", "20240229", "20230229", "20000229", "19000229", "20241231", "20240310", "20241103",
              "20230312", "20231105", "20240431", "20240001", "20241301", "20240100", "20240132", "00000101",
              "00010101", "16000101", "16780101", "17000101", "19700101", "19691231", "22620101", "22610101", "20380119"]
TIME_TIMES = ["000000", "120000", "235959", "015959", "020000", "023000", "025959", "030000", "003000", "010000",
              "013000", "240000", "236000", "235960", "235961", "126000"]


def snap_str(s):
    """(string, bad): the string with its offset snapped to the nearest 15-minute multiple when within 1 minute (the
    Emory profile repair rule, tolerance 1), or bad=True when the offset is off the grid by more or snaps to 24 h."""
    m = re.fullmatch(r"(\d{14}(?:\.\d{1,9})?)([+-])(\d\d)(\d\d)", s)
    if not m or int(m.group(3)) > 23 or int(m.group(4)) > 59:
        return s, False
    mag = int(m.group(3)) * 60 + int(m.group(4))
    r = mag % 15
    if r == 0:
        return s, False
    near = r if r <= 7 else 15 - r
    if near > 1 or mag + (15 - r if r > 7 else -r) >= 1440:
        return s, True
    mag += 15 - r if r > 7 else -r
    return f"{m.group(1)}{m.group(2)}{mag // 60:02d}{mag % 60:02d}", False


def legacy_time(s):
    try:
        return "out", int(parse_time_python(fix_time(s), as_epoch_ns=True))
    except Exception as e:  # noqa: BLE001
        ERRORS[type(e).__name__] += 1
        return "error", None


def offset_minutes(s, ns, zone):
    """Applied offset, from the string's own offset or from zoneinfo for the local zone (independent of the parser)."""
    m = re.search(r"([+-])(\d\d)(\d\d)$", s)
    if len(s) >= 5 and s[-5] in "+-" and m:
        v = int(m.group(2)) * 60 + int(m.group(3))
        return -v if m.group(1) == "-" else v
    loc = datetime.fromtimestamp(ns // 10**9, ZoneInfo(zone))
    return int(loc.utcoffset().total_seconds() / 60)  # truncates toward zero for pre-1883 LMT offsets (seconds)


def gap_or_fold(s, zone):
    """'gap' / 'fold' for an offset-less local time in `zone` inside a DST gap or fold, else None."""
    if not re.fullmatch(r"\d{14}(\.\d+)?", s):
        return None
    try:
        d = datetime.strptime(s[:14], "%Y%m%d%H%M%S")
    except ValueError:
        return None
    z = ZoneInfo(zone)
    a, b = d.replace(tzinfo=z, fold=0), d.replace(tzinfo=z, fold=1)
    if a.utcoffset() != b.utcoffset():
        # fold=0 and fold=1 differ: a gap (the round trip moves the wall clock) or a fold (round trip is stable)
        rt = a.astimezone(ZoneInfo("UTC")).astimezone(z).replace(tzinfo=None)
        return "fold" if rt == d else "gap"
    return None


def gap_fold_value(s, zone):
    """ISS-119: (ns, off) of an offset-less gap or fold local time as TimeParser::parse returns it: zoneinfo fold=0, i.e. the
    first occurrence in a fold and, in a gap, the offset before it (the wall clock shifted forward by the gap)."""
    d = datetime.strptime(s[:14], "%Y%m%d%H%M%S").replace(tzinfo=ZoneInfo(zone), fold=0)
    frac = int((s[15:] + "000000000")[:9]) if len(s) > 15 else 0
    ns = int(d.timestamp()) * 10**9 + frac
    return ns, offset_minutes(s, ns, zone)


def time_case(s, zone=NY):
    kind, ns = legacy_time(s)
    run_len = len(re.match(r"\d*", s).group(0))
    c = {"in": s}
    # S1d: 4, 6, 8, 10 and 12 digits (YYYY .. YYYYMMDDHHMM) are DT / short DTM: the start of the period; odd lengths stay errors
    if run_len in (4, 6, 8, 10, 12):
        full = time_case(s[:run_len] + "0101000000"[run_len - 4:] + s[run_len:], zone)
        full["in"] = s
        return full
    if kind == "error":
        code = gap_or_fold(s, zone)
        if code:  # legacy raised; TimeParser resolves (ISS-119)
            gns, goff = gap_fold_value(s, zone)
            c.update(diff=code, ns=gns, off=goff)
            return c
        c["error"] = True
        return c
    if run_len < 14:
        c.update(diff="short", legacy_ns=ns, error=True, code="too_short")
        return c
    if re.fullmatch(r"(\d{4})(0630|1231)235960(.*)", s) and not s[14:15].isdigit():
        # ISS-136 (owner rule, written here, not from the legacy oracle): 23:59:60 on 06-30 / 12-31 is next-day 00:00:00
        y = int(s[:4])
        nxt = f"{y}0701" if s[4:8] == "0630" else f"{y + 1:04d}0101"
        c = time_case(nxt + "000000" + s[14:], zone)
        c["in"] = s
        c.pop("legacy_ns", None)
        c["diff"] = "leap_second"
        return c
    if re.search(r"\d{12}6[01]", s[:14]) and s[12:14] in ("60", "61"):
        c.update(diff="leap_second", legacy_ns=ns, error=True, code="bad_time")
        return c
    sn, bad = snap_str(s)
    if bad:
        c.update(diff="bad_offset", legacy_ns=ns, error=True, code="bad_offset")
        return c
    if sn != s and sn != fix_time(s):
        k2, ns2 = legacy_time(sn)
        c.update(diff="repair", legacy_ns=ns)
        if k2 == "error":
            c["error"] = True
        else:
            c.update(ns=ns2, off=offset_minutes(sn, ns2, zone))
        return c
    c.update(ns=ns, off=offset_minutes(fix_time(s), ns, zone))
    return c


def build_time_cases(rng):
    seen, out = set(), []

    def add(s):
        if s not in seen:
            seen.add(s)
            out.append(time_case(s))

    for d in TIME_DATES:
        for t in TIME_TIMES:
            for f in TIME_FRACS[:3]:
                for o in ("", "-0400", "+0530"):
                    add(d + t + f + o)
    for o in TIME_OFFSETS:
        for f in TIME_FRACS:
            for base in ("20240101120000", "20230715083015", "20240310013000", "19991231235959", "20400615000000"):
                add(base + f + o)
    for d in ("20160630", "20161231", "20240630", "20240101"):  # ISS-136: leap-second dates and non-dates
        for t in ("235960", "235961", "235859"):
            for f in ("", ".5", ".999999999"):
                for o in ("", "-0500", "+0530"):
                    add(d + t + f + o)
    full = "20240101120000"
    for n in range(0, 14):
        add(full[:n])
        add(full[:n] + "-0400")
    for junk in ["", "-", "+0400", "2024-01-01 12:00:00", "20240101120000Z", "20240101120000 ", " 20240101120000",
                 "20240101120000.5.5", "20240101120000+04", "2024010112000A", "20240101120000+04:00",
                 "20240101120000-04000", "2024010112000000", "20240101120000.-0400", "x" * 30, "20240101120000+ab00",
                 "20240101120000.12345678901", "20240101120000,5"]:
        add(junk)
    for _ in range(600):  # seeded random instants 1990..2040, some with offsets and fractions
        d = datetime(rng.randint(1990, 2040), rng.randint(1, 12), rng.randint(1, 28), rng.randint(0, 23),
                     rng.randint(0, 59), rng.randint(0, 59))
        s = d.strftime("%Y%m%d%H%M%S")
        if rng.random() < 0.4:
            s += "." + "".join(rng.choice("0123456789") for _ in range(rng.randint(1, 9)))
        if rng.random() < 0.5:
            s += rng.choice(TIME_OFFSETS[1:])
        add(s)
    return out


OTHER_ZONES = ["Asia/Kolkata", "Europe/London", "Australia/Lord_Howe", "UTC"]


def build_zone_cases(rng):
    """Offset-less timestamps localised in other zones with the same pandas calls the legacy parser uses."""
    import pandas as pd

    insts = ["20240101120000", "20240715120000", "20240101120000.123456", "20241003232359", "20240331003000",
             "20240331013000", "20240331023000", "20241027003000", "20241027013000", "20241027013001",
             "20240310023000", "20241103013000", "20230401023000", "20231001021500", "19700101000000", "20380119031407"]
    res = {}
    for z in OTHER_ZONES:
        cases = []
        for s in insts:
            fmt = "%Y%m%d%H%M%S.%f" if "." in s else "%Y%m%d%H%M%S"
            try:
                t = pd.to_datetime(s, format=fmt, utc=False, errors="raise", exact=True).tz_localize(ZoneInfo(z))
                ns = int(t.tz_convert("UTC").to_datetime64().astype("int64"))
                cases.append({"in": s, "ns": ns, "off": int(t.utcoffset().total_seconds() / 60)})
            except Exception:  # noqa: BLE001  gap or fold: pandas raises, TimeParser resolves (ISS-119)
                gns, goff = gap_fold_value(s, z)
                cases.append({"in": s, "ns": gns, "off": goff, "diff": gap_or_fold(s, z)})
        res[z] = cases
    return res


def write(path, doc_set, cases):
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        f.write('{"set":' + json.dumps(doc_set) + ',"cases":[\n')
        f.write(",\n".join(json.dumps(c, separators=(",", ":")) for c in cases))
        f.write("\n]}\n")
    return os.path.getsize(path)


# frugal: REQ-021
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=os.path.join(ROOT, "eval", "tests", "fixtures", "profile"))
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    rng = random.Random(20261021)

    loc_in = build_location_inputs(rng)
    loc = [location_case(s) for s in loc_in]
    n_err = sum(1 for c in loc if c.get("error"))
    sz = write(os.path.join(a.out, "location.json"), "pv1_3", loc)
    print(f"location.json: {len(loc)} cases ({n_err} errors), {sz // 1024} KB")

    wc = build_wildcard_cases(rng)
    sz = write(os.path.join(a.out, "wildcard.json"), "bed_wildcard", wc)
    print(f"wildcard.json: {len(wc)} cases ({sum(1 for c in wc if c.get('error'))} errors), {sz // 1024} KB")

    pid = build_pid_cases()
    sz = write(os.path.join(a.out, "pid.json"), "pid_3", pid)
    print(f"pid.json: {len(pid)} cases ({sum(1 for c in pid if c.get('error'))} errors), {sz // 1024} KB")

    obx = build_obx_cases()
    sz = write(os.path.join(a.out, "obx.json"), "obx_3", obx)
    print(f"obx.json: {len(obx)} cases ({sum(1 for c in obx if c.get('error'))} errors), {sz // 1024} KB")

    ven = build_vendor_cases()
    with open(os.path.join(a.out, "vendor.json"), "w", encoding="utf-8", newline="\n") as f:
        f.write('{"cases":[\n' + ",\n".join(json.dumps(c, separators=(",", ":")) for c in ven) + "\n]}\n")
    print(f"vendor.json: {len(ven)} cases ({sum(1 for c in ven if c['deliberate'])} deliberate R-21 deviations)")
    n_ex = write_examples(os.path.join(ROOT, "profiles", "sites", "emory_examples.yaml"))
    print(f"profiles/sites/emory_examples.yaml: {n_ex} examples")
    tc = build_time_cases(rng)
    with open(os.path.join(a.out, "time.json"), "w", encoding="utf-8", newline="\n") as f:
        f.write('{"zone":' + json.dumps(NY) + ',"cases":[\n' + ",\n".join(json.dumps(c, separators=(",", ":")) for c in tc) + "\n]}\n")
    dc = Counter(c.get("diff", "-") for c in tc)
    print(f"time.json: {len(tc)} cases ({sum(1 for c in tc if c.get('error') and 'diff' not in c)} errors, diffs {dict(dc)})")
    zc = build_zone_cases(rng)
    with open(os.path.join(a.out, "time_zones.json"), "w", encoding="utf-8", newline="\n") as f:
        f.write(json.dumps({"zones": zc}, separators=(",", ":"), indent=None).replace('],"', '],\n"') + "\n")
    print(f"time_zones.json: {sum(len(v) for v in zc.values())} cases in {len(zc)} zones")
    print("legacy exceptions:", dict(ERRORS))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
