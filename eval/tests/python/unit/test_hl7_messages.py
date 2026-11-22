"""HL7 v2 message structures (ISS-480): HAPI vs hl7apy cross-check, and the ADT facts the ADT plan (adt-mrg.md) relies on.
Reads the committed YAML under profiles/hl7/hl7_messages/{hapi,hl7apy}/ (made by tools/codegen/gen_hl7_messages.py); no HAPI checkout needed.
Run `python eval/tests/python/unit/test_hl7_messages.py` to print every cross-check difference."""
import fnmatch
import re
import sys
from functools import lru_cache
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[4]
DIR = ROOT / "profiles/hl7/hl7_messages"
VERSIONS = "v23 v231 v24 v25 v251 v26 v27 v28 v281".split()   # v21/v22 have no ADT merge structures; v271, v282 are missing in a source
MERGE_EVENTS = "A34 A35 A36 A39 A40 A41 A42 A44 A47 A50 A51".split()


@lru_cache(None)
def load(lib, v):
    f = DIR / lib / f"{v}.yaml"
    return yaml.safe_load(f.read_text()) if f.is_file() else None


def versions_of(lib):
    return sorted(p.stem for p in (DIR / lib).glob("v*.yaml"))


def structure(v, event, lib="hapi"):
    """Structure name of an ADT event: the event map, else the event's own structure (HAPI 2.3 has one structure per event); None if absent."""
    d = load(lib, v)
    key = f"ADT_{event}"
    name = d["events"].get(key, key)
    return name if name in d["messages"] else None


def items(v, event, lib="hapi"):
    return load(lib, v)["messages"][structure(v, event, lib)]


def walk(its, path=()):
    """Yield (path of group names, item) for every item, depth first."""
    for it in its:
        yield path, it
        if "items" in it:
            yield from walk(it["items"], path + (it["group"],))


def segs(its):
    return [(p, it["seg"]) for p, it in walk(its) if "seg" in it]


def seg_names(its):
    return {s for _, s in segs(its)}


def text(its, names=True):
    o = []
    for it in its:
        mn, mx = it["min"], it["max"]
        if "items" in it:
            s = "{" + (it["group"] + " " if names else "") + text(it["items"], names) + "}"
        else:
            s = it["seg"]
        o.append(("[" + s + "]" if mn == 0 else s) + ("..." if mx == -1 else ""))
    return " ".join(o)


def differences():
    """[(id, detail)] over the versions both sources have. id = '<ver> <STRUCT|EVENT> <kind>'."""
    out = []
    for v in sorted(set(versions_of("hapi")) & set(versions_of("hl7apy"))):
        a, b = load("hapi", v), load("hl7apy", v)
        for s in sorted(set(a["messages"]) | set(b["messages"])):
            if s not in b["messages"]:
                out.append((f"{v} {s} only-hapi", text(a["messages"][s])))
            elif s not in a["messages"]:
                out.append((f"{v} {s} only-hl7apy", text(b["messages"][s])))
            elif text(a["messages"][s], False) != text(b["messages"][s], False):
                out.append((f"{v} {s} content", f"hapi: {text(a['messages'][s])}\n    hl7apy: {text(b['messages'][s])}"))
            elif text(a["messages"][s]) != text(b["messages"][s]):
                out.append((f"{v} {s} group-names", f"hapi: {text(a['messages'][s])}\n    hl7apy: {text(b['messages'][s])}"))
        for k, s in sorted(a["events"].items()):   # hl7apy has no event map: the target must at least exist there
            if s not in b["messages"]:
                out.append((f"{v} {k} event-target-only-hapi", f"{k} -> {s}"))
    return out


@lru_cache(None)
def known():
    d = yaml.safe_load((DIR / "known_differences.yaml").read_text())
    return [(e["id"], e.get("except"), e["reason"]) for e in d["known"]]


def covers(entry, diff_id):
    """An entry is an fnmatch pattern on the id ('<ver> <name> <kind>'), minus an optional 'except' pattern on the structure/event name."""
    pat, exc, _ = entry
    return fnmatch.fnmatchcase(diff_id, pat) and not (exc and fnmatch.fnmatchcase(diff_id.split()[1], exc))


def unlisted():
    return [(i, d) for i, d in differences() if not any(covers(e, i) for e in known())]


def test_every_known_difference_has_a_reason_and_matches():  # frugal: verifies ISS-480
    ids = [i for i, _ in differences()]
    for e in known():
        assert len(e[2].strip()) > 10, e[0]
        assert "\n" not in e[2].strip(), f"reason must be one line: {e[0]}"
        assert any(covers(e, i) for i in ids), f"stale known difference: {e[0]}"


def test_cross_check_hapi_vs_hl7apy():  # frugal: verifies ISS-480
    bad = unlisted()
    for i, d in bad:
        print(f"DIFF {i}\n    {d}")
    assert not bad, f"{len(bad)} unlisted differences (see output; list them with a reason in known_differences.yaml)"


def test_sources_are_stamped():  # frugal: verifies ISS-480
    for lib in ("hapi", "hl7apy"):
        for v in versions_of(lib):
            src = load(lib, v)["source"]
            assert src["library"] and src["files"] and (src.get("commit") or src.get("version")), (lib, v)


# ---- ADT facts (adt-mrg.md, section 1) ----
SINGLE, WITH_PV1, GROUP, GROUP_PV1 = "PID [PD1] MRG", "PID [PD1] MRG PV1", "{PID [PD1] MRG}...", "{PID [PD1] MRG [PV1]}..."
MERGE_SHAPE = {   # event -> shape (envelope MSH [SFT] [UAC] EVN left out, group names and [ARV] left out); A47 differs from 2.7 on (see shape())
    "A34": SINGLE, "A35": SINGLE, "A36": SINGLE, "A50": WITH_PV1, "A51": WITH_PV1,
    "A39": GROUP_PV1, "A40": GROUP_PV1, "A41": GROUP_PV1, "A42": GROUP_PV1, "A44": GROUP,
}


def shape(v, ev):
    return GROUP if ev == "A47" and VERSIONS.index(v) >= VERSIONS.index("v27") else SINGLE if ev == "A47" else MERGE_SHAPE[ev]
ENVELOPE = {"MSH", "SFT", "UAC", "EVN"}


def body(its):
    return [it for it in its if it.get("seg") not in ENVELOPE]


@pytest.mark.parametrize("lib", ["hapi", "hl7apy"])
@pytest.mark.parametrize("v", VERSIONS)
def test_merge_event_shapes(lib, v):  # frugal: verifies ISS-480
    """Where an event exists in a version its shape is the plan's. A44 is a repeating PID [PD1] MRG group (no PV1) in every version, A47 a
    single PID [PD1] MRG until 2.6 and the A44 group from 2.7 (2.7+ adds [ARV] in the group)."""
    if v not in versions_of(lib):
        pytest.skip(f"{lib} has no {v}")
    n = 0
    for ev in MERGE_EVENTS:
        if structure(v, ev, lib) is None:
            continue   # hl7apy has no event map: only canonical structure names resolve; A34-A36 are gone in 2.7+
        n += 1
        assert text(body(items(v, ev, lib)), False).replace(" [ARV]...", "") == shape(v, ev), (v, ev)
    assert n >= 3 or lib == "hl7apy"


def test_merge_event_structure_names():  # frugal: verifies ISS-480
    """Event -> structure, from HAPI's map (2.3: one structure per event; A34-A36 are gone in 2.7+)."""
    want = {
        "v24": dict(A34="ADT_A30", A35="ADT_A30", A36="ADT_A30", A39="ADT_A39", A40="ADT_A39", A41="ADT_A39", A42="ADT_A39",
                    A44="ADT_A43", A47="ADT_A30", A50="ADT_A50", A51="ADT_A50"),
        "v251": dict(A34="ADT_A30", A35="ADT_A30", A36="ADT_A30", A39="ADT_A39", A40="ADT_A39", A41="ADT_A39", A42="ADT_A39",
                     A44="ADT_A43", A47="ADT_A30", A50="ADT_A50", A51="ADT_A50"),
        "v28": dict(A34=None, A35=None, A36=None, A39="ADT_A39", A40="ADT_A39", A41="ADT_A39", A42="ADT_A39",
                    A44="ADT_A44", A47="ADT_A44", A50="ADT_A50", A51="ADT_A50"),
        "v23": {e: f"ADT_{e}" for e in MERGE_EVENTS},
    }
    for v, m in want.items():
        assert {e: structure(v, e) for e in m} == m, v
    # 2.6 equals 2.5; 2.7 and 2.8.1 equal 2.8
    assert {e: structure("v26", e) for e in MERGE_EVENTS} == {e: structure("v251", e) for e in MERGE_EVENTS}
    assert {e: structure("v27", e) for e in MERGE_EVENTS} == {e: structure("v281", e) for e in MERGE_EVENTS} == {e: structure("v28", e) for e in MERGE_EVENTS}


@pytest.mark.parametrize("v", VERSIONS)
def test_patient_group_opens_with_pid_and_holds_mrg_and_pv1(v):  # frugal: verifies ISS-480
    """Every group in a merge structure that holds an MRG opens with a PID; A39 and 2.3 A40..A42 groups also hold PV1, the A43/A44 group does not."""
    for ev in ("A39", "A40", "A41", "A42", "A44", "A45"):
        s = structure(v, ev)
        if s is None:
            continue
        for path, it in walk(items(v, ev)):
            if "group" in it and "MRG" in seg_names(it["items"]):
                first = it["items"][0]
                if first["seg"] == "MRG":   # A45: PID [PD1] {MRG PV1}: the group follows the PID (a move, not in the plan's list)
                    assert ev == "A45" and not path
                    continue
                assert first.get("seg") == "PID" and first["min"] == 1 and first["max"] == 1, (v, ev)
                assert ("PV1" in seg_names(it["items"])) == (ev in ("A39", "A40", "A41", "A42")), (v, ev)
                assert it["max"] == -1 and it["min"] == 1, (v, ev)
        # one MRG per PID: inside the group each of PID and MRG is exactly 1
        for _, it in walk(items(v, ev)):
            if it.get("seg") in ("PID", "MRG"):
                assert (it["min"], it["max"]) == (1, 1), (v, ev, it)


@pytest.mark.parametrize("lib", ["hapi", "hl7apy"])
@pytest.mark.parametrize("v", VERSIONS)
def test_a17_two_pairs(lib, v):  # frugal: verifies ISS-480
    if v not in versions_of(lib):
        pytest.skip(f"{lib} has no {v}")
    its = items(v, "A17", lib)
    assert not any("group" in it for it in its)   # no group: the pairs are by position
    seq = [(it["seg"], it["min"], it["max"]) for it in body(its)]
    pair = [("PID", 1, 1), ("PD1", 0, 1), ("PV1", 1, 1)]   # 2.8: PV1 stays required in A17 (checked below)
    names = [s for s, _, _ in seq]
    assert names.count("PID") == 2 and names.count("PV1") == 2 and names.count("MRG") == 0
    i2 = names.index("PID", 1)
    assert names[0] == "PID" and names[i2] == "PID" and "PV1" in names[:i2] and "PV1" in names[i2:]
    assert seq[0] == pair[0] and seq[i2] == pair[0]
    pv = [s for s in seq if s[0] == "PV1"]
    assert pv == [("PV1", 1, 1)] * 2


@pytest.mark.parametrize("lib", ["hapi", "hl7apy"])
@pytest.mark.parametrize("v", VERSIONS)
def test_evn_once_per_adt_structure(lib, v):  # frugal: verifies ISS-480
    """EVN is a single required top-level segment in every ADT structure (never repeats, never in a group)."""
    if v not in versions_of(lib):
        pytest.skip(f"{lib} has no {v}")
    for name, its in load(lib, v)["messages"].items():
        if not name.startswith("ADT_"):
            continue
        evn = [(p, it) for p, it in walk(its) if it.get("seg") == "EVN"]
        assert len(evn) == 1, (v, name)
        p, it = evn[0]
        assert p == () and (it["min"], it["max"]) == (1, 1), (v, name)


def pv1_events(v, lib="hapi"):
    """ADT events (A01..A62) whose structure holds a PV1."""
    out = []
    for n in range(1, 63):
        ev = f"A{n:02d}"
        if structure(v, ev, lib) and "PV1" in seg_names(items(v, ev, lib)):
            out.append(ev)
    return out


def required_pv1(v, ev):
    """('top' | 'group') where PV1 is required at its level, 'optional' otherwise; None if no PV1."""
    pv = [(p, it) for p, it in walk(items(v, ev)) if it.get("seg") == "PV1"]
    if not pv:
        return None
    return "required" if all(it["min"] == 1 for _, it in pv) and all(not p for p, _ in pv) else "optional"


def test_events_with_pv1_in_v25():  # frugal: verifies ISS-480
    got = pv1_events("v25")
    assert got == EXPECTED_PV1_V25, got


EXPECTED_PV1_V25 = ("A01 A02 A03 A04 A05 A06 A07 A08 A09 A10 A11 A12 A13 A14 A15 A16 A17 A18 A21 A22 A23 A24 A25 A26 A27 A28 A29 A31 A32 A33 "
                    "A37 A38 A39 A40 A41 A42 A45 A50 A51 A52 A53 A54 A55 A60 A61 A62").split()   # PV1 optional only in A24 A37 A39-A42 A45 A60


def test_pv1_event_set_across_versions():  # frugal: verifies ISS-480
    """The v25 set holds from 2.4 to 2.6; 2.3 and 2.3.1 lack A52-A55 and A60-A62; 2.7+ drops A18 (and A34-A36, A30 are gone)."""
    base = set(EXPECTED_PV1_V25)
    for v in ("v24", "v251", "v26"):
        assert set(pv1_events(v)) == base, v
    for v in ("v23", "v231"):
        assert set(pv1_events(v)) == base - set("A52 A53 A54 A55 A60 A61 A62".split()), v
    for v in ("v27", "v28", "v281"):
        assert set(pv1_events(v)) == base - {"A18"}, v
    assert {e for e in pv1_events("v25") if required_pv1("v25", e) == "optional"} == set("A24 A37 A39 A40 A41 A42 A45 A60".split())


def test_pv1_events_per_version_are_stable_for_the_merge_and_move_events():  # frugal: verifies ISS-480
    """Merge/move events with a PV1: A39..A42 (optional, in the group), A50/A51 (required), A45 (in the MERGE_INFO group);
    none for A30/A34/A35/A36/A47 (single PID MRG) and A43/A44 (group without PV1)."""
    for v in VERSIONS:
        for ev in "A39 A40 A41 A42".split():
            if structure(v, ev):
                assert required_pv1(v, ev) == "optional", (v, ev)
        for ev in "A50 A51".split():
            if structure(v, ev):
                assert required_pv1(v, ev) == "required", (v, ev)
        for ev in "A30 A34 A35 A36 A43 A44 A47".split():
            if structure(v, ev):
                assert required_pv1(v, ev) is None, (v, ev)


def test_a12_a13_a11_structures():  # frugal: verifies ISS-480
    """A11 and A12 are the cancel-admit/transfer shape (PID [PD1] PV1 ...); A13 is the full admit shape ADT_A01 (2.4+; own copy in 2.3)."""
    for v in VERSIONS:
        for ev in ("A11", "A12"):
            assert text(body(items(v, ev)), False).startswith("PID [PD1] PV1 [PV2]"), (v, ev)
        assert text(body(items(v, "A13")), False).startswith("PID [PD1]") and "PV1" in text(body(items(v, "A13")), False), v
    assert structure("v23", "A12") == "ADT_A12" and structure("v24", "A12") == "ADT_A09"
    for v in ("v25", "v251", "v26", "v27", "v28", "v281"):
        assert structure(v, "A12") == "ADT_A12", v
    for v in ("v24", "v25", "v28"):
        assert structure(v, "A13") == "ADT_A01" and structure(v, "A11") == "ADT_A09", v


if __name__ == "__main__":
    bad = unlisted()
    allv = differences()
    print(f"{len(allv)} differences, {len(bad)} unlisted")
    for i, d in allv:
        print(("NEW  " if (i, d) in bad else "     ") + i + "\n    " + d)
    sys.exit(1 if bad else 0)
