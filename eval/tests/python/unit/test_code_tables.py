"""Code dictionaries (ISS-080): tools/codegen/gen_code_tables.py on the synthetic spec of hl7spec_mini.py (hermetic), the recorded warning baseline, and the
committed header. The live-spec checks are opt-in (HL7SPEC_CHECK=1) like the other live tests."""
import os, re, sys
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(ROOT / "tools" / "codegen"))
sys.path.insert(0, str(Path(__file__).resolve().parent))
import gen_code_tables as C  # noqa: E402
import gen_routing_tables as G  # noqa: E402
import hl7spec_mini  # noqa: E402


@pytest.fixture(scope="module")
def sdir(tmp_path_factory):
    return hl7spec_mini.make(tmp_path_factory.mktemp("spec"), extended=True)


@pytest.fixture(scope="module")
def built(sdir):
    return C.build(sdir, G.load_policy())


def codes(t, v, table):
    """(dictionary as a list of code texts, flags) of HL7 table number `table` in version label v."""
    row = next(r for r in t["rows"][t["versions"].index(v)] if r[0] == table)
    first, n = t["lists"][row[1]]
    return [t["strings"][i] for i in t["refs"][first:first + n]], row[2]


def test_classify():  # frugal: verifies ISS-080
    ok = ["NM", "Y", "<=", "<>", "A01", "ISO3166_1", "0", "PhD", "X" * 30, "-", "a1", "OTH.", "HL7-2"]
    bad = {"": "empty", "B C": "space", "D,E": "punct", "(ED)": "punct", "x" * 31: "long", "The": "prose", "of-range": "prose", "data": "prose", "reporting.": "prose",
           "\ttab": "space", "a;b": "punct", "it's": "punct"}
    for c in ok:
        assert C.classify(c) is None, c
    for c, why in bad.items():
        assert C.classify(c) == why, c


def test_dictionaries_per_version(built):  # frugal: verifies ISS-080
    t = built
    assert t["versions"] == ["v23", "v25", "v251", "v26", "v291"]
    assert codes(t, "v251", 125) == (["NM", "ST", "CWE", "TS"], 0)
    assert codes(t, "v25", 125) == (["NM", "ST", "CWE", "TS"], 0)           # the repeated NM keeps its first position
    assert codes(t, "v251", 999) == (["A", "Z9", "<="], 0)                  # defects dropped, order kept
    for v in t["versions"]:
        assert codes(t, v, 136) == (["N", "Y"], 1)                          # tri-state: forced [N, Y]
        assert codes(t, v, 532) == (["N", "Y"], 1)
        assert not any(r[0] in (1, 4, 998) for r in t["rows"][t["versions"].index(v)])   # user-defined and untagged tables are open sets


def test_unique_lists_and_strings_are_shared(built):  # frugal: verifies ISS-080
    t = built
    assert len(set(t["strings"])) == len(t["strings"])
    lists = [tuple(t["refs"][a:a + n]) for a, n in t["lists"]]
    assert len(set(lists)) == len(lists)                                     # identical dictionaries across versions are stored once
    assert sum(len(vr) for vr in t["rows"]) > len(lists)


def test_warnings_report_the_defects_without_failing(built):  # frugal: verifies ISS-080
    w = [x for x in built["warnings"] if x[1] == "0999" and x[0] == "v251"]
    assert sorted(k for _, _, k, _ in w) == ["duplicate", "empty", "long", "prose", "prose", "punct", "punct", "space"]
    assert C.summarize(built["warnings"])["duplicate"] == 5 + 1              # 0999 repeats A in five versions, 0125 repeats NM in 2.5
    assert not [x for x in built["warnings"] if x[1] in ("0125", "0136") and x[0] != "v25"]


def test_field_map(built):  # frugal: verifies ISS-080
    tag = G.tag
    f = dict(built["fields"])
    v = built["versions"]
    allv = sum(1 << i for i in range(len(v)))
    assert f[(tag("OBX"), 2, 125)] == allv
    assert (tag("PID"), 24, 136) in f and (tag("ZZS"), 12, 532) in f and (tag("ZZS"), 13, 999) in f
    assert not any(k[2] == 998 for k in f)                                  # a table without a kind has no field rows
    assert not any(k[0] == tag("PID") and k[1] == 8 for k in f)             # PID-8 is user-defined table 0001


def test_header_is_deterministic_and_complete(built):  # frugal: verifies ISS-080
    h = C.header(built)
    assert h == C.header(built)
    n = len(built["warnings"])
    assert f"kCodeWarningCount = {n};" in h and f"// warnings (suspicious or repeated codes dropped from the dictionaries): {n} " in h
    assert "kCodeVersionCount = 5;" in h and 'kCodeVersions[] = {"v23", "v25", "v251", "v26", "v291"}' in h


# ---- the committed header and the recorded baseline (no spec needed) ----------------------------------------------------------------------------
def test_committed_header_matches_baseline_and_routing_versions():  # frugal: verifies ISS-080
    h = (ROOT / "core/generated/hl7/include/hl7core/generated/hl7/code_tables.hpp").read_text()
    base = yaml.safe_load(C.BASELINE.read_text())
    assert int(re.search(r"kCodeWarningCount = (\d+);", h).group(1)) == base["warnings"] == sum(base["by_kind"].values())
    rv = (ROOT / "core/generated/hl7/include/hl7core/generated/hl7/routing_tables.hpp").read_text()
    assert re.search(r"kCodeVersions\[\] = \{([^}]*)\}", h).group(1) == re.search(r"kPlanRoutingVersions\[\] = \{([^}]*)\}", rv).group(1)   # same order


def test_committed_component_map_maps_msh9_per_version():  # frugal: verifies ISS-410
    h = (ROOT / "core/generated/hl7/include/hl7core/generated/hl7/code_tables.hpp").read_text()
    vers = re.search(r"kCodeVersions\[\] = \{([^}]*)\}", h).group(1).replace('"', "").replace(" ", "").split(",")
    assert len(vers) == 14
    rows = re.findall(r"\{0x([0-9a-f]{8}), (\d+), (\d+), (\d+), 0x([0-9a-f]+)\},", h[h.index("kCodeComponents["):])
    got = {(int(f), int(c)): (int(t), int(m, 16)) for tag, f, c, t, m in rows if int(tag, 16) == G.tag("MSH")}
    # MSH-9.1 is table 0076 and MSH-9.2 table 0003 in every version where that table is closed in the spec (0076: 2.3.1 on, 0003: 2.4 on)
    for comp, table, first in ((1, 76, "v231"), (2, 3, "v24")):
        t, mask = got[(9, comp)]
        assert t == table
        assert [bool(mask >> i & 1) for i in range(len(vers))] == [i >= vers.index(first) for i in range(len(vers))]


# ---- opt-in: the live hl7spec YAML ----------------------------------------------------------------------------------------------------------------
live = pytest.mark.skipif(not os.environ.get("HL7SPEC_CHECK") or not G.find_spec(), reason="live hl7spec check: set HL7SPEC_CHECK=1 (and have the YAML)")


@live
def test_live_warnings_do_not_exceed_the_baseline():  # frugal: verifies ISS-080
    t = C.build(G.find_spec(), G.load_policy())
    base = yaml.safe_load(C.BASELINE.read_text())
    got = C.summarize(t["warnings"])
    assert all(got.get(k, 0) <= n for k, n in base["by_kind"].items()), (got, base["by_kind"])
    assert set(got) <= set(base["by_kind"]), got
    # the real-data versions: 2.6's prose in table 0125 is dropped, the type names stay
    codes26, tri = codes(t, "v26", 125)
    assert "NM" in codes26 and "ST" in codes26 and "The" not in codes26 and not tri
    assert codes(t, "v26", 136) == (["N", "Y"], 1) and codes(t, "v26", 532) == (["N", "Y"], 1)
    assert codes(t, "v23", 332) == (["I", "A"], 0)
    cf = dict(t["components"])   # frugal: verifies ISS-410
    assert cf[(G.tag("MSH"), 9, 1, 76)] == 0x3ffc and cf[(G.tag("MSH"), 9, 2, 3)] == 0x3ff8
