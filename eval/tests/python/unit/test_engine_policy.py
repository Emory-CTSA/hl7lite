"""Engine policy and the per-version routing tables (REQ-064, DES-044): policy validation, golden plans per version, dedup and widths, determinism, and an
independent reader of the emitted H7FE2 bytes that must agree with the policy-derived answer for every (version, segment, field). Hermetic on the
synthetic spec of hl7spec_mini.py; the opt-in tests at the end (HL7SPEC_CHECK=1) run on the live hl7spec YAML."""
import copy, hashlib, os, random, re, shutil, struct, subprocess, sys
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(ROOT / "tools" / "codegen"))
sys.path.insert(0, str(Path(__file__).resolve().parent))
import gen_routing_tables as G  # noqa: E402
import hl7spec_mini  # noqa: E402

POLICY_TEXT = (ROOT / "tools/codegen/data/engine_policy.yaml").read_text()
M32 = 0xFFFFFFFF


@pytest.fixture(scope="module")
def sdir(tmp_path_factory):
    return hl7spec_mini.make(tmp_path_factory.mktemp("spec"), extended=True)


@pytest.fixture(scope="module")
def pol():
    return G.load_policy()


@pytest.fixture(scope="module")
def built(sdir, pol):
    return G.build_tables(sdir, pol)


def raw():
    return copy.deepcopy(yaml.safe_load(POLICY_TEXT))


# ---- an independent reader of the bytes (written from the layout comment in gen_routing_tables.py, sharing no code with it) ----------------------
def mix(x):
    x = (x * 0x9E3779B1) & M32
    x ^= x >> 15
    x = (x * 0x85EBCA77) & M32
    return x ^ (x >> 13)


def key_of(name):
    return int.from_bytes(name.encode().ljust(4, b"\0"), "little")


class Reader:
    def __init__(self, b):
        assert b[:8] == b"H7FE2\0\0\0" and hashlib.sha256(b[:-32]).digest() == b[-32:]
        self.b = b
        nver, nplan, self.nent, _ = struct.unpack_from("<4H", b, 8)
        po, self.eo, self.pool_off, self.pool_len, vo, self.blocks_off, body, _ = struct.unpack_from("<8I", b, 16)
        assert body == len(b) - 32
        self.plans = []
        for i in range(nplan):
            name = b[po + 20 * i:po + 20 * i + 16].rstrip(b"\0").decode()
            self.plans.append((name,) + struct.unpack_from("<HBB", b, po + 20 * i + 16))
        self.vers = {}
        for i in range(nver):
            o = vo + 32 * i
            self.vers[b[o:o + 16].rstrip(b"\0").decode()] = struct.unpack_from("<IHHIHH", b, o + 16)

    def find(self, off, m, nb, size, key):
        if not m:
            return None
        d = struct.unpack_from("<H", self.b, off + m * size + 2 * (mix(key ^ 0x5BD1E995) % nb))[0]
        at = off + size * (mix((key + d * 0x9E3779B1) & M32) % m)
        return at if struct.unpack_from("<I", self.b, at)[0] == key else None

    def name(self, pid):
        return self.plans[pid][0]

    def field(self, v, seg, n):
        so, sm, snb, _, _, _ = self.vers[v]
        at = self.find(so, sm, snb, 20, key_of(seg))
        if at is None or not 1 <= n <= 96:
            return "none"
        _, fs, hi_base, _, lo, hi = struct.unpack_from("<IHBBQI", self.b, at)
        bit = n - 1
        if bit < 64:
            present, rank = lo >> bit & 1, bin(lo & ((1 << bit) - 1)).count("1")
        else:
            present, rank = hi >> (bit - 64) & 1, hi_base + bin(hi & ((1 << (bit - 64)) - 1)).count("1")
        return self.name(self.b[self.pool_off + fs + rank]) if present else "none"

    def type(self, v, t):
        _, _, _, to, tm, tnb = self.vers[v]
        at = self.find(to, tm, tnb, 5, key_of(t))
        return "none" if at is None else self.name(self.b[at + 4])

    def entries(self, plan):
        _, first, count, _ = next(p for p in self.plans if p[0] == plan)
        return [struct.unpack_from("<4B", self.b, self.eo + 4 * (first + i)) for i in range(count)]

    def flags(self, plan):
        return next(p for p in self.plans if p[0] == plan)[3]


@pytest.fixture(scope="module")
def rd(built):
    return Reader(built["file"])


# ---- the reader agrees with the policy-derived answer for everything ---------------------------------------------------------------------
def test_reader_agrees_with_policy_for_every_field_and_type(sdir, pol, built, rd):  # frugal: verifies REQ-064
    b = G.Builder(sdir, pol)
    n = 0
    for v in b.versions:
        for seg, num, dt, table, plan in b.fields(v):
            assert rd.field(v, seg, num) == (plan if num <= 96 else "none"), (v, seg, num, dt)
            n += 1
        for t in list(pol["types"]) + ["ST", "ZZ", "CWE"]:
            assert rd.type(v, t) == b.type_plan(v, t), (v, t)
        assert rd.field(v, "QQQ", 1) == "none" and rd.field(v, "PID", 99) == "none"
    assert n > 100 and set(rd.vers) == set(b.versions)


@pytest.mark.parametrize("v,seg,n,plan", [
    ("v23", "PID", 7, "dt_whole"), ("v251", "PID", 7, "ts_c1"), ("v291", "PID", 7, "dt_whole"),     # TS is a plain string through 2.4, TS.1 in 2.5, DTM from 2.7
    ("v23", "PV1", 44, "dt_whole"), ("v251", "PV1", 44, "ts_c1"), ("v291", "PV1", 44, "dt_whole"),
    ("v23", "MSH", 7, "dt_whole"), ("v251", "MSH", 7, "ts_c1"), ("v291", "MSH", 7, "dt_whole"),
    ("v23", "PV1", 47, "nm_dec"), ("v251", "PV1", 47, "nm_dec"), ("v291", "PV1", 47, "nm_dec"),      # money in an NM field: override to dec (ISS-098)
    ("v23", "OBX", 2, "code_hl7"), ("v291", "OBX", 2, "code_hl7"),                                    # closed table 0125: code index (pending engine code)
    ("v251", "OBX", 5, "none"), ("v251", "OBX", 3, "none"), ("v251", "OBX", 4, "none"),
    ("v23", "FT1", 22, "nm_f32"), ("v251", "FT1", 22, "cp_dec"), ("v251", "DG1", 15, "cp_dec"),      # the NM override of FT1.22 is for 2.2 only
    ("v23", "PID", 1, "si_u16"), ("v291", "PID", 25, "nm_u16"), ("v251", "PID", 24, "tristate"),
    ("v251", "PID", 8, "none"), ("v251", "PV1", 2, "none"),                                           # open (user) tables are not code-indexed
    ("v23", "PV1", 7, "none"), ("v251", "PV1", 7, "xcn_dates"), ("v291", "PV1", 7, "xcn_dates.c"),    # XCN.19/20 exist in 2.5+, XCN.17 (DR) until 2.6
    ("v23", "PID", 5, "none"), ("v251", "PID", 5, "xpn_dates"), ("v291", "PID", 5, "xpn_dates.c"),
    ("v23", "PID", 11, "none"), ("v251", "PID", 11, "xad_dates"), ("v291", "PID", 11, "xad_dates.c"),
    ("v251", "ZZS", 1, "sn_cmp"), ("v251", "ZZS", 2, "cq_f32"), ("v251", "ZZS", 3, "mo_dec"), ("v251", "ZZS", 4, "cp_dec"), ("v251", "ZZS", 5, "tod_whole"),
    ("v251", "ZZS", 6, "na_f32"), ("v251", "ZZS", 7, "dt_whole"), ("v23", "ZZS", 8, "code_c1"), ("v291", "ZZS", 8, "code_c1"), ("v251", "ZZS", 9, "dr_dates"),
    ("v291", "ZZS", 9, "dt_whole"), ("v251", "ZZS", 10, "si_u16"), ("v251", "ZZS", 11, "none"),
    # 2.5 is its own version; 2.3 and 2.6 are first-class (real data): TS handling, OBX.2 code plan, OBX.9, money in PV1.47
    ("v25", "PID", 7, "ts_c1"), ("v25", "PV1", 44, "ts_c1"), ("v25", "MSH", 7, "ts_c1"), ("v25", "OBR", 7, "ts_c1"), ("v25", "OBX", 2, "code_hl7"),
    ("v25", "PV1", 47, "nm_dec"), ("v25", "OBX", 9, "nm_f32"), ("v25", "PV1", 7, "xcn_dates"),
    ("v23", "OBR", 7, "dt_whole"), ("v23", "OBX", 9, "nm_f32"), ("v23", "PV1", 44, "dt_whole"),
    ("v26", "MSH", 7, "dt_whole"), ("v26", "PID", 7, "dt_whole"), ("v26", "PV1", 44, "dt_whole"), ("v26", "OBR", 7, "dt_whole"),   # DTM in 2.6
    ("v26", "ZZT", 1, "ts_c1"),                            # a field typed TS in 2.6: dt by type name although the spec gives TS.1 no type
    ("v26", "OBX", 2, "code_hl7"), ("v26", "OBX", 9, "nm_f32"), ("v26", "PV1", 47, "nm_dec"), ("v26", "PV1", 7, "xcn_dates"), ("v26", "OBX", 5, "none")])
def test_golden_fields(rd, v, seg, n, plan):  # frugal: verifies REQ-064
    assert rd.field(v, seg, n) == plan


def test_golden_type_table(rd):  # frugal: verifies REQ-064
    assert [rd.type(v, "TS") for v in ("v23", "v25", "v251", "v26", "v291")] == ["dt_whole", "ts_c1", "ts_c1", "ts_c1", "none"]  # TS withdrawn in the 2.9.1 mini spec
    assert [rd.type(v, "XCN") for v in ("v23", "v251", "v291")] == ["none", "xcn_dates", "xcn_dates.c"]
    assert rd.type("v251", "NM") == "nm_f32" and rd.type("v251", "MO") == "mo_dec" and rd.type("v251", "CP") == "cp_dec"
    assert rd.type("v251", "ST") == "none" and rd.type("v251", "CWE") == "none"   # OBX.2 ST/CWE: not decoded


def test_golden_plan_entries(pol, built, rd):  # frugal: verifies REQ-064
    E, T = pol["engines"], pol["targets"]
    f64, f32, dt = E.index("f64"), E.index("f32"), E.index("dt")
    t = T.index
    assert rd.entries("cp_f64") == [(1, 1, f64, t("double")), (3, 0, f32, t("float")), (4, 0, f32, t("float"))]    # CP.1.1 is the amount
    assert rd.entries("mo_f64") == [(1, 0, f64, t("double"))] and rd.entries("cq_f32") == [(1, 0, f32, t("float"))]
    assert rd.entries("xcn_dates")[2:] == [(19, 1, dt, t("dt")), (20, 1, dt, t("dt"))] and rd.entries("xcn_dates.c") == rd.entries("xcn_dates")[2:]
    cmp = E.index("cmp")   # ISS-232: SN.3 -> sn_sep between the numbers
    assert rd.entries("sn_cmp")[1:] == [(2, 0, f32, t("float")), (3, 0, cmp, t("sn_sep")), (4, 0, f32, t("float"))] and rd.entries("sn_cmp")[0][:2] == (1, 0)
    assert rd.entries("ts_c1") == [(1, 0, dt, t("dt"))] and rd.entries("nm_f32") == [(0, 0, f32, t("float"))] and rd.entries("none") == []


def test_unbuilt_engines_are_marked_and_accepted(pol, rd):  # frugal: verifies REQ-064
    for name in ("date32_whole", "b64_whole"):
        assert rd.flags(name) & 1, name
    for name in ("nm_dec", "nm_i64", "sn_cmp", "tod_whole", "code_hl7", "code_c1", "tristate", "nm_f32", "nm_f64", "nm_i16", "nm_i32", "nm_u16", "nm_u32", "si_u16", "dt_whole", "ts_c1", "cp_f64", "xcn_dates", "na_f32"):
        assert not rd.flags(name) & 1, name
    assert rd.flags("nm_i16") & 2 and rd.flags("nm_u16") & 2 and rd.flags("nm_u32") & 2 and not rd.flags("nm_f64") & 2   # narrowing flag
    assert rd.entries("nm_u32")[0][2] == pol["engines"].index("u32") != G.UNBUILT_ID and "u32" not in G.RETIRED   # u32 is back (ISS-212)
    assert rd.entries("tod_whole")[0][2] == pol["engines"].index("tod") != G.UNBUILT_ID    # tod is built: a real id
    assert rd.entries("code_hl7")[0][2] == pol["engines"].index("code") != G.UNBUILT_ID    # code is built too
    assert rd.entries("date32_whole")[0][2] == G.UNBUILT_ID                                # an engine without an id
    assert rd.entries("nm_dec")[0][2] == pol["engines"].index("dec") != G.UNBUILT_ID and "dec" not in pol["unbuilt"]   # dec and i64 are built (ISS-078, ISS-097)
    assert rd.entries("nm_i64")[0][2] == pol["engines"].index("i64") and "i64" not in pol["unbuilt"]
    assert not any(p["unbuilt"] for n, p in pol["plans"].items() if n in ("nm_f64", "nm_f32", "mo_f64"))


def test_money_is_dec_never_float(rd, pol):  # frugal: verifies REQ-064
    for p in ("mo_dec", "cp_dec", "nm_dec"):
        assert rd.entries(p)[0][2] == pol["engines"].index("dec")   # money is exact (ISS-098); never f32
    assert pol["types"]["MO"][0] == "mo_dec" and pol["types"]["CP"][0] == "cp_dec"
    assert any(o["plan"] == "nm_dec" for o in pol["overrides"])      # money in NM fields (PV1.46-49) goes through the override list


# ---- dedup and widths ----------------------------------------------------------------------------------------------------------------------
def test_identical_versions_are_stored_once(sdir, pol, built, tmp_path):  # frugal: verifies DES-044
    dup = tmp_path / "spec"
    shutil.copytree(sdir, dup)
    shutil.copytree(sdir / "2.5.1", dup / "2.4")          # a version identical to 2.5.1
    t = G.build_tables(dup, pol)
    assert t["versions"] == ["v23", "v24", "v25", "v251", "v26", "v291"]
    assert t["sizes"]["pool"] == built["sizes"]["pool"] and t["sizes"]["blocks"] == built["sizes"]["blocks"]   # no new bytes
    assert t["sizes"]["version_blocks"] == 12 and t["sizes"]["blocks"] < 12
    r = Reader(t["file"])
    assert r.vers["v24"][:2] == r.vers["v251"][:2] and r.vers["v24"][3] == r.vers["v251"][3]   # the same block offsets
    assert len(t["file"]) - len(built["file"]) == 32       # one more 32-byte version record


def test_blocks_and_pool_are_smaller_than_the_sum_of_their_users(built, rd):  # frugal: verifies DES-044
    runs = sum(bin(lo).count("1") + bin(hi).count("1") for v in rd.vers for lo, hi in rd_masks(rd, v))
    assert rd.pool_len < runs


def rd_masks(rd, v):
    so, sm, nb, _, _, _ = rd.vers[v]
    for i in range(sm):
        _, _, _, _, lo, hi = struct.unpack_from("<IHBBQI", rd.b, so + 20 * i)
        yield lo, hi


def test_widths_and_sizes(pol, built, rd):  # frugal: verifies DES-044
    assert G.SEGENT == 20 and G.TYPEENT == 5 and G.PLANREC == 20 and G.PENTRY == 4 and G.VERREC == 32 and G.HDR == 48
    assert len(rd.plans) == len(built["plans"]) <= 255 and rd.pool_len <= 1 << 16 and len(built["file"]) < 1 << 32
    for v, (so, sm, nb, to, tm, tnb) in rd.vers.items():
        assert 20 * sm + 2 * nb <= G.MAX_VERSION_TABLE and nb <= sm and tm >= 1
    assert all(len(n) <= 16 for n, *_ in rd.plans) and [n for n, *_ in rd.plans[:1]] == ["none"]
    with pytest.raises(G.WidthError):
        G.fit(256, 8, "plan id")
    with pytest.raises(G.WidthError):
        G.fit(-1, 16, "offset")
    assert G.fit(65535, 16, "fs") == 65535


def test_plan_count_boundary_is_255():  # frugal: verifies ISS-418
    # plan id 255 means "made from a profile engine key": 255 plans (none included) pass, a 256th is a width error
    r = raw()
    r["plans"].update({f"q{i}": {"entries": []} for i in range(255 - len(r["plans"]))})
    assert len(G.check_policy(r)["plans"]) == 255
    r["plans"]["q_last"] = {"entries": []}
    with pytest.raises(G.WidthError):
        G.check_policy(r)


def test_too_many_plans_is_a_width_error():  # frugal: verifies DES-044
    r = raw()
    r["plans"].update({f"p{i}": {"entries": []} for i in range(260)})
    with pytest.raises(G.WidthError):
        G.check_policy(r)


def test_rank_across_the_64_bit_boundary_and_fields_beyond_96(sdir, pol, tmp_path):  # frugal: verifies DES-044
    d = tmp_path / "spec"
    shutil.copytree(sdir, d)
    p = d / "2.5.1" / "segments.yaml"
    y = yaml.safe_load(p.read_text())
    fld = lambda n: {"seq": n, "name": "n", "dt": "NM", "len": 3, "opt": "O", "repeats": 1, "table": None}
    y["segments"]["ZQ9"] = {"name": "ZQ9", "fields": [fld(n) for n in (1, 63, 64, 65, 66, 96, 97, 120)]}
    p.write_text(yaml.safe_dump(y, sort_keys=False))
    t = G.build_tables(d, pol)
    r = Reader(t["file"])
    assert t["dropped_over_96"] == 2
    assert [r.field("v251", "ZQ9", n) for n in (1, 2, 63, 64, 65, 66, 67, 96, 97, 120)] == ["nm_f32", "none", "nm_f32", "nm_f32", "nm_f32", "nm_f32", "none", "nm_f32", "none", "none"]
    assert r.field("v23", "ZQ9", 1) == "none"


def test_perfect_hash_is_collision_free():  # frugal: verifies DES-044
    rnd = random.Random(7)
    for n in (1, 2, 3, 17, 150, 400):
        keys = rnd.sample(range(1, 1 << 30), n)
        m, nb, disp, pos = G.phf(keys)
        assert n <= m <= 2 * n + 8 and len(set(pos.values())) == n and all(G._slot(k, disp[G._bucket(k, nb)], m) == s for k, s in pos.items())
    assert G.phf([]) == (0, 0, [], {})


# ---- determinism ---------------------------------------------------------------------------------------------------------------------------------
def test_build_is_deterministic(sdir, pol, built, tmp_path):  # frugal: verifies DES-044
    assert G.build_tables(sdir, pol)["file"] == built["file"]
    outs = []
    for i in range(2):
        o = tmp_path / str(i)
        o.mkdir()
        subprocess.run([sys.executable, str(ROOT / "tools/codegen/gen_routing_tables.py"), "--spec", str(sdir), "--lock", str(o / "l"), "--types-header", str(o / "b.hpp"),
                        "--table", str(o / "t1"), "--routing-header", str(o / "r.hpp"), "--routing-table", str(o / "t2"), "--allow-lock-mismatch"], check=True, cwd=ROOT, capture_output=True)
        outs.append({f.name: f.read_bytes() for f in o.iterdir()})
    assert outs[0] == outs[1] and outs[0]["t2"] == built["file"]
    arr = re.search(r"kPlanRoutingFile\[\d+\] = \{(.*?)\};", outs[0]["r.hpp"].decode(), re.S)[1]
    assert bytes(int(x, 16) for x in re.findall(r"0x([0-9a-f]{2})", arr)) == built["file"]


def test_committed_files_match_each_other_and_the_policy():  # frugal: verifies DES-044
    hdr = (ROOT / "core/generated/hl7/include/hl7core/generated/hl7/routing_tables.hpp").read_text()
    blob = bytes(int(x, 16) for x in re.findall(r"0x([0-9a-f]{2})", re.search(r"kPlanRoutingFile\[\d+\] = \{(.*?)\};", hdr, re.S)[1]))
    assert blob == (ROOT / "core/generated/hl7/field_engines.v2.h7fe").read_bytes()
    assert f"policy sha256 {hashlib.sha256(POLICY_TEXT.encode()).hexdigest()}" in hdr, "engine_policy.yaml changed: rerun tools/codegen/gen_routing_tables.py"
    r = Reader(blob)
    assert [n for n, *_ in r.plans] == re.search(r"kPlanRoutingPlanNames\[\] = \{(.*?)\};", hdr)[1].replace('"', "").split(", ")


# ---- policy validation ---------------------------------------------------------------------------------------------------------------------------
def test_policy_file_is_valid(pol):  # frugal: verifies REQ-064
    assert list(pol["plans"])[0] == "none" and len(pol["plans"]) < 64 and pol["unbuilt"] == ["date32", "b64"]
    assert all(o["reason"].strip() for o in pol["overrides"]) and all(x["reason"].strip() for x in pol["exclusions"])
    assert {t: pol["types"][t][0] for t in ("NM", "SI", "MO", "CP", "TM", "SN")} == {"NM": "nm_f32", "SI": "si_u16", "MO": "mo_dec", "CP": "cp_dec", "TM": "tod_whole", "SN": "sn_cmp"}


def test_narrowing_overrides_name_the_owner(pol):  # frugal: verifies REQ-064
    nar = [o for o in pol["overrides"] if pol["plans"][o["plan"]]["narrowing"]]
    assert nar and all("owner approved" in o["approved"] and "Tony Pan" in o["approved"] for o in nar)


def test_integer_nm_overrides_are_unsigned(pol):  # frugal: verifies ISS-212
    """Owner 2026-11-08: the 41 integer NM fields (spec length <= 4) -> nm_u16, ARQ-3 / SCH-3 / SPM-13 -> nm_u32; no override is signed."""
    fields = lambda plan: sorted((o["seg"], n) for o in pol["overrides"] if o["plan"] == plan for n in o["fields"])
    assert len(fields("nm_u16")) == 41 and fields("nm_u32") == [("ARQ", 3), ("SCH", 3), ("SPM", 13)]
    assert not fields("nm_i16") and not fields("nm_i32")
    assert pol["plans"]["nm_u16"]["entries"][0]["target"] == "uint16" and pol["plans"]["nm_u32"]["entries"][0]["target"] == "uint32"
    assert all("2026-11-08" in o["approved"] for o in pol["overrides"] if o["plan"] in ("nm_u16", "nm_u32"))


def test_unknown_plan_is_rejected():  # frugal: verifies REQ-064
    r = raw()
    r["types"]["NM"] = "nm_f16"
    with pytest.raises(G.PolicyError, match="unknown plan 'nm_f16'"):
        G.check_policy(r)
    r = raw()
    r["overrides"][0]["plan"] = "nope"
    with pytest.raises(G.PolicyError, match="unknown plan"):
        G.check_policy(r)


def test_narrowing_needs_an_approval_entry():  # frugal: verifies REQ-064
    r = raw()
    i = next(i for i, o in enumerate(r["overrides"]) if o["plan"] == "nm_u16")
    del r["overrides"][i]["approved"]
    with pytest.raises(G.PolicyError, match="approved"):
        G.check_policy(r)
    r = raw()
    r["types"]["NM"] = "nm_i32"       # a type default may not narrow at all
    with pytest.raises(G.PolicyError, match="narrows"):
        G.check_policy(r)


def test_plan_naming_an_unknown_engine_id_is_rejected():  # frugal: verifies REQ-064
    r = raw()
    r["plans"]["nm_f32"]["entries"][0]["engine"] = "f16"
    with pytest.raises(G.PolicyError, match="unknown engine id 'f16'"):
        G.check_policy(r)
    r = raw()
    r["unbuilt_engines"].append("f16")
    r["plans"]["nm_f32"]["entries"][0]["engine"] = "f16"
    assert G.check_policy(r)["plans"]["nm_f32"]["unbuilt"]      # declared unbuilt: accepted and marked
    r = raw()
    r["plans"]["nm_f32"]["entries"][0]["target"] = "float128"
    with pytest.raises(G.PolicyError, match="unknown target"):
        G.check_policy(r)


def test_built_plan_with_a_target_without_a_column_is_rejected():  # frugal: verifies REQ-062
    r = raw()
    r["plans"]["nm_f32"]["entries"][0]["target"] = "date32"     # in `targets`, but no schema column
    with pytest.raises(G.PolicyError, match="no schema column"):
        G.check_policy(r)
    r = raw()                                                   # an unbuilt plan may keep such a target
    r["plans"]["date32_whole"]["entries"][0]["target"] = "date32"
    assert G.check_policy(r)["plans"]["date32_whole"]["unbuilt"]
    hpp = (Path(__file__).resolve().parents[4] / "core/generated/hl7/include/hl7core/generated/hl7/engine_ids.hpp").read_text()
    for t in G.COLUMN_TARGETS:                                  # the generated kTargets table names the same targets (ISS-227)
        assert f'{{"{t}", EngineId::' in hpp


@pytest.mark.parametrize("edit,match", [
    (lambda r: r["overrides"][0].pop("reason"), "reason is required"),
    (lambda r: r["overrides"].append(dict(r["overrides"][0])), "overridden twice"),
    (lambda r: r["overrides"][0].update(versions=["v99"]), "unknown version"),
    (lambda r: r["exclusions"][0].update(types=["NM"]), "excluded but mapped"),
    (lambda r: r["exclusions"].append({"parts": [{"type": "XCN", "components": [19]}], "reason": "x"}), "excluded component"),
    (lambda r: r["exclusions"][0].pop("reason"), "reason is required"),
    (lambda r: r.update(format=2), "format"),
    (lambda r: r["types"].update(TOOLONG="nm_f32"), "1 to 4"),
    (lambda r: r["plans"]["nm_f32"]["entries"][0].update(comp=0, sub=1), "stream entry"),
    (lambda r: r["plans"].pop("none"), "first plan is none")])
def test_policy_validation_errors(edit, match):  # frugal: verifies REQ-064
    r = raw()
    edit(r)
    with pytest.raises(G.PolicyError, match=match):
        G.check_policy(r)


# ---- time roles (ISS-268) ---------------------------------------------------------------------------------------------------------------------
def role_block(b):
    n, off = struct.unpack_from("<H", b, 14)[0], struct.unpack_from("<I", b, 44)[0]
    assert (off + 8 * n if n else struct.unpack_from("<I", b, 40)[0]) == len(b) - 32 == struct.unpack_from("<I", b, 40)[0]
    assert (off == 0) == (n == 0)
    return [struct.unpack_from("<4sBBH", b, off + 8 * i) for i in range(n)]


@pytest.mark.parametrize("edit,match", [
    (lambda r: r["time_roles"][0].update(role="middle"), "start or end"),
    (lambda r: r["time_roles"][0].update(field=0), "field must be 1..96"),
    (lambda r: r["time_roles"][0].update(field=97), "field must be 1..96"),
    (lambda r: r["time_roles"].append(dict(r["time_roles"][0])), "duplicate role"),
    (lambda r: r["time_roles"].pop(0), "end role but no start")])
def test_time_role_validation_errors(edit, match):  # frugal: verifies ISS-268
    r = raw()
    edit(r)
    with pytest.raises(G.PolicyError, match=match):
        G.check_policy(r)


def test_time_role_field_needs_a_dt_plan(sdir, pol):  # frugal: verifies ISS-268
    G.build_tables(sdir, {**pol, "roles": [("OBR", 7, "start"), ("OBR", 8, "end")]})   # OBR-8 is absent from the mini spec: skipped
    with pytest.raises(G.PolicyError, match=r"PID-3 \(start\) has no dt plan entry"):
        G.build_tables(sdir, {**pol, "roles": [("PID", 3, "start")]})
    assert role_block(G.build_tables(sdir, {**pol, "roles": []})["file"]) == []   # no roles: count 0, offset 0


def test_generated_file_carries_the_three_roles(pol, built):  # frugal: verifies ISS-268
    want = [(b"OBR\0", 7, 1, 0), (b"OBR\0", 8, 2, 0), (b"OBX\0", 14, 1, 0)]
    assert pol["roles"] == [("OBR", 7, "start"), ("OBR", 8, "end"), ("OBX", 14, "start")]
    assert role_block(built["file"]) == want
    assert role_block((ROOT / "core/generated/hl7/field_engines.v2.h7fe").read_bytes()) == want


def test_every_override_names_a_reason_and_overlaps_nothing(pol):  # frugal: verifies REQ-064
    assert len(pol["ov"]) >= sum(len(o["fields"]) for o in pol["overrides"])   # one key per (segment, field, version): no silent overwrite
    ids = {(o["seg"], n) for o in pol["overrides"] if o["plan"] == "none" for n in o["fields"]}
    assert {("MSH", 12), ("OBX", 4), ("PV1", 19)} <= ids   # NM identifiers


# ---- opt-in: the live hl7spec YAML --------------------------------------------------------------------------------------------------------------
LIVE = G.find_spec()
live = pytest.mark.skipif(os.environ.get("HL7SPEC_CHECK") != "1" or LIVE is None, reason="opt-in: HL7SPEC_CHECK=1 and the hl7spec YAML")


@live
def test_live_tables_are_current_and_cover_the_listed_cases():  # frugal: verifies REQ-064
    pol = G.load_policy()
    t = G.build_tables(LIVE, pol)
    assert t["file"] == (ROOT / "core/generated/hl7/field_engines.v2.h7fe").read_bytes(), "hl7spec YAML or policy changed: rerun tools/codegen/gen_routing_tables.py"
    r = Reader(t["file"])
    assert t["dropped_over_96"] == 0 and len(t["plans"]) < 64
    for v in ("v23", "v24", "v25", "v251", "v26", "v28", "v291"):
        assert r.field(v, "PV1", 47) == "nm_dec" and r.field(v, "OBX", 5) == "none" and r.field(v, "OBX", 9) == "nm_f32", v
        assert r.field(v, "OBX", 2) == ("code_hl7" if v != "v23" else "none"), v   # table 0125 has no kind in the 2.3 spec YAML (reported to hl7spec)
    for v, p in (("v23", "dt_whole"), ("v24", "dt_whole"), ("v25", "ts_c1"), ("v251", "ts_c1"), ("v26", "dt_whole"), ("v28", "dt_whole")):   # 2.6 types these DTM
        assert [r.field(v, s, n) for s, n in (("MSH", 7), ("PID", 7), ("PV1", 44), ("OBR", 7))] == [p] * 4, v
    assert r.type("v26", "TS") == "ts_c1"   # by type name although the 2.6 spec gives TS.1 no type
    assert r.field("v23", "MSH", 7) == "dt_whole" and r.field("v28", "MSH", 7) == "dt_whole" and r.field("v251", "MSH", 7) == "ts_c1"
    assert r.field("v251", "PV1", 7) == "xcn_dates" and r.field("v251", "OBX", 3) == "none"
    assert r.entries("cp_f64")[0][:2] == (1, 1) and r.type("v251", "SN") == "sn_cmp" and r.type("v251", "CQ") == "cq_f32" and r.type("v251", "TS") == "ts_c1"


@live
def test_live_every_nm_field_of_length_20_has_an_override():  # frugal: verifies REQ-064
    pol = G.load_policy()
    segs = G.segments(LIVE, "v251")
    miss = [(s, int(f["seq"])) for s, x in segs.items() for f in x["fields"] if f["dt"] == "NM" and f["len"] == 20 and ("v251" not in [v for v in G.VERSION_ORDER if (s, int(f["seq"]), v) in pol["ov"]])]
    assert not miss, f"NM(20) fields without an override (double, or none for identifiers): {miss}"
