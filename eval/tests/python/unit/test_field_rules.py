"""Field-rule table of Validator (REQ-076, DES-058, ISS-424): generated from the in-repo structures, pinned by HASHES. Always runs (no external spec)."""
import hashlib, shutil, struct, sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(ROOT / "tools" / "codegen"))
import gen_field_rules as G  # noqa: E402

STRUCT = ROOT / "profiles/hl7/hl7_structures"
TABLE = ROOT / "core/generated/hl7/field_rules.v1.h7fr"
HEADER = ROOT / "core/generated/hl7/include/hl7core/generated/hl7/field_rules.hpp"


class Table:
    """Minimal reader of the H7FR1 layout (see gen_field_rules.py)."""

    def __init__(self, b):
        assert b[:8] == G.MAGIC and hashlib.sha256(b[:-32]).digest() == b[-32:]
        h = struct.unpack_from("<HH13I", b, 8)
        self.b, (self.nver, _, self.vo, self.so, self.nseg, self.po, self.npool, self.ro, self.nrule, self.to, self.ntype, self.sb, self.nsub, self.body, _) = b, h
        self.ver = {}
        for i in range(self.nver):
            name, first, n = struct.unpack_from("<16sII", b, self.vo + 24 * i)
            self.ver[name.rstrip(b"\0").decode()] = (first, n)

    def rule(self, v, seg, n):
        first, cnt = self.ver[v]
        for i in range(first, first + cnt):
            tag, pf, nf, lr, _ = struct.unpack_from("<IIBBH", self.b, self.so + 12 * i)
            if tag == G.tag(seg):
                assert n <= nf
                rid, = struct.unpack_from("<H", self.b, self.po + 2 * (pf + n - 1))
                ml, mr, ty, ck, fl, _ = struct.unpack_from("<IHHBBH", self.b, self.ro + 12 * rid)
                sf, nc, _ = struct.unpack_from("<HBB", self.b, self.to + 4 * ty)
                subs = list(self.b[self.sb + sf:self.sb + sf + nc])
                return {"len": ml, "reps": mr, "ncomp": nc, "subs": subs, "check": G.CHECKS[ck], "req": bool(fl & 1), "raw": bool(fl & 2), "unchecked": bool(fl & 4)}
        raise KeyError(seg)


@pytest.fixture(scope="module")
def table():
    return Table(TABLE.read_bytes())


def test_committed_table_matches_the_generator():  # frugal: verifies DES-058, ISS-424
    f, h = G.build(STRUCT)
    assert f == TABLE.read_bytes() and h == HEADER.read_text(), "rerun tools/codegen/gen_field_rules.py"


def test_hashes_pin_the_yaml():  # frugal: verifies ISS-424, ISS-431
    pinned = dict(l.split() for l in (STRUCT / "HASHES").read_text().splitlines())
    assert pinned == {p.stem: hashlib.sha256(p.read_bytes()).hexdigest() for p in STRUCT.glob("v*.yaml")}


def test_generator_refuses_a_tampered_copy(tmp_path, monkeypatch):  # frugal: verifies ISS-424
    d = tmp_path / "s"
    shutil.copytree(STRUCT, d)
    p = d / "v251.yaml"
    p.write_text(p.read_text() + "\n# tampered\n")
    out, hdr = tmp_path / "out.h7fr", tmp_path / "out.hpp"
    monkeypatch.setattr(sys, "argv", ["gen_field_rules.py", "--structures", str(d), "--table", str(out), "--header", str(hdr)])
    with pytest.raises(SystemExit):
        G.main()
    assert not out.exists() and not hdr.exists()
    p.write_text((STRUCT / "v251.yaml").read_text())
    (d / "HASHES").write_text("")
    with pytest.raises(SystemExit):
        G.build(d)


def test_spot_rules(table):  # frugal: verifies DES-058
    r = table.rule("v251", "PID", 3)
    assert r["req"] and r["reps"] == 0 and r["ncomp"] == 10 and r["check"] == "none"
    assert table.rule("v251", "MSH", 1)["raw"] and table.rule("v251", "MSH", 2)["raw"] and not table.rule("v251", "MSH", 3)["raw"]
    assert table.rule("v251", "FHS", 1)["raw"] and table.rule("v251", "BHS", 2)["raw"]
    r = table.rule("v251", "OBX", 5)
    assert r["unchecked"] and r["ncomp"] == 0
    assert table.rule("v281", "PID", 5)["len"] == 0 and table.rule("v251", "PID", 5)["len"] > 0
    r = table.rule("v251", "PID", 7)
    assert r["check"] == "ts" and r["ncomp"] == 2
    assert table.rule("v251", "PV1", 44)["check"] == "ts"
    assert table.rule("v251", "PV1", 2)["check"] == "is" and table.rule("v251", "OBX", 2)["check"] == "id"
    assert table.rule("v251", "OBX", 6)["check"] == "none" and table.rule("v251", "AL1", 1)["check"] == "si"
    assert table.rule("v251", "OBX", 4)["check"] == "none"


def test_sn_and_cq_shapes(table):  # frugal: verifies DES-058
    r = table.rule("v251", "SAC", 29)
    assert r["check"] == "sn" and r["ncomp"] == 4 and r["subs"] == [1, 1, 1, 1]
    r = table.rule("v251", "INV", 19)
    assert r["check"] == "cq" and r["ncomp"] == 2 and r["subs"] == [1, 6]
    assert table.rule("v251", "PV1", 47)["check"] == "nm"


def test_v27_uses_dtm_components(table):  # frugal: verifies DES-058
    assert table.rule("v27", "PID", 7)["check"] == "dtm"
