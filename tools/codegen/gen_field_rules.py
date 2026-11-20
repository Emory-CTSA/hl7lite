#!/usr/bin/env python3
"""Compile the in-repo HAPI structures (profiles/hl7/hl7_structures/v*.yaml) into the field-rule table of Validator (REQ-076, DES-058).

usage: tools/codegen/gen_field_rules.py [--structures DIR] [--table core/generated/hl7/field_rules.v1.h7fr] [--header FILE]
Reads only the in-repo structures (never the hl7spec checkout). The lock is DIR/HASHES: every vNN.yaml needs a matching sha256 line
(else exit, nothing written). Data gaps accepted (owner 2026-11-19): v25 has max repetitions 1 or 0 only; v281 has length 0 everywhere
(too_long never fires); v27/v28 lengths are conformance lengths.
File "H7FR1\\0\\0\\0", little endian, offsets from the file start:
  header 64 B: magic[8], u16 nver, u16 0, u32 vers_off, segs_off, nseg, pool_off, pool_len (u16 count), rules_off, nrule, types_off, ntype,
               subs_off, nsub, body_len, u32 0
  vers   nver x 24 B: name[16] NUL padded, u32 seg_first, u32 seg_count
  segs   nseg x 12 B: u32 tag, u32 pool_first, u8 nfield, u8 last_req (highest required field, 0 none), u16 0; sorted by tag within a version
  pool   u16 rule id per (segment, field n) at pool_first + n - 1
  rules  nrule x 12 B: u32 max_len (0 none), u16 max_reps (0 unbounded), u16 type, u8 check (FieldCheck), u8 flags (bit0 req, bit1 raw,
         bit2 unchecked type), u16 0
  types  ntype x 4 B: u16 sub_first, u8 ncomp (0 unchecked), u8 0; type 0 = primitive (1 component), type 1 = unchecked
  subs   u8 max subcomponents per component (0 unchecked)
  trailer SHA-256 of everything before it
"""
import argparse, hashlib, struct, sys
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
from gen_routing_tables import fit, tag   # the same tag packing as the routing table

LOADER = getattr(yaml, "CSafeLoader", yaml.SafeLoader)
ROOT = Path(__file__).resolve().parents[2]
MAGIC = b"H7FR1\0\0\0"
HDR, VERREC, SEGREC, RULEREC, TYPEREC = 64, 24, 12, 12, 4
CHECKS = ["none", "nm", "si", "dt", "dtm", "ts", "id", "is", "sn", "cq"]   # FieldCheck, validate.cpp
CHECK_OF = {"NM": "nm", "SI": "si", "DT": "dt", "DTM": "dtm", "TS": "ts", "ID": "id", "IS": "is", "SN": "sn", "CQ": "cq"}
FALLBACK = {"TS": ["DTM", "ID"], "SN": ["ST", "NM", "ST", "NM"], "CQ": ["NM", "CE"]}   # composites a version lists no datatype for
UNCHECKED = {"Varies", "CM", "NULLDT"}
F_REQ, F_RAW, F_UNCHECKED = 1, 2, 4
RAW_FIELDS = {("MSH", 1), ("MSH", 2), ("FHS", 1), ("FHS", 2), ("BHS", 1), ("BHS", 2)}   # separator and encoding characters, HL7 numbering
TYPE_PRIMITIVE, TYPE_UNCHECKED = 0, 1


# frugal: ISS-424
def check_hashes(sdir):
    """Return the HASHES text and the version names in HASHES order; exit (nothing written) unless every vNN.yaml has its matching line."""
    sdir = Path(sdir)
    text = (sdir / "HASHES").read_text()
    pinned = dict(l.split() for l in text.splitlines() if l.strip())
    files = {p.stem for p in sdir.glob("v*.yaml")}
    if not pinned or files != set(pinned):
        sys.exit(f"{sdir}: HASHES lists {sorted(pinned)}, files are {sorted(files)}; nothing written")
    for v, h in pinned.items():
        if hashlib.sha256((sdir / f"{v}.yaml").read_bytes()).hexdigest() != h:
            sys.exit(f"{sdir / (v + '.yaml')}: sha256 != HASHES; nothing written")
    return text, list(pinned)


def load(sdir, versions):
    out = {}
    for v in versions:
        d = yaml.load((Path(sdir) / f"{v}.yaml").read_text(), Loader=LOADER)
        out[v] = (d["datatypes"], set(d["primitives"]), d["segments"])
    return out


class Builder:
    def __init__(self):
        self.rules, self.rule_at = [], {}
        self.types, self.type_at = [], {}
        self.subs = []
        self.pool, self.pool_at = [], {}
        self.rule(0, 0, TYPE_UNCHECKED, 0, F_UNCHECKED)   # rule 0: the default of a field the segment does not list

    def rule(self, *r):
        if r not in self.rule_at:
            self.rule_at[r] = len(self.rules)
            self.rules.append(r)
        return self.rule_at[r]

    def type(self, ncomp, subs):
        k = (ncomp, tuple(subs))
        if k not in self.type_at:
            first = len(self.subs)
            self.subs.extend(subs)
            self.type_at[k] = len(self.types)
            self.types.append((fit(first, 16, "sub_first"), fit(ncomp, 8, "ncomp")))
        return self.type_at[k]


# frugal: DES-058
def resolve_type(b, dts, prims, t):
    """Type id of data type name `t`: a composite (components, subcomponent limit per component), a primitive, or unchecked."""
    comps = dts.get(t) or FALLBACK.get(t)
    if comps is not None and t not in prims:
        subs = []
        for c in comps:
            cc = dts.get(c) or FALLBACK.get(c)
            subs.append(0 if c in UNCHECKED else (len(cc) if cc is not None and c not in prims else 1))
        return b.type(len(comps), subs)
    if t in UNCHECKED:
        return TYPE_UNCHECKED
    return TYPE_PRIMITIVE


# frugal: DES-058
def compile_tables(sdir, versions, data):
    b = Builder()
    b.type(1, [1])   # type 0: primitive
    b.type(0, [])    # type 1: unchecked
    assert b.types[TYPE_PRIMITIVE] == (0, 1) and b.types[TYPE_UNCHECKED][1] == 0
    vers, segs = [], []
    for v in versions:
        dts, prims, sg = data[v]
        first = len(segs)
        rows = []
        for seg in sorted(sg, key=tag):
            assert seg.isascii() and 0 < len(seg) <= 4, f"{v} segment tag {seg!r} does not fit a u32"
            run, last_req = [], 0
            fields = {int(f["n"]): f for f in sg[seg]}
            for n in range(1, max(fields) + 1):
                f = fields.get(n)
                if f is None:
                    run.append(0)
                    continue
                t = f["type"]   # reps: 0 and v23's -1 both mean no limit
                ty = resolve_type(b, dts, prims, t)
                flags = (F_REQ if f["req"] else 0) | (F_RAW if (seg, n) in RAW_FIELDS else 0) | (F_UNCHECKED if ty == TYPE_UNCHECKED else 0)
                last_req = n if f["req"] else last_req
                run.append(b.rule(fit(f["len"], 32, "len"), fit(max(f["reps"], 0), 16, "reps"), fit(ty, 16, "type"), CHECKS.index(CHECK_OF.get(t, "none")), flags))
            run = tuple(run)
            if run not in b.pool_at:
                b.pool_at[run] = len(b.pool)
                b.pool.extend(run)
            rows.append((tag(seg), fit(b.pool_at[run], 32, "pool_first"), fit(len(run), 8, "nfield"), fit(last_req, 8, "last_req")))
        segs.extend(rows)
        vers.append((v, first, len(rows)))
    fit(len(b.rules), 16, "rule count")
    fit(len(b.types), 16, "type count")
    for x in b.pool:
        fit(x, 16, "rule id")
    for x in b.subs:
        fit(x, 8, "subcomponent limit")
    return b, vers, segs


# frugal: DES-058
def table_bytes(b, vers, segs):
    vers_off = HDR
    segs_off = vers_off + VERREC * len(vers)
    pool_off = segs_off + SEGREC * len(segs)
    rules_off = pool_off + 2 * len(b.pool)
    types_off = rules_off + RULEREC * len(b.rules)
    subs_off = types_off + TYPEREC * len(b.types)
    body_len = subs_off + len(b.subs)
    out = MAGIC + struct.pack("<HH13I", len(vers), 0, vers_off, segs_off, len(segs), pool_off, len(b.pool), rules_off, len(b.rules), types_off,
                              len(b.types), subs_off, len(b.subs), body_len, 0)
    assert len(out) == HDR
    out += b"".join(v.encode().ljust(16, b"\0") + struct.pack("<II", first, n) for v, first, n in vers)
    out += b"".join(struct.pack("<IIBBH", t, pf, nf, lr, 0) for t, pf, nf, lr in segs)
    out += b"".join(struct.pack("<H", x) for x in b.pool)
    out += b"".join(struct.pack("<IHHBBH", ml, mr, ty, ck, fl, 0) for ml, mr, ty, ck, fl in b.rules)
    out += b"".join(struct.pack("<HBB", sf, nc, 0) for sf, nc in b.types)
    out += bytes(b.subs)
    assert len(out) == body_len
    return out + hashlib.sha256(out).digest()


def header_text(f, versions, hashes):
    rows = ["    " + ", ".join(f"0x{x:02x}" for x in f[i:i + 24]) + "," for i in range(0, len(f), 24)]
    q = ", ".join(f'"{x}"' for x in versions)
    o = ["// generated by tools/codegen/gen_field_rules.py from profiles/hl7/hl7_structures (HASHES sha256 " + hashlib.sha256(hashes.encode()).hexdigest() + "); do not edit",
         "// kFieldRulesFile is the H7FR1 runtime file (same bytes as core/generated/hl7/field_rules.v1.h7fr); layout: tools/codegen/gen_field_rules.py",
         "// Data gaps accepted (owner 2026-11-19): v25 max repetitions are 0 or 1 only; v281 lengths are 0 (no too_long); v27/v28 lengths are conformance lengths.",
         "#pragma once", "#include <cstddef>", "#include <cstdint>", "", "namespace hl7core::generated {", "",
         "enum class FieldCheck : std::uint8_t { " + ", ".join(CHECKS) + " };",
         f"inline constexpr std::size_t kFieldCheckCount = {len(CHECKS)};",
         f"inline constexpr std::size_t kFieldRuleVersionCount = {len(versions)};",
         f"inline constexpr const char* kFieldRuleVersions[] = {{{q}}};",
         f"inline constexpr std::size_t kFieldRulesFileSize = {len(f)};",
         f"inline constexpr std::uint8_t kFieldRulesFile[{len(f)}] = {{"] + rows + ["};", "", "}  // namespace hl7core::generated", ""]
    return "\n".join(o)


# frugal: ISS-424
def build(sdir):
    """(file bytes, header text) for the structures directory `sdir`; exits on a HASHES mismatch."""
    hashes, versions = check_hashes(sdir)
    b, vers, segs = compile_tables(sdir, versions, load(sdir, versions))
    f = table_bytes(b, vers, segs)
    return f, header_text(f, versions, hashes)


# frugal: ISS-424
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--structures", default=str(ROOT / "profiles/hl7/hl7_structures"))
    ap.add_argument("--table", default=str(ROOT / "core/generated/hl7/field_rules.v1.h7fr"))
    ap.add_argument("--header", default=str(ROOT / "core/generated/hl7/include/hl7core/generated/hl7/field_rules.hpp"))
    a = ap.parse_args()
    f, h = build(a.structures)
    Path(a.table).parent.mkdir(parents=True, exist_ok=True)
    Path(a.table).write_bytes(f)
    Path(a.header).parent.mkdir(parents=True, exist_ok=True)
    Path(a.header).write_text(h)
    print(f"field rules: {len(f)} B")


if __name__ == "__main__":
    main()
