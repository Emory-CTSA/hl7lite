#!/usr/bin/env python3
"""Generate the closed-table dictionaries of the `code` engine (ISS-080, plan D19.3) from the hl7spec YAML.

usage: tools/codegen/gen_code_tables.py [--spec DIR] [--policy tools/codegen/data/engine_policy.yaml] [--header core/generated/hl7/include/hl7core/generated/hl7/code_tables.hpp]
                                [--baseline tools/codegen/data/code_tables_baseline.yaml] [--warnings]

Per version, every table of `kind: hl7` (the closed sets; policy `tables.closed_kind`) becomes a dictionary: code index 2 + position of the code in
the spec's order (0 = absent, 1 = not in table are the engine's). Tables in `tables.tristate_tables` (0136, 0532) are forced to [N, Y]: index 2 = false,
3 = true, every other value reads as unknown (1). Suspicious "codes" are spec extraction defects (prose parsed into a table, wrapped descriptions)
and are dropped from the dictionary and listed in the warnings: a token with whitespace, a comma, semicolon, parenthesis or quote, one over 30
characters, an empty one, or a bare prose word (`The`, `data`, `of-range`, `reporting.`). A repeated code keeps its first position (warning
`duplicate`). The generator never fails on these; `tools/codegen/data/code_tables_baseline.yaml` records how many there are (the live test checks the
count against it, the header repeats it).

Header (all numbers little tables, no per-version copies): kCodeStrings (unique code texts), kCodeRefs (concatenated lists of string indexes),
kCodeLists {first, count} (unique dictionaries), kCodeTableRows {table, list, flags} sorted by table per version, kCodeVersionSlices {first, count}
per version (same order as kPlanRoutingVersions), kCodeFields {tag, field, table, versions}: the (segment, field) -> table map for the fields the
engine policy routes to a `code` plan (the plan entry carries no table number); kCodeComponents {tag, field, comp, table, versions}: the same for
single components (COMPONENT_FIELDS: MSH-9.1, MSH-9.2), from the data type's component tables (ISS-410).
"""
import argparse
import re
import sys
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
import gen_routing_tables as G  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
BASELINE = ROOT / "tools/codegen/data/code_tables_baseline.yaml"
HEADER = ROOT / "core/generated/hl7/include/hl7core/generated/hl7/code_tables.hpp"
MAX_CODE_LEN = 30
_BAD_CHARS = re.compile(r"[\s,;()\"']")
_PROSE = re.compile(r"^(?:[A-Z][a-z]+|[a-z][a-z-]{2,})\.?$")
# frugal: ISS-410
# Components of a field the store engine reads by code index (the partition_key item reads MSH-9.1, MSH-9.2): (segment, field) -> components.
# The table of a component is the spec's component table of the field's data type; the spec's CM (v22-v24) has no components, so CM_FALLBACK names
# them (HL7 v2.2-2.4 define MSH-9 as CM: message type 0076, trigger event 0003).
COMPONENT_FIELDS = {("MSH", 9): (1, 2)}
CM_FALLBACK = {("MSH", 9): {1: "0076", 2: "0003"}}


def classify(code):
    """None for a code-like token, else why it is suspicious: empty, space, punct, long, prose."""
    if code == "":
        return "empty"
    if re.search(r"\s", code):
        return "space"
    if _BAD_CHARS.search(code):
        return "punct"
    if len(code) > MAX_CODE_LEN:
        return "long"
    if _PROSE.match(code):
        return "prose"
    return None


def table_codes(tid, table, tristate):
    """([codes in dictionary order], [(kind, text)] warnings) of one table."""
    codes, warns, seen = [], [], set()
    for v in table.get("values") or []:
        c = "" if v.get("code") is None else str(v["code"])
        why = classify(c)
        if why:
            warns.append((why, c[:40]))
        elif c in seen:
            warns.append(("duplicate", c))
        else:
            seen.add(c)
            codes.append(c)
    if tristate:
        if not {"Y", "N"} <= seen:
            warns.append(("tristate_incomplete", "".join(sorted({"Y", "N"} - seen))))
        codes = ["N", "Y"]   # index 2 = false, 3 = true; everything else is unknown
    return codes, warns


def build(sdir, pol):
    """The dictionaries, the field map and the warnings of every version present in `sdir`."""
    b = G.Builder(sdir, pol)
    tb = pol["tables"]
    closed, tri = tb["closed_kind"], set(tb["tristate_tables"])
    strings, str_at, refs, lists, list_at = [], {}, [], [], {}
    rows_by_ver, warnings, fields, comp_fields = [], [], {}, {}

    def sid(s):
        if s not in str_at:
            str_at[s] = len(strings)
            strings.append(s)
        return str_at[s]

    for bit, v in enumerate(b.versions):
        rows = []
        for tid, t in sorted(G.tables(sdir, v).items()):
            if t.get("kind") != closed or not str(tid).isdigit():
                continue
            codes, warns = table_codes(tid, t, str(tid).zfill(4) in tri)
            warnings += [(v, str(tid), k, text) for k, text in warns]
            assert len(codes) + 2 < 65535
            key = tuple(codes)
            if key not in list_at:
                list_at[key] = len(lists)
                lists.append((len(refs), len(codes)))
                refs.extend(sid(c) for c in codes)
            rows.append((int(tid), list_at[key], int(str(tid).zfill(4) in tri)))
        rows_by_ver.append(rows)
        have = {r[0] for r in rows}
        dts = G.datatypes(sdir, v)
        for seg, n, dt, table, plan in b.fields(v):
            if table and plan != "none" and any(e["engine"] == "code" for e in b.plans[plan]["entries"]) and int(str(table)) in have:
                k = (G.tag(seg), n, int(str(table)))
                fields[k] = fields.get(k, 0) | (1 << bit)
            if (seg, n) in COMPONENT_FIELDS:   # frugal: ISS-410
                comps = {int(c["seq"]): c.get("table") for c in (dts.get(dt) or {}).get("components") or [] if str(c["seq"]).isdigit()}
                for c in COMPONENT_FIELDS[(seg, n)]:
                    tn = comps.get(c) if comps else CM_FALLBACK.get((seg, n), {}).get(c)
                    if tn and int(str(tn)) in have:
                        k = (G.tag(seg), n, c, int(str(tn)))
                        comp_fields[k] = comp_fields.get(k, 0) | (1 << bit)
    return {"versions": b.versions, "strings": strings, "refs": refs, "lists": lists, "rows": rows_by_ver, "fields": sorted(fields.items()),
            "components": sorted(comp_fields.items()), "warnings": warnings}


def summarize(warnings):
    """{kind: count} of a warnings list."""
    out = {}
    for _, _, k, _ in warnings:
        out[k] = out.get(k, 0) + 1
    return dict(sorted(out.items()))


def cstr(s):
    return '"' + s.replace("\\", "\\\\").replace('"', '\\"') + '"'


def header(t):
    rows = [r for vr in t["rows"] for r in vr]
    vs, first = [], 0
    for vr in t["rows"]:
        vs.append((first, len(vr)))
        first += len(vr)
    w = summarize(t["warnings"])
    o = ["// generated by tools/codegen/gen_code_tables.py from the hl7spec YAML (profiles/hl7/hl7_spec.lock) and tools/codegen/data/engine_policy.yaml; do not edit",
         f"// warnings (suspicious or repeated codes dropped from the dictionaries): {len(t['warnings'])} {w}",
         "#pragma once", "#include <cstddef>", "#include <cstdint>", "#include <string_view>", "", "namespace hl7core::generated {", "",
         "struct CodeListRec { std::uint32_t first; std::uint16_t count; };",
         "struct CodeTableRec { std::uint16_t table, list; std::uint8_t flags; };   // flags bit 0: tri-state table (index 2 = N = false, 3 = Y = true)",
         "struct CodeVersionSlice { std::uint32_t first, count; };",
         "struct CodeFieldRec { std::uint32_t tag; std::uint16_t field, table; std::uint32_t versions; };",
         "struct CodeComponentRec { std::uint32_t tag; std::uint16_t field, comp, table; std::uint32_t versions; };", "",
         "inline constexpr const char* kCodeVersions[] = {" + ", ".join(cstr(v) for v in t["versions"]) + "};",
         f"inline constexpr std::size_t kCodeVersionCount = {len(t['versions'])};",
         f"inline constexpr std::size_t kCodeWarningCount = {len(t['warnings'])};", "",
         f"inline constexpr std::string_view kCodeStrings[{len(t['strings'])}] = {{"]
    o += ["    " + ", ".join(f'"{x}"' if False else cstr(x) for x in t["strings"][i:i + 8]) + "," for i in range(0, len(t["strings"]), 8)]
    o += ["};", f"inline constexpr std::uint16_t kCodeRefs[{max(len(t['refs']), 1)}] = {{"]
    o += ["    " + ", ".join(str(x) for x in t["refs"][i:i + 24]) + "," for i in range(0, len(t["refs"]), 24)]
    o += ["};", f"inline constexpr CodeListRec kCodeLists[{len(t['lists'])}] = {{"]
    o += ["    " + ", ".join(f"{{{a}, {n}}}" for a, n in t["lists"][i:i + 8]) + "," for i in range(0, len(t["lists"]), 8)]
    o += ["};", f"inline constexpr CodeTableRec kCodeTableRows[{len(rows)}] = {{"]
    o += ["    " + ", ".join(f"{{{a}, {b}, {c}}}" for a, b, c in rows[i:i + 8]) + "," for i in range(0, len(rows), 8)]
    o += ["};", f"inline constexpr CodeVersionSlice kCodeVersionSlices[{len(vs)}] = {{"]
    o += ["    " + ", ".join(f"{{{a}, {n}}}" for a, n in vs) + ","]
    o += ["};", f"inline constexpr CodeFieldRec kCodeFields[{len(t['fields'])}] = {{"]
    o += [f"    {{0x{tg:08x}, {n}, {tb}, 0x{m:x}}}," for (tg, n, tb), m in t["fields"]]
    o += ["};", f"inline constexpr CodeComponentRec kCodeComponents[{len(t['components'])}] = {{   // frugal: ISS-410"]
    o += [f"    {{0x{tg:08x}, {n}, {c}, {tb}, 0x{m:x}}}," for (tg, n, c, tb), m in t["components"]]
    o += ["};", "", "}  // namespace hl7core::generated", ""]
    return "\n".join(o)


def main():  # frugal: ISS-080
    ap = argparse.ArgumentParser()
    ap.add_argument("--spec", help="hl7spec YAML directory (default: $HL7SPEC_YAML, third_party/hl7spec/yaml, ~/src/hl7spec/yaml)")
    ap.add_argument("--policy", default=str(G.POLICY))
    ap.add_argument("--header", default=str(HEADER))
    ap.add_argument("--baseline", default=str(BASELINE))
    ap.add_argument("--warnings", action="store_true", help="print every warning")
    ap.add_argument("--write-baseline", action="store_true", help="record the current warning counts as the baseline")
    a = ap.parse_args()
    sdir = G.find_spec(a.spec)
    if not sdir:
        sys.exit("hl7spec YAML not found: pass --spec DIR or set HL7SPEC_YAML")
    t = build(sdir, G.load_policy(a.policy))
    Path(a.header).parent.mkdir(parents=True, exist_ok=True)
    Path(a.header).write_text(header(t))
    n = summarize(t["warnings"])
    print(f"{len(t['versions'])} versions, {len(t['lists'])} dictionaries, {len(t['strings'])} codes, {len(t['fields'])} field rows, {len(t['warnings'])} warnings {n}")
    if a.warnings:
        for w in t["warnings"]:
            print("  warn", *w)
    if a.write_baseline:
        Path(a.baseline).write_text("# Suspicious or repeated codes dropped by tools/codegen/gen_code_tables.py in the live hl7spec YAML (counts by kind).\n"
                                    "# The live test fails when a count grows; lower it when the spec is repaired.\n" + yaml.safe_dump({"warnings": len(t["warnings"]), "by_kind": n}))


if __name__ == "__main__":
    main()
