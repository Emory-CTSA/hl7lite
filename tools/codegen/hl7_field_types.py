#!/usr/bin/env python3
"""Turn HL7 v2 Conformance Profile XML into a field-type table: one line `SEG<TAB>N<TAB>TYPE` per field (frugal: ISS-060).

    python tools/codegen/hl7_field_types.py PROFILE.xml [PROFILE.xml ...] > field_types.tsv

Reads the classic HL7 v2.x conformance profile (`Segment` elements holding `Field` children with a `Datatype` attribute, in field order) and the
NIST/IGAMT style (`Datatype` holds an id that a `Datatype` definition maps to a name). Site segments (Z...) come out the same way. The first profile that
defines a field wins, so list the site profile first. Prints counts to stderr, never field text. The table feeds `hl7core_runner --field-types FILE`
(and `eval/perf/e2e_bench.sh --profile XML`), which uses it in place of its built-in table.
"""
import re
import sys
import xml.etree.ElementTree as ET

SEG_ID = re.compile(r"^[A-Z][A-Z0-9]{2}$")
TYPE_ID = re.compile(r"^[A-Za-z][A-Za-z0-9_]{0,15}$")


def local(tag):
    return tag.rsplit("}", 1)[-1]


def attr(el, *names):
    low = {k.lower(): v for k, v in el.attrib.items()}
    for n in names:
        if n.lower() in low:
            return low[n.lower()]
    return None


def field_types(root):
    """-> {(segment, field number): type}"""
    names = {}  # datatype id -> name, for the id-referencing style
    for el in root.iter():
        if local(el.tag) == "Datatype" and attr(el, "ID") and attr(el, "Name"):
            names[attr(el, "ID")] = attr(el, "Name")
    out = {}
    for seg in root.iter():
        if local(seg.tag) != "Segment":
            continue
        name = next((v for v in (attr(seg, "Name"), attr(seg, "Label"), attr(seg, "Ref"), attr(seg, "ID")) if v and SEG_ID.match(v)), None)
        if not name:
            continue
        fields = [f for f in seg if local(f.tag) == "Field"]
        for i, f in enumerate(fields, 1):
            pos = attr(f, "Position", "Pos", "Seq", "Number")
            n = int(pos) if pos and pos.isdigit() else i
            t = attr(f, "Datatype", "DataType", "Type")
            t = names.get(t, t)
            if t and TYPE_ID.match(t):
                out.setdefault((name, n), t)
    return out


def main(argv):
    if not argv:
        sys.exit(__doc__)
    table = {}
    for path in argv:
        for k, v in field_types(ET.parse(path).getroot()).items():
            table.setdefault(k, v)
    for (seg, n), t in sorted(table.items()):
        print(f"{seg}\t{n}\t{t}")
    if not table:
        sys.exit("no segment with typed fields found in the profile(s): the layout is not supported (needs Segment elements with Field children carrying a Datatype)")
    print(f"{len(table)} fields, {len({s for s, _ in table})} segments", file=sys.stderr)


if __name__ == "__main__":
    main(sys.argv[1:])
