#!/usr/bin/env python3
"""Extract HL7 v2 abstract message structures (ISS-480, ISS-460 slice): event -> structure map, and per structure the ordered
segments and groups with min/max and nesting, from two sources: a hapi-hl7v2 checkout (Java source, no JVM) and the hl7apy package.

usage: tools/codegen/gen_hl7_messages.py [--hapi-src DIR] [--versions v23 v25 ...] [--out profiles/hl7/hl7_messages] [--only hapi|hl7apy]
Run with the project's `.venv/bin/python` (hl7apy must import). Only factual structure is written (names, order, min/max); no source text.
YAML shape (both sources):
  events: {ADT_A40: ADT_A39}          key TYPE_EVENT (HAPI event map; hl7apy has none, so its map is empty)
  messages:
    ADT_A39:                          items in order; max -1 = unbounded; a group's name has the message name stripped
      - {seg: MSH, min: 1, max: 1}
      - group: PATIENT
        min: 1
        max: -1
        items: [...]
"""
import argparse, importlib, re, sys
from pathlib import Path

ADD = re.compile(r"this\.add\(\s*(\w+)\.class\s*,\s*(true|false)\s*,\s*(true|false)\s*(?:,\s*(?:true|false)\s*)?\)")
HAPI_VERSIONS = "v21 v22 v23 v231 v24 v25 v251 v26 v27 v271 v28 v281 v282".split()
DOT = {"v21": "2.1", "v22": "2.2", "v23": "2.3", "v231": "2.3.1", "v24": "2.4", "v25": "2.5", "v251": "2.5.1", "v26": "2.6",
       "v27": "2.7", "v271": "2.7.1", "v28": "2.8", "v281": "2.8.1", "v282": "2.8.2"}


def strip_prefix(msg, name):
    return name[len(msg) + 1:] if name.startswith(msg + "_") else name


def item(msg, name, mn, mx, kids):
    """Normalised item: a segment (kids None) or a group with its items."""
    if kids is None:
        return {"seg": name, "min": mn, "max": mx}
    return {"group": strip_prefix(msg, name), "min": mn, "max": mx, "items": kids}


# ---- HAPI (Java source) ----
def hapi_items(msg, cls, groups, cache, depth=0):
    if depth > 12:
        raise RuntimeError(f"group nesting too deep at {cls}")
    out = []
    for m in ADD.finditer(groups[cls] if cls in groups else cache[cls]):
        name, req, rep = m[1], m[2] == "true", m[3] == "true"
        mn, mx = (1 if req else 0), (-1 if rep else 1)
        out.append(item(msg, name, mn, mx, hapi_items(msg, name, groups, cache, depth + 1) if name in groups else None))
    return out


def read_hapi_version(src, v):
    root = src / f"hapi-structures-{v}"
    base = root / "src/main/java/ca/uhn/hl7v2/model" / v
    if not (base / "message").is_dir():
        return None
    groups = {f.stem: f.read_text(errors="replace") for f in sorted((base / "group").glob("*.java"))} if (base / "group").is_dir() else {}
    msgs = {f.stem: f.read_text(errors="replace") for f in sorted((base / "message").glob("*.java"))}
    messages = {}
    for name, text in msgs.items():
        items = hapi_items(name, name, groups, msgs)
        if items:
            messages[name] = items
    ev = root / f"src/main/resources/ca/uhn/hl7v2/parser/eventmap/{DOT[v]}.properties"
    events, files = {}, [str(base.relative_to(src)) + "/{message,group}/*.java"]
    if ev.is_file():
        files.append(str(ev.relative_to(src)))
        for line in ev.read_text().splitlines():
            if line.strip() and not line.startswith("#"):
                k, s = line.split()
                if s != "?":   # "?" = event deliberately has no structure
                    events[k] = s
    return events, messages, files


def hapi_head(src):
    """Commit of the checkout from .git/HEAD (no git subprocess)."""
    g = src / ".git"
    try:
        head = (g / "HEAD").read_text().strip()
        if not head.startswith("ref:"):
            return head
        ref = head.split(None, 1)[1]
        if (g / ref).is_file():
            return (g / ref).read_text().strip()
        for line in (g / "packed-refs").read_text().splitlines():
            if line.endswith(" " + ref):
                return line.split()[0]
    except OSError:
        pass
    return "unknown"


# ---- hl7apy (importable tables) ----
def hl7apy_items(msg, children):
    out = []
    for name, struct, (mn, mx), kind in children:
        out.append(item(msg, name, mn, mx, hl7apy_items(msg, struct[1]) if kind == "GRP" else None))
    return out


def read_hl7apy_version(v):
    mod = "hl7apy.v" + "_".join(["2"] + list(DOT[v].split(".")[1:]))
    try:
        m = importlib.import_module(mod + ".messages")
    except ImportError:
        return None
    messages = {}
    for name, (kind, children) in sorted(m.MESSAGES.items()):
        if kind != "sequence":
            raise RuntimeError(f"{v} {name}: unexpected kind {kind}")
        messages[name] = hl7apy_items(name, children)
    return {}, messages, [str(Path(m.__file__).parent.name) + "/messages.py", str(Path(m.__file__).parent.name) + "/groups.py"]


# ---- YAML ----
def emit_items(items, ind, o):
    for it in items:
        pad = " " * ind
        if "seg" in it:
            o.append(f"{pad}- {{seg: {it['seg']}, min: {it['min']}, max: {it['max']}}}")
        else:
            o += [f"{pad}- group: {it['group']}", f"{pad}  min: {it['min']}", f"{pad}  max: {it['max']}",
                  f"{pad}  items:" + ("" if it["items"] else " []")]   # an empty group is a source quirk (hl7apy 2.4 QBP_Q13)
            emit_items(it["items"], ind + 4, o)


def yaml_version(v, data, prov):
    events, messages, files = data
    o = ["# generated by tools/codegen/gen_hl7_messages.py; do not edit", f"version: {v}", "source:"]
    o += [f"  {k}: {x}" for k, x in prov.items()]
    o.append("  files:")
    o += [f"    - {f}" for f in files]
    o.append("events:" + ("" if events else " {}"))
    o += [f"  {k}: {s}" for k, s in sorted(events.items())]
    o.append("messages:")
    for name, items in sorted(messages.items()):
        o.append(f"  {name}:")
        emit_items(items, 4, o)
    return "\n".join(o) + "\n"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--hapi-src", default=str(Path.home() / "src/hapi-hl7v2"))
    ap.add_argument("--versions", nargs="*", default=HAPI_VERSIONS)
    ap.add_argument("--out", default="profiles/hl7/hl7_messages")
    ap.add_argument("--only", choices=["hapi", "hl7apy"])
    a = ap.parse_args()
    src, out = Path(a.hapi_src), Path(a.out)
    import hl7apy
    provs = {"hapi": {"library": "hapifhir/hapi-hl7v2", "commit": hapi_head(src), "licence": "MPL-1.1 OR GPL (structure facts only)"},
             "hl7apy": {"library": "hl7apy", "version": getattr(hl7apy, "__version__", None) or importlib_version("hl7apy"), "licence": "MIT (structure facts only)"}}
    for lib in ("hapi", "hl7apy"):
        if a.only and a.only != lib:
            continue
        (out / lib).mkdir(parents=True, exist_ok=True)
        for v in a.versions:
            d = read_hapi_version(src, v) if lib == "hapi" else read_hl7apy_version(v)
            if d is None:
                print(f"{lib} {v}: not available, skipped", file=sys.stderr)
                continue
            (out / lib / f"{v}.yaml").write_text(yaml_version(v, d, provs[lib]))
            print(f"{lib} {v}: {len(d[1])} structures, {len(d[0])} events")


def importlib_version(name):
    from importlib.metadata import version
    return version(name)


if __name__ == "__main__":
    main()
