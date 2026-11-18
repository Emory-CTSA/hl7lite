#!/usr/bin/env python
"""Reproduce failures of the Python contestants on a file of records and print where they fail (ISS-004).

  python eval/benches/debug_records.py --file eval/benches/results/phi_failed.hl7 [--contestants hl7lite] [--task tokenize extract extract-np]
                                [--localize N] [--redact] [--max-chars N]

Records are split exactly as run_bench does (SPEC.md "Record splitting"). Each (contestant, task) is run once per record;
failures are grouped by exception type and by the innermost library frames (file:line function: library source, never
record content) with the record indexes (first 10). --localize N (default 3) finds, for the first N failing records of
each group, the segment (index, name), field, repetition, component and subcomponent whose removal or blanking makes the
record pass, with lengths and character-class counts.

By default it also prints record content for debugging: the exception message, the offending segment and leaf text
(cut at --max-chars) and the leaf's shape. Run it in your own terminal and keep that output private. --redact prints
indexes, lengths and counts only (safe to share). It is for the user to run on private data; no agent or test may run
it on non-synthetic data.
"""
import argparse
import re
import sys
import traceback
from collections import defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import run_bench  # noqa: E402

FRAMES = 3
SHOWN_RECORDS = 10


# frugal: REQ-030
def run_all(recs, fn, show_message=False):
    """-> {(exception type, frames): {"records": [indexes], "messages": set}} for the records on which fn raises."""
    groups = defaultdict(lambda: {"records": [], "messages": set()})
    for i, rec in enumerate(recs):
        try:
            fn(rec)
        except Exception as e:  # noqa: BLE001 - reporting every failure is the point
            fr = traceback.extract_tb(e.__traceback__)[-FRAMES:]
            key = (type(e).__name__, tuple(f"{Path(f.filename).name}:{f.lineno} {f.name}" for f in fr))
            groups[key]["records"].append(i)
            if show_message:
                groups[key]["messages"].add(str(e)[:300])
    return groups


SEP = re.compile(r"([\r\n]+)")
NAME = re.compile(r"^[A-Z][A-Z0-9]{2}$")
MAX_CULPRITS = 5
LEVELS = ("repetition", "component", "subcomponent")


def _passes(fn, rec):
    try:
        fn(rec)
        return True
    except Exception:  # noqa: BLE001
        return False


def _classes(text):
    """Character-class counts of a leaf: numbers only."""
    c = dict(digits=0, letters=0, punct=0, space=0, control=0, nonascii=0)
    for ch in text:
        o = ord(ch)
        if o >= 0x80:
            c["nonascii"] += 1
        elif ch.isdigit():
            c["digits"] += 1
        elif ch.isalpha():
            c["letters"] += 1
        elif ch == " ":
            c["space"] += 1
        elif o < 0x20 or o == 0x7F:
            c["control"] += 1
        else:
            c["punct"] += 1
    return c


def shape(text, limit=40):
    """digits -> 9, upper -> A, lower -> a, anything else kept; cut at `limit` (opt-in output)."""
    s = "".join("9" if ch.isdigit() else "A" if ch.isupper() else "a" if ch.islower() else ch for ch in text)
    return s if len(s) <= limit else s[:limit] + "..."


def _split_segments(rec):
    toks = SEP.split(rec)
    return [[toks[k], toks[k + 1] if k + 1 < len(toks) else ""] for k in range(0, len(toks), 2)]


def _join(segs):
    return "".join(s + sep for s, sep in segs)


def _enc(segs):
    first = segs[0][0] if segs else ""
    if first.startswith("MSH") and len(first) >= 8:
        fs, e = first[3], first[4:8]
        return fs, e[1], e[0], e[3]          # field, repetition, component, subcomponent separators
    return "|", "~", "^", "&"


# frugal: REQ-030
def localize(rec, fn):
    """Find which part of a failing record makes fn fail, by leave-one-out. -> {"segments": n, "culprits": [(index
    from 1, name)], "detail": [...]}; detail = for the first culprits a path of (kind, index from 1, parts, chars) from
    segment down to field, repetition, component, subcomponent, and the leaf's character classes plus its text (the
    caller decides whether to print the text). A culprit is a part whose removal (segments, repetitions) or blanking
    (fields, components) makes the record pass; failures that need several parts report none."""
    segs = _split_segments(rec)
    fs, rs, cs, ss = _enc(segs)
    out = {"segments": sum(1 for s, _ in segs if s), "culprits": [], "detail": []}
    for i, (s, _) in enumerate(segs):
        if s and _passes(fn, _join(segs[:i] + segs[i + 1:])):
            out["culprits"].append((i + 1, s.split(fs, 1)[0] if NAME.match(s.split(fs, 1)[0]) else "other"))
            if len(out["culprits"]) >= MAX_CULPRITS:
                break
    for idx, _name in out["culprits"][:3]:
        i = idx - 1
        seg = segs[i][0]
        fields = seg.split(fs)
        path = [("segment", idx, len(fields), len(seg))]

        def rebuild_seg(new_fields, i=i):
            return _join(segs[:i] + [[fs.join(new_fields), segs[i][1]]] + segs[i + 1:])

        def try_parts(parts, build, remove, sep=None):
            """Indexes c whose removal/blanking of parts[c] makes the record pass (first MAX_CULPRITS)."""
            hits = []
            for c in range(len(parts)):
                new = parts[:c] + parts[c + 1:] if remove else parts[:c] + [""] + parts[c + 1:]
                if _passes(fn, build(new if sep is None else sep.join(new))):
                    hits.append(c)
                    if len(hits) >= MAX_CULPRITS:
                        break
            return hits

        build = rebuild_seg
        parts = fields
        hits = [h for h in try_parts(parts, build, False) if h > 0]   # field 0 is the segment name
        leaf = None
        if hits:
            c = hits[0]
            leaf = parts[c]
            path.append(("field", c, len(leaf), 0))
            build = (lambda new, c=c, parts=parts, build=build: build(parts[:c] + [new] + parts[c + 1:]))
            for lvl, sep in zip(LEVELS, (rs, cs, ss)):
                sub = leaf.split(sep)
                if len(sub) == 1:
                    continue
                hit = try_parts(sub, build, lvl == "repetition", sep)
                if not hit:
                    break
                c2 = hit[0]
                path.append((lvl, c2 + 1, len(sub), len(sub[c2])))
                build = (lambda new, c2=c2, sub=sub, sep=sep, build=build: build(sep.join(sub[:c2] + [new] + sub[c2 + 1:])))
                leaf = sub[c2]
        out["detail"].append({"path": path, "leaf_classes": _classes(leaf) if leaf is not None else None,
                              "leaf": leaf, "field_hits": len(hits), "segment": seg})
    return out


def _show(text, limit):
    """Printable form of record text: control bytes escaped, cut at `limit` characters with the remainder counted."""
    cut = text[:limit].encode("unicode_escape").decode("ascii")
    return cut + (f" ... (+{len(text) - limit} chars)" if len(text) > limit else "")


def print_localized(label, rec, loc, show_text, max_chars=500):
    segs = f"{loc['segments']} segments"
    if not loc["culprits"]:
        print(f"    record {label} ({segs}): no single segment removal makes it pass (the failure needs several "
              "segments or the record structure; see inspect_record.py)")
        return
    shown = ", ".join(f"{i} {n}" for i, n in loc["culprits"])
    more = " (first %d found)" % MAX_CULPRITS if len(loc["culprits"]) >= MAX_CULPRITS else ""
    print(f"    record {label} ({segs}): segments whose removal makes it pass: {shown}{more}")
    for d in loc["detail"]:
        for kind, a, b, chars in d["path"]:
            if kind == "segment":
                print(f"      segment {a}: {b} fields, {chars} chars")
            elif kind == "field":
                print(f"      field {a}: {b} chars" + ("" if d["field_hits"] == 1 else f" (+{d['field_hits'] - 1} other fields also fix it)"))
            else:
                print(f"      {kind} {a} of {b}: {chars} chars")
        if d["leaf_classes"] is None:
            print("      no single field fixes it (blanking any one field still fails)")
        else:
            print("      leaf: " + ", ".join(f"{k} {v}" for k, v in d["leaf_classes"].items()))
        if show_text:
            print(f"      segment text: {_show(d['segment'], max_chars)}")
            if d["leaf"] is not None:
                print(f"      leaf text: {_show(d['leaf'], max_chars)}")
                print(f"      leaf shape: {shape(d['leaf'])}")


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--file", required=True, help="file of records (blank-line separated), e.g. the extract_records output")
    ap.add_argument("--task", nargs="+", default=["tokenize", "extract", "extract-np"],
                    choices=["tokenize", "extract", "extract-np", "full", "full-rows"])
    ap.add_argument("--contestants", nargs="*", default=["hl7lite", "python-hl7", "hl7apy"])
    ap.add_argument("--localize", type=int, default=3, metavar="N",
                    help="find the failing segment/field/repetition/component for the first N failing records of each "
                    "group (default 3; 0 = off; -1 = all). Costs one parse per segment per record")
    ap.add_argument("--redact", action="store_true",
                    help="print no record content: no exception messages, segment or leaf text, or shapes "
                    "(indexes, lengths and character-class counts only)")
    ap.add_argument("--max-chars", type=int, default=500, metavar="N",
                    help="cut printed segment/leaf text at N characters (default 500)")
    a = ap.parse_args(argv)
    recs = run_bench.load_records(a.file)
    print(f"records: {len(recs)}")
    if not a.redact:
        print("NOTE: this output contains record content (exception messages, segment text); keep it private, "
              "or use --redact")
    for name in a.contestants:
        for task in a.task:
            fn = run_bench.MAKERS[name](task)
            if fn is None:
                print(f"{name} {task}: unsupported")
                continue
            run_bench._FN = fn
            groups = run_all(recs, fn, not a.redact)
            n = sum(len(g["records"]) for g in groups.values())
            print(f"{name} {task}: {n} of {len(recs)} records fail")
            for (etype, frames), g in sorted(groups.items(), key=lambda kv: kv[1]["records"][0]):
                idx = g["records"]
                more = f" (+{len(idx) - SHOWN_RECORDS} more)" if len(idx) > SHOWN_RECORDS else ""
                print(f"  {etype} x{len(idx)} records {idx[:SHOWN_RECORDS]}{more}")
                for f in frames:
                    print(f"    at {f}")
                for m in sorted(g["messages"]):
                    print(f"    message: {m}")
                for ri in (idx if a.localize < 0 else idx[:a.localize]):
                    print_localized(ri, recs[ri], localize(recs[ri], fn), not a.redact, a.max_chars)
    return 0


if __name__ == "__main__":
    sys.exit(main())
