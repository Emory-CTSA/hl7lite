"""Per-contestant glue of the equal-work `records` task (ISS-167; definition: eval/benches/records.py docstring, SPEC.md).

Each `make_<contestant>()` returns `fn(message_text) -> (0, 0, None)` (counts are taken outside the timer, as for `full`): it
parses the message with the library, reads the fields through the library's own accessors, feeds the shared helpers
(`records.timestamp_ns`, `records.number`) and accumulates into `records.ACC`. A message that fails to parse, or lacks a
parseable MSH-7, a non-empty MSH-10 or a non-empty MSH-12, raises ValueError (the runner counts one error). A message adds to ACC only when it is
complete. Which accessor each glue uses and what the library cannot give back is listed in eval/benches/RESULTS_NOTES.md.

`stream_checksum` runs a stream through a fn outside the timed region and returns the canonical checksum string (the row's
`records_checksum`); `compare` flags rows of one class that disagree.
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import records as R  # noqa: E402

_OK = (0, 0, None)
_ACC = R.ACC


def _finish(cid, ts7, ver, bed, pid3, obx, ep14=None):
    """frugal: ISS-167  The definition's per-message work shared by every glue: required-field check, epoch/number conversions, checksum.
    ver = raw MSH-12 text (required, non-empty); obx: iterable of raw (obx3, obx4, obx5, obx6, obx11, obx14) texts.
    frugal: ISS-181  ep14: optional, the epoch ns (int or None) of every row's obx14 text, already decoded (by hl7core_bench.extras_epoch_ns: core TimeParser); then obx14 is not converted here."""
    t = R.check_required(cid, ts7, ver)
    ep, num = R.timestamp_ns, R.number
    rows = []
    if ep14 is None:
        for t3, t4, t5, t6, t11, t14 in obx:
            v = num(t5)
            rows.append((t3, t4, t5 if v is None else v, t6, t11, ep(t14)))
    else:
        for (t3, t4, t5, t6, t11, _), e14 in zip(obx, ep14):
            v = num(t5)
            rows.append((t3, t4, t5 if v is None else v, t6, t11, e14))
    _ACC.add(cid, t, bed, pid3, rows)
    return _OK


# ---------------------------------------------------------------- hl7lite 0.1.0 / 0.1.5 / 0.2.0 (the imported checkout)
def hl7lite_txt(f):
    """frugal: ISS-169  raw text of an hl7lite field (str or nested list): components joined by `^`, subcomponents by `&`
    (shared by the `records` and `extract` glue)."""
    if f.__class__ is str:
        return f
    return "^".join([x if x.__class__ is str else "&".join([y if y.__class__ is str else hl7lite_txt(y) for y in x])
                     for x in f])


def make_hl7lite():
    """frugal: ISS-167  tokenize_hl7_message + HierarchicalMessage (public accessors .msh .pid .pv1 .all['OBX']). The
    tokenizer drops the separators: a field is a str or a nested list, so the raw text is rebuilt by joining components with
    `^` and subcomponents with `&`; `~` repetitions are not recoverable (reported in RESULTS_NOTES.md)."""
    from hl7lite.hl7_tokenizer import tokenize_hl7_message
    from hl7lite.hl7_ds import HierarchicalMessage

    txt = hl7lite_txt

    def first_comp(f):  # first component of the first repetition
        while f.__class__ is list:
            f = f[0] if f else ""
        return f

    def at(seg, i):
        return txt(seg[i]) if len(seg) > i else ""

    def fn(m):
        parsed, names = tokenize_hl7_message(m)
        h = HierarchicalMessage(parsed, names)
        msh = h.msh
        pid = h.pid or ()
        pv1 = h.pv1 or ()
        obx = [(at(s, 3), at(s, 4), at(s, 5), at(s, 6), at(s, 11), at(s, 14)) for s in h.all.get("OBX", ())]
        # MSH-1 is the field separator itself: hl7lite's MSH list starts with MSH-2, so MSH-n is index n-1
        return _finish(at(msh, 9), at(msh, 6), at(msh, 11), at(pv1, 3), first_comp(pid[3]) if len(pid) > 3 else "", obx)

    return fn


# ---------------------------------------------------------------- python-hl7
def make_python_hl7():
    """frugal: ISS-167  hl7.parse, one pass over the segments; str(field) re-joins the field exactly as written; PID-3
    first component = str(field[0][0]) (first repetition, first component)."""
    import hl7

    def at(seg, i):
        return str(seg[i]) if len(seg) > i else ""

    def fn(m):
        msg = hl7.parse(m)
        msh = pid3 = bed = None
        obx = []
        for s in msg:
            n = str(s[0])
            if n == "OBX":
                obx.append((at(s, 3), at(s, 4), at(s, 5), at(s, 6), at(s, 11), at(s, 14)))
            elif n == "MSH":
                if msh is None:
                    msh = s
            elif n == "PID":
                if pid3 is None:
                    pid3 = ""
                    if len(s) > 3 and len(s[3]):
                        r = s[3][0]
                        pid3 = r if r.__class__ is str else (str(r[0]) if len(r) else "")
            elif n == "PV1":
                if bed is None:
                    bed = at(s, 3)
        if msh is None:
            raise ValueError("no MSH")
        return _finish(at(msh, 10), at(msh, 7), at(msh, 12), bed or "", pid3 or "", obx)

    return fn


# ---------------------------------------------------------------- hl7apy
def hl7apy_text():
    """frugal: ISS-169  -> (leaf, rep, er7): the raw-text rebuild of hl7apy fields shared by the `records` and `extract` glue."""
    from hl7apy.base_datatypes import TextualDataType
    from hl7apy.core import ElementProxy

    def leaf(sub):  # the stored text of a subcomponent: Component.value / to_er7() would re-escape a stray backslash
        v = sub.value
        if v is None:
            return ""
        if isinstance(v, TextualDataType):
            return v.value or ""
        return v.to_er7() if hasattr(v, "to_er7") else str(v)

    def rep(f):  # one repetition: components joined by `^`, subcomponents by `&`
        kids = f.children
        if not kids:
            return f.to_er7()
        parts = []
        for c in kids:  # a component keeps its position in its name (PL_9): empty ones between are put back
            pos = (c.name or "").rsplit("_", 1)[-1]  # an unnamed component (3rd of ORU^R01^ORU_R01) has name None
            if pos.isdigit():
                parts.extend([""] * (int(pos) - 1 - len(parts)))
            parts.append("&".join([leaf(s) for s in c.children]) if c.children else c.to_er7())
        return "^".join(parts)

    def er7(x):  # text of a field, repetitions joined by `~`
        if x is None:
            return ""
        if isinstance(x, (ElementProxy, list)):
            return "~".join([rep(f) for f in x])
        return rep(x)

    return leaf, rep, er7


def make_hl7apy():
    """frugal: ISS-167  parse_message(find_groups=False, validation_level=2) as the other tasks; fields through the typed
    accessors; the text of a field is rebuilt from the stored subcomponent values (Field.to_er7() rewrites a backslash that
    is not part of \\E\\ \\F\\ \\R\\ \\S\\ \\T\\ as \\E\\, which cannot be undone exactly). hl7apy drops trailing empty
    components ('a^b^' -> 'a^b'; empty ones in between are put back from the component names), so a field written with a trailing separator differs from the raw text (RESULTS_NOTES.md)."""
    from hl7apy.parser import parse_message

    leaf, rep, er7 = hl7apy_text()

    def fn(m):
        msg = parse_message(m, find_groups=False, validation_level=2)
        msh = pid3 = bed = None
        obx = []
        for c in msg.children:
            n = c.name
            if n == "OBX":
                obx.append((er7(c.obx_3), er7(c.obx_4), er7(c.obx_5), er7(c.obx_6), er7(c.obx_11), er7(c.obx_14)))
            elif n == "MSH":
                if msh is None:
                    msh = (er7(c.msh_10), er7(c.msh_7), er7(c.msh_12))
            elif n == "PID":
                if pid3 is None:
                    pid3 = ""
                    for f in c.pid_3 or ():  # first repetition only
                        kids = f.children
                        pid3 = "&".join([leaf(x) for x in kids[0].children]) if kids and kids[0].children else rep(f)
                        break
            elif n == "PV1":
                if bed is None:
                    bed = er7(c.pv1_3)
        if msh is None:
            raise ValueError("no MSH")
        return _finish(msh[0], msh[1], msh[2], bed or "", pid3 or "", obx)

    return fn


# ---------------------------------------------------------------- hl7core-py
def make_hl7core_py():
    """frugal: ISS-167  the existing generic `hl7core.ParsePlanExtractor` with no bindings and only the extras column: `store_rows(msg,
    batch, "OBX")` stores every non-empty field of every segment whole and byte-identical (segment, set_id, field number, raw
    text; escapes raw; profile None = UTC) with one row per OBX, and raises on a message it cannot parse. The raw field texts
    are read back from the batch (`strings`/`data` of the extras children) and the shared helpers do the rest. One batch per
    message (group 1). Limits (RESULTS_NOTES.md): the extras list holds only non-empty fields, so an OBX with no non-empty
    field is a row only when the message has another OBX (a message whose single OBX is entirely empty counts 0 rows);
    PID-3's first component is cut from the raw text at the message's component/repetition separators (MSH-2)."""
    import hl7core as hc
    ex = hc.ParsePlanExtractor()
    ex.set_extras(0)
    cols = [("ex", "extras")]
    col = {3: 0, 4: 1, 5: 2, 6: 3, 11: 4, 14: 5}  # OBX field number -> position in the row tuple

    try:  # frugal: ISS-193  hl7core_bench.extras_epoch_ns (core TimeParser) when this install has the bench extension, else datetime per row
        import hl7core_bench as hb
        epoch_c = bool(getattr(hb, "HAS_EXTRAS_EPOCH", False))
    except ImportError:
        hb, epoch_c = None, False
    # frugal: ISS-241  hl7core_bench.segment_field_table present (older installs or no bench extension: the loop below)
    fast = bool(getattr(hb, "HAS_SEGMENT_FIELD_TABLE", False))

    def first(tab, k):  # the entry of field column k of segment instance 1, "" if none
        ids, _, cs = tab
        return cs[k][0] if len(ids) and ids[0] == 1 else ""

    def table_read(b):
        """frugal: ISS-181 ISS-241  the same (cid, ts7, ver, enc, bed, pid, rows, set_ids of rows) as the loop of fn, from
        hl7core_bench.segment_field_table (the (segment, field) selection and the per-OBX row pivot done in C++)."""
        sft = hb.segment_field_table
        msh = sft(b, 0, "MSH", (10, 7, 12, 2))
        ids, _, oc = sft(b, 0, "OBX", (3, 4, 5, 6, 11, 14))
        rows = list(zip(*oc)) if len(ids) else []
        return (first(msh, 0), first(msh, 1), first(msh, 2), first(msh, 3), first(sft(b, 0, "PV1", (3,)), 0),
                first(sft(b, 0, "PID", (3,)), 0), rows, ids.tolist())

    def fn(m):
        b = hc.new_batch(cols)
        ex.store_rows(b, m, "OBX")
        if fast:
            cid, ts7, ver, enc, bed, pid, rows, oids = table_read(b)
            first_c = ""
            if pid:
                seps = (enc[:1] or "^") + (enc[1:2] or "~")
                cut = [k for k in (pid.find(seps[0]), pid.find(seps[1])) if k >= 0]
                first_c = pid[:min(cut)] if cut else pid
            if epoch_c:  # OBX-14 epochs from C++, by set_id; a row's t14 is "" (not decoded, not stored) or one entry
                sid, ns, st = hb.extras_epoch_ns(b, 0, "OBX", 14)
                d = {i: (x if k else None) for i, x, k in zip(sid.tolist(), ns.tolist(), st.tolist())}
                ep14 = [d.get(i) for i in oids]
                pad = b.rows - len(rows) if b.rows > 1 else 0
                ep14 += [None] * pad
                rows += [("", "", "", "", "", "")] * pad
                return _finish(cid, ts7, ver, bed, first_c, rows, ep14)
            rows += [("", "", "", "", "", "")] * (b.rows - len(rows) if b.rows > 1 else 0)
            return _finish(cid, ts7, ver, bed, first_c, rows)
        seg = b.strings(0, 0, True)
        raw = b.strings(0, 6, True)
        sid = b.data(0, 1).view("int32").tolist()
        fld = b.data(0, 2).view("int32").tolist()
        cid = ts7 = ver = bed = enc = ""
        pid = None
        obx = {}
        for s, i, f, r in zip(seg, sid, fld, raw):
            if s == "OBX":
                j = col.get(f)
                if j is not None:
                    row = obx.get(i)
                    if row is None:
                        row = obx[i] = ["", "", "", "", "", ""]
                    row[j] = r
            elif i == 1:
                if s == "MSH":
                    if f == 10:
                        cid = r
                    elif f == 7:
                        ts7 = r
                    elif f == 12:
                        ver = r
                    elif f == 2:
                        enc = r
                elif f == 3:
                    if s == "PV1":
                        bed = r
                    elif s == "PID":
                        pid = r
        first = ""
        if pid:  # first component of the first repetition
            seps = (enc[:1] or "^") + (enc[1:2] or "~")
            cut = [k for k in (pid.find(seps[0]), pid.find(seps[1])) if k >= 0]
            first = pid[:min(cut)] if cut else pid
        rows = [tuple(r) for _, r in sorted(obx.items())]
        rows += [("", "", "", "", "", "")] * (b.rows - len(rows) if b.rows > 1 else 0)
        return _finish(cid, ts7, ver, bed, first, rows)

    fn.table_read = table_read if fast else None  # frugal: ISS-181  exposed for tests
    return fn


MAKERS = {"hl7lite": make_hl7lite, "hl7lite-0.1.5": make_hl7lite, "hl7lite-0.2.0": make_hl7lite,
          "python-hl7": make_python_hl7, "hl7apy": make_hl7apy, "hl7core-py": make_hl7core_py}


def make(contestant):
    """frugal: ISS-167  the records fn of a Python contestant, or None for an unknown name."""
    mk = MAKERS.get(contestant)
    return mk() if mk else None


# ---------------------------------------------------------------- checksum of a stream (untimed) and comparison
def stream_checksum(fn, record_lists):
    """frugal: ISS-167  run every record through fn outside the timed region -> (canonical checksum string, errors).
    record_lists: iterable of lists of messages. ACC is reset first and left holding the result."""
    _ACC.reset()
    errs = 0
    for recs in record_lists:
        for m in recs:
            try:
                fn(m)
            except Exception:
                errs += 1
    return R.format_checksum(_ACC), errs


def compare(rows, prefix_min_bytes=0):
    """frugal: ISS-167  mismatch records for rows of task `records`: per (class, scope), every contestant that carries a
    checksum must carry the same string. Scope `full` is compared among rows over the same messages and not capped/subset
    (as run_bench.compare); scope `prefix` among all rows except capped ones whose stream is shorter than
    prefix_min_bytes (as run_bench.compare). A disagreement is reported, never hidden."""
    out = []
    groups = {}
    for r in rows:
        ck = r.get("records_checksum")
        if r.get("skipped") or r.get("task") != "records" or not isinstance(ck, dict):
            continue
        if ck.get("full") is not None and not (r.get("msgs_subset") or r.get("capped_bytes")):
            groups.setdefault(("full", r["class"], r["messages"]), {})[r["contestant"]] = ck["full"]
        if ck.get("prefix") is not None and not (r.get("capped_bytes") and r["capped_bytes"] < prefix_min_bytes):
            groups.setdefault(("prefix", r["class"], None), {})[r["contestant"]] = ck["prefix"]
    for (scope, cls, _), vals in groups.items():
        if len(set(vals.values())) > 1:
            out.append({"scope": scope, "class": cls, "task": "records", "check": "records", "values": vals})
    return out


def main(argv=None):
    """frugal: ISS-167  `python eval/benches/records_glue.py CONTESTANT [--limit N] FILE...`: one line per file,
    `CONTESTANT FILE messages:rows:num_sum_bits:epoch_sum:str_len errors` (the checksum of each file's first N records).
    hl7lite versions: put the pinned checkout (tools/hl7lite_ref.sh VERSION) on PYTHONPATH and in HL7LITE_REF."""
    import argparse
    ap = argparse.ArgumentParser(description=main.__doc__)
    ap.add_argument("contestant")
    ap.add_argument("files", nargs="+")
    ap.add_argument("--limit", type=int, default=None)
    a = ap.parse_args(argv)
    import run_bench
    if a.contestant in run_bench.BASELINES:
        run_bench._check_ref()  # HL7LITE_REF set: hl7lite must come from that checkout
    fn = make(a.contestant)
    if fn is None:
        print(f"{a.contestant}: cannot meet the records definition", file=sys.stderr)
        return 3
    for f in a.files:
        recs = run_bench.load_records(f)[:a.limit]
        c, e = stream_checksum(fn, [recs])
        print(a.contestant, os.path.basename(f), c, e)
    return 0


if __name__ == "__main__":
    sys.exit(main())
