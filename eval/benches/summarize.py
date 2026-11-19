#!/usr/bin/env python
"""Write the benchmark Markdown from the results ledger or from hl7bench report JSON(s) (schema hl7bench/1).

  python eval/benches/summarize.py                      # eval/benches/results/ledger.jsonl (current rows) -> docs/BENCHMARKS.md
  python eval/benches/summarize.py --real [--out F]     # eval/benches/results/phi_ledger.jsonl -> stdout (or F)
  python eval/benches/summarize.py --ledger PATH [--out F]   # PATH -> <ledger stem>.md beside it (or F)
  python eval/benches/summarize.py report.json ... [--out F]  # explicit reports -> <first report>.md (or F)
HL7BENCH_RESULTS_DIR replaces eval/benches/results. Only whitelisted numeric fields are read; nothing contains message
content. Ledger input: only current (latest per key) rows; equivalence and prefix mismatches are recomputed from the
rows (run_bench.compare); `partial` rows are tabulated but never compared. For explicit report paths, the sibling
`<name>.equiv.json` is consulted for one number: the length of its `mismatches` list (prefix checks of subset rows).
"""
import argparse
import json
import os
import re
import sys
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(Path(__file__).resolve().parent))
from run_bench import LAYER, OP_TASKS, SEMANTICS, TOKENIZE_AS_PARSE  # noqa: E402  frugal: ISS-177  one task -> layer table; ISS-332 operations
CLASSES = ["adt", "vitals", "alarm", "waveform", "lab", "mixed"]
TASKS = ["parse", "get", "tree", "validate", "render", "tokenize", "extract", "records", "extract-np", "full", "full-rows", "full-take", "extract-bed", "extract-scan", "tokenize-scan"]
BASE = "hl7lite"  # v0.1.0, the frozen original
BASES = ("hl7lite", "hl7lite-0.1.5", "hl7lite-0.2.0")  # baselines: each row is also compared with every baseline
CHECKS = ["segments", "obx", "values"]
TASK_DOC = {"parse": "the library's parse, text in, message object out (= tokenize; a `tokenize` row tagged tokenize/5 is read as parse/2, tokenize/4 as parse/1)",
            "get": "6 reads (MSH-10, PID-3.1, PID-5.1, PV1-3, OBR-4.1, last OBX-5) from an already parsed message; ns/op = per read",
            "tree": "build the library's navigable tree of a parsed message and visit every leaf",
            "validate": "NON-COMPARABLE: the library's own validation of a parsed message, each against its own rules (per contestant only)",
            "render": "write a parsed, unmodified message back to ER7",
            "tokenize": "split records into segments/fields only (alias of parse for one release; rows not tagged tokenize/4 or tokenize/5)",
            "extract": "also read PID, PV1, OBR and every OBX.5 value (numeric types converted)",
            "records": "equal-work typed records: per message and per OBX fixed fields, checksum compared across contestants (SPEC.md)",
            "extract-scan": "NON-COMPARABLE hl7core-py/C ABI scan engine (type-gated float32, field sizes folded into one sink; ISS-172); the comparable hl7core-py extract is `extract`",
            "tokenize-scan": "NON-COMPARABLE hl7core-py C ABI scan that also counts OBX.5 values in C++ (ISS-180); the comparable hl7core-py tokenize is `tokenize` (pure scan mode)",
            "extract-np": "as extract, but numeric OBX.5 converted with numpy; hl7lite only (no gain: see notes)",
            "full": "NON-COMPARABLE hl7core-specific whole-record build: columnar for hl7core-py (add_list, take per 512, column buffers touched) and C++ hl7core "
                    "(bed-centric builder); hl7lite rows are row dicts, comparable only to full-rows (hl7core-py rows before the ISS-156 "
                    "change were row dicts too)",
            "full-take": "NON-COMPARABLE (ISS-183) cost of add + take() at N messages per take (`group`); hl7core-py and C++ hl7core, report-only sweep: see eval/benches/group_report.py",
            "extract-bed": "NON-COMPARABLE (ISS-218, ISS-296) C++ hl7core extract through ParsePlanExtractor::store_rows into the bed-kind columns, a take per N messages (`group`); `store_unbound` 0 or 1 is part of the row key",
            "full-rows": "NON-COMPARABLE whole-record build as row dicts (hl7lite hl7_data_factory + to_row_dicts; hl7core-py to_row_dicts)"}


# frugal: ISS-332  owner Q1: `tokenize` is renamed `parse`; a tokenize row is read as the parse tag of the same work
# (TOKENIZE_AS_PARSE: tokenize/4 -> parse/1, tokenize/5 -> parse/2; each old pair stays apart from the newer tags)
def as_parse(r):
    if isinstance(r, dict) and r.get("task") == "tokenize" and r.get("semantics") in TOKENIZE_AS_PARSE:
        r = dict(r, task="parse", semantics=TOKENIZE_AS_PARSE[r["semantics"]])
    return r


# frugal: ISS-334  a pair of rows of one contestant/task/class/threads (any group, any report) whose msgs/s differ by more than this
# share of the larger is flagged `noisy`: the call mode changes only per-call overhead, so such a gap is measurement noise
NOISY_PCT = 20.0
GET_READS = 6  # the reads of one `get` call (SPEC.md "Operation tasks")
DELIMS = re.compile(rb"[|^~&\r\n]")


def noisy(rows):
    """{id(row): note} for rows that have a partner (same contestant, task, semantics, class, threads, layer) > NOISY_PCT apart."""
    by = defaultdict(list)
    for r in rows:
        if r.get("msgs_per_s") and not all_rejected(r):
            by[(r.get("contestant"), r.get("task"), r.get("semantics"), r.get("class"), r.get("threads"), r.get("layer"))].append(r)
    out = {}
    for grp in by.values():
        for r in grp:
            for o in grp:
                if o is r:
                    continue
                hi = max(r["msgs_per_s"], o["msgs_per_s"])
                d = 100.0 * abs(r["msgs_per_s"] - o["msgs_per_s"]) / hi
                if d > NOISY_PCT and d > out.get(id(r), (0, ""))[0]:
                    out[id(r)] = (d, f"noisy: {d:.0f}% from the group {o.get('group') or 1} row")
    return {k: v[1] for k, v in out.items()}


_DELIM_CACHE = {}


def bytes_per_delimiter(cls):
    """Record bytes per delimiter (`|^~&` and segment terminators) of a synthetic class file (eval/benches/corpus, eval/benches/corpus_repro),
    None when the class is not one of those files (user data is never read here)."""
    if cls not in _DELIM_CACHE:
        _DELIM_CACHE[cls] = None
        for d in ("corpus", "corpus_repro"):
            f = ROOT / "eval" / "benches" / d /f"{cls}.hl7"
            if f.exists():
                b = f.read_bytes()
                n = len(DELIMS.findall(b))
                _DELIM_CACHE[cls] = len(b) / n if n else None
                break
    return _DELIM_CACHE[cls]


def all_rejected(r):
    """Every timed message failed (errors == messages): the row times the library's rejection, not the operation (e.g. hl7lite
    tree/extract on hl7-2-large). Its rate cells are marked, not ranked (owner 2026-11-17)."""
    return bool(r.get("errors")) and bool(r.get("messages")) and r["errors"] >= r["messages"]


REJECTED_CELL = "rejected"
REJECTED_NOTE = "every message rejected: time to reject, not throughput"


def rate(r, key, nd=0):
    return REJECTED_CELL if all_rejected(r) else fmt(r.get(key), nd)


def op_table(rows, task, noise):
    """frugal: ISS-334  one operation's table (never mixed with another task): rate, ns per operation (get: per read), the class's
    bytes/msg and bytes per delimiter, so a small-message claim is compared at its own size."""
    out = ["| contestant | version | threads | group | msgs/s | MB/s | ns/op | bytes/msg | B/delim | notes |",
           "|---|---|--:|--:|--:|--:|--:|--:|--:|---|"]
    per = GET_READS if task == "get" else 1
    for r in sorted(rows, key=lambda r: (all_rejected(r), -(r.get("msgs_per_s") or 0), r["contestant"])):
        ns = r["seconds"] / r["messages"] / per * 1e9 if r.get("seconds") and r.get("messages") and not all_rejected(r) else None
        bpm = r["bytes"] / r["messages"] if r.get("bytes") and r.get("messages") else None
        notes = [noise[id(r)]] if id(r) in noise else []
        if (r.get("group") or 1) > 1 and r.get("p50_us") is not None:
            p99m = f"; p99 {r['p99_us'] / r['group']:.1f} us/msg" if r.get("p99_us") is not None else ""
            notes.append(f"p50/p99 per call of {r['group']} msgs; p50 {r['p50_us'] / r['group']:.1f} us/msg{p99m} (per-message = per call / {r['group']})")
        if r.get("msgs_subset"):
            notes.append(f"first {r['messages']} msgs only (time budget)")
        if r.get("errors"):
            notes.append(REJECTED_NOTE if all_rejected(r) else f"{r['errors']} errors")
        if r.get("capped_bytes"):
            notes.append(f"prefix of {r['capped_bytes'] / 1e6:g} MB")
        if r.get("wall_capped"):  # frugal: ISS-352
            notes.append(f"wall cap ({r.get('passes')} passes run)")
        out.append(f"| {r['contestant']} | {r.get('version', '')} | {r['threads']} | {r.get('group') or 1} | {rate(r, 'msgs_per_s')} | "
                   f"{rate(r, 'mb_per_s', 2)} | {fmt(ns) if not all_rejected(r) else REJECTED_CELL} | {fmt(bpm)} | {fmt(bytes_per_delimiter(r['class']), 2)} | {'; '.join(notes)} |")
    return out


def class_order(rows):
    """known synthetic classes first, then any other class label (e.g. user --group labels) alphabetically"""
    seen = {r["class"] for r in rows}
    return [c for c in CLASSES if c in seen] + sorted(seen - set(CLASSES))


# frugal: ISS-177
def layer_order(rows):
    """layers present in rows, in LAYER-table order, then others, then the empty (legacy) layer last"""
    order = list(dict.fromkeys(LAYER.values()))
    seen = {r.get("layer") or "" for r in rows}
    return [l for l in order if l in seen] + sorted(seen - set(order) - {""}) + ([""] if "" in seen else [])


def fmt(x, nd=0):
    if x is None:
        return "-"
    return f"{x:,.{nd}f}"


def not_comparable(r):
    """ledger rows kept out of full-stream equivalence totals: a corpus_note or an unverified corpus"""
    return bool(r.get("corpus_note")) or r.get("corpus_verified") is False


def table(rows, foot=None, vs=True, noise=None):
    bases = {n: {r["threads"]: r for r in rows if r["contestant"] == n} for n in BASES}
    out = ["| contestant | version | layer | threads | msgs/s | MB/s | p50 us | p99 us | peak RSS MB | vs hl7lite | vs hl7lite-0.1.5 | vs hl7lite-0.2.0 | notes |",
           "|---|---|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|---|"]

    def ratio(r, b):
        if not vs:  # frugal: ISS-156  columnar `full` vs the hl7lite row-dict rows: not comparable
            return "n/c"
        if all_rejected(r) or (b and all_rejected(b)):
            return "-"
        if r is b:
            return "1.0x"
        if b and b.get("mb_per_s") and r.get("mb_per_s") is not None:
            x = r["mb_per_s"] / b["mb_per_s"]
            return f"{x:.{3 if x < 0.1 else 2}f}x"
        return "-"

    for r in sorted(rows, key=lambda r: (BASES.index(r["contestant"]) if r["contestant"] in BASES else len(BASES), r["contestant"], r["threads"])):
        sp = " | ".join(ratio(r, bases[n].get(r["threads"])) for n in BASES)
        notes = [noise[id(r)]] if noise and id(r) in noise else []
        if (r.get("group") or 1) > 1 and r.get("p50_us") is not None:  # frugal: ISS-189  p50/p99 are per call: show per message too
            p99m = f"; p99 {r['p99_us'] / r['group']:.1f} us/msg" if r.get("p99_us") is not None else ""
            notes.append(f"p50/p99 per call of {r['group']} msgs; p50 {r['p50_us'] / r['group']:.1f} us/msg{p99m} (per-message = per call / {r['group']})")
        if r.get("msgs_subset"):
            notes.append(f"first {r['messages']} msgs only (time budget)")
        if r.get("errors"):
            notes.append(REJECTED_NOTE if all_rejected(r) else f"{r['errors']} errors")
        if r.get("partial"):
            notes.append("partial (rescued from a summary)")
        if r.get("parallel"):
            notes.append(f"contended ({r['parallel']} runs overlapped)")
        if r.get("capped_bytes"):
            notes.append(f"prefix of {r['capped_bytes'] / 1e6:g} MB")
        if r.get("wall_capped"):  # frugal: ISS-352
            notes.append(f"wall cap ({r.get('passes')} passes run)")
        if foot is not None and r.get("corpus_note"):
            notes.append(f"corpus note [{foot.setdefault(r['corpus_note'], len(foot) + 1)}]")
        out.append(f"| {r['contestant']} | {r.get('version', '')} | {r.get('layer') or ''} | {r['threads']} | {rate(r, 'msgs_per_s')} | "
                   f"{rate(r, 'mb_per_s', 2)} | {rate(r, 'p50_us', 1)} | {rate(r, 'p99_us', 1)} | "
                   f"{fmt(r['peak_rss_kb'] / 1024 if r.get('peak_rss_kb') is not None else None, 0)} | {sp} | {'; '.join(notes)} |")
    return out


def error_section(ok):
    bad = sorted((r for r in ok if r.get("errors")), key=lambda r: (r["contestant"], r["task"], r["class"], r["threads"]))
    L = ["## Rows with errors", ""]
    if not bad:
        return L + ["none", ""]
    L += ["| contestant | task | class | threads | errors | messages | share of messages (%) |", "|---|---|---|--:|--:|--:|--:|"]
    for r in bad:
        share = 100.0 * r["errors"] / r["messages"] if r.get("messages") else None
        L.append(f"| {r['contestant']} | {r['task']} | {r['class']} | {r['threads']} | {r['errors']} | "
                 f"{r.get('messages', '-')} | {fmt(share, 2)} |")
    L += ["", "Failed messages abort partway and cost less than complete ones, so throughput on those rows is slightly "
          "overstated (not measured)."]
    if any(r["contestant"] == BASE and r["task"] == "full" for r in bad):
        L.append("In the current data these are hl7lite `full` rows failing on empty OBX.5 (known bug R-04 / ISS-014).")
    return L + [""]


def _positions(r):
    """well-formed [file_index, record_index, bytes, segments] entries of a row (anything else is ignored)"""
    v = r.get("error_positions")
    return [tuple(e) for e in v if isinstance(e, list) and len(e) == 4
            and all(isinstance(x, int) and not isinstance(x, bool) and x >= 0 for x in e)] if isinstance(v, list) else []


def failing_section(ok):
    bad = sorted((r for r in ok if r.get("errors")), key=lambda r: (r["contestant"], r["task"], r["class"], r["threads"]))
    L = ["## Failing records", ""]
    if not bad:
        return L + ["none", ""]
    multi = defaultdict(dict)  # (class, file, record) -> {contestant: (bytes, segments)}
    for r in bad:
        pos = _positions(r)
        head = f"{r['contestant']} / {r['task']} / {r['class']} / {r['threads']} threads" \
               + (f" / group {r['group']}" if (r.get("group") or 1) > 1 else "") + ": "
        if not pos:
            L.append(f"- {head}{r['errors']} errors, no positions recorded (older report or runner without locator)")
            continue
        n = f"first {len(pos)} of {r['errors']}" if len(pos) < r["errors"] else f"all {r['errors']}"
        L.append(f"- {head}{n}")
        L += [f"  - file {f} record {i} ({b} bytes, {sg} {'segment' if sg == 1 else 'segments'})" for f, i, b, sg in pos]
        for f, i, b, sg in pos:
            multi[(r["class"], f, i)][r["contestant"]] = (b, sg)
    L += ["", "### Records failing in more than one contestant", ""]
    shared = sorted((k, v) for k, v in multi.items() if len(v) > 1)
    if shared:
        for (cls, f, i), v in shared:
            b, sg = next(iter(v.values()))
            L.append(f"- {cls} file {f} record {i} ({b} bytes, {sg} {'segment' if sg == 1 else 'segments'}): {', '.join(sorted(v))}")
    else:
        L.append("none")
    L += ["", "`file` is the 0-based index in the natural-order file list of that class's paths (same `--corpus`/`--group`/"
          "`--glob`/`--no-recursive` flags); `record` is the 0-based index within the file. Positions come from the first "
          "measured pass, at most 20 per row. `eval/benches/inspect_record.py` shows a record's structure.", ""]
    return L


EQUIV_PREFIX = 100  # keep in sync with run_bench.EQUIV_PREFIX / EQUIV_PREFIX_BYTES (a test asserts it)
EQUIV_PREFIX_BYTES = 1048576
PREFIX_TEXT = (f"first {EQUIV_PREFIX} records or {EQUIV_PREFIX_BYTES:,} bytes of the stream, whichever comes first")


def prefix_section(ok, sub, prefix_mism):
    """prefix_checks (bounded stream prefix, see PREFIX_TEXT) compared across ALL contestants per class and task, subset
    contestants included. Rows without the field are not compared."""
    L = [f"### Prefix checks ({PREFIX_TEXT}, all contestants)", ""]
    grp = defaultdict(lambda: defaultdict(set))  # (task, class, check) -> contestant -> values
    for r in ok:
        for ck, v in (r.get("prefix_checks") or {}).items():
            if v is not None and ck in CHECKS:
                grp[(r["task"], r["class"], ck)][r["contestant"]].add(v)
    L.append("Subset and capped contestants (time-budget or size-capped prefix): " + (", ".join(f"`{c}`" for c in sub) or "none") + ".")
    if not grp:
        return L + ["", "No row carries `prefix_checks`; nothing compared."
                    + (f" `.equiv.json` lists {prefix_mism} mismatches." if prefix_mism is not None else ""), ""]
    keys = sorted(grp, key=lambda k: (TASKS.index(k[0]) if k[0] in TASKS else 99, k[1], CHECKS.index(k[2])))
    bad = [k for k in keys if len({v for vs in grp[k].values() for v in vs}) > 1]
    cells = defaultdict(list)
    for k in keys:
        cells[(k[0], k[1])].append(k)
    L += ["", f"{len(cells) - len({(k[0], k[1]) for k in bad})} of {len(cells)} (task, class) pairs agree on every check "
          f"across all contestants that report them.", "",
          "| task | class | contestants | segments | obx | values | verdict |", "|---|---|--:|--:|--:|--:|---|"]
    for (task, cls), ks in cells.items():
        n = len({c for k in ks for c in grp[k]})
        cols = {k[2]: "/".join(str(x) for x in sorted({v for vs in grp[k].values() for v in vs})) for k in ks}
        ok_ = not any(k in bad for k in ks)
        L.append(f"| {task} | {cls} | {n} | {cols.get('segments', '-')} | {cols.get('obx', '-')} | "
                 f"{cols.get('values', '-')} | {'agree' if ok_ else 'DISAGREE'} |")
    L += ["", "Prefix disagreements:", ""]
    if bad:
        L += ["| task | class | check | per-contestant counts |", "|---|---|---|---|"]
        for t, c, k in bad:
            L.append(f"| {t} | {c} | {k} | " + ", ".join(f"{n}={'/'.join(str(x) for x in sorted(v))}"
                                                         for n, v in sorted(grp[(t, c, k)].items())) + " |")
    else:
        L.append("none")
    return L + [""]


def cross_section(ok, prefix_mism):
    full = [r for r in ok if not r.get("msgs_subset") and not r.get("capped_bytes")]
    sub = sorted({r["contestant"] for r in ok if r.get("msgs_subset") or r.get("capped_bytes")})
    L = ["## Cross-contestant equivalence", "",
         "Compared per class and task on full-file rows only (rows flagged `msgs_subset` or capped excluded; rows with errors "
         "excluded because their counts are partial). Checks with no value (`-`) are not compared. Each contestant's "
         "own rows (all thread counts) must also agree with themselves.", ""]
    agree, dis = [], []
    for task in TASKS:
        for cls in class_order(full):
            grp = [r for r in full if r["task"] == task and r["class"] == cls and not r.get("errors")]
            if not grp:
                continue
            for ck in CHECKS:
                vals = defaultdict(set)
                for r in grp:
                    v = (r.get("checks") or {}).get(ck)
                    if v is not None:
                        vals[r["contestant"]].add(v)
                if not vals:
                    continue
                flat = {v for vs in vals.values() for v in vs}
                if len(flat) == 1 and len(vals) >= 1:
                    agree.append((task, cls, ck, len(vals), next(iter(flat))))
                else:
                    dis.append((task, cls, ck, {c: sorted(vs) for c, vs in sorted(vals.items())}))
    multi = [a for a in agree if a[3] > 1]
    L.append(f"Agreement: {len(multi)} of {len(multi) + len(dis)} multi-contestant (class, task, check) groups agree; "
             f"{len(agree) - len(multi)} further groups have a single contestant (nothing to compare).")
    L.append("")
    if multi:
        L += ["| task | class | check | contestants | count |", "|---|---|---|--:|--:|"]
        L += [f"| {t} | {c} | {k} | {n} | {fmt(v)} |" for t, c, k, n, v in multi]
        L.append("")
    L.append("Disagreements:")
    L.append("")
    if dis:
        L += ["| task | class | check | per-contestant counts |", "|---|---|---|---|"]
        for t, c, k, vs in dis:
            L.append(f"| {t} | {c} | {k} | " + ", ".join(f"{n}={'/'.join(str(x) for x in v)}" for n, v in vs.items()) + " |")
        if any(k == "values" for _, _, k, _ in dis):
            L += ["", "`values` is defined lexically in `eval/benches/SPEC.md` (0 if OBX.5 is empty, else 1 + count of `~` and `^`). "
                  "A disagreement is a real difference, or a runner that has not yet adopted the definition."]
    else:
        L.append("none")
    L += [""] + prefix_section(ok, sub, prefix_mism)
    return L


def results_dir():
    return Path(os.environ.get("HL7BENCH_RESULTS_DIR") or ROOT / "eval" / "benches" / "results")


# frugal: REQ-040
def load_ledger_rows(path):
    """current (latest per key) rows of a ledger; a torn last line is ignored by ledger.read"""
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import ledger
    return newest_only(ledger.current([as_parse(r) for r in ledger.read(path)]))  # frugal: ISS-332  tokenize rows as parse (TOKENIZE_AS_PARSE)


NOISE_PCT = 2.0  # |adapter share| below this (or a negative difference) is flagged as noise


def _ident(r):
    m = r.get("machine") or {}
    return (r.get("contestant"), r.get("class"), r.get("threads"), r.get("group") or 1, r.get("corpus_id"),
            json.dumps(m, sort_keys=True))


def _us(r):
    """seconds per message in us, None when not computable"""
    if r.get("seconds") is None or not r.get("messages"):
        return None
    return r["seconds"] / r["messages"] * 1e6


# frugal: ISS-188
def _coverage(r):
    """what part of the stream a row covers: message count plus the prefix/cap markers the harness records"""
    return tuple(r.get(k) for k in ("messages", "msgs_subset", "capped_bytes", "stream_files", "stream_bytes"))


# frugal: ISS-178
def adapter_share(task_rows, all_rows):
    """-> list of dicts {contestant, class, threads, group, task, task_us, tok_us, adapter_us, share_pct, flag}.
    `task_rows`: current-semantics rows (extract, records are looked at); `all_rows`: every non-skipped row, where the
    matching tokenize row is searched by identical (contestant, class, threads, group, corpus_id, host). Shown only when
    both rows exist; flagged (adapter_us None) when the tokenize row has a non-current semantics tag or another layer than
    the task table gives tokenize, or the contestant's tokenize at that identity is only the non-comparable tokenize-scan."""
    tok, scan = {}, {}
    for r in all_rows:
        if r.get("task") in ("tokenize", "parse"):  # frugal: ISS-332  parse = the renamed tokenize
            tok[_ident(r)] = r
        elif r.get("task") == "tokenize-scan":
            scan[_ident(r)] = r
    out = []
    for r in task_rows:
        if r.get("task") not in ("extract", "records"):
            continue
        k = _ident(r)
        t = tok.get(k)
        d = {"contestant": r["contestant"], "class": r["class"], "threads": r.get("threads"), "group": k[3],
             "task": r["task"], "task_us": _us(r), "tok_us": None, "adapter_us": None, "share_pct": None, "flag": ""}
        if t is None and k in scan:
            d["flag"] = "tokenize non-comparable (tokenize-scan only)"
        elif t is None:
            continue
        elif t.get("semantics") not in (SEMANTICS["tokenize"], SEMANTICS["parse"]):
            d["flag"] = f"tokenize tag {t.get('semantics') or 'none'}, current is {SEMANTICS['parse']}"
        elif (t.get("layer") or "") != LAYER["tokenize"]:
            d["flag"] = f"tokenize layer {t.get('layer') or 'none'} differs from {LAYER['tokenize']}"
        elif _coverage(t) != _coverage(r):  # frugal: ISS-188
            d["flag"] = "different message counts"
        else:
            tu = _us(t)
            d["tok_us"] = tu
            if d["task_us"] is None or tu is None:
                d["flag"] = "no timing"
            else:
                d["adapter_us"] = d["task_us"] - tu
                d["share_pct"] = 100.0 * d["adapter_us"] / d["task_us"] if d["task_us"] else None
                if d["adapter_us"] <= 0 or abs(d["share_pct"] or 0) < NOISE_PCT:
                    d["flag"] = "noise (non-positive or near zero)"
        out.append(d)
    return sorted(out, key=lambda d: (d["contestant"], d["class"], d["task"], d["threads"] or 0, d["group"]))


# frugal: ISS-178
def adapter_share_section(task_rows, all_rows):
    res = adapter_share(task_rows, all_rows)
    if not res:
        return []
    L = ["## Adapter share", "",
         "`extract` or `records` minus `tokenize`, per message, from rows with identical corpus, threads, group and host: "
         "library accessors plus our adapter loop (see `eval/benches/SPEC.md`). Not computed (`-`) when the tokenize row is not "
         "comparable; noise-flagged values should not be read.", "",
         "| contestant | class | threads | group | task | task us/msg | tokenize us/msg | adapter us/msg | share of task (%) | flag |",
         "|---|---|--:|--:|---|--:|--:|--:|--:|---|"]
    for d in res:
        L.append(f"| {d['contestant']} | {d['class']} | {d['threads']} | {d['group']} | {d['task']} | {fmt(d['task_us'], 2)} | "
                 f"{fmt(d['tok_us'], 2)} | {fmt(d['adapter_us'], 2)} | {fmt(d['share_pct'], 1)} | {d['flag']} |")
    return L + [""]


# frugal: ISS-165
def split_semantics(rows):
    """-> (kept, other): per task the semantics tag of its newest row (max ts) is the one compared; rows with another
    tag (or none, from before the tags) go to `other` as (row, reason). A task whose rows carry no tag at all is kept."""
    newest = {}
    for r in rows:
        if r.get("semantics"):
            t = r.get("task")
            if t not in newest or (r.get("ts") or "") >= newest[t][0]:
                newest[t] = (r.get("ts") or "", r["semantics"])
    for r in rows:  # frugal: ISS-206  the current tag of SEMANTICS wins over a newer row of a pending contestant (extract/3)
        t = r.get("task")
        if r.get("semantics") and r["semantics"] == SEMANTICS.get(t):
            newest[t] = (r.get("ts") or "", r["semantics"])
    kept, other = [], []
    for r in rows:
        cur = newest.get(r.get("task"))
        sem = r.get("semantics")
        if cur is None or sem == cur[1]:
            kept.append(r)
        elif sem:
            other.append((r, f"superseded: {sem}, current is {cur[1]}"))
        else:
            other.append((r, f"no semantics tag (before ISS-165), current is {cur[1]}"))
    return kept, other


# frugal: ISS-165
def other_semantics_section(other):
    if not other:
        return []
    L = ["## Superseded or non-comparable", "",
         "Rows measured with another task definition than the current one (`semantics`); shown for history, never "
         "tabulated or compared with the rows above.", "",
         "| contestant | task | class | threads | semantics | group | msg/s | reason |", "|---|---|---|--:|---|--:|--:|---|"]
    for r, why in sorted(other, key=lambda x: (x[0].get("task") or "", x[0].get("contestant") or "", x[0].get("class") or "")):
        L.append(f"| {r.get('contestant')} | {r.get('task')} | {r.get('class')} | {r.get('threads')} | "
                 f"{r.get('semantics') or '-'} | {r.get('group') or '-'} | {fmt(r.get('msgs_per_s'))} | {why} |")
    return L + [""]


# frugal: REQ-040
def newest_only(rows):
    """Per (class, contestant) keep only the newest harness_version, then the newest corpus_id (by max ts) among those
    rows (a capped contestant has its own slice, hence its own corpus_id). Older rows are history: not rendered, not
    compared. The superseded count is attached to the returned list as `.superseded`."""
    def hv(r):
        return r.get("harness_version") or 0
    # rows of run 20261021T162735Z carry a slice file name as class (".cap<N>.t<T>"; fixed in run_one): artifacts, not data
    n_in = len(rows)
    rows = [r for r in rows if ".cap" not in (r.get("class") or "")]
    def k(r):
        return r.get("class"), r.get("contestant")
    best = {}
    for r in rows:
        best[k(r)] = max(best.get(k(r), 0), hv(r))
    cand = [r for r in rows if hv(r) == best[k(r)]]
    newest = {}
    for r in cand:
        t = r.get("ts") or ""
        if k(r) not in newest or t >= newest[k(r)][0]:
            newest[k(r)] = (t, r.get("corpus_id"))
    kept = KeptRows(r for r in cand if r.get("corpus_id") == newest[k(r)][1])
    kept.superseded = n_in - len(kept)
    return kept


class KeptRows(list):
    superseded = 0


# frugal: REQ-040
# frugal: DES-023
# frugal: REQ-030
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("reports", nargs="*")
    ap.add_argument("--synthetic", action="store_true",
                    help="describe the data as the synthetic corpus even when report paths are given")
    ap.add_argument("--real", action="store_true", help="read phi_ledger.jsonl (user-supplied data); print to stdout")
    ap.add_argument("--ledger", default=None, help="read this ledger (output beside it as <stem>.md unless --out)")
    ap.add_argument("--out", default=None,
                    help="default: docs/BENCHMARKS.md for the default ledger, stdout for --real, <ledger stem>.md for "
                    "--ledger, <first report>.md for explicit reports")
    a = ap.parse_args()
    if a.reports and (a.real or a.ledger):
        ap.error("report paths cannot be combined with --real/--ledger")
    docs_md = ROOT / "docs" / "BENCHMARKS.md"
    from_ledger = not a.reports
    lpath = None
    if from_ledger:
        lpath = Path(a.ledger) if a.ledger else results_dir() / ("phi_ledger.jsonl" if a.real else "ledger.jsonl")
        out = Path(a.out) if a.out else (lpath.with_suffix(".md") if a.ledger else (None if a.real else docs_md))
        paths = [lpath]
        rows, mism, have_eq = load_ledger_rows(lpath), 0, False
    else:
        out = Path(a.out) if a.out else Path(a.reports[0]).with_suffix(".md")
        paths = [Path(p) for p in a.reports]
        rows, mism, have_eq = [], 0, False
        for p in paths:
            rows += [as_parse(r) for r in json.loads(p.read_text())]  # frugal: ISS-332
            eq = p.with_suffix(".equiv.json")
            if eq.exists():
                have_eq = True
                mism += len(json.loads(eq.read_text()).get("mismatches", []))
    ok, other_sem = split_semantics([r for r in rows if not r.get("skipped")])
    skipped = [r for r in rows if r.get("skipped")]
    full_ok = [r for r in ok if not r.get("partial")]   # partial rows: tabulated, never compared
    cmp_ok = [r for r in full_ok if not not_comparable(r)] if from_ledger else full_ok
    foot = {}
    mach = next((r["machine"] for r in (full_ok or ok) if r.get("machine")), {})
    if from_ledger:
        sys.path.insert(0, str(Path(__file__).resolve().parent))
        from run_bench import compare
        mism = len(compare(cmp_ok))
    # explicit report paths are user-supplied data unless --synthetic; a ledger is user-supplied if named phi_* or --real
    synthetic = a.synthetic or (not (a.real or lpath.name.startswith("phi_")) if from_ledger else False)
    srcs = ", ".join(f"`{p.name}`" for p in paths)
    if synthetic:
        head = ("**Synthetic data only.** Every number below comes from the seeded synthetic corpus produced by "
                "`eval/benches/gen_corpus.py` (fake identifiers, no PHI). Throughput on real data will differ; treat these as "
                "relative comparisons between parsers on the same inputs, not absolute figures. Results on real "
                "clinical streams (numbers only) are in `docs/BENCHMARKS_REALDATA.md`. Generated by "
                f"`eval/benches/summarize.py` from {srcs}.")
        corpus = ("- Corpus: one ~22 MB file per class (`adt` ~1 KB/msg, `vitals` 5-20 KB, `alarm` 2-5 KB, `waveform` "
                  "50-200 KB, `lab` 2-5 KB) plus `mixed`; includes Z-segments, escape sequences, repeated OBX analytes "
                  "and empty fields.")
        streams = []
    else:
        head = ("**User-supplied data.** The numbers come from the streams listed under Streams, run on this machine; "
                "file names are not recorded anywhere. Treat them as relative comparisons between parsers on the same "
                f"inputs. Generated by `eval/benches/summarize.py` from {srcs}.")
        corpus = ("- Streams: each class is an ordered list of files read one at a time (see Streams); with `--threads N` "
                  "up to N files are processed at once, one per worker.")
        by = {}
        for r in ok:
            s = by.setdefault(r["class"], {"files": 0, "bytes": 0, "msgs": 0})
            s["files"] = max(s["files"], r.get("stream_files") or 0)
            s["bytes"] = max(s["bytes"], r.get("stream_bytes") or 0)
            s["msgs"] = max(s["msgs"], r.get("messages") or 0)
        streams = ["## Streams", "", "| class | files | size MB | messages (largest count in any row) |", "|---|--:|--:|--:|"]
        for cls in class_order(ok):
            s = by[cls]
            streams.append(f"| {cls} | {s['files'] or '-'} | {s['bytes'] / 1e6:,.1f} | {s['msgs']:,} |" if s["bytes"]
                           else f"| {cls} | - | - | {s['msgs']:,} |")
        streams += ["", "The message count is exact only if some contestant processed the whole stream (a row without a "
                    "`first N msgs only` note); otherwise it is a lower bound.", ""]
    sup = getattr(rows, "superseded", 0)
    if sup:
        head += f"\n\n{sup} superseded legacy rows not shown."
    L = ["# hl7lite parser benchmarks (hl7bench)", "", head, "",
         "## Machine", "",
         f"- CPU: {mach.get('cpu_model', '?')} ({mach.get('cores', '?')} logical cores)",
         f"- OS: {mach.get('os', '?')}", "", *streams,
         "## Method", "",
         corpus,
         "- Per run: one warm-up pass, then full passes until at least 2 s and 3 passes; the median pass is reported. "
         "p50/p99 are per-message latencies in that pass. Each run is a fresh process.",
         "- Python contestants parallelise with processes (fork, `threads` = worker processes); the GIL prevents "
         "thread-level scaling. Speedup is the MB/s ratio against hl7lite at the same thread count.",
         "- Equivalence checks per file: segment count, OBX count, `values` (lexical: 0 for an empty OBX.5, else 1 + number of `~` and `^`). "
         "Mismatches are listed below, never hidden.", "",
         "Layers (`layer` column): " + "; ".join(f"`{t}` = {l}" for t, l in LAYER.items())
         + ". `lib` = library parse, minimal adapter; `lib+accessors` = parse plus the library's public accessors plus our "
         "adapter loop inside the timer; `app` = hl7core native pipeline (non-comparable). Tables never mix layers; rows "
         "from before `layer` show an empty layer.", "",
         "Tasks: " + "; ".join(f"`{t}` = {d}" for t, d in TASK_DOC.items()) + ".", "",
         "## Caveats", "",
         "- `msgs_subset` rows: a contestant that cannot finish a pass within the per-pass time budget (`--budget`) runs "
         "a time-budget prefix of the stream (the row notes give the message count): python-hl7, hl7apy and HAPI on "
         "the synthetic corpus, and on a large stream any contestant. Their MB/s and msgs/s are rates over that prefix, "
         "so rows of different contestants cover different parts of the stream and are comparable only if the data is "
         "homogeneous (MB/s is the safer rate); their checks are not comparable with full-stream counts.",
         "- `full` figures before 2026-10-29 included the lexical counting cost (segments/obx/values) inside the timed region; "
         "it is now counted outside the timer.",
         "- Parallelism changed: synthetic reports in docs/BENCHMARKS.md were produced before the file-level "
         "parallelism change (multi-thread rows then used record-level parallelism within one file); multi-thread "
         "rows from now on use whole files per worker (`threads` = effective workers, min(N, files)).",
         "- `values` is now defined lexically for every runner (0 if OBX.5 is empty, else 1 + the number of `~` and `^` "
         "characters) and rows carry `prefix_checks`; reports produced before that change count `values` per runner "
         "(externals: `~` tokens; Python: components), so their `values` disagreements on waveform and mixed are an "
         "artifact of the old definitions and clear on a re-run.",
         "- Peak RSS includes the in-memory corpus; for threads > 1 it is the parent plus the largest worker, so it is "
         "not a per-parser memory cost.",
         "- HAPI (`java-hapi-hl7v2`): generic parser (no profile-specific model), warm JVM (the warm-up pass covers JIT), "
         "one parser per thread. It timed out on the 100 KB waveform messages (see Skipped).",
         "- Go (`go-esequiel378-hl7`): `ParseGeneric` allocates a 1 MiB scanner buffer per message, which dominates "
         "small messages and depresses Go numbers on `adt`/`alarm`/`lab`. Go also does not scale with workers on a "
         "many-file stream (a 400-file test: 6.4k msg/s at 1 worker, 5.0k at 8, with per-message p50 rising from "
         "130 to 350 us); allocation or GC contention is suspected, not profiled.",
         "- External baselines are not equal-work comparisons where noted in `eval/benches/RESULTS_NOTES.md`: "
         "`cpp-split-baseline` is a string_view split, not an HL7 library (native lower bound); the Rust and Go "
         "libraries and HAPI each use their own segment/field model and normalise separators, so their `extract` work "
         "differs from hl7lite's.",
         "- ISS-314 contestants (`rust-*` beyond `rust-hl7-parser`, `go-bugs5382-hl7`, `node-*`, `dotnet-*`): tokenize and extract "
         "only; per-library limits (unescaping trees, CR->LF inside the timer for health-level-seven-parser, NHapi's MSH-12 "
         "requirement) are in `eval/benches/RESULTS_NOTES.md` \"New contestants\".", ""]
    noise = noisy(ok)
    for task in TASKS:
        trows = [r for r in ok if r["task"] == task]
        if not trows:
            continue
        L += [f"## Task: {task}", ""]
        if task == "validate":  # frugal: ISS-334  NON-COMPARABLE: one table per contestant (its own rules)
            for cls in class_order(trows):
                crow = [r for r in trows if r["class"] == cls]
                for c in sorted({r["contestant"] for r in crow}):
                    L += [f"### validate / {cls} / {c} (NON-COMPARABLE: the library's own rules)", ""]
                    L += op_table([r for r in crow if r["contestant"] == c], task, noise) + [""]
            continue
        for cls in class_order(trows):
            crow = [r for r in trows if r["class"] == cls]
            for lay in layer_order(crow):  # frugal: ISS-177  never mix layers in one table
                lrow = [r for r in crow if (r.get("layer") or "") == lay]
                L += [f"### {task} / {cls}" + (f" / layer {lay}" if lay else " / layer (none, legacy rows)"), ""]
                modes = sorted({r.get("group") or 1 for r in lrow})
                for g in modes:  # frugal: ISS-189  per message (group 1) and batched tables, never mixed in one table
                    grow = [r for r in lrow if (r.get("group") or 1) == g]
                    if len(modes) > 1:
                        L += [f"#### {'per message (group 1)' if g == 1 else f'batched (group {g})'}", ""]
                    if task in OP_TASKS:  # frugal: ISS-334  operation table: ns/op, bytes/msg, B/delim
                        L += op_table(grow, task, noise) + [""]
                    else:
                        L += table(grow, foot, vs=task != "full", noise=noise) + [""]
        if task == "full":
            L += ["`vs hl7lite*` is `n/c` here: hl7lite `full` builds row dicts, hl7core `full` is columnar; compare hl7lite "
                  "with hl7core-py under `full-rows`.", ""]
    if foot:
        L += ["## Corpus notes", ""] + [f"[{i}] {n.replace('|', '/')}" for n, i in foot.items()]
        L += ["", "Rows with a corpus note, or from an unverified corpus, are shown but excluded from the "
              "equivalence totals below.", ""]
    L += adapter_share_section(full_ok, [r for r in rows if not r.get("skipped") and not r.get("partial")])
    L += error_section(full_ok)
    L += failing_section(full_ok)
    L += cross_section(cmp_ok, mism if have_eq else None)
    L += other_semantics_section(other_sem)
    L += ["## Skipped", ""]
    if skipped:
        agg = defaultdict(set)
        for r in skipped:
            why = r.get("skip_reason", "?") + (f" ({r['skip_detail']})" if r.get("skip_detail") else "")
            if (r.get("group") or 1) > 1 and f"group {r['group']}" not in why:
                why += f" [group {r['group']}]"  # frugal: ISS-189
            agg[(r["contestant"], r["task"], why)].add(r.get("class", "?"))
        L += ["| contestant | task | reason | classes |", "|---|---|---|---|"]
        for (c, t, why), cls in sorted(agg.items()):
            L.append(f"| {c} | {t} | {why} | {', '.join(sorted(cls))} |")
        L += ["", "`unsupported_task`: the contestant has no `full` (typed-record) implementation. `timeout`: the run "
              "exceeded its time limit. `unsupported_group`: the runner cannot take a batched call (`group` > 1) yet "
              "(ISS-189); its per-message rows are unaffected. `unsupported_op`: the library has no such operation, or it would "
              "need our own logic on top of the library (owner rule; eval/benches/SPEC.md operation table)."]
    else:
        L.append("None.")
    L.append("")
    if out is None:
        sys.stdout.write("\n".join(L) + "\n")
        return
    if out.resolve() == docs_md.resolve() and not ok:
        sys.exit(f"refusing to overwrite {docs_md.name} with a report that has no successful rows")
    out.write_text("\n".join(L))
    what = "equivalence mismatches" if from_ledger else "sidecar equivalence mismatches"
    print(f"wrote {out}: {len(ok)} rows, {len(skipped)} skipped, {mism} {what}"
          + (f", {sup} superseded legacy rows not shown" if sup else ""))


if __name__ == "__main__":
    main()
