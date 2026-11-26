#!/usr/bin/env python
"""hl7bench orchestrator (ISS-004; contract in eval/benches/SPEC.md).

Runs the Python contestants (hl7lite, python-hl7, hl7apy) and any external runners listed in
eval/benches/runners/manifest.json, one fresh subprocess per (contestant, task, file, threads) so peak RSS is clean,
and merges all rows into one report (schema hl7bench/1). Reports carry numbers only: no field values, no free text,
no exception messages. Python contestants parallelise with processes (fork); `threads` = worker processes.

  python eval/benches/run_bench.py --task tokenize extract --corpus eval/benches/corpus/*.hl7 --out eval/benches/results/python.json
"""
import argparse
import json
import os
import platform
import re
import resource
import shlex
import struct
import subprocess
import sys
import threading
import time
from array import array
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent.parent
if str(Path(__file__).resolve().parent) not in sys.path:  # the runner may run with -I: eval/benches/ first
    sys.path.insert(0, str(Path(__file__).resolve().parent))
import records as _rec  # noqa: E402  frugal: ISS-169  the shared number rule
SCHEMA = "hl7bench/1"
ROW_KEYS = ("schema", "contestant", "version", "task", "class", "messages", "bytes", "passes", "seconds", "msgs_per_s",
            "mb_per_s", "p50_us", "p99_us", "peak_rss_kb", "threads", "errors", "checks", "prefix_checks", "machine",
            "skipped", "skip_reason", "skip_detail", "msgs_subset", "stream_files", "stream_bytes", "error_positions",
            "capped_bytes", "warmup_skipped", "group", "semantics", "records_checksum", "layer",
            "store_unbound", "wall_capped", "reuse_parsed", "rss_floor_kb", "rss_above_floor_kb")  # frugal: ISS-352  wall_capped: the row deadline cut the work  # frugal: ISS-296  extract-bed rows: 0 or 1, part of the ledger key (others: absent)
# frugal: ISS-165  per-task semantics version tag (bump when a task's work/output definition changes: SPEC.md) and the
# messages per contestant call for the contestants that group calls (everything else: 1). Rows only compare within a tag.
# Owner rule 2026-11-17 (bf3ec28, SPEC.md "Timer footprint"): parse/2, get/2, tree/2, render/2, tokenize/5 and extract/5 replace
# parse/1, get/1, tree/1, render/1, tokenize/4 and extract/4 (cpp-split-baseline no longer counts `values` in the parse/tokenize/extract
# timer; get/tree/render keep re-escaping and text out of the timer; tree of a tree_in_parse library = parse + visit); validate/1 kept.
# frugal: ISS-437  tree/4 (owner 2026-11-21): tree times the library's parse of the raw record + the visit for every contestant; replaces tree/3.
# frugal: ISS-372  parse reuse (SPEC.md "Parse reuse", owner 2026-11-17): get/3, tree/3, render/3, validate/2 replace get/2, tree/2, render/2, validate/1
# (the timed operation runs on a cold parsed message of an earlier pass).
SEMANTICS = {"tokenize": "tokenize/5", "extract": "extract/5", "extract-np": "extract-np/3", "records": "records/1",
             "full": "full/3", "full-rows": "full-rows/2",
             "extract-bed": "extract-bed/1",  # frugal: ISS-296  C++ runner extract-bed rows (store_unbound in the row), never run here
             "full-take": "full-take/1",  # frugal: ISS-183  add per message + take every `group` messages (the take-cost sweep): NON-COMPARABLE
             "extract-scan": "extract-scan/1",  # frugal: ISS-172  hl7core-py f32 C ABI scan: NON-COMPARABLE with extract/3
             # frugal: ISS-180  tokenize/4: no contestant counts values in the timer (hl7core-py: Message.parse since ISS-434);
             # tokenize-scan/1 = hl7core-py HL7C_SCAN_TOKENIZE (counts OBX-5 values in C++): NON-COMPARABLE
             "tokenize-scan": "tokenize-scan/1",
             # frugal: ISS-332  hl7-2's five operations (DES-054, SPEC.md "Operation tasks"); parse/N = the work of the tokenize tag
             # in TOKENIZE_AS_PARSE (`tokenize` stays an alias for one release: summarize.py reads its rows as parse by that map)
             "parse": "parse/2", "get": "get/3", "tree": "tree/4", "validate": "validate/2", "render": "render/3"}
# frugal: ISS-332  the parse tag of each tokenize tag that is the same work (tokenize/4 = parse/1, tokenize/5 = parse/2)
TOKENIZE_AS_PARSE = {"tokenize/4": "parse/1", "tokenize/5": "parse/2"}
# frugal: ISS-177  what a task's number measures; the single source of truth for rows (stamp, skipped_row) and summarize.py.
# lib = library parse with a minimal adapter; lib+accessors = parse + the library's public accessors + our adapter loop inside
# the timer; app = hl7core native pipeline (NON-COMPARABLE). Rows without `layer` are legacy (empty layer).
LAYER = {"tokenize": "lib", "tokenize-scan": "lib", "extract": "lib+accessors", "extract-np": "lib+accessors",
         "records": "lib+accessors", "full": "app", "full-rows": "app", "extract-scan": "app", "full-take": "app", "extract-bed": "app",
         "parse": "lib", "get": "lib", "tree": "lib", "validate": "lib", "render": "lib"}  # frugal: ISS-332
# frugal: ISS-332  the operation tasks; get/tree/validate/render parse untimed, then time the operation (SPEC.md "Operation tasks")
OP_TASKS = ("parse", "get", "tree", "validate", "render")
PREPARSED = ("get", "tree", "validate", "render")  # the operation task set (lexical counts untimed); tree parses inside the timer (tree/4), so only REUSABLE ones keep a parse
REUSABLE = ("get", "validate", "render")  # frugal: ISS-437  parse reuse (SPEC.md "Parse reuse"): tree times parse + visit, nothing parsed outside the timer
TASK_ALIAS = {"tokenize": "parse"}  # owner Q1: one release, then removed
# frugal: ISS-332  operations each Python contestant runs (the manifest `tasks` of the external runners); others: unsupported_op
PY_TASKS = {**{n: ("parse", "tree") for n in ("hl7lite", "hl7lite-0.1.5", "hl7lite-0.2.0")},
            "python-hl7": ("parse", "get", "tree", "render"), "hl7apy": OP_TASKS,
            "hl7core-py": ("parse", "get", "validate")}  # frugal: ISS-434, ISS-426  the Message / Validator API (REQ-077, REQ-076)
# frugal: ISS-296  C ABI glue (eval/benches/glue), full-take only, run only when named; ISS-471: hl7core-nb (the _core_nb prototype)
# removed, hl7core-py is nanobind over the C ABI
GLUE_CONTESTANTS = ("hl7core-cffi",)
GROUPED = {("hl7core-py", "full"): 512, ("hl7core", "full"): 512,
           ("hl7core-py", "full-rows"): 512}  # frugal: ISS-296  full-rows without --group-size: take every _TAKE_EVERY messages
# frugal: ISS-166  tokenize/extract of hl7core-py and C++ hl7core are per message (group 1) by default; --group-size N [N ...]
# sets the messages per call (the sweep). Only these pairs group; every other contestant/task ignores the option.
# frugal: ISS-172  hl7core-py `extract` is equal work per message (extract/3, no sweep); its scan engine is `extract-scan`
GROUPABLE = frozenset({("hl7core", "parse"),  # frugal: ISS-434  hl7core-py parse/tokenize = one Message.parse per message: not grouped
                       ("hl7core-py", "tokenize-scan"), ("hl7core-py", "extract-scan"), ("hl7core", "tokenize"), ("hl7core", "extract"),
                       ("hl7core-py", "full-take"), ("hl7core", "full-take"),  # frugal: ISS-183
                       ("hl7core-py", "full-rows"),  # frugal: ISS-296  take interval = group size
                       *((g, "full-take") for g in GLUE_CONTESTANTS)})
GROUP_SWEEP = (1, 8, 64, 512)
# frugal: ISS-189  call modes (SPEC.md "Call modes"): every comparable task is measured per message (group 1) and batched
# (group BATCH_GROUP); --call-modes overrides. The sweep and the 512 grouping of full/full-take stay diagnostic.
BATCH_GROUP = 100
BATCH_TASKS = ("tokenize", "extract", "extract-np", "records", *OP_TASKS)
DEFAULT_CALL_MODES = (1, BATCH_GROUP)


def _records_glue():
    """frugal: ISS-167  eval/benches/records_glue.py (the runner may run with -I: put eval/benches/ on the path first)."""
    d = str(Path(__file__).resolve().parent)
    if d not in sys.path:
        sys.path.insert(0, d)
    import records_glue
    return records_glue


def stamp(row, contestant):
    """frugal: ISS-165  set `group` and `semantics` on a freshly measured, non-skipped row (never on imported rows)."""
    if isinstance(row, dict) and row.get("task") in LAYER:  # frugal: ISS-177  skipped rows too
        row.setdefault("layer", LAYER[row["task"]])
    if isinstance(row, dict) and not row.get("skipped"):
        row.setdefault("group", GROUPED.get((contestant, row.get("task")), 1))
        row.setdefault("semantics", SEMANTICS.get(row.get("task")))
    return row


CHECK_KEYS = ("segments", "obx", "values")
MAX_ERROR_POSITIONS = 20
SKIP_REASONS = ("missing_runner", "import_failed", "failed", "timeout", "bad_output", "unsupported_task",
                "unsupported_group",  # frugal: ISS-189  a runner that cannot take --group N yet (manifest supports_group)
                "unsupported_op")  # frugal: ISS-332  an operation task the contestant does not run (manifest tasks / PY_TASKS)
# hl7lite baselines (ISS-134): each runs in its OWN child process with PYTHONPATH = the pinned checkout printed by
# tools/hl7lite_ref.sh VERSION, so the repo's hl7lite/ is never imported. "hl7lite" keeps its ledger identity and is v0.1.0.
BASELINES = {"hl7lite": "0.1.0", "hl7lite-0.1.5": "0.1.5", "hl7lite-0.2.0": "0.2.0"}
DEFAULT_PY = (*BASELINES, "python-hl7", "hl7apy", "hl7core-py")
PY_CONTESTANTS = (*DEFAULT_PY, *GLUE_CONTESTANTS)
HL7LITE_NAMES = tuple(BASELINES)
# Per-contestant run policy (REQ-041). tier: measured (always run) | frozen (run only when no current ledger row);
# capped: the orchestrator feeds a size-capped prefix of the stream (max_bytes_synth/max_bytes_real override the global
# caps below); warmup: false = no separate warm-up pass; slow: min-passes 1. External runners carry the same keys in
# eval/benches/runners/manifest.json. A contestant without them is measured, uncapped, warm-up on, not slow.
# frugal: ISS-372  reuse_parsed: eligible for parse reuse (SPEC.md "Parse reuse"; hl7apy fills proxies on first access: not eligible);
# amp: parsed bytes per raw byte, measured by eval/benches/measure_amp.py 2026-11-17 (the memory guard of reuse_parsed_for; no amp = no reuse)
PY_META = {"hl7lite": {"tier": "frozen", "reuse_parsed": True, "amp": 13.06},  # v0.1.0 = 25c5e25, the original baseline (owner, 2026-10-29)
           "hl7lite-0.1.5": {"tier": "frozen", "reuse_parsed": True, "amp": 12.89}, "hl7lite-0.2.0": {"tier": "frozen", "reuse_parsed": True, "amp": 12.89},
           "python-hl7": {"tier": "frozen", "capped": True, "warmup": False, "slow": True, "reuse_parsed": True, "amp": 117.07},
           # hl7apy runs about 0.02-0.06 MB/s: 300 KB keeps a synthetic pass near 15 s (2 MB took about 100 s)
           "hl7apy": {"tier": "frozen", "capped": True, "warmup": False, "slow": True, "max_bytes_synth": 300_000}}
CAP_SYNTH_BYTES = 2_000_000    # capped contestant, synthetic class: first records up to this many record bytes
CAP_REAL_BYTES = 50_000_000    # capped contestant, real data: first files up to this many file bytes (and >= threads files)
DEFAULT_MIN_PASSES = 3
WALL_CAP_FACTOR = 3  # frugal: ISS-373  row wall-time cap = max(budget, 2 s timed target) * this; runners hold the same literal (SPEC.md Operation tasks)
EQUIV_PREFIX = 100  # prefix bound: records ...
EQUIV_PREFIX_BYTES = 1048576  # ... or cumulative record bytes, whichever first (SPEC.md)
MSG_SEP = re.compile(r"(?:\r?\n){2,}")  # canonical record separator (SPEC.md "Record splitting")

_ACC = [0.0]  # keeps numeric work observable


# ---------------------------------------------------------------- corpus
MSG_SEP_B = re.compile(rb"(?:\r?\n){2,}")
_RAW = [False]  # frugal: ISS-485  this child's contestant takes bytes records (fn.raw_input): the stream is loaded as bytes


def load_records(path, raw=False):
    """The records of one file: latin-1 str, or with `raw` the file's bytes (same split, same lengths)."""
    if raw:  # frugal: ISS-485
        with open(path, "rb") as f:
            text = f.read()
        sep, trim = MSG_SEP_B, b"\r\n"
    else:
        with open(path, "r", newline="", encoding="latin-1") as f:
            text = f.read()
        sep, trim = MSG_SEP, "\r\n"
    out = []
    for piece in sep.split(text):
        piece = piece.strip(trim)  # only CR/LF are trimmed; a piece of other whitespace is still a record
        if piece:
            out.append(piece)
    return out


# ---------------------------------------------------------------- contestants
# each fn(msg: str) -> (segments, obx, values|None); raises on parse failure (counted, never printed).
def _leaves(v):
    """Flatten nested str/list OBX.5 structure into leaf strings (empty OBX.5 -> none)."""
    if isinstance(v, str):
        return [v] if v else []
    out = []
    stack = [v]
    while stack:
        x = stack.pop()
        if isinstance(x, str):
            out.append(x)
        else:
            stack.extend(reversed(x))
    return out


# frugal: ISS-169, ISS-206  extract/4: the work every contestant does per message (eval/benches/SPEC.md "extract"): every field of every PID, PV1 and
# OBR read (raw text length -> `touched`), every OBX-5 token (repetition/component) of an OBX whose OBX-2 is NM or NA tested with the
# number rule of eval/benches/records.py (no exponent/space/inf/nan) and a numeric one converted (float32 for NA in the waveform class, else
# double) and summed as a double; other OBX-2 values add nothing. A message adds to the
# accumulators only when it was processed completely (a raise leaves them untouched), as the `records` glue does.
_XC = [0, 0]  # (numeric values, touched characters) of the messages accepted so far; _ACC[0] holds their sum
_NUM_MATCH = _rec._NUM.match


_numbers = _rec.numbers_sum  # frugal: ISS-169, ISS-179  (count, running sum) of the tokens that are numbers by the shared rule, each added in turn; bulk regex form in records.py, same result as the per-token loop


def _commit(numeric, total, touched):
    """frugal: ISS-169  fold one completed message into the accumulators (`total` = the running sum, started from _ACC[0])."""
    _XC[0] += numeric
    _XC[1] += touched
    _ACC[0] = total


def extract_checksum(fn, records):
    """frugal: ISS-169  untimed audit hook: run `fn` (an extract contestant) over `records` sequentially -> (canonical
    "numeric:touched:sum_bits" string of the accepted messages, errors); the sum is the double sum in message order, compared by bits."""
    _XC[:] = [0, 0]
    _ACC[0] = 0.0
    errs = 0
    for m in records:
        try:
            fn(m)
        except Exception:
            errs += 1
    return f"{_XC[0]}:{_XC[1]}:{struct.pack('>d', _ACC[0]).hex()}", errs


# ---------------------------------------------------------------- operation tasks (ISS-332, DES-054; SPEC.md "Operation tasks")
_OPS = [0, 0]  # the timed operation's sink: get (found, length), tree (leaves, length), validate (errors, warnings), render (-, length)
_LAST = [None]  # render: the last output, compared with the input by op_checksum (untimed)
_TERM = re.compile(r"\r\n|\n|\r")


def _op(prep, op, check=None):
    """An operation contestant: `prep(m)` is the library's parse (untimed in _work), `op(parsed)` the timed operation. `check(parsed,
    result)` (optional): the checksum sink of an operation whose timed call returns the library's objects only (owner rule
    2026-11-17: re-escaping and text rendering stay out of the timer); op_checksum runs it after `op`, untimed."""
    def fn(x):
        op(x)
        return _NO_COUNTS  # segments/obx: lexical, of the accepted records, untimed (_COUNT_FN)
    fn.prep, fn.op, fn.check = prep, op, check
    return fn


def _raw(m):
    """frugal: ISS-437  prep of a tree (tree/4): the record itself; the timed op parses + visits."""
    return m


def _leaf_sink(leaves):
    """Add every non-empty leaf string of an iterable to the tree sink (count, length)."""
    n = k = 0
    for t in leaves:
        if t:
            n += 1
            k += len(t)
    _OPS[0] += n
    _OPS[1] += k


def _get_sink(vals):
    """The 6 reads of `get`: found = non-empty value, length of the raw text."""
    for v in vals:
        if v:
            _OPS[0] += 1
            _OPS[1] += len(v)


def op_checksum(task, fn, records, reuse=False):
    """frugal: ISS-332  untimed `--op-checksum` of a Python contestant over `records` -> (checksum string, errors); SPEC.md
    "Operation tasks". parse: the library's segments/obx + lexical values of the accepted records. frugal: ISS-372  reuse: every
    record is parsed once, the operation runs twice on the parsed message and the second run's checksum is reported (the operation
    must not change the message)."""
    if reuse and task != "parse":
        parsed = [_prep_one(fn.prep, m) for m in records]
        op_checksum_parsed(task, fn, records, parsed)  # first run: its sinks are dropped
        return op_checksum_parsed(task, fn, records, parsed)
    _OPS[:] = [0, 0]
    errs = seg = obx = val = exact = 0
    for m in records:
        try:
            if task == "parse":
                s, o, _ = fn(m)
                seg, obx, val = seg + s, obx + o, val + _lexical_values(m)
                continue
            n0 = _OPS[1]
            x = fn.prep(m)
            if getattr(fn, "check", None) is None:
                fn(x)
            else:  # the timed call's own sink is dropped; the checksum comes from check (re-escape / text, untimed)
                keep = list(_OPS)
                r = fn.op(x)
                _OPS[:] = keep
                fn.check(x, r)
            if task == "render":
                exact += _LAST[0].rstrip("\r\n") == "\r".join(_TERM.split(m))
                _OPS[1] = n0 + len(_LAST[0].rstrip("\r\n"))
        except Exception:
            errs += 1
    if task == "parse":
        return f"{seg}:{obx}:{val}", errs
    return (f"{exact}:{_OPS[1]}" if task == "render" else f"{_OPS[0]}:{_OPS[1]}"), errs


def op_checksum_parsed(task, fn, records, parsed):
    """frugal: ISS-372  one operation run of op_checksum over already parsed messages (`parsed[i]` is _BAD for a rejected record)."""
    _OPS[:] = [0, 0]
    errs = exact = 0
    for m, x in zip(records, parsed):
        try:
            if x is _BAD:
                raise ValueError("rejected")
            n0 = _OPS[1]
            if getattr(fn, "check", None) is None:
                fn(x)
            else:
                keep = list(_OPS)
                r = fn.op(x)
                _OPS[:] = keep
                fn.check(x, r)
            if task == "render":
                exact += _LAST[0].rstrip("\r\n") == "\r".join(_TERM.split(m))
                _OPS[1] = n0 + len(_LAST[0].rstrip("\r\n"))
        except Exception:
            errs += 1
    return (f"{exact}:{_OPS[1]}" if task == "render" else f"{_OPS[0]}:{_OPS[1]}"), errs


def _lexical_values(m):
    """SPEC.md `values`: per OBX, 0 if OBX-5 is empty, else 1 + #'~' + #'^'."""
    n = 0
    for sg in _TERM.split(m):
        if sg.startswith("OBX|"):
            f = sg.split("|")
            if len(f) > 5 and f[5]:
                n += 1 + f[5].count("~") + f[5].count("^")
    return n


def _check_ref():
    """A pinned baseline child must import hl7lite from its checkout (HL7LITE_REF), never from the repo."""
    ref = os.environ.get("HL7LITE_REF")
    if ref:
        import hl7lite
        f = os.path.realpath(getattr(hl7lite, "__file__", "") or "")
        if not f.startswith(os.path.realpath(ref) + os.sep):
            raise ImportError("hl7lite not imported from HL7LITE_REF")


_NO_COUNTS = (0, 0, None)  # `full` contestants report no counts from the timed call; _lexical_counts fills them in


def _lexical_counts(m):
    """frugal: ISS-150  lexical (segments, obx, None) of one raw record, as the SPEC.md equivalence checks define them."""
    if m.__class__ is bytes:  # frugal: ISS-485  a raw_input contestant's record
        m = m.decode("latin-1")
    t = m.replace("\n", "\r")
    parts = t.split("\r")
    return len(parts) - parts.count(""), t.count("\rOBX|") + t.startswith("OBX|"), None


_EXTRA_ERRS = [0]  # frugal: ISS-156  per-message errors found by a deferred (grouped) contestant call, drained by _work
_EXTRA_COUNTS = [0, 0, 0]  # frugal: ISS-157  (segments, obx, values) of a grouped call, drained by _work and after a flush


def _accepts(fn, rec):
    """frugal: ISS-167  True when the contestant call accepts the message (untimed; the records ACC is reset by stream_checksum)."""
    try:
        fn(rec)
        return True
    except Exception:
        return False


def _drain_counts():
    """frugal: ISS-157  -> the (segments, obx, values) a grouped contestant call accumulated, reset to 0."""
    c = tuple(_EXTRA_COUNTS)
    _EXTRA_COUNTS[:] = [0, 0, 0]
    return c
_FLUSH_FN = None   # frugal: ISS-156  end-of-file hook of a grouped contestant: processes the pending group, -> errors
_COUNT_FN = None  # set by child_run for the `full` task: counts computed once per file, outside the timed region


def _make_hl7lite(task):
    import numpy as _np
    _check_ref()
    from hl7lite.hl7_tokenizer import tokenize_hl7_message
    from hl7lite.hl7_ds import HierarchicalMessage, hl7_data_factory
    txt = _records_glue().hl7lite_txt

    def _numbers_np(tokens, total, conv=_rec._f64):
        good = [t for t in tokens if _NUM_MATCH(t)]
        if not good:
            return 0, total
        a = _np.array(good, dtype=_np.float32 if conv is _rec._f32 else _np.float64)  # frugal: ISS-206  extract/4 types
        return len(good), total + float(a.astype(_np.float64).sum())

    def tok(m):
        parsed, _ = tokenize_hl7_message(m)
        return len(parsed), sum(1 for s in parsed if s[0] == "OBX"), None

    def _read(m, numbers):  # frugal: ISS-169, ISS-206  extract/4 for hl7lite; `numbers(tokens, total, conv)` -> (count, total)
        parsed, names = tokenize_hl7_message(m)
        h = HierarchicalMessage(parsed, names)
        allsegs = h.all
        touched = 0
        for name in ("PID", "PV1", "OBR"):  # every field of every such segment: raw text length
            for seg in allsegs.get(name, ()):
                for f in seg[1:]:
                    touched += len(txt(f))
        nvals = numeric = 0
        total = _ACC[0]
        obxs = allsegs.get("OBX", ())
        msh = h.msh or ()
        obr = allsegs.get("OBR") or ((),)  # MSH list starts at MSH-2: MSH-9 is index 8
        wave = _rec.is_waveform(txt(msh[8]) if len(msh) > 8 else "", txt(obr[0][4]) if len(obr[0]) > 4 else "")
        for obx in obxs:
            toks = _leaves(obx[5]) if len(obx) > 5 else ()
            nvals += len(toks)
            conv = _rec.obx_conv(txt(obx[2]) if len(obx) > 2 else "", wave)  # extract/4: OBX-2 decides
            if conv is not None:
                n, total = numbers(toks, total, conv)
                numeric += n
        _commit(numeric, total, touched)
        return len(parsed), len(obxs), nvals

    def extract(m):
        return _read(m, _numbers)

    def extract_np(m):
        # same traversal and checks as extract, but the numeric tokens are converted with numpy (the sum is numpy's pairwise sum)
        return _read(m, _numbers_np)

    def full(m):
        parsed, names = tokenize_hl7_message(m)
        h = HierarchicalMessage(parsed, names)
        d = hl7_data_factory(h)
        d.to_row_dicts()
        return _NO_COUNTS  # frugal: ISS-150  counted outside the timer (_COUNT_FN)

    def lite_leaves(x):
        if x.__class__ is str:
            yield x
        else:
            for y in x:
                yield from lite_leaves(y)

    def lite_tree(m):  # frugal: ISS-437  tree/4: tokenize (the parse) + HierarchicalMessage build + visit of every leaf of its segments (MSH-2 skipped), all timed
        h = HierarchicalMessage(*tokenize_hl7_message(m))
        for name, segs in h.all.items():
            for sg in segs:
                _leaf_sink(lite_leaves(sg[2:] if name == "MSH" else sg[1:]))

    ops = {"tree": lite_tree}  # get: unsupported_op (get_with_default converts types; a raw read would be our own walk, owner rule)
    if task in ops:
        return _op(_raw, ops[task])
    # frugal: ISS-156  `full` keeps its row-dict semantic; `full-rows` is the same call under the name comparable with hl7core-py
    return {"tokenize": tok, "parse": tok, "extract": extract, "extract-np": extract_np, "full": full, "full-rows": full}.get(task)


def _make_python_hl7(task):
    import hl7

    def tok(m):
        msg = hl7.parse(m)
        return len(msg), sum(1 for s in msg if str(s[0]) == "OBX"), None

    def _tokens(field):
        # Field -> repetitions -> components; one leaf per component (lexical `~`/`^` count + 1)
        if len(field) == 1 and isinstance(field[0], str):
            return [field[0]] if field[0] else []
        out = []
        for rep in field:
            if isinstance(rep, str):
                out.append(rep)
            else:
                out.extend(c if isinstance(c, str) else (str(c[0]) if len(c) else "") for c in rep)
        return out

    def extract(m):  # frugal: ISS-169, ISS-206  extract/4: every field of PID/PV1/OBR read, every OBX-5 token number-tested by OBX-2
        msg = hl7.parse(m)
        nobx = nvals = numeric = touched = 0
        total = _ACC[0]
        obxs = []
        msh9 = obr4 = None
        for s in msg:
            n = str(s[0])
            if n == "OBX":
                obxs.append(s)
            elif n == "PID" or n == "PV1" or n == "OBR":
                for f in s[1:]:
                    touched += len(str(f))
                if n == "OBR" and obr4 is None:
                    obr4 = str(s[4]) if len(s) > 4 else ""
            elif n == "MSH" and msh9 is None:
                msh9 = str(s[9]) if len(s) > 9 else ""
        wave = _rec.is_waveform(msh9 or "", obr4 or "")  # frugal: ISS-206  extract/4 class, then OBX-2 decides the conversion
        for s in obxs:
            nobx += 1
            toks = _tokens(s[5]) if len(s) > 5 else ()
            nvals += len(toks)
            conv = _rec.obx_conv(str(s[2]) if len(s) > 2 else "", wave)
            if conv is not None:
                c, total = _numbers(toks, total, conv)
                numeric += c
        _commit(numeric, total, touched)
        return len(msg), nobx, nvals

    def ph_field(msg, name, n, last=False):  # frugal: ISS-332  index access (msg['PV1.F3'] returns only the first component)
        try:
            sgs = msg.segments(name)
        except KeyError:
            return None
        sg = sgs[-1] if last else sgs[0]
        return sg[n] if sg is not None and len(sg) > n else None  # python-hl7: MSH[n] = MSH-n

    def ph_comp1(f):
        if f is None or not len(f):
            return ""
        r = f[0]
        if isinstance(r, str):
            return r
        c = r[0] if len(r) else ""
        return c if isinstance(c, str) else str(c)

    def ph_get(msg):
        _get_sink((str(ph_field(msg, "MSH", 10) or ""), ph_comp1(ph_field(msg, "PID", 3)), ph_comp1(ph_field(msg, "PID", 5)),
                   str(ph_field(msg, "PV1", 3) or ""), ph_comp1(ph_field(msg, "OBR", 4)), str(ph_field(msg, "OBX", 5, True) or "")))

    def ph_leaves(x):
        if isinstance(x, str):
            yield x
        else:
            for y in x:
                yield from ph_leaves(y)

    def ph_tree(m):  # frugal: ISS-437  the parse yields the nested containers: parse + visit timed together, MSH-1/MSH-2 skipped
        for sg in hl7.parse(m):
            _leaf_sink(ph_leaves(sg[3:] if str(sg[0]) == "MSH" else sg[1:]))

    def ph_render(msg):
        out = str(msg)
        _OPS[1] += len(out)
        _LAST[0] = out

    ops = {"get": ph_get, "tree": ph_tree, "render": ph_render}
    if task in ops:
        return _op(hl7.parse if task != "tree" else _raw, ops[task])
    return {"tokenize": tok, "parse": tok, "extract": extract}.get(task)


def _make_hl7apy(task):
    from hl7apy.parser import parse_message

    def parse(m):
        return parse_message(m, find_groups=False, validation_level=2)

    def tok(m):
        msg = parse(m)
        ch = msg.children
        return len(ch), sum(1 for c in ch if c.name == "OBX"), None

    leaf, rep, er7 = _records_glue().hl7apy_text()

    def extract(m):  # frugal: ISS-169, ISS-206  extract/4: every field of PID/PV1/OBR read, every OBX-5 token number-tested by OBX-2
        msg = parse(m)
        ch = msg.children
        nobx = nvals = numeric = touched = 0
        total = _ACC[0]
        obxs = []
        msh9 = obr4 = None
        for c in ch:
            n = c.name
            if n == "OBX":
                obxs.append(c)
            elif n == "PID" or n == "PV1" or n == "OBR":
                last = None  # a repeated field is consecutive children of one name: its `~` separators count
                for f in c.children:
                    touched += len(rep(f)) + (f.name == last)
                    last = f.name
                if n == "OBR" and obr4 is None:
                    obr4 = er7(c.obr_4)
            elif n == "MSH" and msh9 is None:
                msh9 = er7(c.msh_9)  # hl7apy_text.rep keeps the unnamed 3rd component of `ORU^R01^ORU_R01`
        wave = _rec.is_waveform(msh9 or "", obr4 or "")  # frugal: ISS-206  extract/4 class, then OBX-2 decides the conversion
        for c in obxs:
            nobx += 1
            toks = []
            for f in c.obx_5:
                kids = f.children
                if len(kids) > 1:
                    toks.extend(k.to_er7() for k in kids)
                else:
                    toks.append(f.to_er7())
            if len(toks) == 1 and not toks[0]:
                toks = []
            nvals += len(toks)
            conv = _rec.obx_conv(er7(c.obx_2), wave)
            if conv is not None:
                k, total = _numbers(toks, total, conv)
                numeric += k
        _commit(numeric, total, touched)
        return len(ch), nobx, nvals

    def ap_field(msg, seg, fld, last=False):  # frugal: ISS-332  the field's repetitions (ElementProxy) of the first/last segment
        sgs = getattr(msg, seg)  # the library's child access by name (an absent segment: an empty proxy)
        return getattr(sgs[-1] if last else sgs[0], fld) if len(sgs) else None

    def ap_text(f):  # the library's to_er7 of every repetition (to_er7 of the proxy writes the first one only)
        return "~".join([r.to_er7() for r in f]) if f is not None else ""

    def ap_comp1(f):  # first repetition's first component, the library's to_er7
        kids = f[0].children if f is not None and len(f) else ()
        return kids[0].to_er7() if kids and (kids[0].name or "").endswith("_1") else (f[0].to_er7() if f is not None and len(f) and not kids else "")

    def ap_get(msg):  # timed: the library's field access only; to_er7 (re-escaping) runs in ap_get_check, untimed (owner 2026-11-17)
        return (ap_field(msg, "msh", "msh_10"), ap_field(msg, "pid", "pid_3"), ap_field(msg, "pid", "pid_5"),
                ap_field(msg, "pv1", "pv1_3"), ap_field(msg, "obr", "obr_4"), ap_field(msg, "obx", "obx_5", True))

    def ap_get_check(msg, r):
        _get_sink((ap_text(r[0]), ap_comp1(r[1]), ap_comp1(r[2]), ap_text(r[3]), ap_comp1(r[4]), ap_text(r[5])))

    def ap_leaves(e):
        kids = e.children
        if not kids:
            yield e.to_er7()
        else:
            for k in kids:
                yield from ap_leaves(k)

    def ap_count(e):  # leaves below e: the library's stored leaf value is read, not re-escaped
        kids = e.children
        if not kids:
            return e.value is not None
        n = 0
        for k in kids:
            n += ap_count(k)
        return n

    def ap_tree(m):  # parse_message yields the element tree (frugal: ISS-437 tree/4): parse + visit timed together, MSH-1/MSH-2 skipped
        n = 0
        for sg in parse(m).children:
            msh = sg.name == "MSH"
            for f in sg.children:
                if not (msh and f.name in ("MSH_1", "MSH_2")):
                    n += ap_count(f)
        _OPS[0] += n

    def ap_tree_check(m, r):  # the checksum: each leaf's to_er7 (re-escaped raw text), untimed (parsed again here)
        for sg in parse(m).children:
            _leaf_sink(x for f in sg.children if not (sg.name == "MSH" and f.name in ("MSH_1", "MSH_2")) for x in ap_leaves(f))

    def ap_render(msg):
        out = msg.to_er7()
        _OPS[1] += len(out)
        _LAST[0] = out

    from hl7apy.exceptions import ValidationError
    from hl7apy.validation import Validator

    def ap_validate(msg):  # hl7apy's Validator (message parsed at validation_level=2, TOLERANT); the library raises its first error only: errors = failing messages (RESULTS_NOTES.md)
        try:
            Validator.validate(msg)
        except ValidationError:
            _OPS[0] += 1

    if task == "validate":  # the message structure (groups) is part of what the Validator checks
        return _op(lambda m: parse_message(m, find_groups=True, validation_level=2), ap_validate)
    ops = {"get": (ap_get, ap_get_check), "tree": (ap_tree, ap_tree_check), "render": (ap_render, None)}
    if task in ops:
        return _op(_raw if task == "tree" else parse, *ops[task])
    return {"tokenize": tok, "parse": tok, "extract": extract}.get(task)


def _make_hl7core_py_extract():
    """frugal: ISS-206, ISS-201  extract/4 for hl7core-py: one call per message to hl7core_bench.EqExtract (bindings/python/src/bench.cpp), which
    runs the core route of the C++ runner's process_eq (parse, ParsePlanExtractor::plan with eval/benches/profiles/extract4.profile.json per OBX,
    the plan's f32 / f64 decode engine over OBX-5 of OBX-2 NM/NA) and returns (touched, tokens, one float64 array of the message's numbers
    in message and token order, or None; ISS-485). This glue only keeps `touched` and sums the values in order from the running total: the
    total is added to the first value, then one in-place np.cumsum (strictly sequential, not sum()), so the double sum is bit-identical
    to the C++ runner's. Returns (0, 0, tokens): segments/obx are counted lexically outside the timer (_COUNT_FN). `raw_input`: the child
    loads the records as bytes (untimed), the bytes the C++ runner reads; a str record (an audit or test caller) is encoded back to its
    latin-1 bytes, never to UTF-8 (ISS-485). None when the installed hl7core_bench has no EqExtract."""
    try:
        import hl7core_bench as hb
    except ImportError:
        return None
    if not getattr(hb, "HAS_EQ_EXTRACT", False):
        return None
    from numpy import cumsum
    eq = hb.EqExtract((Path(__file__).resolve().parent / "profiles" / "extract4.profile.json").read_text(encoding="utf-8"))
    run = eq.run

    def fn(m):
        if m.__class__ is str:
            m = m.encode("latin-1")
        touched, tokens, vals = run(m)
        total = _ACC[0]
        numeric = 0
        if vals is not None:
            vals[0] += total
            total = float(cumsum(vals, out=vals)[-1])
            numeric = len(vals)
        _commit(numeric, total, touched)
        return 0, 0, tokens

    fn.raw_input = True
    return fn


_GROUP = [1]  # frugal: ISS-166  messages per hl7core-py scan call (set by child_run from --group-size)
_GROUP_GIVEN = [False]  # frugal: ISS-296  True when this child got an explicit --child-group (a sweep value, 1 included)
_TAKE_EVERY = 512  # hl7core-py: pending batches are taken this often to bound memory


def _scan_api():
    """frugal: ISS-184  The module holding scan / scan_one / SCAN_MODES: hl7core_bench (the bench extension, ABI 5 after
    ISS-184), else the installed package itself when it predates the move (the old hl7core.scan*); None when neither."""
    try:
        import hl7core_bench as hb
        return hb
    except ImportError:
        pass
    try:
        import hl7core as hc
    except Exception:
        return None
    return hc if hasattr(hc, "scan") else None


def _full_take_fn(add, take_touch):  # frugal: ISS-296
    """full-take/1 for any Session-like contestant: one timed call = `add(m)` per message of the chunk (truthy = rejected, counted),
    then one take() whose every column view is touched (`take_touch()`). Called per message when the group is 1."""
    def batch(chunk):  # -> rejected messages of the group
        errs = 0
        for m in chunk:
            if add(m):
                errs += 1
        take_touch()
        return errs

    def fn(m):
        if batch([m]):
            raise ValueError("rejected")
        return _NO_COUNTS  # counted outside the timer (_COUNT_FN)

    fn.group, fn.batch = _GROUP[0], batch
    return fn


def _make_glue(task):  # frugal: ISS-296
    """hl7core-cffi: the C ABI glue of eval/benches/glue (build/glue) driven as the Python Session: full-take only. Any
    failure to load the glue raises (child_run: a skipped import_failed row). Every returned view is touched: size and last byte."""
    if task != "full-take":
        return None
    import numpy as np
    for d in (ROOT / "eval" / "benches" / "glue", ROOT / "build" / "glue"):
        if str(d) not in sys.path:
            sys.path.insert(0, str(d))
    import cffi_glue as g
    sess = g.Session((ROOT / "profiles" / "sites" / "emory.profile.json").read_text(encoding="utf-8"))
    sink = [0]

    def add(m):
        return sess.add(m.encode("latin-1") if isinstance(m, str) else m, 0)[1]  # (kind, error, rows, control_id)

    def take_touch():
        s = 0
        for _, cols in sess.take():
            for arrs in cols:
                for v in arrs:
                    if v.nbytes:
                        s += v.nbytes + int(v.view(np.uint8)[-1])
        sink[0] += s

    return _full_take_fn(add, take_touch)


_WARM_MSG = "MSH|^~\\&|A|B|C|D|20250101120000||ADT^A01|1|P|2.5"  # the reused Message's first content (parse replaces it)


def _make_hl7core_py_message(hc, task):
    """frugal: ISS-434, ISS-426  hl7core-py parse/tokenize, get and validate over `hl7core.Message` / `hl7core.Validator` (REQ-077, REQ-076), as the
    C++ runner's tasks. parse: one reused Message, `Message.parse(latin-1 bytes of the record)` (encoded in the untimed prep) and its segment count into a sink (segments/OBX are lexical after the
    timer: _COUNT_FN). get/validate: the parse is `prep` (untimed; latin-1 bytes, the raw bytes the C++ runner reads, so lengths agree; a rejected record
    raises MessageError = one error); get times find_segment of MSH/PID/PV1/OBR + 6 `Message.get` (the last OBX's index counted in prep);
    validate times `Validator.validate` with the counts-only report (errors, warnings)."""
    if task in ("tokenize", "parse"):
        msg, sink = hc.Message(_WARM_MSG), [0]

        def parse(m):
            msg.parse(m)
            sink[0] += len(msg)
            return _NO_COUNTS  # counted outside the timer (_COUNT_FN)
        parse.prep = lambda raw: raw.encode("latin-1")  # untimed (_work): the timed call is Message.parse(bytes) only; a rejected record raises in the timed call
        return parse

    def prep(raw):
        msg = hc.Message(raw.encode("latin-1"))
        last, i = -1, msg.find_segment("OBX")
        while i >= 0:
            last, i = i, msg.find_segment("OBX", i + 1)
        return msg, last

    if task == "get":
        def get(x):
            msg, last = x
            f, g = msg.find_segment, msg.get
            _get_sink((g(f("MSH"), 10), g(f("PID"), 3, 1, 1), g(f("PID"), 5, 1, 1), g(f("PV1"), 3), g(f("OBR"), 4, 1, 1), g(last, 5)))
        return _op(prep, get)
    validator = hc.Validator()

    def validate(x):
        r = validator.validate(x[0])
        _OPS[0] += r.errors
        _OPS[1] += r.warnings
    return _op(prep, validate)


_GLUE_NAME = [None]  # the glue contestant of this child (set by _child_run)


def _touch_bytes(b):
    """frugal: ISS-157, ISS-543  the C++ runner's sink (batch_bytes): rows, then per buffer its size and last data byte. An empty batch
    (no rows) adds nothing and is not read (the runner skips it too). One Batch.buffers() call, not a view call per buffer."""
    raw = b.raw
    s = raw.rows
    if not s:
        return 0
    import numpy as np
    for d, (val, off, dat) in zip(b._info, raw.buffers()):
        if d["type"] == 11:  # extras: sub-columns are not part of the top-level views
            continue
        if val is not None:
            s += val.nbytes
        if off is not None:
            s += off.nbytes
        if dat.nbytes:
            s += dat.nbytes + int(dat.view(np.uint8)[-1])
    return s


def _make_hl7core_py(task):
    """hl7core Python binding (hl7core.Session, profiles/sites/emory.profile.json). parse/tokenize, get and validate (ISS-434, ISS-426) are
    _make_hl7core_py_message (Message / Validator). tokenize-scan = the old HL7C_SCAN_TOKENIZE that counts values in C++. extract-scan (ISS-157) = the C++
    runner's extract task: messages gathered, every _TAKE_EVERY one hl7core_bench.scan() (C++ parse and walk, no rows; extract also
    decodes the NM/NA OBX-5 numbers), counts and errors aggregated per group (_EXTRA_COUNTS, _EXTRA_ERRS); full-rows =
    Session.add, and every _TAKE_EVERY messages take() with every batch materialized as row dicts (visit_to_bed included;
    waveform samples as per-row numpy views; ISS-138); full (ISS-156, columnar) = messages gathered, every _TAKE_EVERY one
    Session.add_list + one take(), and every column buffer of every batch taken as a numpy view, its size and last data
    byte summed into a sink as the C++ runner's column_bytes: no rows built. A message the session rejects raises
    (full-rows) or is counted as an error (grouped tasks). full's segments/obx are lexical on the raw text (SPEC.md)."""
    import numpy as np
    import hl7core as hc
    if task in ("tokenize", "parse", "get", "validate"):  # frugal: ISS-434, ISS-426  the Message / Validator API: no Session
        return _make_hl7core_py_message(hc, task)
    prof = hc.load_site(ROOT / "profiles" / "sites" / "emory.profile.json")
    sess = hc.Session(prof)
    hb = _scan_api()  # frugal: ISS-184  None: no scan hooks installed (the scan tasks are then unsupported)
    n = [0]

    pend, sink = [], [0]

    def make_scan(mode):  # frugal: ISS-157  the C++ runner's tokenize/extract: parse + walk, no rows
        # frugal: ISS-166  group 1 (default): one hl7core_bench.scan_one call per message (hb.scan on a 1-element list when the
        # installed binding predates it); group N > 1: one hb.scan call per N messages (`fn.group`, `fn.batch`, see _work_groups)
        one = getattr(hb, "scan_one", None) or (lambda m, md: hb.scan([m], md))

        def fn(m):
            c = one(m, mode)  # (messages, errors, segments, obx, values, numbers, sink)
            if c[1]:
                raise ValueError("rejected")
            sink[0] += c[6]
            return c[2], c[3], c[4]

        def batch(chunk):  # -> errors of the group; its counts go to _EXTRA_COUNTS
            c = hb.scan(chunk, mode)
            x = _EXTRA_COUNTS
            x[0] += c.segments; x[1] += c.obx; x[2] += c.values
            sink[0] += c.sink
            return c.errors

        fn.group, fn.batch = _GROUP[0], batch
        return fn

    def touch(b):  # frugal: ISS-157, ISS-543
        sink[0] += _touch_bytes(b)

    def flush():  # one add_list + one take of the pending group -> number of rejected messages (per-message outcomes)
        if not pend:
            return 0
        msgs, pend[:] = list(pend), []
        o = sess.add_list(msgs)
        out = sess.take()
        for b in (*out.bed.values(), out.adt_events, out.visit_to_bed):
            touch(b)
        return sum(1 for e in o.errors if e)

    def full(m):  # columnar: group _TAKE_EVERY messages; a rejected one is counted as an error (_EXTRA_ERRS)
        pend.append(m)
        if len(pend) >= _TAKE_EVERY:
            _EXTRA_ERRS[0] += flush()
        return _NO_COUNTS  # counted outside the timer (_COUNT_FN)

    full.flush = flush

    def take_touch():
        out = sess.take()
        for b in (*out.bed.values(), out.adt_events, out.visit_to_bed):
            touch(b)

    def make_full_take():  # frugal: ISS-183, ISS-296
        return _full_take_fn(lambda m: sess.add(m).error, take_touch)

    def materialize():
        out = sess.take()
        for b in (*out.bed.values(), out.adt_events, out.visit_to_bed):
            b.to_row_dicts(lists="numpy")

    def make_full_rows():  # frugal: ISS-138, ISS-296  as the C++ runner: add per message, take + materialize every `every` messages
        every = _GROUP[0] if _GROUP_GIVEN[0] else _TAKE_EVERY  # frugal: ISS-296  a sweep value is the take interval; un-swept keeps 512

        def full_rows(m):
            o = sess.add(m)
            if o.error:
                raise ValueError(o.error)
            n[0] += 1
            if n[0] % every == 0:
                materialize()
            return _NO_COUNTS  # frugal: ISS-150  counted outside the timer (_COUNT_FN)

        def batch(chunk):  # one timed call = N adds + one take + materialize (the trailing partial group too)
            errs = sum(1 for m in chunk if sess.add(m).error)
            materialize()
            return errs

        if _GROUP_GIVEN[0] and _GROUP[0] > 1:
            full_rows.group, full_rows.batch = _GROUP[0], batch
        return full_rows

    def begin_pass():  # frugal: ISS-534  untimed, at each pass start: each pass is a new stream (no ADT state, no fold stream) as the first
        sess.reset_adt_state()
        sess.reset_stream()

    if task in ("tokenize-scan", "extract-scan") and hb is None:
        return None
    if task == "tokenize-scan":  # frugal: ISS-180  HL7C_SCAN_TOKENIZE counts OBX-5 values in C++: NON-COMPARABLE (tokenize-scan/1)
        return make_scan("tokenize")
    if task == "extract-scan":  # frugal: ISS-172  the legacy type-gated float32 engine, NON-COMPARABLE (extract-scan/1)
        return make_scan("extract")
    if task == "extract":  # frugal: ISS-206  extract/4 through hl7core_bench.EqExtract (the core plan route)
        return _make_hl7core_py_extract()
    if task == "full-take":  # frugal: ISS-183
        fn = make_full_take()
    elif task == "full-rows":  # frugal: ISS-296
        fn = make_full_rows()
    else:
        fn = {"full": full}.get(task)
    if fn is not None:
        fn.begin_pass = begin_pass
    return fn


MAKERS = {**{n: _make_hl7lite for n in HL7LITE_NAMES}, "python-hl7": _make_python_hl7, "hl7apy": _make_hl7apy,
          "hl7core-py": _make_hl7core_py, **{n: _make_glue for n in GLUE_CONTESTANTS}}


def contestant_version(name):
    from importlib import metadata
    try:
        ref = os.environ.get("HL7LITE_REF")
        if name in BASELINES and ref:  # tag + commit of the pinned checkout
            v = BASELINES[name]
            sha = subprocess.run(["git", "-C", ref, "rev-parse", "--short=12", "HEAD"], capture_output=True,
                                 text=True).stdout.strip() or "unknown"
            return f"{v} hl7lite-v{v} {sha}"
        if name == "hl7core-py":
            import hl7core
            return f"hl7core-py {hl7core.__version__} abi{hl7core.ABI_VERSION}"
        if name in GLUE_CONTESTANTS:  # frugal: ISS-296  the C library the glue loads
            import ctypes
            lib = ctypes.CDLL(os.environ.get("HL7CORE_C_LIB") or str(ROOT / "build" / "glue" / "libhl7core_c.so"))
            return f"{name} abi{lib.hl7c_abi_version()}"
        return metadata.version({"python-hl7": "hl7", "hl7apy": "hl7apy"}[name])
    except Exception:
        return "unknown"


def machine_info():
    cpu = "unknown"
    try:
        for line in open("/proc/cpuinfo"):
            if line.startswith("model name"):
                cpu = line.split(":", 1)[1].strip()
                break
    except OSError:
        cpu = platform.processor() or "unknown"
    return {"cpu_model": cpu, "cores": os.cpu_count() or 1, "os": platform.platform()}


# ---------------------------------------------------------------- timing core
_FN = None  # inherited by forked workers
_BEGIN_FN = None  # frugal: ISS-534  the contestant's untimed per-pass reset (fn.begin_pass), or None
_PASS_ID = [0]  # frugal: ISS-534  parent: the pass counter sent with each job
_SEEN_PASS = [None]  # frugal: ISS-534  per process: the last pass id its reset ran for


def _work(recs, a, b, deadline=None, fail=None, pre=None):
    """Process recs[a:b]; `fail`, if a list, receives the index of every record that raised. `pre` (frugal: ISS-372): the parse
    results of recs (_BAD = rejected) kept from an earlier pass: the operation runs on them, nothing is parsed here."""
    fn = _FN
    if getattr(fn, "group", 1) > 1:  # frugal: ISS-166
        return _work_groups(recs, a, b, deadline, fail, pre)
    seg = obx = vals = errs = 0
    times = array("d")
    pc = time.perf_counter
    done = a
    prep = getattr(fn, "prep", None)  # frugal: ISS-332  operation tasks: the library's parse, untimed
    for i in range(a, b):
        # every record: one slow record must not overshoot the budget. frugal: ISS-157  the first record always runs: the
        # untimed file read can use up a pass's budget, and a measured pass with no message has no time (IndexError, w = 0)
        if deadline is not None and i > a and pc() > deadline:
            break
        x = recs[i] if pre is None else pre[i]
        if prep is not None:
            if pre is None:
                x = _prep_one(prep, x)
            if x is _BAD:  # the library cannot parse it: one error, no time sample
                errs += 1
                if fail is not None:
                    fail.append(i)
                done = i + 1
                continue
        t0 = pc()
        try:
            s, o, v = fn(x)
            seg += s
            obx += o
            vals += v or 0
        except Exception:
            errs += 1
            if fail is not None:
                fail.append(i)
        errs += _EXTRA_ERRS[0]
        _EXTRA_ERRS[0] = 0
        times.append(pc() - t0)
        done = i + 1
    x = _drain_counts()  # frugal: ISS-157  grouped calls: counts of the groups processed inside the loop
    return seg + x[0], obx + x[1], vals + x[2], errs, times, done - a


_REUSE = [False]  # frugal: ISS-372  parse reuse of this row (set before the pool forks)
_PARSED = {}  # frugal: ISS-372  per process: path -> (records, parse results with _BAD for a rejected record)
_BAD = object()  # frugal: ISS-332  a record the untimed parse rejected (skipped by the timed operation)


def _prep_one(prep, m):
    try:
        return prep(m)
    except Exception:
        return _BAD


def _batched(fn, g):
    """frugal: ISS-189  a contestant without a native batch call: one timed call = `g` messages run in a loop (the same work as
    per message: same counts, same error rule, an exception is one error and leaves the counts untouched). Returns a callable
    with .group/.batch for _work_groups; `.bad` = chunk offsets of the failed messages of the last call (positions, untimed use)."""
    def batch(chunk):
        seg = obx = vals = errs = 0
        bad = []
        for k, m in enumerate(chunk):
            if m is _BAD:  # frugal: ISS-332  counted (untimed) by _work_groups
                continue
            try:
                s, o, v = fn(m)
                seg += s
                obx += o
                vals += v or 0
            except Exception:
                errs += 1
                bad.append(k)
        errs += _EXTRA_ERRS[0]
        _EXTRA_ERRS[0] = 0
        x = _EXTRA_COUNTS
        x[0] += seg; x[1] += obx; x[2] += vals
        wrapped.bad = bad
        return errs

    def wrapped(m):
        return fn(m)

    wrapped.group, wrapped.batch, wrapped.bad = g, batch, []
    if getattr(fn, "prep", None) is not None:
        wrapped.prep = fn.prep
    return wrapped


def _work_groups(recs, a, b, deadline=None, fail=None, pre=None):
    """frugal: ISS-166  _work for a contestant that takes `fn.group` messages per call (`fn.batch(chunk)` -> rejected
    count, counts to _EXTRA_COUNTS): the sample is one per CALL (slicing the group included), so p50/p99 are per call;
    a rejected message counts as an error but has no failing position (SPEC.md). The trailing partial group is a call too."""
    fn, g = _FN, _FN.group
    prep = getattr(fn, "prep", None)
    errs = 0
    times = array("d")
    pc = time.perf_counter
    done = a
    for i in range(a, b, g):
        if deadline is not None and i > a and pc() > deadline:
            break
        j = min(i + g, b)
        chunk = recs[i:j] if pre is None else pre[i:j]
        if prep is not None:  # frugal: ISS-332  parse the call's records untimed; a rejected one is an error with its position
            if pre is None:
                chunk = [_prep_one(prep, m) for m in chunk]
            pb = [k for k, m in enumerate(chunk) if m is _BAD]
            errs += len(pb)
            if fail is not None:
                fail.extend(i + k for k in pb)
        t0 = pc()
        errs += fn.batch(chunk)
        times.append(pc() - t0)
        if fail is not None and getattr(fn, "bad", None):  # frugal: ISS-189  looped (non-native) batches know which messages failed
            fail.extend(i + k for k in fn.bad)
        done = j
    x = _drain_counts()
    return x[0], x[1], x[2], errs, times, done - a


def iter_stream(paths):
    """Lazily yield (records, nbytes) per file in order; only the file being consumed is held in memory."""
    for p in paths:
        recs = load_records(p, _RAW[0])
        yield recs, sum(len(r) for r in recs)


def take_prefix(record_lists):
    """Deterministic equivalence prefix over an iterable of per-file record lists, in stream order: records until
    EQUIV_PREFIX records or cumulative len(record) >= EQUIV_PREFIX_BYTES (that record included); >= 1 record if any."""
    head, nbytes = [], 0
    for recs in record_lists:
        for r in recs:
            head.append(r)
            nbytes += len(r)
            if len(head) >= EQUIV_PREFIX or nbytes >= EQUIV_PREFIX_BYTES:
                return head
    return head


def _stream_bytes_below(paths, limit):  # frugal: ISS-366  sum of file sizes < limit (stops early)
    total = 0
    for p in paths:
        total += os.stat(p).st_size
        if total >= limit:
            return False
    return True


# frugal: REQ-032
def select_prefix(paths):
    """take_prefix over the files at `paths`; files are read lazily, only until the bound is met."""
    return take_prefix(recs for recs, _ in iter_stream(paths))


def read_list(path):
    with open(path, "r", newline="", encoding="utf-8") as f:
        return [ln for ln in f.read().split("\n") if ln]


def _seg_count(rec):
    return sum(1 for p in re.split(rb"[\r\n]" if rec.__class__ is bytes else r"[\r\n]", rec) if p)


def _file_job(job):
    """Handle one whole file: read (untimed), split, process every record (timed), free. job = (path, deadline,
    force, file_index). -> (pid, busy, seg, obx, vals, errs, times, done, nbytes, complete, positions) where positions
    = [(file_index, record_index, bytes, segments)] of the first failing records (<= 20, untimed). Runs in a pool
    worker or in-process."""
    path, deadline, force, fidx = job[:4]
    pid = os.getpid()
    if _BEGIN_FN is not None and len(job) > 4 and _SEEN_PASS[0] != job[4]:  # frugal: ISS-534  first job of a pass in this process: untimed reset
        _SEEN_PASS[0] = job[4]
        _BEGIN_FN()
    if not force and time.perf_counter() > deadline:
        return pid, 0.0, 0, 0, 0, 0, array("d"), 0, 0, False, [], 0.0
    t_read = time.perf_counter()
    pre = None
    if _REUSE[0]:  # frugal: ISS-372  parse once per row: the first pass that needs the file parses it (untimed), later passes reuse it
        if path not in _PARSED:
            recs = load_records(path, _RAW[0])
            prep = getattr(_FN, "prep", None)
            _PARSED[path] = (recs, [_prep_one(prep, r) for r in recs] if prep else None)
        recs, pre = _PARSED[path]
    else:
        recs = load_records(path, _RAW[0])
    n = len(recs)
    fail = []
    t0 = time.perf_counter()
    deadline += t0 - t_read  # frugal: ISS-157  the untimed read does not use up the pass's processing budget
    seg, obx, vals, errs, times, done = _work(recs, 0, n, deadline, fail, pre)
    if _FLUSH_FN is not None:  # frugal: ISS-156  the trailing partial group is processed (timed) too
        errs += _FLUSH_FN()
    busy = time.perf_counter() - t0
    # frugal: ISS-381  an op task that parses in the pass: its time is the timed calls only (as the native runners), not the untimed parse
    timed = sum(times) if (pre is None and getattr(_FN, "prep", None) is not None) else busy
    x = _drain_counts()  # frugal: ISS-157  the trailing group's counts
    seg, obx, vals = seg + x[0], obx + x[1], vals + x[2]
    if _COUNT_FN is not None:  # frugal: ISS-150  untimed: the timed call returned no counts
        bad = set(fail)
        c = [_COUNT_FN(r) for i, r in enumerate(recs[:done]) if i not in bad]
        seg, obx = sum(x[0] for x in c), sum(x[1] for x in c)
    pos = [(fidx, i, len(recs[i]), _seg_count(recs[i])) for i in fail[:MAX_ERROR_POSITIONS]]
    nbytes = sum(len(r) for r in recs) if done == n else sum(len(r) for r in recs[:done])
    del recs
    return pid, busy, seg, obx, vals, errs, times, done, nbytes, done == n, pos, timed


def _new_pool(workers):
    """The only place a worker pool is built: once per run, before the warm-up pass (fork: workers see _FN)."""
    import multiprocessing as mp
    return mp.get_context("fork").Pool(workers)


# frugal: REQ-032
def stream_pass(paths, pool, deadline):
    """One pass over the stream. -> (wall, seg, obx, vals, errs, times, msgs, bytes, complete, positions;
    positions sorted by (file_index, record_index), cut at 20). Files are handed out
    dynamically in stream order (one at a time without a pool). wall = max over workers of their summed busy time
    (reads and startup excluded); stops at `deadline` (perf_counter), reporting complete=False."""
    seg = obx = vals = errs = msgs = nbytes = 0
    times = array("d")
    busy = {}
    complete = True
    pos = []
    _PASS_ID[0] += 1
    pid_ = _PASS_ID[0]

    def add(r):
        nonlocal seg, obx, vals, errs, msgs, nbytes, complete
        pos.extend(r[10])
        busy[r[0]] = busy.get(r[0], 0.0) + r[11]  # frugal: ISS-381  timed work (r[1] = wall, used for the deadline below)
        seg += r[2]
        obx += r[3]
        vals += r[4]
        errs += r[5]
        times.extend(r[6])
        msgs += r[7]
        nbytes += r[8]
        complete = complete and r[9]

    if pool is None:
        for fi, p in enumerate(paths):
            t = time.perf_counter()
            r = _file_job((p, deadline, msgs == 0, fi, pid_))
            deadline += time.perf_counter() - t - r[1]  # frugal: ISS-157  a file's untimed read and counts, not the budget
            add(r)
            if not complete:
                break
    else:
        for r in pool.imap_unordered(_file_job, [(p, deadline, False, fi, pid_) for fi, p in enumerate(paths)], 1):
            add(r)
    pos.sort()
    return (max(busy.values(), default=0.0), seg, obx, vals, errs, times, msgs, nbytes, complete,
            pos[:MAX_ERROR_POSITIONS])


# frugal: REQ-032
# frugal: REQ-041
def child_run(a):
    """Run one child row (see _child_run); the process-global _GROUP is restored afterwards so an in-process caller (a test)
    does not leak this row's group size into later runs."""
    old, old_given = _GROUP[0], _GROUP_GIVEN[0]
    try:
        _child_run(a)
    finally:
        _GROUP[0], _GROUP_GIVEN[0] = old, old_given
        _REUSE[0] = False  # frugal: ISS-372
        _RAW[0] = False  # frugal: ISS-485
        _PARSED.clear()
        globals()["_BEGIN_FN"] = None  # frugal: ISS-534


def _pass_pcts(times):  # frugal: ISS-490  (p50, p99) of one pass's per-message times, by the indices the row always used
    if not len(times):
        return (0.0, 0.0)
    t = sorted(times)
    return (t[len(t) // 2], t[min(len(t) - 1, int(len(t) * 0.99))])


def _slim_pass(r):  # frugal: ISS-490  a pass keeps (p50, p99) in place of its per-message times (about 43 MB per adt pass)
    return r[:5] + (_pass_pcts(r[5]),) + r[6:]


def _child_run(a):
    """Run one (contestant, task, class, threads) over a stream of files; write {row} to a.out. a.no_warmup: no separate
    warm-up pass; a warm-up pass cut by the budget is the single measured pass. a.min_passes: the early-stop rule is
    passes >= min_passes and >= 2 s of timed processing."""
    global _FN, _COUNT_FN, _FLUSH_FN, _BEGIN_FN
    _REUSE[0] = bool(getattr(a, "reuse_parsed", False)) and a.task in REUSABLE  # frugal: ISS-372
    _GROUP[0] = max(1, int(getattr(a, "child_group", None) or 1))  # frugal: ISS-166
    _GROUP_GIVEN[0] = bool(getattr(a, "child_group", None))  # frugal: ISS-296
    if a.contestant == FLOOR:  # frugal: ISS-485  the no-op harness floor (rss_floor)
        fn = _noop_fn(bool(getattr(a, "floor_raw", False)))
    elif a.task == "records":  # frugal: ISS-167  equal-work records: glue in eval/benches/records_glue.py (None = cannot meet it)
        records_glue = _records_glue()
        if a.contestant in BASELINES:
            _check_ref()
        fn = records_glue.make(a.contestant)
    else:
        _GLUE_NAME[0] = a.contestant
        try:
            fn = MAKERS[a.contestant](a.task)
        except Exception as e:
            if a.contestant not in GLUE_CONTESTANTS:
                raise
            print(type(e).__name__, file=sys.stderr)  # frugal: ISS-296  the class name only (failure_detail)
            raise SystemExit(4)
    if fn is None:
        raise SystemExit(3)
    _RAW[0] = bool(getattr(fn, "raw_input", False))  # frugal: ISS-485  bytes records, loaded untimed
    _FLUSH_FN = getattr(fn, "flush", None)
    _BEGIN_FN = getattr(fn, "begin_pass", None)  # frugal: ISS-534
    _SEEN_PASS[0] = None
    row_t0 = time.perf_counter()  # frugal: ISS-352  row deadline starts after the library is built
    row_deadline = float("inf") if a.budget <= 0 else row_t0 + max(a.budget, 2.0) * WALL_CAP_FACTOR
    paths = read_list(a.corpus_list) if a.corpus_list else [a.corpus]
    # frugal: ISS-189  batched mode for a comparable task whose contestant has no native batch call: loop the group in one timed call
    _FN = _batched(fn, _GROUP[0]) if (_GROUP[0] > 1 and a.task in BATCH_TASKS and getattr(fn, "group", 1) <= 1) else fn
    workers = max(1, min(a.threads, len(paths)))
    # prefix checks: deterministic bounded prefix of the stream in file order (untimed, in the parent)
    skip_prefix = a.task != "records" and _stream_bytes_below(paths, EQUIV_PREFIX_BYTES)  # frugal: ISS-366  compare() never reads it
    head = [] if skip_prefix else select_prefix(paths)
    head_bad = []
    if _BEGIN_FN is not None:
        _BEGIN_FN()  # frugal: ISS-534  the prefix pass starts from no state, as every pass
    eq = _work(head, 0, len(head), row_deadline, fail=head_bad)
    prefix_cut = eq[5] < len(head)  # frugal: ISS-352
    if _FLUSH_FN is not None:
        e = _FLUSH_FN()
        x = _drain_counts()  # frugal: ISS-157
        eq = (eq[0] + x[0], eq[1] + x[1], eq[2] + x[2], eq[3] + e, *eq[4:])
    if a.task in PREPARSED:  # frugal: ISS-332  the timed operation reports no counts: lexical counts of the accepted records, untimed
        _COUNT_FN = _lexical_counts
        bad = set(head_bad)
        c = [_lexical_counts(r) for i, r in enumerate(head) if i not in bad]
        eq = (sum(x[0] for x in c), sum(x[1] for x in c), 0) + tuple(eq[3:])
    elif a.task in ("full", "full-rows", "full-take", "records") or (a.contestant == "hl7core-py" and a.task in ("tokenize", "parse")):  # frugal: ISS-150  these timed calls report no counts: count untimed (ISS-180: hl7core-py tokenize/4)
        _COUNT_FN = _lexical_counts
        if a.task in ("tokenize", "parse"):  # frugal: ISS-180  a grouped call has no failing position: skip the rejected ones here (untimed)
            _COUNT_FN = lambda r: _lexical_counts(r) if _accepts(fn, r) else (0, 0, None)  # noqa: E731
        c = [_lexical_counts(r) for r in head if a.task not in ("records", "tokenize", "parse") or _accepts(fn, r)]  # frugal: ISS-167 records (ISS-180 hl7core-py tokenize): accepted messages only, as the passes
        eq = (sum(x[0] for x in c), sum(x[1] for x in c), 0) + tuple(eq[3:])
    if a.contestant == "hl7core-py" and a.task == "extract":  # frugal: ISS-172  segments/obx counted untimed (lexical), values from the glue
        c = [_lexical_counts(r) for r in head if _accepts(fn, r)]
        eq = (sum(x[0] for x in c), sum(x[1] for x in c)) + tuple(eq[2:])
        _COUNT_FN = _lexical_counts
    prefix = {k: (v if (k != "values" or a.task in ("extract", "extract-scan")) else None) for k, v in zip(CHECK_KEYS, eq[:3])}
    if skip_prefix or prefix_cut:  # frugal: ISS-352, ISS-366  not compared
        prefix = None
    if a.task == "records":  # frugal: ISS-167  untimed checksum of the prefix (compared across contestants)
        rec_prefix = records_glue.stream_checksum(fn, [head])[0]
    del head

    pool = _new_pool(workers) if workers > 1 else None  # once per run, reused by every pass
    min_passes = getattr(a, "min_passes", DEFAULT_MIN_PASSES)
    untimed_stop = a.budget <= 0  # frugal: ISS-187  budget 0: no time stop, exactly min_passes whole passes (speed-independent counts)
    budget = float("inf") if untimed_stop else a.budget
    warm_skipped = bool(getattr(a, "no_warmup", False))
    try:
        results, passes, total, subset = [], 0, 0.0, False
        wall_capped = prefix_cut  # frugal: ISS-352

        def pass_deadline():  # min(budget deadline, row deadline); -> (deadline, row deadline binds)
            b = time.perf_counter() + budget
            return (row_deadline, True) if row_deadline < b else (b, False)

        if not warm_skipped:
            dl, rb = pass_deadline()
            w = _slim_pass(stream_pass(paths, pool, dl))  # warm-up
            if not w[8]:  # cut by the budget: it is the only measured pass, no second one
                results, passes, total, subset, warm_skipped = [w], 1, w[0], True, True
                wall_capped = wall_capped or rb
        done = bool(results)
        loop_t0 = time.perf_counter()  # wall cap: stop once passes >= min_passes and wall time (untimed prep included) reaches the cap
        while not done:
            dl, rb = pass_deadline()
            r = _slim_pass(stream_pass(paths, pool, dl))
            if not r[8] and rb and results:  # frugal: ISS-538  the row deadline cut this pass: drop it, report the median of the whole ones
                wall_capped, done = True, True
                continue
            results.append(r)
            total += r[0]
            passes += 1
            if not r[8]:
                subset, done = True, True
                wall_capped = wall_capped or rb
            elif untimed_stop:
                done = passes >= min_passes
            elif total >= a.budget or (passes >= min_passes and (total >= 2.0 or time.perf_counter() - loop_t0 >= max(a.budget, 2.0) * WALL_CAP_FACTOR)):
                done = True
    finally:
        if pool is not None:
            pool.terminate()
            pool.join()
    first_pos = results[0][9]  # positions come from the first measured pass only
    results.sort(key=lambda x: x[0])
    w, seg, obx, vals, errs, (p50, p99), n, nbytes = results[len(results) // 2][:8]
    del results
    p50, p99 = p50 * 1e6, p99 * 1e6
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    if workers > 1:
        rss += resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
    row = {
        "schema": SCHEMA, "contestant": a.contestant, "version": contestant_version(a.contestant), "task": a.task,
        "class": a.label, "messages": n, "bytes": nbytes, "passes": passes, "seconds": round(w, 6),
        "msgs_per_s": round(n / w, 2), "mb_per_s": round(nbytes / 1e6 / w, 3), "p50_us": round(p50, 2),
        "p99_us": round(p99, 2), "peak_rss_kb": rss, "threads": workers, "errors": errs,
        "checks": {"segments": seg, "obx": obx, "values": vals if a.task in ("extract", "extract-scan") else None},
        "prefix_checks": prefix,
        "machine": machine_info(), "msgs_subset": subset, "warmup_skipped": warm_skipped,
    }
    if _REUSE[0]:
        row["reuse_parsed"] = True  # frugal: ISS-372
    if ((a.contestant, a.task) in GROUPABLE and (_GROUP_GIVEN[0] or (a.contestant, a.task) not in GROUPED)) or a.task in BATCH_TASKS:
        row["group"] = _GROUP[0]  # frugal: ISS-166  messages per call of this row
    stamp(row, a.contestant)
    if wall_capped:
        row["wall_capped"] = True  # frugal: ISS-352
    if a.task == "records":  # frugal: ISS-167  untimed checksum of the whole stream (a cut pass has none: it is a subset)
        full = None if subset else records_glue.stream_checksum(fn, (r for r, _ in iter_stream(paths)))[0]
        row["records_checksum"] = {"prefix": rec_prefix, "full": full}
    if errs and first_pos:
        row["error_positions"] = [list(p) for p in first_pos]
    Path(a.out).write_text(json.dumps({"row": row, "raw_input": _RAW[0]}))  # frugal: ISS-485  raw_input: picks the rss floor


# ---------------------------------------------------------------- orchestrator
def skipped_row(name, task, cls, reason, detail=None):
    r = {"schema": SCHEMA, "contestant": name, "task": task, "class": cls, "skipped": True, "skip_reason": reason}
    if detail:
        r["skip_detail"] = detail
    if task in LAYER:  # frugal: ISS-177
        r["layer"] = LAYER[task]
    return r


_EXC_CLASS = re.compile(r"^([A-Za-z_][A-Za-z0-9_.]*(?:Error|Exception|Exit|Interrupt))(?::|$)")


# frugal: REQ-030
def failure_detail(p):
    """PHI-safe reason a runner process failed: exit code or signal, plus the exception CLASS name when the last stderr
    line is a Python traceback line. Never copies any other stderr text or any exception message."""
    rc = p.returncode
    if rc < 0:
        return f"signal {-rc}"
    detail = f"rc {rc}"
    lines = [ln for ln in (p.stderr or b"").decode("latin-1", "replace").splitlines() if ln.strip()]
    m = _EXC_CLASS.match(lines[-1]) if lines else None
    return f"{detail} {m.group(1)[:50]}" if m else detail


def _is_count(x):
    return isinstance(x, int) and not isinstance(x, bool) and x >= 0


def clean_positions(v):
    """error_positions: keep only well-formed [file_index, record_index, bytes, segments] entries (4 non-negative
    ints), at most MAX_ERROR_POSITIONS; a non-list value yields []."""
    if not isinstance(v, list):
        return []
    ok = [list(e) for e in v if isinstance(e, (list, tuple)) and len(e) == 4 and all(_is_count(x) for x in e)]
    return ok[:MAX_ERROR_POSITIONS]


# frugal: REQ-030
def clean_row(r):
    if not isinstance(r, dict):
        return None
    out = {k: r[k] for k in ROW_KEYS if k in r}
    if "error_positions" in out:
        out["error_positions"] = clean_positions(out["error_positions"])
        if not out["error_positions"]:
            del out["error_positions"]  # never an empty list
    return out


_PIN = threading.local()  # core the current worker thread pins its children to (parallel frozen phase), else None


def contestant_meta(name, manifest=None):
    """Run policy of a contestant (PY_META or its manifest entry) with defaults filled in."""
    m = {"tier": "measured", "capped": False, "warmup": True, "slow": False}
    m.update(PY_META.get(name) or (manifest or {}).get(name) or {})
    m["capped"] = bool(m["capped"] or "max_bytes_synth" in m or "max_bytes_real" in m)
    return m


def _pin_to(core):
    def pin():
        os.sched_setaffinity(0, {core})
    return pin


_REFS = {}


def ref_path(version):
    """Path of the built pinned hl7lite checkout (tools/hl7lite_ref.sh VERSION); cached per process."""
    if version not in _REFS:
        p = subprocess.run([str(ROOT / "tools" / "hl7lite_ref.sh"), version], capture_output=True, text=True, cwd=str(ROOT))
        out = p.stdout.strip().splitlines()
        _REFS[version] = out[-1] if p.returncode == 0 and out else None
    return _REFS[version]


def child_env(contestant):
    """Environment of a Python child. A pinned hl7lite baseline gets PYTHONPATH = its checkout (replacing any inherited
    value) and HL7LITE_REF; everything else inherits. None when the baseline checkout is unavailable."""
    if contestant not in BASELINES:
        return os.environ.copy()
    ref = ref_path(BASELINES[contestant])
    if not ref:
        return None
    env = os.environ.copy()
    env["PYTHONPATH"] = ref
    env["HL7LITE_REF"] = ref
    return env


def _launch(cmd, core=None, **kw):
    """subprocess.run, with the child pinned to one core (os.sched_setaffinity in the child before exec). The core is the
    argument, else the one the current worker thread holds (_PIN), else none."""
    core = core if core is not None else getattr(_PIN, "core", None)
    if core is not None and hasattr(os, "sched_setaffinity"):
        kw["preexec_fn"] = _pin_to(core)
    return subprocess.run(cmd, **kw)


# frugal: REQ-041
def run_child(args, contestant, task, group, threads, tmpdir, per_call=None, reuse=False):
    label, lst, _ = group
    out = Path(tmpdir) / f"{contestant}.{task}.{label}.{threads}.{per_call or 0}.json"
    meta = contestant_meta(contestant)
    cmd = [sys.executable, str(Path(__file__).resolve()), "--child", "--contestant", contestant, "--task", task,
           "--corpus-list", str(lst), "--label", label, "--threads", str(threads), "--budget", str(args.budget),
           "--min-passes", str(1 if meta["slow"] else getattr(args, "min_passes", DEFAULT_MIN_PASSES)),
           "--out", str(out)]
    if not meta["warmup"]:
        cmd.append("--no-warmup")
    if reuse:
        cmd.append("--reuse-parsed")  # frugal: ISS-372
    if per_call:  # frugal: ISS-166  messages per call (the --group-size sweep)
        cmd += ["--child-group", str(per_call)]
    env = child_env(contestant)
    if env is None:
        return None, skipped_row(contestant, task, label, "missing_runner", "baseline checkout")
    try:
        # frugal: ISS-352
        p = _launch(cmd, capture_output=True, timeout=args.budget * WALL_CAP_FACTOR + 300, env=env)
    except subprocess.TimeoutExpired:
        return None, skipped_row(contestant, task, label, "timeout")
    if p.returncode == 3:
        return None, skipped_row(contestant, task, label, "unsupported_op" if task in OP_TASKS else "unsupported_task")
    if p.returncode == 4:  # frugal: ISS-296  the C ABI glue is not built or does not load
        return None, skipped_row(contestant, task, label, "import_failed", failure_detail(p))
    if p.returncode != 0 or not out.exists():
        return None, skipped_row(contestant, task, label, "failed", failure_detail(p) if p.returncode != 0 else "no output")
    d = json.loads(out.read_text())
    return d, None


FLOOR = "_floor"  # frugal: ISS-485  the no-op contestant of the rss floor child (never a planned row)
_FLOORS = {}  # frugal: ISS-485  (stream files, threads, raw_input) -> floor peak RSS (kB) or None; once per orchestrator run


def _noop_fn(raw):
    """frugal: ISS-485  the floor child's contestant: no import, no work per record."""
    def fn(m):
        return 0, 0, 0
    fn.raw_input = raw
    return fn


# frugal: ISS-485
def rss_floor(a, group, threads, raw, tmpdir):
    """Peak RSS (kB) of the no-op harness child over this stream: the same child (interpreter, run_bench imports, prefix, record
    loading, pool) with a contestant that imports and does nothing, one pass (budget 0, no warm-up). Measured once per (stream,
    threads, raw_input) per run and cached; None when the child fails."""
    label, lst, files = group
    key = (tuple(files), threads, raw)
    if key not in _FLOORS:
        out = Path(tmpdir) / f"{FLOOR}.{label}.{threads}.{int(raw)}.json"
        cmd = [sys.executable, str(Path(__file__).resolve()), "--child", "--contestant", FLOOR, "--task", "extract",
               "--corpus-list", str(lst), "--label", label, "--threads", str(threads), "--budget", "0", "--min-passes", "1",
               "--no-warmup", "--out", str(out)] + (["--floor-raw"] if raw else [])
        try:
            p = _launch(cmd, capture_output=True, timeout=600)
            ok = p.returncode == 0 and out.exists()
        except subprocess.TimeoutExpired:
            ok = False
        _FLOORS[key] = json.loads(out.read_text())["row"]["peak_rss_kb"] if ok else None
    return _FLOORS[key]


def load_manifest():
    mp = ROOT / "eval" / "benches" / "runners" / "manifest.json"
    if not mp.exists():
        return {}
    try:
        d = json.loads(mp.read_text())
    except Exception:
        return {}
    if isinstance(d, dict) and isinstance(d.get("runners"), list):  # {"runners": [{"name":..., "cmd":...}]}
        d = {r["name"]: r for r in d["runners"] if isinstance(r, dict) and "name" in r and "cmd" in r}
    return {k: v for k, v in d.items() if isinstance(v, dict) and "cmd" in v and not v.get("planned")} \
        if isinstance(d, dict) else {}


def planned_contestants():
    """Manifest entries with `planned: true` (registered in the ledger plumbing, no runner yet, never run by default)."""
    try:
        d = json.loads((ROOT / "eval" / "benches" / "runners" / "manifest.json").read_text())
        return {r["name"] for r in d.get("runners", []) if isinstance(r, dict) and r.get("planned") and "name" in r}
    except Exception:
        return set()


# frugal: REQ-032
# frugal: REQ-041
def run_external(args, name, spec, task, group, threads, tmpdir, per_call=None, reuse=False):
    cls, lst, files = group
    tasks = spec.get("tasks", ["tokenize", "extract"])
    run_as = task
    if task == "parse" and "parse" not in tasks and "tokenize" in tasks:  # frugal: ISS-332  a runner without --task parse yet
        run_as = "tokenize"
    if run_as not in tasks:
        return [skipped_row(name, task, cls, "unsupported_op" if task in OP_TASKS else "unsupported_task")]
    if per_call and per_call > 1 and not spec.get("supports_group"):  # frugal: ISS-189  explicit, never silent
        return [skipped_row(name, task, cls, "unsupported_group",
                            spec.get("group_note") or f"group {per_call} not supported by this runner yet (ISS-189 pass 2)")]
    tmpl = spec["cmd"] if isinstance(spec["cmd"], list) else shlex.split(spec["cmd"])
    exe = Path(tmpl[0]) if os.path.isabs(tmpl[0]) else ROOT / tmpl[0]
    if "/" in tmpl[0] and not exe.exists():
        return [skipped_row(name, task, cls, "missing_runner")]
    # frugal: ISS-314  `requires`: repo paths a runner needs beyond cmd[0] (a PATH command such as node, its script, its packages)
    if any(not (ROOT / r).exists() for r in spec.get("requires", [])):
        return [skipped_row(name, task, cls, "missing_runner")]
    out = Path(tmpdir) / f"{name}.{task}.{cls}.{threads}.{per_call or 0}.json"
    sub = {"task": run_as, "corpus_list": str(lst), "out": str(out), "threads": str(threads),
           "budget": f"{args.budget:g}",  # per-pass wall deadline; templates pass it as `--budget {budget}`
           "corpus": str(files[0]) if len(files) == 1 else "{corpus}"}  # {corpus}: legacy single-file templates
    cmd = [str(exe) if "/" in tmpl[0] else tmpl[0]] + [t.format(**sub) for t in tmpl[1:]]
    if per_call and spec.get("supports_group"):  # frugal: ISS-166  messages per timed call
        cmd += ["--group", str(per_call)]
    if reuse:
        cmd.append("--reuse-parsed")  # frugal: ISS-372
    if spec.get("supports_min_passes"):  # only runners that implement the flag are given it
        cmd += ["--min-passes", str(1 if spec.get("slow") else getattr(args, "min_passes", DEFAULT_MIN_PASSES))]
    try:
        p = _launch(cmd, capture_output=True, cwd=str(ROOT), timeout=args.budget * 8 + 300)
    except FileNotFoundError:
        return [skipped_row(name, task, cls, "missing_runner")]
    except subprocess.TimeoutExpired:
        return [skipped_row(name, task, cls, "timeout")]
    if p.returncode != 0 or not out.exists():
        return [skipped_row(name, task, cls, "failed", f"rc {p.returncode}" if p.returncode >= 0 else f"signal {-p.returncode}")]
    try:
        rows = json.loads(out.read_text())
        rows = [clean_row(r) for r in (rows if isinstance(rows, list) else [rows])]
        for r in rows:
            if r and run_as != task and r.get("task") == run_as:  # frugal: ISS-332  tokenize/4 work run for `parse`: relabel
                r["task"] = task
                r.pop("semantics", None)
                r.pop("layer", None)
        rows = [stamp(r, name) for r in rows if r]
    except Exception:
        return [skipped_row(name, task, cls, "bad_output")]
    return rows or [skipped_row(name, task, cls, "bad_output")]


def compare(rows, equivs=None):
    """Mismatch records (counts only). Full-stream checks: same class/task/message set must agree. prefix_checks (bounded prefix:
    EQUIV_PREFIX records or EQUIV_PREFIX_BYTES bytes; scope id prefix<EQUIV_PREFIX>) are compared across ALL contestants per class/task, subset rows included; a row without
    the field, or a check without a value, is not compared."""
    out = []
    groups = {}
    for r in rows:
        if r.get("skipped") or not r.get("checks"):
            continue
        # capped rows (a prefix of the stream) are treated like subset rows: totals are not comparable
        sub = bool(r.get("msgs_subset") or r.get("capped_bytes"))
        groups.setdefault((r["class"], r["task"], r["messages"], sub), []).append(r)
    for (cls, task, n, _), rs in groups.items():
        for key in CHECK_KEYS:
            # frugal: ISS-189  rows of one contestant at different group sizes are compared too (equal work)
            vals = {r["contestant"] + (f"@g{r['group']}" if (r.get("group") or 1) > 1 else ""): r["checks"].get(key)
                    for r in rs if r["checks"].get(key) is not None}
            if len(set(vals.values())) > 1:
                out.append({"scope": "full", "class": cls, "task": task, "check": key, "values": vals})
    pg = {}
    for r in rows:
        if r.get("skipped") or not isinstance(r.get("prefix_checks"), dict):
            continue
        if r.get("capped_bytes") and r["capped_bytes"] < EQUIV_PREFIX_BYTES:
            continue  # its stream is shorter than the prefix window, so its prefix counts are not comparable
        pg.setdefault((r["class"], r["task"]), []).append(r)
    for (cls, task), rs in pg.items():
        for key in CHECK_KEYS:
            per = {}
            for r in rs:
                v = r["prefix_checks"].get(key)
                if v is not None:
                    per.setdefault(r["contestant"], set()).add(v)
            if len({v for vs in per.values() for v in vs}) > 1:
                out.append({"scope": f"prefix{EQUIV_PREFIX}", "class": cls, "task": task, "check": key,
                            "values": {c: (min(vs) if len(vs) == 1 else sorted(vs)) for c, vs in per.items()}})
    # frugal: ISS-167  the `records` checksum strings (a mismatch makes the row not comparable)
    return out + _records_glue().compare(rows, EQUIV_PREFIX_BYTES)


DEFAULT_GLOB = "*.hl7"  # files a directory contributes unless --glob says otherwise (shared with the other bench CLIs)
LABEL_OK = re.compile(r"^[A-Za-z0-9._+-]{1,40}$")
SYNTH_DIR = ROOT / "eval" / "benches" / "corpus"
REPRO_DIR = ROOT / "eval" / "benches" / "corpus_repro"  # frugal: ISS-335  library benchmark reproduction classes (eval/benches/gen_repro_corpus.py)
SYNTH_DATA = ROOT / "eval" / "benches" / "data"
SYNTH_DIRS = tuple(d.resolve() for d in (SYNTH_DIR, SYNTH_DATA / "synth", REPRO_DIR, SYNTH_DATA / "synth_stays", SYNTH_DATA / "synth_visits", SYNTH_DATA / "synth_churn"))  # frugal: ISS-491 resolved like the files (a worktree's corpus is a symlink)  # frugal: ISS-297 ISS-498 ISS-518  the synthetic sets (default ledger choice)


def build_groups(a):
    """-> [(label, [files])]. The label is what reports show as the class, so real file names never appear.
    --corpus: files under eval/benches/corpus (the synthetic set) are one class each, named by file; everything else, files
    and directories alike, is ONE stream named `corpus`, read in the order given (directory contents in natural
    order, so part2 precedes part10; directories are searched recursively for names matching --glob (default *.hl7;
    files named explicitly are not filtered) and --no-recursive limits to the top level; dot files and dot directories are skipped). --group LABEL PATH... is optional, for
    when separate classes are wanted."""
    groups, plain = [], []
    for c in a.corpus or []:
        p = Path(c)
        if p.is_file() and (SYNTH_DIR in p.resolve().parents or REPRO_DIR in p.resolve().parents):  # ISS-335: repro-<lib>-<case>
            groups.append((p.stem, [c]))
        else:
            plain.append(c)
    if plain:
        groups.append(("corpus", plain))
    for g in a.group or []:
        groups.append((g[0], g[1:]))
    if not groups:
        sys.exit("error: give at least one --corpus FILE or --group LABEL PATH...")
    out, seen = [], set()
    for label, paths in groups:
        if not LABEL_OK.match(label):
            sys.exit(f"error: bad group label {label!r}: use 1-40 characters from A-Z a-z 0-9 . _ + -")
        if label in seen:
            sys.exit(f"error: duplicate group label {label!r}")
        seen.add(label)
        files = []
        for p in map(Path, paths):
            if p.is_dir():
                it = p.rglob(a.glob) if a.recursive else p.glob(a.glob)
                keep = [f for f in it if f.is_file()
                        and not any(part.startswith(".") for part in f.relative_to(p).parts)]  # skip dot files/dirs
                files += sorted(keep, key=lambda f: [int(t) if t.isdigit() else t for t in re.split(r"(\d+)", str(f))])
            elif p.is_file():
                files.append(p)
            else:
                sys.exit(f"error: path not found: {p}")
        files = [f for f in files if f.stat().st_size > 0]
        if not files:
            sys.exit(f"error: group {label!r} has no non-empty files")
        out.append((label, files))
    return out


def write_list(label, files, tmp):
    """<label>.list in tmp: UTF-8, one resolved path per line, in stream order."""
    lst = Path(tmp) / f"{label}.list"
    lst.write_text("".join(f"{Path(f).resolve()}\n" for f in files), encoding="utf-8")
    return lst


def is_synth(files):
    return all(SYNTH_DIR in Path(f).resolve().parents for f in files)


# frugal: REQ-041
def make_slice(path, cap, dest):
    """Record-aligned slice of one file: its first records (canonical split), joined with the canonical `\\n\\n`
    separator, up to and including the first record that makes the cumulative record bytes >= cap. Written to `dest`
    (deterministic: the same input gives the same bytes). -> dest, or None when that takes every record (nothing to cut:
    use the original file)."""
    recs = load_records(path)
    out, n = [], 0
    for r in recs:
        out.append(r)
        n += len(r)
        if n >= cap:
            break
    if len(out) >= len(recs):
        return None
    Path(dest).write_bytes(("\n\n".join(out) + "\n\n").encode("latin-1"))
    return Path(dest)


# frugal: REQ-041
def prefix_files(files, cap, min_files):
    """The first files in stream order until cumulative file bytes >= cap AND at least `min_files` files; None when that
    takes every file."""
    out, n = [], 0
    for f in files:
        out.append(f)
        n += Path(f).stat().st_size
        if n >= cap and len(out) >= min_files:
            break
    return out if len(out) < len(files) else None


def cap_for(meta, synth, a):
    """Cap in bytes for a capped contestant (--cap-bytes, else its own max_bytes_*, else the global default), else None."""
    if not meta["capped"]:
        return None
    if getattr(a, "cap_bytes", None):
        return a.cap_bytes
    return meta.get("max_bytes_synth" if synth else "max_bytes_real") or (CAP_SYNTH_BYTES if synth else CAP_REAL_BYTES)


_SLICES, _SLICE_LOCK = {}, threading.Lock()


# frugal: REQ-041
def stream_for(a, manifest, name, group, threads, tmp):
    """-> (group, capped_bytes). For a capped contestant the orchestrator, not the runner, makes the stream: a slice file
    of a single synthetic file, or the first files of a real stream (>= `threads` of them). A stream the cap does not
    shorten is returned unchanged with capped_bytes None. Cached per (run dir, class, cap, threads)."""
    meta = contestant_meta(name, manifest)
    label, _, files = group
    one_synth = len(files) == 1 and is_synth(files)
    cap = cap_for(meta, is_synth(files), a)
    if not cap:
        return group, None
    key = (str(tmp), label, cap, 0 if one_synth else threads)
    with _SLICE_LOCK:
        if key not in _SLICES:
            if one_synth:
                sl = make_slice(files[0], cap, Path(tmp) / f"{label}.cap{cap}.hl7")
                sel = [sl] if sl else None
            else:
                sel = prefix_files(files, cap, threads)
            _SLICES[key] = ((label, write_list(f"{label}.cap{cap}.t{threads}", sel, tmp), sel), cap) if sel else (group, None)
        return _SLICES[key]


def effective_workers(nthreads, nfiles, safe=True):
    """workers a group actually uses: min(N, files); 1 for a contestant that is not thread-safe"""
    return min(nthreads, nfiles) if safe else 1


def print_plan(a):
    """--plan: numbers only (no file names, no file contents, nothing written, nothing run)."""
    nthreads = a.threads or os.cpu_count() or 1
    manifest = load_manifest()
    names = a.contestants or [*DEFAULT_PY, *manifest]
    print(f"plan: tasks={','.join(a.task)} threads_requested={nthreads} budget={a.budget:g}s out={a.out or '(not given)'}")
    for label, files in a.groups:
        mb = sum(f.stat().st_size for f in files) / 1e6
        print(f"group {label}: files={len(files)} size={mb:.1f}MB first_index=0 last_index={len(files) - 1}")
        for name in names:
            safe = True if name in PY_CONTESTANTS else bool(manifest.get(name, {}).get("threads_safe", True))
            eff = effective_workers(nthreads, len(files), safe)
            print(f"  {name}: threads={sorted({1, eff})}")
    return 0


# pinned baselines import hl7lite only inside their own child, so only its third-party deps are checked here
PY_IMPORTS = {**{n: ("numpy", "lz4") for n in BASELINES},
              "python-hl7": ("hl7",), "hl7apy": ("hl7apy",), "hl7core-py": ("numpy", "hl7core")}


def hl7core_py_dir(manifest=None):
    """frugal: ISS-484  The python dir staged by the C++ hl7core contestant's build tree (its manifest `cmd`, e.g. build/release):
    <tree>/python, or None when that tree has no staged hl7core package."""
    cmd = (manifest if manifest is not None else load_manifest()).get("hl7core", {}).get("cmd", "")
    exe = Path(cmd.split(" ", 1)[0])  # <tree>/eval/benches/runners/hl7core/hl7core_runner
    if len(exe.parts) < 6:
        return None
    d = ROOT / exe.parents[4] / "python"
    return d if (d / "hl7core").is_dir() else None


def add_hl7core_py_path(find_spec=None, manifest=None, environ=None, path=None):
    """frugal: ISS-484  When hl7core does not import here (.venv without PYTHONPATH), append the build tree's python dir
    (hl7core_py_dir) to sys.path and PYTHONPATH (the children inherit it); an installed or explicitly set hl7core wins.
    -> the dir added, or None."""
    import importlib.util
    environ, path = (os.environ if environ is None else environ), (sys.path if path is None else path)
    if (find_spec or importlib.util.find_spec)("hl7core") is not None:
        return None
    d = hl7core_py_dir(manifest)
    if d is None:
        return None
    path.append(str(d))
    environ["PYTHONPATH"] = os.pathsep.join(p for p in (environ.get("PYTHONPATH"), str(d)) if p)
    return d


def preflight(names, import_module=None):
    """-> [(contestant, 'ErrorClass module')] for requested Python contestants that cannot be imported here (a wrong
    Python environment is the usual cause). Module names only, never message text."""
    import importlib
    imp = import_module or importlib.import_module
    bad = []
    for n in names:
        for mod in PY_IMPORTS.get(n, ()):
            try:
                imp(mod)
            except Exception as e:  # ImportError and anything raised while importing
                bad.append((n, f"{type(e).__name__} {getattr(e, 'name', None) or mod}"))
                break
    return bad


def planned_matrix(a, names, manifest):
    """Every (contestant, task, label, threads) a normal run would execute, in run order."""
    nthreads = a.threads or os.cpu_count() or 1
    out = []
    for name in names:
        safe = True if name in PY_CONTESTANTS else bool(manifest.get(name, {}).get("threads_safe", True))
        for task in a.task:
            for label, files in a.groups:
                eff = effective_workers(nthreads, len(files), safe)
                out += [(name, task, label, th) for th in [1] + ([eff] if eff > 1 else [])]
    return out


def _identity(files):
    return len(files), sum(Path(f).stat().st_size for f in files)


def load_report(path):
    try:
        rows = json.loads(Path(path).read_text())
    except Exception:
        sys.exit("error: --rerun-from: cannot read the report as JSON")
    if not isinstance(rows, list) or not all(isinstance(r, dict) for r in rows):
        sys.exit("error: --rerun-from: report is not a JSON list of rows")
    return rows


def select_rerun(a, old, matrix):
    """-> (targets, kept_rows). Targets: planned combos with no old successful row for the exact combo that are either
    missing (no old row at all, e.g. the run was interrupted) or have an old skipped row whose reason is in
    a.rerun_reasons (exact thread count if the row has one, else any). A combo skipped for another reason is kept.
    Kept rows: old rows minus the skipped rows a target replaces."""
    reasons = set(a.rerun_reasons)
    # frugal: ISS-189  ok rows and skips are keyed by group too: a group-100 timeout is retried although the group-1 row is ok
    ok = {(r.get("contestant"), r.get("task"), r.get("class"), r.get("threads"), r.get("group") or 1)
          for r in old if not r.get("skipped")}
    skips = [r for r in old if r.get("skipped")]
    listed = [r for r in skips if r.get("skip_reason") in reasons]
    labels = {l for l, _ in a.groups}
    tasks = set(a.task)
    names = {m[0] for m in matrix}
    miss = {r.get("class") for r in listed if r.get("contestant") in names and r.get("task") in tasks} - labels
    if miss:
        sys.exit(f"error: the report has {len(miss)} skipped class label(s) with no matching --corpus/--group; "
                 "give the same groups again")
    targets, replaced = [], set()
    for t in matrix:
        todo = [g or 1 for g in call_modes(a, t[0], t[1]) if t + (g or 1,) not in ok]  # groups with no ok row
        if not todo:
            continue
        mine = [r for r in skips if (r.get("contestant"), r.get("task"), r.get("class")) == t[:3]
                and r.get("threads") in (None, t[3])]
        take = [r for r in mine if r.get("skip_reason") in reasons and (r.get("group") or 1) in todo]
        seen = {r.get("group") or 1 for r in mine}
        if not take and all(g in seen for g in todo):  # every missing group is skipped for a reason that is kept
            continue
        targets.append(t)
        # the rerun runs every call mode of the combination, so its old rows (ok or skipped) are replaced as a whole
        replaced.update(id(r) for r in old if (r.get("contestant"), r.get("task"), r.get("class")) == t[:3]
                        and r.get("threads") in (None, t[3]) and (not r.get("skipped") or r in mine))
    return targets, [r for r in old if id(r) not in replaced]


def superseded(row, target, reasons):
    """True if `row` is an old row of `target` (ok or skipped) that a finished rerun of it replaces."""
    # frugal: ISS-189  an ok row of the combination goes too: the rerun re-measures every call mode
    return bool((row.get("contestant"), row.get("task"), row.get("class")) == target[:3]
                and row.get("threads") in (None, target[3]))


def write_report(a, rows):
    """Atomically write the report and its .equiv.json (temp file, fsync, rename), so the files on disk are always
    valid and complete up to the last finished combination."""
    mism = compare(rows)
    pcs = [{"contestant": r["contestant"], "class": r["class"], "task": r["task"], "threads": r.get("threads"),
            "prefix_checks": r["prefix_checks"]} for r in rows if not r.get("skipped") and r.get("prefix_checks")]
    out = Path(a.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    eq_path = out.with_suffix(".equiv.json")
    for path, doc in ((out, rows), (eq_path, {"mismatches": mism, "prefix_checks": pcs})):
        tmp = path.with_name(path.name + ".tmp")
        with open(tmp, "w") as f:
            f.write(json.dumps(doc, indent=1) + "\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    return len(mism), eq_path


def check_identity(a, old, targets):
    """Refuse (unless --force-rerun) when a target label's stream differs from the old rows'; counts only."""
    ident = {l: _identity(f) for l, f in a.groups}
    unknown = False
    for label in sorted({t[2] for t in targets}):
        have = [(r["stream_files"], r["stream_bytes"]) for r in old
                if r.get("class") == label and "stream_files" in r and "stream_bytes" in r]
        if not have:
            unknown = True
        elif any(h != ident[label] for h in have):
            msg = (f"stream identity mismatch for a rerun group: report has {sorted(set(have))[0][0]} files/"
                   f"{sorted(set(have))[0][1]} bytes, given groups have {ident[label][0]} files/{ident[label][1]} bytes")
            if not a.force_rerun:
                sys.exit(f"error: {msg}; pass --force-rerun to run anyway")
            print(f"warning: {msg} (--force-rerun)")
    if unknown:
        print("note: old rows lack stream_files/stream_bytes; the stream identity cannot be verified")


def print_rerun_plan(a, targets, kept):
    print(f"rerun plan: targets={len(targets)} kept_old_rows={len(kept)} reasons={','.join(a.rerun_reasons)} "
          f"out={a.out or '(not given)'}")
    for name, task, label, th in targets:
        print(f"  {name} {task} {label} threads={th}")
    return 0


def _mem_available():
    """frugal: ISS-372  MemAvailable of /proc/meminfo in bytes (0 when unreadable: no reuse)."""
    try:
        for ln in Path("/proc/meminfo").read_text().splitlines():
            if ln.startswith("MemAvailable:"):
                return int(ln.split()[1]) * 1024
    except (OSError, ValueError):
        pass
    return 0


# frugal: ISS-372
def reuse_parsed_for(name, meta, task, nthreads, stream_bytes, avail=None):
    """Parse reuse for one row (SPEC.md "Parse reuse"): the contestant is eligible (`reuse_parsed`), the task parses untimed
    (REUSABLE), its `amp` was measured and stream_bytes x copies x amp <= MemAvailable / 2; copies = workers for the contestants
    whose workers are separate heaps (Python, Node), else 1."""
    amp = meta.get("amp")
    if not meta.get("reuse_parsed") or task not in REUSABLE or not amp:
        return False
    copies = max(1, nthreads) if (name in PY_CONTESTANTS or name.startswith("node-")) else 1
    return stream_bytes * copies * amp <= (_mem_available() if avail is None else avail) / 2


def call_modes(a, name, task):
    """frugal: ISS-189  messages-per-call values to run for one (contestant, task): the --group-size sweep for a GROUPABLE pair;
    else (1, BATCH_GROUP) for a comparable task (--call-modes overrides); else [None] = the task's default call shape."""
    if (name, task) in GROUPABLE and getattr(a, "group_size", None):
        return list(a.group_size)
    if task in BATCH_TASKS:  # group 1 is the default call shape: no per-call value is passed
        return [None if g == 1 else g for g in (getattr(a, "call_modes", None) or DEFAULT_CALL_MODES)]
    return [None]


def run_one(a, manifest, name, task, c, th, tmp):
    """-> new rows (all stamped with threads and the stream identity; capped_bytes when the stream was capped)."""
    t_start = time.perf_counter()
    if name in planned_contestants():  # registered, no runner yet
        rows = [skipped_row(name, task, c[0], "missing_runner", "planned")]
        n, b = _identity(c[2])
        for r in rows:
            r.update(threads=th, stream_files=n, stream_bytes=b)
        print(f"{name} {task} {c[0]} t={th}: skipped (planned)", flush=True)
        return rows
    c, cap = stream_for(a, manifest, name, c, th, tmp)
    rows = []
    reuse = reuse_parsed_for(name, contestant_meta(name, manifest), task, min(th, len(c[2])), _identity(c[2])[1])  # frugal: ISS-372
    # frugal: ISS-166  --group-size sweep: one run per messages-per-call value (only the GROUPABLE pairs); default: one run
    for g in call_modes(a, name, task):
        extra = (g,) if g else ()  # the default call shape is unchanged (no per-call value)
        new = []
        if name in PY_CONTESTANTS and task in OP_TASKS and task not in PY_TASKS.get(name, ()):  # frugal: ISS-332
            new.append(skipped_row(name, task, c[0], "unsupported_op"))
        elif name in PY_CONTESTANTS:
            d, skip = run_child(a, name, task, c, th, tmp, *extra, reuse=reuse)
            new.append(skip if skip else d["row"])
            if not skip:  # frugal: ISS-485  the raw peak stays; the floor and the peak above it are added
                fl = rss_floor(a, c, th, bool(d.get("raw_input")), tmp)
                if fl is not None and d["row"].get("peak_rss_kb") is not None:
                    d["row"]["rss_floor_kb"] = fl
                    d["row"]["rss_above_floor_kb"] = max(0, d["row"]["peak_rss_kb"] - fl)
        else:
            new += run_external(a, name, manifest[name], task, c, th, tmp, *extra, reuse=reuse)
        for r in new:
            if task in REUSABLE and not r.get("skipped"):
                r["reuse_parsed"] = reuse  # frugal: ISS-372
            if r.get("skipped") and (g or task in BATCH_TASKS):
                r.setdefault("group", g or 1)  # frugal: ISS-189  a skipped batched row must not share the per-message ledger key
        rows += new
    n, b = _identity(c[2])
    for r in rows:
        r.setdefault("threads", th)
        r["class"] = c[0]  # a capped slice's list file name must not leak into the class label
        r["stream_files"], r["stream_bytes"] = n, b
        if cap:
            r["capped_bytes"] = cap
        if r.get("skipped"):
            st = "skipped (%s%s)" % (r.get("skip_reason"), ": " + r["skip_detail"] if r.get("skip_detail") else "")
        elif name in PY_CONTESTANTS:
            st = f"{r['msgs_per_s']:.0f} msg/s {r['mb_per_s']:.2f} MB/s n={r['messages']} err={r['errors']}"
        else:
            st = f"{r.get('msgs_per_s', 0):.0f} msg/s"
        gs = f" g={r['group']}" if r.get("group", 1) != 1 and not r.get("skipped") else ""
        print(f"{name} {task} {c[0]} t={th}{gs}: {st}" + progress_suffix(time.perf_counter() - t_start), flush=True)
    return rows


def fmt_total(sec):
    return f"{int(sec // 60)}m {int(sec % 60)}s"


_T0 = [time.perf_counter()]  # start of the current orchestrate() call


# frugal: REQ-041
def progress_suffix(elapsed, now=None):
    """` [elapsed 3.2s, total 1m 5s]`: log lines only, never part of a row. total = time since orchestrate() started."""
    total = (time.perf_counter() if now is None else now) - _T0[0]
    return f" [elapsed {elapsed:.1f}s, total {fmt_total(total)}]"


LEDGER_NAME, PHI_LEDGER_NAME = "ledger.jsonl", "phi_ledger.jsonl"


def results_dir():
    """eval/benches/results, or the directory in HL7BENCH_RESULTS_DIR (tests point it into tmp_path)."""
    return Path(os.environ.get("HL7BENCH_RESULTS_DIR") or ROOT / "eval" / "benches" / "results")


# frugal: DES-023
def default_ledger(groups):  # frugal: ISS-297
    """ledger.jsonl when every file is under one of SYNTH_DIRS (the synthetic sets), else phi_ledger.jsonl."""
    synth = all(any(d in Path(f).resolve().parents for d in SYNTH_DIRS) for _, files in groups for f in files)
    return results_dir() / (LEDGER_NAME if synth else PHI_LEDGER_NAME)


def _git(*cmd):
    try:
        p = subprocess.run(["git", *cmd], capture_output=True, text=True, cwd=str(ROOT), timeout=30)
        return p.stdout.strip() if p.returncode == 0 else None
    except Exception:
        return None


# frugal: REQ-040
def ledger_context(a, mach=None):
    """Per-invocation provenance (run_id, git commit/dirty, host) for ledger rows."""
    import secrets
    from datetime import datetime, timezone
    commit = _git("rev-parse", "HEAD")
    dirty = _git("status", "--porcelain", "--untracked-files=no")
    return {"path": Path(a.ledger), "mach": mach or machine_info(), "commit": commit or "unknown",
            "dirty": True if dirty is None else bool(dirty),
            "run_id": datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + secrets.token_hex(4)}


# frugal: REQ-040
def append_ledger(ctx, rows):
    """Append finished rows (skipped ones too) with provenance. clean_row drops everything but whitelisted fields."""
    import ledger
    from datetime import datetime, timezone
    for r in rows:
        par = r.get("parallel") if isinstance(r, dict) else None
        note = r.get("corpus_note") if isinstance(r, dict) else None  # frugal: ISS-296  a driver's tag (str), not a measured field
        r = clean_row(r)
        if isinstance(note, str) and note:
            r["corpus_note"] = note
        if par and par > 1:
            r["parallel"] = par  # measured while that many runs overlapped: contended timing
        r["machine"] = ctx["mach"]  # one host key per invocation, also for skipped rows and external runners
        r.update(run_id=ctx["run_id"], ts=datetime.now(timezone.utc).isoformat(timespec="seconds"),
                 git_commit=ctx["commit"], git_dirty=ctx["dirty"], harness_version=ledger.HARNESS_VERSION,
                 corpus_id=ledger.corpus_id(r.get("class"), r.get("stream_files"), r.get("stream_bytes")),
                 capped_bytes=r.get("capped_bytes"), warmup_skipped=r.get("warmup_skipped"), source="run",
                 corpus_verified=True)
        ledger.append(ctx["path"], r)


# frugal: ISS-165
def stale_tag(r):
    """A measured row tagged with another semantics than its task's current one (e.g. tree/1 after the tree/2 bump): its work is
    not the current task's, so --resume and the frozen tier run the combination again. Rows without a tag keep the old rule."""
    return not r.get("skipped") and bool(r.get("semantics")) and r["semantics"] != SEMANTICS.get(r.get("task"))


# frugal: REQ-040
def filter_plan(a, plan, groups, ctx, cid_of=None):
    """--resume / --refresh over a planned matrix -> (plan to run, count already current). --refresh NAMES forces those
    contestants' combinations (only them unless --resume also given); --resume drops combinations with a CURRENT
    non-skipped ledger row (of the task's current semantics tag, stale_tag) for (corpus_id, contestant, task, class, threads,
    host), or a skipped one whose reason is not in --rerun-reasons. cid_of(t) = the corpus_id of the stream combination t runs (default: the full class stream)."""
    import ledger
    forced = set(a.refresh or ())
    if not a.resume:
        return [t for t in plan if t[0] in forced], 0
    cur = ledger.cells(ledger.current(ledger.read(ctx["path"])))  # frugal: ISS-189  one representative row per cell
    cid = {label: ledger.corpus_id(label, *_identity(files)) for label, files in groups}
    host = ledger.host({"machine": ctx["mach"]})
    reasons = set(a.rerun_reasons)
    todo = []
    for t in plan:
        r = cur.get(((cid_of(t) if cid_of else cid[t[2]]), t[0], t[1], t[2], t[3], host))
        done = r is not None and not (r.get("skipped") and r.get("skip_reason") in reasons) and not stale_tag(r)
        if t[0] in forced or not done:
            todo.append(t)
    return todo, len(plan) - len(todo)


# frugal: REQ-041
def tier_filter(plan, manifest, ctx, cid_of):
    """Ledger tiers -> (plan to run, count skipped as current). Measured contestants always run; a frozen contestant's
    combination runs only when it has no current non-skipped ledger row of the current semantics tag for its key (the --resume
    key rule)."""
    import ledger
    cur = ledger.cells(ledger.current(ledger.read(ctx["path"])))  # frugal: ISS-189  one representative row per cell
    host = ledger.host({"machine": ctx["mach"]})
    todo = []
    for t in plan:
        if contestant_meta(t[0], manifest)["tier"] == "frozen":
            r = cur.get((cid_of(t), t[0], t[1], t[2], t[3], host))
            if r is not None and not r.get("skipped") and not stale_tag(r):
                continue
        todo.append(t)
    return todo, len(plan) - len(todo)


# frugal: REQ-041
def sequential_core():
    """The core a sequential single-thread row's child is pinned to: the first of this process's allowed cores (the first
    worker slot of run_parallel), derived from os.sched_getaffinity; None where the platform has no affinity call."""
    return min(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else None


def split_phases(plan, manifest):
    """-> (frozen single-thread combinations, the rest), each in plan order. The rest is the measured phase: measured
    contestants and every multi-thread row."""
    par = [t for t in plan if t[3] == 1 and contestant_meta(t[0], manifest)["tier"] == "frozen"]
    return par, [t for t in plan if t not in par]


# frugal: REQ-041
def run_parallel(a, manifest, items, corpus, tmp, workers, on_done):
    """Run `items` up to `workers` at a time in threads of this process (each child is a subprocess), every worker slot
    pinned to its own core (round-robin over os.sched_getaffinity). Results go to on_done(t, rows) in the calling thread
    only, in completion order, so the parent stays the single ledger/report writer."""
    import queue
    from concurrent.futures import ThreadPoolExecutor, as_completed
    cores = sorted(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else [None]
    free = queue.Queue()
    for i in range(workers):
        free.put(cores[i % len(cores)])

    def work(t):
        core = free.get()
        _PIN.core = core
        try:
            return t, run_one(a, manifest, t[0], t[1], corpus[t[2]], t[3], tmp)
        finally:
            _PIN.core = None
            free.put(core)

    with ThreadPoolExecutor(max_workers=workers) as ex:
        for f in as_completed([ex.submit(work, t) for t in items]):
            on_done(*f.result())


# frugal: REQ-032
# frugal: REQ-041
def orchestrate(a, targets=None, old=()):
    import tempfile
    manifest = load_manifest()
    names = a.contestants or [*DEFAULT_PY, *manifest]
    if targets is not None:
        names = [n for n in names if any(t[0] == n for t in targets)]
    if "hl7core-py" in names:
        add_hl7core_py_path()   # frugal: ISS-484
    bad = preflight(names)
    if bad:
        sys.exit("error: cannot import for " + ", ".join(f"{n} ({d})" for n, d in bad)
                 + f". Wrong Python environment? python={sys.executable}. Run with .venv/bin/python "
                   "(pip install -r requirements.txt); for hl7core-* set PYTHONPATH to a build tree's python dir "
                   "(e.g. build/release/python); or pick other contestants with --contestants.")
    plan = targets if targets is not None else planned_matrix(a, names, manifest)
    reasons = set(a.rerun_reasons)
    ctx = ledger_context(a) if a.ledger else None
    _T0[0] = t_start = time.perf_counter()
    rows = list(old)                 # a rerun starts from the original rows; a fresh run from none
    n_mism, eq_path = write_report(a, rows) if a.out else (0, None)   # fail fast on an unwritable path
    appended = 0
    with tempfile.TemporaryDirectory(prefix="hl7bench-") as tmp:
        corpus = {label: (label, write_list(label, files, tmp), files) for label, files in a.groups}
        if targets is None and ctx:
            import ledger

            def cid_of(t):  # corpus_id of the stream this combination runs (the capped slice for a capped contestant)
                g, _ = stream_for(a, manifest, t[0], corpus[t[2]], t[3], tmp)
                return ledger.corpus_id(t[2], *_identity(g[2]))

            skipped_cur = 0
            if a.resume or a.refresh:
                plan, skipped_cur = filter_plan(a, plan, a.groups, ctx, cid_of)
                if a.resume:
                    print(f"resume: {skipped_cur} combinations already current, {len(plan)} to run", flush=True)
            elif not getattr(a, "all", False):
                plan, skipped_cur = tier_filter(plan, manifest, ctx, cid_of)
            nfrozen = sum(contestant_meta(t[0], manifest)["tier"] == "frozen" for t in plan)
            print(f"tier: measured {len(plan) - nfrozen}, frozen {nfrozen} to run, {skipped_cur} skipped (current)",
                  flush=True)

        def record(t, new):
            nonlocal rows, n_mism, eq_path, appended
            rows = [r for r in rows if not superseded(r, t, reasons)] + new
            if a.out:
                n_mism, eq_path = write_report(a, rows)   # one flushed write per (contestant, task, class, threads)
            if ctx:
                append_ledger(ctx, new)
                appended += len(new)

        first, rest = [], plan
        if ctx and targets is None:
            first, rest = split_phases(plan, manifest)
            workers = min(getattr(a, "parallel", None) or 1, len(first))   # overlapped runs contend: opt in only
            if workers < 2:      # nothing to overlap: plan order, sequential, unpinned
                first, rest = [], plan
        if first:
            print(f"parallel phase: {len(first)} frozen single-thread combinations, {workers} at a time, "
                  "each pinned to a core", flush=True)
            def record_contended(t, new):
                for r in new:
                    r["parallel"] = workers
                record(t, new)
            run_parallel(a, manifest, first, corpus, tmp, workers, record_contended)
        core = sequential_core()
        for t in rest:  # single-thread rows pinned as a parallel worker's (SPEC.md); multi-thread rows unpinned
            _PIN.core = core if t[3] == 1 else None
            try:
                record(t, run_one(a, manifest, t[0], t[1], corpus[t[2]], t[3], tmp))
            finally:
                _PIN.core = None
    if a.out:
        print(f"wrote {a.out} ({len(rows)} rows); equivalence mismatches: {n_mism} (see {eq_path.name})")
    if ctx:
        print(f"ledger {ctx['path'].name}: appended {appended} rows for {len(plan)} combinations (run {ctx['run_id']})")
    print(f"wall time: {fmt_total(time.perf_counter() - t_start)}", flush=True)
    return 0


def rerun(a):
    manifest = load_manifest()
    names = a.contestants or [*DEFAULT_PY, *manifest]
    old = load_report(a.rerun_from)
    targets, kept = select_rerun(a, old, planned_matrix(a, names, manifest))
    if a.plan:
        return print_rerun_plan(a, targets, kept)
    if not targets:
        print("rerun: no targets; report rewritten unchanged")
    check_identity(a, old, targets)
    return orchestrate(a, targets, old)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    # default tasks: tokenize, extract. `extract-np`, `full` and `full-rows` run only when named (`full` = the whole-record
    # build: hl7lite (row dicts), hl7core-py (columnar) and the C++ hl7core runner; `full-rows` = row dicts: hl7lite, hl7core-py)
    ap.add_argument("--task", nargs="+", default=["parse", "extract"], choices=["parse", "get", "tree", "validate", "render", "tokenize", "extract", "records", "extract-np", "full", "full-rows", "full-take", "extract-scan", "tokenize-scan"])  # frugal: ISS-332 the operation tasks; tokenize = alias of parse (one release, rows keep tokenize/4)  # frugal: ISS-165 records: Python contestants (ISS-167), C++/Go/Rust/Java runners (ISS-168)
    ap.add_argument("--corpus", nargs="*", help="FILE(s) and/or DIRECTORY(ies) forming one stream, read in order and "
                    "reported as class `corpus` (files under eval/benches/corpus stay one class each, named by file)")
    ap.add_argument("--group", nargs="+", action="append", metavar="LABEL_THEN_PATHS",
                    help="repeatable: LABEL PATH [PATH ...]; PATH is a file or a directory; all of a group's files "
                    "form one class named LABEL (e.g. --group adt /data/adt --group vitals /data/vitals/*.hl7)")
    ap.add_argument("--group-size", dest="group_size", type=int, nargs="+", default=None, metavar="N",
                    help="ISS-166 sweep: messages per call for hl7core-py and C++ hl7core tokenize/extract, one run per "
                    "value (e.g. 1 8 64 512; no value = group 1, per message). Other contestants/tasks ignore it. "
                    "Needs --no-ledger --out (the ledger key now has group, but resume and import are not wired for sweeps yet)")
    ap.add_argument("--glob", default=DEFAULT_GLOB, help="file pattern inside directories (default: %s; case-sensitive; "
                    "use '*' for all files; files named explicitly are always used)" % DEFAULT_GLOB)
    ap.add_argument("--recursive", action=argparse.BooleanOptionalAction, default=True,
                    help="directories are searched recursively for files matching --glob (default); "
                    "--no-recursive reads only the top level")
    ap.add_argument("--out", default=None, help="JSON report path (+ .equiv.json); required with --no-ledger; optional "
                    "when a ledger is used")
    ap.add_argument("--ledger", default=None, metavar="PATH", help="append every finished combination to this JSONL "
                    "ledger (default with no --out: eval/benches/results/ledger.jsonl when every group is under eval/benches/corpus, "
                    "else eval/benches/results/phi_ledger.jsonl; HL7BENCH_RESULTS_DIR overrides the directory). --out "
                    "without --ledger keeps the report-only behaviour")
    ap.add_argument("--no-ledger", dest="no_ledger", action="store_true", help="do not write a ledger (needs --out)")
    ap.add_argument("--resume", action="store_true", help="skip planned combinations that already have a current "
                    "non-skipped ledger row (skipped ones are retried if their reason is in --rerun-reasons)")
    ap.add_argument("--refresh", nargs="+", metavar="CONTESTANT", help="run these contestants' planned combinations "
                    "regardless of existing rows (only them, unless --resume is also given); new rows supersede")
    ap.add_argument("--all", action="store_true", help="with a ledger: run every planned combination, frozen contestants "
                    "included (default: measured contestants, plus frozen ones with no current ledger row)")
    ap.add_argument("--cap-bytes", dest="cap_bytes", type=int, default=None, metavar="N",
                    help="size cap for capped contestants (default %d synthetic, %d real data)" % (CAP_SYNTH_BYTES, CAP_REAL_BYTES))
    ap.add_argument("--min-passes", dest="min_passes", type=int, default=DEFAULT_MIN_PASSES, metavar="N",
                    help="pass rule: stop once passes >= N and >= 2 s timed (default %d; slow contestants always use 1)"
                    % DEFAULT_MIN_PASSES)
    ap.add_argument("--parallel", type=int, default=None, metavar="N",
                    help="with a ledger: frozen single-thread rows run N at a time, each pinned to a core (default "
                    "1 = sequential; N > 1 gives contended timings, rows are flagged `parallel`); measured and "
                    "multi-thread rows then run alone")
    ap.add_argument("--no-warmup", dest="no_warmup", action="store_true", help=argparse.SUPPRESS)
    ap.add_argument("--plan", action="store_true",
                    help="print the run plan (counts, sizes, contestants, threads; no file names) and exit; runs nothing")
    ap.add_argument("--rerun-from", dest="rerun_from", metavar="REPORT.json",
                    help="read this report and run only what it lacks: combinations with no row (e.g. an interrupted "
                    "run) and those skipped for --rerun-reasons (give the same --corpus/--group again); the "
                    "results are appended and --out (may equal REPORT.json) is rewritten after each one; with "
                    "--plan, list the targets")
    ap.add_argument("--rerun-reasons", dest="rerun_reasons", nargs="+", default=["timeout"], choices=SKIP_REASONS,
                    metavar="R", help="skip reasons to rerun (default: timeout; one of %s)" % ", ".join(SKIP_REASONS))
    ap.add_argument("--force-rerun", dest="force_rerun", action="store_true",
                    help="rerun even if the stream's file count/bytes differ from the old report's")
    ap.add_argument("--threads", type=int, default=0, help="parallel level N (default os.cpu_count()); threads=1 always run")
    ap.add_argument("--contestants", nargs="*", help="subset (python: hl7lite hl7lite-0.1.5 hl7lite-0.2.0 python-hl7 hl7apy hl7core-py; plus manifest names)")
    ap.add_argument("--budget", type=float, default=60.0, help="per-run time budget (s); big files are cut to a prefix")
    ap.add_argument("--corpus-list", dest="corpus_list", help=argparse.SUPPRESS)
    ap.add_argument("--label", default="corpus", help=argparse.SUPPRESS)
    ap.add_argument("--call-modes", dest="call_modes", type=int, nargs="+", default=None, metavar="N",
                    help="messages per timed call of the comparable tasks (tokenize, extract, extract-np, records): one row "
                    "per value (default: 1 100 = per message and batched; see eval/benches/SPEC.md 'Call modes')")
    ap.add_argument("--child-group", dest="child_group", type=int, default=None, help=argparse.SUPPRESS)
    ap.add_argument("--reuse-parsed", dest="reuse_parsed", action="store_true", help=argparse.SUPPRESS)  # frugal: ISS-372  child: parse once per row
    ap.add_argument("--floor-raw", dest="floor_raw", action="store_true", help=argparse.SUPPRESS)  # frugal: ISS-485  floor child: bytes records
    ap.add_argument("--child", action="store_true", help=argparse.SUPPRESS)
    ap.add_argument("--contestant", help=argparse.SUPPRESS)
    a = ap.parse_args(argv)
    if a.child:
        a.task, a.corpus = a.task[0], (a.corpus or [None])[0]
        return child_run(a)
    if a.all and (a.resume or a.refresh):
        ap.error("--all excludes --resume/--refresh")
    if (a.parallel is not None and a.parallel < 1) or a.min_passes < 1 or (a.cap_bytes is not None and a.cap_bytes < 1):
        ap.error("--parallel, --min-passes and --cap-bytes must be >= 1")
    if a.group_size is not None and (any(g < 1 for g in a.group_size) or not a.no_ledger or not a.out):
        ap.error("--group-size N [N ...] needs N >= 1 and --no-ledger --out FILE (a sweep writes a report only)")
    if a.call_modes is not None and (any(g < 1 for g in a.call_modes) or len(set(a.call_modes)) != len(a.call_modes)):
        ap.error("--call-modes N [N ...] needs distinct values >= 1")
    if a.no_ledger and a.ledger:
        ap.error("--no-ledger and --ledger are exclusive")
    if not a.out and not a.plan and a.no_ledger:
        ap.error("--out is required with --no-ledger")
    if (a.resume or a.refresh) and (a.no_ledger or (a.out and not a.ledger)):
        ap.error("--resume/--refresh need a ledger (give --ledger, or omit --out)")
    if a.rerun_from and not a.out and not a.plan:
        ap.error("--rerun-from needs --out")
    a.groups = build_groups(a)
    if a.refresh:
        known = set(PY_CONTESTANTS) | set(load_manifest()) | planned_contestants()
        bad = [n for n in a.refresh if n not in known]
        if bad:
            ap.error("--refresh: unknown contestant " + ", ".join(bad))
    if not a.no_ledger and not a.plan and (a.ledger or not a.out):
        a.ledger = a.ledger or str(default_ledger(a.groups))
    else:
        a.ledger = None
    if a.rerun_from:
        return rerun(a)
    return print_plan(a) if a.plan else orchestrate(a)


if __name__ == "__main__":
    sys.exit(main())
