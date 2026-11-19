"""Whole-app parity (ISS-140, REQ-068): read file -> rows -> stays -> parquet, hl7core binding (eval/tests/python/hl7core_py/compat.py)
versus the hl7lite baselines (v0.1.0, v0.1.5, v0.2.0 read_hl7_file, via tools/hl7lite_ref.sh).

Each file is summarised per side; every difference is classified to a register row (DV id) and the set of
(DV, aspect) per baseline is pinned, so a new difference fails the test and nothing is masked.
Replaces the deleted eval/tests/python/differential/test_engine_parity_app.py (Group C bridge, B4).
"""
import json
import logging
from collections import Counter

import pytest

import tests.python.differential._harness as H

FILES = sorted((H.ROOT / "eval/tests/python/fixtures").glob("*.hl7")) + sorted((H.ROOT / "eval/benches/corpus").glob("*.hl7"))
MAX_MSGS = 40
pytestmark = H.needs_refs()

# runs under the baseline checkout (H.ref_py): read_hl7_file in a temp dir, prints the summary as JSON
_BASELINE = """
import json, logging, os, shutil, tempfile
import pandas as pd
logging.disable(logging.CRITICAL)
from hl7lite.hl7_io import read_hl7_file
d = tempfile.mkdtemp(); os.mkdir(d + "/hl7"); f = d + "/hl7/part-7.hl7"; shutil.copy(sys.argv[1], f)
h, c = d + "/h.parquet", d + "/c.parquet"
rows, pats = read_hl7_file(f, h, c)
def ns(v):
    return None if v is None or pd.isna(v) else int(pd.Timestamp(v).value)
hist = pd.read_parquet(h, engine="fastparquet")
print(json.dumps({"rows": [[r["bed_id"], r["pid"], ns(r["start_t"])] for r in rows],
                  "n_pats": len(pats),
                  "stays": [[s.bed_id, s.pid, s.visit_id, ns(s.start_t)] for s in hist.itertuples()]}))
"""


def _messages(path):
    text = path.read_text().replace("\r\n", "\n").replace("\r", "\n")
    return [m for m in text.split("\n\n") if m.strip()][:MAX_MSGS]


def _write(path, tmp):
    f = tmp / "in" / "part-7.hl7"
    f.parent.mkdir(parents=True)
    f.write_text("\n\n".join(_messages(path)) + "\n\n")
    return f


def _core_app(f, tmp):
    from tests.python.hl7core_py import compat
    import pandas as pd
    compat.set_profile(H.EMORY)
    h, c = tmp / "h.parquet", tmp / "c.parquet"
    logging.disable(logging.CRITICAL)
    try:
        rows, pats = compat.read_hl7_file(str(f), str(h), str(c))
    finally:
        logging.disable(logging.NOTSET)
    hist = pd.read_parquet(h, engine="fastparquet")
    ns = lambda v: None if v is None or pd.isna(v) else int(v)  # noqa: E731
    return {"rows": [[r["bed_id"], r["pid"], ns(r["start_t"])] for r in rows], "n_pats": len(pats),
            "stays": [[s.bed_id, s.pid, s.visit_id, ns(s.start_t)] for s in hist.itertuples()]}


def _aspects(ref, got):
    """[(aspect, baseline, hl7core)] of a whole-app difference."""
    out = []
    if len(ref["rows"]) != len(got["rows"]):
        out.append(("n_rows", len(ref["rows"]), len(got["rows"])))
    if ref["n_pats"] != got["n_pats"]:
        out.append(("n_pats", ref["n_pats"], got["n_pats"]))
    named = [s for s in ref["stays"] if s[1]]
    if len(named) != len(ref["stays"]):
        out.append(("empty_pid_stays", None, None))  # baseline stays for the empty OBX-derived observation
    if Counter(map(tuple, named)) != Counter(map(tuple, got["stays"])):
        out.append(("stays", named, got["stays"]))
    elif [r[1] for r in ref["rows"]] != [r[1] for r in got["rows"]] and len(ref["rows"]) == len(got["rows"]):
        out.append(("row_pid", None, None))
    return out


def _dv(aspect, a, b):
    """Register row (docs/HL7LITE_HL7CORE_DIVERGENCES.md) that explains a whole-app difference, or None."""
    if aspect == "n_rows":
        return "DV-17"  # baseline dedups/collapses rows; hl7core emits one per observation (see test_baseline_dv)
    if aspect in ("n_pats", "empty_pid_stays"):
        return "DV-36"
    if aspect == "stays":
        ref_c, got_c = Counter(map(tuple, a)), Counter(map(tuple, b))
        if not (ref_c - got_c) and all(s[0] == "" for s in (got_c - ref_c).elements()):
            return "DV-38"  # baseline rejects an unparseable PV1-3; hl7core keeps a null-bed patient_to_bed row
    return None


# whole file aborted by the baseline: exception -> register row (DV-08 file crash on a rejected message)
_ABORT = {"ValueError": "DV-08", "KeyError": "DV-01", "AttributeError": "DV-02"}
# v0.1.5/v0.2.0 abort records_edge.hl7: a message without PID/PV1 (DV-23) raises in HierarchicalMessage, outside the try
_COMMON = {("DV-17", "n_rows"), ("DV-36", "empty_pid_stays"), ("DV-36", "n_pats"), ("DV-38", "stays"),
           ("DV-08", "file_aborted:ValueError")}

# What each baseline differs on across the files: new entries mean a new difference (add a DV row, then pin it here).
PINNED = {"0.1.5": _COMMON, "0.2.0": _COMMON,
          # v0.1.0 aborts every file on some message (every fixture/corpus file holds one it rejects)
          "0.1.0": {("DV-08", "file_aborted:ValueError"), ("DV-01", "file_aborted:KeyError"),
                    ("DV-02", "file_aborted:AttributeError")}}


def _sweep(v, tmp_path_factory):
    seen, unclassified = set(), []
    for i, path in enumerate(FILES):
        tmp = tmp_path_factory.mktemp(f"app{i}")
        f = _write(path, tmp)
        raw = H.ref_py(v, _BASELINE, str(f))
        ref = {"err": raw} if raw.startswith("ERR:") else json.loads(raw)
        got = _core_app(f, tmp)
        if "err" in ref:
            seen.add((_ABORT[ref["err"][4:]], "file_aborted:" + ref["err"][4:]))  # hl7core drops the message, keeps the file
            continue
        for aspect, a, b in _aspects(ref, got):
            dv = _dv(aspect, a, b)
            (seen.add((dv, aspect)) if dv else unclassified.append((path.name, aspect, a, b)))
    return seen, unclassified


# frugal: verifies REQ-068
@pytest.mark.slow
@pytest.mark.parametrize("v", H.VERSIONS)
def test_app_parity_every_difference_is_a_register_row(v, tmp_path_factory):
    seen, unclassified = _sweep(v, tmp_path_factory)
    assert not unclassified, unclassified[:3]
    assert seen == PINNED.get(v, set()), seen
