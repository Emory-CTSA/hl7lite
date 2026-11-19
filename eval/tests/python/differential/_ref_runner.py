"""Subprocess side of the baseline differential harness (ISS-133): runs under PYTHONPATH=<hl7lite baseline checkout>.

stdin: JSON list of message texts. stdout: JSON list, one per message: {"err": str} or {"kind", "rows", "pats"}.
No hl7core import; only the baseline's own hl7_ds API (the same calls read_hl7_file makes).
"""
import json
import logging
import sys

import hl7lite
from hl7lite.hl7_ds import HierarchicalMessage, hl7_data_factory
from hl7lite.hl7_tokenizer import tokenize_hl7_message


def _clean(v):
    if v is None or isinstance(v, (bool, int, str)):
        return v
    if isinstance(v, float):
        return None if v != v else v
    if isinstance(v, (list, tuple)):
        return [_clean(x) for x in v]
    if isinstance(v, dict):
        return {str(k): _clean(x) for k, x in v.items()}
    return repr(v)


def _one(text):
    try:
        parsed, names = tokenize_hl7_message(text)
        d = hl7_data_factory(HierarchicalMessage(parsed, names))
        rows = d.to_row_dicts(time_as_epoch=True)
        pats = d.get_pid_loc_mapping() if hasattr(d, "get_pid_loc_mapping") else None
        return {"kind": type(d).__name__, "rows": _clean(rows), "pats": _clean(pats)}
    except BaseException as e:  # a baseline crash on a message is the observation
        return {"err": type(e).__name__}


def _stays(outs):
    """The baseline's stay logic over the sequence's patient observations (as read_hl7_file runs it)."""
    import pandas as pd
    from hl7lite.hl7_io import update_patient_info
    pats = [p for o in outs if "err" not in o for p in (o["pats"] or [])]
    try:
        hist, _, cur = update_patient_info(pd.DataFrame(), pd.DataFrame(), pats)
    except BaseException as e:
        return {"err": type(e).__name__}
    keep = ["hospital", "bed_unit", "bed_id", "pid", "visit_id", "start_t", "end_t"]
    return {"history": _clean(hist[keep].to_dict("records")), "current": _clean(cur[keep].to_dict("records"))}


if __name__ == "__main__":
    logging.disable(logging.CRITICAL)
    req = json.load(sys.stdin)
    outs = [_one(m) for m in req["msgs"]]
    res = {"file": hl7lite.__file__, "out": outs}
    if req.get("stays"):
        res["stays"] = _stays(outs)
    json.dump(res, sys.stdout)
