"""Reference patient-to-bed join (docs/HL7CORE_PY.md section 4), for tests and the compat layer only; the binding never
joins. Rule: for each bed observation, the patient of the latest visit_to_bed row on the same bed (hospital, bed_unit,
bed_id, all non-null) with time_ns <= t (t = column `at`); null if none. Ties on equal time_ns: the later row (input order)
wins. Null t, null bed key or null time_ns rows never match. visit_to_bed has no null-patient_id rows (ISS-145, DV-12:
an observation without a pid is not stored), so a message without a pid never blanks an earlier mapping. No expiry (Q36).
ISS-476: visit_to_bed rows are changes; a matched end row (change 2 or 4) means no patient. ISS-516: a matched row is also
dropped when a later row of its stay (visit_id; merge rows join the old key through prior_visit_id) at or before t moves the
stay to another bed or ends it.
"""
from __future__ import annotations

import numpy as np

from hl7core.session import INT64_MIN, Records

BED_KEYS = ("hospital", "bed_unit", "bed_id")
# ISS-144: patient_id_raw, patient_name added
PATIENT_COLUMNS = ("patient_id", "patient_id_raw", "visit_id", "visit_id_pid18", "visit_id_pv119", "patient_name",
                   "given_name", "family_name", "middle_initial", "patient_class")


def _cols(x) -> dict:
    return x.to_columns(time="ns") if isinstance(x, Records) else dict(x)


def _codes(cols: dict, n: int, table: dict) -> np.ndarray:
    """Bed key -> int code (-1 when any key part is null); `table` is shared by both sides."""
    parts = [cols[k] for k in BED_KEYS]
    out = np.full(n, -1, dtype=np.int64)
    for i in range(n):
        key = (parts[0][i], parts[1][i], parts[2][i])
        if None in key:
            continue
        out[i] = table.setdefault(key, len(table))
    return out


def _stay_keys(p: dict, m: int) -> list:
    """Stay key per row: the visit_id, else "p:" + patient_id; a merge row that names prior_visit_id (or, with no visit, a
    prior_patient_id) joins the old key to the new one, so the stay keeps one key across merges."""
    def key(v, pid):
        return v if v is not None else (None if pid is None else "p:" + pid)

    vid, pid = p.get("visit_id"), p["patient_id"]
    if vid is None:
        vid = [None] * m
    pv, pp = p.get("prior_visit_id"), p.get("prior_patient_id")
    parent: dict = {}

    def find(k):
        while parent.get(k, k) != k:
            parent[k] = parent.get(parent[k], parent[k])
            k = parent[k]
        return k

    keys = [key(vid[i], pid[i]) for i in range(m)]
    for i in range(m):
        if int(p["change"][i]) != 3 or keys[i] is None:
            continue
        old = pv[i] if pv is not None and pv[i] is not None else \
            (None if pp is None or pp[i] is None or vid[i] is not None else "p:" + pp[i])
        if old is not None and find(old) != find(keys[i]):
            parent[find(old)] = find(keys[i])
    return [None if k is None else find(k) for k in keys]


# frugal: ISS-516
def _close_times(p: dict, pc, pt, cand) -> np.ndarray:
    """Per visit_to_bed row: the time_ns of the first later row (time, then input order) of the same stay that ends it (change
    2, 4) or places it on another bed; INT64 max when none. Only rows with a bed key and a time count."""
    m = len(pt)
    out = np.full(m, np.iinfo(np.int64).max, dtype=np.int64)
    chg = np.asarray(p["change"])
    sk = _stay_keys(p, m)
    groups: dict = {}
    for i in sorted(cand.tolist(), key=lambda i: (pt[i], i)):
        if sk[i] is not None:
            groups.setdefault(sk[i], []).append(i)
    for rows in groups.values():
        for a, i in enumerate(rows):
            for j in rows[a + 1:]:
                if chg[j] in (2, 4) or pc[j] != pc[i]:
                    out[i] = pt[j]
                    break
    return out


# frugal: ISS-132
def assign_patients(bed_batch, visit_to_bed, *, at: str = "obr_start_ns") -> dict:
    """bed_batch, visit_to_bed: Records or dict of columns (to_columns(time="ns")). Returns a new dict of columns =
    the bed columns + PATIENT_COLUMNS (object arrays, None where unmatched) + `visit_to_bed_row` (int64, -1 none).
    Inputs are unchanged. O((n + m) log m)."""
    b, p = _cols(bed_batch), _cols(visit_to_bed)
    t = np.asarray(b[at], dtype=np.int64)
    n, m = len(t), len(p["time_ns"])
    pt = np.asarray(p["time_ns"], dtype=np.int64)
    table: dict = {}
    pc = _codes(p, m, table)
    bc = _codes(b, n, table)

    cand = np.nonzero((pc >= 0) & (pt != INT64_MIN))[0]
    order = np.lexsort((cand, pt[cand], pc[cand]))  # by key, time, then input order
    sp = cand[order]
    sk, st = pc[sp], pt[sp]

    match = np.full(n, -1, dtype=np.int64)
    want = (bc >= 0) & (t != INT64_MIN)
    for code in np.unique(bc[want]):
        lo, hi = np.searchsorted(sk, code, "left"), np.searchsorted(sk, code, "right")
        if lo == hi:
            continue
        rows = np.nonzero(want & (bc == code))[0]
        j = np.searchsorted(st[lo:hi], t[rows], side="right") - 1
        ok = j >= 0
        match[rows[ok]] = sp[lo + j[ok]]

    # frugal: ISS-476  the rows are changes: a matched end row (change 2 or 4) means the bed has no patient
    if "change" in p:
        ended = match >= 0
        ended[ended] = np.isin(np.asarray(p["change"])[match[ended]], (2, 4))
        match[ended] = -1
        # frugal: ISS-516  a matched row is current only until a later row of its stay moves it or ends it
        closed = _close_times(p, pc, pt, cand)
        live = match >= 0
        live[live] = closed[match[live]] > t[live]
        match[~live] = -1
    out = dict(b)
    hit = match >= 0
    for c in PATIENT_COLUMNS:
        a = np.full(n, None, dtype=object)
        if c in p:
            a[hit] = np.asarray(p[c], dtype=object)[match[hit]]
        out[c] = a
    out["visit_to_bed_row"] = match
    return out
