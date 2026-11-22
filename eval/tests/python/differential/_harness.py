"""Differential harness: hl7lite baselines (v0.1.0, v0.1.5, v0.2.0) vs the hl7core binding (ISS-133).

Baselines run in a subprocess (eval/tests/python/differential/_ref_runner.py) with PYTHONPATH set to the checkout that
tools/hl7lite_ref.sh builds. Synthetic messages only. Outputs are compared per message and per field; nothing is
masked: every difference is a register row (docs/HL7LITE_HL7CORE_DIVERGENCES.md) and is pinned by a test.
"""
import json
import subprocess
import sys
from functools import lru_cache
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[4]
VERSIONS = ("0.1.0", "0.1.5", "0.2.0")
EMORY = ROOT / "profiles" / "sites" / "emory.profile.json"
T = "20240102030405-0500"
NS = 1704182645000000000  # T in epoch ns


def _ref_dir(v):
    r = subprocess.run([str(ROOT / "tools/hl7lite_ref.sh"), v], capture_output=True, text=True, cwd=ROOT)
    return Path(r.stdout.strip()) if r.returncode == 0 and r.stdout.strip() else None


@lru_cache(maxsize=None)
def ref_dir(v):
    return _ref_dir(v)


def needs_refs():
    return pytest.mark.skipif(any(ref_dir(v) is None for v in VERSIONS), reason="hl7lite baseline checkouts unavailable")


@lru_cache(maxsize=None)
def _run_ref(v, msgs, stays=False):
    d = ref_dir(v)
    env = {"PYTHONPATH": str(d), "PATH": "/usr/bin:/bin", "HL7LITE_ENGINE": "python"}
    r = subprocess.run([sys.executable, str(Path(__file__).with_name("_ref_runner.py"))], input=json.dumps({"msgs": list(msgs), "stays": stays}),
                       capture_output=True, text=True, env=env, cwd=str(d))
    assert r.returncode == 0, r.stderr[-500:]
    out = json.loads(r.stdout)
    assert out["file"].startswith(str(d)), out["file"]  # the baseline, not the working tree
    return out


def ref(v, *msgs):
    """Baseline v on each message: {"err": exception name} or {"kind", "rows", "pats"} (times as epoch ns)."""
    return _run_ref(v, tuple(msgs))["out"]


def ref_stays(v, *msgs):
    """The baseline's update_patient_info over the messages' patient observations: {"history", "current"} or {"err"}."""
    return _run_ref(v, tuple(msgs), True)["stays"]


@lru_cache(maxsize=1)
def _prof():
    import hl7core as hc
    return hc.load_site(EMORY)


def core(*msgs):
    """hl7core on each message: {"kind", "error", "rows", "p2b", "report"} (rows = bed/adt rows, p2b = patient_to_bed)."""
    import hl7core as hc
    out = []
    for m in msgs:
        s = hc.Session(_prof())
        o = s.add(m)
        res = s.take()
        rows = [dict(r, kind=k) for k, b in res.bed.items() for r in b.to_row_dicts()] + \
            [dict(r, kind="adt") for r in res.adt_events.to_row_dicts()]
        rep = dict(s.report())
        # frugal: ISS-146: the message tables as pseudo report keys (code, hl7_type, truncated) per row
        for t in ("message_unrouted", "message_error"):
            rep[t] = [(r["code"], r["hl7_type"], r["truncated"]) for r in getattr(res, t).to_row_dicts()]
        out.append({"kind": o.kind, "error": o.error, "rows": rows, "p2b": res.patient_to_bed.to_row_dicts(), "report": rep})
    return out


# ------------------------------------------------------------------ synthetic messages
def msh(kind="ORU^R01", cid="C1", ts=T, extra=""):
    return f"MSH|^~\\&|SYNTH|TESTHOSP|RECV|TESTHOSP|{ts}||{kind}|{cid}|P|2.3{extra}"


def pid(p="P1", first="ANN", last="LEE", visit=""):
    return f"PID|1|{p}|{p}||{last}^{first}||19000101|M" + ("|" * 10 + visit if visit else "")


BED = "EUH-4TN-T434"


def adt(event="A01", cid="A1", ts=T, evn=None, p="P1", bed=BED, visit="V1", first="ANN", mid=""):
    return "\n".join([msh(f"ADT^{event}", cid, ts), f"EVN|{event if evn is None else evn}|{ts}",
                      pid(p, first + (f"^{mid}" if mid else ""), "LEE", visit), f"PV1|1|I|{bed}"])


def oru(code="182777000", name="monitoring of patient", obx=("NM|150364^MDC_TEMP^MDC||39.15|Cel||N|||F|||" + T,),
        ts=T, cid="C1", p="P1", bed=BED, obr_extra=None, with_pid=True, with_pv1=True, kind="ORU^R01", obr7=None, obr8=""):
    segs = [msh(kind, cid, ts)]
    if with_pid:
        segs.append(pid(p, "ANN", "LEE"))
    if with_pv1:
        segs.append(f"PV1|1|I|{bed}")
    segs.append(f"OBR|1||OBS1|{code}^{name}^SCT|||{obr7 or ts}|{obr8}||{bed}||||||||||||EUHM")
    for i, x in enumerate(obx, 1):
        segs.append(f"OBX|{i}|{x}")
    return "\n".join(segs)


def vitals(**kw):
    return oru("182777000", "monitoring of patient", **kw)


def alarm(**kw):
    kw.setdefault("obx", ("ST|196616^MDC_EVT_ALARM^MDC||ALARM TEXT||||||F|||" + T,))
    return oru("196616", "MDC_EVT_ALARM", **kw)


def wave(**kw):
    kw.setdefault("obx", ("NA|MDC_ECG_LEAD_I^MDC_ECG_LEAD_I^Local||1^2^3^-4^5||mV||N|||F|||" + T,
                          "NM|MDC_ATTR_TIME_PD_SAMP^MDC_ATTR_TIME_PD_SAMP^MDC||125|ms||N|||F|||" + T))
    kw.setdefault("obr8", "20240102030406-0500")
    return oru("69121", "MDC_OBS_WAVE_CTS", **kw)


# ------------------------------------------------------------------ field-level comparison (raw, nothing normalised)
KIND = {"HL7ADTData": "adt", "HL7VitalsData": "vitals", "HL7AlarmData": "alarm", "HL7WaveformData": "waveform"}
# baseline row key -> hl7core bed/adt row column (the nearest equivalent; DV rows describe why they differ)
# ISS-144: profile -> msg_profile (MSH-21 whole), deployment -> processing_id, msg_type -> service (OBR-4 whole, DV-02),
# UoM -> unit (OBX-6 whole, DV-44); channel_id and nsamp have no hl7core column (DV-16, DV-35)
ROW_MAP = {"msh_time": "msg_time_ns", "profile": "msg_profile", "hl7_type": "hl7_type", "control_id": "control_id",
           "deployment": "processing_id", "hospital": "hospital", "bed_unit": "bed_unit", "bed_id": "bed_id",
           "src": "src", "msg_type": "service", "start_t": "obr_start_ns", "end_t": "obr_end_ns",
           "channel": "channel", "channel_id": "channel_id", "channel_type": "channel_type",
           "obx_start_t": "obx_time_ns", "value_type": "value_type", "UoM": "unit", "ref_range": "ref_range",
           "pd_samp_ms": "sample_period_ms", "nsamp": "nsamp"}
ROW_PATIENT = {"pid": "patient_id", "visit_id": "visit_id", "first_name": "given_name", "last_name": "family_name",
               "middle_initial": "middle_initial"}  # baseline row key -> patient_to_bed (or adt) column
PAT_MAP = {"hospital": "hospital", "bed_unit": "bed_unit", "bed_id": "bed_id", "pid": "patient_id",
           "visit_id": "visit_id", "first_name": "given_name", "last_name": "family_name",
           "middle_initial": "middle_initial", "start_t": "time_ns", "end_t": None}


_END, _PLANNED = {"A03", "A11"}, {"A05", "A14", "A15", "A16", "A25", "A26", "A27", "A38"}


def _event(r):
    """The ADT event (MSH-9 component 2) of a baseline result, else None."""
    t = r["rows"][0].get("hl7_type") if r.get("rows") else None
    return t[1] if isinstance(t, (list, tuple)) and len(t) > 1 else None


# frugal: ISS-476
def collapse(pats, event=None):
    """A baseline's patient observations of ONE message under hl7core's change rule (ISS-476, Q6), as a fresh Session sees them:
    an end (A03, A11) or a planned event has no stay to change; an observation without a bed is no change; a patient seen
    again in the same bed is unchanged. What is left is comparable with hl7core's patient_to_bed rows (one per change)."""
    if event in _END or event in _PLANNED:
        return []
    cur, out = {}, []
    for p in pats:
        bed = (p.get("hospital"), p.get("bed_unit"), p.get("bed_id"))
        if not any(bed) or cur.get(p.get("pid")) == bed:
            continue
        cur[p.get("pid")] = bed
        out.append(p)
    return out


def service_name(service):
    """OBR-4 component 2 of the first repetition (the baselines' msg_type) from the hl7core `service` whole field."""
    parts = (service or "").split("~", 1)[0].split("^")
    return parts[1] if len(parts) > 1 else ""


def diff(r, c):
    """[(field, baseline value, hl7core value)] for one message; a missing side is the string '<absent>'."""
    out = []
    rk = KIND.get(r.get("kind"), "error") if "err" not in r else "error"
    ck = c["kind"] if c["error"] is None else "error"
    if rk != ck:
        out.append(("kind", rk if "err" not in r else "error:" + r["err"], ck if c["error"] is None else "error:" + c["error"]))
    if "err" in r or c["error"] is not None:
        return out
    if len(r["rows"]) != len(c["rows"]):
        out.append(("n_rows", len(r["rows"]), len(c["rows"])))
    p0 = c["p2b"][0] if c["p2b"] else {}
    # core emits rows grouped per kind; align them to the baseline's OBR order by service name. Row pairing needs equal row
    # counts: when they differ (the baseline dedups, DV-17) only the count is a difference here, not the row fields.
    crows = []
    if len(r["rows"]) == len(c["rows"]):
        pool = list(c["rows"])
        for a in r["rows"]:
            j = next((j for j, b in enumerate(pool) if service_name(b.get("service")) == a.get("msg_type")), 0)
            crows.append(pool.pop(j))
    ckinds = sorted({b["kind"] for b in c["rows"]})
    if len(ckinds) > 1:
        out.append(("kinds", rk, "+".join(ckinds)))
    for a, b in zip(r["rows"], crows):
        for k, v in a.items():
            if k in ROW_MAP:
                out.append((k, v, b.get(ROW_MAP[k], "<absent>")))
            elif k in ROW_PATIENT:
                src = b if ROW_PATIENT[k] in b else p0
                out.append((k, v, src.get(ROW_PATIENT[k], "<absent>")))
            elif k == "values":
                out.append((k, v, b.get("samples", b.get("value", "<absent>"))))
            else:
                out.append((k, v, "<unmapped>"))
    pats = collapse(r["pats"] or [], _event(r))
    if len(pats) != len(c["p2b"]):
        out.append(("n_pats", len(pats), len(c["p2b"])))
    for a, b in zip(pats, c["p2b"]):
        for k, v in a.items():
            if PAT_MAP.get(k):
                out.append(("pat." + k, v, b.get(PAT_MAP[k], "<absent>")))
    return [d for d in out if d[1] != d[2] or d[2] in ("<absent>", "<unmapped>")]


# ------------------------------------------------------------------ compact observations (what the DV pins assert)
def _nz(d):
    """Drop zero counts so a pinned report shows only what happened."""
    if isinstance(d, dict):
        return {k: v for k, v in ((k, _nz(v)) for k, v in d.items()) if v not in (0, {}, None)}
    return d


def ref_obs(r, fields):
    """('err', Name) or (kind, rows, pid of each patient observation, first-row fields of `fields`)."""
    if "err" in r:
        return ("err", r["err"])
    row = r["rows"][0] if r["rows"] else {}
    return (KIND[r["kind"]], len(r["rows"]), [p["pid"] for p in r["pats"] or []], {f: row.get(f, "<absent>") for f in fields})


def core_obs(c, fields, rep=()):
    """(kind, error, rows, patient_id of each patient_to_bed row, first-row fields (row, else its first patient_to_bed row), report subset)."""
    row = c["rows"][0] if c["rows"] else {}
    p = c["p2b"][0] if c["p2b"] else {}
    return (c["kind"], c["error"], len(c["rows"]), [p["patient_id"] for p in c["p2b"]],
            {f: row.get(f, p.get(f, "<absent>")) for f in fields}, _nz({k: c["report"][k] for k in rep}))


def observe(msg, rf, cf, rep=()):
    """{backend: observation} for one message: the three baselines and hl7core."""
    out = {v: ref_obs(ref(v, msg)[0], rf) for v in VERSIONS}
    out["core"] = core_obs(core(msg)[0], cf, rep)
    return out


def core_seq(*msgs):
    """hl7core over a message sequence on ONE Session: the patient_to_bed rows as (patient_id, visit_id, bed_id, time_ns)."""
    import hl7core as hc
    s = hc.Session(_prof())
    for m in msgs:
        s.add(m)
    return [(r["patient_id"], r["visit_id"], r["bed_id"], r["time_ns"]) for r in s.take().patient_to_bed.to_row_dicts()]


def ref_py(v, code, *args):
    """Run `code` (python -c) under baseline v; args go to sys.argv[1:]. Returns stdout, or 'ERR:<ExceptionName>' on a raise."""
    d = ref_dir(v)
    env = {"PYTHONPATH": str(d), "PATH": "/usr/bin:/bin", "HL7LITE_ENGINE": "python"}
    wrapped = "import sys\ntry:\n" + "".join("    " + ln + "\n" for ln in code.splitlines()) + \
        "except BaseException as e:\n    print('ERR:' + type(e).__name__)\n"
    r = subprocess.run([sys.executable, "-c", wrapped, *args], capture_output=True, text=True, env=env, cwd=str(d))
    assert r.returncode == 0, r.stderr[-500:]
    return r.stdout.strip()
