#!/usr/bin/env python
"""Synthetic PHI-free corpus for the R2/R23 benches (ISS-221). Fake ids/names/beds only.

One command (--out required) writes OUT/{vitals,alarm,waveform,adt,mixed}.hl7: 10000 messages per kind file, 50000 in mixed
(waveform 60%, vitals 30%, alarm 5%, adt 5%). Segments end with \\r, records are separated by a blank line (\\n\\n).
Deterministic from --seed. Timestamps carry an explicit UTC offset; numeric tokens have no exponents; waveform tokens
are integers (float32-exact, ISS-206 guard of gen_corpus).

Stay model (ISS-476, owner 2026-11-22: realistic patient-to-bed mapping for the gates): each file runs one ward of the BEDS.
A bed holds one patient for a stay of STAY_OBS observations (drawn per stay); every ORU message (and ADT A08) observes one
occupied bed with its current patient, so a patient stays in a bed for many observations. When a stay is over the bed is due:
with probability P_TRANSFER the patient moves to a free bed (A02, PV1-6 = the old bed), else the patient leaves (A03) and a new
patient is admitted into a free bed (A01, a new MRN). In a file with ADT messages (adt, mixed) the change happens only when
an ADT message comes, so the ORU stream never shows a bed change before its ADT event; an ADT message with nothing due is an
A01 (a free bed and a waiting admission) or an A08 of an occupied bed (no change). Files without ADT apply the change at the
due point. One bed is kept free for transfers and admissions (the ward holds len(BEDS) - 1 patients at most). Message time
runs forward (UTC, 1-30 s apart), shown in a random local offset, so no observation is older than the one before it.

Visit model (--visits; prototype finding F2: the stay sets carry no PID-18 / PV1-19 and no merges): the stay model plus a visit
number per stay (V00000001, ...), the set eval/benches/data/synth_visits/ (same files). Rates are the constants after RATIO;
stays are shorter (VISIT_STAY_OBS) so a file has enough admissions for the rare cases:
- Each message draws where its visit number goes (VISIT_MIX): PID-18 and PV1-19 (70%), PV1-19 only (25%), neither (5%; only on
  an observation, ORU or A08, of an existing stay; other ADT events then carry PV1-19 only). PID-18 and PV1-19 hold the same number.
- An admission opens a new visit; a transfer (A02) keeps it. An admission is the latest discharged patient (same MRN, new visit)
  back in the bed that visit just left (P_READMIT, when that bed is still free), else with P_CONCURRENT a second open visit of a
  patient already in a bed (a patient with two open visits in different beds), else a new patient.
- The unit-only location UNIT_ONLY (a CARTS unit, PV1-3 with no room or bed component) takes a stay at an admission or a transfer
  with probability P_UNIT_ONLY while free (one patient at a time).
- An ADT message is a merge with probability P_MERGE (adt and mixed files), its case uniform over MERGE_CASES: MSH EVN PID MRG
  [PV1], MRG-1 the prior patient id (^^^^MR) in each. A40 patient merge (MRG-1 -> PID-3): `prior` the prior patient is in a bed
  and the survivor is a new MRN; `both` both patients are in beds, the survivor keeps its bed and the prior patient's stays end.
  A41 account merge (MRG-3 prior account -> PID-18, a new number). A42 visit merge (MRG-5 prior visit -> PV1-19): `prior` the
  prior visit is in a bed and the survivor is a new number; `both` a patient's two open visits, the survivor keeps its bed and
  the prior visit's stay ends. A47 patient identifier change (MRG-1 -> PID-3, a new MRN; ADT_A30: no PV1, PID-18 always). A41
  carries PID-18 always. A `both` case the ward cannot show yet (no patient with two open visits) waits and is the first ADT
  message once it can. A stay ended by a merge frees its bed for a waiting admission. Later messages carry the surviving ids.

Churn model (--churn, ISS-518): the displacement worst case of the frozen synth/ set (no stays: each message is a new patient,
MRN by message index, in a random bed, a random name), but message time runs forward per stream (as the stay model), so the
ADT state's stale rule (ISS-511) ignores nothing. The set eval/benches/data/synth_churn/. Not combined with --visits.
"""
import argparse
import datetime as dt
import math
import random
import sys
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from gen_corpus import check_float32_exact  # noqa: E402

SEP = "\n\n"
BEDS = ["EUH-4TN-T434", "EUH-4TN-T435", "EUH-7CCU-C701", "EJCH-3S-IC01", "EUH-5E-E512", "EUH-6W-W618"]
NAMES = ["TESTPATIENT^SYNTHETIC", "DEMO^FAKE", "SAMPLE^PLACEHOLDER"]
BASE = dt.datetime(2030, 1, 1, tzinfo=dt.timezone.utc)
TZS = [(-5, "-0500"), (-4, "-0400")]
VITALS = [("147842^MDC_ECG_HEART_RATE^MDC", "bpm", 40, 180), ("150456^MDC_PRESS_BLD_NONINV_SYS^MDC", "mmHg", 80, 200),
          ("150457^MDC_PRESS_BLD_NONINV_DIA^MDC", "mmHg", 40, 120), ("150316^MDC_PULS_OXIM_SAT_O2^MDC", "%", 80, 100),
          ("151562^MDC_RESP_RATE^MDC", "rpm", 8, 40), ("150364^MDC_TEMP^MDC", "Cel", 35, 40)]
ALARMS = ["196616^MDC_EVT_ALARM^MDC", "196672^MDC_EVT_LO_VAL^MDC", "196688^MDC_EVT_HI_VAL^MDC"]
LEADS = ["MDC_ECG_LEAD_I", "MDC_ECG_LEAD_II", "MDC_ECG_LEAD_III", "MDC_ECG_LEAD_V1", "MDC_PULS_OXIM_PLETH", "MDC_RESP_WAVE"]
RATIO = {"waveform": 60, "vitals": 30, "alarm": 5, "adt": 5}
ADT_EVENTS = ["A01", "A02", "A03", "A08"]   # the churn model's ADT events (uniform)


STAY_OBS = (200, 2000)   # observations per stay (uniform), the stay model of the module doc
P_TRANSFER = 0.3

# The visit model (module doc, --visits)
VISIT_STAY_OBS = (20, 200)   # observations per stay: about ten times the admissions of STAY_OBS, so the rare cases show
VISIT_MIX = {"pid18_pv119": 0.70, "pv119": 0.25, "none": 0.05}   # where a message carries its visit number
P_READMIT = 0.2         # an admission is the latest discharged patient, back in the bed just left
P_CONCURRENT = 0.01     # an admission is a second open visit of a patient already in a bed
P_UNIT_ONLY = 0.05      # a stay goes to the unit-only location (when it is free)
P_MERGE = 0.005         # an ADT message is a merge
MERGE_CASES = [("A40", "prior"), ("A40", "both"), ("A41", ""), ("A42", "prior"), ("A42", "both"), ("A47", "")]   # uniform
UNIT_ONLY = "EUH-ANES-CART^^^EUH"   # PV1-3: point of care and facility, no room or bed (emory pv1_3 rule unit_only)
LOCATIONS = BEDS + [UNIT_ONLY]


class Ward:
    """The stay model (module doc): bed -> patient, observations left per stay, the due beds, the message clock."""

    stay_obs = STAY_OBS

    def __init__(self, rng):
        self.rng = rng
        self.next_mrn = 0
        self.t = BASE
        self.pat = {}    # bed -> (mrn, name)
        self.left = {}   # bed -> observations left in the stay
        self.due = []    # beds whose stay is over, oldest first
        self.waiting = 0   # admissions waiting for their A01 (after an A03)
        for bed in BEDS[:-1]:
            self.admit(bed)

    def admit(self, bed):
        self.next_mrn += 1
        self.pat[bed] = (f"SYN{self.next_mrn:07d}", self.rng.choice(NAMES))
        self.left[bed] = self.rng.randrange(*self.stay_obs)

    def admit_next(self):
        """A new stay in a free bed; its bed."""
        bed = self.rng.choice(self.free())
        self.admit(bed)
        return bed

    def free(self):
        return [b for b in BEDS if b not in self.pat]

    def ts(self):
        """The next message time: UTC forward 1-30 s, as local wall-clock time with an explicit offset."""
        self.t += dt.timedelta(seconds=self.rng.randrange(1, 31))
        h, off = self.rng.choice(TZS)
        return (self.t + dt.timedelta(hours=h)).strftime("%Y%m%d%H%M%S") + off

    def observe(self):
        """An occupied bed for one observation (a due bed keeps its patient until its change)."""
        bed = self.rng.choice(sorted(self.pat))
        if bed not in self.due:
            self.left[bed] -= 1
            if self.left[bed] <= 0:
                self.due.append(bed)
        return bed

    def change(self):
        """The oldest due change, applied: ('A02', new bed, old bed), ('A03', bed, None); or None."""
        if not self.due:
            return None
        bed = self.due.pop(0)
        free = self.free()
        if free and self.rng.random() < P_TRANSFER:
            new = self.rng.choice(free)
            self.pat[new], self.left[new] = self.pat.pop(bed), self.rng.randrange(*self.stay_obs)
            del self.left[bed]
            return "A02", new, bed
        return "A03", bed, None

    def discharge(self, bed):
        del self.pat[bed], self.left[bed]

    def segs(self, tag, i, mtype, bed, t, prior=None):
        mrn, name = self.pat[bed]
        pid = f"PID|1|{mrn}|{mrn}||{name}||19000101|M"
        pv1 = f"PV1|1|I|{bed}" + (f"|||{prior}" if prior else "")
        return [_msh(tag, i, mtype, t), pid, pv1]

    def adt_msg(self, i, t):
        """The ward's oldest due change (A02 or A03), else a waiting admission (A01), else an update of an occupied bed (A08)."""
        ch = self.change()
        prior = None
        if ch:
            ev, bed, prior = ch
        elif self.waiting and self.free():
            ev = "A01"
            self.waiting -= 1
            bed = self.admit_next()
        else:
            ev, bed = "A08", self.observe()
        segs = self.segs("ADT", i, f"ADT^{ev}", bed, t, prior)
        if ev == "A03":
            self.discharge(bed)
            self.waiting += 1
        segs.insert(1, f"EVN|{ev}|{t}")
        return segs


def _msh(tag, i, mtype, t):
    return f"MSH|^~\\&|SYNTH|TESTHOSP|RECV|TESTHOSP|{t}||{mtype}|SYN{tag}{i}|P|2.3"


def _seg(name, fields):
    """A segment from {field number: value}; the fields between are empty, nothing after the last."""
    return name + "|" + "|".join(fields.get(k, "") for k in range(1, max(fields) + 1))


class VisitWard(Ward):
    """The visit model (module doc): the stay model plus a visit number per stay, readmissions, concurrent visits, the
    unit-only location and merges."""

    stay_obs = VISIT_STAY_OBS

    def __init__(self, rng):
        self.pending = []     # merge cases drawn while the ward could not show them, oldest first
        self.visit = {}       # bed -> visit number of its stay
        self.next_visit = 0
        self.last_left = None   # (bed, (mrn, name)) of the latest discharge, until the next admission
        self.stats = Counter()
        super().__init__(rng)

    def new_visit(self):
        self.next_visit += 1
        self.stats["visits"] += 1
        return f"V{self.next_visit:08d}"

    def new_mrn(self):
        self.next_mrn += 1
        return f"SYN{self.next_mrn:07d}"

    def free(self):
        return [b for b in LOCATIONS if b not in self.pat]

    def pick(self):
        """A free location for a stay: the unit-only location with probability P_UNIT_ONLY (when free), else a free bed."""
        free = self.free()
        beds = [b for b in free if b != UNIT_ONLY]
        if UNIT_ONLY in free and (not beds or self.rng.random() < P_UNIT_ONLY):
            self.stats["unit_only_stays"] += 1
            return UNIT_ONLY
        return self.rng.choice(beds)

    def admit(self, bed, who=None):
        """A new stay (a new visit) in bed: a new patient, or `who` (a readmission or a concurrent visit)."""
        if who is None:
            super().admit(bed)
        else:
            self.pat[bed], self.left[bed] = who, self.rng.randrange(*self.stay_obs)
        self.visit[bed] = self.new_visit()

    def admit_next(self):
        """A readmission into the bed the latest discharge left (P_READMIT), a second open visit of a patient in a bed
        (P_CONCURRENT), else a new patient."""
        r = self.rng.random()
        last, self.last_left = self.last_left, None
        if last and last[0] not in self.pat and r < P_READMIT:
            bed, who = last
            self.stats["readmissions"] += 1
            self.stats["unit_only_stays"] += bed == UNIT_ONLY
        else:
            one = sorted({p for p in self.pat.values() if list(self.pat.values()).count(p) == 1})
            bed, who = self.pick(), None
            if one and r >= 1 - P_CONCURRENT:
                who = self.rng.choice(one)
                self.stats["concurrent_visits"] += 1
        self.admit(bed, who)
        return bed

    def discharge(self, bed):
        self.last_left = (bed, self.pat[bed])
        super().discharge(bed)
        del self.visit[bed]

    def end(self, bed):
        """A stay ended by a merge (no A03): its bed is free and a new admission waits."""
        del self.pat[bed], self.left[bed], self.visit[bed]
        if bed in self.due:
            self.due.remove(bed)
        self.waiting += 1

    def change(self):
        """As Ward.change; a transfer keeps the visit number and may go to the unit-only location."""
        if not self.due:
            return None
        bed = self.due.pop(0)
        if self.free() and self.rng.random() < P_TRANSFER:
            new = self.pick()
            self.pat[new], self.visit[new] = self.pat.pop(bed), self.visit.pop(bed)
            self.left[new] = self.rng.randrange(*self.stay_obs)
            del self.left[bed]
            return "A02", new, bed
        return "A03", bed, None

    def ids(self, mtype, force18=False):
        """Where the visit number goes (VISIT_MIX): (in PID-18, in PV1-19). Neither only on an observation (ORU, A08)."""
        r = self.rng.random()
        if force18 or r < VISIT_MIX["pid18_pv119"]:
            return True, True
        if r < VISIT_MIX["pid18_pv119"] + VISIT_MIX["pv119"] or mtype not in ("ORU^R01", "ADT^A08"):
            return False, True
        self.stats["visitless_msgs"] += 1
        return False, False

    def pid(self, mrn, name, visit):
        return _seg("PID", {1: "1", 2: mrn, 3: mrn, 5: name, 7: "19000101", 8: "M", **({18: visit} if visit else {})})

    def segs(self, tag, i, mtype, bed, t, prior=None):
        mrn, name = self.pat[bed]
        in18, in19 = self.ids(mtype)
        v = self.visit[bed]
        pv1 = {1: "1", 2: "I", 3: bed, **({6: prior} if prior else {}), **({19: v} if in19 else {})}
        self.stats["msgs"] += 1
        return [_msh(tag, i, mtype, t), self.pid(mrn, name, v if in18 else None), _seg("PV1", pv1)]

    def by_mrn(self):
        """mrn -> its beds (sorted)."""
        out = {}
        for b in sorted(self.pat):
            out.setdefault(self.pat[b][0], []).append(b)
        return out

    def can(self, ev, case):
        """The ward can show the merge case now: both in beds needs two patients (A40) or a patient with two open visits (A42)."""
        if case != "both":
            return bool(self.pat)
        by = self.by_mrn()
        return len(by) > 1 if ev == "A40" else any(len(b) > 1 for b in by.values())

    def merge(self, i, t, ev, case):
        """One merge case (MERGE_CASES, `can` true) applied to the ward: MSH EVN PID MRG [PV1]; later messages carry the
        surviving ids."""
        beds = sorted(self.pat)
        by_mrn = self.by_mrn()
        mrns = sorted(by_mrn)
        multi = [m for m in mrns if len(by_mrn[m]) > 1]
        if ev in ("A40", "A47"):   # MRG-1 prior patient id -> PID-3
            if case == "both":
                old, new = self.rng.sample(mrns, 2)
                for b in by_mrn[old]:   # the survivor keeps its bed; the prior patient's stays end
                    self.end(b)
                bed = by_mrn[new][0]
            else:
                old, new = self.pat[self.rng.choice(beds)][0], self.new_mrn()
                for b in by_mrn[old]:
                    self.pat[b] = (new, self.pat[b][1])
                bed = by_mrn[old][0]
            mrg = {1: f"{old}^^^^MR"}
        elif ev == "A41":   # MRG-3 prior account -> PID-18
            bed = self.rng.choice(beds)
            old, self.visit[bed] = self.visit[bed], self.new_visit()
            mrg = {1: f"{self.pat[bed][0]}^^^^MR", 3: old}
        else:   # A42: MRG-5 prior visit -> PV1-19
            if case == "both":   # a patient's two open visits: the prior visit's stay ends, the survivor keeps its bed
                b_old, bed = self.rng.sample(by_mrn[self.rng.choice(multi)], 2)
                old = self.visit[b_old]
                self.end(b_old)
            else:
                bed = self.rng.choice(beds)
                old, self.visit[bed] = self.visit[bed], self.new_visit()
            mrg = {1: f"{self.pat[bed][0]}^^^^MR", 5: old}
        self.stats[f"{ev}_{case}" if case else ev] += 1
        self.stats["msgs"] += 1
        mrn, name = self.pat[bed]
        v = self.visit[bed]
        in18, _ = self.ids(f"ADT^{ev}", force18=ev in ("A41", "A47"))   # A47 (ADT_A30) has no PV1
        segs = [_msh("ADT", i, f"ADT^{ev}", t), f"EVN|{ev}|{t}", self.pid(mrn, name, v if in18 else None), _seg("MRG", mrg)]
        if ev != "A47":
            segs.append(_seg("PV1", {1: "1", 2: "I", 3: bed, 19: v}))
        return segs

    def adt_msg(self, i, t):
        """A waiting merge case the ward can show now, else a merge with probability P_MERGE (a case it cannot show yet waits),
        else as Ward.adt_msg."""
        if self.pending and self.can(*self.pending[0]):
            return self.merge(i, t, *self.pending.pop(0))
        if self.pat and self.rng.random() < P_MERGE:
            ev, case = self.rng.choice(MERGE_CASES)
            if self.can(ev, case):
                return self.merge(i, t, ev, case)
            self.pending.append((ev, case))
        return super().adt_msg(i, t)


class ChurnWard(Ward):
    """The churn model (module doc, --churn; ISS-518): no stays. Each message is a new patient (MRN by message index) in a
    random bed, as the frozen synth/ set; its time only increases (Ward.ts), so no message is stale."""

    def observe(self):
        return self.rng.choice(BEDS)

    def change(self):
        return None

    def segs(self, tag, i, mtype, bed, t, prior=None):
        mrn = f"SYN{i % 99999 + 1:07d}"
        pid = f"PID|1|{mrn}|{mrn}||{self.rng.choice(NAMES)}||19000101|M"
        return [_msh(tag, i, mtype, t), pid, f"PV1|1|I|{bed}"]

    def adt_msg(self, i, t):
        ev = ADT_EVENTS[self.rng.randrange(len(ADT_EVENTS))]
        segs = self.segs("ADT", i, f"ADT^{ev}", self.observe(), t)
        segs.insert(1, f"EVN|{ev}|{t}")
        return segs


def _head(ward, i, tag, mtype, has_adt):
    """MSH, PID, PV1 of an ORU message: one observation of the ward; a file without ADT applies a due change here."""
    if not has_adt:
        ch = ward.change()
        if ch and ch[0] == "A03":
            ward.discharge(ch[1])
            ward.admit_next()
    elif not ward.pat:   # every patient left before the next A01 (rare): the admission is seen first in the ORU stream
        ward.waiting -= 1
        ward.admit_next()
    t = ward.ts()
    bed = ward.observe()
    return ward.segs(tag, i, mtype, bed, t), t, bed


def _obr(n, code, t, bed):
    return f"OBR|{n}||OBS{n:04d}|{code}|||{t}|{t}|||{bed}||||||||||||EUHM"


def _num(rng, lo, hi):
    return str(rng.randrange(lo, hi)) if rng.random() < 0.7 else "%.1f" % rng.uniform(lo, hi)


def vitals(rng, i, ward, has_adt):
    segs, t, bed = _head(ward, i, "VIT", "ORU^R01", has_adt)
    segs.append(_obr(1, "182777000^monitoring of patient^SCT", t, bed))
    for k in range(rng.randrange(1, 5)):
        code, uom, lo, hi = rng.choice(VITALS)
        segs.append(f"OBX|{k + 1}|NM|{code}||{_num(rng, lo, hi)}|{uom}||N|||F|||{t}")
    return segs


def alarm(rng, i, ward, has_adt):
    segs, t, bed = _head(ward, i, "ALM", "ORU^R01", has_adt)
    segs.append(_obr(1, "196616^MDC_EVT_ALARM^MDC", t, bed))
    for k in range(rng.randrange(1, 4)):
        segs.append(f"OBX|{k + 1}|ST|{rng.choice(ALARMS)}||SYNTHETIC ALARM {rng.randrange(1, 99)}||||||F|||{t}")
    return segs


def waveform(rng, i, ward, has_adt):
    segs, t, bed = _head(ward, i, "WAV", "ORU^R01", has_adt)
    segs.append(_obr(1, "69121^MDC_OBS_WAVE_CTS^MDC", t, bed))
    nw = rng.randrange(1, 5)
    for k in range(nw):
        lead = LEADS[(i + k) % len(LEADS)]
        n = rng.randrange(125, 501)
        amp, ph = rng.uniform(50, 400), rng.uniform(0, 6.28)
        vals = [int(amp * math.sin(ph + j * 0.05) + rng.gauss(0, 5)) for j in range(n)]
        check_float32_exact(vals)
        segs.append(f"OBX|{k + 1}|NA|{lead}^{lead}^Local||{'^'.join(map(str, vals))}||mV||N|||F|||{t}")
    segs.append(f"OBX|{nw + 1}|NM|0^MDC_ATTR_TIME_PD_SAMP^MDC||{rng.choice([2, 4, 8])}|ms||N|||F|||{t}")  # applies to the preceding NA OBX
    return segs


def adt(rng, i, ward, has_adt):
    return ward.adt_msg(i, ward.ts())


GENS = {"vitals": vitals, "alarm": alarm, "waveform": waveform, "adt": adt}


def gen_file(path, name, seed, count, ward_cls=None):
    """One file of `count` messages; (its size, its ward). ward_cls: Ward (the stay model, default) or VisitWard."""
    rng = random.Random(f"{seed}:{name}")
    ward = (ward_cls or Ward)(rng)   # frugal: ISS-476  the stay model of the module doc, one ward per file
    has_adt = name in ("adt", "mixed")
    kinds = list(RATIO)
    size = 0
    with open(path, "w", newline="", encoding="ascii") as f:
        for n in range(count):
            kind = rng.choices(kinds, weights=[RATIO[k] for k in kinds])[0] if name == "mixed" else name
            msg = ("" if n == 0 else SEP) + "\r".join(GENS[kind](rng, n, ward, has_adt))
            f.write(msg)
            size += len(msg)
    return size, ward


# frugal: ISS-221
def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--out", required=True, help="the set's directory (no default: no run overwrites a set by accident), e.g. "
                    "eval/benches/data/synth_stays or eval/benches/data/synth_visits (--visits)")
    ap.add_argument("--visits", action="store_true", help="the visit model (visit numbers, readmissions, merges)")
    ap.add_argument("--churn", action="store_true", help="the churn model (a new patient per message in a random bed, times "
                    "increasing; the set synth_churn)")
    ap.add_argument("--seed", type=int, default=20260101)
    ap.add_argument("--per-kind", type=int, default=10000)
    ap.add_argument("--mixed", type=int, default=50000)
    a = ap.parse_args()
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    for name, count in [*((k, a.per_kind) for k in GENS), ("mixed", a.mixed)]:
        size, ward = gen_file(out / f"{name}.hl7", name, a.seed, count, VisitWard if a.visits else ChurnWard if a.churn else Ward)
        stats = " ".join(f"{k}={v}" for k, v in sorted(getattr(ward, "stats", {}).items()))
        print(f"{name}: {count} msgs {size / 1e6:.1f} MB {stats}".rstrip())


if __name__ == "__main__":
    main()
