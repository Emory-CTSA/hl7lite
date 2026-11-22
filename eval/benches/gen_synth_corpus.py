#!/usr/bin/env python
"""Synthetic PHI-free corpus for the R2/R23 benches (ISS-221). Fake ids/names/beds only.

One command writes eval/benches/data/synth/{vitals,alarm,waveform,adt,mixed}.hl7: 10000 messages per kind file, 50000 in mixed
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
"""
import argparse
import datetime as dt
import math
import random
import sys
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


STAY_OBS = (200, 2000)   # observations per stay (uniform), the stay model of the module doc
P_TRANSFER = 0.3


class Ward:
    """The stay model (module doc): bed -> patient, observations left per stay, the due beds, the message clock."""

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
        self.left[bed] = self.rng.randrange(*STAY_OBS)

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
            self.pat[new], self.left[new] = self.pat.pop(bed), self.rng.randrange(*STAY_OBS)
            del self.left[bed]
            return "A02", new, bed
        return "A03", bed, None

    def discharge(self, bed):
        del self.pat[bed], self.left[bed]

    def segs(self, tag, i, mtype, bed, t, prior=None):
        mrn, name = self.pat[bed]
        msh = f"MSH|^~\\&|SYNTH|TESTHOSP|RECV|TESTHOSP|{t}||{mtype}|SYN{tag}{i}|P|2.3"
        pid = f"PID|1|{mrn}|{mrn}||{name}||19000101|M"
        pv1 = f"PV1|1|I|{bed}" + (f"|||{prior}" if prior else "")
        return [msh, pid, pv1]


def _head(ward, i, tag, mtype, has_adt):
    """MSH, PID, PV1 of an ORU message: one observation of the ward; a file without ADT applies a due change here."""
    if not has_adt:
        ch = ward.change()
        if ch and ch[0] == "A03":
            ward.discharge(ch[1])
            ward.admit(ward.rng.choice(ward.free()))
    elif not ward.pat:   # every patient left before the next A01 (rare): the admission is seen first in the ORU stream
        ward.waiting -= 1
        ward.admit(ward.rng.choice(ward.free()))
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
    """The ward's oldest due change (A02 or A03), else a waiting admission (A01), else an update of an occupied bed (A08)."""
    t = ward.ts()
    ch = ward.change()
    prior = None
    if ch:
        ev, bed, prior = ch
    elif ward.waiting and ward.free():
        ev, bed = "A01", rng.choice(ward.free())
        ward.waiting -= 1
        ward.admit(bed)
    else:
        ev, bed = "A08", ward.observe()
    segs = ward.segs("ADT", i, f"ADT^{ev}", bed, t, prior)
    if ev == "A03":
        ward.discharge(bed)
        ward.waiting += 1
    segs.insert(1, f"EVN|{ev}|{t}")
    return segs


GENS = {"vitals": vitals, "alarm": alarm, "waveform": waveform, "adt": adt}


def gen_file(path, name, seed, count):
    rng = random.Random(f"{seed}:{name}")
    ward = Ward(rng)   # frugal: ISS-476  the stay model of the module doc, one ward per file
    has_adt = name in ("adt", "mixed")
    kinds = list(RATIO)
    size = 0
    with open(path, "w", newline="", encoding="ascii") as f:
        for n in range(count):
            kind = rng.choices(kinds, weights=[RATIO[k] for k in kinds])[0] if name == "mixed" else name
            msg = ("" if n == 0 else SEP) + "\r".join(GENS[kind](rng, n, ward, has_adt))
            f.write(msg)
            size += len(msg)
    return size


# frugal: ISS-221
def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--out", default=str(Path(__file__).parent / "data" / "synth"))
    ap.add_argument("--seed", type=int, default=20260101)
    ap.add_argument("--per-kind", type=int, default=10000)
    ap.add_argument("--mixed", type=int, default=50000)
    a = ap.parse_args()
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    for name, count in [*((k, a.per_kind) for k in GENS), ("mixed", a.mixed)]:
        size = gen_file(out / f"{name}.hl7", name, a.seed, count)
        print(f"{name}: {count} msgs {size / 1e6:.1f} MB")


if __name__ == "__main__":
    main()
