#!/usr/bin/env python
"""Synthetic PHI-free corpus for the R2/R23 benches (ISS-221). Fake ids/names/beds only.

One command writes eval/benches/data/synth/{vitals,alarm,waveform,adt,mixed}.hl7: 10000 messages per kind file, 50000 in mixed
(waveform 60%, vitals 30%, alarm 5%, adt 5%). Segments end with \\r, records are separated by a blank line (\\n\\n).
Deterministic from --seed. Timestamps carry an explicit UTC offset; numeric tokens have no exponents; waveform tokens
are integers (float32-exact, ISS-206 guard of gen_corpus).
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
SPAN = 86400 * 365
TZS = [(-5, "-0500"), (-4, "-0400")]
VITALS = [("147842^MDC_ECG_HEART_RATE^MDC", "bpm", 40, 180), ("150456^MDC_PRESS_BLD_NONINV_SYS^MDC", "mmHg", 80, 200),
          ("150457^MDC_PRESS_BLD_NONINV_DIA^MDC", "mmHg", 40, 120), ("150316^MDC_PULS_OXIM_SAT_O2^MDC", "%", 80, 100),
          ("151562^MDC_RESP_RATE^MDC", "rpm", 8, 40), ("150364^MDC_TEMP^MDC", "Cel", 35, 40)]
ALARMS = ["196616^MDC_EVT_ALARM^MDC", "196672^MDC_EVT_LO_VAL^MDC", "196688^MDC_EVT_HI_VAL^MDC"]
LEADS = ["MDC_ECG_LEAD_I", "MDC_ECG_LEAD_II", "MDC_ECG_LEAD_III", "MDC_ECG_LEAD_V1", "MDC_PULS_OXIM_PLETH", "MDC_RESP_WAVE"]
ADT_EVENTS = ["A01", "A02", "A03", "A08"]
RATIO = {"waveform": 60, "vitals": 30, "alarm": 5, "adt": 5}


def _ts(rng):
    """Local wall-clock time with an explicit offset: YYYYMMDDHHMMSS-0500."""
    h, off = rng.choice(TZS)
    t = BASE + dt.timedelta(seconds=rng.randrange(SPAN), hours=h)
    return t.strftime("%Y%m%d%H%M%S") + off


def _head(rng, i, tag, mtype):
    t = _ts(rng)
    mrn = f"SYN{i % 99999 + 1:07d}"
    bed = rng.choice(BEDS)
    msh = f"MSH|^~\\&|SYNTH|TESTHOSP|RECV|TESTHOSP|{t}||{mtype}|SYN{tag}{i}|P|2.3"
    pid = f"PID|1|{mrn}|{mrn}||{rng.choice(NAMES)}||19000101|M"
    pv1 = f"PV1|1|I|{bed}"
    return [msh, pid, pv1], t, bed


def _obr(n, code, t, bed):
    return f"OBR|{n}||OBS{n:04d}|{code}|||{t}|{t}|||{bed}||||||||||||EUHM"


def _num(rng, lo, hi):
    return str(rng.randrange(lo, hi)) if rng.random() < 0.7 else "%.1f" % rng.uniform(lo, hi)


def vitals(rng, i):
    segs, t, bed = _head(rng, i, "VIT", "ORU^R01")
    segs.append(_obr(1, "182777000^monitoring of patient^SCT", t, bed))
    for k in range(rng.randrange(1, 5)):
        code, uom, lo, hi = rng.choice(VITALS)
        segs.append(f"OBX|{k + 1}|NM|{code}||{_num(rng, lo, hi)}|{uom}||N|||F|||{t}")
    return segs


def alarm(rng, i):
    segs, t, bed = _head(rng, i, "ALM", "ORU^R01")
    segs.append(_obr(1, "196616^MDC_EVT_ALARM^MDC", t, bed))
    for k in range(rng.randrange(1, 4)):
        segs.append(f"OBX|{k + 1}|ST|{rng.choice(ALARMS)}||SYNTHETIC ALARM {rng.randrange(1, 99)}||||||F|||{t}")
    return segs


def waveform(rng, i):
    segs, t, bed = _head(rng, i, "WAV", "ORU^R01")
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


def adt(rng, i):
    ev = ADT_EVENTS[rng.randrange(len(ADT_EVENTS))]
    segs, t, _ = _head(rng, i, "ADT", f"ADT^{ev}")
    segs.insert(1, f"EVN|{ev}|{t}")
    return segs


GENS = {"vitals": vitals, "alarm": alarm, "waveform": waveform, "adt": adt}


def gen_file(path, name, seed, count):
    rng = random.Random(f"{seed}:{name}")
    kinds = list(RATIO)
    size = 0
    with open(path, "w", newline="", encoding="ascii") as f:
        for n in range(count):
            kind = rng.choices(kinds, weights=[RATIO[k] for k in kinds])[0] if name == "mixed" else name
            msg = ("" if n == 0 else SEP) + "\r".join(GENS[kind](rng, n))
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
