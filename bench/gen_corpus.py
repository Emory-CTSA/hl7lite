#!/usr/bin/env python
"""Seeded synthetic HL7 v2 corpus generator for hl7bench (ISS-004). Fake identifiers only; no PHI.

Files (bench/corpus/): adt, vitals, alarm, waveform, lab, mixed (.hl7). Segments end with \\r (none after the last
segment of a record); records are separated by a blank line: \\n\\n (adt, alarm, lab), \\r\\n\\r\\n (vitals,
waveform) or alternating (mixed).
"""
import argparse
import math
import random
from pathlib import Path

LF, CRLF = "\n\n", "\r\n\r\n"
BED = "EUH-4TN-T434"
MSH_SEP = "MSH|^~\\&|"
ESC = ["\\F\\", "\\S\\", "\\T\\", "\\R\\", "\\E\\", "\\.br\\", "\\X0D\\"]
WORDS = ["SYNTHETIC", "TEST", "SAMPLE", "FAKE", "DEMO", "PLACEHOLDER", "NOTE"]


def _ts(rng, off=0):
    s = rng.randrange(0, 86400 * 365) + off
    return "2000%02d%02d%02d%02d%02d-0500" % (1 + s // (86400 * 31) % 12, 1 + s // 86400 % 28, s // 3600 % 24, s // 60 % 60, s % 60)


def _text(rng, n=4, esc=True):
    out = []
    for _ in range(n):
        out.append(rng.choice(WORDS))
        if esc and rng.random() < 0.15:
            out.append(rng.choice(ESC))
    return " ".join(out)


def _head(rng, i, kind, mtype):
    t = _ts(rng)
    msh = f"{MSH_SEP}SYNTH|TESTHOSP|RECV|TESTHOSP|{t}||{mtype}|SYN{kind.upper()}{i}|P|2.3"
    if rng.random() < 0.5:
        msh += "|||NE|NE"
    pid = f"PID|1|MRN{i % 9999999 + 1:07d}|MRN{i % 9999999 + 1:07d}||TESTPATIENT^SYNTHETIC||19000101|M"
    if rng.random() < 0.3:
        pid += "||||||||||||||" + _text(rng, 2)
    pv1 = f"PV1|1|I|{BED}"
    if rng.random() < 0.3:
        pv1 += "|||||||||||||||" + f"VN{i:08d}"
    return [msh, pid, pv1], t


def _obr(n, code, t):
    return f"OBR|{n}||OBS{n:04d}|{code}|||{t}|{t}|||{BED}||||||||||||EUHM"


def adt(rng, i):
    segs, t = _head(rng, i, "adt", "ADT^A01")
    segs.insert(1, f"EVN|A01|{t}")
    segs.append("PV2|||" + _text(rng, 10))
    for k in range(rng.randrange(2, 7)):
        segs.append(f"DG1|{k + 1}||Z{k:02d}^{_text(rng, 6)}|{_text(rng, 4)}")
    for k in range(rng.randrange(1, 4)):
        segs.append(f"NK1|{k + 1}|FAKE^NEXT||{_text(rng, 4)}|||||{_text(rng, 4)}")
    for k in range(rng.randrange(1, 5)):
        segs.append(f"AL1|{k + 1}||ALG{k}^{_text(rng, 1)}")
    if rng.random() < 0.5:
        segs.append(f"IN1|1|PLAN{i % 50}|INS|{_text(rng, 8)}||||||||||||TESTPATIENT^SYNTHETIC")
    segs.append(f"ZPD|1|{_text(rng, 8)}||" + f"Z{i}")
    segs.append("ZPV|1||" + _text(rng, 12))
    return segs


VITALS = [("147842^MDC_ECG_HEART_RATE^MDC", "bpm", 40, 180), ("150456^MDC_PRESS_BLD_NONINV_SYS^MDC", "mmHg", 80, 200),
          ("150457^MDC_PRESS_BLD_NONINV_DIA^MDC", "mmHg", 40, 120), ("150316^MDC_PULS_OXIM_SAT_O2^MDC", "%", 80, 100),
          ("151562^MDC_RESP_RATE^MDC", "rpm", 8, 40), ("150364^MDC_TEMP^MDC", "Cel", 35, 40)]


def vitals(rng, i):
    segs, t = _head(rng, i, "vit", "ORU^R01")
    segs.append(_obr(1, "182777000^monitoring of patient^SCT", t))
    for k in range(rng.randrange(50, 160)):
        code, uom, lo, hi = rng.choice(VITALS)
        val = "" if rng.random() < 0.0005 else (str(rng.randrange(lo, hi)) if rng.random() < 0.7 else "%.2f" % rng.uniform(lo, hi))
        segs.append(f"OBX|{k + 1}|NM|{code}||{val}|{uom}||N|||F|||{_ts(rng)}")
        if k % 40 == 39:
            segs.append("NTE|1||" + _text(rng, 3))
    segs.append("ZVS|1|" + _text(rng, 2))
    return segs


ALARMS = ["196616^MDC_EVT_ALARM^MDC", "196672^MDC_EVT_LO_VAL^MDC", "196688^MDC_EVT_HI_VAL^MDC"]


def alarm(rng, i):
    segs, t = _head(rng, i, "alm", "ORU^R01")
    for g in range(rng.randrange(2, 6)):
        segs.append(_obr(g + 1, "196616^MDC_EVT_ALARM^MDC", t))
        for k in range(rng.randrange(3, 9)):
            txt = "" if rng.random() < 0.002 else _text(rng, rng.randrange(3, 9))
            segs.append(f"OBX|{k + 1}|ST|{rng.choice(ALARMS)}||{txt}||||||F|||{_ts(rng)}")
    segs.append("ZAL|1|" + _text(rng, 2))
    return segs


LABS = [("NA^SODIUM^L", "mmol/L", 130, 150), ("K^POTASSIUM^L", "mmol/L", 3, 6), ("CL^CHLORIDE^L", "mmol/L", 95, 110),
        ("GLU^GLUCOSE^L", "mg/dL", 60, 250), ("CREA^CREATININE^L", "mg/dL", 0, 4), ("HGB^HEMOGLOBIN^L", "g/dL", 8, 17)]


def lab(rng, i):
    segs, t = _head(rng, i, "lab", "ORU^R01")
    segs.append(_obr(1, "182777000^monitoring of patient^SCT", t))
    for k in range(rng.randrange(15, 40)):
        code, uom, lo, hi = rng.choice(LABS)
        val = "" if rng.random() < 0.001 else "%.1f" % rng.uniform(lo, hi)
        segs.append(f"OBX|{k + 1}|NM|{code}||{val}|{uom}|{lo}-{hi}|N|||F|||{_ts(rng)}")
        if rng.random() < 0.2:
            segs.append("NTE|1||" + _text(rng, 5))
    segs.append("ZLB|1|" + _text(rng, 2))
    return segs


LEADS = ["MDC_ECG_LEAD_I", "MDC_ECG_LEAD_II", "MDC_ECG_LEAD_III", "MDC_ECG_LEAD_V1", "MDC_PULS_OXIM_PLETH", "MDC_RESP_WAVE"]


def check_float32_exact(values):
    """frugal: ISS-206  waveform NA samples are integers up to 2^24 so that float32 (extract/4) and double agree on every token."""
    for v in values:
        if abs(v) > 2 ** 24:
            raise ValueError(f"waveform sample {v} is not float32-exact (|v| > 2^24)")


def waveform(rng, i):
    segs, t = _head(rng, i, "wav", "ORU^R01")
    segs.append(_obr(1, "69121^MDC_OBS_WAVE_CTS^MDC", t))
    for k in range(rng.randrange(4, 9)):
        lead = LEADS[k % len(LEADS)]
        n = rng.randrange(1500, 4500)
        amp, ph = rng.uniform(50, 400), rng.uniform(0, 6.28)
        samples = [str(int(amp * math.sin(ph + j * 0.05) + rng.gauss(0, 5))) for j in range(n)]
        check_float32_exact(map(int, samples))
        if rng.random() < 0.02:
            samples[rng.randrange(n)] = ""  # empty sample slot
        segs.append(f"OBX|{k + 1}|NA|{lead}^{lead}^Local||{'^'.join(samples)}||mV||N|||F|||{t}")
    segs.append("ZWV|1|" + _text(rng, 2))
    return segs


GENS = {"adt": (adt, LF), "vitals": (vitals, CRLF), "alarm": (alarm, LF), "lab": (lab, LF), "waveform": (waveform, CRLF)}
MIX_W = {"adt": 60, "vitals": 15, "alarm": 10, "lab": 14, "waveform": 1}


def gen_file(path: Path, name: str, seed: int, target: int):
    rng = random.Random(f"{seed}:{name}")
    n = size = 0
    with open(path, "w", newline="", encoding="ascii") as f:
        while size < target:
            if name == "mixed":
                cls = rng.choices(list(MIX_W), weights=list(MIX_W.values()))[0]
                sep = LF if n % 2 == 0 else CRLF
            else:
                cls, sep = name, GENS[name][1]
            msg = "\r".join(GENS[cls][0](rng, n))
            if n:
                f.write(sep)
                size += len(sep)
            f.write(msg)
            size += len(msg)
            n += 1
    return n, size


def split_parts(src: Path, dest: Path, part_bytes: int):
    """Split src on record boundaries (blank-line separators kept at the end of each part) into dest/part-NNNN.hl7."""
    import re
    with open(src, newline="", encoding="ascii") as f:
        text = f.read()
    dest.mkdir(parents=True, exist_ok=True)
    cuts = [m.end() for m in re.finditer(r"\r\n\r\n|\r\n\n|\n\n", text)]
    start, k, last = 0, 0, 0
    for c in cuts + [len(text)]:
        if c - start >= part_bytes or c == len(text):
            if c > start:
                k += 1
                with open(dest / f"part-{k:04d}.hl7", "w", newline="", encoding="ascii") as f:
                    f.write(text[start:c])
                start = c
    return k


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=str(Path(__file__).parent / "corpus"))
    ap.add_argument("--seed", type=int, default=20260101)
    ap.add_argument("--target-mb", type=float, default=22.0)
    ap.add_argument("--only", nargs="*")
    ap.add_argument("--part-mb", type=float, default=0.0, help="opt-in: write each class as a directory "
                    "<out>/<class>/part-0001.hl7 ... of about this many MB each (split on record boundaries)")
    a = ap.parse_args()
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    for name in a.only or [*GENS, "mixed"]:
        n, size = gen_file(out / f"{name}.hl7", name, a.seed, int(a.target_mb * 1e6))
        if a.part_mb > 0:
            parts = split_parts(out / f"{name}.hl7", out / name, int(a.part_mb * 1e6))
            (out / f"{name}.hl7").unlink()
            print(f"{name}: {n} msgs {size / 1e6:.1f} MB in {parts} parts")
            continue
        print(f"{name}: {n} msgs {size / 1e6:.1f} MB")


if __name__ == "__main__":
    main()
