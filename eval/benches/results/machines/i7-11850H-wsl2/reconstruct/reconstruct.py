"""Reconstruct the gate ledger lines of pstat.py, phase2.py, block.py, mstat.py and custom runs on this laptop (ISS-549).

    python eval/benches/results/machines/i7-11850H-wsl2/reconstruct/reconstruct.py [--src DIR] [--write]

Sources (read-only): the machine archives ../meas-text.tar.xz and ../tmp-text.tar.xz (extracted to a temp dir), or with
--src a directory holding the same build/meas/... and tmp/... files (the main checkout while they exist); commit dates from git;
stated results quoted verbatim from commits, items and plans. Only what a source states is filled; unknown = null.
Lines this script owns: source "reconstructed" with tool pstat.py / phase2.py / block.py / mstat.py / custom, and five gate.py /
gate_ab.py runs the ISS-548 reconstruction missed (MISSED, by evidence path). Every other line of
eval/benches/results/gates.jsonl is kept byte for byte; the owned lines are merged in by ts (a new line goes after existing
lines of an equal ts). Without --write: compare only, exit 1 when the file differs from the regenerated one.
frugal: ISS-549
"""
import argparse
import json
import re
import subprocess
import sys
import tarfile
import tempfile
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
MACHINE_DIR = HERE.parent
ROOT = HERE.parents[5]
LEDGER = ROOT / "eval/benches/results/gates.jsonl"
TOOLS = ("pstat.py", "phase2.py", "block.py", "mstat.py", "custom")
MACHINE = {"cpu_model": "11th Gen Intel(R) Core(TM) i7-11850H @ 2.50GHz", "cores": 8,
           "os": "Linux 6.18.33.2-microsoft-standard-WSL2"}
# archive members rewritten by the path scrub (their archive mtime is the scrub time): the main checkout's mtime, read 2026-11-26
PINNED_MTIME = {"build/meas/adt-proto2/mstat5-synth.txt": "2026-11-24T18:06:48+00:00",
                "build/meas/adt-proto2/mstat5-synth_stays.txt": "2026-11-24T18:06:48+00:00",
                "build/meas/adt-proto2/mstat5-synth_visits.txt": "2026-11-24T18:06:48+00:00"}
CHATTER = ("busy ", "quiet after", "still busy", "SMT sibling", "pair discarded", "DONE")
GATES_SH = "base/head from the step's command in the main checkout's tmp/timing-e/gates.sh"


# ---------------------------------------------------------------- sources
class Src:
    def __init__(self, root):
        self.root = Path(root)

    def text(self, rel):
        return (self.root / rel).read_text(encoding="utf-8")

    def ts(self, rel):
        if rel in PINNED_MTIME:
            return PINNED_MTIME[rel]
        return datetime.fromtimestamp(int((self.root / rel).stat().st_mtime), timezone.utc).isoformat(timespec="seconds")


def commit_ts(sha):
    out = subprocess.run(["git", "-C", str(ROOT), "show", "-s", "--format=%aI", sha], capture_output=True, text=True, check=True)
    return datetime.fromisoformat(out.stdout.strip()).astimezone(timezone.utc).isoformat(timespec="seconds")


def line(ts, tool, mode, base, head, corpora, rows, verdict, evidence, ts_from, also=None, related=None, note=None, stated=None):
    out = {"schema": "gate/1", "ts": ts, "tool": tool, "mode": mode, "machine": MACHINE, "base": base, "head": head,
           "corpora": corpora, "rows": rows, "verdict": verdict, "source": "reconstructed", "evidence": evidence}
    for k, v in (("also", also), ("related", related), ("note", note), ("stated", stated)):
        if v:
            out[k] = v
    out["ts_from"] = ts_from
    return out


# ---------------------------------------------------------------- table helpers
def cells(ln):
    """A markdown table row -> (cells, text after the last '|')."""
    parts = ln.split("|")
    return [c.strip() for c in parts[1:-1]], parts[-1].strip()


def table_rows(text):
    return [cells(ln) for ln in text.splitlines() if ln.startswith("| ") and not ln.startswith("| corpus |")
            and not ln.startswith("| set |") and not ln.startswith("| row |")]


def num(s):
    s = s.replace(",", "").strip()
    return float(s) if "." in s else int(s)


def val_spread(s):
    """'29,597 (790)' -> (29597, 790)."""
    m = re.fullmatch(r"([\d,.]+) \(([\d,.]+)\)", s.strip())
    return num(m[1]), num(m[2])


def notes(text):
    """The non-table lines of a log, without the quiet-wait chatter, joined by '; '."""
    keep = [ln.strip() for ln in text.splitlines() if ln.strip() and not ln.startswith("|") and not ln.startswith(CHATTER)]
    return "; ".join(keep) or None


# ---------------------------------------------------------------- pstat.py
def pstat_rows(text):
    rows = []
    for c, tail in table_rows(text):
        (ac, asp), (bc, bsp) = val_spread(c[5]), val_spread(c[6])
        r = {"row": f"{c[0]}/{c[1]}", "decision": None, "a_instr": num(c[2]), "b_instr": num(c[3]), "instr_ratio": num(c[4]),
             "a_cycles": ac, "a_cycles_spread": asp, "b_cycles": bc, "b_cycles_spread": bsp, "cycles_ratio": num(c[7]),
             "busy": c[8] if len(c) > 8 else None}
        if tail:
            r["flag"] = tail
        rows.append(r)
    return rows


def pstat_line(src, rel, mode="screen", base=None, head=None, verdict=None, also=None, related=None, note=None, stated=None):
    text = src.text(rel)
    rows = pstat_rows(text)
    n = notes(text)
    return line(src.ts(rel), "pstat.py", mode, base, head, sorted({r["row"].split("/")[0] for r in rows}), rows, verdict, rel,
                "log mtime", also, related, "; ".join(x for x in (note, n) if x), stated)


ISS300_RETRY = ("retry with runs sized to the call failed G-keep (pstat best of 9 vs ea1fe32): new g1 cycles +3.7% vitals, +3.1% "
                "mixed, +2.9% waveform (instructions +2.0-2.6%).")
ISS305 = ("idle-machine pstat best of 9 (load 0.08) vs ea1fe32 code: vitals new g100 cycles -0.4%, instructions -0.8% (target -1%); "
          "new g1 cycles +1.2% vitals, +0.9% mixed with instructions +0.5..0.7% (put_given and the table build in group exceed the "
          "removed fill thunk). Reverted")
ISS087 = ("Measured anyway before that decision: pstat.py best of 9 (15 rows): identical instructions, every cycles B/A 0.995-1.005 "
          "within the spread; doubles_bench 93 rows, none slower outside the spread.")
ISS087_PLAN = ".frugal/plans/iss087-text-split.md"
SEM = {"sem794": ("eb98a72", "794cf39"), "sem3ff": ("06032ab", "3ff8e72"), "sem219": ("3ff8e72", "21969b4"),
       "semb64": ("cae9265", "b64d376"), "sem41b": ("a35c318", "41b7f18"), "sema35": ("73bc29b", "a35c318"),
       "sem025": ("cff71cf", "025810a"), "sembd2": ("025810a", "bd25ef5"), "sem5d4": ("bd25ef5", "5d4d577")}


def pstat_logs(src):
    m = "build/meas/"
    out = [pstat_line(src, m + "iss087/pstat.txt", "reg", base="8f9f4f7+ISS-292", verdict="PASS", also=[ISS087_PLAN],
                      related=["ISS-087"], note="ISS-087 full timing gate: A = 8f9f4f7+ISS-292, B = the text.hpp split; no row "
                      "slower outside the spread", stated=ISS087)]
    for f in ("iss290_pstat1.txt", "iss290_pstat_exp1.txt", "iss290_pstat_exp2.txt", "iss290_pstat_exp3.txt", "iss290_pstat_exp4.txt"):
        out.append(pstat_line(src, m + f, related=["ISS-290"]))
    out.append(pstat_line(src, m + "iss300b/pstat.txt", "keep", base="ea1fe32", verdict="FAIL", also=["ISS-300", "1741a32"],
                          related=["ISS-300"], stated=ISS300_RETRY))
    out.append(pstat_line(src, m + "iss304/pstat.txt", "keep", head="e6329a1", also=["e6329a1"], related=["ISS-304"],
                          stated="G-keep best of 9: vitals new g100 cycles -2.0%, instructions -3.8%"))
    for f in ("pstat.txt", "pstat2.txt", "pstat3.txt"):
        out.append(pstat_line(src, m + "iss305/" + f, related=["ISS-305"]))
    out.append(pstat_line(src, m + "iss305/pstat_idle.txt", "keep", base="ea1fe32", verdict="FAIL", also=["ISS-305", "e684f4d"],
                          related=["ISS-305"], stated=ISS305 + " (e684f4d: idle re-measure misses G-keep)"))
    for f in ("pstat1.txt", "pstat1b.txt", "pstat1c.txt", "pstat1d.txt"):
        out.append(pstat_line(src, m + "iss306/" + f, related=["ISS-306"]))
    out.append(pstat_line(src, m + "iss306/pstat9.txt", "reg", head="d64ff0f", verdict="PASS", also=["d64ff0f"], related=["ISS-306"],
                          stated="Instruction screen +0.03..0.2%; pstat best of 9: G-reg passes"))
    out.append(pstat_line(src, m + "timing-e/s1-calibrate.log"))
    for step, (b, h) in SEM.items():
        out.append(pstat_line(src, m + f"timing-e/{step}.log", base=b, head=h, note=GATES_SH + f" (step {step})"))
    for s in ("synth", "synth_stays"):
        out.append(pstat_line(src, m + f"timing-e2/s3-adt-pstat-{s}.log"))
    return out


def pstat_stated():
    """pstat runs known only from a commit or an item (no log kept)."""
    return [
        line(commit_ts("f24f5cf"), "pstat.py", None, None, "f24f5cf", None, [], None, "f24f5cf", "commit date", related=["ISS-237"],
             stated="g1 cycles/msg -51..-65% in both engines (pstat best of 9); malloc/free <= 3.6% of g1; canons unchanged"),
        line(commit_ts("ccea456"), "pstat.py", "keep", "f24f5cf", None, None, [], "FAIL", "ISS-300", "commit date",
             also=["ccea456"], stated="attempt 1 failed G-keep against f24f5cf (pstat best of 9): new g1 cycles +3.5% vitals, "
             "+2.1% mixed, +0.9% waveform (instructions +2-5%); other rows within 0.8%."),
        line(commit_ts("d3901f9"), "pstat.py", "keep", "ccea456", "d3901f9", None, [], None, "ISS-264", "commit date",
             also=["d3901f9"], note="two runs, stated together",
             stated="G-keep vs ccea456 (pstat best of 9, two runs): new rows -0.8..-2.7% cycles (mixed new g100 -2.2% outside "
             "the spread), instructions -0.6..-1.0%; old rows -0.4..-2.8%; bed g100 waveform +1.0..+1.3% cycles with identical "
             "instructions = layout, flagged per owner 2026-11-16."),
        line(commit_ts("8f9f4f7"), "pstat.py", "keep", "d3901f9", None, None, [], "FAIL", "ISS-303", "commit date",
             also=["8f9f4f7"], note="ISS-303 gate: G-keep (pstat best of 9)",
             stated="attempt 1 (ObxRow {at,e3,period,ct}; cursor per row in walk/group) failed G-keep against d3901f9: new rows "
             "-0.6..+0.6% cycles, instructions flat (vitals g1 +56/msg)"),
    ]


# ---------------------------------------------------------------- phase2.py
def phase2(src):
    rel = "tmp/gate-after-round.txt"
    text = src.text(rel)
    rows = []
    for c, _ in table_rows(text):
        old, new = ([num(x) for x in s.split("/")] for s in (c[2], c[3]))
        rows.append({"row": f"{c[0]}/full-take {c[1]}", "decision": None, "old_msgs": old[0], "old_msgs_median": old[1],
                     "old_spread": old[2], "new_msgs": new[0], "new_msgs_median": new[1], "new_spread": new[2],
                     "msgs_ratio": num(c[4]), "msgs_ratio_median": num(c[5])})
    stated = [[("mixed", "g100", 0.929), ("vitals", "g100", 0.916), ("waveform", "g100", 0.917)],
              [("mixed", "g1", 0.926), ("vitals", "g1", 0.946), ("waveform", "g1", 0.949)]]
    return [
        line(commit_ts("2086275"), "phase2.py", "new-vs-old", None, "c978663", ["mixed", "vitals", "waveform"],
             [{"row": f"{c}/full-take {g}", "decision": None, "msgs_ratio": r} for grp in stated for c, g, r in grp], "FAIL",
             "ISS-234", "commit date", also=["2086275"], related=["ISS-234"], note="gate status 2026-11-12 at c978663 (ISS-234)",
             stated="phase-2, new/old Session full-take (tools/phase2.py, best of 9, load 0.2; mixed / vitals / waveform): g100 "
             "0.929 / 0.916 / 0.917, g1 0.926 / 0.946 / 0.949. Fails."),
        line(src.ts(rel), "phase2.py", "new-vs-old", None, None, sorted({r["row"].split("/")[0] for r in rows}), rows, "FAIL", rel,
             "log mtime", also=["8f9f4f7"], related=["ISS-234"], note=notes(text),
             stated="Record the post-round switch gate (fails at 0.90-0.94); defer ISS-303 (ISS-234)"),
    ]


# ---------------------------------------------------------------- mstat.py (ADT prototype rounds, ISS-489)
def mstat(src):
    out = []
    names = ["mstat-synth", "mstat-stays", "mstat2-synth", "mstat2-stays", "mstat2-visits", "mstat3-synth", "mstat3-stays",
             "mstat3-visits", "mstat4-synth", "mstat4-stays", "mstat4-visits", "mstat5-synth", "mstat5-synth_stays",
             "mstat5-synth_visits"]
    for nm in names:
        rel = f"build/meas/adt-proto2/{nm}.txt"
        text = src.text(rel)
        hdr = next(ln for ln in text.splitlines() if ln.startswith("| corpus |"))
        variants = [h[:-len(" instr")] for h in cells(hdr)[0] if h.endswith(" instr")]
        k = len(variants)
        info = next(ln for ln in text.splitlines() if "best instr / median cycles" in ln)
        sset = info.split(";")[0].split()[-1].rsplit("/", 1)[-1]
        rows = []
        for c, _ in table_rows(text):
            cyc = [val_spread(x) for x in c[2 + k:2 + 2 * k]]
            rows.append({"row": f"{sset}/{c[0]}/{c[1]}", "decision": None,
                         "instr": dict(zip(variants, (num(x) for x in c[2:2 + k]))),
                         "cycles": {v: cy[0] for v, cy in zip(variants, cyc)},
                         "cycles_spread": {v: cy[1] for v, cy in zip(variants, cyc)}, "busy": c[2 + 2 * k]})
        idle = [ln.strip() for ln in text.splitlines() if ln.startswith("idle ")]
        note = "; ".join([f"variants {', '.join(variants)}", "; ".join(info.split("; ")[1:]), *idle,
                          "log copied from the prototype worktree 2026-11-24 (mtime = copy time)"])
        rnd = nm[5:6] if nm[5:6].isdigit() else None
        also = ["build/meas/adt-proto2/prototype-report.md"] if rnd in ("4", "5") else None
        out.append(line(src.ts(rel), "mstat.py", "variants", None, None, sorted({r["row"].rsplit("/", 1)[0] for r in rows}), rows,
                        None, rel, "log mtime", also, ["ISS-489"], note))
    return out


# ---------------------------------------------------------------- block.py (phase-E timing block, ISS-489)
def block(src):
    rel = "build/meas/phase-e-timing/results.md"
    text = src.text(rel)
    start = next(ln for ln in src.text("build/meas/phase-e-timing/block.log").splitlines() if " START " in ln)
    m = re.search(r"START final (\w+) vs HEAD-before (\w+)", start)
    head, base = m[1], m[2]
    out = []
    for var, last, verdict, stated, note in (
            ("A", "A-synth_visits.json", "FAIL",
             "A: 11 of 12 PASS. FAIL: synth_churn vitals20 new g1, with final 27,195 cycles against an E2 limit of 26,805 + 309 = "
             "27,114 (+81 over).", "variant A: current corpora (synth_churn, synth_stays, synth_visits; vitals20 = "
             "pstat.continuous_feed)"),
            ("B", "B-synth_visits.json", "PASS", "B: 12 of 12 PASS.",
             "variant B: round-4 corpora (synth, synth_stays, synth_visits; vitals20 = 20 raw copies)")):
        sec = text.split(f"### {var}\n", 1)[1].split("\n### ", 1)[0]
        rows = []
        for c, _ in table_rows(sec):
            (hbi, hbim), (fi, fim) = val_spread(c[2]), val_spread(c[3])
            (hbc, hbs), (fc, fs) = val_spread(c[5]), val_spread(c[6])
            e2i, e2c = c[8].split(" / ")
            e2c, e2s = val_spread(e2c)
            rows.append({"row": f"{c[0]}/{c[1]}", "decision": c[10], "base_instr": hbi, "base_instr_median": hbim,
                         "head_instr": fi, "head_instr_median": fim, "instr_ratio": num(c[4]), "base_cycles": hbc,
                         "base_cycles_spread": hbs, "head_cycles": fc, "head_cycles_spread": fs, "cycles_ratio": num(c[7]),
                         "e2_instr": num(e2i), "e2_cycles": e2c, "e2_cycles_spread": e2s, "vs_e2_cycles": int(c[9].replace(",", "")),
                         "pairs": 9, "busy": c[11], "idle": c[12]})
        note += ("; instructions best (median) of 9, cycles median of 9 (min-max spread); pass rule: final cycles median <= E2 "
                 "median + E2 spread")
        out.append(line(src.ts(f"build/meas/phase-e-timing/{last}"), "block.py", var, base, head,
                        sorted({r["row"].split("/")[0] for r in rows}), rows, verdict, rel, "log mtime",
                        ["build/meas/phase-e-timing/block.log"], ["ISS-489"], note, stated))
    return out


# ---------------------------------------------------------------- custom
PROBE = re.compile(r"probe (.+?): instr/msg A (\d+) B (\d+) B/A ([\d.]+); cycles(?:/msg med A (\d+) B (\d+),)? B/A median ([\d.]+) "
                   r"min ([\d.]+) max ([\d.]+); quiet (.+)$")


def custom(src):
    out = [line(commit_ts("796190b"), "custom", None, None, "796190b", ["mixed", "vitals", "waveform"],
                [{"row": f"{c}/extract g100 u0", "decision": None, "head_session": r}
                 for c, r in (("mixed", 0.97), ("vitals", 0.97), ("waveform", 1.02))], None, "796190b", "commit date",
                related=["ISS-236"], note="unnamed gate run before gate_ab.py existed (b2ffcc2); ratios vs the Session",
                stated="Gate, core 7, 1 thread, sequential: g100 u0 mixed 0.97, vitals 0.97, waveform 1.02; g1 u0 >= 1.15")]
    rel = "build/meas/iss087/doubles_ab.txt"
    text = src.text(rel)
    rows = []
    for ln in text.splitlines():
        m = re.fullmatch(r"(\S+)\s+A\s+([\d.]+) B\s+([\d.]+) B/A\s+([\d.]+) spread\s+([\d.]+)\s*(\S*)\s*", ln)
        if m:
            rows.append({"row": m[1], "decision": m[6] or None, "a": float(m[2]), "b": float(m[3]), "ratio": float(m[4]),
                         "spread": float(m[5])})
    tail = [ln for ln in text.splitlines() if ln.startswith("rows ")]
    out.append(line(src.ts(rel), "custom", "reg", "8f9f4f7+ISS-292", None, [], rows, "PASS", rel, "log mtime", [ISS087_PLAN],
                    ["ISS-087"], "build/meas/iss087/kab.py (doubles_bench rows, A/B alternating, min per side); " + tail[0], ISS087))
    rel = "build/meas/timing-e2/s4-nanobind-ownharness.log"
    text = src.text(rel)
    rows = []
    for c, _ in table_rows(text):
        lo, hi = c[5].split("..")
        rows.append({"row": f"{c[0]}/{c[1]}", "decision": None, "base_msgs": num(c[2]), "head_msgs": num(c[3]),
                     "msgs_ratio": num(c[4]), "msgs_ratio_min": float(lo), "msgs_ratio_max": float(hi)})
    out.append(line(src.ts(rel), "custom", "python", "f1e5bcf", None, sorted({r["row"].split("/")[0] for r in rows}), rows, None,
                    rel, "log mtime", None, ["ISS-494"], "tmp/timing-e2/ab_py.py (each side with its own run_bench.py; median "
                    "msgs/s of 9); head = nanobind HEAD (sha not recorded); " + notes(text)))
    for f, v2 in (("probe-v1/i468p-g100.log", False), ("probe-v1/i468p-g10000.log", False), ("probe-v1/i468p-1kind.log", False),
                  ("i468p-two-g100.log", True), ("i468p-two-g1000.log", True), ("i468p-one-g100.log", True)):
        rel = "build/meas/timing-e/" + f
        text = src.text(rel)
        m = next(PROBE.search(ln) for ln in text.splitlines() if ln.startswith("probe "))
        row = {"row": m[1], "decision": None, "a_instr": int(m[2]), "b_instr": int(m[3]), "instr_ratio": float(m[4]),
               "a_cycles": int(m[5]) if m[5] else None, "b_cycles": int(m[6]) if m[6] else None, "cycles_ratio": float(m[7]),
               "cycles_ratio_min": float(m[8]), "cycles_ratio_max": float(m[9]),
               "pairs": sum(ln.startswith("pair ") for ln in text.splitlines()), "busy": m[10]}
        note = "tmp/timing-e/probe_time.py (step i468p)" + (
            "; " + GATES_SH + ": base build/refs/i468base/build/probe468s, head build/release/probe468s (sha not recorded), "
            "corpus eval/benches/data/synth/vitals.hl7" if v2 else "; first probe version (command not kept)")
        out.append(line(src.ts(rel), "custom", None, "build/refs/i468base" if v2 else None, None, ["vitals"] if v2 else None,
                        [row], None, rel, "log mtime", None, ["ISS-468"], note))
    return out


# ---------------------------------------------------------------- gate.py / gate_ab.py runs the ISS-548 lines missed
GAB = ("tmp/ab-noise.txt", "tmp/ab-rerun.txt", "tmp/ab-iss294.txt")
GPY = ("tmp/gate_iss382.log", "tmp/gate_iss382b.log")
MISSED = GAB + GPY  # owned by this script by evidence path; the other gate.py / gate_ab.py lines are not touched


def gate_ab_py(src, rel, **kw):
    """A gate_ab.py --python log: per corpus '### <corpus>: best of N (median), msgs/s' and rows base | head | head/base."""
    text = src.text(rel)
    rows = []
    for sec in text.split("\n### ")[1:]:
        corpus, n = re.match(r"(\S+): best of (\d+)", sec).groups()
        rows += [{"row": f"{corpus}/{c[0]}", "decision": None, "msgs_ratio": num(c[3]), "pairs": int(n), "reason": None}
                 for c, _ in table_rows(sec)]
    keep = [ln.strip() for ln in text.splitlines() if ln.startswith(("load at", )) or " on the first " in ln]
    return line(src.ts(rel), "gate_ab.py", "python", kw.pop("base", None), None, sorted({r["row"].split("/")[0] for r in rows}),
                rows, kw.pop("verdict", None), rel, "log mtime", note="; ".join(keep), **kw)


def gate_py(src, rel):
    """A gate.py reg log: the row table (decision: reason) and the verdict line."""
    text = src.text(rel)
    rows = []
    for c, _ in table_rows(text):
        dec, _, reason = c[9].partition(": ")
        timed = bool(c[1])
        rows.append({"row": c[0], "decision": dec, "instr_ratio": num(c[3]) if timed else None,
                     "cycles_ratio": float(re.search(r"\(([\d.]+)\)", c[6])[1]) if timed else None, "pairs": int(c[7]),
                     "reason": reason})
    verdict = next(ln.split()[0] for ln in text.splitlines() if ln.startswith(("PASS", "FAIL", "INCONCLUSIVE")))
    base = re.search(r"^base tree (\w+): ", text, re.M)[1]
    mode = re.search(r"^(\w+): core ", text, re.M)[1]
    auto = next(ln.strip() for ln in text.splitlines() if ln.startswith("rows auto:"))
    return line(src.ts(rel), "gate.py", mode, base, None, sorted({r["row"].split("/")[0] for r in rows}), rows, verdict, rel,
                "log mtime", related=["ISS-382"], note=auto)


def missed(src):
    return [gate_ab_py(src, "tmp/ab-noise.txt"), gate_ab_py(src, "tmp/ab-rerun.txt"),
            gate_ab_py(src, "tmp/ab-iss294.txt", base="6b12ced", verdict="PASS", also=["cb6936d"], related=["ISS-294"],
                       stated="Python A/B vs 6b12ced passes: g1 1.013-1.020, g100 1.025-1.042, full-rows 1.002-1.021"),
            *(gate_py(src, rel) for rel in GPY)]


# ---------------------------------------------------------------- ledger
def generate(src):
    lines = [*pstat_logs(src), *pstat_stated(), *phase2(src), *mstat(src), *block(src), *custom(src), *missed(src)]
    for ln in lines:
        assert ln["evidence"] and (ln["tool"] in TOOLS or ln["evidence"] in MISSED), ln
    return sorted(lines, key=lambda d: d["ts"])


def merge(existing, new):
    """Existing (kept) raw lines in their order, new lines inserted before the first kept line with a later ts."""
    out, j = [], 0
    for raw in existing:
        ts = json.loads(raw)["ts"]
        while j < len(new) and new[j]["ts"] < ts:
            out.append(json.dumps(new[j]))
            j += 1
        out.append(raw)
    out.extend(json.dumps(d) for d in new[j:])
    return out


def owned(raw):
    d = json.loads(raw)
    return d.get("source") == "reconstructed" and (d.get("tool") in TOOLS or d.get("evidence") in MISSED)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--src", help="directory holding build/meas/... and tmp/... (default: the machine archives)")
    ap.add_argument("--write", action="store_true", help="rewrite the ledger (default: compare only)")
    ap.add_argument("--ledger", default=str(LEDGER))
    a = ap.parse_args(argv)
    with tempfile.TemporaryDirectory() as td:
        if a.src:
            src = Src(a.src)
        else:
            for arc in ("meas-text.tar.xz", "tmp-text.tar.xz"):
                with tarfile.open(MACHINE_DIR / arc) as t:
                    t.extractall(td, filter="data")
            src = Src(td)
        new = generate(src)
    path = Path(a.ledger)
    lines = path.read_text(encoding="utf-8").splitlines()
    out = merge([ln for ln in lines if not owned(ln)], new)
    counts = {}
    for d in new:
        counts[(d["tool"], d["verdict"])] = counts.get((d["tool"], d["verdict"]), 0) + 1
    print(f"{len(new)} reconstructed lines: " + ", ".join(f"{t} {v}: {n}" for (t, v), n in sorted(counts.items(), key=str)))
    if out == lines:
        print("ledger: up to date")
        return 0
    if a.write:
        path.write_text("\n".join(out) + "\n", encoding="utf-8")
        print(f"ledger: written ({len(out)} lines)")
        return 0
    print("ledger: differs from the regenerated lines (--write to update)")
    return 1


if __name__ == "__main__":
    sys.exit(main())
