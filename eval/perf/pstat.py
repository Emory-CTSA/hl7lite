"""pstat.py A_RUNNER B_RUNNER [repeats] [nog1]: perf stat (instructions:u, cycles:u) per message per pass, two hl7core_runner builds.

Each row runs `perf stat -r 1` repeats times per side, A and B interleaved run by run (order alternating), pinned to the highest
CPU this process may run on, one thread, --budget 0; prints the best (min) and spread (max - min) per side and B/A of the bests.
Rows: new (ParsePlanExtractor) and old (BedRowBuilder) Session full-take g100 / g1, extract-bed g100 u0; nog1 drops the g1 rows.
Engine flags per runner come from engines() (step 5 A made the new Session the default); the old rows run only when both
runners still hold the old engine, else they are skipped with a note.
Before each repeat, waits (bounded, printed) until the other allowed CPUs are quiet: their instantaneous busy CPUs over a
short /proc/stat window (ISS-323) at most BUSY_FRACTION x the allowed CPUs; each row prints its worst busy share. Corpora: vitals20 (20 copies of
vitals.hl7 as one continuous feed, copy k shifted by k x the file's time span, ISS-519; built in a temp dir), mixed, waveform, all from
eval/benches/data/synth_churn/ (ISS-518: a new patient per message, times increasing, so the stale rule ignores nothing). Synthetic data only.
ISS-566: the extraction rows also run on stays-vitals20 (the vitals20 feed of synth_stays/vitals.hl7) and stays-mixed
(eval/benches/data/synth_stays/: each bed keeps its patient, the realistic case; synth_churn stays the worst case). HL7CORE_STAYS_DIR selects the set.
ISS-367: Quiet also measures the other CPUs' busy load during each timed pair (/proc/stat before and after); eval/perf/gate.py
discards a pair above run_limit (one CPU) and retries it after a strict quiet wait.
ISS-378: pin_core prefers a core whose SMT siblings (sysfs thread_siblings_list) are all allowed; the pre-pair wait and the
in-run check also need those siblings idle (busy_limit of the sibling set), and name the busy sibling when a pair waits or is discarded.
ISS-546: vitals20 rows use the vitals band (gate_base.band_corpus); a band missing on this host/base is measured and cached
(gate_base.screen_band, as gate.py does).
ISS-545: each row prints its cycles ratio B/A; one above the row's cached layout band top (gate_base.cached_band, hi + (hi - lo);
no band -> no flag) gets "cycles: needs gate.py timed pairs" (a screen is not a cycles verdict).
ISS-438: counts are per message per pass: perf counts the whole process, the runner's warm-up pass included (stat).
ISS-435: operation rows (OPS) on OP_CORPORA (hl7-2-large, mixed): runner --task parse, get and validate (group 100; get and validate with
--reuse-parsed), and the C ABI store loop (--task extract --c-store); a runner without --c-store skips the store row.
ISS-570: the rules row (runner --task extract --eq, group 100) times the value-rules path on OP_CORPORA.
ISS-549: a completed screen appends one line (tool pstat.py, mode screen, no verdict) to eval/benches/results/gates.jsonl
(gate_base.record_gate).
frugal: ISS-301, ISS-323, ISS-518, ISS-519, ISS-367, ISS-378, ISS-435, ISS-438, ISS-545, ISS-546, ISS-549, ISS-566
"""
import datetime
import json
import math
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.append(str(Path(__file__).resolve().parent))  # frugal: ISS-545  gate_base (appended: must not shadow modules)
import gate_base  # noqa: E402
# HL7CORE_SYNTH_DIR: another synthetic corpus set (e.g. a worktree's regenerated eval/benches/gen_synth_corpus.py output)
SYNTH = Path(os.environ.get("HL7CORE_SYNTH_DIR") or ROOT / "eval/benches/data/synth_churn")  # frugal: ISS-518  was data/synth (frozen: its random times are stale under ISS-511)
# frugal: ISS-566  realistic stays (each bed keeps its patient; the ISS-505 no-change shortcut hits ~99.9%): the "stays-<name>" corpora
STAYS = Path(os.environ.get("HL7CORE_STAYS_DIR") or ROOT / "eval/benches/data/synth_stays")
STAYS_PREFIX = "stays-"
EXTRACTION = ("vitals20", "mixed", "waveform", "stays-vitals20", "stays-mixed")  # frugal: ISS-566  the extraction rows' screen corpora
if str(ROOT / "eval/benches") not in sys.path:  # appended: must not shadow other modules
    sys.path.append(str(ROOT / "eval/benches"))
import gen_repro_corpus  # noqa: E402  frugal: ISS-435  the hl7-2-large message
REPRO = {"hl7-2-large": gen_repro_corpus.hl7_2_large}
BUSY_FRACTION = 0.25  # owner D5/B4: busy host = other CPUs busier than a quarter of the allowed CPUs (in CPUs)
WINDOW_S = 0.25  # one busy sample: /proc/stat jiffies over this window
MAX_WAIT_S = 120.0  # a busy host past this is measured anyway and the row is flagged noisy
CFG = [("new g100", ["--task", "full-take", "--group", "100"]),  # engine flags: engines(runner)[row engine]
       ("new g1", ["--task", "full-take", "--group", "1"]),
       ("old g100", ["--task", "full-take", "--group", "100"]),
       ("old g1", ["--task", "full-take", "--group", "1"]),
       ("bed g100", ["--task", "extract", "--extract-bed", "--group", "100", "--store-unbound=0"])]
# frugal: ISS-435  Operation rows: one hl7core_runner task each, group 100 like the extraction rows (one clock pair per 100 messages,
# so the clock calls stay out of the count). perf stat counts the whole process: the untimed parse of get / validate and the file read
# are in every count (get on hl7-2-large times about 1/1000 of its run; on mixed about 1/8), so a change to the operation hides in it.
# --reuse-parsed parses once per row (a plain get re-parses before each pass), so extra passes run over that one parse: reuse rows
# get `--min-passes N` with N derived per row and corpus by op_passes() so the operation is OP_SHARE of the run (a pair then measures
# the operation, not the parse). Counts are per message per pass (stat: the warm-up pass included, ISS-438); A/B ratios are unaffected.
OP_SHARE = 0.75  # policy: the share of a reuse row's run time that is the timed operation
OPS = [("parse", ["--task", "parse", "--group", "100"]),
       ("get", ["--task", "get", "--reuse-parsed", "--group", "100"]),
       ("validate", ["--task", "validate", "--reuse-parsed", "--group", "100"]),
       # the C ABI store loop (hl7c_parse_plan_extractor_store per message, bound once; ISS-416 / I6): runner --c-store, --group = batch swap interval
       ("store", ["--task", "extract", "--c-store", "--group", "100"]),
       # frugal: ISS-570  the value-rules path: --eq loads the benchmark profile's value_rules (eval/benches/profiles/extract4), every
       # NM / NA OBX-5 goes through ParsePlanExtractor::plan with rules (2026-12-02: ce73af0 cost this path 13% with no row watching it)
       ("rules", ["--task", "extract", "--eq", "--group", "100"])]
OP_CORPORA = ("hl7-2-large", "mixed")  # frugal: ISS-435  hl7-2-large: the hl7-2 benchmark ORU (200 OBR/OBX/NTE; eval/benches/gen_repro_corpus.py), synthetic
STORE_FLAG = b"--c-store"  # a runner built before ISS-435 has no store row


def parse_cpu_list(text):
    """Kernel CPU list ('6-7', '6,7', '7') -> set of CPU numbers."""
    out = set()
    for part in text.strip().split(","):
        if part.strip():
            lo, _, hi = part.partition("-")
            out.update(range(int(lo), int(hi or lo) + 1))
    return out


# frugal: ISS-378
def siblings_of(cpu, root="/sys/devices/system/cpu"):
    """SMT siblings of `cpu` (itself excluded) from topology/thread_siblings_list; empty when the host gives no SMT info."""
    try:
        text = (Path(root) / f"cpu{cpu}/topology/thread_siblings_list").read_text()
        return parse_cpu_list(text) - {int(cpu)}
    except (OSError, ValueError):
        return set()


# frugal: ISS-378
def pin_core(cpus, topo=siblings_of):
    """Highest allowed CPU whose SMT siblings are all allowed too (so they can be watched), away from core 0's interrupt
    load; no such CPU -> the highest allowed one."""
    for c in sorted(cpus, reverse=True):
        if topo(c) <= set(cpus):
            return c
    return max(cpus)


def busy_limit(cpus):
    """Busy CPUs allowed on the other CPUs: a fraction of the allowed CPUs (no core-count literal)."""
    return BUSY_FRACTION * len(cpus)


# frugal: ISS-323
def cpu_jiffies(text, cpus):
    """/proc/stat text -> {cpu: (busy, total)} jiffies for the CPUs in `cpus`; busy = total - idle - iowait (steal is busy:
    host load seen by a VM)."""
    out = {}
    for ln in text.splitlines():
        p = ln.split()
        if p and p[0].startswith("cpu") and p[0][3:].isdigit() and int(p[0][3:]) in cpus:
            v = [int(x) for x in p[1:]]
            total = sum(v[:8])  # user nice system idle iowait irq softirq steal (guest is inside user)
            out[int(p[0][3:])] = (total - v[3] - (v[4] if len(v) > 4 else 0), total)
    return out


# frugal: ISS-323
def busy_cpus(before, after):
    """Busy CPUs (sum of per-CPU busy fractions) between two cpu_jiffies samples."""
    s = 0.0
    for c, (b1, t1) in after.items():
        b0, t0 = before.get(c, (b1, t1))
        if t1 > t0:
            s += (b1 - b0) / (t1 - t0)
    return s


def read_proc_stat():
    return Path("/proc/stat").read_text()


# frugal: ISS-323
def sample_busy(others, window=WINDOW_S, read=read_proc_stat, sleep=time.sleep):
    """Instantaneous busy CPUs on `others` over one short window."""
    before = cpu_jiffies(read(), others)
    sleep(window)
    return busy_cpus(before, cpu_jiffies(read(), others))


# frugal: ISS-323
def wait_quiet(others, limit, max_wait=MAX_WAIT_S, sample=sample_busy, clock=time.monotonic, log=print):
    """Sample until busy CPUs on `others` <= limit or max_wait passes; prints the wait. -> (busy, waited_s, quiet)."""
    t0 = clock()
    busy = sample(others)
    if busy <= limit:
        return busy, 0.0, True
    log(f"busy {busy:.1f} CPUs > {limit:.1f}: waiting (at most {max_wait:.0f} s)", flush=True)
    while busy > limit and clock() - t0 < max_wait:
        busy = sample(others)
    waited = clock() - t0
    quiet = busy <= limit
    log(f"{'quiet' if quiet else 'still busy'} after {waited:.0f} s (busy {busy:.1f} CPUs)", flush=True)
    return busy, waited, quiet


def run_limit(cpus):
    """frugal: ISS-367  Busy CPUs allowed on the other CPUs DURING a timed run: one CPU's worth of load (a single competing
    process for shared cache, memory bandwidth and the SMT sibling), capped at busy_limit on small hosts. Rule from the
    ISS-367 diagnosis: the noisy gates ran at 16-29% busy of 7 other CPUs (1.1-2.0 CPUs, all above one CPU) with pair ratios
    swinging +-15%; quiet pairs there ran at about 0.5 CPU."""
    return min(1.0, busy_limit(cpus))


class Quiet:
    """Per-row quiet checks: worst busy share of the other CPUs, whether any wait timed out, and (ISS-367) the in-run busy
    CPUs of each timed pair (begin()/end(); end() is False when the pair ran above run_limit and must be discarded)."""

    def __init__(self, cpus, core, read=read_proc_stat, topo=siblings_of, **kw):
        self.others = set(cpus) - {int(core)}
        self.sibs = set(topo(int(core))) & self.others  # ISS-378: the pinned core's SMT siblings, watched on their own
        self.sib_limit = busy_limit(self.sibs)  # same idle rule as the other CPUs: BUSY_FRACTION of the set
        self.limit, self.run_limit, self.read, self.kw = busy_limit(cpus), run_limit(cpus), read, kw
        self.reset()

    def reset(self):
        self.worst, self.noisy, self.run_worst, self.discarded, self._t0 = 0.0, False, 0.0, 0, None

    def wait(self, strict=False):
        """The quiet wait before a pair; strict (a retry after a discarded pair) waits for run_limit instead, and its
        timeout is not flagged (the retried pair's own in-run check decides)."""
        busy, _, quiet = wait_quiet(self.others, self.run_limit if strict else self.limit, **self.kw)
        self.worst = max(self.worst, busy)
        self.noisy |= not quiet and not strict
        if self.sibs:  # ISS-378: the pinned core's SMT siblings must be idle as well
            log = self.kw.get("log", print)
            _, _, squiet = wait_quiet(self.sibs, self.sib_limit, **{**self.kw, "log": lambda m, **k: log(
                f"SMT sibling cpu {sorted(self.sibs)}: {m}", **k)})
            self.noisy |= not squiet and not strict
            quiet &= squiet
        return quiet

    def begin(self):
        self._t0 = cpu_jiffies(self.read(), self.others)

    def end(self):
        """frugal: ISS-367  In-run busy CPUs since begin(); -> True when at most run_limit (keep the pair) and (ISS-378)
        the pinned core's SMT siblings stayed idle."""
        after = cpu_jiffies(self.read(), self.others)
        busy = busy_cpus(self._t0, after)
        sib = busy_cpus({c: v for c, v in self._t0.items() if c in self.sibs}, {c: v for c, v in after.items() if c in self.sibs})
        if sib > self.sib_limit:
            self.discarded += 1
            busiest = max((c for c in self.sibs if c in after and c in self._t0), key=lambda c: busy_cpus({c: self._t0[c]}, {c: after[c]}))
            print(f"pair discarded: SMT sibling cpu {busiest} busy {sib:.2f} CPUs > {self.sib_limit:.2f}", flush=True)
            return False
        if busy > self.run_limit:
            self.discarded += 1
            return False
        self.run_worst = max(self.run_worst, busy)
        return True

    def share(self):
        """Worst busy share of the other CPUs since reset (before pairs, and in kept runs), e.g. '3% run 5%', '41% noisy',
        '3% run 5% 2 discarded'."""
        n = max(1, len(self.others))
        return (f"{self.worst / n:.0%} run {self.run_worst / n:.0%}{' noisy' if self.noisy else ''}"
                f"{f' {self.discarded} discarded' if self.discarded else ''}")


def rows(nog1, old=True, store=True, skip=()):
    """The extraction rows (CFG), then the operation rows (OPS; frugal: ISS-435); store=False drops the C ABI store row; skip: the
    runner tasks (missing_tasks) whose rows are dropped (frugal: ISS-483)."""
    return [c for c in CFG + OPS if not (nog1 and c[0].endswith(" g1")) and (old or engine(c[0]) != "old")
            and (store or kind(c[0]) != "store") and task_of(c[1]) not in skip]


def task_of(args):
    """frugal: ISS-483  The --task value of a row's args."""
    return args[args.index("--task") + 1] if "--task" in args else None


PROBE_MSG = b"MSH|^~\\&|A|B|C|D|20250101120000||ORU^R01|1|P|2.5\rPID|1||X\r"  # synthetic: one message for has_task


def has_task(runner, task, run=subprocess.run):
    """frugal: ISS-483  True when the runner runs `--task task`: one run over one synthetic message exits 0 (a runner built before
    the task prints its usage and exits 2)."""
    with tempfile.TemporaryDirectory() as td:
        corpus = Path(td) / "one.hl7"
        corpus.write_bytes(PROBE_MSG)
        r = run([str(runner), "--task", task, "--threads", "1", "--corpus", str(corpus), "--budget", "0", "--no-check",
                 "--out", str(Path(td) / "r.json")], capture_output=True)
    return r.returncode == 0


def missing_tasks(runners, run=subprocess.run):
    """frugal: ISS-483  The operation-row tasks (OPS; the store row has its own flag check, has_flag) that some runner lacks."""
    tasks = sorted({task_of(a) for n, a in OPS if kind(n) != "store"})
    return [t for t in tasks if not all(has_task(r, t, run) for r in runners)]


def kind(name):
    """frugal: ISS-435  'new' / 'old' / 'bed' (extraction rows) or 'parse' / 'get' / 'validate' / 'store' / 'rules' (operation rows)."""
    return name.split()[0]


def row_corpora(name, extraction):
    """frugal: ISS-435  The corpora of a row: the operation rows run on OP_CORPORA, the extraction rows on `extraction`."""
    return OP_CORPORA if name in dict(OPS) else tuple(extraction)


def reuses(args):
    """frugal: ISS-435  True for a row that keeps its parse (--reuse-parsed): its pass count is derived (op_passes)."""
    return "--reuse-parsed" in args


def with_passes(args, n):
    return [*args, "--min-passes", str(n)]


def op_passes(core, runner, args, corpus, tmp, clock=time.monotonic, run=subprocess.run):
    """frugal: ISS-435  Passes N so the timed operation of a reuse row is OP_SHARE of the run: one plain pinned run gives the
    operation's time per pass (the runner's report) and the rest of the run (process, file read, the parse); N = OP_SHARE /
    (1 - OP_SHARE) x rest / pass, at least 1."""
    out = Path(tmp) / "passes.json"
    t0 = clock()
    run(["taskset", "-c", str(core), str(runner), *args, "--threads", "1", "--corpus", str(corpus), "--budget", "0", "--no-check",
         "--out", str(out)], capture_output=True, check=True)
    wall = clock() - t0
    sec = json.loads(out.read_text())[0]["seconds"]
    return max(1, math.ceil(OP_SHARE / (1 - OP_SHARE) * max(0.0, wall - sec) / sec)) if sec > 0 else 1


def has_flag(runner, flag=STORE_FLAG):
    """frugal: ISS-435  True when the runner binary knows `flag` (read from the binary, as engines() does)."""
    return flag in Path(runner).read_bytes()


# frugal: ISS-519  the continuous feed: a timestamp of the synthetic generator (YYYYMMDDHHMMSS+-ZZZZ, a whole field: MSH-7, EVN-2, OBR-7/8, OBX-14)
TS = re.compile(rb"(?<=\|)(\d{14})([+-]\d{4})(?=[|\r\n]|$)")


def _wall(ts):
    return datetime.datetime(int(ts[:4]), int(ts[4:6]), int(ts[6:8]), int(ts[8:10]), int(ts[10:12]), int(ts[12:14]))


def time_span(data):
    """Seconds from the earliest to the latest message time (UTC instants) of `data`, plus one: the next copy then starts after the last message."""
    def instant(m):
        off = datetime.timedelta(hours=int(m[2][1:3]), minutes=int(m[2][3:5])) * (1 if m[2][:1] == b"+" else -1)
        return _wall(m[1]) - off
    utc = [instant(m) for m in TS.finditer(data)]
    return int((max(utc) - min(utc)).total_seconds()) + 1


MSH = re.compile(rb"(?<![^\r\n])MSH\|")   # frugal: ISS-534  a message start (line start)
MSH7 = re.compile(rb"(?<![^\r\n])MSH\|(?:[^|\r\n]*\|){5}\d{14}[+-]\d{4}(?=[|\r\n]|$)")   # ... whose MSH-7 has the TS shape


def shift_times(data, seconds):
    """`data` with every timestamp moved by `seconds` (wall-clock time moves; the offset stays, so the instant moves by `seconds`).
    frugal: ISS-534  Exits with one line when a message's MSH-7 has another shape (it would stay unshifted: the copy stale)."""
    d = datetime.timedelta(seconds=seconds)
    out, nfields = TS.subn(lambda m: (_wall(m[1]) + d).strftime("%Y%m%d%H%M%S").encode() + m[2], data)
    msgs, shifted = len(MSH.findall(data)), len(MSH7.findall(data))
    if shifted != msgs:
        sys.exit(f"pstat: shift_times: {msgs - shifted} of {msgs} messages have an MSH-7 that is not YYYYMMDDHHMMSS+ZZZZ (not shifted; {nfields} fields shifted)")
    return out


def continuous_feed(data, copies):
    """frugal: ISS-519  `copies` copies of `data` as one continuous feed: copy k shifted by k x the file's time span, so the ADT state
    (stale rule, ISS-511) never sees a message older than the one before it. Copies are joined by a blank line (the file has no trailing one)."""
    span = time_span(data)
    return b"\n\n".join(shift_times(data, k * span) for k in range(copies))


def synth_path(corpus):
    """frugal: ISS-566  The synthetic file of a corpus name: STAYS/<name>.hl7 for "stays-<name>" (eval/benches/data/synth_stays),
    else SYNTH/<corpus>.hl7 (eval/benches/data/synth_churn)."""
    if corpus.startswith(STAYS_PREFIX):
        return STAYS / f"{corpus[len(STAYS_PREFIX):]}.hl7"
    return SYNTH / f"{corpus}.hl7"


def screen_corpora(tmp):
    """frugal: ISS-519, ISS-566  {screen corpus: file} of the extraction rows (EXTRACTION): "<x>20" is 20 copies of <x> as one
    continuous feed (continuous_feed, written to tmp), the others the file itself (synth_path)."""
    out = {}
    for c in EXTRACTION:
        base = gate_base.band_corpus(c)
        if base == c:
            out[c] = synth_path(c)
        else:
            out[c] = Path(tmp) / f"{c}.hl7"
            out[c].write_bytes(continuous_feed(synth_path(base).read_bytes(), int(c[len(base):])))
    return out


def corpus_file(name, tmp, nbytes=0):
    """frugal: ISS-435  The corpus file of a row corpus: SYNTH/<name>.hl7 (eval/benches/data/synth_churn; ISS-566: synth_path), or (hl7-2-large) the generator's message
    repeated to at least nbytes (one message when 0) in tmp. Synthetic data only."""
    if name not in REPRO:
        return synth_path(name)
    msg = REPRO[name]()
    p = Path(tmp) / f"{name}.hl7"
    p.write_bytes(("\n\n".join([msg] * max(1, -(-nbytes // len(msg)))) + "\n\n").encode("latin-1"))
    return p


def engine(name):
    """'new' / 'old' for a Session row, None for an extract row."""
    e = name.split()[0]
    return e if e in ("new", "old") else None


def engines(runner):
    """{'new': args, 'old': args or None} for an hl7core_runner binary. The runner ignores unknown flags, so this reads the
    binary: no BedRowBuilder -> no old engine (after step 5 B); '--old-session' parsed -> new is the default (step 5 A);
    else a pre-flip runner (old default, --new-session selects the new Session)."""
    data = Path(runner).read_bytes()
    if b"BedRowBuilder" not in data:
        return {"new": [], "old": None}
    if b"--old-session" in data:
        return {"new": [], "old": ["--old-session"]}
    return {"new": ["--new-session"], "old": []}


def side_args(name, args, eng):
    """Row args plus the engine flags of one runner (eng = engines(runner))."""
    e = engine(name)
    return [*args, *(eng[e] if e else [])]


def parse_perf(text):
    """perf stat -x, output -> {event: count}."""
    v = {}
    for ln in text.splitlines():
        p = ln.split(",")
        if len(p) > 3 and p[0].replace(".", "").isdigit():
            v[p[2].split(":")[0]] = float(p[0])
    return v


def best_spread(xs):
    return min(xs), max(xs) - min(xs)


def command(core, runner, args, corpus, st, out):
    # frugal: ISS-388  --no-check: the runner's untimed prefix pass and lexical counts are not part of a gate/screen count
    # (benchmark runs, run_bench.py, keep them)
    return ["taskset", "-c", str(core), "perf", "stat", "-r", "1", "-x,", "-e", "instructions:u,cycles:u", "-o", str(st),
            str(runner), *args, "--threads", "1", "--corpus", str(corpus), "--budget", "0", "--no-check", "--out", str(out)]


def stat(core, runner, args, corpus, tmp):
    """(instructions, cycles) per message per pass. frugal: ISS-438  The runner reports `messages` per pass and `passes` measured
    passes after one warm-up pass (eval/benches/runners/cpp/harness.hpp), so the count is over messages x (passes + 1)."""
    st, js = tmp / "s", tmp / "r.json"
    subprocess.run(command(core, runner, args, corpus, st, js), capture_output=True, check=True)
    v = parse_perf(st.read_text())
    for ev in ("instructions", "cycles"):   # frugal: ISS-455  `<not counted>`/`<not supported>` lines are skipped by parse_perf
        if ev not in v:
            sys.exit(f"pstat: perf did not count {ev} (<not counted> or <not supported>; no PMU access?)")
    rep =json.loads(js.read_text())[0]
    n = rep["messages"] * (rep["passes"] + 1)
    return v["instructions"] / n, v["cycles"] / n


def build_tree(runner):
    """frugal: ISS-545  The build tree a runner sits in (<tree>/eval/benches/runners/hl7core, with core/libhl7core.a), or None."""
    r = Path(runner).resolve()
    for p in r.parents:
        if (p / "core" / "libhl7core.a").exists():
            return p if r.is_relative_to(p / "eval" / "benches" / "runners" / "hl7core") else None
    return None


def cycles_check(tree, base, corpus, name, args, base_eng, ratio, core, cpus, tmp, path, band_for=None):
    """frugal: ISS-546  The cycles flag of a screen row (gate_base.cycles_flag) against its layout band: the corpus maps to
    gate.py's band corpus (vitals20 -> vitals, gate_base.band_corpus); a band missing or older than the tree is measured
    and cached as gate.py does (gate_base.screen_band). A ratio at or below 1 is under every band top: not measured.
    band_for(key, time_relink) replaces screen_band (tests)."""
    if not tree or ratio <= 1.0:
        return None
    import gate  # lazy: gate imports pstat
    key = f"{gate_base.band_corpus(corpus)}/{name}"

    def time_relink(relinked):
        row = gate.Row(gate_base.band_corpus(corpus), name, args, (side_args(name, args, base_eng),) * 2)
        row.path = path
        return gate.time_pairs(row, lambda s, t: stat(core, (base, relinked)[s], [*t.args, *t.side_args[0]], t.path, tmp),
                               Quiet(cpus, core), gate.MIN_PAIRS)
    band = (band_for or (lambda k, t: gate_base.screen_band(tree, base, k, t, gate.LAYOUT_SEEDS)))(key, time_relink)
    return gate_base.cycles_flag(ratio, band)


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    if shutil.which("perf") is None:  # frugal: ISS-301  fail up front, not with exit 127 mid-run
        sys.exit("pstat: perf not found on PATH")
    if len(argv) < 2 or argv[0].startswith("-"):   # --help or too few arguments: the usage line, not an IndexError
        sys.exit("usage: " + __doc__.splitlines()[0].split(": ", 1)[0])
    a, b = argv[0], argv[1]
    n = int(argv[2]) if len(argv) > 2 else 9
    eng = (engines(a), engines(b))
    old = all(e["old"] is not None for e in eng)
    if not old:
        print("old rows skipped: a runner has no old engine (BedRowBuilder)", flush=True)
    store = all(has_flag(r) for r in (a, b))   # frugal: ISS-435
    if not store:
        print("store row skipped: a runner has no --c-store", flush=True)
    skip = missing_tasks((a, b))   # frugal: ISS-483
    for t in skip:
        print(f"{t} rows skipped: a runner has no --task {t}", flush=True)
    cfg = rows(len(argv) > 3 and argv[3] == "nog1", old, store, skip)
    tree = build_tree(a)   # frugal: ISS-545  the base build tree: its cached layout band flags a cycles rise
    cpus = os.sched_getaffinity(0)
    core = pin_core(cpus)
    q = Quiet(cpus, core)
    print(f"core {core}, busy limit {q.limit:.1f} of {len(q.others)} other CPUs, best of {n}", flush=True)
    print("| corpus | row | A instr | B instr | B/A | A cycles (spread) | B cycles (spread) | B/A | busy |\n"
          "|---|---|---|---|---|---|---|---|---|")
    ledger = []   # frugal: ISS-549  one row per printed table row, appended to the gate ledger after the run
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        corp = screen_corpora(tmp)   # frugal: ISS-519, ISS-566  vitals20 / stays-vitals20 continuous feeds, then the files
        # frugal: ISS-435  hl7-2-large repeated to the size of mixed (the same bytes per row, from the same synthetic source)
        corp["hl7-2-large"] = corpus_file("hl7-2-large", tmp, corp["mixed"].stat().st_size)
        for c, path in corp.items():
            for name, args in cfg:
                if c not in row_corpora(name, EXTRACTION):
                    continue
                if reuses(args):   # frugal: ISS-435  passes derived on side A, both sides run the same count
                    args = with_passes(args, op_passes(core, a, side_args(name, args, eng[0]), path, tmp))
                res = ([], [])  # A, B (by side, so A == B also works)
                q.reset()
                for i in range(n):
                    q.wait()
                    for s in ((0, 1) if i % 2 == 0 else (1, 0)):
                        res[s].append(stat(core, (a, b)[s], side_args(name, args, eng[s]), path, tmp))
                (ai, _), (bi, _) = (best_spread([x[0] for x in r]) for r in res)
                (ac, asp), (bc, bsp) = (best_spread([x[1] for x in r]) for r in res)
                flag = cycles_check(tree, a, c, name, args, eng[0], bc / ac, core, cpus, tmp, path)   # frugal: ISS-545
                print(f"| {c} | {name} | {ai:,.0f} | {bi:,.0f} | {bi / ai:.3f} | {ac:,.0f} ({asp:,.0f}) | {bc:,.0f} ({bsp:,.0f}) "
                      f"| {bc / ac:.3f} | {q.share()} |{' ' + flag if flag else ''}", flush=True)
                ledger.append(ledger_row(c, name, (ai, bi), ((ac, asp), (bc, bsp)), q.share(), flag))
    gate_base.record_gate("pstat.py", "screen", gate_base.side_label(a), gate_base.side_label(b),   # frugal: ISS-549
                          sorted({r["row"].split("/")[0] for r in ledger}), ledger, None, note=f"best of {n}")


def ledger_row(corpus, name, instr, cycles, busy, flag):
    """frugal: ISS-549  One screen row for the gate ledger, as printed: best instructions per side, best cycles and spread per
    side, the B/A ratios; no decision (a screen states no verdict)."""
    (ai, bi), ((ac, asp), (bc, bsp)) = instr, cycles
    row = {"row": f"{corpus}/{name}", "decision": None, "a_instr": round(ai), "b_instr": round(bi), "instr_ratio": round(bi / ai, 4),
           "a_cycles": round(ac), "a_cycles_spread": round(asp), "b_cycles": round(bc), "b_cycles_spread": round(bsp),
           "cycles_ratio": round(bc / ac, 4), "busy": busy}
    if flag:
        row["flag"] = flag
    return row


if __name__ == "__main__":
    main()
