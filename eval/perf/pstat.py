"""pstat.py A_RUNNER B_RUNNER [repeats] [nog1]: perf stat (instructions:u, cycles:u) per message, two hl7core_runner builds.

Each row runs `perf stat -r 1` repeats times per side, A and B interleaved run by run (order alternating), pinned to the highest
CPU this process may run on, one thread, --budget 0; prints the best (min) and spread (max - min) per side and B/A of the bests.
Rows: new (ParsePlanExtractor) and old (BedRowBuilder) Session full-take g100 / g1, extract-bed g100 u0; nog1 drops the g1 rows.
Engine flags per runner come from engines() (step 5 A made the new Session the default); the old rows run only when both
runners still hold the old engine, else they are skipped with a note.
Before each repeat, waits (bounded, printed) until the other allowed CPUs are quiet: their instantaneous busy CPUs over a
short /proc/stat window (ISS-323) at most BUSY_FRACTION x the allowed CPUs; each row prints its worst busy share. Corpora: vitals20 (20 x
eval/benches/data/synth/vitals.hl7, built in a temp dir), mixed, waveform. Synthetic data only.
ISS-367: Quiet also measures the other CPUs' busy load during each timed pair (/proc/stat before and after); eval/perf/gate.py
discards a pair above run_limit (one CPU) and retries it after a strict quiet wait.
ISS-378: pin_core prefers a core whose SMT siblings (sysfs thread_siblings_list) are all allowed; the pre-pair wait and the
in-run check also need those siblings idle (busy_limit of the sibling set), and name the busy sibling when a pair waits or is discarded.
frugal: ISS-301, ISS-323, ISS-367, ISS-378
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SYNTH = ROOT / "eval/benches/data/synth"
BUSY_FRACTION = 0.25  # owner D5/B4: busy host = other CPUs busier than a quarter of the allowed CPUs (in CPUs)
WINDOW_S = 0.25  # one busy sample: /proc/stat jiffies over this window
MAX_WAIT_S = 120.0  # a busy host past this is measured anyway and the row is flagged noisy
CFG = [("new g100", ["--task", "full-take", "--group", "100"]),  # engine flags: engines(runner)[row engine]
       ("new g1", ["--task", "full-take", "--group", "1"]),
       ("old g100", ["--task", "full-take", "--group", "100"]),
       ("old g1", ["--task", "full-take", "--group", "1"]),
       ("bed g100", ["--task", "extract", "--extract-bed", "--group", "100", "--store-unbound=0"])]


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


def rows(nog1, old=True):
    return [c for c in CFG if not (nog1 and c[0].endswith(" g1")) and (old or engine(c[0]) != "old")]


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
    st, js = tmp / "s", tmp / "r.json"
    subprocess.run(command(core, runner, args, corpus, st, js), capture_output=True, check=True)
    v = parse_perf(st.read_text())
    n = json.loads(js.read_text())[0]["messages"]
    return v["instructions"] / n, v["cycles"] / n


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    if shutil.which("perf") is None:  # frugal: ISS-301  fail up front, not with exit 127 mid-run
        sys.exit("pstat: perf not found on PATH")
    a, b = argv[0], argv[1]
    n = int(argv[2]) if len(argv) > 2 else 9
    eng = (engines(a), engines(b))
    old = all(e["old"] is not None for e in eng)
    if not old:
        print("old rows skipped: a runner has no old engine (BedRowBuilder)", flush=True)
    cfg = rows(len(argv) > 3 and argv[3] == "nog1", old)
    cpus = os.sched_getaffinity(0)
    core = pin_core(cpus)
    q = Quiet(cpus, core)
    print(f"core {core}, busy limit {q.limit:.1f} of {len(q.others)} other CPUs, best of {n}", flush=True)
    print("| corpus | row | A instr | B instr | B/A | A cycles (spread) | B cycles (spread) | B/A | busy |\n"
          "|---|---|---|---|---|---|---|---|---|")
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        vitals20 = tmp / "vitals20.hl7"
        vitals20.write_bytes((SYNTH / "vitals.hl7").read_bytes() * 20)
        corp = {"vitals20": vitals20, "mixed": SYNTH / "mixed.hl7", "waveform": SYNTH / "waveform.hl7"}
        for c, path in corp.items():
            for name, args in cfg:
                res = ([], [])  # A, B (by side, so A == B also works)
                q.reset()
                for i in range(n):
                    q.wait()
                    for s in ((0, 1) if i % 2 == 0 else (1, 0)):
                        res[s].append(stat(core, (a, b)[s], side_args(name, args, eng[s]), path, tmp))
                (ai, _), (bi, _) = (best_spread([x[0] for x in r]) for r in res)
                (ac, asp), (bc, bsp) = (best_spread([x[1] for x in r]) for r in res)
                print(f"| {c} | {name} | {ai:,.0f} | {bi:,.0f} | {bi / ai:.3f} | {ac:,.0f} ({asp:,.0f}) | {bc:,.0f} ({bsp:,.0f}) "
                      f"| {bc / ac:.3f} | {q.share()} |", flush=True)


if __name__ == "__main__":
    main()
