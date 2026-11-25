"""Benchmark run-time reductions: tiers, size caps, warm-up, min-passes, parallel frozen phase, progress (REQ-041).

Fake runners (no benchmark subprocess) except two tiny hl7lite child runs; HL7BENCH_RESULTS_DIR points into tmp_path.
frugal: verifies REQ-041
"""
import argparse
import json
import os
import re
import subprocess
import sys
import threading
import time
from array import array
from pathlib import Path

import pytest

BENCH = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(BENCH))
import ledger  # noqa: E402
import run_bench  # noqa: E402
import summarize  # noqa: E402

_REAL_RUN_CHILD = run_bench.run_child

MSG = ("MSH|^~\\&|A|B|C|D|20240101||ADT^A01|{i}|P|2.5\rPID|1||X{i}||N\rPV1|1|I|L^1\rOBR|1||A|B|C^D\r"
       "OBX|1|NM|X||{i}")


def _ok(c, t, label, th, mb=1.0, **kw):
    r = {"schema": "hl7bench/1", "contestant": c, "version": "1", "task": t, "class": label, "threads": th,
         "messages": 5, "bytes": 9, "msgs_per_s": 1.0, "mb_per_s": mb, "p50_us": 1.0, "p99_us": 2.0,
         "peak_rss_kb": 2048, "errors": 0, "checks": {"segments": 1, "obx": 1, "values": 1},
         "prefix_checks": {"segments": 1, "obx": 1, "values": 1}, "machine": {"cpu_model": "X", "cores": 2, "os": "L"}}
    r.update(kw)
    return r


def _records(n, pad=0):
    return [MSG.format(i=i) + "|" + "z" * pad for i in range(n)]


def _write_records(path, recs):
    Path(path).write_text("\n\n".join(recs) + "\n\n", encoding="latin-1", newline="")


# ---------------------------------------------------------------- policy table
# frugal: verifies REQ-041
def test_contestant_table_and_manifest_tiers():
    m = run_bench.load_manifest()
    meta = {n: run_bench.contestant_meta(n, m) for n in (*run_bench.PY_CONTESTANTS, *m)}
    assert {n for n, v in meta.items() if v["tier"] == "measured"} == {"hl7core", "hl7core-py", *run_bench.GLUE_CONTESTANTS}
    assert {n for n, v in meta.items() if v["capped"]} == {"python-hl7", "hl7apy", "java-hapi-hl7v2"}
    assert {n for n, v in meta.items() if v["slow"]} == {"python-hl7", "hl7apy", "java-hapi-hl7v2"}
    assert {n for n, v in meta.items() if not v["warmup"]} == {"python-hl7", "hl7apy"}
    assert {n for n, v in m.items() if v.get("supports_min_passes")} == set(m)  # every external runner parses --min-passes
    assert run_bench.CAP_SYNTH_BYTES == 2_000_000 and run_bench.CAP_REAL_BYTES == 50_000_000
    a = argparse.Namespace(cap_bytes=None)
    assert run_bench.cap_for(meta["python-hl7"], True, a) == 2_000_000
    assert run_bench.cap_for(meta["python-hl7"], False, a) == 50_000_000
    assert run_bench.cap_for(meta["hl7core"], True, a) is None
    assert run_bench.cap_for(meta["python-hl7"], True, argparse.Namespace(cap_bytes=123)) == 123
    ov = run_bench.contestant_meta("x", {"x": {"cmd": "c", "max_bytes_synth": 7}})
    assert run_bench.cap_for(ov, True, a) == 7 and run_bench.cap_for(ov, False, a) == 50_000_000


# ---------------------------------------------------------------- slices and file prefixes
# frugal: verifies REQ-041
def test_slice_is_record_aligned_deterministic_and_stops_at_cap(tmp_path):
    recs = _records(40, pad=30)
    src = tmp_path / "s.hl7"
    _write_records(src, recs)
    cap = sum(len(r) for r in recs[:7]) - 1  # the 7th record is the first that reaches the cap
    a, b = tmp_path / "a.hl7", tmp_path / "b.hl7"
    assert run_bench.make_slice(src, cap, a) == a and run_bench.make_slice(src, cap, b) == b
    assert a.read_bytes() == b.read_bytes()  # deterministic
    got = run_bench.load_records(a)
    assert got == recs[:7]  # record-aligned: whole records, the first ones, stopping right after the cap is reached
    assert a.read_bytes() == ("\n\n".join(recs[:7]) + "\n\n").encode("latin-1")
    assert sum(len(r) for r in got[:-1]) < cap <= sum(len(r) for r in got)
    assert run_bench.make_slice(src, 10**9, tmp_path / "c.hl7") is None  # nothing to cut: use the original
    assert not (tmp_path / "c.hl7").exists()


# frugal: verifies REQ-041
def test_real_data_prefix_rule_bytes_and_one_file_per_thread(tmp_path):
    files = []
    for k in range(6):
        f = tmp_path / f"f{k}.hl7"
        f.write_text("x" * 100)
        files.append(f)
    assert run_bench.prefix_files(files, 250, 1) == files[:3]     # cumulative bytes >= cap
    assert run_bench.prefix_files(files, 50, 4) == files[:4]      # at least one file per thread
    assert run_bench.prefix_files(files, 250, 5) == files[:5]
    assert run_bench.prefix_files(files, 250, 6) is None          # every file needed: not capped
    assert run_bench.prefix_files(files, 10**9, 1) is None


# ---------------------------------------------------------------- harness fixture
@pytest.fixture
def env(tmp_path, monkeypatch):
    res = tmp_path / "results"
    monkeypatch.setenv("HL7BENCH_RESULTS_DIR", str(res))
    d = tmp_path / "g"
    d.mkdir()
    for k in range(2):
        (d / f"f{k}.hl7").write_text(MSG.format(i=k) + "\n\n")
    man = {"cpp-split-baseline": {"cmd": ["x"], "tier": "frozen"}, "cpp-measured": {"cmd": ["x"], "tier": "measured"}}
    monkeypatch.setattr(run_bench, "load_manifest", lambda: man)
    monkeypatch.setattr(run_bench, "DEFAULT_CALL_MODES", (1,))  # frugal: ISS-189  these tests count per-message calls (batched mode: test_bench_group.py)
    monkeypatch.setattr(run_bench, "preflight", lambda names: [])
    st = {"calls": [], "threads": [], "active": 0, "peak": 0, "groups": [], "lock": threading.Lock(), "sleep": 0.0}

    def _run(name, task, group, th):
        with st["lock"]:
            st["calls"].append((name, th))
            st["threads"].append(threading.current_thread() is threading.main_thread())
            st["groups"].append(group)
            st["active"] += 1
            st["peak"] = max(st["peak"], st["active"])
        time.sleep(st["sleep"])
        with st["lock"]:
            st["active"] -= 1

    def child(args, name, task, group, th, tmp, reuse=False):
        _run(name, task, group, th)
        return {"row": _ok(name, task, group[0], th)}, None

    def ext(args, name, spec, task, group, th, tmp, reuse=False):
        _run(name, task, group, th)
        return [{k: v for k, v in _ok(name, task, group[0], th).items() if k != "threads"}]

    monkeypatch.setattr(run_bench, "run_child", child)
    monkeypatch.setattr(run_bench, "run_external", ext)
    st["path"] = res / "phi_ledger.jsonl"

    def go(*extra, names=("cpp-measured", "python-hl7", "cpp-split-baseline")):
        for k in ("calls", "threads", "groups"):
            st[k].clear()
        argv = ["--group", "g", str(d), "--task", "tokenize", "--threads", "3", "--contestants", *names, *extra,
                "--ledger", str(st["path"])]
        assert run_bench.main(argv) == 0
        return list(st["calls"])

    go.st, go.dir, go.res, go.man = st, d, res, man
    return go


def _copy_without(src, dst, drop):
    for r in ledger.read(src):
        if not drop(r):
            ledger.append(dst, r)


# ---------------------------------------------------------------- tier selection
# frugal: verifies REQ-041
def test_tiers_frozen_skipped_when_current_measured_always(env, capsys):
    assert len(env()) == 6
    assert "tier: measured 2, frozen 4 to run, 0 skipped (current)" in capsys.readouterr().out
    assert sorted(env()) == [("cpp-measured", 1), ("cpp-measured", 2)]  # measured again, frozen current
    assert "tier: measured 2, frozen 0 to run, 4 skipped (current)" in capsys.readouterr().out
    assert len(ledger.read(env.st["path"])) == 8


# frugal: verifies REQ-041
def test_tiers_frozen_runs_when_row_missing_or_only_skipped(env, tmp_path, capsys):
    env()
    cp = tmp_path / "copy.jsonl"
    _copy_without(env.st["path"], cp, lambda r: r["contestant"] == "python-hl7" and r["threads"] == 2)
    env.st["path"] = cp
    assert sorted(env()) == [("cpp-measured", 1), ("cpp-measured", 2), ("python-hl7", 2)]
    capsys.readouterr()
    # a current skipped row does not count as current
    ledger.append(cp, {**ledger.current(ledger.read(cp))[0], "contestant": "python-hl7", "threads": 1,
                       "skipped": True, "skip_reason": "failed"})
    assert ("python-hl7", 1) in env()


# frugal: verifies REQ-041
def test_tiers_all_forces_frozen_and_refresh_keeps_s2_semantics(env):
    env()
    assert len(env("--all")) == 6
    assert sorted(env("--refresh", "python-hl7")) == [("python-hl7", 1), ("python-hl7", 2)]
    assert sorted(env("--resume")) == []
    with pytest.raises(SystemExit):
        env("--all", "--resume")


# frugal: verifies REQ-041
def test_tiers_capped_frozen_contestant_is_current_under_its_slice_id(env):
    """python-hl7's rows carry the capped stream's corpus_id; a rerun must look them up by that id, not the full one."""
    env("--cap-bytes", "5")  # one file already reaches 5 bytes: the t=1 stream is capped, the t=2 stream is not
    cur = {(r["contestant"], r["threads"]): r for r in ledger.current(ledger.read(env.st["path"]))}
    assert cur[("python-hl7", 1)]["capped_bytes"] == 5 and cur[("python-hl7", 1)]["stream_files"] == 1
    assert cur[("python-hl7", 2)]["capped_bytes"] is None and cur[("python-hl7", 2)]["stream_files"] == 2
    assert cur[("python-hl7", 1)]["corpus_id"] != cur[("cpp-measured", 1)]["corpus_id"]
    assert sorted(env("--cap-bytes", "5")) == [("cpp-measured", 1), ("cpp-measured", 2)]


# ---------------------------------------------------------------- capped rows
# frugal: verifies REQ-041
def test_capped_row_carries_cap_and_does_not_supersede_a_full_row(env):
    full_id = ledger.corpus_id("g", *run_bench._identity(sorted(env.dir.iterdir())))
    ledger.append(env.st["path"], {**_ok("python-hl7", "tokenize", "g", 1, 9.0, machine=run_bench.machine_info()),
                                   "corpus_id": full_id,
                                   "stream_files": 2, "stream_bytes": run_bench._identity(sorted(env.dir.iterdir()))[1]})
    env("--cap-bytes", "5", "--refresh", "python-hl7")
    rows = [r for r in ledger.current(ledger.read(env.st["path"])) if r["contestant"] == "python-hl7" and r["threads"] == 1]
    assert len(rows) == 2  # the full row stays current beside the capped one
    cap = next(r for r in rows if r.get("capped_bytes"))
    assert cap["capped_bytes"] == 5 and cap["corpus_id"] != full_id
    assert cap["corpus_id"] == ledger.corpus_id("g", cap["stream_files"], cap["stream_bytes"]) and cap["stream_files"] == 1
    assert next(r for r in rows if not r.get("capped_bytes"))["mb_per_s"] == 9.0
    # the runner was given the one-file stream
    assert len(env.st["groups"][0][2]) == 1


# frugal: verifies REQ-041
def test_capped_synthetic_class_runs_on_a_slice_file(env, monkeypatch, tmp_path):
    src = tmp_path / "wave.hl7"
    recs = _records(30, pad=20)
    _write_records(src, recs)
    monkeypatch.setattr(run_bench, "SYNTH_DIR", tmp_path)  # the file counts as a synthetic class
    seen = []

    def child(args, name, task, group, th, tmp, reuse=False):
        seen.append((name, group[2], Path(group[2][0]).read_bytes() if name == "python-hl7" else None))
        return {"row": _ok(name, task, group[0], th)}, None

    monkeypatch.setattr(run_bench, "run_child", child)
    cap = sum(len(r) for r in recs[:5])
    assert run_bench.main(["--corpus", str(src), "--task", "tokenize", "--threads", "1", "--contestants", "hl7lite",
                           "python-hl7", "--cap-bytes", str(cap), "--ledger", str(env.res / "x.jsonl")]) == 0
    full = dict((n, f) for n, f, _ in seen)["hl7lite"]
    assert full == [src]  # an uncapped contestant reads the file itself
    sl = next(b for n, f, b in seen if n == "python-hl7")
    assert sl == ("\n\n".join(recs[:5]) + "\n\n").encode("latin-1")
    rows = {r["contestant"]: r for r in ledger.read(env.res / "x.jsonl")}
    assert rows["python-hl7"]["capped_bytes"] == cap and rows["python-hl7"]["stream_bytes"] == len(sl)
    assert rows["python-hl7"]["corpus_id"] != rows["hl7lite"]["corpus_id"] and rows["hl7lite"]["capped_bytes"] is None


# ---------------------------------------------------------------- compare / summarize
def _cmp_rows(prefix_capped):
    full = _ok("hl7lite", "extract", "wave", 1, checks={"segments": 900, "obx": 300, "values": 3000},
               messages=100, prefix_checks={"segments": 30, "obx": 10, "values": 100})
    cap = _ok("python-hl7", "extract", "wave", 1, checks={"segments": 90, "obx": 30, "values": 300},
              messages=10, capped_bytes=2_000_000, prefix_checks=prefix_capped)
    return [full, cap]


# frugal: verifies REQ-041
def test_compare_excludes_capped_totals_but_compares_prefix_checks():
    assert run_bench.compare(_cmp_rows({"segments": 30, "obx": 10, "values": 100})) == []
    bad = run_bench.compare(_cmp_rows({"segments": 31, "obx": 10, "values": 100}))
    assert [(m["scope"], m["check"]) for m in bad] == [("prefix100", "segments")]
    # the same totals on an uncapped row of the same message count would be a full-stream mismatch
    rows = _cmp_rows({"segments": 30, "obx": 10, "values": 100})
    rows[1].pop("capped_bytes")
    rows[1]["messages"] = 100
    assert {m["scope"] for m in run_bench.compare(rows)} == {"full"}


# frugal: verifies REQ-041
def test_summarize_cross_section_excludes_capped_and_still_compares_prefix():
    rows = _cmp_rows({"segments": 31, "obx": 10, "values": 100})
    md = "\n".join(summarize.cross_section(rows, None))
    assert "Subset and capped contestants" in md and "`python-hl7`" in md
    assert "| extract | wave | segments |" not in md.split("Disagreements:")[1].split("### Prefix")[0]  # totals not compared
    assert "DISAGREE" in md  # the prefix still is
    ok = "\n".join(summarize.cross_section(_cmp_rows({"segments": 30, "obx": 10, "values": 100}), None))
    assert "DISAGREE" not in ok


@pytest.fixture
def hl7lite_baseline(monkeypatch):
    """The hl7lite 0.2.0 baseline checkout from tools/hl7lite_ref.sh, bound as HL7LITE_REF (run_bench._check_ref)."""
    r = subprocess.run([str(Path(run_bench.ROOT) / "tools" / "hl7lite_ref.sh"), "0.2.0"], capture_output=True, text=True)
    if r.returncode:
        pytest.fail(f"hl7lite_ref.sh 0.2.0: {r.stderr.strip()[-300:]}")
    path = r.stdout.strip().splitlines()[-1]
    monkeypatch.setenv("HL7LITE_REF", path)
    monkeypatch.syspath_prepend(path)
    for m in [m for m in sys.modules if m == "hl7lite" or m.startswith("hl7lite.")]:
        monkeypatch.delitem(sys.modules, m)
    return path


# frugal: verifies REQ-041
def test_capped_prefix_checks_equal_uncapped_for_the_same_class(tmp_path, hl7lite_baseline):
    recs = _records(160, pad=10)
    src = tmp_path / "wave.hl7"
    _write_records(src, recs)
    cap = sum(len(r) for r in recs[:105])  # the slice holds the 100-record prefix bound (and more), not everything
    sl = run_bench.make_slice(src, cap, tmp_path / "slice.hl7")
    assert sl is not None and len(run_bench.load_records(sl)) == 105
    out = {}
    for tag, f in (("full", src), ("capped", sl)):
        lst = run_bench.write_list(tag, [f], tmp_path)
        o = tmp_path / f"{tag}.json"
        run_bench.child_run(argparse.Namespace(contestant="hl7lite", task="extract", corpus=None, corpus_list=str(lst),
                                               label="wave", threads=1, budget=0, min_passes=1, out=str(o)))
        out[tag] = json.loads(o.read_text())["row"]
    assert out["full"]["prefix_checks"] == out["capped"]["prefix_checks"]
    assert out["full"]["checks"] != out["capped"]["checks"] and out["full"]["messages"] == 160
    out["capped"]["capped_bytes"], out["capped"]["contestant"] = cap, "python-hl7"
    assert run_bench.compare([out["full"], out["capped"]]) == []


# ---------------------------------------------------------------- warm-up and pass rule (child_run)
@pytest.fixture
def child(tmp_path, monkeypatch):
    f = tmp_path / "a.hl7"
    _write_records(f, _records(3))
    lst = run_bench.write_list("a", [f], tmp_path)
    monkeypatch.setitem(run_bench.MAKERS, "hl7lite", lambda task: (lambda m: (1, 0, None)))
    st = {"n": 0, "script": []}

    def fake_pass(paths, pool, deadline):
        i = st["n"]
        st["n"] += 1
        wall, complete = st["script"][i] if i < len(st["script"]) else st["script"][-1]
        return (wall, 3, 1, 3, 0, array("d", [1e-5] * 3), 3, 100, complete, [])

    monkeypatch.setattr(run_bench, "stream_pass", fake_pass)

    def go(script, **kw):
        st["n"], st["script"] = 0, script
        o = tmp_path / "o.json"
        ns = dict(contestant="hl7lite", task="tokenize", corpus=None, corpus_list=str(lst), label="a", threads=1,
                  budget=100.0, out=str(o))
        ns.update(kw)
        run_bench.child_run(argparse.Namespace(**ns))
        return json.loads(o.read_text())["row"], st["n"]

    return go


# frugal: verifies REQ-041
def test_no_warmup_skips_the_separate_pass(child):
    row, calls = child([(2.5, True)], no_warmup=True, min_passes=1)
    assert calls == 1 and row["passes"] == 1 and row["warmup_skipped"] is True
    row, calls = child([(2.5, True)], no_warmup=False, min_passes=1)
    assert calls == 2 and row["passes"] == 1 and row["warmup_skipped"] is False


# frugal: verifies REQ-041
def test_cut_warmup_pass_is_the_single_measured_pass(child):
    row, calls = child([(0.5, False)])
    assert calls == 1 and row["passes"] == 1 and row["msgs_subset"] is True and row["warmup_skipped"] is True
    row, calls = child([(0.5, False)], no_warmup=True)  # no warm-up: the first pass is cut, as before
    assert calls == 1 and row["passes"] == 1 and row["msgs_subset"] is True


# frugal: verifies REQ-041
def test_min_passes_rule(child):
    row, calls = child([(2.5, True)], min_passes=1)
    assert row["passes"] == 1 and calls == 2  # warm-up + one pass: >= 1 pass and >= 2 s
    row, calls = child([(2.5, True)], min_passes=3)
    assert row["passes"] == 3 and calls == 4
    row, calls = child([(2.5, True)])  # attribute absent: default 3
    assert row["passes"] == 3
    row, calls = child([(0.25, True)], min_passes=1, budget=1.0)  # < 2 s timed: keep going until the budget
    assert row["passes"] == 4


# frugal: verifies ISS-187
def test_budget_zero_has_no_time_stop_so_counts_do_not_depend_on_speed(child, tmp_path, monkeypatch):
    """budget 0: exactly min_passes whole passes however slow the build is (no 2 s rule, no deadline cut)."""
    row, calls = child([(500.0, True)], budget=0, min_passes=2, no_warmup=True)
    assert row["passes"] == 2 and calls == 2 and row["msgs_subset"] is False
    f = tmp_path / "slow.hl7"  # real passes with a slow record function: the whole stream is still processed
    _write_records(f, _records(12))
    monkeypatch.undo()  # drop the fixture's fake stream_pass: real passes below
    monkeypatch.setitem(run_bench.MAKERS, "hl7lite", lambda task: (lambda m: (time.sleep(0.05), (1, 0, None))[1]))
    o = tmp_path / "o.json"
    run_bench.child_run(argparse.Namespace(contestant="hl7lite", task="tokenize", corpus=None, corpus_list=str(
        run_bench.write_list("s", [f], tmp_path)), label="s", threads=1, budget=0, min_passes=1, no_warmup=True, out=str(o)))
    r = json.loads(o.read_text())["row"]
    assert r["messages"] == 12 and r["passes"] == 1 and r["msgs_subset"] is False


# ---------------------------------------------------------------- flags handed to runners
class _Rec:
    def __init__(self):
        self.cmds = []

    def __call__(self, cmd, core=None, **kw):
        self.cmds.append(list(cmd))
        return subprocess.CompletedProcess(cmd, 1, b"", b"")


# frugal: verifies REQ-041
def test_python_child_gets_no_warmup_and_min_passes_by_policy(monkeypatch, tmp_path):
    rec = _Rec()
    monkeypatch.setattr(run_bench, "_launch", rec)
    lst = tmp_path / "l.list"
    lst.write_text("")
    g = ("g", lst, [])
    args = argparse.Namespace(budget=1.0, min_passes=3)
    for name in ("hl7lite", "python-hl7", "hl7apy"):
        run_bench.run_child(args, name, "tokenize", g, 1, tmp_path)
    lite, phl7, apy = rec.cmds
    assert "--no-warmup" not in lite and lite[lite.index("--min-passes") + 1] == "3"
    for c in (phl7, apy):
        assert "--no-warmup" in c and c[c.index("--min-passes") + 1] == "1"


# frugal: verifies REQ-041
def test_external_gets_min_passes_only_when_supported(monkeypatch, tmp_path):
    rec = _Rec()
    monkeypatch.setattr(run_bench, "_launch", rec)
    lst = tmp_path / "l.list"
    lst.write_text("")
    g = ("g", lst, [tmp_path / "f.hl7"])
    args = argparse.Namespace(budget=1.0, min_passes=3)
    base = {"cmd": ["prog", "--task", "{task}"]}
    run_bench.run_external(args, "a", {**base, "supports_min_passes": True, "slow": True}, "tokenize", g, 1, tmp_path)
    run_bench.run_external(args, "b", {**base, "supports_min_passes": True}, "tokenize", g, 1, tmp_path)
    run_bench.run_external(args, "c", {**base, "slow": True}, "tokenize", g, 1, tmp_path)  # slow but no support
    a, b, c = rec.cmds
    assert a[-2:] == ["--min-passes", "1"] and b[-2:] == ["--min-passes", "3"] and "--min-passes" not in c
    java = run_bench.load_manifest()["java-hapi-hl7v2"]
    assert java["supports_min_passes"] and "--min-passes" not in java["cmd"]


# ---------------------------------------------------------------- parallel frozen phase
# frugal: verifies REQ-041
def test_parallel_phase_frozen_single_thread_first_parent_only_writes(env, monkeypatch):
    env.st["sleep"] = 0.05
    writers = []
    real = run_bench.append_ledger
    monkeypatch.setattr(run_bench, "append_ledger",
                        lambda ctx, rows: (writers.append(threading.current_thread() is threading.main_thread()),
                                           real(ctx, rows))[1])
    names = ("cpp-measured", "python-hl7", "hl7apy", "cpp-split-baseline")
    env("--parallel", "3", names=names)
    rows = ledger.read(env.st["path"])
    assert len(rows) == 8 and all(writers) and len(writers) == 8
    first = rows[:3]
    assert {(r["contestant"], r["threads"]) for r in first} == {("python-hl7", 1), ("hl7apy", 1), ("cpp-split-baseline", 1)}
    assert all(r["threads"] == 1 and r["contestant"] != "cpp-measured" for r in first)
    rest = [(r["contestant"], r["threads"]) for r in rows[3:]]  # measured phase in plan order, alone and sequential
    assert rest == [("cpp-measured", 1), ("cpp-measured", 2), ("python-hl7", 2), ("hl7apy", 2), ("cpp-split-baseline", 2)]
    assert env.st["peak"] >= 2  # the frozen rows overlapped
    assert not any(env.st["threads"][:3])  # run in worker threads; the parent only collects


# frugal: verifies REQ-041
def test_parallel_one_is_sequential_in_plan_order(env):
    calls = env("--parallel", "1", names=("hl7lite", "python-hl7", "hl7apy"))
    assert calls == [("hl7lite", 1), ("hl7lite", 2), ("python-hl7", 1), ("python-hl7", 2), ("hl7apy", 1), ("hl7apy", 2)]
    assert env.st["peak"] == 1 and all(env.st["threads"])


# frugal: verifies REQ-041
def test_parallel_not_used_without_a_ledger(env, tmp_path):
    out = tmp_path / "r.json"
    argv = ["--group", "g", str(env.dir), "--task", "tokenize", "--threads", "3", "--contestants", "hl7lite",
            "python-hl7", "hl7apy", "--out", str(out), "--parallel", "4"]
    assert run_bench.main(argv) == 0
    assert [c for c in env.st["calls"]] == [("hl7lite", 1), ("hl7lite", 2), ("python-hl7", 1), ("python-hl7", 2),
                                           ("hl7apy", 1), ("hl7apy", 2)]
    assert all(env.st["threads"]) and not env.st["path"].exists()


# frugal: verifies REQ-041
def test_children_are_pinned_to_the_requested_core():
    cores = sorted(os.sched_getaffinity(0))
    code = "import os;print(sorted(os.sched_getaffinity(0)))"
    for core in {cores[0], cores[-1]}:
        p = run_bench._launch([sys.executable, "-I", "-c", code], core=core, capture_output=True, text=True)
        assert p.stdout.strip() == str([core])
    p = run_bench._launch([sys.executable, "-I", "-c", code], capture_output=True, text=True)
    assert p.stdout.strip() == str(cores)  # no pin: unchanged
    run_bench._PIN.core = cores[-1]  # the worker-thread route used by run_child / run_external
    try:
        p = run_bench._launch([sys.executable, "-I", "-c", code], capture_output=True, text=True)
    finally:
        run_bench._PIN.core = None
    assert p.stdout.strip() == str([cores[-1]])


# frugal: verifies REQ-041
def test_sequential_single_thread_rows_are_pinned_multi_thread_rows_not(env, monkeypatch):
    # owner 2026-11-17 (SPEC.md "Parallel frozen phase"): a sequential single-thread row is pinned like a parallel worker's
    monkeypatch.setattr(run_bench, "run_child", _REAL_RUN_CHILD)
    seen = []

    def fake_run(cmd, **kw):
        if "--child" in cmd:
            seen.append((cmd[cmd.index("--threads") + 1], getattr(run_bench._PIN, "core", None), "preexec_fn" in kw))
        return subprocess.CompletedProcess(cmd, 1, b"", b"")

    monkeypatch.setattr(run_bench.subprocess, "run", fake_run)
    env(names=("python-hl7",))
    core = min(os.sched_getaffinity(0))
    assert run_bench.sequential_core() == core
    assert ("1", core, True) in seen
    assert [s for s in seen if s[0] != "1"] and all(s[1:] == (None, False) for s in seen if s[0] != "1")
    assert getattr(run_bench._PIN, "core", None) is None  # released after the loop


# frugal: verifies REQ-041
def test_parallel_workers_take_distinct_cores_round_robin(monkeypatch):
    cores = sorted(os.sched_getaffinity(0))
    seen, lock = [], threading.Lock()

    def one(a, manifest, name, task, group, th, tmp):
        with lock:
            seen.append(run_bench._PIN.core)
        time.sleep(0.05)
        return [name]

    monkeypatch.setattr(run_bench, "run_one", one)
    got = []
    items = [("c%d" % i, "tokenize", "g", 1) for i in range(6)]
    run_bench.run_parallel(None, {}, items, {"g": "g"}, "tmp", 2, lambda t, rows: got.append(t))
    assert sorted(got) == sorted(items)
    assert set(seen) <= set(cores) and len(set(seen)) == min(2, len(cores))
    assert getattr(run_bench._PIN, "core", None) is None   # the main thread never pinned (attribute absent when this test runs alone)


# ---------------------------------------------------------------- progress
# frugal: verifies REQ-041
def test_progress_suffix_format(monkeypatch):
    monkeypatch.setattr(run_bench, "_T0", [100.0])
    assert run_bench.progress_suffix(3.24, now=165.9) == " [elapsed 3.2s, total 1m 5s]"
    assert run_bench.progress_suffix(0.04, now=100.0) == " [elapsed 0.0s, total 0m 0s]"
    assert run_bench.fmt_total(3725) == "62m 5s"


# frugal: verifies REQ-041
def test_progress_lines_wall_time_and_row_count(env, capsys):
    env()
    out = capsys.readouterr().out.splitlines()
    res = [ln for ln in out if re.match(r"^(cpp-measured|python-hl7|cpp-split-baseline) tokenize g t=\d: ", ln)]
    assert len(res) == 6
    assert all(re.search(r" \[elapsed \d+\.\ds, total \d+m \d+s\]$", ln) for ln in res)
    assert any(re.match(r"^ledger phi_ledger.jsonl: appended 6 rows for 6 combinations", ln) for ln in out)
    assert re.match(r"^wall time: \d+m \d+s$", out[-1])
    assert not any("elapsed" in json.dumps(r) for r in ledger.read(env.st["path"]))  # log only, never a row


# frugal: verifies REQ-042
def test_slow_marker_registered_and_excluded_by_default():
    import tomllib
    cfg = tomllib.loads((BENCH.parent.parent / "pyproject.toml").read_text())["tool"]["pytest"]["ini_options"]
    assert any(m.startswith("slow:") for m in cfg["markers"])
    assert "not slow" in cfg["addopts"]


@pytest.mark.usefixtures("bench_trees")  # frugal: ISS-537
def test_cpp_hl7core_full_task_matches_extract_counts(tmp_path):
    """frugal: verifies ISS-139. The C++ hl7core runner runs `full` (bed-centric builder) and reports the same lexical counts as extract."""
    exe = BENCH.parent.parent / "build" / "release" / "eval" / "benches" / "runners" / "hl7core" / "hl7core_runner"
    if not exe.exists():
        pytest.skip("hl7core_runner not built")
    spec = run_bench.load_manifest()["hl7core"]
    assert "full" in spec["tasks"] and "full" not in run_bench.PY_META.get("hl7core", {})
    src = BENCH / "corpus" / "vitals.hl7"
    if not src.exists():
        pytest.skip("bench corpus not generated")
    f = tmp_path / "v.hl7"
    head = src.read_bytes()[:200_000]
    f.write_bytes(head[:head.rfind(b"MSH|")])  # whole records only
    lst = run_bench.write_list("g", [f], tmp_path)
    a = argparse.Namespace(budget=0, min_passes=1)  # frugal: ISS-327  counts only
    rows = {t: run_bench.run_external(a, "hl7core", spec, t, ("g", lst, [f]), 1, tmp_path)[0] for t in ("extract", "full")}
    assert not rows["full"].get("skipped"), rows["full"]
    assert rows["full"]["checks"] == rows["extract"]["checks"] and rows["full"]["checks"]["obx"] > 0
    # frugal: verifies ISS-228  Session rows/msg per kind (full) next to the extract-bed rows/msg, same corpus
    errs = {}
    for name, extra in (("full", []), ("bed", ["--extract-bed"])):
        task = "full" if name == "full" else "extract"
        p = subprocess.run([str(exe), "--task", task, *extra, "--corpus", str(f), "--budget", "0", "--out", str(tmp_path / f"{name}.json")],
                           capture_output=True, text=True, timeout=120)
        errs[name] = p.stderr
    # counts sum every pass (labelled all-pass; a multiple of the corpus), rows/msg is the comparable figure
    n = f.read_bytes().count(b"MSH|")
    sess = re.search(r"^session: all-pass msgs=(\d+) rows=(\d+) rows/msg=([\d.]+)$", errs["full"], re.M)
    assert sess and int(sess[1]) % n == 0 and int(sess[1]) >= n and int(sess[2]) > 0
    assert re.search(r"^session kind \w+: all-pass rows=\d+ rows/msg=[\d.]+$", errs["full"], re.M)
    bed = re.search(r"^extract-bed: (?:store_unbound=\d )?all-pass msgs=(\d+) rows=\d+ rows/msg=[\d.]+ ", errs["bed"], re.M)
    assert bed and int(bed[1]) % n == 0
    assert re.search(r"^extract-bed shape: all-pass float rows=\d+ list rows=\d+$", errs["bed"], re.M)


# frugal: verifies ISS-534
@pytest.mark.usefixtures("bench_trees")  # frugal: ISS-537
def test_cpp_hl7core_full_passes_each_start_from_no_adt_state(tmp_path):
    """F-T1: the worker's Session is reset at each pass start (warm-up included), so every pass stores the first pass's visit_to_bed rows
    and none is stale: all-pass rows = (passes + 1) x the rows of a 1-pass run's (1 + 1) passes / 2."""
    root = BENCH.parent.parent
    exe = next((p for p in (root / "build" / "release" / "eval" / "benches" / "runners" / "hl7core" / "hl7core_runner",
                            root / "build" / "eval" / "benches" / "runners" / "hl7core" / "hl7core_runner") if p.exists()), None)
    src = BENCH / "data" / "synth_churn" / "vitals.hl7"
    if exe is None or not src.exists():
        pytest.skip("hl7core_runner or the synth_churn set not available")
    f = tmp_path / "v.hl7"
    head = src.read_bytes()[:200_000]
    f.write_bytes(head[:head.rfind(b"MSH|")])  # whole records only

    def vtb(passes):
        p = subprocess.run([str(exe), "--task", "full", "--corpus", str(f), "--budget", "0", "--min-passes", str(passes), "--no-check",
                            "--threads", "1", "--out", str(tmp_path / "o.json")], capture_output=True, text=True, timeout=120)
        m = re.search(r"^session visit_to_bed: all-pass rows=(\d+) stale=(\d+)$", p.stderr, re.M)
        assert m, p.stderr[-300:]
        return int(m[1]), int(m[2])

    (r1, s1), (r3, s3) = vtb(1), vtb(3)   # each run: one warm-up pass + `passes` measured ones
    assert r1 > 0 and r1 % 2 == 0 and s1 == 0 and s3 == 0
    assert r3 == 4 * (r1 // 2)


# frugal: verifies ISS-534
def test_file_job_runs_the_contestant_reset_once_per_pass_and_process(tmp_path, monkeypatch):
    f = tmp_path / "a.hl7"
    f.write_bytes(b"MSH|^~\\&|S|H|R|H|20300101000010-0500||ORU^R01|1|P|2.3\rPID|1|M1\r")
    calls = []
    monkeypatch.setattr(run_bench, "_BEGIN_FN", lambda: calls.append(1))
    monkeypatch.setattr(run_bench, "_FN", lambda m: (1, 0, 0))
    monkeypatch.setattr(run_bench, "_COUNT_FN", None)
    monkeypatch.setattr(run_bench, "_FLUSH_FN", None)
    monkeypatch.setattr(run_bench, "_SEEN_PASS", [None])
    for pid in (1, 1, 2, 2, 3):
        run_bench._file_job((str(f), float("inf"), False, 0, pid))
    run_bench._file_job((str(f), float("inf"), False, 0))   # no pass id: no reset
    assert len(calls) == 3
    _hl7core_py_ready()
    assert callable(run_bench._make_hl7core_py("full").begin_pass)


def _hl7core_py_ready():
    hc = pytest.importorskip("hl7core")
    if not hasattr(getattr(hc, "Session", None), "add_list"):
        pytest.skip("hl7core without Session.add_list (reinstall bindings/python)")


# frugal: verifies ISS-138
def test_hl7core_py_full_batches_and_counts_like_tokenize():
    """full = add per message, take + row dicts every _TAKE_EVERY: no error across take boundaries, lexical counts as
    tokenize (taken untimed; values None, as every Python full row), and a take really happens inside the run."""
    _hl7core_py_ready()
    recs = []
    for c in ("adt", "vitals", "waveform"):
        src = BENCH / "corpus" / f"{c}.hl7"
        if not src.exists():
            pytest.skip("bench corpus not generated")
        head = src.read_bytes()[:150_000].decode("latin-1")
        recs += [r for r in run_bench.MSG_SEP.split(head[:head.rfind("MSH|")]) if r.strip("\r\n")]
    recs = [r.strip("\r\n") for r in recs] * (run_bench._TAKE_EVERY // len(recs) + 2)
    full = run_bench.MAKERS["hl7core-py"]("full-rows")
    assert len(recs) > run_bench._TAKE_EVERY
    # ISS-150: the timed call reports no counts (they are taken outside the timer by _lexical_counts)
    assert [full(r) for r in recs] == [run_bench._NO_COUNTS] * len(recs)
    # ISS-156: columnar full: no error across flush boundaries, a rejected message in a flushed group raises once
    col = run_bench.MAKERS["hl7core-py"]("full")
    assert [col(r) for r in recs] == [run_bench._NO_COUNTS] * len(recs)
    col = run_bench.MAKERS["hl7core-py"]("full")  # fresh: no pending group
    bad = [recs[0]] * (run_bench._TAKE_EVERY + 7) + ["garbage"] + [recs[0]] * 3  # n % 512 != 0, one bad message
    run_bench._EXTRA_ERRS[0] = 0
    for r in bad:
        col(r)
    assert run_bench._EXTRA_ERRS[0] == 0 and col.flush() == 1  # the bad one sits in the trailing group: counted per message
    assert col.flush() == 0
    run_bench._EXTRA_ERRS[0] = 0


# frugal: verifies ISS-138
def test_hl7core_py_full_smoke_run(tmp_path):
    """Bench smoke: the hl7core-py full child runs a small slice end to end, no errors, same checks as tokenize."""
    _hl7core_py_ready()
    src = BENCH / "corpus" / "vitals.hl7"
    if not src.exists():
        pytest.skip("bench corpus not generated")
    f = tmp_path / "v.hl7"
    head = src.read_bytes()[:200_000]
    f.write_bytes(head[:head.rfind(b"MSH|")])
    lst = run_bench.write_list("g", [f], tmp_path)
    a = argparse.Namespace(budget=0, min_passes=1)
    rows = {}
    for t in ("tokenize", "full", "full-rows"):
        d, skip = run_bench.run_child(a, "hl7core-py", t, ("g", lst, [f]), 1, tmp_path)
        assert skip is None, skip
        rows[t] = d["row"]
    for t in ("full", "full-rows"):  # frugal: verifies ISS-156
        assert rows[t]["errors"] == 0, rows[t]
        assert rows[t]["checks"] == rows["tokenize"]["checks"] and rows[t]["checks"]["obx"] > 0
        assert rows[t]["msgs_per_s"] > 0


# frugal: verifies ISS-156
def test_hl7core_py_columnar_full_counts_errors_per_message_and_flushes_tail(tmp_path):
    """One rejected message in a stream whose length is not a multiple of _TAKE_EVERY: err=1 (not per group), and the
    trailing partial group is processed (rows of every message reach the session)."""
    _hl7core_py_ready()
    src = BENCH / "corpus" / "vitals.hl7"
    if not src.exists():
        pytest.skip("bench corpus not generated")
    parts = ["MSH|" + x for x in src.read_text(encoding="latin-1").split("MSH|")[1:run_bench._TAKE_EVERY + 41]]
    parts = parts[:100] + ["MSH|^~\\&|a|b|c|d|20240102030405||ADT^A01|X1|P|2.3\n"] + parts[100:]  # missing_pid: rejected
    recs = [x.strip("\r\n") for x in parts]
    assert len(recs) % run_bench._TAKE_EVERY != 0
    f = tmp_path / "v.hl7"
    f.write_text("".join(parts), encoding="latin-1")
    lst = run_bench.write_list("g", [f], tmp_path)
    a = argparse.Namespace(budget=0, min_passes=1)
    d, skip = run_bench.run_child(a, "hl7core-py", "full", ("g", lst, [f]), 1, tmp_path)
    assert skip is None, skip
    assert d["row"]["errors"] == 1 and d["row"]["messages"] == len(run_bench.load_records(str(f)))  # every message processed, tail included
    fn = run_bench._make_hl7core_py("full")
    for r in recs[:7]:
        fn(r)
    assert fn.flush() == 0  # a partial group is flushed and leaves nothing pending
    assert fn.flush() == 0


# frugal: verifies ISS-157
def test_work_runs_the_first_record_even_past_the_deadline(monkeypatch):
    """A pass whose budget the untimed file read used up still measures one record (no empty pass: IndexError, w = 0)."""
    monkeypatch.setattr(run_bench, "_FN", lambda m: (1, 0, None))
    seg, _, _, errs, times, done = run_bench._work(["a", "b", "c"], 0, 3, deadline=0.0)
    assert (seg, errs, len(times), done) == (1, 0, 1, 1)


# frugal: verifies ISS-157
def test_hl7core_py_scan_tasks_group_counts_and_errors_like_the_cpp_runner(tmp_path):
    """tokenize / extract = grouped hl7core.scan calls: one unparsable message in a stream that is not a multiple of
    _TAKE_EVERY is err=1, the trailing group is processed, and the checks are the lexical counts of the parsed messages
    (values on extract only), in the prefix checks too."""
    _hl7core_py_ready()
    if not hasattr(pytest.importorskip("hl7core"), "scan"):
        pytest.skip("hl7core without scan (reinstall bindings/python)")
    src = BENCH / "corpus" / "lab.hl7"
    if not src.exists():
        pytest.skip("bench corpus not generated")
    good = run_bench.load_records(str(src))[:run_bench._TAKE_EVERY + 41]
    recs = good[:100] + ["garbage"] + good[100:]
    assert len(recs) % run_bench._TAKE_EVERY != 0
    f = tmp_path / "l.hl7"
    f.write_text("\n\n".join(recs) + "\n", encoding="latin-1")
    assert run_bench.load_records(str(f)) == recs
    seg = sum(run_bench._lexical_counts(r)[0] for r in good)
    obx = sum(run_bench._lexical_counts(r)[1] for r in good)
    val = sum(1 + v.count("~") + v.count("^") for r in good for s in r.replace("\n", "\r").split("\r")
              if s[:4] == "OBX|" for v in [(s.split("|", 6) + [""] * 6)[5]] if v)
    lst = run_bench.write_list("g", [f], tmp_path)
    a = argparse.Namespace(budget=0, min_passes=1)
    for t in ("tokenize", "extract-scan", "extract"):  # frugal: verifies ISS-172  extract (ParsePlanExtractor glue) reports the same lexical counts
        d, skip = run_bench.run_child(a, "hl7core-py", t, ("g", lst, [f]), 1, tmp_path)
        assert skip is None, skip
        row = d["row"]
        want = {"segments": seg, "obx": obx, "values": val if t != "tokenize" else None}
        assert row["errors"] == 1 and row["messages"] == len(recs), (t, row)
        assert row["checks"] == want and row["prefix_checks"]["segments"] > 0, (t, row)
    assert run_bench._GROUP[0] == 1  # frugal: verifies ISS-166  per message by default: counts returned by the call, a reject raises
    fn = run_bench._make_hl7core_py("extract-scan")
    assert sum(fn(r)[0] for r in good[:7]) == sum(run_bench._lexical_counts(r)[0] for r in good[:7])
    with pytest.raises(ValueError):
        fn("garbage")
    assert run_bench._drain_counts() == (0, 0, 0) and fn.batch(good[:7] + ["garbage"]) == 1  # a group: counts drained
    assert run_bench._drain_counts()[0] == sum(run_bench._lexical_counts(r)[0] for r in good[:7])
    assert fn.batch([]) == 0 and run_bench._drain_counts() == (0, 0, 0)  # nothing left pending


# ---------------------------------------------------------------- wall cap and short-stream prefix (ISS-352, ISS-366)
def _py_hl7_child(tmp_path, n, monkeypatch, factor=None, pad=0):
    pytest.importorskip("hl7")
    f = tmp_path / "w.hl7"
    _write_records(f, _records(n, pad))
    lst = run_bench.write_list("w", [f], tmp_path)
    if factor is not None:
        monkeypatch.setattr(run_bench, "WALL_CAP_FACTOR", factor)
    o = tmp_path / "w.json"
    run_bench.child_run(argparse.Namespace(contestant="python-hl7", task="extract", corpus=None, corpus_list=str(lst),
                                           label="w", threads=1, budget=100.0, out=str(o), no_warmup=True, min_passes=3))
    return json.loads(o.read_text())["row"]


# frugal: verifies ISS-352
def test_row_deadline_cuts_python_child_and_row_is_a_valid_ledger_row(tmp_path, monkeypatch):
    row = _py_hl7_child(tmp_path, 5, monkeypatch, factor=0)
    assert row["wall_capped"] is True and row["passes"] == 1 and row["messages"] >= 1
    assert row["msgs_subset"] is True and row["prefix_checks"] is None
    ledger.append(tmp_path / "l.jsonl", run_bench.clean_row(row))


# frugal: verifies ISS-366
def test_short_stream_skips_the_prefix_check(tmp_path, monkeypatch):
    row = _py_hl7_child(tmp_path, 5, monkeypatch)
    assert row["prefix_checks"] is None and "wall_capped" not in row


# frugal: verifies ISS-373
@pytest.mark.parametrize("rel", ["cpp/harness.hpp", "rust/src/lib.rs", "go/main.go", "java/Runner.java", "dotnet/Program.cs",
                                 "node/runner.cjs"])
def test_runner_wall_cap_factor_matches_orchestrator(rel):
    src = (BENCH / "runners" / rel).read_text()
    found = re.findall(r"2\.0\)\s*\*\s*(\d+)(?:\.0)?", src)
    assert found and set(found) == {str(run_bench.WALL_CAP_FACTOR)}, (rel, found)


# frugal: verifies ISS-484
def test_hl7core_py_found_in_the_runner_build_tree_without_pythonpath(tmp_path):
    tree = tmp_path / "rel"
    (tree / "python" / "hl7core").mkdir(parents=True)
    man = {"hl7core": {"cmd": f"{tree}/eval/benches/runners/hl7core/hl7core_runner --task {{task}}"}}
    assert run_bench.hl7core_py_dir(man) == tree / "python"
    assert run_bench.hl7core_py_dir({"hl7core": {"cmd": f"{tmp_path}/none/eval/benches/runners/hl7core/hl7core_runner"}}) is None
    assert run_bench.hl7core_py_dir({}) is None
    env, path = {"PYTHONPATH": "/x"}, []
    d = run_bench.add_hl7core_py_path(find_spec=lambda n: None, manifest=man, environ=env, path=path)
    assert d == tree / "python" and path == [str(d)] and env["PYTHONPATH"] == os.pathsep.join(["/x", str(d)])  # an explicit path wins
    env, path = {}, []
    assert run_bench.add_hl7core_py_path(find_spec=lambda n: object(), manifest=man, environ=env, path=path) is None  # importable: untouched
    assert env == {} and path == []
    # the repo's own manifest points at build/release: its python dir, when staged
    real = run_bench.hl7core_py_dir()
    assert real is None or real == run_bench.ROOT / "build" / "release" / "python"


def test_pass_keeps_percentiles_not_per_message_times():
    """frugal: verifies ISS-490  a kept pass holds (p50, p99), equal to the sorted-array indices the row used, and no per-message array.
    Structural check, not an RSS bound (RSS of a fast row is too noisy to pin)."""
    import random
    rng = random.Random(1)
    for n in (1, 2, 7, 100, 1001):
        t = array("d", (rng.random() for _ in range(n)))
        s = sorted(t)
        want = (s[n // 2], s[min(n - 1, int(n * 0.99))])
        r = ("w", 1, 2, 3, 0, t, n, 99, True, [], "timed")
        out = run_bench._slim_pass(r)
        assert out[5] == want
        assert out[:5] == r[:5] and out[6:] == r[6:]
        assert not any(isinstance(x, array) for x in out)


def test_java_skip_check_requires_a_loadable_runner(tmp_path, monkeypatch):
    """frugal: verifies ISS-492  an existing but empty classpath does not load Runner: no runner command (skip); the answer is cached."""
    import bench_support as S
    if not S.shutil.which("java"):
        pytest.skip("java not installed")
    monkeypatch.setattr(S, "_JAVA_LOADS", {})
    cp = str(tmp_path)
    assert S._java_loads(cp) is False
    assert S._JAVA_LOADS == {cp: False}
    (tmp_path / "Runner.class").write_bytes(b"")  # exists, does not load
    monkeypatch.setenv("HL7BENCH_JAVA_CLASSES", str(tmp_path))
    assert S._java() is None
