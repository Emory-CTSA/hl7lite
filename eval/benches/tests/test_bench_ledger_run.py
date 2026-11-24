"""Orchestrator ledger integration (--ledger, --resume, --refresh, --no-ledger) and summarize.py ledger input.

Fake runners (no benchmark subprocess); HL7BENCH_RESULTS_DIR always points into tmp_path.
frugal: verifies REQ-040
"""
import json
import re
import sys
from pathlib import Path

import pytest

BENCH = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(BENCH))
import ledger  # noqa: E402
import run_bench  # noqa: E402
import summarize  # noqa: E402

NAMES = ("hl7lite", "python-hl7", "cpp-split-baseline")  # threads 3 over 2 files -> threads 1 and 2 each: 6 combinations
MSG = "MSH|^~\\&|A|B|C|D|20240101||ADT^A01|{i}|P|2.5\rPID|1||X{i}||N\rOBX|1|NM|X||{i}"


def _ok(c, t, label, th, mb=1.0):
    return {"schema": "hl7bench/1", "contestant": c, "version": "1", "task": t, "class": label, "threads": th,
            "messages": 5, "bytes": 9, "msgs_per_s": 1.0, "mb_per_s": mb, "p50_us": 1.0, "p99_us": 2.0,
            "peak_rss_kb": 2048, "errors": 0, "checks": {"segments": 1, "obx": 1, "values": 1},
            "prefix_checks": {"segments": 1, "obx": 1, "values": 1}, "machine": {"cpu_model": "X", "cores": 2, "os": "L"}}


@pytest.fixture
def env(tmp_path, monkeypatch):
    res = tmp_path / "results"
    monkeypatch.setenv("HL7BENCH_RESULTS_DIR", str(res))
    d = tmp_path / "g"
    d.mkdir()
    for k in range(2):
        (d / f"f{k}.hl7").write_text(MSG.format(i=k) + "\n\n")
    monkeypatch.setattr(run_bench, "load_manifest", lambda: {"cpp-split-baseline": {"cmd": ["x"]}})
    monkeypatch.setattr(run_bench, "preflight", lambda names: [])
    st = {"calls": [], "seen": [], "skip": set(), "mb": 1.0}

    def child(args, name, task, group, th, tmp, *extra, reuse=False):
        st["calls"].append((name, th) + extra)
        st["seen"].append(len(ledger.read(st["path"])) if Path(st["path"]).exists() else 0)
        if (name, th) in st["skip"]:
            return None, run_bench.skipped_row(name, task, group[0], "timeout")
        return {"row": {**_ok(name, task, group[0], th, st["mb"]), "group": extra[0] if extra else 1}}, None

    def ext(args, name, spec, task, group, th, tmp, *extra, reuse=False):
        st["calls"].append((name, th) + extra)
        st["seen"].append(len(ledger.read(st["path"])) if Path(st["path"]).exists() else 0)
        return [{**{k: v for k, v in _ok(name, task, group[0], th, st["mb"]).items() if k != "threads"},
                 "group": extra[0] if extra else 1}]

    monkeypatch.setattr(run_bench, "run_child", child)
    monkeypatch.setattr(run_bench, "run_external", ext)
    st["path"] = res / "phi_ledger.jsonl"  # group under tmp_path is not synthetic

    def go(*extra, ledger_arg=True):
        st["calls"].clear()
        st["seen"].clear()
        argv = ["--group", "g", str(d), "--task", "tokenize", "--threads", "3", "--contestants", *NAMES, *extra]
        if "--call-modes" not in extra:
            argv += ["--call-modes", "1"]  # frugal: ISS-189  one row per combination unless a test asks for both modes
        if ledger_arg:
            argv += ["--ledger", str(st["path"])]
        assert run_bench.main(argv) == 0
        return list(st["calls"])

    go.st, go.dir, go.res = st, d, res
    return go


# frugal: verifies REQ-040
def test_ledger_appended_after_each_combination(env):
    calls = env()
    assert len(calls) == 6
    assert env.st["seen"] == [0, 1, 2, 3, 4, 5]  # the ledger grows between runner calls
    assert len(ledger.read(env.st["path"])) == 6


# frugal: verifies REQ-040, ISS-491  (SYNTH_DIRS resolved: eval/benches/corpus is a symlink in a worktree)
def test_default_ledger_path_phi_for_real_data_in_results_dir(env):
    assert all(d == d.resolve() for d in run_bench.SYNTH_DIRS)
    env(ledger_arg=False)
    assert env.st["path"].exists() and not (env.res / "ledger.jsonl").exists()
    synth = run_bench.SYNTH_DIR / "adt.hl7"
    assert run_bench.default_ledger([("adt", [synth])]) == env.res / "ledger.jsonl"
    assert run_bench.default_ledger([("adt", [synth]), ("g", [env.dir / "f0.hl7"])]).name == "phi_ledger.jsonl"


# frugal: verifies REQ-040
def test_provenance_fields(env):
    env()
    rows = ledger.read(env.st["path"])
    for r in rows:
        assert re.fullmatch(r"\d{8}T\d{6}Z-[0-9a-f]{8}", r["run_id"])
        assert isinstance(r["ts"], str) and r["ts"].endswith("+00:00")
        assert isinstance(r["git_commit"], str) and r["git_commit"]
        assert isinstance(r["git_dirty"], bool)
        assert r["harness_version"] == ledger.HARNESS_VERSION
        assert r["corpus_id"] == ledger.corpus_id("g", 2, r["stream_bytes"]) and r["stream_files"] == 2
        assert r["capped_bytes"] is None and r["warmup_skipped"] is None
        assert r["source"] == "run" and r["corpus_verified"] is True
        assert r["machine"]["cpu_model"] is not None
        assert set(r) <= ledger.ALLOWED
    assert len({r["run_id"] for r in rows}) == 1


# frugal: verifies REQ-040
def test_skipped_rows_are_appended(env):
    env.st["skip"] = {("python-hl7", 2)}
    env()
    sk = [r for r in ledger.read(env.st["path"]) if r.get("skipped")]
    assert len(sk) == 1 and sk[0]["skip_reason"] == "timeout" and sk[0]["threads"] == 2
    assert sk[0]["machine"]["cpu_model"] is not None and sk[0]["run_id"]


# frugal: verifies REQ-040
def test_resume_runs_nothing_when_all_current(env, capsys):
    env()
    capsys.readouterr()
    assert env("--resume") == []
    assert "resume: 6 combinations already current, 0 to run" in capsys.readouterr().out
    assert len(ledger.read(env.st["path"])) == 6


# frugal: verifies REQ-040
def test_resume_runs_only_the_missing_combination(env, tmp_path, capsys):
    env()
    rows = ledger.read(env.st["path"])
    cp = tmp_path / "copy.jsonl"
    for r in rows:
        if not (r["contestant"] == "python-hl7" and r["threads"] == 2):
            ledger.append(cp, r)
    env.st["path"] = cp
    capsys.readouterr()
    assert env("--resume") == [("python-hl7", 2)]
    assert "resume: 5 combinations already current, 1 to run" in capsys.readouterr().out


# frugal: verifies REQ-040
def test_resume_retries_skipped_by_reason_only(env):
    env.st["skip"] = {("hl7lite", 1)}
    env()
    env.st["skip"] = set()
    assert env("--resume") == [("hl7lite", 1)]  # timeout is in the default --rerun-reasons
    assert env("--resume") == []
    env.st["skip"] = {("hl7lite", 1)}
    env("--refresh", "hl7lite")  # a current skipped row again, now for reason timeout
    env.st["skip"] = set()
    assert env("--resume", "--rerun-reasons", "failed") == []  # timeout not listed: kept


# frugal: verifies REQ-040
def test_refresh_reruns_only_named_and_supersedes(env):
    env()
    old = {ledger.key(r): r for r in ledger.current(ledger.read(env.st["path"]))}
    env.st["mb"] = 5.0
    assert env("--refresh", "python-hl7") == [("python-hl7", 1), ("python-hl7", 2)]
    cur = ledger.current(ledger.read(env.st["path"]))
    assert len(cur) == 6
    new = [r for r in cur if r["contestant"] == "python-hl7"]
    assert {r["mb_per_s"] for r in new} == {5.0}
    assert all(r["mb_per_s"] == 1.0 for r in cur if r["contestant"] != "python-hl7")
    assert all(old[ledger.key(r)]["run_id"] != r["run_id"] for r in new)
    assert len(ledger.read(env.st["path"])) == 8
    with pytest.raises(SystemExit):
        env("--refresh", "nonesuch")


# frugal: verifies REQ-040
def test_refresh_with_resume_keeps_others_resumed(env):
    env()
    assert env("--resume", "--refresh", "hl7lite") == [("hl7lite", 1), ("hl7lite", 2)]


# frugal: verifies REQ-040
def test_out_report_identical_with_and_without_ledger(env, tmp_path):
    a, b = tmp_path / "a.json", tmp_path / "b.json"
    env("--out", str(a), "--no-ledger", ledger_arg=False)
    assert not env.st["path"].exists()
    env("--out", str(b))
    ja, jb = json.loads(a.read_text()), json.loads(b.read_text())
    assert ja == jb and len(ja) == 6
    assert a.with_suffix(".equiv.json").exists() and b.with_suffix(".equiv.json").exists()
    assert len(ledger.read(env.st["path"])) == 6


# frugal: verifies REQ-040
def test_out_alone_writes_no_ledger_and_flag_validation(env, tmp_path):
    env("--out", str(tmp_path / "a.json"), ledger_arg=False)
    assert not env.res.exists()
    for bad in (["--no-ledger"], ["--resume", "--out", str(tmp_path / "x.json")],
                ["--no-ledger", "--ledger", str(tmp_path / "l.jsonl"), "--out", str(tmp_path / "x.json")]):
        with pytest.raises(SystemExit):
            env(*bad, ledger_arg=False)


# ---------------------------------------------------------------- summarize
def _prov(r, **kw):
    r = {**r, "run_id": "r", "ts": "2026-01-01T00:00:00+00:00", "git_commit": "c", "git_dirty": False,
         "harness_version": 1, "corpus_id": "c1", "capped_bytes": None, "warmup_skipped": None, "source": "run",
         "corpus_verified": True, **kw}
    return r


def _sum(monkeypatch, capsys, *argv):
    monkeypatch.setattr(sys, "argv", ["summarize.py", *argv])
    summarize.main()
    return capsys.readouterr().out


def _mask(md):
    return re.sub(r"Generated by .*", "Generated by X", md)


def _fill(path, rows):
    for r in rows:
        ledger.append(path, r)


def _base_rows():
    return [_prov(_ok(c, t, "adt", th, mb)) for c, mb in (("hl7lite", 10.0), ("python-hl7", 2.0))
            for t in ("tokenize", "extract") for th in (1, 2)]


# frugal: verifies REQ-040
def test_summarize_default_reads_results_dir_ledger(env, tmp_path, monkeypatch, capsys):
    _fill(env.res / "ledger.jsonl", _base_rows())
    out = tmp_path / "doc.md"
    msg = _sum(monkeypatch, capsys, "--out", str(out))
    md = out.read_text()
    assert "Generated by `eval/benches/summarize.py` from `ledger.jsonl`." in md and "**Synthetic data only.**" in md
    assert "wrote" in msg and "| python-hl7 |" in md


# frugal: verifies REQ-040
def test_summarize_real_prints_stdout_and_ledger_beside(env, tmp_path, monkeypatch, capsys):
    _fill(env.res / "phi_ledger.jsonl", _base_rows())
    out = _sum(monkeypatch, capsys, "--real")
    assert "**User-supplied data.**" in out and "from `phi_ledger.jsonl`" in out and "## Streams" in out
    lp = tmp_path / "mine.jsonl"
    _fill(lp, _base_rows())
    _sum(monkeypatch, capsys, "--ledger", str(lp))
    assert (tmp_path / "mine.md").exists() and "**Synthetic data only.**" in (tmp_path / "mine.md").read_text()


# frugal: verifies REQ-040
def test_summarize_ledger_equals_explicit_report(env, tmp_path, monkeypatch, capsys):
    rows = _base_rows()
    lp = tmp_path / "ledger.jsonl"
    _fill(lp, rows)
    rep = tmp_path / "rep.json"
    rep.write_text(json.dumps(rows))
    a, b = tmp_path / "a.md", tmp_path / "b.md"
    _sum(monkeypatch, capsys, "--ledger", str(lp), "--out", str(a))
    _sum(monkeypatch, capsys, str(rep), "--synthetic", "--out", str(b))
    assert _mask(a.read_text()) == _mask(b.read_text())


# frugal: verifies REQ-040
def test_summarize_superseded_row_never_appears(env, tmp_path, monkeypatch, capsys):
    lp = tmp_path / "ledger.jsonl"
    _fill(lp, [_prov(_ok("hl7lite", "tokenize", "adt", 1, 111.11)), _prov(_ok("hl7lite", "tokenize", "adt", 1, 222.22))])
    out = tmp_path / "o.md"
    _sum(monkeypatch, capsys, "--ledger", str(lp), "--out", str(out))
    md = out.read_text()
    assert "222.22" in md and "111.11" not in md


# frugal: verifies REQ-040
def test_summarize_partial_row_noted_and_not_compared(env, tmp_path, monkeypatch, capsys):
    good = _prov(_ok("hl7lite", "tokenize", "adt", 1, 10.0))
    part = _prov(_ok("python-hl7", "tokenize", "adt", 1, 2.0), partial=True, source="md_rescue",
                 capped_bytes=50_000_000)
    part["checks"] = {"segments": 99, "obx": 99, "values": 99}
    part["prefix_checks"] = {"segments": 99, "obx": 99, "values": 99}
    lp = tmp_path / "ledger.jsonl"
    _fill(lp, [good, part])
    out = tmp_path / "o.md"
    _sum(monkeypatch, capsys, "--ledger", str(lp), "--out", str(out))
    md = out.read_text()
    assert "partial (rescued from a summary)" in md and "prefix of 50 MB" in md and "| python-hl7 |" in md
    assert "DISAGREE" not in md and "99" not in md.split("## Cross-contestant")[1]
    # the same rows as non-partial rows do disagree
    lp2 = tmp_path / "l2.jsonl"
    part2 = {k: v for k, v in part.items() if k != "partial"}
    _fill(lp2, [good, part2])
    _sum(monkeypatch, capsys, "--ledger", str(lp2), "--out", str(out))
    assert "DISAGREE" in out.read_text()


# frugal: verifies REQ-040
@pytest.mark.parametrize("kw", [{"corpus_note": "near: +2 files"}, {"corpus_verified": False}])
def test_summarize_noted_or_unverified_row_shown_but_not_compared(env, tmp_path, monkeypatch, capsys, kw):
    good = _prov(_ok("hl7lite", "tokenize", "adt", 1, 10.0))
    odd = _prov(_ok("python-hl7", "tokenize", "adt", 1, 2.0), **kw)
    odd["checks"] = {"segments": 99, "obx": 99, "values": 99}
    odd["prefix_checks"] = dict(odd["checks"])
    lp = tmp_path / "ledger.jsonl"
    _fill(lp, [good, odd])
    out = tmp_path / "o.md"
    _sum(monkeypatch, capsys, "--ledger", str(lp), "--out", str(out))
    md = out.read_text()
    assert "| python-hl7 |" in md and "DISAGREE" not in md and "99" not in md.split("## Cross-contestant")[1]
    assert ("corpus note [1]" in md and "[1] near: +2 files" in md) == ("corpus_note" in kw)
    assert "Corpus notes" in md if "corpus_note" in kw else "Corpus notes" not in md


# frugal: verifies REQ-040
def test_summarize_tolerates_torn_last_line(env, tmp_path, monkeypatch, capsys):
    lp = tmp_path / "ledger.jsonl"
    _fill(lp, _base_rows())
    with open(lp, "a") as f:
        f.write('{"contestant": "hl7li')
    out = tmp_path / "o.md"
    _sum(monkeypatch, capsys, "--ledger", str(lp), "--out", str(out))
    assert "| python-hl7 |" in out.read_text()


# frugal: verifies REQ-040
def test_summarize_newest_only():
    def row(hv, cid, ts, cls="adt", c="a"):
        return {"harness_version": hv, "corpus_id": cid, "ts": ts, "class": cls, "contestant": c}
    rows = [row(0, "old", "1"), row(1, "c1", "2"), row(1, "c2", "3"), row(1, "c2", "4", c="b"),
            row(0, "old", "1", cls="lab")]
    kept = summarize.newest_only(rows)
    assert [(r["class"], r["corpus_id"], r["contestant"]) for r in kept] == [
        ("adt", "c2", "a"), ("adt", "c2", "b"), ("lab", "old", "a")]
    assert kept.superseded == 2


# frugal: verifies ISS-297
def test_default_ledger_counts_bench_data_synth_as_synthetic(env):
    env(ledger_arg=False)
    for d in run_bench.SYNTH_DIRS:
        assert run_bench.default_ledger([("c", [d / "mixed.hl7"])]) == env.res / "ledger.jsonl"
    mixed = [("a", [run_bench.SYNTH_DIRS[0] / "adt.hl7"]), ("b", [run_bench.SYNTH_DIRS[1] / "mixed.hl7"])]
    assert run_bench.default_ledger(mixed).name == "ledger.jsonl"
    assert run_bench.default_ledger(mixed + [("g", [env.dir / "f0.hl7"])]).name == "phi_ledger.jsonl"


# frugal: verifies ISS-498
def test_default_ledger_counts_synth_stays_and_visits_as_synthetic(env):
    env(ledger_arg=False)
    data = run_bench.SYNTH_DATA.resolve()
    for name in ("synth_stays", "synth_visits", "synth_churn"):
        assert run_bench.default_ledger([("c", [data / name / "mixed.hl7"])]) == env.res / "ledger.jsonl"
