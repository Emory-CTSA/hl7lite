"""step5_baseline.py: cell matrix, tagged ledger rows, phi_ refusal, store_unbound keys, g1 prefix replay (ISS-296).

Fake cell runners (no benchmark process); the ledger is in tmp_path.
frugal: verifies ISS-296
"""
import sys

import pytest

from bench_support import run_bench  # noqa: F401  (puts eval/benches/ on sys.path)
import ledger  # noqa: E402
import step5_baseline as S  # noqa: E402

NOTE = "pre-refactor baseline test"


def _corpus(tmp_path, n=12):
    p = tmp_path / "mini.hl7"
    p.write_text("\n\n".join(f"MSH|^~\\&|{i}\rPID|1" for i in range(n)) + "\n")
    return p


@pytest.fixture
def fake(tmp_path, monkeypatch):
    seen = []

    def row(cell, label, path):
        seen.append((cell, label, path.name, S.gate_ab.count_records(path)))
        r = {"schema": "hl7bench/1", "contestant": cell.contestant, "task": cell.task, "class": label, "threads": 1,
             "msgs_per_s": 1000.0 + cell.group, "group": cell.group, "stream_files": 1, "stream_bytes": path.stat().st_size,
             "machine": {"cpu_model": "X", "cores": 2, "os": "L"}}
        if cell.store_unbound is not None:
            r["store_unbound"] = cell.store_unbound
        return r

    monkeypatch.setattr(S, "run_cpp", lambda core, cell, label, path, out: row(cell, label, path))
    monkeypatch.setattr(S, "run_py", lambda core, cell, label, path, out: row(cell, label, path))
    monkeypatch.setattr(S, "dispatch_table", lambda *a, **k: None)
    return seen


def test_cells_cover_the_matrix_and_g100_is_cpp_only():
    cells = S.plan_cells()
    assert len(cells) == 5 + 10 + 12
    assert {c.group for c in cells if c.contestant != "hl7core"} == set(S.run_bench.GROUP_SWEEP)
    assert {c.group for c in cells if c.contestant == "hl7core"} == {*S.run_bench.GROUP_SWEEP, 100}
    assert {(c.contestant, c.task) for c in cells} == {
        ("hl7core", "full-take"), ("hl7core", "extract-bed"), ("hl7core-cffi", "full-take"),
        ("hl7core-py", "full-take"), ("hl7core-py", "full-rows")}  # ISS-471: no hl7core-nb
    assert {c.store_unbound for c in cells if c.task == "extract-bed"} == {0, 1}


def test_py_command_is_pinned_single_thread_single_pass(tmp_path):
    cmd = S.py_command(5, "hl7core-cffi", "full-take", 8, "mixed", tmp_path / "c.hl7", tmp_path / "o.json")
    assert cmd[:3] == ["taskset", "-c", "5"] and cmd[3] == sys.executable
    for flag, v in (("--threads", "1"), ("--budget", "0"), ("--min-passes", "1"), ("--group-size", "8"),
                    ("--contestants", "hl7core-cffi")):
        assert cmd[cmd.index(flag) + 1] == v
    assert "--no-ledger" in cmd


def test_phi_ledger_name_is_refused(tmp_path, fake):
    with pytest.raises(SystemExit):
        S.main(["--ledger", str(tmp_path / "phi_ledger.jsonl"), "--corpus", str(_corpus(tmp_path))])
    assert fake == []


def test_rows_are_tagged_and_g1_replays_the_prefix(tmp_path, fake):
    led, corpus = tmp_path / "led.jsonl", _corpus(tmp_path)
    S.main(["--ledger", str(led), "--corpus", str(corpus), "--repeats", "2", "--note", NOTE, "--g1-messages", "mini=5",
            "--core", "0"])
    rows = ledger.read(led)
    assert len(rows) == 2 * len(S.plan_cells())
    assert all(r["corpus_note"] == NOTE and r["class"] == "mini" for r in rows)
    py_g1 = [s for s in fake if s[0].contestant != "hl7core" and s[0].group == 1]
    assert py_g1 and all(s[2] == "mini_g1.hl7" and s[3] == 5 for s in py_g1)  # the same 5-message prefix for every layer
    assert all(s[2] == "mini.hl7" and s[3] == 12 for s in fake if s not in py_g1)


def test_store_unbound_makes_distinct_keys_and_repeats_share_one(tmp_path, fake):
    led = tmp_path / "led.jsonl"
    S.main(["--ledger", str(led), "--corpus", str(_corpus(tmp_path)), "--repeats", "2", "--g1-messages", "mini=3", "--core", "0"])
    rows = [r for r in ledger.read(led) if r["task"] == "extract-bed" and r["group"] == 1]
    assert len(rows) == 4 and {r["store_unbound"] for r in rows} == {0, 1}
    assert len({ledger.key(r) for r in rows}) == 2  # u0 and u1; the two repeats share a key

