"""eval/benches/extract_records.py: unique failing records from a report, synthetic data only (ISS-004, REQ-030)."""
import json
import stat
import sys
from pathlib import Path

import pytest

BENCH = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(BENCH))
import extract_records  # noqa: E402
import run_bench  # noqa: E402

CANARY = "CANARYZZ"


def _rec(k):
    return "\r".join(["MSH|^~\\&|A|B|C|D|20200101||ADT^A01|%d|P|2.3" % k, f"PID|1||{CANARY}{k}", "PV1|1|I"])


@pytest.fixture
def stream(tmp_path):
    """Two files of 3 records each (class g); returns (dir, records by (file, record))."""
    d = tmp_path / "g"
    d.mkdir()
    recs = {}
    for f in range(2):
        for r in range(3):
            recs[(f, r)] = _rec(f * 10 + r)
        (d / f"f{f}.hl7").write_text("\n\n".join(recs[(f, r)] for r in range(3)) + "\n\n")
    return d, recs


def _row(contestant, positions, ident=(2, None), cls="g", d=None):
    n, b = run_bench._identity(sorted(d.iterdir())) if d else ident
    return {"contestant": contestant, "task": "tokenize", "class": cls, "threads": 1, "errors": len(positions),
            "error_positions": positions, "stream_files": n, "stream_bytes": b}


def _raw(path):
    return Path(path).read_bytes().decode("latin-1")


def _pos(recs, f, r):
    rec = recs[(f, r)]
    return [f, r, len(rec), len([s for s in rec.split("\r") if s])]


def _run(tmp_path, d, rows, *extra, capsys=None):
    rep = tmp_path / "rep.json"
    rep.write_text(json.dumps(rows))
    out = tmp_path / "out.hl7"
    code = extract_records.main(["--report", str(rep), "--group", "g", str(d), "--out", str(out), *extra])
    return code, out


# frugal: verifies REQ-030
def test_unique_records_extracted_privately_and_counts_only(stream, tmp_path, capsys):
    d, recs = stream
    rows = [_row("hl7lite", [_pos(recs, 0, 1), _pos(recs, 1, 2)], d=d), _row("rust", [_pos(recs, 1, 2)], d=d),
            {"contestant": "go", "class": "g", "errors": 0}]
    code, out = _run(tmp_path, d, rows)
    assert code == 0
    assert _raw(out) == recs[(0, 1)] + "\n\n" + recs[(1, 2)] + "\n\n"
    assert stat.S_IMODE(out.stat().st_mode) == 0o600
    idx = json.loads(Path(str(out) + ".index.json").read_text())
    assert [(i["file_index"], i["record_index"], i["failed_in"]) for i in idx] == [(0, 1, ["hl7lite"]),
                                                                                  (1, 2, ["hl7lite", "rust"])]
    assert [i["file"] for i in idx] == [str(d / "f0.hl7"), str(d / "f1.hl7")]
    assert stat.S_IMODE(Path(str(out) + ".index.json").stat().st_mode) == 0o600
    shown = capsys.readouterr()
    assert "error positions in report: 3; unique records: 2; written: 2; skipped" in shown.out
    assert CANARY not in shown.out + shown.err and CANARY not in Path(str(out) + ".index.json").read_text()
    assert "f0.hl7" not in shown.out + shown.err


# frugal: verifies REQ-030
def test_changed_stream_refused_unless_forced(stream, tmp_path):
    d, recs = stream
    rows = [_row("hl7lite", [_pos(recs, 0, 1)], ident=(9, 5))]
    with pytest.raises(SystemExit) as e:
        _run(tmp_path, d, rows)
    assert "mismatch" in str(e.value) and "--force" in str(e.value) and str(d) not in str(e.value)
    code, out = _run(tmp_path, d, rows, "--force")
    assert code == 0 and _raw(out) == recs[(0, 1)] + "\n\n"


# frugal: verifies REQ-030
def test_position_whose_length_or_index_differs_is_skipped_and_exit_nonzero(stream, tmp_path, capsys):
    d, recs = stream
    bad_len = _pos(recs, 0, 0)[:2] + [7, 3]
    rows = [_row("hl7lite", [bad_len, [0, 99, 1, 1], [5, 0, 1, 1], _pos(recs, 1, 0)], d=d)]
    code, out = _run(tmp_path, d, rows)
    assert code == 1 and _raw(out) == recs[(1, 0)] + "\n\n"
    assert "written: 1; skipped (length/segments differ or index out of range): 3" in capsys.readouterr().out


# frugal: verifies REQ-030
def test_missing_class_and_in_repo_out_are_refused(stream, tmp_path):
    d, recs = stream
    with pytest.raises(SystemExit) as e:
        _run(tmp_path, d, [_row("hl7lite", [_pos(recs, 0, 1)], cls="other", ident=(2, 1))])
    assert "no matching" in str(e.value)
    rep = tmp_path / "rep.json"
    rep.write_text(json.dumps([_row("hl7lite", [_pos(recs, 0, 1)], d=d)]))
    with pytest.raises(SystemExit) as e:
        extract_records.main(["--report", str(rep), "--group", "g", str(d),
                              "--out", str(run_bench.ROOT / "eval" / "benches" / "nope.hl7")])
    assert "phi_" in str(e.value)
    assert not (run_bench.ROOT / "eval" / "benches" / "nope.hl7").exists()


# frugal: verifies REQ-030
def test_malformed_positions_and_bad_report_are_ignored_or_refused(stream, tmp_path):
    d, recs = stream
    seen, unique = extract_records.collect([{"class": "g", "contestant": "x",
                                             "error_positions": [[0, 1, 2], "no", [True, 1, 2, 3], _pos(recs, 0, 2)]}])
    assert seen == 1 and list(unique) == [("g", 0, 2)]
    rep = tmp_path / "bad.json"
    rep.write_text("{}")
    with pytest.raises(SystemExit) as e:
        extract_records.main(["--report", str(rep), "--group", "g", str(d), "--out", str(tmp_path / "o")])
    assert "not a JSON list" in str(e.value)


# frugal: verifies REQ-030
def test_cli_with_several_files_nested_dirs_and_two_groups_writes_only_records(tmp_path):
    """The real script on 2 groups / 5 files (nested dirs, \\n\\n and \\r\\n\\r\\n separators): output is records only."""
    import subprocess
    names = {"adt": ["a/one.hl7", "a/b/two.hl7", "three.hl7"], "mixed": ["m1.hl7", "sub/m2.hl7"]}
    recs, rows = {}, []
    for label, files in names.items():
        root = tmp_path / label
        for n, rel in enumerate(files):
            p = root / rel
            p.parent.mkdir(parents=True, exist_ok=True)
            sep = "\r\n\r\n" if n % 2 else "\n\n"
            rs = [_rec(100 * (len(recs) + 1) + k) for k in range(3)]
            p.write_bytes((sep.join(rs) + sep).encode("latin-1"))
            recs[(label, p)] = rs
    for label in names:
        files = sorted(p for (l, p) in recs if l == label)
        ident = run_bench._identity(files)
        pos = []
        for fi, p in enumerate(files):
            for ri in (0, 2):
                r = recs[(label, p)][ri]
                pos.append([fi, ri, len(r), 3])
        rows.append({"contestant": "hl7lite", "task": "tokenize", "class": label, "threads": 1, "errors": len(pos),
                     "error_positions": pos, "stream_files": ident[0], "stream_bytes": ident[1]})
    rep, out = tmp_path / "rep.json", tmp_path / "phi_out.hl7"
    rep.write_text(json.dumps(rows))
    p = subprocess.run([sys.executable, str(BENCH / "extract_records.py"), "--report", str(rep),
                        "--group", "adt", str(tmp_path / "adt"), "--group", "mixed", str(tmp_path / "mixed"),
                        "--out", str(out)], capture_output=True, text=True, timeout=60)
    assert p.returncode == 0, p.stderr[-300:]
    text = out.read_bytes().decode("latin-1")
    pieces = [x for x in text.split("\n\n") if x]
    assert len(pieces) == 10 and all(x.startswith("MSH|") for x in pieces)
    assert not any(n in text for fs in names.values() for n in fs) and "hl7" not in text.replace("MSH", "")
    assert str(tmp_path) not in text + p.stdout + p.stderr
    idx = json.loads(Path(str(out) + ".index.json").read_text())
    assert len(idx) == 10
    assert {Path(i["file"]).name for i in idx} == {"one.hl7", "two.hl7", "three.hl7", "m1.hl7", "m2.hl7"}
