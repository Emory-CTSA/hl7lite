"""baseline_report.py compare mode: G-reg verdict per row against a baseline note, comparability checks (ISS-299).

Fake ledger rows in tmp_path; no benchmark process.
frugal: verifies ISS-299
"""
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "eval" / "benches"))
import baseline_report as B  # noqa: E402

BASE, AFTER = "base note", "after note"


def _row(note, mps, task="full-take", cont="hl7core", group=100, u=None, **kw):
    r = {"corpus_note": note, "class": "mixed", "contestant": cont, "task": task, "group": group, "msgs_per_s": mps,
         "semantics": f"{task}/1", "corpus_id": "c0", "threads": 1, "harness_version": 1, "messages": 1000,
         "git_commit": "abcdef0123", "mb_per_s": 1.0, "p50_us": 10.0, "p99_us": 20.0, "peak_rss_kb": 2048}
    if u is not None:
        r["store_unbound"] = u
    r.update(kw)
    return r


def _ledger(tmp_path, rows):
    p = tmp_path / "ledger.jsonl"
    p.write_text("".join(json.dumps(r) + "\n" for r in rows))
    return p


def _run(tmp_path, rows, capsys):
    B.main([AFTER, str(_ledger(tmp_path, rows)), "--baseline", BASE])
    return capsys.readouterr().out


def _line(out, task, group):
    return next(l for l in out.splitlines() if l.startswith("| C++ runner") and f"| {task} |" in l and f"| {group} | 1,000 |" in l)


def test_g_reg_threshold(tmp_path, capsys):
    # baseline 90/100/110: median 100, spread 20, threshold 80
    base = [_row(BASE, v) for v in (90, 100, 110)] + [_row(BASE, v, group=1) for v in (90, 100, 110)]
    after = [_row(AFTER, v) for v in (80, 80, 80)] + [_row(AFTER, v, group=1) for v in (79, 79, 79)]
    out = _run(tmp_path, base + after, capsys)
    assert _line(out, "full-take", 100).endswith(" 100 | 0.800 | pass |")
    assert _line(out, "full-take", 1).endswith(" 100 | 0.790 | REGRESSION |")


def test_store_unbound_keys_rows(tmp_path, capsys):
    base = [_row(BASE, 100, task="extract-bed", u=0), _row(BASE, 500, task="extract-bed", u=1)]
    after = [_row(AFTER, 100, task="extract-bed", u=0), _row(AFTER, 100, task="extract-bed", u=1)]
    out = _run(tmp_path, base + after, capsys)
    lines = [l for l in out.splitlines() if "| extract-bed |" in l]
    assert lines[0].startswith("| C++ runner | extract-bed | 0 |") and lines[0].endswith("| pass |")
    assert lines[1].startswith("| C++ runner | extract-bed | 1 |") and lines[1].endswith("| REGRESSION |")


@pytest.mark.parametrize("field,value", [("semantics", "full-take/2"), ("corpus_id", "c1"), ("threads", 2), ("host", "h2"),
                                         ("harness_version", 2)])
def test_not_comparable(tmp_path, capsys, field, value):
    out = _run(tmp_path, [_row(BASE, 100), _row(AFTER, 100, **{field: value})], capsys)
    assert _line(out, "full-take", 100).endswith(f" - | - | not comparable: {field} differs |")


def test_missing_cells(tmp_path, capsys):
    out = _run(tmp_path, [_row(BASE, 100, group=8), _row(AFTER, 100)], capsys)
    assert _line(out, "full-take", 100).endswith(" - | - | not comparable: no baseline row |")
    assert "Baseline cells without an after-run row: mixed C++ runner full-take g8." in out


def test_plain_mode_unchanged(tmp_path, capsys):
    B.main([AFTER, str(_ledger(tmp_path, [_row(AFTER, 100)]))])
    out = capsys.readouterr().out
    assert out.startswith("# Pre-refactor throughput baseline (ISS-296)") and "G-reg" not in out


def test_skipped_rows_listed_not_crashing(tmp_path, capsys):
    # frugal: verifies ISS-296  (skipped rows have no msgs_per_s: KeyError in best-of before the fix)
    skip = {k: v for k, v in _row(AFTER, 0, cont="hl7core-cffi", group=8).items() if k != "msgs_per_s"}
    skip.update(skipped=True, skip_reason="no cffi")
    rows = [_row(BASE, 100), _row(AFTER, 100), skip]
    out = _run(tmp_path, rows, capsys)
    assert _line(out, "full-take", 100).endswith(" | pass |")
    assert "Skipped rows (no msgs_per_s, excluded from the tables): 1." in out
    assert "| mixed | C ABI (cffi) | full-take | no cffi | 8 (1 rows) |" in out


def test_unknown_baseline_note_exits(tmp_path):
    with pytest.raises(SystemExit, match="no ledger rows with corpus_note 'base note'"):
        B.main([AFTER, str(_ledger(tmp_path, [_row(AFTER, 100)])), "--baseline", BASE])
