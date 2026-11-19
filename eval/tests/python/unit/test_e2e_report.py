"""eval/perf/e2e_report.py on a report directory that holds digit statistics and stale partial timing reports (a killed or stats-only run)."""
import json, subprocess, sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[4]


def report(tmp_path, *flags):
    r = tmp_path / "reports"
    r.mkdir()
    (r / "adt_digits.txt").write_text("digits obx5 tokens 3\ndigits obx5 kind_integer 3\n")
    (r / "adt_tokenize_before_1.json").write_text(json.dumps([{"mb_per_s": 1.0, "msgs_per_s": 1.0, "messages": 1, "checks": {}}]))   # left over: no extract, no checksums
    return subprocess.run([sys.executable, str(ROOT / "eval/perf/e2e_report.py"), str(tmp_path), *flags], capture_output=True, text=True)


def test_stats_only_ignores_stale_timing_reports(tmp_path):  # frugal: verifies REQ-063
    p = report(tmp_path, "--stats-only")
    assert p.returncode == 0, p.stderr
    assert "Digit statistics" in p.stdout and "tokenize: MB/s" not in p.stdout


def test_partial_timing_reports_do_not_crash_the_full_report(tmp_path):  # frugal: verifies REQ-063
    p = report(tmp_path)
    assert p.returncode == 0, p.stderr
    assert "no data" in p.stdout
