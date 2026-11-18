"""Node bench runner (eval/benches/runners/node/runner.cjs; ISS-318): hl7, hl7-parser, health-level-seven-parser, tokenize + extract.
Thin: bodies are eval/benches/tests/bench_support.py `new_contestant_tests`.
frugal: verifies ISS-314, verifies ISS-320
"""
import pytest

import bench_support as S
from bench_support import canon, forms_dir  # noqa: F401  fixtures

globals().update(S.new_contestant_tests(S.NEW_NODE))


def test_requires_missing_is_missing_runner(tmp_path):
    """frugal: verifies ISS-314  a manifest `requires` path that does not exist skips the row as missing_runner (node is on PATH)."""
    spec = dict(S.run_bench.load_manifest()["node-hl7"], requires=["eval/benches/runners/node/no-such-file.cjs"])
    lst = S.run_bench.write_list("g", [S.EDGE], tmp_path)
    a = S.argparse.Namespace(budget=0, min_passes=1)
    row = S.run_bench.run_external(a, "node-hl7", spec, "extract", ("g", lst, [S.EDGE]), 1, tmp_path)[0]
    assert row["skipped"] and row["skip_reason"] == "missing_runner"


@pytest.mark.parametrize("name", S.first_per_language(S.NEW_NODE))  # ISS-380: first per language in the default set
def test_budget_zero_min_passes_two_gives_two_passes(name, tmp_path):
    """frugal: verifies ISS-187  --budget 0 has no time stop: exactly --min-passes whole passes."""
    out = tmp_path / "o.json"
    lst = S.run_bench.write_list("g", [S.EDGE], tmp_path)
    cmd = S.runner_cmd(name, "extract", lst, out, budget="0")
    if cmd is None:
        pytest.skip(f"{name} not built")
    S.subprocess.run(cmd + ["--min-passes", "2"], check=True, capture_output=True, cwd=S.ROOT)
    assert S.json.loads(out.read_text())[0]["passes"] == 2
