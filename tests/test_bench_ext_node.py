"""Node bench runner (bench/runners/node/runner.cjs; ISS-318): hl7, hl7-parser, health-level-seven-parser, tokenize + extract.
Thin: bodies are tests/bench_support.py `new_contestant_tests`.
frugal: verifies ISS-314, verifies ISS-320
"""
from tests import bench_support as S
from tests.bench_support import canon, forms_dir  # noqa: F401  fixtures

globals().update(S.new_contestant_tests(S.NEW_NODE))


def test_requires_missing_is_missing_runner(tmp_path):
    """frugal: verifies ISS-314  a manifest `requires` path that does not exist skips the row as missing_runner (node is on PATH)."""
    spec = dict(S.run_bench.load_manifest()["node-hl7"], requires=["bench/runners/node/no-such-file.cjs"])
    lst = S.run_bench.write_list("g", [S.EDGE], tmp_path)
    a = S.argparse.Namespace(budget=0, min_passes=1)
    row = S.run_bench.run_external(a, "node-hl7", spec, "extract", ("g", lst, [S.EDGE]), 1, tmp_path)[0]
    assert row["skipped"] and row["skip_reason"] == "missing_runner"
