"""C++ split baseline bench runner (eval/benches/runners/cpp/split_baseline.cpp): conformance forms and batched modes for this one contestant.
Thin: bodies are the `check_*` functions of eval/benches/tests/bench_support.py. frugal: verifies ISS-189, verifies ISS-187
"""
import pytest

import bench_support as S
from bench_support import canon, forms_dir  # noqa: F401  fixtures

CONTESTANT = ["cpp-split-baseline"]


@pytest.mark.parametrize("task", S.CONF_TASKS)
@pytest.mark.parametrize("contestant", CONTESTANT)
# frugal: verifies REQ-032
def test_forms_matrix(forms_dir, contestant, task):
    """frugal: verifies ISS-004."""
    S.check_forms_matrix(forms_dir, contestant, task)


@pytest.mark.parametrize("task", S.CONF_TASKS)
@pytest.mark.parametrize("contestant", CONTESTANT)
# frugal: verifies REQ-032
def test_error_field_format_invariants(forms_dir, contestant, task):
    """frugal: verifies ISS-004."""
    S.check_error_field_format_invariants(forms_dir, contestant, task)


@pytest.mark.parametrize("threads", [1, 4])
@pytest.mark.parametrize("contestant", CONTESTANT)
@pytest.mark.parametrize("canon", list(S.STREAMS), indirect=True)
# frugal: verifies REQ-032
def test_canonical_messages_bytes_and_positions(canon, contestant, threads):
    """frugal: verifies ISS-004."""
    S.check_canonical_messages_bytes_and_positions(canon, contestant, threads)


@pytest.mark.parametrize("name,tasks", [pytest.param("cpp-split-baseline", ("tokenize", "extract"), id="cpp-split-baseline-tasks3")])
def test_external_runners_batched_equal_per_message(tmp_path, name, tasks):  # frugal: verifies ISS-189
    S.check_external_runners_batched_equal_per_message(tmp_path, name, tasks)


@pytest.mark.parametrize("name", [pytest.param("cpp-split-baseline", marks=pytest.mark.slow)])  # ~11 s
def test_external_runners_budget_zero_processes_all_records(tmp_path, name):  # frugal: verifies ISS-187
    S.check_external_runners_budget_zero_processes_all_records(tmp_path, name)


@pytest.mark.parametrize("name", CONTESTANT)
def test_budget_zero_min_passes_two_gives_two_passes(name, tmp_path):
    """frugal: verifies ISS-187  --budget 0 has no time stop: exactly --min-passes whole passes."""
    out = tmp_path / "o.json"
    lst = S.run_bench.write_list("g", [S.EDGE], tmp_path)
    cmd = S.runner_cmd(name, "extract", lst, out, budget="0")
    if cmd is None:
        pytest.skip(f"{name} not built")
    S.subprocess.run(cmd + ["--min-passes", "2"], check=True, capture_output=True, cwd=S.ROOT)
    assert S.json.loads(out.read_text())[0]["passes"] == 2
