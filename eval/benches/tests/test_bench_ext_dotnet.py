""".NET bench runner (eval/benches/runners/dotnet; ISS-319): NHapi, HL7-V2 (Efferent), HL7-dotnetcore, tokenize + extract.
Thin: bodies are eval/benches/tests/bench_support.py `new_contestant_tests`.
frugal: verifies ISS-314, verifies ISS-320
"""
import pytest

import bench_support as S
from bench_support import canon, forms_dir  # noqa: F401  fixtures

globals().update(S.new_contestant_tests(S.NEW_DOTNET))


@S.pytest.mark.parametrize("name", S.first_per_language(S.NEW_DOTNET))  # ISS-380
def test_min_passes_one_gives_one_pass(name, tmp_path):
    """frugal: verifies ISS-319  the .NET runner parses --min-passes as the Java runner does (it used to ignore it, fixed 3);
    run_bench passes it because the manifest says supports_min_passes."""
    spec = S.run_bench.load_manifest()[name]
    assert spec.get("supports_min_passes")
    if S.runner_cmd(name, "extract", "x", "y") is None:
        S.pytest.skip(f"{name} not built")
    lst = S.run_bench.write_list("g", [S.EDGE], tmp_path)
    a = S.argparse.Namespace(budget=0, min_passes=1)
    row = S.run_bench.run_external(a, name, spec, "extract", ("g", lst, [S.EDGE]), 1, tmp_path)[0]
    assert not row.get("skipped"), row
    assert row["passes"] == 1


@pytest.mark.parametrize("name", S.first_per_language(S.NEW_DOTNET))  # ISS-380: first per language in the default set
def test_budget_zero_min_passes_two_gives_two_passes(name, tmp_path):
    """frugal: verifies ISS-187  --budget 0 has no time stop: exactly --min-passes whole passes."""
    out = tmp_path / "o.json"
    lst = S.run_bench.write_list("g", [S.EDGE], tmp_path)
    cmd = S.runner_cmd(name, "extract", lst, out, budget="0")
    if cmd is None:
        pytest.skip(f"{name} not built")
    S.subprocess.run(cmd + ["--min-passes", "2"], check=True, capture_output=True, cwd=S.ROOT)
    assert S.json.loads(out.read_text())[0]["passes"] == 2
