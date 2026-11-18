"""Rust hl7-parser bench runner (eval/benches/runners/rust/*): equal-work extract/records/tokenize rows, conformance forms and batched modes
for this one contestant. Thin: bodies are the `check_*` functions of eval/benches/tests/bench_support.py.
frugal: verifies ISS-169, verifies ISS-168, verifies ISS-173, verifies ISS-189, verifies ISS-187
"""
import re

import pytest

import bench_support as S
from bench_support import canon, forms_dir  # noqa: F401  fixtures

RUST = ["rust"]
CONTESTANT = ["rust-hl7-parser"]


@pytest.mark.parametrize("name", RUST)
def test_native_runner_matches_oracle_on_fixtures(name):
    S.check_native_runner_matches_oracle_on_fixtures(name)


@pytest.mark.parametrize("name", RUST)
def test_native_runner_matches_oracle_on_corpus_heads(name):
    S.check_native_runner_matches_oracle_on_corpus_heads(name)


@pytest.mark.parametrize("name", RUST)
def test_native_extract_row_counts_and_errors(name, tmp_path):
    S.check_native_extract_row_counts_and_errors(name, tmp_path)


@pytest.mark.parametrize("name", RUST)
def test_fraction_seconds_up_to_6_digits_agree_with_python(name, tmp_path):
    """frugal: verifies ISS-194  native timestamp reading equals the Python datetime value for fractions of 0..6 digits."""
    S.check_fraction_seconds_up_to_6_digits_agree_with_python(name, tmp_path)


@pytest.mark.parametrize("name", RUST)
def test_checksum_equals_python_reference_on_fixtures(name, tmp_path):
    """frugal: verifies ISS-168  checksum = python-hl7 reference on the committed fixtures."""
    S.check_checksum_equals_python_reference_on_fixtures(name)


@pytest.mark.parametrize("name", RUST)
def test_checksum_equals_python_reference_on_corpus_heads(name, tmp_path):
    """frugal: verifies ISS-168  checksum = python-hl7 reference on eval/benches/corpus heads."""
    S.check_checksum_equals_python_reference_on_corpus_heads(name)


@pytest.mark.parametrize("name", RUST)
def test_records_row_carries_the_checksum(name, tmp_path):
    """frugal: verifies ISS-168  smoke `--task records`."""
    S.check_records_row_carries_the_checksum(name, tmp_path)


# frugal: verifies ISS-173
def test_rust_tokenize_counts_values_after_the_clock():
    for a in sorted(S.SRC.joinpath("rust", "src", "adapters").glob("*.rs")):  # ISS-314: the per-library process functions
        body = a.read_text()
        assert "raw_values(" not in body and "bytes().filter" not in body, a.name
    s = S._text("rust", "src", "lib.rs")  # ISS-314: the harness moved from main.rs to lib.rs
    # ISS-189: the untimed loop over the call's records follows the clock stop
    assert re.search(r"let d_rec = t0\.elapsed\(\)[\s\S]{0,600}?if !records && !extract && ok \{ raw_values\(r, &mut w\.c\); \}", s)
    assert "let d = d_rec;" in s


# frugal: verifies ISS-173
@pytest.mark.parametrize("name", RUST)
@pytest.mark.parametrize("fixture", ["extract_edge", "vitals"])
def test_native_tokenize_row_counts_are_the_lexical_counts(name, fixture, tmp_path):
    S.check_native_tokenize_row_counts_are_the_lexical_counts(name, fixture, tmp_path)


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


@pytest.mark.parametrize("name,tasks", [pytest.param("rust-hl7-parser", ("tokenize", "extract", "records"), id="rust-hl7-parser-tasks1")])
def test_external_runners_batched_equal_per_message(tmp_path, name, tasks):  # frugal: verifies ISS-189
    S.check_external_runners_batched_equal_per_message(tmp_path, name, tasks)


@pytest.mark.parametrize("name", [pytest.param(n, marks=pytest.mark.slow) for n in CONTESTANT])  # ~4 s; new_contestant_tests keeps a rust one (ISS-350)
def test_external_runners_budget_zero_processes_all_records(tmp_path, name):  # frugal: verifies ISS-187
    S.check_external_runners_budget_zero_processes_all_records(tmp_path, name)


# frugal: verifies ISS-314, verifies ISS-320  the new Rust contestants (bins hl7bench-rust and, feature agpl, hl7bench-rust-agpl)
globals().update(S.new_contestant_tests(S.NEW_RUST + S.NEW_RUST_AGPL, legacy=True))


def _rustc_v():
    """`rustc -V` of the toolchain on PATH (RUSTC overrides, as for cargo), or None."""
    import os
    import shutil
    import subprocess
    exe = os.environ.get("RUSTC") or shutil.which("rustc")
    if not exe:
        return None
    p = subprocess.run([exe, "-V"], capture_output=True, text=True)
    return p.stdout.strip() if p.returncode == 0 and p.stdout.startswith("rustc ") else None


@pytest.mark.parametrize("name", ["rust-hl7-parser", "rust-er7", "rust-hl7v2"])
def test_row_version_names_the_building_rustc(name, tmp_path):
    """frugal: verifies ISS-314  owner 2026-11-16: a Rust row's version carries `rustc -V` of the toolchain that built it (build.rs
    stamps it), so a toolchain change cannot hide behind a hand-typed version string. Rebuild the runner after a toolchain change."""
    v = _rustc_v()
    if v is None:
        pytest.skip("rustc not runnable here")
    spec = S.run_bench.load_manifest()[name]
    if S.runner_cmd(name, "extract", "x", "y") is None:
        pytest.skip(f"{name} not built")
    lst = S.run_bench.write_list("g", [S.EDGE], tmp_path)
    a = S.argparse.Namespace(budget=0, min_passes=1)
    row = S.run_bench.run_external(a, name, spec, "extract", ("g", lst, [S.EDGE]), 1, tmp_path)[0]
    assert not row.get("skipped"), row
    assert f"({v}, release)" in row["version"], (row["version"], v)


@pytest.mark.parametrize("name", S.first_per_language(CONTESTANT + S.NEW_RUST))  # ISS-380: first per language in the default set
def test_budget_zero_min_passes_two_gives_two_passes(name, tmp_path):
    """frugal: verifies ISS-187  --budget 0 has no time stop: exactly --min-passes whole passes."""
    out = tmp_path / "o.json"
    lst = S.run_bench.write_list("g", [S.EDGE], tmp_path)
    cmd = S.runner_cmd(name, "extract", lst, out, budget="0")
    if cmd is None:
        pytest.skip(f"{name} not built")
    S.subprocess.run(cmd + ["--min-passes", "2"], check=True, capture_output=True, cwd=S.ROOT)
    assert S.json.loads(out.read_text())[0]["passes"] == 2


@pytest.mark.slow  # ~8 s (ISS-350)
def test_wall_cap_ends_a_fast_op_with_expensive_untimed_prep(tmp_path):
    """frugal: verifies ISS-187  `get` times little per pass but re-parses every record untimed (corpus_sample/adt.hl7, 1,826 records):
    reaching the 2 s timed target would take far longer than the harness timeout; the wall cap (max(budget, 2 s) x 3, SPEC.md
    Operation tasks) ends the row."""
    import time
    corpus = S.ROOT / "eval/benches/corpus_sample/adt.hl7"
    out = tmp_path / "o.json"
    lst = S.run_bench.write_list("g", [corpus], tmp_path) if corpus.exists() else None
    cmd = lst and S.runner_cmd("rust-hl7-parser", "get", lst, out, budget="1")
    if not cmd:
        pytest.skip("rust runner not built or corpus_sample missing")
    t0 = time.perf_counter()
    S.subprocess.run(cmd + ["--min-passes", "3"], check=True, capture_output=True, cwd=S.ROOT, timeout=120)
    assert time.perf_counter() - t0 < 60
    assert S.json.loads(out.read_text())[0]["passes"] >= 3


AGPL = ["rust-hl7v2-parser", "rust-hl7v2"]


def _agpl_row(name, tmp_path, budget, passes):
    corpus = S.ROOT / "eval/benches/corpus_sample/adt.hl7"
    out = tmp_path / "o.json"
    lst = S.run_bench.write_list("g", [corpus], tmp_path) if corpus.exists() else None
    cmd = lst and S.runner_cmd(name, "tree", lst, out, budget=budget)
    if not cmd:
        pytest.skip(f"{name} not built or corpus_sample missing")
    S.subprocess.run(cmd + ["--min-passes", str(passes)], check=True, capture_output=True, cwd=S.ROOT, timeout=120)
    return S.json.loads(out.read_text())[0]


@pytest.mark.parametrize("name", AGPL)
def test_agpl_runner_pass_deadline_cuts_the_pass(name, tmp_path):
    """frugal: verifies ISS-371  the AGPL bin (rust-hl7v2, rust-hl7v2-parser) checks the row deadline inside a pass: a tiny budget
    cuts the first measured pass (msgs_subset) and the row ends after it, not after hundreds of passes."""
    r = _agpl_row(name, tmp_path, "0.0005", 3)
    assert r.get("msgs_subset") is True and r["passes"] == 1, r


@pytest.mark.slow  # ~6 s each: the cap floor is max(budget, 2 s) x 3
@pytest.mark.parametrize("name", AGPL)
def test_agpl_runner_wall_cap_ends_a_tree_row(name, tmp_path):
    """frugal: verifies ISS-371  tree times little per pass (untimed parse dominates): the timed target is never reached, the wall
    cap (6 s at budget 1) must end the row within one pass of the deadline (ISS-365 saw 229-279 passes, 35-46 s)."""
    import time
    t0 = time.perf_counter()
    r = _agpl_row(name, tmp_path, "1", 3)
    assert time.perf_counter() - t0 < 6 + 4, r
    assert r["passes"] >= 3
