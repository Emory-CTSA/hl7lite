"""C++ hl7core bench runner (eval/benches/runners/hl7core/*, eval/benches/runners/cpp/harness.hpp): equal-work extract/records/tokenize rows, the
conformance forms, the group sweep and the tokenize timing shape, each for this one contestant. Thin: the bodies are the `check_*`
functions of eval/benches/tests/bench_support.py. frugal: verifies ISS-169, verifies ISS-168, verifies ISS-173, verifies ISS-166, verifies ISS-189
"""
import json
import re
import subprocess

import pytest

import bench_support as S
from bench_support import canon, forms_dir  # noqa: F401  fixtures

pytestmark = pytest.mark.usefixtures("bench_trees")  # rebuild build/release and build/glue when configured (stale-binary guard)
CPP = ["cpp"]


# ---------------------------------------------------------------- extract
@pytest.mark.parametrize("name", CPP)
def test_native_runner_matches_oracle_on_fixtures(name):
    S.check_native_runner_matches_oracle_on_fixtures(name)


@pytest.mark.parametrize("name", CPP)
def test_native_runner_matches_oracle_on_corpus_heads(name):
    S.check_native_runner_matches_oracle_on_corpus_heads(name)


@pytest.mark.parametrize("name", CPP)
def test_native_extract_row_counts_and_errors(name, tmp_path):
    S.check_native_extract_row_counts_and_errors(name, tmp_path)


# ---------------------------------------------------------------- records
@pytest.mark.parametrize("name", CPP)
def test_fraction_seconds_up_to_6_digits_agree_with_python(name, tmp_path):
    """frugal: verifies ISS-194  native timestamp reading equals the Python datetime value for fractions of 0..6 digits."""
    S.check_fraction_seconds_up_to_6_digits_agree_with_python(name, tmp_path)


@pytest.mark.parametrize("name", CPP)
def test_checksum_equals_python_reference_on_fixtures(name, tmp_path):
    """frugal: verifies ISS-168  checksum = python-hl7 reference on the committed fixtures."""
    S.check_checksum_equals_python_reference_on_fixtures(name)


@pytest.mark.parametrize("name", CPP)
def test_checksum_equals_python_reference_on_corpus_heads(name, tmp_path):
    """frugal: verifies ISS-168  checksum = python-hl7 reference on eval/benches/corpus heads."""
    S.check_checksum_equals_python_reference_on_corpus_heads(name)


@pytest.mark.parametrize("name", CPP)
def test_records_row_carries_the_checksum(name, tmp_path):
    """frugal: verifies ISS-168  smoke `--task records`."""
    S.check_records_row_carries_the_checksum(name, tmp_path)


# ---------------------------------------------------------------- tokenize
# frugal: verifies ISS-173
def test_cpp_tokenize_returns_before_any_value_count():
    s = S._text("hl7core", "hl7core_runner.cpp")
    for fn in ("static bool process(State& st, sv rec, bool extract, Checks& c)", "static bool process_plan_routing(State& st, sv rec, bool extract, Checks& c)"):
        a = s.index(fn)
        assert s.index("if (!extract) { g_sink", a) < s.index("count_rep_comp(v)", a), fn
    assert re.search(r"untimed_counts\(sv rec, Checks& c\) \{ if \(g_full \|\| g_records \|\| g_tokenize[^)]*\) lexical_counts", s)  # ISS-218 adds g_bed
    assert '== "tokenize" || std::string_view(argv[i + 1]) == "parse")) g_tokenize = true' in s  # ISS-332: parse = tokenize
    h = S._text("cpp", "harness.hpp")  # the grouped path counts after its clock pair too
    g = h.index("auto g1 = clk::now();")
    assert "R::untimed_counts(recs[ri], c)" in h[g:g + 600]  # ISS-332: the get branch counts first


# frugal: verifies ISS-173
@pytest.mark.parametrize("name", CPP)
@pytest.mark.parametrize("fixture", ["extract_edge", "vitals"])
def test_native_tokenize_row_counts_are_the_lexical_counts(name, fixture, tmp_path):
    S.check_native_tokenize_row_counts_are_the_lexical_counts(name, fixture, tmp_path)


# frugal: verifies ISS-173
def test_cpp_grouped_tokenize_counts_after_the_group(tmp_path):
    """--group N (the sweep) takes the lexical counts after the group's clock pair, for accepted records only: same counts as group 1."""
    cmd = S._cmd("cpp")
    f = S.FIX / "vitals.hl7"
    out = {}
    for g in (1, 4):
        o = tmp_path / f"g{g}.json"
        p = subprocess.run(cmd + ["--task", "tokenize", "--corpus", str(f), "--out", str(o), "--threads", "1", "--budget", "0", "--group", str(g), "--eq"],
                           capture_output=True, text=True, timeout=300, cwd=S.ROOT)
        assert p.returncode == 0, p.stderr[-300:]
        out[g] = json.loads(o.read_text())[0]
    want = S._lex(f)
    assert out[1]["checks"] == out[4]["checks"] == want and out[4]["errors"] == 0
    assert out[1]["passes"] == out[4]["passes"] == 1  # frugal: verifies ISS-250  count-only: one measured pass at --budget 0


# ---------------------------------------------------------------- conformance of malformed forms
@pytest.mark.parametrize("task", S.CONF_TASKS)
@pytest.mark.parametrize("contestant", ["hl7core"])
# frugal: verifies REQ-032
def test_forms_matrix(forms_dir, contestant, task):
    """frugal: verifies ISS-004."""
    S.check_forms_matrix(forms_dir, contestant, task)


@pytest.mark.parametrize("task", S.CONF_TASKS)
@pytest.mark.parametrize("contestant", ["hl7core"])
# frugal: verifies REQ-032
def test_error_field_format_invariants(forms_dir, contestant, task):
    """frugal: verifies ISS-004."""
    S.check_error_field_format_invariants(forms_dir, contestant, task)


@pytest.mark.parametrize("threads", [1, 4])
@pytest.mark.parametrize("contestant", ["hl7core"])
@pytest.mark.parametrize("canon", [pytest.param("tricky", marks=pytest.mark.slow), "out_of_order"], indirect=True)  # tricky: > 10 s
# frugal: verifies REQ-032
def test_canonical_messages_bytes_and_positions(canon, contestant, threads):
    """frugal: verifies ISS-004."""
    S.check_canonical_messages_bytes_and_positions(canon, contestant, threads)


# ---------------------------------------------------------------- group sweep and batched mode
@pytest.mark.skipif(not S.CPP_RUNNER.exists(), reason=S.CPP_RUNNER_MISSING)
def test_cpp_runner_group_sweep_same_counts(tmp_path):
    S.check_cpp_runner_group_sweep_same_counts(tmp_path)


@pytest.mark.skipif(not S.CPP_RUNNER.exists(), reason=S.CPP_RUNNER_MISSING)
def test_cpp_runner_full_take_same_counts(tmp_path):  # frugal: verifies ISS-183
    S.check_cpp_runner_full_take_same_counts(tmp_path)


@pytest.mark.skipif(not S.CPP_RUNNER.exists(), reason=S.CPP_RUNNER_MISSING)
@pytest.mark.parametrize("task", ["tokenize", "extract", "records"])
def test_cpp_runner_batched_equals_per_message(tmp_path, task):  # frugal: verifies ISS-189
    S.check_cpp_runner_batched_equals_per_message(tmp_path, task)


@pytest.mark.skipif(not S.CPP_RUNNER.exists(), reason=S.CPP_RUNNER_MISSING)
def test_cpp_bed_msh9_trigger_event_typed_on_v25(tmp_path):  # frugal: verifies ISS-099
    # table 0003 has 300+ codes from v2.5: the u8 msh9_2 column made store_special refuse the whole MSH-9 (both parts to extras)
    def run(ver):
        f = tmp_path / f"v{ver}.hl7"
        f.write_bytes(("MSH|^~\\&|APP|FAC|RCV|FAC|20200101120000-0500||ORU^R01|X1|P|%s\rOBX|1|NM|8867-4^HR^LN||60|bpm\r" % ver).encode())
        p = subprocess.run([str(S.CPP_RUNNER), "--task", "extract", "--extract-bed", "--corpus", str(f), "--budget", "0", "--out", str(tmp_path / f"{ver}.json")],
                           capture_output=True, text=True, timeout=120)
        m = re.search(r"all-pass msgs=(\d+) rows=\d+ rows/msg=[\d.]+ typed=(\d+) extras=(\d+)", p.stderr)
        assert m, p.stderr
        n = int(m[1])
        return int(m[2]) // n, int(m[3]) // n
    assert run("2.5") == run("2.3")


@pytest.mark.skipif(not S.CPP_RUNNER.exists(), reason=S.CPP_RUNNER_MISSING)
def test_cpp_c_store_makes_one_row_per_obx(tmp_path):  # frugal: verifies ISS-435
    """--c-store stores with row segment OBX: every OBX is a row (not one row per message), across batch swaps (--group 1)."""
    head = "MSH|^~\\&|APP|FAC|RCV|FAC|20200101120000||ORU^R01|X%d|P|2.5\r"
    obx = "OBX|%d|NM|8867-4^HR^LN||60|bpm||||||20200101120000\r"
    msgs = [head % 1 + obx % 1, head % 2 + "".join(obx % i for i in (1, 2, 3))]
    f = tmp_path / "c.hl7"
    f.write_bytes("\n\n".join(msgs).encode() + b"\n\n")
    p = subprocess.run([str(S.CPP_RUNNER), "--task", "extract", "--c-store", "--corpus", str(f), "--threads", "1", "--budget", "0", "--group", "1",
                        "--out", str(tmp_path / "r.json")], capture_output=True, text=True, timeout=120)
    m = re.search(r"^c-store: all-pass msgs=(\d+) rows=(\d+) rows/msg=([\d.]+)$", p.stderr, re.M)
    assert m, p.stderr
    passes = int(m[1]) // len(msgs)
    assert passes >= 1 and int(m[1]) == passes * len(msgs)
    assert int(m[2]) == passes * 4   # 1 + 3 OBX segments per pass


@pytest.mark.skipif(not S.CPP_RUNNER.exists(), reason=S.CPP_RUNNER_MISSING)
@pytest.mark.parametrize("bad", [["--old-session"], ["--new-session"], ["--no-such-flag"], ["--f32"], ["stray.hl7"], ["--out"]])
def test_cpp_runner_rejects_unknown_arguments(tmp_path, bad):  # frugal: verifies ISS-235
    """An unknown, removed or valueless argument exits 2 with one stderr line, before any run (no report written)."""
    f = S.FIX / "vitals.hl7"
    out = tmp_path / "r.json"
    p = subprocess.run([str(S.CPP_RUNNER), "--task", "full", "--corpus", str(f), "--budget", "0", "--threads", "1", *bad]
                       + ([] if bad == ["--out"] else ["--out", str(out)]), capture_output=True, text=True, timeout=120)
    assert p.returncode == 2 and len(p.stderr.strip().splitlines()) == 1, p.stderr
    assert not out.exists()
