"""hl7core-py bench contestant (bindings/python/hl7core, hl7core_bench via eval/benches/records_glue.py and run_bench): equal-work extract and
records against the oracle / eval/benches/records.py reference, the scan task, group sweeps and the batched row. Thin where a body is shared
(eval/benches/tests/bench_support.py `check_*`). frugal: verifies ISS-172, verifies ISS-167, verifies ISS-206, verifies ISS-181, verifies ISS-189
"""
import argparse
import json

import pytest

import bench_support as S
from bench_support import EDGE, FIXTURES, LIMIT, oracle, run_bench, _fix, _want

pytestmark = pytest.mark.usefixtures("bench_trees")  # rebuild build/release and build/glue when configured (stale-binary guard)
CORE = ["hl7core-py"]


# ---------------------------------------------------------------- extract
@pytest.mark.parametrize("name", CORE)
@pytest.mark.parametrize("fix", FIXTURES)
def test_python_contestant_matches_oracle(name, fix):
    S.check_python_contestant_matches_oracle(name, fix)


@pytest.mark.parametrize("name", CORE)
def test_no_error_on_non_numeric_text_or_short_obx(name):
    """Gap (extract/2): float() on NM text that is not a number raised and a short OBX raised IndexError."""
    S.check_no_error_on_non_numeric_text_or_short_obx(name)


@pytest.mark.parametrize("name", CORE)
def test_commit_only_for_completed_messages(name):
    """A message that raises leaves the accumulators untouched (the `records` rule)."""
    S.check_commit_only_for_completed_messages(name)


@pytest.mark.parametrize("name", CORE)
def test_python_contestant_matches_native_on_corpus_heads(name):
    S.check_python_contestant_matches_native_on_corpus_heads(name)


@pytest.mark.parametrize("name", CORE)
def test_python_extract_row_counts_agree_with_native(name):
    S.check_python_extract_row_counts_agree_with_native(name)


def test_hl7core_py_extract_agrees_with_the_definition():
    """frugal: verifies ISS-172  hl7core-py extract is equal work through the ParsePlanExtractor: the audit CLI runs it (no refusal) and its
    checksum equals the lexical oracle's on the committed fixtures (incl. extract_edge/records_edge), errors 0."""
    import subprocess
    import sys
    pytest.importorskip("hl7core")
    p = subprocess.run([sys.executable, str(S.BENCH / "extract_audit.py"), "hl7core-py", *[str(_fix(f)) for f in FIXTURES]],
                       capture_output=True, text=True, timeout=600)
    assert p.returncode == 0, p.stderr[-300:]
    got = {ln.split()[1]: ln.split()[2:] for ln in p.stdout.splitlines()}
    for f in FIXTURES:
        assert got[f"{f}.hl7"] == [_want(_fix(f)), "0"], f


def test_bench_subprocess_binds_the_staged_build():
    """frugal: verifies REQ-073  a bench CLI subprocess (sys.executable) imports hl7core from the same staged build as the
    tests, with the bench extension (hl7core_bench); an installed copy without _bench must not win."""
    import subprocess
    import sys
    hc = pytest.importorskip("hl7core")
    pytest.importorskip("hl7core_bench", reason="hl7core_bench (the _bench extension, HL7CORE_BUILD_BENCH) is not built in this install")
    p = subprocess.run([sys.executable, "-c", "import hl7core, hl7core_bench; print(hl7core.__file__)"],
                       capture_output=True, text=True, timeout=60)
    assert p.returncode == 0, p.stderr[-300:]
    assert p.stdout.strip() == hc.__file__


def test_hl7core_py_extract_values_count_and_group():
    """frugal: verifies ISS-172  the timed call reports (0, 0, values) with values = the oracle's token count; extract is per message
    (not in the group sweep) while the scan engine is."""
    pytest.importorskip("hl7core")
    recs = run_bench.load_records(str(EDGE))
    fn = run_bench.MAKERS["hl7core-py"]("extract")
    assert not hasattr(fn, "group") and ("hl7core-py", "extract") not in run_bench.GROUPABLE
    assert ("hl7core-py", "extract-scan") in run_bench.GROUPABLE
    got = [fn(m) for m in recs]
    assert all(g[:2] == (0, 0) for g in got) and sum(g[2] for g in got) == oracle(recs)[5]


@pytest.mark.slow  # ~35 s: 300 messages of every corpus class
def test_hl7core_py_matches_oracle_on_first_300_corpus_heads():
    """frugal: verifies ISS-206  hl7core-py extract/4 (hl7core_bench.EqExtract, the core plan route) equals the oracle (numeric:touched:
    sum_bits, errors 0) on the first 300 messages of every generated corpus class."""
    pytest.importorskip("hl7core")
    files = [S.BENCH / "corpus" / f"{c}.hl7" for c in S.CORPUS]
    if not all(f.exists() for f in files):
        pytest.skip("bench corpus not generated")
    fn = run_bench.MAKERS["hl7core-py"]("extract")
    if fn is None:
        pytest.skip("hl7core_bench.EqExtract not installed")
    for f in files:
        ck, errs = run_bench.extract_checksum(fn, run_bench.load_records(str(f))[:300])
        assert (ck, errs) == (_want(f, 300), 0), f.name


@pytest.mark.parametrize("task", ["parse", "tokenize"])
def test_hl7core_py_parse_task_has_a_maker(monkeypatch, task):
    """`parse` (the renamed tokenize, ISS-332) is `Message.parse` on one reused handle for hl7core-py (ISS-434): the timed call re-parses the
    record into the same Message and reports no counts (they are lexical, untimed). A fake binding: no build needed."""
    import types
    calls, made = [], []

    class FakeMessage:
        def __init__(self, data):
            made.append(self)

        def parse(self, data):
            calls.append(data)

        def __len__(self):
            return 3
    hc = types.ModuleType("hl7core")
    hc.Message = FakeMessage
    monkeypatch.setitem(__import__("sys").modules, "hl7core", hc)
    fn = run_bench._make_hl7core_py(task)
    assert callable(fn)
    a, b = fn.prep("MSH|^~\\&|A\rPID|1"), fn.prep("MSH|x")  # latin-1 bytes, encoded outside the timer
    assert a == b"MSH|^~\\&|A\rPID|1"
    assert fn(a) == run_bench._NO_COUNTS and fn(b) == run_bench._NO_COUNTS
    assert calls == [a, b] and len(made) == 1  # one handle, reused


def test_hl7core_py_scan_is_a_separate_non_comparable_task():
    """frugal: verifies ISS-172  the legacy type-gated float32 C ABI scan stays as `extract-scan` (own tag): its `numbers` differ from
    the definition's numeric tokens on the edge fixture (it decodes by OBX-2 type, not by the shared rule); the counts still agree."""
    pytest.importorskip("hl7core")
    hc = run_bench._scan_api()  # ISS-184: hl7core_bench
    if hc is None:
        pytest.skip("no scan hooks installed (hl7core_bench missing)")
    assert run_bench.SEMANTICS["extract-scan"] == "extract-scan/1" != run_bench.SEMANTICS["extract"]
    recs = run_bench.load_records(str(EDGE))
    fn = run_bench.MAKERS["hl7core-py"]("extract-scan")
    assert fn is not None and fn.group == 1
    _, _, _, seg, obx, val = oracle(recs)
    assert [sum(x) for x in zip(*[fn(m) for m in recs])] == [seg, obx, val]
    assert sum(hc.scan([m], "extract")[5] for m in recs) != oracle(recs, v4=False)[0]


# ---------------------------------------------------------------- records glue
READBACK_MSGS = [
    "MSH|^~\\&|A|B|C|D|20250101120000||ORU^R01|C1|P|2.5\rPID|1||123^^^X||N^M\rPV1|1|I|W^1\rOBR|1|a|b\rOBX|1|NM|x||1^2~3.5|u\rOBX|2|ST|y||abc^1x3~7\r",  # no exponent token: those are the f64 engine's (tested in eval/tests/bindings/python/test_bench_extras.py)
    "MSH|#$\\&|A|B|C|D|20250101120000||ORU#R01|C1|P|2.5\rPID|1||123\rOBX|1|NM|x||1#2$3.5|u\rOBX|2|ST|y||1^2#4$x\r",
    "MSH|-+\\&|A|B|C|D|20250101120000||ORU|C1|P|2.5\rOBX|1|NM|x||5-2+3.5|u\rOBX|2|NM|x||1.5\r",
    "MSH|^.\\&|A|B|C|D|20250101120000||ORU|C1|P|2.5\rOBX|1|NM|x||5.2^3|u\rOBX|2|NM|x||1.5\r",
    "MSH|^~\\&|A|B|C|D|20250101120000||ORU|C1|P|2.5\rOBX|1|NM|x||\rOBX|2|NM|x||^|u\rOBX|3|NM|x||1^^2\r",
    "MSH|^~\\&|A|B|C|D|20250101120000||ORU|C1|P|2.5\rPID|1||1\rPID|2||22\rOBR|1|a\rOBR|2|bb|c\r",
    "MSH|^~\\&|A|B|C|D|20250101120000||ORU|C1|P|2.5\rOBX|1|ST|x||café^12\rOBX|2|NM|x||3^4\r",
]


def _all_msgs():
    msgs = list(READBACK_MSGS)
    for f in FIXTURES:
        msgs += run_bench.load_records(str(_fix(f)))[:LIMIT]
    return msgs


def test_hl7core_py_records_accessor_path_equals_the_fallback(monkeypatch):
    """frugal: verifies ISS-181  the records glue with hl7core_bench.segment_field_table (ISS-241; formerly Batch.extras_table) gives the same checksum string and error count as the
    ISS-167/179 loop (flag hidden) on every fixture (incl. records_edge) and the number-character-separator messages."""
    hb = pytest.importorskip("hl7core_bench")
    if not getattr(hb, "HAS_SEGMENT_FIELD_TABLE", False):
        pytest.skip("installed hl7core predates ISS-241")
    import records_glue
    fast = records_glue.make("hl7core-py")
    monkeypatch.setattr(hb, "HAS_EXTRAS_EPOCH", False)
    no_epoch = records_glue.make("hl7core-py")  # table read, Python datetime per row (ISS-181 part 1, ISS-194)
    monkeypatch.undo()
    monkeypatch.setattr(hb, "HAS_SEGMENT_FIELD_TABLE", False)
    slow = records_glue.make("hl7core-py")
    monkeypatch.undo()
    assert fast.table_read is not None and slow.table_read is None
    msgs = _all_msgs()
    sets = [msgs] + [run_bench.load_records(str(_fix(f)))[:LIMIT] for f in FIXTURES]
    for recs in sets:
        want = records_glue.stream_checksum(slow, [recs])
        assert records_glue.stream_checksum(fast, [recs]) == want
        assert records_glue.stream_checksum(no_epoch, [recs]) == want


def test_hl7core_py_records_epoch_accessor_is_optional(monkeypatch):
    """frugal: verifies ISS-193  an install with segment_field_table but without hl7core_bench.extras_epoch_ns (HAS_EXTRAS_EPOCH absent) still
    gives the definition's checksum on records_edge (rejected messages, odd timestamps): timestamp_ns stays the Python datetime."""
    hb = pytest.importorskip("hl7core_bench")
    if not getattr(hb, "HAS_SEGMENT_FIELD_TABLE", False):
        pytest.skip("installed hl7core predates ISS-241")
    import records_glue
    monkeypatch.delattr(hb, "HAS_EXTRAS_EPOCH", raising=False)
    fn = records_glue.make("hl7core-py")
    recs = run_bench.load_records(str(_fix("records_edge")))
    assert records_glue.stream_checksum(fn, [recs])[0] == "3:13:4043400000000000:11050428599373000000:194"


def test_hl7core_py_records_waveform_is_not_an_error_path():
    """frugal: verifies ISS-181  the waveform corpus records (about 16 600 samples in one OBX-5, which records keeps as a string and
    never number-tests) produce no errors for hl7core-py and the same checksum as python-hl7: its low us/msg is the absence of number
    work, not rejected messages (a misreading in the first ISS-181 profile). Skipped when the corpus or a library is missing."""
    pytest.importorskip("hl7core")
    pytest.importorskip("hl7")
    path = S.BENCH / "corpus" / "waveform.hl7"
    if not path.exists():
        pytest.skip("eval/benches/corpus/waveform.hl7 not generated")
    import records_glue
    recs = run_bench.load_records(str(path))[:12]
    a = records_glue.stream_checksum(records_glue.make("hl7core-py"), [recs])
    b = records_glue.stream_checksum(records_glue.make("python-hl7"), [recs])
    assert a == b and a[1] == 0 and a[0].startswith("12:")


def test_hl7core_py_has_a_records_glue():
    """frugal: verifies ISS-167  hl7core-py meets the definition through the generic ParsePlanExtractor (no bindings, extras column)."""
    pytest.importorskip("hl7core")
    assert S.G.make("hl7core-py") is not None and S.G.make("nope") is None
    assert run_bench.MAKERS["hl7core-py"]  # still a measured contestant for the other tasks


@pytest.mark.parametrize("name", CORE)
def test_accepts_and_rejects_per_the_definition(name):
    S.check_records_accepts_and_rejects_per_the_definition(name)


@pytest.mark.parametrize("label", CORE)
def test_contestant_agrees_with_reference_on_fixtures(label):
    S.check_records_agree_with_reference_on_fixtures(label)


@pytest.mark.parametrize("label", [pytest.param("hl7core-py", marks=pytest.mark.slow)])  # ~15 s
def test_contestant_agrees_with_reference_on_corpus_heads(label):
    S.check_records_agree_with_reference_on_corpus_heads(label)


@pytest.mark.parametrize("label", CORE)
def test_documented_library_limits(label, tmp_path):
    S.check_records_documented_library_limits(label, tmp_path)


@pytest.mark.parametrize("name", CORE)
def test_msh12_is_required_for_every_contestant(name):
    """frugal: verifies ISS-167  owner decision: MSH-7, MSH-10 and MSH-12 are required; a message missing MSH-12 is one error."""
    S.check_msh12_is_required(name)


def test_hl7core_py_obx_row_counting(tmp_path):
    """frugal: verifies ISS-167  the ParsePlanExtractor stores only non-empty fields: empty OBX segments are still rows when the message has
    another OBX (store_rows has one row per OBX); a message whose only OBX is entirely empty counts 0 rows (RESULTS_NOTES.md)."""
    pytest.importorskip("hl7core")
    G = S.G
    hdr = "MSH|^~\\&|A|B|C|D|20200101120000-0500||ORU^R01|%s|P|2.3\r"
    msgs = [hdr % "R1" + "OBX|1|NM|a||1\rOBX\rOBX||||\rOBX|4|ST|b||x", hdr % "R2" + "PID|1||p", hdr % "R3" + "OBX|"]
    fn = G.make("hl7core-py")
    c, e = G.stream_checksum(fn, [msgs])
    assert c.split(":")[:2] == ["3", "4"] and e == 0  # R1: 4 rows, R2: 0, R3: the documented 0 (python-hl7 would count 1)
    assert G.stream_checksum(G.make("python-hl7"), [msgs])[0].split(":")[:2] == ["3", "5"]


# ---------------------------------------------------------------- group sweeps and batched mode
def test_hl7core_py_counts_agree_across_group_sizes(tmp_path):
    pytest.importorskip("hl7core")
    _, lst = S.group_corpus(tmp_path)
    for task in ("extract-scan",):  # frugal: verifies ISS-172  the grouped engine is the scan task (tokenize is per message since ISS-434)
        seen = {}
        for g in (None, 1, 8, 512):
            r = S.group_child(tmp_path, lst, "hl7core-py", task, g)
            assert r["group"] == (g or 1) and r["errors"] == 0 and r["messages"] == 37
            seen[g] = (r["checks"], r["prefix_checks"])
        assert len({json.dumps(v, sort_keys=True) for v in seen.values()}) == 1, seen
        assert seen[1][0]["segments"] > 0 and (task == "tokenize" or seen[1][0]["values"] > 0)


def test_child_run_restores_group(tmp_path):  # frugal: verifies ISS-189
    pytest.importorskip("hl7core")
    _, lst = S.group_corpus(tmp_path)
    run_bench._GROUP[0] = 1
    r = S.group_child(tmp_path, lst, "hl7core-py", "tokenize", 100)
    assert r["group"] == 100 and run_bench._GROUP[0] == 1


def test_scan_one_matches_scan_of_one():
    hc = run_bench._scan_api()
    if hc is None or not hasattr(hc, "scan_one"):
        pytest.skip("installed hl7core has no scan_one (hl7core_bench missing; build bindings/python)")
    from tests.python.hl7core_py._msgs import oru
    m = oru(obx=("147842^HR^MDC||72~73^74|bpm",))
    for mode in ("tokenize", "extract"):
        assert tuple(hc.scan([m], mode)) == hc.scan_one(m, mode)
        assert hc.scan_one(m.encode(), mode) == hc.scan_one(m, mode)
    assert hc.scan_one("not hl7", "tokenize")[1] == 1  # rejected: errors = 1
    with pytest.raises(ValueError):
        hc.scan_one(m, "bogus")


@pytest.mark.skipif(S.importlib.util.find_spec("hl7core") is None, reason="hl7core not installed")
def test_hl7core_py_full_take_counts_agree_across_take_sizes(tmp_path):  # frugal: verifies ISS-183
    _, lst = S.group_corpus(tmp_path)
    seen = {}
    for g in (None, 1, 8, 512):
        r = S.group_child(tmp_path, lst, "hl7core-py", "full-take", g)
        assert r["group"] == (g or 1) and r["errors"] == 0 and r["messages"] == 37 and r["task"] == "full-take"
        assert r["semantics"] == "full-take/1" and r["layer"] == "app"
        seen[g] = (r["checks"], r["prefix_checks"])
    assert len({json.dumps(v, sort_keys=True) for v in seen.values()}) == 1, seen
    assert seen[1][0]["segments"] > 0


@pytest.mark.parametrize("contestant", CORE)
@pytest.mark.parametrize("task", ["tokenize", "extract", "records"])
def test_batched_row_equals_per_message_row(tmp_path, contestant, task):  # frugal: verifies ISS-189
    S.check_batched_row_equals_per_message_row(tmp_path, contestant, task)


# frugal: verifies ISS-296
def test_hl7core_py_full_rows_group_labels(tmp_path):
    pytest.importorskip("hl7core")
    _, lst = S.group_corpus(tmp_path, 20)
    assert S.group_child(tmp_path, lst, "hl7core-py", "full-rows", None)["group"] == 512  # un-swept
    r = S.group_child(tmp_path, lst, "hl7core-py", "full-rows", 8)
    assert r["group"] == 8 and r["messages"] == 20 and r["errors"] == 0 and r["semantics"] == "full-rows/2"


# frugal: verifies ISS-296
@pytest.mark.parametrize("name", run_bench.GLUE_CONTESTANTS)
def test_glue_contestant_full_take_smoke(tmp_path, name):
    pytest.importorskip("hl7core")
    pytest.importorskip("numpy")
    _, lst = S.group_corpus(tmp_path, 20)
    rows = S.glue_rows(tmp_path, lst, name)
    for g, r in rows.items():
        assert r["group"] == g and r["messages"] == 20 and r["errors"] == 0
        assert r["semantics"] == "full-take/1" and r["layer"] == "app" and r["version"].startswith(name)
    assert name not in run_bench.DEFAULT_PY and (name, "full-take") in run_bench.GROUPABLE


def test_glue_built_but_not_loading_fails_not_skips(tmp_path, monkeypatch):
    # regression: a stale build/glue (pre-ABI-7 libhl7core_c.so) was reported as a skip, hiding the broken build
    (tmp_path / "build" / "glue").mkdir(parents=True)
    (tmp_path / "build" / "glue" / "libhl7core_c.so").write_bytes(b"")
    monkeypatch.setattr(run_bench, "ROOT", tmp_path)

    def no_load(*a, **k):
        raise SystemExit("hl7c_abi_version 6, expected 7")

    monkeypatch.setattr(run_bench, "child_run", no_load)
    with pytest.raises(pytest.fail.Exception, match="does not load"):
        S.glue_rows(tmp_path, tmp_path / "list.txt", "glue-x")
    (tmp_path / "build" / "glue" / "libhl7core_c.so").unlink()
    with pytest.raises(pytest.skip.Exception, match="not built"):
        S.glue_rows(tmp_path, tmp_path / "list.txt", "glue-x")


# ---------------------------------------------------------------- bytes >= 0x80 (ISS-485)
_HI = (b"MSH|^~\\&|A|B|C|D|20250101120000||ORU^R01|C1|P|2.5\r"
       b"PID|1||123||M\xfcller^J\xe9r\xf4me\rPV1|1|I|ICU^B\xe92\r"
       b"OBR|1|||8867-4^HR\xb0\r"
       b"OBX|1|NM|8867-4^HR||72~7\xb03^74|bpm\r"
       b"OBX|2|NM|8310-5^T\xb0||36.6|\xb0C\r",
       b"MSH|^~\\&|A|B|C|D|20250101120001||ORU^R01|C2|P|2.5\r"
       b"PID|1||456||\xc5str\xf6m\r"
       b"OBR|1|||69121^MDC_OBS_WAVE_ECG^MDC\r"
       b"OBX|1|NA|w\xe9||0.1~0.2~\xff~0.3\r")


def _hi_corpus(tmp_path):
    p = tmp_path / "hi.hl7"
    p.write_bytes(b"\n\n".join(_HI) + b"\n\n")
    return p


def _eq_fn():
    pytest.importorskip("hl7core")
    fn = run_bench.MAKERS["hl7core-py"]("extract")
    if fn is None:
        pytest.skip("hl7core_bench.EqExtract not installed")
    return fn


def test_hl7core_py_extract_checksum_equals_cpp_on_bytes_above_0x7f(tmp_path):
    """frugal: verifies ISS-485  records holding bytes >= 0x80 (in PID/PV1/OBR, i.e. `touched`, and in OBX-5): hl7core-py extract over the
    bytes records the child loads equals hl7core_runner --extract-checksum; a latin-1 str record (an audit caller) gives the same, not
    its UTF-8 re-encoding."""
    fn = _eq_fn()
    p = _hi_corpus(tmp_path)
    cpp = S._checksums("cpp", S._cmd("cpp"), [p])[p.name]
    raw = run_bench.load_records(str(p), raw=True)
    assert all(isinstance(r, bytes) for r in raw) and [len(r) for r in raw] == [len(r) for r in run_bench.load_records(str(p))]
    assert run_bench.extract_checksum(fn, raw) == cpp
    assert run_bench.extract_checksum(fn, run_bench.load_records(str(p))) == cpp


def test_hl7core_py_extract_child_times_bytes_records(tmp_path, monkeypatch):
    """frugal: verifies ISS-485  the hl7core-py extract child loads its records as bytes (untimed) and hands bytes to the timed call; the
    load mode is reset after the row."""
    real = _eq_fn()
    seen = set()

    def maker(task):
        def fn(m):
            seen.add(type(m))
            return real(m)
        fn.raw_input = real.raw_input
        return fn

    monkeypatch.setitem(run_bench.MAKERS, "hl7core-py", maker)
    lst = tmp_path / "list.txt"
    lst.write_text(f"{_hi_corpus(tmp_path)}\n")
    out = tmp_path / "row.json"
    run_bench.child_run(argparse.Namespace(contestant="hl7core-py", task="extract", corpus=None, corpus_list=str(lst), label="hi",
                                           threads=1, budget=0, min_passes=1, child_group=None, out=str(out)))
    d = json.loads(out.read_text())
    assert seen == {bytes} and d["raw_input"] is True and run_bench._RAW[0] is False
    assert d["row"]["errors"] == 0 and d["row"]["messages"] == 2 and d["row"]["bytes"] == sum(len(r.strip(b"\r\n")) for r in _HI)


def test_version_probe_reads_package_version(monkeypatch):  # frugal: verifies ISS-246  not dist metadata (absent on PYTHONPATH)
    import sys
    import types
    fake = types.ModuleType("hl7core")
    fake.__version__, fake.ABI_VERSION = "9.8.7", 7
    monkeypatch.setitem(sys.modules, "hl7core", fake)
    assert run_bench.contestant_version("hl7core-py") == "hl7core-py 9.8.7 abi7"


def test_touch_skips_an_empty_batch_and_reads_a_full_one_through_buffers():
    """frugal: verifies ISS-543  the sink touch adds nothing for a batch with no rows (no buffer is read: the C++ runner skips it too) and
    for a batch with rows reads every buffer through one Batch.buffers() call."""
    import numpy as np

    class Raw:
        def __init__(self, rows):
            self.rows, self.calls = rows, 0

        def buffers(self):
            self.calls += 1
            return [(None, None, np.arange(3, dtype=np.uint8))]

    class B:
        def __init__(self, rows):
            self.raw, self._info = Raw(rows), [{"type": 1, "nullable": False}]

    empty, full = B(0), B(2)
    assert run_bench._touch_bytes(empty) == 0 and empty.raw.calls == 0
    assert run_bench._touch_bytes(full) == 2 + 3 + 2 and full.raw.calls == 1  # rows + nbytes + last byte
