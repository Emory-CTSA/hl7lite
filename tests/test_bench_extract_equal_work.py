"""Equal-work `extract` task (ISS-169, plan Q5; definition: bench/SPEC.md "extract"). Every contestant reads every field of every PID/PV1/OBR
segment (raw text length) and tests every OBX-5 repetition/component with the shared number rule (bench/records.py, no OBX-2 gate); the
checksum "numeric:touched:sum_bits" is compared with an independent lexical oracle: the Python contestants in-process (python-hl7, hl7apy,
hl7lite of the environment) and as pinned checkouts (build/refs), the native runners (`--extract-checksum`) on the committed fixtures, the
first records of bench/corpus when generated, and a smoke `--task extract` row per runner (errors, equivalence counts, manifest flags).
A runner whose toolchain or binary is absent (or predates ISS-169) is skipped, never approximated. Documented library limits are pinned as
such: hl7lite's HierarchicalMessage rejects a message without PID/PV1/OBR-before-OBX and HAPI rejects a message without MSH-12. hl7core-py
(ISS-172) meets the definition through the generic Extractor (as `records`); its legacy C ABI scan is the non-comparable task `extract-scan`.
frugal: verifies ISS-169, verifies ISS-172
"""
import argparse
import importlib.util
import os
import re
import shutil
import struct
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
BENCH = ROOT / "bench"
FIX = ROOT / "tests" / "fixtures"
sys.path.insert(0, str(BENCH))
import run_bench  # noqa: E402

EDGE = FIX / "extract_edge.hl7"
FIXTURES = ("adt", "alarm", "lab", "vitals", "waveform", "repeats", "corpus_lf", "corpus_crlf", "records_edge", "extract_edge")
CORPUS = ("adt", "alarm", "lab", "vitals", "mixed")  # bench/corpus (generated, not committed): first records
LIMIT = 40
HAPI = BENCH / "third_party" / "hapi"
NUM = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)\Z", re.ASCII)


# ---------------------------------------------------------------- independent oracle (no library: raw text only)
def oracle(recs):
    """-> (numeric, touched, sum, segments, obx, values) of the records, by the definition on the raw text (segments split on CR/LF,
    fields on `|`, OBX-5 tokens on `~` and `^`; the sum is one sequential double sum in message and token order)."""
    numeric = touched = nseg = nobx = nval = 0
    total = 0.0
    for rec in recs:
        for seg in (s for s in re.split(r"[\r\n]", rec) if s):
            f = seg.split("|")
            nseg += 1
            if f[0] in ("PID", "PV1", "OBR"):
                touched += sum(len(x) for x in f[1:])
            elif f[0] == "OBX":
                nobx += 1
                if len(f) > 5 and f[5]:
                    toks = re.split(r"[~^]", f[5])
                    nval += len(toks)
                    for t in toks:
                        if NUM.match(t):
                            numeric += 1
                            total += float(t)
    return numeric, touched, total, nseg, nobx, nval


def _want(path, limit=None):
    n, t, s, *_ = oracle(run_bench.load_records(str(path))[:limit])
    return f"{n}:{t}:{struct.pack('>d', s).hex()}"


def _fix(name):
    return FIX / f"{name}.hl7"


def test_oracle_pins_the_edge_fixture():
    """The hand-checked definition: 11 numeric tokens summing to 37.75 (12 5. .5 +3 -0 / 1 2 4 / 1 2 / 7.25; abc 1e3 ' 5' x nan inf 1_0 are not numbers)."""
    n, t, s, seg, obx, val = oracle(run_bench.load_records(str(EDGE)))
    assert (n, s, seg, obx) == (11, 37.75, 27, 14) and t > 0 and val >= n


# ---------------------------------------------------------------- Python contestants, in-process
def _inproc():
    out = []
    for name, mod in (("python-hl7", "hl7"), ("hl7apy", "hl7apy"), ("hl7lite", "hl7lite"), ("hl7core-py", "hl7core")):
        if importlib.util.find_spec(mod):
            out.append(name)
    return out


def _fn(name, task="extract"):
    if name == "hl7lite" and not hasattr(__import__("hl7lite.hl7_ds", fromlist=["x"]), "HierarchicalMessage"):
        pytest.skip("hl7lite without HierarchicalMessage")
    return run_bench.MAKERS[name](task)


@pytest.mark.parametrize("name", ["python-hl7", "hl7apy", "hl7lite", "hl7core-py"])
@pytest.mark.parametrize("fix", FIXTURES)
def test_python_contestant_matches_oracle(name, fix):
    if name not in _inproc():
        pytest.skip(f"{name} not installed")
    ck, errs = run_bench.extract_checksum(_fn(name), run_bench.load_records(str(_fix(fix))))
    if name == "hl7lite" and fix == "records_edge":
        assert errs == 3  # HierarchicalMessage limit (RESULTS_NOTES.md): no PID/PV1/OBR before an OBX raises
        return
    assert errs == 0
    assert ck == _want(_fix(fix))


@pytest.mark.parametrize("name", ["python-hl7", "hl7apy", "hl7lite", "hl7core-py"])
def test_no_error_on_non_numeric_text_or_short_obx(name):
    """Gap (extract/2): float() on NM text that is not a number raised (message counted as an error) and a short OBX raised IndexError."""
    if name not in _inproc():
        pytest.skip(f"{name} not installed")
    fn = _fn(name)
    for m in run_bench.load_records(str(EDGE)):
        fn(m)  # must not raise
    x1 = run_bench.load_records(str(EDGE))[0]
    if name != "hl7core-py":  # its timed call reports (0, 0, values): segments/obx are counted lexically after the timer (ISS-172)
        assert fn(x1)[1] == 11  # all 11 OBX counted, the non-numeric ones add nothing


@pytest.mark.parametrize("name", ["python-hl7", "hl7apy", "hl7lite", "hl7core-py"])
def test_commit_only_for_completed_messages(name):
    """A message that raises leaves the accumulators untouched (the `records` rule)."""
    if name not in _inproc():
        pytest.skip(f"{name} not installed")
    fn = _fn(name)
    run_bench._XC[:] = [0, 0]
    run_bench._ACC[0] = 0.0
    with pytest.raises(Exception):
        fn("not an HL7 message")
    assert run_bench._XC == [0, 0] and run_bench._ACC[0] == 0.0


def test_extract_np_counts_like_extract():
    if "hl7lite" not in _inproc():
        pytest.skip("hl7lite not installed")
    np = pytest.importorskip("numpy")  # noqa: F841
    recs = run_bench.load_records(str(EDGE))
    a, ea = run_bench.extract_checksum(_fn("hl7lite"), recs)
    b, eb = run_bench.extract_checksum(_fn("hl7lite", "extract-np"), recs)
    assert (ea, eb) == (0, 0) and a.split(":")[:2] == b.split(":")[:2]
    assert float(struct.unpack(">d", bytes.fromhex(a.split(":")[2]))[0]) == pytest.approx(
        struct.unpack(">d", bytes.fromhex(b.split(":")[2]))[0])


def test_semantics_tags_bumped():
    assert run_bench.SEMANTICS["extract"] == "extract/3" and run_bench.SEMANTICS["extract-np"] == "extract-np/2"
    assert "`extract/3`" in (BENCH / "SPEC.md").read_text()


# ---------------------------------------------------------------- pinned hl7lite checkouts (child process, PYTHONPATH = the checkout)
def _ref(version):
    p = ROOT / "build" / "refs" / f"hl7lite-{version}"
    return p if (p / "hl7lite").is_dir() else None


@pytest.mark.parametrize("version,name", [("0.1.0", "hl7lite"), ("0.1.5", "hl7lite-0.1.5"), ("0.2.0", "hl7lite-0.2.0")])
def test_pinned_hl7lite_matches_oracle(version, name):
    ref = _ref(version)
    if ref is None:
        pytest.skip(f"build/refs/hl7lite-{version} not built (tools/hl7lite_ref.sh {version})")
    files = [_fix(f) for f in FIXTURES]
    env = dict(os.environ, PYTHONPATH=str(ref), HL7LITE_REF=str(ref))
    p = subprocess.run([sys.executable, str(BENCH / "extract_audit.py"), name, *map(str, files)], env=env, capture_output=True,
                       text=True, timeout=600)
    assert p.returncode == 0, p.stderr[-300:]
    got = {ln.split()[1]: ln.split()[2:] for ln in p.stdout.splitlines()}
    for f in FIXTURES:
        want = _want(_fix(f))
        ck, errs = got[f"{f}.hl7"]
        if f == "records_edge":
            assert int(errs) == 3  # HierarchicalMessage limit
        else:
            assert (ck, errs) == (want, "0"), f


def test_hl7core_py_extract_agrees_with_the_definition():
    """frugal: verifies ISS-172  hl7core-py extract is equal work through the Extractor: the audit CLI runs it (no refusal) and its
    checksum equals the lexical oracle's on the committed fixtures (incl. extract_edge/records_edge), errors 0."""
    pytest.importorskip("hl7core")
    p = subprocess.run([sys.executable, str(BENCH / "extract_audit.py"), "hl7core-py", *[str(_fix(f)) for f in FIXTURES]],
                       capture_output=True, text=True, timeout=600)
    assert p.returncode == 0, p.stderr[-300:]
    got = {ln.split()[1]: ln.split()[2:] for ln in p.stdout.splitlines()}
    for f in FIXTURES:
        assert got[f"{f}.hl7"] == [_want(_fix(f)), "0"], f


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


def test_hl7core_py_scan_is_a_separate_non_comparable_task():
    """frugal: verifies ISS-172  the legacy type-gated float32 C ABI scan stays as `extract-scan` (own tag): its `numbers` differ from
    the definition's numeric tokens on the edge fixture (it decodes by OBX-2 type, not by the shared rule); the counts still agree."""
    pytest.importorskip("hl7core")
    hc = run_bench._scan_api()  # ISS-184: hl7core.bench
    if hc is None:
        pytest.skip("no scan hooks installed (hl7core.bench missing)")
    assert run_bench.SEMANTICS["extract-scan"] == "extract-scan/1" != run_bench.SEMANTICS["extract"]
    recs = run_bench.load_records(str(EDGE))
    fn = run_bench.MAKERS["hl7core-py"]("extract-scan")
    assert fn is not None and fn.group == 1
    _, _, _, seg, obx, val = oracle(recs)
    assert [sum(x) for x in zip(*[fn(m) for m in recs])] == [seg, obx, val]
    assert sum(hc.scan([m], "extract")[5] for m in recs) != oracle(recs)[0]


# ---------------------------------------------------------------- native runners
def _cpp():
    p = Path(os.environ.get("HL7BENCH_CPP_BIN", ROOT / "build" / "release" / "bench" / "runners" / "hl7core" / "hl7core_runner"))
    return [str(p)] if p.exists() else None


def _go():
    p = BENCH / "runners" / "go" / "build" / "hl7bench-go"
    return [str(p)] if p.exists() else None


def _rust():
    p = Path(os.environ.get("HL7BENCH_RUST_BIN", BENCH / "third_party" / "rust-target" / "release" / "hl7bench-rust"))
    return [str(p)] if p.exists() else None


def _java():
    d = Path(os.environ.get("HL7BENCH_JAVA_CLASSES", BENCH / "runners" / "java" / "build"))
    if not shutil.which("java") or not (d / "Runner.class").exists() or not HAPI.is_dir():
        return None
    return ["java", "-cp", f"{d}{os.pathsep}{HAPI}/*", "Runner"]


RUNNERS = {"cpp": _cpp, "go": _go, "rust": _rust, "java": _java}
TAG = {"cpp": "hl7core", "go": "go", "rust": "rust", "java": "java"}
MANIFEST = {"cpp": "hl7core", "go": "go-esequiel378-hl7", "rust": "rust-hl7-parser", "java": "java-hapi-hl7v2"}


def _cmd(name):
    cmd = RUNNERS[name]()
    if cmd is None:
        pytest.skip(f"{name} runner not built")
    p = subprocess.run(cmd + ["--extract-checksum", str(EDGE)], capture_output=True, text=True, timeout=300)
    if p.returncode != 0 or TAG[name] not in p.stdout:
        pytest.skip(f"{name} runner predates ISS-169 (rebuild it with its bench/runners/manifest.json build command)")
    return cmd


def _checksums(name, cmd, files, limit=None):
    p = subprocess.run(cmd + ["--extract-checksum"] + (["--limit", str(limit)] if limit else []) + [str(f) for f in files],
                       capture_output=True, text=True, timeout=600, cwd=ROOT)
    assert p.returncode == 0, (name, p.stderr[-300:])
    out = {}
    for ln in p.stdout.splitlines():
        t = ln.split()
        if len(t) == 4 and t[0] == TAG[name]:
            out[t[1]] = (t[2], int(t[3]))
    return out


@pytest.mark.parametrize("name", list(RUNNERS))
def test_native_runner_matches_oracle_on_fixtures(name):
    cmd = _cmd(name)
    got = _checksums(name, cmd, [_fix(f) for f in FIXTURES])
    assert set(got) == {f"{f}.hl7" for f in FIXTURES}
    for f in FIXTURES:
        ck, errs = got[f"{f}.hl7"]
        if name == "java" and f == "records_edge":
            assert errs == 1  # HAPI limit: a message without MSH-12 (E3) is not parsed; the rest equal the oracle's per-message values
            continue
        assert (ck, errs) == (_want(_fix(f)), 0), (name, f)


@pytest.mark.parametrize("name", list(RUNNERS))
def test_native_runner_matches_oracle_on_corpus_heads(name):
    cmd = _cmd(name)
    files = [BENCH / "corpus" / f"{c}.hl7" for c in CORPUS]
    if not all(f.exists() for f in files):
        pytest.skip("bench corpus not generated")
    got = _checksums(name, cmd, files, limit=LIMIT)
    for f in files:
        assert got[f.name] == (_want(f, LIMIT), 0), (name, f.name)


def test_python_contestants_match_native_on_corpus_heads():
    files = [BENCH / "corpus" / f"{c}.hl7" for c in CORPUS]
    if not all(f.exists() for f in files):
        pytest.skip("bench corpus not generated")
    for name in _inproc():
        fn = _fn(name)
        for f in files[:3]:  # hl7apy is slow: three corpus files, 40 messages each
            ck, errs = run_bench.extract_checksum(fn, run_bench.load_records(str(f))[:LIMIT])
            assert (ck, errs) == (_want(f, LIMIT), 0), (name, f.name)


@pytest.mark.parametrize("name", list(RUNNERS))
def test_native_extract_row_counts_and_errors(name, tmp_path):
    """A smoke `--task extract` row through the manifest command: no errors, equivalence counts (segments/obx/values, taken after the timer)
    equal the oracle's lexical counts, and the hl7core runner is started with --eq (the equal-work path, not the f32 engine)."""
    _cmd(name)
    spec = run_bench.load_manifest()[MANIFEST[name]]
    if name == "cpp":
        assert "--eq" in spec["cmd"]
    lst = run_bench.write_list("g", [EDGE], tmp_path)
    a = argparse.Namespace(budget=0.2, min_passes=1)
    row = run_bench.run_external(a, MANIFEST[name], spec, "extract", ("g", lst, [EDGE]), 1, tmp_path)[0]
    assert not row.get("skipped"), row
    _, _, _, seg, obx, val = oracle(run_bench.load_records(str(EDGE)))
    assert row["errors"] == 0 and row["semantics"] == "extract/3"
    assert row["checks"] == {"segments": seg, "obx": obx, "values": val}
    assert row["prefix_checks"] == {"segments": seg, "obx": obx, "values": val}


def test_python_extract_row_counts_agree_with_native():
    """The Python contestants report the same equivalence counts as the oracle (library tokens vs lexical)."""
    recs = run_bench.load_records(str(EDGE))
    _, _, _, seg, obx, val = oracle(recs)
    for name in _inproc():
        fn = _fn(name)
        got = [sum(x) for x in zip(*[fn(m) for m in recs])]
        assert got == ([0, 0, val] if name == "hl7core-py" else [seg, obx, val]), name  # frugal: verifies ISS-172


# ---------------------------------------------------------------- ISS-179: the bulk number helpers are the definition, exactly
def _ref_numbers(tokens, total):
    """The definition token by token: rule test, float(), one sequential `+=` (never sum(): 3.12's float sum is compensated)."""
    n = 0
    for t in tokens:
        if NUM.match(t):
            n += 1
            total += float(t)
    return n, total


def _ref_texts(texts, comp, rep, total):
    toks = []
    for t in texts:
        toks.extend((t.replace(rep, comp) if rep != comp else t).split(comp))
    n, total = _ref_numbers(toks, total)
    return len(toks), n, total


def _bits(x):
    return struct.pack(">d", x)


EXACT_CASES = [
    [], [""], ["", ""], ["1"], ["1e3"], ["1", "2e1", "3"], ["inf", "nan", "-inf", "Infinity", "NaN", "+inf"],
    ["1_0", " 1", "1 ", "\t2", "3\n", "٣", "1٣", "0x10", "1e", "e1", "--1", "+-1", "1+1", "1.2.3", "+", "-", ".", "+.", "-."],
    ["5.", ".5", "+.5", "-.5", "-0", "+0", "00012", "0.", "-0.0", "123456789012345678901234567890", "1" * 400],
    ["1", "", "2", "", "", "3"], ["a\x1fb", "1", "2"], ["1\x1f2", "3"], ["1", "2", "\x1f", "4"], ["é", "1"],
]


@pytest.mark.parametrize("tokens", EXACT_CASES, ids=lambda t: repr(t)[:30])
@pytest.mark.parametrize("start", [0.0, -0.0, 0.1, 1e16, 3.5])
def test_numbers_sum_is_the_definition(tokens, start):
    """frugal: verifies ISS-179  records.numbers_sum (the shared bulk helper behind every extract contestant) returns the same
    (count, double sum) bits as the per-token rule loop: exponent/inf/nan/space/underscore/non-ASCII digit rejected, empty tokens add
    nothing, a token holding the joiner is not split."""
    import records
    got = records.numbers_sum(tokens, start)
    want = _ref_numbers(tokens, start)
    assert got[0] == want[0] and _bits(got[1]) == _bits(want[1])


def test_numbers_sum_is_sequential_not_compensated():
    """frugal: verifies ISS-179  ten 0.1 add up to 0.9999999999999999 in order (sum()/fsum give 1.0): the helper keeps the
    definition's sequential rounding on its fast path (pure numeric tokens), and a message-start total is respected."""
    import math
    import records
    toks = ["0.1"] * 10
    n, t = records.numbers_sum(toks, 0.0)
    assert n == 10 and t == 0.9999999999999999 and t != math.fsum([0.1] * 10)
    assert _bits(t) == _bits(_ref_numbers(toks, 0.0)[1])
    nt, nn, t2 = records.numbers_in_texts(["0.1^0.1~0.1", "0.1^0.1^0.1^0.1", "0.1^0.1^0.1"], "^", "~", 0.0)
    assert (nt, nn) == (10, 10) and _bits(t2) == _bits(t)
    # the carried-in total matters: (1e16 + 1) + 1 differs from 1e16 + (1 + 1) in doubles
    assert records.numbers_sum(["1", "1"], 1e16)[1] == 1e16 and records.numbers_in_texts(["1^1"], "^", "~", 1e16)[2] == 1e16


TEXT_CASES = [
    (["1^2~3"], "^", "~"), (["abc^1e3~7", "5"], "^", "~"), (["1#2$3", "x#4"], "#", "$"), (["1#2$3", "x#4"], "^", "~"),
    (["5.2.3", "1.5"], "1", "."), (["1.5"], ".", "~"), (["1~2~3"], "~", "~"), (["1^^2~~3^"], "^", "~"), (["^", "~", "^~"], "^", "~"),
    (["a\x1fb^1"], "^", "~"), (["1^2", "3"], "\x1f", "~"), (["é^1~2"], "^", "~"),
    (["1^2&3^+4~-5.5^1e1"], "^", "~"), (["12^34"], "é", "~"), (["1é2"], "é", "~"),
]


@pytest.mark.parametrize("texts,comp,rep", TEXT_CASES, ids=lambda x: repr(x)[:24])
def test_numbers_in_texts_is_the_definition(texts, comp, rep):
    """frugal: verifies ISS-179  records.numbers_in_texts (hl7core-py OBX-5 read-back: one regex/split pass over all texts of a message)
    equals the per-token split + rule + sequential sum for default, custom, equal, number-character and non-ASCII separators."""
    import records
    for start in (0.0, 0.1, 1e16):
        got = records.numbers_in_texts(texts, comp, rep, start)
        want = _ref_texts(texts, comp, rep, start)
        assert got[:2] == want[:2] and _bits(got[2]) == _bits(want[2])


def test_bulk_helpers_fuzz_against_the_definition():
    """frugal: verifies ISS-179  seeded random token lists / OBX-5 texts, number-heavy and junk-heavy alphabets, agree bit for bit
    with the per-token definition (counts, token counts and the double sum)."""
    import random
    import records
    rnd = random.Random(179)
    alphabets = ["0123456789", "0123456789+-.", "0123456789+-.", "0123456789+-.eE _\t\n", "0123456789.^~", "012+-.^~\x1f#$é٣inanf"]
    for it in range(4000):
        al = alphabets[it % len(alphabets)]
        toks = ["".join(rnd.choice(al) for _ in range(rnd.randint(0, 7))) for _ in range(rnd.randint(0, 6))]
        start = rnd.choice([0.0, 0.1, -0.0, 1e16, 123.456])
        got, want = records.numbers_sum(toks, start), _ref_numbers(toks, start)
        assert got[0] == want[0] and _bits(got[1]) == _bits(want[1]), (toks, start)
        texts = [t for t in toks if t] or ["7"]
        comp, rep = rnd.choice([("^", "~"), ("^", "~"), ("#", "$"), ("^", "^")])
        got, want = records.numbers_in_texts(texts, comp, rep, start), _ref_texts(texts, comp, rep, start)
        assert got[:2] == want[:2] and _bits(got[2]) == _bits(want[2]), (texts, comp, rep, start)


def _hl7core_readback_pair(msg):
    hc = pytest.importorskip("hl7core")
    fn = run_bench.MAKERS["hl7core-py"]("extract")
    ex = hc.Extractor()
    ex.set_extras(0)
    b = hc.new_batch([("ex", "extras")])
    ex.store_rows(b, msg, "OBX")
    args = (b.strings(0, 0, True), b.data(0, 2), b.strings(0, 6, True), 0.0)
    got, want = fn.readback(*args), fn.readback_loop(*args)
    return got, want


READBACK_MSGS = [
    "MSH|^~\\&|A|B|C|D|20250101120000||ORU^R01|C1|P|2.5\rPID|1||123^^^X||N^M\rPV1|1|I|W^1\rOBR|1|a|b\rOBX|1|NM|x||1^2~3.5|u\rOBX|2|ST|y||abc^1e3~7\r",
    "MSH|#$\\&|A|B|C|D|20250101120000||ORU#R01|C1|P|2.5\rPID|1||123\rOBX|1|NM|x||1#2$3.5|u\rOBX|2|ST|y||1^2#4$x\r",
    "MSH|-+\\&|A|B|C|D|20250101120000||ORU|C1|P|2.5\rOBX|1|NM|x||5-2+3.5|u\rOBX|2|NM|x||1.5\r",
    "MSH|^.\\&|A|B|C|D|20250101120000||ORU|C1|P|2.5\rOBX|1|NM|x||5.2^3|u\rOBX|2|NM|x||1.5\r",
    "MSH|^~\\&|A|B|C|D|20250101120000||ORU|C1|P|2.5\rOBX|1|NM|x||\rOBX|2|NM|x||^|u\rOBX|3|NM|x||1^^2\r",
    "MSH|^~\\&|A|B|C|D|20250101120000||ORU|C1|P|2.5\rPID|1||1\rPID|2||22\rOBR|1|a\rOBR|2|bb|c\r",
    "MSH|^~\\&|A|B|C|D|20250101120000||ORU|C1|P|2.5\rOBX|1|ST|x||café^12\rOBX|2|NM|x||3^4\r",
]


@pytest.mark.parametrize("msg", READBACK_MSGS, ids=lambda m: str(READBACK_MSGS.index(m)))
def test_hl7core_py_readback_matches_the_per_entry_loop(msg):
    """frugal: verifies ISS-179  the C-level read-back of the hl7core-py extract (numpy field mask, compress/map, one regex pass)
    returns exactly what the per-entry definition loop returns (touched, token count, numeric count, double sum bits): default and
    custom separators, number-character separators, empty / junk OBX-5, repeated PID/OBR, non-ASCII text."""
    got, want = _hl7core_readback_pair(msg)
    assert got[:3] == want[:3] and _bits(got[3]) == _bits(want[3])


def test_hl7core_py_readback_matches_the_loop_on_fixtures():
    """frugal: verifies ISS-179  as above on every committed fixture message (smoke), so the fast path and its fallback are both hit."""
    pytest.importorskip("hl7core")
    for f in FIXTURES:
        for msg in run_bench.load_records(str(_fix(f)))[:LIMIT]:
            got, want = _hl7core_readback_pair(msg)
            assert got[:3] == want[:3] and _bits(got[3]) == _bits(want[3]), (f, msg[:60])


# ---------------------------------------------------------------- ISS-181: C++ selection (Batch.extras_table/extras_numbers) vs the ISS-179 path
def _extract_fns(monkeypatch, msgs_hc):
    """-> (fast fn, fallback fn) of the hl7core-py extract; the fallback is built with the feature flag hidden."""
    fast = run_bench._make_hl7core_py_extract()
    monkeypatch.setattr(msgs_hc, "HAS_EXTRAS_TABLE", False, raising=False)
    slow = run_bench._make_hl7core_py_extract()
    monkeypatch.undo()
    return fast, slow


def _run_extract(fn, msgs):
    run_bench._XC[:] = [0, 0]
    run_bench._ACC[0] = 0.0
    out = []
    for m in msgs:
        try:
            out.append(fn(m))
        except Exception as e:  # the same error behavior is part of the equality
            out.append(type(e).__name__)
    return out, tuple(run_bench._XC), _bits(run_bench._ACC[0])


def _all_msgs():
    msgs = list(READBACK_MSGS)
    for f in FIXTURES:
        msgs += run_bench.load_records(str(_fix(f)))[:LIMIT]
    return msgs


def test_hl7core_py_extract_uses_the_accessor_and_equals_the_fallback(monkeypatch):
    """frugal: verifies ISS-181  with Batch.extras_table/extras_numbers present the hl7core-py extract takes the C++ selection
    (readback_table) and returns the same per-message values, accumulated touched/numeric and sum bits as the ISS-179 path (flag
    hidden): fixtures incl. extract_edge/records_edge and the custom/number-character-separator messages."""
    hc = pytest.importorskip("hl7core")
    if not getattr(hc, "HAS_EXTRAS_TABLE", False):
        pytest.skip("installed hl7core predates ISS-181")
    fast, slow = _extract_fns(monkeypatch, hc)
    assert fast.readback_table is not None and slow.readback_table is None
    msgs = _all_msgs()
    assert _run_extract(fast, msgs) == _run_extract(slow, msgs)
    for m in READBACK_MSGS:  # direct pair: table path vs per-entry loop (None = the message needs the loop)
        b = hc.new_batch([("ex", "extras")])
        ex = hc.Extractor()
        ex.set_extras(0)
        ex.store_rows(b, m, "OBX")
        got = fast.readback_table(b, 0.0)
        if got is not None:
            want = fast.readback_loop(b.strings(0, 0, True), b.data(0, 2), b.strings(0, 6, True), 0.0)
            assert got[:3] == want[:3] and _bits(got[3]) == _bits(want[3]), m[:60]


def test_hl7core_py_extract_falls_back_without_the_accessor(monkeypatch):
    """frugal: verifies ISS-181  an install without HAS_EXTRAS_TABLE (the older read-only hl7core) gets the ISS-179 path: no
    readback_table, same results as the definition's oracle on the edge fixture."""
    hc = pytest.importorskip("hl7core")
    monkeypatch.delattr(hc, "HAS_EXTRAS_TABLE", raising=False)
    fn = run_bench._make_hl7core_py_extract()
    assert fn.readback_table is None
    msgs = run_bench.load_records(str(_fix("extract_edge")))
    run_bench._ACC[0] = 0.0
    run_bench._XC[:] = [0, 0]
    for m in msgs:
        fn(m)
    want = oracle(msgs)
    assert (run_bench._XC[0], run_bench._XC[1], _bits(run_bench._ACC[0])) == (want[0], want[1], _bits(want[2]))


def test_hl7core_py_records_accessor_path_equals_the_fallback(monkeypatch):
    """frugal: verifies ISS-181  the records glue with Batch.extras_table gives the same checksum string and error count as the
    ISS-167/179 loop (flag hidden) on every fixture (incl. records_edge) and the number-character-separator messages."""
    hc = pytest.importorskip("hl7core")
    if not getattr(hc, "HAS_EXTRAS_TABLE", False):
        pytest.skip("installed hl7core predates ISS-181")
    import records_glue
    fast = records_glue.make("hl7core-py")
    monkeypatch.setattr(hc, "HAS_EXTRAS_EPOCH", False, raising=False)
    no_epoch = records_glue.make("hl7core-py")  # table read, Python epoch_ns per row (ISS-181 part 1)
    monkeypatch.undo()
    monkeypatch.setattr(hc, "HAS_EXTRAS_TABLE", False)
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
    """frugal: verifies ISS-181  an install with extras_table but without extras_epoch_ns (HAS_EXTRAS_EPOCH absent) still gives the
    definition's checksum on records_edge (rejected messages, odd timestamps): epoch_ns stays the Python routine."""
    hc = pytest.importorskip("hl7core")
    if not getattr(hc, "HAS_EXTRAS_TABLE", False):
        pytest.skip("installed hl7core predates ISS-181")
    import records_glue
    monkeypatch.delattr(hc, "HAS_EXTRAS_EPOCH", raising=False)
    fn = records_glue.make("hl7core-py")
    recs = run_bench.load_records(str(_fix("records_edge")))
    assert records_glue.stream_checksum(fn, [recs])[0] == "3:13:4043400000000000:12628204199373000000:194"


def test_hl7core_py_records_waveform_is_not_an_error_path():
    """frugal: verifies ISS-181  the waveform corpus records (about 16 600 samples in one OBX-5, which records keeps as a string and
    never number-tests) produce no errors for hl7core-py and the same checksum as python-hl7: its low us/msg is the absence of number
    work, not rejected messages (a misreading in the first ISS-181 profile). Skipped when the corpus or a library is missing."""
    pytest.importorskip("hl7core")
    pytest.importorskip("hl7")
    path = BENCH / "corpus" / "waveform.hl7"
    if not path.exists():
        pytest.skip("bench/corpus/waveform.hl7 not generated")
    import records_glue
    recs = run_bench.load_records(str(path))[:12]
    a = records_glue.stream_checksum(records_glue.make("hl7core-py"), [recs])
    b = records_glue.stream_checksum(records_glue.make("python-hl7"), [recs])
    assert a == b and a[1] == 0 and a[0].startswith("12:")
