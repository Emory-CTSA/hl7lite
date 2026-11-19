"""Equal-work `extract` task (ISS-169, plan Q5; definition: eval/benches/SPEC.md "extract"). Every contestant reads every field of every PID/PV1/OBR
segment (raw text length) and tests every OBX-5 repetition/component of an NM/NA OBX with the shared number rule (eval/benches/records.py); the
checksum "numeric:touched:sum_bits" is compared with an independent lexical oracle: the Python contestants in-process (python-hl7, hl7apy,
hl7lite of the environment) and as pinned checkouts (build/refs), the native runners (`--extract-checksum`) on the committed fixtures, the
first records of eval/benches/corpus when generated, and a smoke `--task extract` row per runner (errors, equivalence counts, manifest flags).
A runner whose toolchain or binary is absent (or predates ISS-169) is skipped, never approximated. Documented library limits are pinned as
such: hl7lite's HierarchicalMessage rejects a message without PID/PV1/OBR-before-OBX and HAPI rejects a message without MSH-12. hl7core-py
(ISS-172) meets the definition through the generic ParsePlanExtractor (as `records`); its legacy C ABI scan is the non-comparable task `extract-scan`.
frugal: verifies ISS-169, verifies ISS-172

This file keeps the harness part (oracle pins, bulk number helpers, semantics tags, float32 data guards); the per-contestant checks live
in eval/benches/tests/test_bench_{runner_hl7core,hl7core_py,ext_*}.py with their bodies in eval/benches/tests/bench_support.py (REQ-074).
"""
import re
import struct
import sys
from pathlib import Path

import pytest

from bench_support import BENCH, EDGE, NUM, _f32, _fix, oracle, run_bench


def test_oracle_pins_the_edge_fixture():
    """The hand-checked definition. extract/4: 10 converted tokens summing to 25.75 (5. .5 +3 -0 / 1 2 4 / 1 2 / 7.25; abc 1x3 ' 5' x nan
    inf 1_0 are not numbers and the ST `12` is not converted: OBX-2 gate). extract/3 (pending contestants): 11 tokens, 37.75 (the ST 12 counts)."""
    n, t, s, seg, obx, val = oracle(run_bench.load_records(str(EDGE)))
    assert (n, s, seg, obx) == (10, 25.75, 27, 14) and t > 0 and val >= n
    n3, _, s3, *_ = oracle(run_bench.load_records(str(EDGE)), v4=False)
    assert (n3, s3) == (11, 37.75)


def test_oracle_pins_the_extract4_edge_fixture():
    """frugal: verifies ISS-206  extract4_edge.hl7: 17 converted tokens (waveform NA float32 1 -2 300 16777216 +7 .5 3., NM 0.1, ST/SN/
    nm/empty/`NM ` OBX-2 convert nothing, NA outside the waveform class or MSH-9 ORU^R03 or behind a non-waveform first OBR is a double)."""
    recs = run_bench.load_records(str(_fix("extract4_edge")))
    n, _, s, seg, obx, _ = oracle(recs)
    assert (n, seg, obx) == (17, 33, 12)
    assert s == pytest.approx(16777525.5 + 0.1 + 14 + (0.1 + 0.2 + 3) + 0.1 + 0.1 + 0.3, rel=1e-12)
    n3, _, s3, *_ = oracle(recs, v4=False)  # the extract/3 rule converts ST 9, SN 4, nm 5, `` 6, `NM ` 7 as well
    assert n3 == n + 5 and s3 == pytest.approx(s + 9 + 4 + 5 + 6 + 7, rel=1e-12)


def test_float32_class_changes_the_sum_where_a_token_is_not_float32_exact():
    """frugal: verifies ISS-206  the double/float32 split is observable: 0.1 as a waveform NA token is the float32 0.1, as any other
    token the double 0.1 (so the fixture's non-waveform NA tokens catch a contestant that narrows everything)."""
    assert _f32("0.1") != 0.1 and _f32("1") == 1.0 and _f32("16777216") == 16777216.0 and _f32("16777217") != 16777217.0


def test_core_pinned_oracle_table_equals_the_python_oracle():
    """frugal: verifies REQ-074, verifies ISS-206  eval/tests/core/extract_oracle.txt (the table eval/tests/core/extract_test.cpp pins the plan route
    to) holds exactly the independent oracle's numeric:touched:sum_bits of every fixture: the table cannot drift from the definition."""
    from bench_support import FIXTURES, ROOT, _want
    rows = [ln.split() for ln in (ROOT / "eval" / "tests" / "core" / "extract_oracle.txt").read_text().splitlines() if ln and not ln.startswith("#")]
    assert [r[0] for r in rows] == list(FIXTURES)
    for name, ck in rows:
        assert ck == _want(_fix(name)), name


def test_semantics_tags_bumped():
    assert run_bench.SEMANTICS["extract"] == "extract/5" and run_bench.SEMANTICS["extract-np"] == "extract-np/3"
    assert "`extract/5`" in (BENCH / "SPEC.md").read_text() and "`extract/4`" in (BENCH / "SPEC.md").read_text()
    # ISS-206: hl7core (C++ runner) and hl7core-py (hl7core_bench.EqExtract) both run extract/4; no PENDING mark is left
    assert not hasattr(run_bench, "PENDING_SEMANTICS")
    assert run_bench.stamp({"task": "extract"}, "hl7core")["semantics"] == "extract/5"
    assert run_bench.stamp({"task": "extract"}, "hl7core-py")["semantics"] == "extract/5"
    assert "PENDING" not in (BENCH / "extract_audit.py").read_text()
    import json
    hc = [r for r in json.loads((BENCH / "runners" / "manifest.json").read_text())["runners"] if r["name"] == "hl7core"]
    assert hc and "extract/5" in hc[0]["task_notes"]["extract"] and "PENDING" not in hc[0]["task_notes"]["extract"]
    assert run_bench.stamp({"task": "extract"}, "go-esequiel378-hl7")["semantics"] == "extract/5"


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


# ---------------------------------------------------------------- ISS-206: extract/4 float32 data restriction and conversion
def _na_wave_tokens(recs):
    """Every OBX-5 number-rule token of an OBX with OBX-2 = NA in a message that carries the waveform OBR-4 (raw text scan)."""
    for rec in recs:
        if "69121^MDC_OBS_WAVE_" not in rec:
            continue
        for seg in re.split(r"[\r\n]", rec):
            f = seg.split("|")
            if f[0] == "OBX" and len(f) > 5 and f[2] == "NA":
                yield from (t for t in re.split(r"[~^]", f[5]) if NUM.match(t))


def _float32_exact(t):
    try:
        return _f32(t) == float(t) and abs(float(t)) <= 2 ** 24
    except OverflowError:
        return False


@pytest.mark.parametrize("fix", ("waveform", "corpus_lf", "corpus_crlf", "repeats"))  # not extract4_edge: its non-class NA tokens are 0.1 on purpose
def test_waveform_na_tokens_of_fixtures_are_float32_exact(fix):
    """frugal: verifies ISS-206  the benchmark's waveform NA tokens (fixtures) round-trip float32 exactly (integers up to 2^24), so every
    contestant's float32 conversion widens to the same double (inexact tokens belong to core tests, not the benchmark)."""
    toks = list(_na_wave_tokens(run_bench.load_records(str(_fix(fix)))))
    assert all(_float32_exact(t) for t in toks), [t for t in toks if not _float32_exact(t)][:5]


@pytest.mark.parametrize("name", (pytest.param("waveform", marks=pytest.mark.slow), "mixed"))  # waveform ~8 s (ISS-350)
def test_waveform_na_tokens_of_corpus_are_float32_exact(name):
    """frugal: verifies ISS-206  the same guard over the generated eval/benches/corpus files (skipped when not generated)."""
    path = BENCH / "corpus" / f"{name}.hl7"
    if not path.exists():
        pytest.skip(f"eval/benches/corpus/{name}.hl7 not generated")
    bad = [t for t in _na_wave_tokens(run_bench.load_records(str(path))) if not _float32_exact(t)]
    assert not bad, bad[:5]


def test_generator_guards_float32_exact_waveform():
    """frugal: verifies ISS-206  eval/benches/gen_corpus.py waveform samples are integers within float32's exact range, and the generator
    refuses a sample outside it."""
    import random
    sys.path.insert(0, str(BENCH))
    import gen_corpus
    toks = list(_na_wave_tokens(["\n".join(gen_corpus.waveform(random.Random(7), 1))]))
    assert len(toks) > 1000 and all(_float32_exact(t) for t in toks)
    with pytest.raises(ValueError):
        gen_corpus.check_float32_exact([2 ** 24, 2 ** 24 + 1])


def test_numbers_sum_float32_conversion_is_the_definition():
    """frugal: verifies ISS-206  records.numbers_sum with the float32 conversion tests the same tokens as the double form and adds each
    nearest float32 widened to a double, sequentially (every path: single token, pure fast path, regex path, joiner fallback)."""
    pytest.importorskip("numpy")
    import records
    cases = [["1", "-2", "300", "16777216", "+7", ".5", "3."], ["0.1", "x", "", "1e5", "0.25"], ["1.2.3", "4", "-"], ["8"], ["a\x1fb", "2"],
             [" 5", "6", "nan"], []]
    for toks in cases:
        n, total, want_n = 0, 0.5, 0
        for t in toks:
            if NUM.match(t):
                want_n += 1
                total += _f32(t)
        n, got = records.numbers_sum(toks, 0.5, records._f32)
        assert (n, _bits(got)) == (want_n, _bits(total)), toks
    assert records.obx_conv("NM", True) is records._f64 and records.obx_conv("NA", True) is records._f32
    assert records.obx_conv("NA", False) is records._f64
    assert all(records.obx_conv(t, True) is None for t in ("ST", "TX", "SN", "", "nm", "NM ", "NA "))
    assert records.is_waveform("ORU^R01", "69121^MDC_OBS_WAVE_CTS^MDC") and records.is_waveform("ORU^R01^ORU_R01", "69121^MDC_OBS_WAVE_X")
    assert not records.is_waveform("ORU^R03", "69121^MDC_OBS_WAVE_CTS^MDC") and not records.is_waveform("ORU^R01", "T^test^L")
    assert not records.is_waveform("ORU^R011", "69121^MDC_OBS_WAVE_CTS^MDC")


# frugal: verifies ISS-375
def test_shared_checksums_start_one_process_per_runner_and_mode(monkeypatch):
    """A second checksum request for the same runner/mode/files (or for a fixture the first run already staged) starts no new process."""
    import subprocess

    import bench_support as S
    launches = []

    def fake_run(cmd, **kw):
        launches.append(cmd)
        out = "".join(f"hl7core {Path(a).name} ck 0\n" for a in cmd if a.endswith(".hl7"))
        return subprocess.CompletedProcess(cmd, 0, out, "")

    cmd = ["fake-runner-iss375"]
    monkeypatch.setattr(S.subprocess, "run", fake_run)
    try:
        first = S._shared_checksums("--extract-checksum", "cpp", cmd, [EDGE], 5)
        again = S._shared_checksums("--extract-checksum", "cpp", cmd, [EDGE], 5)
        pooled = S._shared_checksums("--extract-checksum", "cpp", cmd, [_fix("adt")], 5)
    finally:
        S._SHARED.pop(("--extract-checksum", tuple(cmd)), None)
    assert len(launches) == 1
    assert first == again and first[0] == 0 and set(first[2]) == {"extract_edge.hl7"}
    assert set(pooled[2]) == {"adt.hl7"}
