"""Shared helpers and check bodies of the bench contestant tests (REQ-074, DES-048; frugal: implements REQ-074, implements ISS-249).

Not a test module. The per-family files test_bench_{runner_hl7core,hl7core_py,ext_python,ext_java,ext_rust,ext_go,ext_cppsplit}.py are
thin: each parametrizes only its own contestants and calls a `check_*` body here, so a change to one contestant's runner selects one
file. Harness-only tests stay in the test_bench_*.py files named for the harness part they test.

Derive the conformance expectation table with `python eval/benches/tests/bench_support.py` (see EXPECT).
"""
import argparse
import importlib.util
import json
import os
import re
import shlex
import shutil
import struct
import subprocess
import sys
import tempfile
from functools import lru_cache
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
BENCH = ROOT / "eval" / "benches"
FIX = ROOT / "eval" / "tests" / "fixtures"
sys.path.insert(0, str(BENCH))
import records as R  # noqa: E402
import records_glue as G  # noqa: E402
import run_bench  # noqa: E402

# ================================================================ extract: oracle, locators, check bodies (ISS-169, ISS-172, ISS-206)
EDGE = FIX / "extract_edge.hl7"
FIXTURES = ("adt", "alarm", "lab", "vitals", "waveform", "repeats", "corpus_lf", "corpus_crlf", "records_edge", "extract_edge",
            "extract4_edge")
PENDING = ()  # ISS-206: no contestant is still on the extract/3 rule (oracle v4=False)


def _v4(name):
    return name not in PENDING


CORPUS = ("adt", "alarm", "lab", "vitals", "mixed", "waveform")  # eval/benches/corpus (generated, not committed): first records
LIMIT = 40
_HEADS = {}


# frugal: ISS-326
def corpus_heads(n=LIMIT):
    """The first n records of each eval/benches/corpus file, written once per test process to a temp dir under the same names (a
    whole ~21 MB corpus file is read and split once, not per check); skips when eval/benches/corpus is not generated."""
    if n not in _HEADS:
        files = [BENCH / "corpus" / f"{c}.hl7" for c in CORPUS]
        if not all(f.exists() for f in files):
            pytest.skip("bench corpus not generated")
        d = tempfile.TemporaryDirectory(prefix=f"corpus_heads{n}_")  # removed at interpreter exit
        for f in files:
            (Path(d.name) / f.name).write_bytes(("\n\n".join(run_bench.load_records(str(f))[:n]) + "\n\n").encode("latin-1"))
        _HEADS[n] = (d, [Path(d.name) / f.name for f in files])
    return _HEADS[n][1]
HAPI = BENCH / "third_party" / "hapi"
NUM = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)\Z", re.ASCII)


# ---------------------------------------------------------------- independent oracle (no library: raw text only)
def _f32(t):
    """The nearest float32 of the number text (exact on the benchmark's float32-exact waveform tokens), widened to a double."""
    return struct.unpack("f", struct.pack("f", float(t)))[0]


def oracle(recs, v4=True):
    """-> (numeric, touched, sum, segments, obx, values) of the records, by the definition on the raw text (segments split on CR/LF,
    fields on `|`, OBX-5 tokens on `~` and `^`; the sum is one sequential double sum in message and token order).
    v4 (extract/4, ISS-206): only OBX-2 NM or NA tokens are converted; NA in the waveform class (first MSH-9 ORU^R01[^...] and first
    OBR-4 starting `69121^MDC_OBS_WAVE_`) as float32, the rest as double. v4=False: the extract/3 rule hl7core and hl7core-py still
    follow until ISS-206 step 5 (no OBX-2 gate, every token a double)."""
    numeric = touched = nseg = nobx = nval = 0
    total = 0.0
    for rec in recs:
        segs = [s.split("|") for s in re.split(r"[\r\n]", rec) if s]
        msh9 = next((f[8] for f in segs if f[0] == "MSH" and len(f) > 8), "")
        obr4 = next((f[4] if len(f) > 4 else "" for f in segs if f[0] == "OBR"), "")
        wave = (msh9 == "ORU^R01" or msh9.startswith("ORU^R01^")) and obr4.startswith("69121^MDC_OBS_WAVE_")
        for f in segs:
            nseg += 1
            if f[0] in ("PID", "PV1", "OBR"):
                touched += sum(len(x) for x in f[1:])
            elif f[0] == "OBX":
                nobx += 1
                if len(f) > 5 and f[5]:
                    toks = re.split(r"[~^]", f[5])
                    nval += len(toks)
                    t2 = f[2] if len(f) > 2 else ""
                    if v4 and t2 not in ("NM", "NA"):
                        continue
                    conv = _f32 if (v4 and t2 == "NA" and wave) else float
                    for t in toks:
                        if NUM.match(t):
                            numeric += 1
                            total += conv(t)
    return numeric, touched, total, nseg, nobx, nval


def _want(path, limit=None, v4=True):
    n, t, s, *_ = oracle(run_bench.load_records(str(path))[:limit], v4)
    return f"{n}:{t}:{struct.pack('>d', s).hex()}"


_CR_COPIES = {}


def _fix(name):
    """The fixture path. `extract4_edge` is committed with LF segment ends (`extract4_lf_edge.hl7`, readable and diffable; the `_edge.hl7`
    suffix keeps it out of the differential sweeps); the contestants need HL7's CR, so a CR copy named extract4_edge.hl7 is written once
    to a temp directory."""
    lf = FIX / f"{name.replace('4_edge', '4_lf_edge')}.hl7"
    if lf.name == f"{name}.hl7":
        return FIX / f"{name}.hl7"
    if name not in _CR_COPIES:
        d = Path(tempfile.mkdtemp(prefix="hl7fix_"))
        (d / f"{name}.hl7").write_bytes(_lf_to_cr(lf.read_bytes()))
        _CR_COPIES[name] = d / f"{name}.hl7"
    return _CR_COPIES[name]


def _lf_to_cr(b):
    """Segments end with CR, messages are separated by a blank line (LF LF), as in the other fixtures."""
    return b"\n\n".join(m.strip(b"\n").replace(b"\n", b"\r") + b"\r" for m in b.split(b"\n\n")).rstrip(b"\n") + b"\n"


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


def check_python_contestant_matches_oracle(name, fix):
    if name not in _inproc():
        pytest.skip(f"{name} not installed")
    ck, errs = run_bench.extract_checksum(_fn(name), run_bench.load_records(str(_fix(fix))))
    if name == "hl7lite" and fix == "records_edge":
        assert errs == 3  # HierarchicalMessage limit (RESULTS_NOTES.md): no PID/PV1/OBR before an OBX raises
        return
    assert errs == 0
    assert ck == _want(_fix(fix), v4=_v4(name))


def check_no_error_on_non_numeric_text_or_short_obx(name):
    """Gap (extract/2): float() on NM text that is not a number raised (message counted as an error) and a short OBX raised IndexError."""
    if name not in _inproc():
        pytest.skip(f"{name} not installed")
    fn = _fn(name)
    for m in run_bench.load_records(str(EDGE)):
        fn(m)  # must not raise
    x1 = run_bench.load_records(str(EDGE))[0]
    if name != "hl7core-py":  # its timed call reports (0, 0, values): segments/obx are counted lexically after the timer (ISS-172)
        assert fn(x1)[1] == 11  # all 11 OBX counted, the non-numeric ones add nothing


def check_commit_only_for_completed_messages(name):
    """A message that raises leaves the accumulators untouched (the `records` rule)."""
    if name not in _inproc():
        pytest.skip(f"{name} not installed")
    fn = _fn(name)
    run_bench._XC[:] = [0, 0]
    run_bench._ACC[0] = 0.0
    with pytest.raises(Exception):
        fn("not an HL7 message")
    assert run_bench._XC == [0, 0] and run_bench._ACC[0] == 0.0


# ---------------------------------------------------------------- pinned hl7lite checkouts (child process, PYTHONPATH = the checkout)
def _ref(version):
    p = ROOT / "build" / "refs" / f"hl7lite-{version}"
    return p if (p / "hl7lite").is_dir() else None


def check_pinned_hl7lite_matches_oracle(version, name):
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


def check_python_contestant_matches_native_on_corpus_heads(name):
    files = corpus_heads()
    if name not in _inproc():
        pytest.skip(f"{name} not installed")
    fn = _fn(name)
    for f in files[:3]:  # hl7apy is slow: three corpus files, 40 messages each
        ck, errs = run_bench.extract_checksum(fn, run_bench.load_records(str(f)))
        assert (ck, errs) == (_want(f, v4=_v4(name)), 0), (name, f.name)


def check_python_extract_row_counts_agree_with_native(name):
    """The Python contestants report the same equivalence counts as the oracle (library tokens vs lexical)."""
    if name not in _inproc():
        pytest.skip(f"{name} not installed")
    recs = run_bench.load_records(str(EDGE))
    _, _, _, seg, obx, val = oracle(recs)
    fn = _fn(name)
    got = [sum(x) for x in zip(*[fn(m) for m in recs])]
    assert got == ([0, 0, val] if name == "hl7core-py" else [seg, obx, val]), name  # frugal: verifies ISS-172


# ---------------------------------------------------------------- native runners
def _cpp():
    p = Path(os.environ.get("HL7BENCH_CPP_BIN", ROOT / "build" / "release" / "eval" / "benches" / "runners" / "hl7core" / "hl7core_runner"))
    return [str(p)] if p.exists() else None


def _go():
    p = ROOT / "build" / "bench-runners" / "go" / "hl7bench-go"
    return [str(p)] if p.exists() else None


def _rust():  # HL7BENCH_RUST_BIN: a build outside eval/benches/third_party (the offline cargo index of that tree may not match the installed cargo)
    p = Path(os.environ.get("HL7BENCH_RUST_BIN", ROOT / "build" / "bench-runners" / "rust-target" / "release" / "hl7bench-rust"))
    return [str(p)] if p.exists() else None


def _java():
    d = Path(os.environ.get("HL7BENCH_JAVA_CLASSES", ROOT / "build" / "bench-runners" / "java"))
    if not shutil.which("java") or not (d / "Runner.class").exists() or not HAPI.is_dir():
        return None
    cp = f"{d}{os.pathsep}{HAPI}/*"
    return ["java", "-cp", cp, "Runner"] if _java_loads(cp) else None  # frugal: ISS-492


_JAVA_LOADS = {}


def _java_loads(cp):  # frugal: ISS-492  the Runner class loads from classpath cp (no args: it exits at once); cached per classpath
    if cp not in _JAVA_LOADS:
        try:
            p = subprocess.run(["java", "-cp", cp, "Runner"], capture_output=True, text=True, timeout=60, stdin=subprocess.DEVNULL, cwd=ROOT)
            _JAVA_LOADS[cp] = not any(m in p.stderr for m in ("Could not find or load main class", "ClassNotFoundException", "NoClassDefFoundError",
                                                         "LinkageError", "ClassFormatError"))
        except (OSError, subprocess.SubprocessError):
            _JAVA_LOADS[cp] = False
    return _JAVA_LOADS[cp]


RUNNERS = {"cpp": _cpp, "go": _go, "rust": _rust, "java": _java}
TAG = {"cpp": "hl7core", "go": "go", "rust": "rust", "java": "java"}
MANIFEST = {"cpp": "hl7core", "go": "go-esequiel378-hl7", "rust": "rust-hl7-parser", "java": "java-hapi-hl7v2"}

# frugal: ISS-314  the 13 contestants of eval/benches/RESULTS_NOTES.md "New contestants": runner key = manifest name = --lib value = checksum tag;
# the command is the manifest cmd up to --task (repo paths made absolute); not built (cmd[0] or a `requires` path missing) -> None.
NEW_RUST = ["rust-hl7-parser-0.3", "rust-hl7-2", "rust-rusthl7", "rust-er7"]
NEW_RUST_AGPL = ["rust-hl7v2", "rust-hl7v2-parser"]
NEW_GO = ["go-bugs5382-hl7"]
NEW_NODE = ["node-hl7", "node-hl7-parser", "node-health-level-seven-parser"]
NEW_DOTNET = ["dotnet-nhapi", "dotnet-hl7-v2", "dotnet-hl7-dotnetcore"]
NEW = NEW_RUST + NEW_RUST_AGPL + NEW_GO + NEW_NODE + NEW_DOTNET


def _manifest_prefix(name):
    spec = json.loads((BENCH / "runners" / "manifest.json").read_text())
    spec = next(r for r in spec["runners"] if r["name"] == name)
    cmd = shlex.split(spec["cmd"])
    cmd = cmd[:cmd.index("--task")]
    if any(not (ROOT / r).exists() for r in spec.get("requires", [])):
        return None
    if "/" in cmd[0]:
        if not (ROOT / cmd[0]).exists():
            return None
    elif not shutil.which(cmd[0]):
        return None
    if cmd[0] == "java" and "-cp" in cmd and not _java_loads(cmd[cmd.index("-cp") + 1]):  # frugal: ISS-492
        return None
    return [str(ROOT / t) if "/" in t and (ROOT / t).exists() else t for t in cmd]


for _n in NEW:
    RUNNERS[_n] = (lambda n: lambda: _manifest_prefix(n))(_n)
    TAG[_n] = MANIFEST[_n] = _n
# fixture checksums that differ from the oracle by a documented library limit (eval/benches/RESULTS_NOTES.md): {(name, fixture): errors}
KNOWN = {("dotnet-nhapi", "records_edge"): 1}  # NHapi (as HAPI): a message without MSH-12 (E3) is not parsed
# libraries whose tree is unescaped: the raw field length is rebuilt with the library's own re-escape, which is longer than the text as
# sent for hex and formatting escapes (`\X0D\`, `\.br\`, `\H\`; eval/benches/RESULTS_NOTES.md): numeric, sum and errors are exact, touched >=
UNESCAPED = {"rust-hl7v2", "rust-hl7v2-parser"}


def _same(name, got, want):
    """got = (checksum, errors) of a runner, want = the oracle checksum string (errors 0)."""
    if name in UNESCAPED:
        (gn, gt, gs), (wn, wt, ws) = got[0].split(":"), want.split(":")
        return (gn, gs, got[1]) == (wn, ws, 0) and int(gt) >= int(wt)
    return got == (want, 0)


# frugal: ISS-375  one runner start per (runner, mode) per test process: the first request stages the requested files together with the
# fixtures the other tests of that mode ask for (copies under unique names: fixture and corpus-head names collide), runs the runner
# once, and caches {path: (checksum, errors)}; later requests are lookups. A failed run is cached too (rc, stderr tail).
_SHARED = {}


def _pool(mode):
    """Files the other tests of a mode request later: the fixtures. Corpus heads stay their own run (a slow runner, e.g. HAPI, takes ~40 s
    on them, which would land on the fast fixture tests)."""
    return [_fix(f) for f in (REC_FIXTURES if mode == "--records-checksum" else FIXTURES)]


def _shared_checksums(mode, name, cmd, files, timeout):
    """-> (returncode, stderr tail, {basename: (checksum, errors)} of `files`) from one run of `cmd mode FILE...` per (runner, mode)."""
    key = (mode, tuple(cmd))
    store = _SHARED.setdefault(key, {})
    files = [Path(f) for f in files]
    if any(str(f) not in store for f in files):
        want = list(dict.fromkeys(files + [f for f in _pool(mode) if str(f) not in store]))
        d = Path(tempfile.mkdtemp(prefix="hl7shared_"))
        staged = {}
        for i, f in enumerate(want):
            (d / f"{i:03d}__{f.name}").write_bytes(f.read_bytes())
            staged[f"{i:03d}__{f.name}"] = str(f)
        p = subprocess.run(cmd + [mode] + [str(d / n) for n in staged], capture_output=True, text=True, timeout=timeout, cwd=ROOT)
        rc, err, rows = p.returncode, p.stderr[-300:], {}
        for ln in p.stdout.splitlines():
            t = ln.split()
            if len(t) == 4 and t[0] == TAG[name] and t[1] in staged:
                rows[staged[t[1]]] = (t[2], int(t[3]))
        for f in want:
            store[str(f)] = (rc, err, rows.get(str(f)))
        shutil.rmtree(d, ignore_errors=True)
    rc, err, _ = store[str(files[0])]
    return rc, err, {f.name: store[str(f)][2] for f in files if store[str(f)][2] is not None}


def _cmd(name):
    cmd = RUNNERS[name]()
    if cmd is None:
        pytest.skip(f"{name} runner not built")
    rc, _, got = _shared_checksums("--extract-checksum", name, cmd, [EDGE], 600)
    if rc != 0 or not got:
        pytest.skip(f"{name} runner predates ISS-169 (rebuild it with its eval/benches/runners/manifest.json build command)")
    return cmd


def _checksums(name, cmd, files, limit=None):
    if limit:  # a limited run is its own invocation
        p = subprocess.run(cmd + ["--extract-checksum", "--limit", str(limit)] + [str(f) for f in files],
                           capture_output=True, text=True, timeout=600, cwd=ROOT)
        assert p.returncode == 0, (name, p.stderr[-300:])
        return {t[1]: (t[2], int(t[3])) for t in (ln.split() for ln in p.stdout.splitlines()) if len(t) == 4 and t[0] == TAG[name]}
    rc, err, out = _shared_checksums("--extract-checksum", name, cmd, files, 600)
    assert rc == 0, (name, err)
    return out


def check_native_runner_matches_oracle_on_fixtures(name):
    cmd = _cmd(name)
    got = _checksums(name, cmd, [_fix(f) for f in FIXTURES])
    assert set(got) == {f"{f}.hl7" for f in FIXTURES}
    for f in FIXTURES:
        ck, errs = got[f"{f}.hl7"]
        if name == "java" and f == "records_edge":
            assert errs == 1  # HAPI limit: a message without MSH-12 (E3) is not parsed; the rest equal the oracle's per-message values
            continue
        if (name, f) in KNOWN:
            assert errs == KNOWN[(name, f)], (name, f)
            continue
        assert _same(name, (ck, errs), _want(_fix(f), v4=_v4(name))), (name, f)  # cpp: extract/3 until ISS-206 step 5


def check_native_runner_matches_oracle_on_corpus_heads(name):
    cmd = _cmd(name)
    files = corpus_heads()
    got = _checksums(name, cmd, files)
    for f in files:
        assert _same(name, got[f.name], _want(f, v4=_v4(name))), (name, f.name, got[f.name])


def check_native_extract_row_counts_and_errors(name, tmp_path):
    """A smoke `--task extract` row through the manifest command: no errors, equivalence counts (segments/obx/values, taken after the timer)
    equal the oracle's lexical counts, and the hl7core runner is started with --eq (the equal-work path, not the f32 engine)."""
    _cmd(name)
    spec = run_bench.load_manifest()[MANIFEST[name]]
    if name == "cpp":
        assert "--eq" in spec["cmd"]
    lst = run_bench.write_list("g", [EDGE], tmp_path)
    a = argparse.Namespace(budget=0, min_passes=1)  # count-only: one measured pass (ISS-250; a budget repeats passes for nothing)
    row = run_bench.run_external(a, MANIFEST[name], spec, "extract", ("g", lst, [EDGE]), 1, tmp_path)[0]
    assert not row.get("skipped"), row
    assert row["passes"] == 1, row["passes"]
    _, _, _, seg, obx, val = oracle(run_bench.load_records(str(EDGE)))
    assert row["errors"] == 0 and row["semantics"] == ("extract/5" if _v4(name) else "extract/3")  # ISS-206: cpp pending step 5
    assert row["checks"] == {"segments": seg, "obx": obx, "values": val}
    assert row["prefix_checks"] == {"segments": seg, "obx": obx, "values": val}


# ---------------------------------------------------------------- tokenize rows (ISS-173, ISS-180)
SRC = BENCH / "runners"


def _text(*parts):
    return SRC.joinpath(*parts).read_text()


def _lex(path):
    _, _, _, seg, obx, val = oracle(run_bench.load_records(str(path)))
    return {"segments": seg, "obx": obx, "values": val}


def check_native_tokenize_row_counts_are_the_lexical_counts(name, fixture, tmp_path):
    """A smoke `--task tokenize` row through the manifest command: tag tokenize/5 (ISS-180, bf3ec28), no errors, checks and prefix_checks = the oracle's lexical counts."""
    _cmd(name)
    spec = run_bench.load_manifest()[MANIFEST[name]]
    f = FIX / f"{fixture}.hl7"
    lst = run_bench.write_list("g", [f], tmp_path)
    a = argparse.Namespace(budget=0, min_passes=1)  # count-only: one measured pass (ISS-250)
    row = run_bench.run_external(a, MANIFEST[name], spec, "tokenize", ("g", lst, [f]), 1, tmp_path)[0]
    assert not row.get("skipped"), row
    assert row["passes"] == 1, row["passes"]
    assert row["errors"] == 0 and row["semantics"] == "tokenize/5"
    want = _lex(f)
    assert row["checks"] == want and row["prefix_checks"] == want


# ================================================================ records: runners and Python contestants (ISS-167, ISS-168, ISS-194)
REC_EDGE = FIX / "records_edge.hl7"
# edge file: 7 messages, 3 accepted (E1 E2 E7) with 13 OBX; E3 (no MSH-12), MSH-10 empty, MSH-7 invalid, MSH-7 empty are rejected (4 errors)
EDGE_SUM = "3:13:4043400000000000:11050428599373000000:194"  # numeric sum 38.5 checked by hand; rest agreed by all contestants
REC_FIXTURES = ("adt", "alarm", "lab", "vitals", "waveform", "repeats", "corpus_lf", "corpus_crlf", "records_edge")
REC_TIMEOUT = {"java": 600}


def _rec_cmd(name):
    """The runner's command, or a skip when the toolchain/binary is absent."""
    cmd = RUNNERS[name]()
    if cmd is None:
        pytest.skip(f"{name} runner not built")
    return cmd


def _rec_run(name, cmd, args):
    p = subprocess.run(cmd + args, capture_output=True, text=True, timeout=REC_TIMEOUT.get(name, 300), cwd=ROOT)
    assert p.returncode == 0, (name, p.returncode, p.stderr[-300:])
    return p.stdout


def _rec_checksums(name, cmd, files, limit=None):
    if limit:
        out = _rec_run(name, cmd, ["--records-checksum", "--limit", str(limit)] + [str(f) for f in files])
        return {t[1]: (t[2], int(t[3])) for t in (ln.split() for ln in out.splitlines()) if len(t) == 4 and t[0] == TAG[name]}
    rc, err, out = _shared_checksums("--records-checksum", name, cmd, files, REC_TIMEOUT.get(name, 300))
    assert rc == 0, (name, rc, err)
    return out


def _rec_reference(files, limit=None):
    pytest.importorskip("hl7")
    fn = G.make("python-hl7")
    out = {}
    for f in files:
        recs = run_bench.load_records(str(f))[:limit]
        c, e = G.stream_checksum(fn, [recs])
        out[Path(f).name] = (c, e)
    return out


def _split(ck):
    m, r, f, e, n = ck.split(":")
    return m, r, f, e, int(n)


def check_fraction_seconds_up_to_6_digits_agree_with_python(name, tmp_path):
    """Each runner's native timestamp reading gives the Python datetime value for fractions of 0..6 digits and offsets -0500 / +0530 / +0000
    (7..10 digits differ by language: eval/benches/RESULTS_NOTES.md)."""
    cmd = _rec_cmd(name)
    recs = []
    for k in range(7):
        fr = "." + "123456"[:k] if k else ""
        for off in ("-0500", "+0530", "+0000"):
            recs.append(f"MSH|^~\\&|A|B|C|D|20200101120000{fr}{off}||ORU^R01|M{k}|P|2.3\rPID|1||X\r"
                        f"OBX|1|NM|A^b^L||1|u|||||F|||20200229235959{fr}{off}")
    f = tmp_path / "frac.hl7"
    f.write_bytes(("\n\n".join(recs) + "\n").encode("ascii"))
    want, got = _rec_reference([f]), _rec_checksums(name, cmd, [f])
    assert got == want and want[f.name][1] == 0


def check_checksum_equals_python_reference_on_fixtures(name):
    cmd = _rec_cmd(name)
    files = [FIX / f"{n}.hl7" for n in REC_FIXTURES]
    want, got = _rec_reference(files), _rec_checksums(name, cmd, files)
    assert set(got) == set(want)
    for f, w in want.items():
        if name == "java" and f == "repeats.hl7":
            continue  # documented HAPI limit, pinned in test_java_documented_limit
        assert got[f] == w, (name, f, got[f], w)
    assert got["records_edge.hl7"] == (EDGE_SUM, 4)  # E3 (no MSH-12), MSH-10 empty, MSH-7 invalid, MSH-7 empty rejected, by every contestant


def check_java_documented_limit():
    """HAPI generic parser (RESULTS_NOTES.md) drops trailing empty components/repetitions at parse, so those fields are shorter: 'trail~',
    '^' and '~' fields lose 1 char each in repeats.hl7 and only str_len differs."""
    cmd = _rec_cmd("java")
    rep = FIX / "repeats.hl7"
    j, p = _rec_checksums("java", cmd, [rep])["repeats.hl7"], _rec_reference([rep])["repeats.hl7"]
    jm, pm = _split(j[0]), _split(p[0])
    assert jm[:4] == pm[:4] and jm[4] == pm[4] - 3 and j[1] == p[1] == 0


def check_checksum_equals_python_reference_on_corpus_heads(name):
    cmd = _rec_cmd(name)
    files = corpus_heads(10)
    want, got = _rec_reference(files), _rec_checksums(name, cmd, files)
    assert got == want, (name, {k: (got.get(k), want[k]) for k in want if got.get(k) != want[k]})


def check_records_row_carries_the_checksum(name, tmp_path):
    """Smoke `--task records` (not a measurement): one pass of the edge fixture, 4 errors, values undefined (null), group 1, prefix and
    whole-stream checksums equal (the file is shorter than the prefix window) and equal to the reference."""
    cmd = _rec_cmd(name)
    lst = tmp_path / "edge.lst"
    lst.write_text(str(REC_EDGE) + "\n")
    out = tmp_path / "row.json"
    _rec_run(name, cmd, ["--task", "records", "--corpus-list", str(lst), "--out", str(out), "--threads", "1", "--budget", "0", "--min-passes", "1"])  # frugal: ISS-553  no time stop: one whole pass under any load
    (row,) = [run_bench.stamp(r, name) for r in json.loads(out.read_text())]
    assert row["task"] == "records" and row["messages"] == 7 and row["errors"] == 4
    # prefix and passes count the same set: the 3 accepted messages
    assert (row["checks"]["segments"], row["checks"]["obx"]) == (row["prefix_checks"]["segments"], row["prefix_checks"]["obx"])
    assert row["checks"].get("values") is None and (row["checks"]["segments"], row["checks"]["obx"]) == (25, 13)  # E1 E2 E7 only
    assert row["prefix_checks"].get("values") is None and row["group"] == 1 and row["semantics"] == "records/1"
    ck = row["records_checksum"]
    assert ck["prefix"] == ck["full"] == EDGE_SUM
    assert len(row["error_positions"]) == 4


# ---------------------------------------------------------------- records glue per Python contestant, against eval/benches/records.py (owner A6)
def _run_glue(contestant, files, limit=None, ref=None):
    env = dict(os.environ)
    if ref:
        env["PYTHONPATH"] = str(ref) + os.pathsep + env.get("PYTHONPATH", "")
        env["HL7LITE_REF"] = str(ref)
    else:
        env.pop("HL7LITE_REF", None)
    cmd = [sys.executable, str(BENCH / "records_glue.py"), contestant, *map(str, files)]
    if limit:
        cmd += ["--limit", str(limit)]
    p = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=600)
    assert p.returncode == 0, p.stderr[-300:]
    return {line.split()[1]: line.split()[2:] for line in p.stdout.splitlines()}  # file -> [checksum, errors]


def _glue_rows(label, files, limit=None):
    """label: a contestant name, or `hl7lite-VERSION` for a pinned checkout (skipped when build/refs lacks it)."""
    if label.startswith("hl7lite-"):
        ref = _ref(label[len("hl7lite-"):])
        if ref is None:
            pytest.skip(f"build/refs/{label} not built (tools/hl7lite_ref.sh {label[len('hl7lite-'):]})")
        return _run_glue("hl7lite", files, limit, ref=ref)
    if label == "hl7core-py":
        pytest.importorskip("hl7core")
    return _run_glue(label, files, limit)


def records_reference(recs):
    """-> (canonical checksum string, errors): the `records` definition (eval/benches/records.py docstring) read lexically from the raw text with
    eval/benches/records.py's own number/timestamp/required/Checksum pieces and no library. Segments split on CR/LF; MSH-n is field n-1 of the
    `|` split; PID-3 first component of the first repetition of the first PID; PV1-3 raw text of the first PV1."""
    c = R.Checksum()
    errs = 0
    for m in recs:
        segs = [s.split("|") for s in re.split(r"[\r\n]", m) if s]
        msh = next((f for f in segs if f[0] == "MSH"), None)
        if msh is None:
            errs += 1
            continue

        def at(f, n, base=0):
            return f[n - base] if len(f) > n - base else ""
        try:
            t = R.check_required(at(msh, 10, 1), at(msh, 7, 1), at(msh, 12, 1))
        except ValueError:
            errs += 1
            continue
        pid = next((f for f in segs if f[0] == "PID"), None)
        pv1 = next((f for f in segs if f[0] == "PV1"), None)
        pid3 = at(pid, 3).split("~")[0].split("^")[0] if pid else ""
        bed = at(pv1, 3) if pv1 else ""
        rows = []
        for f in segs:
            if f[0] == "OBX":
                t5 = at(f, 5)
                v = R.number(t5)
                rows.append((at(f, 3), at(f, 4), t5 if v is None else v, at(f, 6), at(f, 11), R.timestamp_ns(at(f, 14))))
        c.add(at(msh, 10, 1), t, bed, pid3, rows)
    return R.format_checksum(c), errs


def _reference_rows(files, limit=None):
    out = {}
    for f in files:
        ck, e = records_reference(run_bench.load_records(str(f))[:limit])
        out[Path(f).name] = [ck, str(e)]
    return out


def check_records_accepts_and_rejects_per_the_definition(name):
    if name == "hl7core-py":
        pytest.importorskip("hl7core")
    fn = G.make(name)
    c, e = G.stream_checksum(fn, [run_bench.load_records(str(REC_EDGE))])
    assert (c, e) == (EDGE_SUM, 4), name


def check_records_agree_with_reference_on_fixtures(label):
    files = [FIX / f"{n}.hl7" for n in REC_FIXTURES]
    want = _reference_rows(files)
    assert want["records_edge.hl7"] == [EDGE_SUM, "4"]
    got = _glue_rows(label, files)
    assert got == want, (label, {k: (got[k], want[k]) for k in got if got[k] != want.get(k)})
    assert all(got[f"{n}.hl7"][1] == "0" for n in REC_FIXTURES if n != "records_edge")


def check_records_agree_with_reference_on_corpus_heads(label):
    files = corpus_heads(10)
    got = _glue_rows(label, files)
    want = _reference_rows(files)
    assert got == want, label
    assert all(v[1] == "0" for v in got.values())


def check_records_documented_library_limits(label, tmp_path):
    """RESULTS_NOTES.md: hl7lite's HierarchicalMessage needs PID, PV1 and an OBR before any OBX (its extract has the same limit): such a
    message is one error there and accepted by the others; the row then differs in `messages` (not comparable)."""
    f = tmp_path / "noperson.hl7"
    f.write_bytes(b"MSH|^~\\&|A|B|C|D|20200101120000-0500||ORU^R01|N1|P|2.3\rOBX|1|NM|x^y||1|u\n\n")
    want = "1" if label.startswith("hl7lite-") else "0"
    assert _glue_rows(label, [f])["noperson.hl7"][1] == want, label


def check_msh12_is_required(name):
    """Owner decision: MSH-7, MSH-10 and MSH-12 are required; a message missing MSH-12 (absent or empty) is one error."""
    if name == "hl7core-py":
        pytest.importorskip("hl7core")
    ok = "MSH|^~\\&|A|B|C|D|20200101120000-0500||ORU^R01|M1|P|2.3\rOBX|1|NM|x^y||1|u"
    no12 = "MSH|^~\\&|A|B|C|D|20200101120000-0500||ORU^R01|M1|P\rOBX|1|NM|x^y||1|u"
    empty12 = "MSH|^~\\&|A|B|C|D|20200101120000-0500||ORU^R01|M1|P|\rOBX|1|NM|x^y||1|u"
    c, e = G.stream_checksum(G.make(name), [[ok, no12, empty12]])
    assert (c.split(":")[:2], e) == (["1", "1"], 2), name


# ================================================================ conformance of malformed forms and the error locator (ISS-004)
CONF_PY = ["hl7lite", "python-hl7", "hl7apy"]
CONF_EXT = ["rust-hl7-parser", "go-esequiel378-hl7", "java-hapi-hl7v2", "cpp-split-baseline", "hl7core"] + NEW
CONF_ALL = CONF_PY + CONF_EXT
CONF_TASKS = ["tokenize", "extract"]
BUDGET = 0  # frugal: ISS-327  the conformance checks assert forms, errors and positions only: whole passes, no time budget
VERSIONS = {"hl7lite": "current", "python-hl7": "0.4.5", "hl7apy": "1.3.5", "rust-hl7-parser": "hl7-parser 0.2.0",
            "go-esequiel378-hl7": "esequiel378/hl7 v0.1.0", "java-hapi-hl7v2": "hapi-base 2.3",
            "cpp-split-baseline": "baseline", "hl7core": "hl7core P2",
            # frugal: ISS-314
            "rust-hl7-parser-0.3": "hl7-parser 0.3.0", "rust-hl7-2": "hl7-2 0.3.2", "rust-rusthl7": "rust-hl7 0.5.0",
            "rust-er7": "er7 0.2.2", "rust-hl7v2": "hl7v2 1.5.0", "rust-hl7v2-parser": "hl7v2-parser 1.2.0",
            "go-bugs5382-hl7": "Bugs5382/go-hl7 v1.1.1", "node-hl7": "hl7 1.1.1", "node-hl7-parser": "hl7-parser 0.2.1",
            "node-health-level-seven-parser": "health-level-seven-parser 1.2.2", "dotnet-nhapi": "NHapi.Base 3.2.3",
            "dotnet-hl7-v2": "HL7-V2 3.8.1", "dotnet-hl7-dotnetcore": "HL7-dotnetcore 2.39.1"}
REDERIVE = "expectation table is per library version; if a version changed, re-derive EXPECT (see module docstring)"
CMANIFEST = {r["name"]: r for r in json.loads((BENCH / "runners" / "manifest.json").read_text())["runners"]}

BODY = ("|^~\\&|A|B|C|D|20240101||ORU^R01|{i}|P|2.3")
SEGS = ["PID|1||X{i}", "PV1|1|I", "OBR|1|2|3|4|5", "OBX|1|NM|X||{i}"]


def rec(head="MSH" + BODY, segs=SEGS, sep="\r"):
    return sep.join([head] + segs)


FORMS = {  # name -> record template ({i} = record index)
    "good_a": rec(),
    "not_msh": "\r".join(SEGS),
    "truncated": "MSH|^~",
    "mshx": "MSHX^~\\&" + BODY[1:].replace("|", "^", 1) + "\rPID|1",
    "lowercase": rec(head="msh" + BODY),
    "bad_enc": rec(head="MSH|ABCD|A|B|C|D|20240101||ORU^R01|{i}|P|2.3"),
    "short_enc": rec(head="MSH|^~\\|A|B|C|D|20240101||ORU^R01|{i}|P|2.3"),
    "no_enc": rec(head="MSH||A|B|C|D|20240101||ORU^R01|{i}|P|2.3"),
    "good_b": rec(),
    "empty_seg": "MSH" + BODY + "\r\rPID|1||X{i}\rPV1|1|I\rOBR|1|2|3|4|5\rOBX|1|NM|X||{i}",
    "bare_lf": rec(sep="\n"),
    "nul_ff": "MSH|^~\\&|A\x00\xff|B|C|D|20240101||ORU^R01|{i}|P|2.3\r" + "\r".join(SEGS),
    "no_pv1": rec(segs=[SEGS[0], SEGS[2], SEGS[3]]),
    "short_pv1": rec(segs=[SEGS[0], "PV1|1|I", SEGS[2], SEGS[3]]),
    "short_pid": rec(segs=["PID|1", SEGS[1], SEGS[2], SEGS[3]]),
    "short_obr": rec(segs=[SEGS[0], SEGS[1], "OBR|1|2", SEGS[3]]),
    "good_c": rec(),
}
NAMES = list(FORMS)

# {(contestant, task): forms rejected}.  Versions: see VERSIONS.
_MSHFORMS = {"not_msh", "truncated", "mshx", "lowercase"}
EXPECT = {
    ("hl7lite", "tokenize"): frozenset(_MSHFORMS),
    ("hl7lite", "extract"): frozenset(_MSHFORMS | {"no_pv1"}),
    ("python-hl7", "tokenize"): frozenset({"not_msh", "lowercase"}),
    ("python-hl7", "extract"): frozenset({"not_msh", "lowercase"}),
    ("hl7apy", "tokenize"): frozenset(_MSHFORMS | {"short_enc", "no_enc", "bare_lf"}),
    ("hl7apy", "extract"): frozenset(_MSHFORMS | {"short_enc", "no_enc", "bare_lf"}),
    ("rust-hl7-parser", "tokenize"): frozenset(_MSHFORMS | {"short_enc"}),
    ("rust-hl7-parser", "extract"): frozenset(_MSHFORMS | {"short_enc"}),
    ("go-esequiel378-hl7", "tokenize"): frozenset({"empty_seg"}),
    ("go-esequiel378-hl7", "extract"): frozenset({"empty_seg"}),
    ("java-hapi-hl7v2", "tokenize"): frozenset(_MSHFORMS | {"bad_enc", "short_enc", "no_enc"}),
    ("java-hapi-hl7v2", "extract"): frozenset(_MSHFORMS | {"bad_enc", "short_enc", "no_enc"}),
    ("cpp-split-baseline", "tokenize"): frozenset(),
    ("cpp-split-baseline", "extract"): frozenset(),
    ("hl7core", "tokenize"): frozenset(_MSHFORMS | {"bad_enc", "no_enc"}),
    ("hl7core", "extract"): frozenset(_MSHFORMS | {"bad_enc", "no_enc"}),
}
_NEW_EXPECT = {  # frugal: ISS-314  derived 2026-11-16 (same set for tokenize and extract)
    "rust-hl7-parser-0.3": {"not_msh", "truncated", "lowercase"},
    "rust-hl7-2": {"not_msh", "mshx", "lowercase", "bad_enc"},
    "rust-rusthl7": {"not_msh", "truncated", "lowercase"},  # truncated: a library panic, caught as the parse error
    "rust-er7": {"not_msh", "mshx", "lowercase", "bad_enc"},
    "rust-hl7v2": {"not_msh", "truncated", "lowercase", "short_enc", "no_enc", "bare_lf"},
    "rust-hl7v2-parser": {"not_msh", "truncated", "lowercase", "short_enc", "no_enc", "bare_lf"},
    "go-bugs5382-hl7": {"not_msh", "lowercase"},
    "node-hl7": {"not_msh", "lowercase"},
    "node-hl7-parser": set(),  # never throws
    "node-health-level-seven-parser": set(),  # never throws
    "dotnet-nhapi": _MSHFORMS | {"bad_enc", "short_enc", "no_enc", "bare_lf"},
    "dotnet-hl7-v2": {"truncated"},
    "dotnet-hl7-dotnetcore": {"lowercase"},
}
EXPECT.update({(c, t): frozenset(v) for c, v in _NEW_EXPECT.items() for t in CONF_TASKS})


def _args():
    return argparse.Namespace(budget=BUDGET, min_passes=1)


def run_rows(d, contestant, task, threads):
    """-> row dict, or None if an external runner is not built. Fails the test on a runner failure."""
    if contestant.startswith("java") and _manifest_prefix(contestant) is None:  # frugal: ISS-492  Runner class does not load: not built
        return None
    files = sorted(Path(d).glob("*.hl7"), key=lambda p: p.name)
    tmp = Path(d).parent / f"{Path(d).name}_tmp"
    tmp.mkdir(exist_ok=True)
    lst = run_bench.write_list("g", files, tmp)
    if contestant in CONF_PY:
        out = tmp / f"{contestant}.{task}.{threads}.json"
        run_bench.child_run(argparse.Namespace(contestant=contestant, task=task, corpus=None, corpus_list=str(lst),
                                               label="g", threads=threads, budget=BUDGET, min_passes=1, out=str(out)))
        return json.loads(out.read_text())["row"]
    rows = run_bench.run_external(_args(), contestant, CMANIFEST[contestant], task, ("g", lst, files), threads, tmp)
    r = rows[0]
    if r.get("skipped"):
        if r["skip_reason"] == "missing_runner":
            return None
        pytest.fail(f"{contestant} {task}: runner {r['skip_reason']} {r.get('skip_detail', '')}")
    return r


def _write_forms(tmp_path):
    d = tmp_path / "forms"
    d.mkdir()
    texts = [FORMS[n].format(i=k) for k, n in enumerate(NAMES)]
    (d / "f0.hl7").write_bytes("\n\n".join(texts).encode("latin-1") + b"\n\n")
    return d


@pytest.fixture(scope="module")
def forms_dir(tmp_path_factory):
    return _write_forms(tmp_path_factory.mktemp("conf"))


@lru_cache(maxsize=None)
def _cached(d, contestant, task, threads):
    return run_rows(d, contestant, task, threads)


def _need(d, contestant, task, threads=1):
    r = _cached(str(d), contestant, task, threads)
    if r is None:
        pytest.skip(f"{contestant}: runner not built (see eval/benches/runners/manifest.json)")
    return r


def rejected_forms(r):
    pos = r.get("error_positions", [])
    assert all(p[0] == 0 for p in pos)
    return frozenset(NAMES[p[1]] for p in pos)


def check_forms_matrix(forms_dir, contestant, task):
    r = _need(forms_dir, contestant, task)
    got = rejected_forms(r)
    assert r["errors"] == len(got)
    assert got == EXPECT[(contestant, task)], f"{REDERIVE}: {VERSIONS[contestant]}; got {sorted(got)}"


def check_error_field_format_invariants(forms_dir, contestant, task):
    r = _need(forms_dir, contestant, task)
    pos = r.get("error_positions")
    if r["errors"] == 0:
        assert pos is None
        return
    if contestant == "cpp-split-baseline":
        assert pos is None
        return
    assert isinstance(pos, list) and 0 < len(pos) <= 20 and r["errors"] >= len(pos)
    assert all(len(e) == 4 and all(isinstance(x, int) and not isinstance(x, bool) and x >= 0 for x in e) for e in pos)
    assert pos == sorted(pos)


# ---------------------------------------------------------------- canonical splitting: messages, bytes, positions
# Stream builder and independent reference copied from the Agent X / audit scratch scripts (bytes in, no run_bench code).
GM = lambda n, x=b"": (b"MSH|^~\\&|A|B|C|D|20200101||ADT^A01|%d|P|2.5\rPID|1||123||Do\xe9e^J" % n) + x + b"\rOBX|1|NM|x||1.5"  # noqa: E731
B1 = b"PID|1||x\rOBX|1|ST|x||y"
B2 = b"msh|^~\\&|A|B|C|D|20200101||ADT^A01|9|P|2.5\rPID|1"
B3 = b"MSH|^~"
TRICKY = [
    GM(1) + b"\r\n\r\n" + B1 + b"\r\n\n" + GM(2) + b"\n\n\n\n" + B2 + b"\n\n" + b"   " + b"\n\n" + B3 + b"\r",
    b"\n\n" + GM(3) + b"\r\n\r\n" + B3 + b"x\r\n",
    b"",
    b"\xef\xbb\xbf" + GM(4) + b"\n\n" + B1 + b"\rZZZ|1",
    GM(5).replace(b"\r", b"\r\n") + b"\r\n\r\n" + B2 + b"\r\n\r\n\r\n" + B1 + b"\r\n\r\n",
    GM(6) + b"\n\n" + b"\xa0" + b"\n\n" + B3 + b"\n\n\n" + B1,
    GM(7) + b"\n\r\n" + B3 + b"\r\r" + GM(8) + b"\n \n" + B1 + b"\r\n\n\r\n\n" + B2 + b"\n\n" + B3,
]
BIG = b"\n\n".join(GM(i) if i % 50 else B3 for i in range(400))  # slow first file: files finish out of order
STREAMS = {"tricky": TRICKY, "out_of_order": [BIG] + TRICKY[:2] + [GM(9)] + TRICKY[3:]}


def _canon_split(data):
    return [p for p in (x.strip(b"\r\n") for x in re.split(rb"(?:\r?\n){2,}", data)) if p]


def _seg(r):
    return len([x for x in re.split(rb"[\r\n]", r) if x])


def _canon_reference(files):
    """-> (messages, bytes, {(file, record): (file, record, bytes, segments)}, [positions of records that do not start
    with MSH|^~\\&, cut at 20])"""
    tup = {(fi, ri): (fi, ri, len(r), _seg(r)) for fi, f in enumerate(files) for ri, r in enumerate(_canon_split(f))}
    recs = [(fi, ri, r) for fi, f in enumerate(files) for ri, r in enumerate(_canon_split(f))]
    bad = [tup[(fi, ri)] for fi, ri, r in recs if not r.startswith(b"MSH|^~\\&")][:20]
    return len(tup), sum(t[2] for t in tup.values()), tup, bad


@pytest.fixture(scope="module")
def canon(request, tmp_path_factory):
    """Indirect: request.param is a STREAMS key (tests parametrize it with pytest.param marks where a stream is slow)."""
    d = tmp_path_factory.mktemp("canon_" + request.param)
    for i, f in enumerate(STREAMS[request.param]):
        (d / f"f{i}.hl7").write_bytes(f)
    return request.param, d, _canon_reference(STREAMS[request.param])


def check_canonical_messages_bytes_and_positions(canon, contestant, threads):
    """Every contestant agrees with the independent reference on messages and bytes, and every position it reports is exactly the reference
    (file, record, bytes, segments) of that record (so positions are identical across runners)."""
    name, d, (msgs, nbytes, tup, bad) = canon
    r = _need(d, contestant, "tokenize", threads)
    if not r.get("msgs_subset"):
        assert (r["messages"], r["bytes"]) == (msgs, nbytes), f"{name}: {contestant}"
    pos = [tuple(p) for p in r.get("error_positions", [])]
    for p in pos:
        assert tup.get(p[:2]) == p, f"{name}: {contestant} position {p} vs reference {tup.get(p[:2])}"
    if contestant in ("rust-hl7-parser", "java-hapi-hl7v2"):  # these reject exactly the records not starting MSH|^~\&
        assert pos == bad


# ================================================================ group sweep and batched modes (ISS-166, ISS-183, ISS-187, ISS-189)
CPP_RUNNER = ROOT / "build" / "release" / "eval" / "benches" / "runners" / "hl7core" / "hl7core_runner"
CPP_RUNNER_MISSING = "hl7core_runner not built (cmake --build build/release --target hl7core_runner)"


def group_corpus(tmp_path, n=37):
    from tests.python.hl7core_py._msgs import adt, oru
    msgs = [oru(cid=f"C{i}", obx=("147842^HR^MDC||72~73^74|bpm", "1^X^L||7|x")) if i % 2 else adt(cid=f"A{i}")
            for i in range(n)]
    p = tmp_path / "g.hl7"
    p.write_bytes(("\n\n".join(m.replace("\r", "\n") for m in msgs) + "\n\n").encode())
    lst = tmp_path / "g.lst"
    lst.write_text(str(p) + "\n")
    return p, lst


def group_child(tmp_path, lst, contestant, task, g):
    """One in-process child row (child_run restores the process-global _GROUP itself)."""
    out = tmp_path / f"{contestant}.{task}.{g}.json"
    run_bench.child_run(argparse.Namespace(contestant=contestant, task=task, corpus=None, corpus_list=str(lst), label="g",
                                           threads=1, budget=0, min_passes=1, child_group=g, out=str(out)))
    return json.loads(out.read_text())["row"]


def glue_rows(tmp_path, lst, name, groups=(1, 8)):
    """full-take rows of a glue contestant per group. Skips only when build/glue is not built; a built glue that does not
    load (e.g. a stale libhl7core_c.so from an older ABI) fails instead of skipping."""
    if not (run_bench.ROOT / "build" / "glue" / "libhl7core_c.so").exists():
        pytest.skip("build/glue not built")
    try:
        return {g: group_child(tmp_path, lst, name, "full-take", g) for g in groups}
    except SystemExit as e:
        pytest.fail(f"build/glue is built but {name} does not load (rebuild build/glue): {e}")


def runner_cmd(name, task, lst, out, budget="0"):
    spec = run_bench.load_manifest()[name]
    cmd = shlex.split(spec["cmd"].format(task=task, corpus_list=lst, out=out, threads=1, budget="@"))
    k = cmd.index("--budget")
    cmd = cmd[:k] + cmd[k + 2:] if budget is None else cmd[:k + 1] + [budget] + cmd[k + 2:]  # None: flag omitted
    if name in NEW:  # frugal: ISS-314  PATH commands (node) and `requires`
        pre = _manifest_prefix(name)
        return None if pre is None else pre + cmd[len(shlex.split(spec["cmd"].split(" --task ")[0])):]
    if name.startswith("java"):  # frugal: ISS-492  the manifest classpath must load Runner, not merely exist
        return cmd if shutil.which("java") and _java_loads(cmd[cmd.index("-cp") + 1]) else None
    return cmd if (ROOT / cmd[0]).exists() else None


def check_cpp_runner_group_sweep_same_counts(tmp_path):
    p, _ = group_corpus(tmp_path)
    got = {}
    for g in (1, 8, 512):
        out = tmp_path / f"c{g}.json"
        subprocess.run([str(CPP_RUNNER), "--task", "extract", "--corpus", str(p), "--out", str(out), "--threads", "1",
                        "--budget", "0", "--group", str(g)], check=True, capture_output=True)
        r = json.loads(out.read_text())[0]
        assert r["group"] == g and r["errors"] == 0 and r["messages"] == 37 and r["passes"] == 1
        got[g] = (r["checks"], r["prefix_checks"])
    assert got[1] == got[8] == got[512]
    out = tmp_path / "f.json"  # full groups on its own: the runner reports no `group`, run_bench stamps 512
    subprocess.run([str(CPP_RUNNER), "--task", "full", "--corpus", str(p), "--out", str(out), "--threads", "1", "--budget",
                    "0", "--group", "8"], check=True, capture_output=True)
    assert "group" not in json.loads(out.read_text())[0]


def check_cpp_runner_full_take_same_counts(tmp_path):
    p, _ = group_corpus(tmp_path)
    got = {}
    for g in (1, 8, 512):
        out = tmp_path / f"t{g}.json"
        subprocess.run([str(CPP_RUNNER), "--task", "full-take", "--corpus", str(p), "--out", str(out), "--threads", "1",
                        "--budget", "0", "--group", str(g)], check=True, capture_output=True)
        r = json.loads(out.read_text())[0]
        assert r["group"] == g and r["errors"] == 0 and r["messages"] == 37
        got[g] = (r["checks"], r["prefix_checks"])
    assert got[1] == got[8] == got[512]


def check_cpp_runner_batched_equals_per_message(tmp_path, task):
    p, _ = group_corpus(tmp_path, 137)  # 100 + trailing 37
    got = {}
    for g in (1, 100):
        out = tmp_path / f"b{task}{g}.json"
        subprocess.run([str(CPP_RUNNER), "--task", task, "--corpus", str(p), "--out", str(out), "--threads", "1",
                        "--budget", "0", "--group", str(g), "--eq"], check=True, capture_output=True)
        r = json.loads(out.read_text())[0]
        assert r["group"] == g and r["messages"] == 137
        got[g] = (r["errors"], r["checks"], r["prefix_checks"], r.get("records_checksum"))
    assert got[1] == got[100]


def check_batched_row_equals_per_message_row(tmp_path, contestant, task):
    """137 messages = one batch of 100 + a trailing batch of 37: same messages, errors, counts and checksums as group 1."""
    if contestant == "hl7core-py":
        pytest.importorskip("hl7core")
    _, lst = group_corpus(tmp_path, 137)
    rows = {}
    for g in (None, run_bench.BATCH_GROUP):
        try:
            rows[g or 1] = group_child(tmp_path, lst, contestant, task, g)
        except SystemExit as e:  # the contestant has no such task on this install
            pytest.skip(f"unsupported ({e.code})")
    a, b = rows[1], rows[100]
    assert (a["group"], b["group"]) == (1, 100) and a["task"] == b["task"]
    assert a["messages"] == b["messages"] == 137
    for k in ("errors", "checks", "prefix_checks", "records_checksum"):
        assert a.get(k) == b.get(k), k


def check_external_runners_batched_equal_per_message(tmp_path, name, tasks):
    _, lst = group_corpus(tmp_path, 137)  # 100 + trailing 37: the tail call is flushed and timed
    for task in tasks:
        got = {}
        for g in (1, 100):
            out = tmp_path / f"{name}{task}{g}.json"
            cmd = runner_cmd(name, task, lst, out)
            if cmd is None:
                pytest.skip(f"{name} not built")
            subprocess.run(cmd + ["--group", str(g)], check=True, capture_output=True, cwd=ROOT)
            r = json.loads(out.read_text())[0]
            assert r["group"] == g and r["messages"] == 137 and r["seconds"] > 0
            got[g] = (r["errors"], r["checks"], r["prefix_checks"], r.get("records_checksum"))
        assert got[1] == got[100], (name, task)


def check_external_runners_budget_zero_processes_all_records(tmp_path, name):
    _, lst = group_corpus(tmp_path, 137)
    for g in (1, 100):
        got = {}
        for label, b in (("zero", "0"), ("default", None)):
            out = tmp_path / f"{name}{g}{label}.json"
            cmd = runner_cmd(name, "extract", lst, out, budget=b)
            if cmd is None:
                pytest.skip(f"{name} not built")
            subprocess.run(cmd + ["--group", str(g)], check=True, capture_output=True, cwd=ROOT)
            r = json.loads(out.read_text())[0]
            assert r["messages"] == 137, (name, g, label)
            got[label] = (r["errors"], r["checks"], r["prefix_checks"], r.get("records_checksum"))
        assert got["zero"] == got["default"], (name, g)


if __name__ == "__main__":  # derive the conformance expectation table
    t = Path(tempfile.mkdtemp())
    d = _write_forms(t)
    for c in CONF_ALL:
        for task in CONF_TASKS:
            r = run_rows(d, c, task, 1)
            print((c, task), None if r is None else sorted(rejected_forms(r), key=NAMES.index), r and r["errors"])


# ================================================================ ISS-314 contestants: the shared test set (tokenize + extract only)
def first_per_language(names):
    """ISS-350, ISS-380: parametrize values of one language's contestants: the first runs in the default bench set, the rest are slow-tagged
    (they still run under eval/perf/bench_tests.cmd = `pytest -m bench`)."""
    return [n if i == 0 else pytest.param(n, marks=pytest.mark.slow) for i, n in enumerate(names)]


def new_contestant_tests(names, legacy=False):
    """frugal: verifies ISS-314  -> {test name: function} for the new contestants `names`; a per-language test module adds them with
    globals().update(...) (and imports the canon/forms_dir fixtures). Every check skips a contestant whose runner is not built."""
    p_name = pytest.mark.parametrize("name", names)
    # ISS-350: default suite keeps the first contestant per language; the rest run under `pytest -m slow`
    p_first = pytest.mark.parametrize("name", first_per_language(names))
    # ISS-380: corpus heads cost 5-10 s per contestant; the fixtures test keeps every contestant covered. One head check per language: the
    # first contestant, or none when the language's module already has a legacy contestant with its own head checks (`legacy`).
    p_heads = pytest.mark.parametrize("name", [pytest.param(n, marks=pytest.mark.slow) for n in names]
                                        if legacy or "dotnet-nhapi" in names else first_per_language(names))  # nhapi ~10 s: .NET heads all slow

    @p_name
    def test_new_matches_oracle_on_fixtures(name):
        check_native_runner_matches_oracle_on_fixtures(name)

    @p_heads
    def test_new_matches_oracle_on_corpus_heads(name):
        check_native_runner_matches_oracle_on_corpus_heads(name)

    @p_name
    def test_new_extract_row_counts_and_errors(name, tmp_path):
        check_native_extract_row_counts_and_errors(name, tmp_path)

    @p_name
    @pytest.mark.parametrize("fixture", ["extract_edge", "vitals"])
    def test_new_tokenize_row_counts_are_the_lexical_counts(name, fixture, tmp_path):
        check_native_tokenize_row_counts_are_the_lexical_counts(name, fixture, tmp_path)

    @pytest.mark.parametrize("task", CONF_TASKS)
    @pytest.mark.parametrize("contestant", names)
    def test_new_forms_matrix(forms_dir, contestant, task):
        check_forms_matrix(forms_dir, contestant, task)

    @pytest.mark.parametrize("task", CONF_TASKS)
    @pytest.mark.parametrize("contestant", names)
    def test_new_error_field_format_invariants(forms_dir, contestant, task):
        check_error_field_format_invariants(forms_dir, contestant, task)

    @pytest.mark.parametrize("threads", [1, 4])
    @pytest.mark.parametrize("contestant", names)
    @pytest.mark.parametrize("canon", list(STREAMS), indirect=True)
    def test_new_canonical_messages_bytes_and_positions(canon, contestant, threads):
        check_canonical_messages_bytes_and_positions(canon, contestant, threads)

    @p_name
    def test_new_batched_equal_per_message(tmp_path, name):
        check_external_runners_batched_equal_per_message(tmp_path, name, ("tokenize", "extract"))

    @p_first
    def test_new_budget_zero_processes_all_records(tmp_path, name):
        check_external_runners_budget_zero_processes_all_records(tmp_path, name)

    @p_name
    def test_new_no_records_task(name, tmp_path):
        """Owner Q6: the new contestants run tokenize and extract only; the manifest says so and run_bench skips records."""
        spec = run_bench.load_manifest()[name]
        assert "records" not in spec["tasks"] and {"tokenize", "extract"} <= set(spec["tasks"])  # ISS-332: + the operation tasks
        lst = run_bench.write_list("g", [EDGE], tmp_path)
        row = run_bench.run_external(argparse.Namespace(budget=0, min_passes=1), name, spec, "records", ("g", lst, [EDGE]), 1, tmp_path)[0]
        assert row["skip_reason"] == "unsupported_task"

    return {k: v for k, v in locals().items() if k.startswith("test_new_")}


# ================================================================ operations: lexical oracle of --op-checksum (DES-054, ISS-332)
OP_TASKS = ("parse", "get", "tree", "validate", "render")
OP_COMPARABLE = ("parse", "get", "tree", "render")  # validate: NON-COMPARABLE (each library's own rules, ISS-333)
GET_PATHS = (("MSH", 10, False), ("PID", 3, True), ("PID", 5, True), ("PV1", 3, False), ("OBR", 4, True))  # + OBX-5 of the last OBX


def _segs(rec):
    return [s.split("|") for s in re.split(r"[\r\n]", rec) if s]


def _field(segs, name, n, last=False):
    """Field n of the first (last=True: the last) segment called `name`, as sent; MSH-n = piece n-1 (MSH-1 is the separator)."""
    hits = [f for f in segs if f[0] == name]
    if not hits:
        return ""
    f = hits[-1] if last else hits[0]
    k = n - 1 if name == "MSH" else n
    return f[k] if len(f) > k else ""


# frugal: ISS-332
def op_oracle(recs, task):
    """The --op-checksum of `task` over the records from the raw text alone (eval/benches/SPEC.md "Operation tasks"):
    parse `segments:obx:values`; get `found:raw_len` (6 reads); tree `leaves:leaf_len` (non-empty subcomponents of every field but
    MSH-1/MSH-2); render `exact:bytes` (the record with `\\r` segment terminators)."""
    a = b = c = 0
    for rec in recs:
        segs = _segs(rec)
        if task == "parse":
            _, _, _, s, o, v = oracle([rec])
            a, b, c = a + s, b + o, c + v
        elif task == "get":
            vals = [_field(segs, s, n) for s, n, _ in GET_PATHS] + [_field(segs, "OBX", 5, last=True)]
            vals = [v.split("~")[0].split("^")[0] if comp else v for v, (_, _, comp) in zip(vals, GET_PATHS + (("", 0, False),))]
            a += sum(1 for v in vals if v)
            b += sum(len(v) for v in vals)
        elif task == "tree":
            for f in segs:
                for k, fld in enumerate(f[1:], 1):
                    if f[0] == "MSH" and k == 1:  # MSH-2 (piece 1); MSH-1 is the `|` itself, never a piece
                        continue
                    for leaf in re.split(r"[~^&]", fld):
                        if leaf:
                            a += 1
                            b += len(leaf)
        elif task == "render":
            a += 1
            b += len("\r".join(re.split(r"\r\n|\n|\r", rec)))
        else:
            raise ValueError(task)
    return f"{a}:{b}:{c}" if task == "parse" else f"{a}:{b}"


def op_want(path, task, limit=None):
    return op_oracle(run_bench.load_records(str(path))[:limit], task)


_OPS = {}


def op_checksums(name, cmd, task, files, limit=None, timeout=600):
    """{basename: (checksum, errors)} of `<runner> --op-checksum TASK [--limit N] FILE...` (lines `TAG BASENAME CHECKSUM ERRORS`)."""
    key = (tuple(cmd), task, limit, tuple(str(f) for f in files))
    if key in _OPS:  # frugal: ISS-375 the same invocation twice (fixtures: oracle test and --reuse test) runs once
        return dict(_OPS[key])
    p = subprocess.run(cmd + ["--op-checksum", task] + (["--limit", str(limit)] if limit else []) + [str(f) for f in files],
                       capture_output=True, text=True, timeout=timeout, cwd=ROOT)
    assert p.returncode == 0, (name, task, p.stderr[-300:])
    out = {}
    for ln in p.stdout.splitlines():
        t = ln.split()
        if len(t) == 4 and t[3].isdigit():  # one library per call: its tag (the --lib name; legacy `rust` for rust-hl7-parser)
            out[t[1]] = (t[2], int(t[3]))
    _OPS[key] = out
    return dict(out)
