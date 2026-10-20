"""Conformance of the benchmark runners on malformed-record forms and of the error locator across runners.
frugal: verifies ISS-004. Synthetic data only. External runners are skipped (with a reason) if not built.

The expectation table EXPECT records which forms each contestant/task rejects (derived by running). If a library
version changes, re-derive it (run the module's `python tests/test_bench_conformance.py` and paste the output)."""
import argparse
import json
import re
import shlex
import sys
from functools import lru_cache
from pathlib import Path

import pytest

RUNBENCH = Path(__file__).resolve().parent.parent / "bench"
sys.path.insert(0, str(RUNBENCH))
import run_bench  # noqa: E402

PY = ["hl7lite", "python-hl7", "hl7apy"]
EXT = ["rust-hl7-parser", "go-esequiel378-hl7", "java-hapi-hl7v2", "cpp-split-baseline", "hl7core"]
ALL = PY + EXT
TASKS = ["tokenize", "extract"]
BUDGET = 0.2
VERSIONS = {"hl7lite": "current", "python-hl7": "0.4.5", "hl7apy": "1.3.5", "rust-hl7-parser": "hl7-parser 0.2.0",
            "go-esequiel378-hl7": "esequiel378/hl7 v0.1.0", "java-hapi-hl7v2": "hapi-base 2.3",
            "cpp-split-baseline": "baseline", "hl7core": "hl7core P2"}
REDERIVE = "expectation table is per library version; if a version changed, re-derive EXPECT (see module docstring)"
MANIFEST = {r["name"]: r for r in json.loads((RUNBENCH / "runners" / "manifest.json").read_text())["runners"]}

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


def _args():
    return argparse.Namespace(budget=BUDGET)


def run_rows(d, contestant, task, threads):
    """-> row dict, or None if an external runner is not built. Fails the test on a runner failure."""
    files = sorted(Path(d).glob("*.hl7"), key=lambda p: p.name)
    tmp = Path(d).parent / f"{Path(d).name}_tmp"
    tmp.mkdir(exist_ok=True)
    lst = run_bench.write_list("g", files, tmp)
    if contestant in PY:
        out = tmp / f"{contestant}.{task}.{threads}.json"
        run_bench.child_run(argparse.Namespace(contestant=contestant, task=task, corpus=None, corpus_list=str(lst),
                                               label="g", threads=threads, budget=BUDGET, out=str(out)))
        return json.loads(out.read_text())["row"]
    rows = run_bench.run_external(_args(), contestant, MANIFEST[contestant], task, ("g", lst, files), threads, tmp)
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
        pytest.skip(f"{contestant}: runner not built (see bench/runners/manifest.json)")
    return r


def rejected_forms(r):
    pos = r.get("error_positions", [])
    assert all(p[0] == 0 for p in pos)
    return frozenset(NAMES[p[1]] for p in pos)


@pytest.mark.parametrize("task", TASKS)
@pytest.mark.parametrize("contestant", ALL)
# frugal: verifies REQ-032
def test_forms_matrix(forms_dir, contestant, task):
    """frugal: verifies ISS-004."""
    r = _need(forms_dir, contestant, task)
    got = rejected_forms(r)
    assert r["errors"] == len(got)
    assert got == EXPECT[(contestant, task)], f"{REDERIVE}: {VERSIONS[contestant]}; got {sorted(got)}"


@pytest.mark.parametrize("task", TASKS)
@pytest.mark.parametrize("contestant", ALL)
# frugal: verifies REQ-032
def test_error_field_format_invariants(forms_dir, contestant, task):
    """frugal: verifies ISS-004."""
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
G = lambda n, x=b"": (b"MSH|^~\\&|A|B|C|D|20200101||ADT^A01|%d|P|2.5\rPID|1||123||Do\xe9e^J" % n) + x + b"\rOBX|1|NM|x||1.5"  # noqa: E731
B1 = b"PID|1||x\rOBX|1|ST|x||y"
B2 = b"msh|^~\\&|A|B|C|D|20200101||ADT^A01|9|P|2.5\rPID|1"
B3 = b"MSH|^~"
TRICKY = [
    G(1) + b"\r\n\r\n" + B1 + b"\r\n\n" + G(2) + b"\n\n\n\n" + B2 + b"\n\n" + b"   " + b"\n\n" + B3 + b"\r",
    b"\n\n" + G(3) + b"\r\n\r\n" + B3 + b"x\r\n",
    b"",
    b"\xef\xbb\xbf" + G(4) + b"\n\n" + B1 + b"\rZZZ|1",
    G(5).replace(b"\r", b"\r\n") + b"\r\n\r\n" + B2 + b"\r\n\r\n\r\n" + B1 + b"\r\n\r\n",
    G(6) + b"\n\n" + b"\xa0" + b"\n\n" + B3 + b"\n\n\n" + B1,
    G(7) + b"\n\r\n" + B3 + b"\r\r" + G(8) + b"\n \n" + B1 + b"\r\n\n\r\n\n" + B2 + b"\n\n" + B3,
]
BIG = b"\n\n".join(G(i) if i % 50 else B3 for i in range(400))  # slow first file: files finish out of order
STREAMS = {"tricky": TRICKY, "out_of_order": [BIG] + TRICKY[:2] + [G(9)] + TRICKY[3:]}


def _ref(data):
    return [p for p in (x.strip(b"\r\n") for x in re.split(rb"(?:\r?\n){2,}", data)) if p]


def _seg(r):
    return len([x for x in re.split(rb"[\r\n]", r) if x])


def _reference(files):
    """-> (messages, bytes, {(file, record): (file, record, bytes, segments)}, [positions of records that do not start
    with MSH|^~\\&, cut at 20])"""
    tup = {(fi, ri): (fi, ri, len(r), _seg(r)) for fi, f in enumerate(files) for ri, r in enumerate(_ref(f))}
    recs = [(fi, ri, r) for fi, f in enumerate(files) for ri, r in enumerate(_ref(f))]
    bad = [tup[(fi, ri)] for fi, ri, r in recs if not r.startswith(b"MSH|^~\\&")][:20]
    return len(tup), sum(t[2] for t in tup.values()), tup, bad


@pytest.fixture(scope="module", params=list(STREAMS))
def canon(request, tmp_path_factory):
    d = tmp_path_factory.mktemp("canon_" + request.param)
    for i, f in enumerate(STREAMS[request.param]):
        (d / f"f{i}.hl7").write_bytes(f)
    return request.param, d, _reference(STREAMS[request.param])


@pytest.mark.parametrize("threads", [1, 4])
@pytest.mark.parametrize("contestant", ALL)
# frugal: verifies REQ-032
def test_canonical_messages_bytes_and_positions(canon, contestant, threads):
    """frugal: verifies ISS-004. Every contestant agrees with the independent reference on messages and bytes, and every position it reports is
    exactly the reference (file, record, bytes, segments) of that record (so positions are identical across runners)."""
    name, d, (msgs, nbytes, tup, bad) = canon
    r = _need(d, contestant, "tokenize", threads)
    if not r.get("msgs_subset"):
        assert (r["messages"], r["bytes"]) == (msgs, nbytes), f"{name}: {contestant}"
    pos = [tuple(p) for p in r.get("error_positions", [])]
    for p in pos:
        assert tup.get(p[:2]) == p, f"{name}: {contestant} position {p} vs reference {tup.get(p[:2])}"
    if contestant in ("rust-hl7-parser", "java-hapi-hl7v2"):  # these reject exactly the records not starting MSH|^~\&
        assert pos == bad


if __name__ == "__main__":  # derive the table
    import tempfile
    t = Path(tempfile.mkdtemp())
    d = _write_forms(t)
    for c in ALL:
        for task in TASKS:
            r = run_rows(d, c, task, 1)
            print((c, task), None if r is None else sorted(rejected_forms(r), key=NAMES.index), r and r["errors"])
