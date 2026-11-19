"""Three-layer conformance suite (R26, docs/API_REVIEW.md 5.4.3): the Python runner. Same fixtures, same protocol and same
expected canonical text as the C++ reference (eval/tests/core/conformance/conformance_test.cpp) and the plain-C client
(eval/tests/core/c/conformance_client.c); see eval/tests/python/fixtures/conformance/README.md. Synthetic messages, no PHI."""
import os
import re
import warnings
from pathlib import Path

import pytest

import hl7core
import hl7core_testing

ROOT = Path(__file__).resolve().parents[4]
FIXTURES = Path(os.environ.get("HL7CORE_CONFORMANCE_FIXTURES", ROOT / "eval" / "tests" / "python" / "fixtures" / "conformance"))
EXPECTED = Path(os.environ.get("HL7CORE_CONFORMANCE_EXPECTED", FIXTURES / "expected"))
PROFILE = ROOT / "profiles" / "sites" / "emory.profile.json"

# the fixed binding set of conformance_test.cpp: MSH-7 dt group, OBX-2 code group, OBX-3 dictionary, OBX-5 float32, extras
COLS = [("msh7_ts", "timestamp_ns", True), ("msh7_digits", "uint8", True), ("msh7_zone", "int16", True),
        ("obx2_code", "uint8", True), ("obx2_raw", "string", True), ("obx3_dict", "uint16", True),
        ("value", "float32", True), ("extras", "extras")]


def _fixtures():
    out = []
    for p in sorted(FIXTURES.glob("*.hl7"), key=lambda p: p.name.encode()):
        m = p.read_bytes().replace(b"\r\n", b"\r").replace(b"\n", b"\r").rstrip(b"\r")
        out.append((p.name, m))
    return out


def _group(name, d):
    return "# " + name + "".join(f" {k}={d[k]}" for k in sorted(d)) + "\n"


def run_session(fx):
    s = hl7core.Session(hl7core.load_profile(PROFILE))
    out = []
    for i, (name, msg) in enumerate(fx):
        o = s.add(msg, i)
        out.append(f"# add {name} kind={o.kind} error={o.error or 'ok'} rows={o.rows} cid={o.control_id}\n")
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", hl7core.Hl7CoreWarning)
        t = s.take()
    taken = list(t.bed.items()) + [("adt_event", t.adt_events), ("patient_to_bed", t.patient_to_bed),
                                   ("message_unrouted", t.message_unrouted), ("message_error", t.message_error)]
    for label, kb in taken:
        out.append(f"# take {label} rows={kb.rows}\n")
        out.append(hl7core_testing.canonical_text(kb.raw))
    r = s.report()
    n = r["numbers"]
    out.append(f"# report messages={r['messages']} rounded={n['rounded']} too_wide={n['too_wide']} bad={n['bad']} "
               f"empty={n['empty']} first_too_wide_index={n.get('first_too_wide_index', -1)} "
               f"first_too_wide_pos={n.get('first_too_wide_pos', -1)}\n")  # absent in Python when none (ISS-223), -1 in the canon
    for g in ("rows", "errors", "time", "patient_to_bed"):
        out.append(_group(g, r[g]))
    return "".join(out)


def run_extract(fx):
    e = hl7core.Extractor()
    e.set_dictionaries(obx3=True)
    e.bind("MSH", 7, 0, 3)
    e.bind("OBX", 2, 3, 2)
    e.bind_kind("dict_obx3", 5)
    e.bind("OBX", 5, 6, 1)
    e.set_extras(7)
    out = []
    for name, msg in fx:
        b = hl7core.new_batch(COLS)
        code = 0
        try:
            e.store_rows(b, msg, "OBX")
        except ValueError as x:   # the C status, "store_rows: code N position P"
            code = int(re.search(r"code (\d+)", str(x)).group(1))
        out.append(f"# store {name} code={code} rows={b.rows}\n")
        out.append(hl7core_testing.canonical_text(b))
    r = e.report()
    out.append("# report" + "".join(f" {k}={r[k]}" for k in ("records", "rows", "typed", "extras", "rounded", "too_wide", "bad",
                                                              "undecoded", "escaped_names")) + "\n")
    d, i = [], 2
    while (t := e.dictionary_text("obx3", i)) != "":
        d.append(f" {i}={t}")
        i += 1
    out.append("# dict_obx3" + "".join(d) + "\n")
    return "".join(out)


def _first_diff(want: str, got: str) -> str:
    wl, gl = want.split("\n"), got.split("\n")
    for i in range(max(len(wl), len(gl))):
        a = wl[i] if i < len(wl) else "<eof>"
        b = gl[i] if i < len(gl) else "<eof>"
        if a != b:
            return f"line {i + 1}\n  want: {a}\n  got:  {b}"
    return ""


# frugal: verifies REQ-069
# frugal: verifies REQ-068
# frugal: verifies REQ-067
# frugal: verifies ISS-223
@pytest.mark.parametrize("name,run", [("session", run_session), ("extract", run_extract)])
def test_conformance_matches_expected(name, run):
    fx = _fixtures()
    assert len(fx) >= 10
    got = run(fx)
    want = (EXPECTED / f"{name}.canon").read_bytes().decode("ascii")
    digests = dict(line.split() for line in (EXPECTED / "digests.txt").read_text().splitlines() if line.strip())
    assert "%016x" % hl7core_testing.fnv1a64(want) == digests[name], f"{name}.canon does not match digests.txt"
    if got != want:
        pytest.fail(f"{name}.canon: Python output differs from {EXPECTED / (name + '.canon')} at " + _first_diff(want, got),
                    pytrace=False)
    assert "%016x" % hl7core_testing.fnv1a64(got) == digests[name]
