"""Synthetic corpus (eval/benches/gen_synth_corpus.py) routes cleanly through hl7core.Session with the emory profile."""
import subprocess
import sys
from pathlib import Path

import pytest

hl7core = pytest.importorskip("hl7core")

ROOT = Path(__file__).resolve().parent.parent
GEN = ROOT / "eval" / "benches" / "gen_synth_corpus.py"
PROFILE = ROOT / "profiles" / "site" / "emory.profile.json"
KINDS = ("vitals", "alarm", "waveform", "adt")
RATIO = {"waveform": 0.60, "vitals": 0.30, "alarm": 0.05, "adt": 0.05}
PER_KIND, MIXED = 20, 40


@pytest.fixture(scope="module")
def corpus(tmp_path_factory):
    out = tmp_path_factory.mktemp("synth")
    subprocess.run([sys.executable, str(GEN), "--per-kind", str(PER_KIND), "--mixed", str(MIXED), "--out", str(out)],
                   check=True, capture_output=True)
    return out


def _route(path):
    with open(path, newline="", encoding="ascii") as f:
        msgs = [m.strip("\r\n") for m in f.read().split("\n\n") if m.strip()]
    s = hl7core.Session(hl7core.load_profile(str(PROFILE)))
    return len(msgs), [s.add(m.encode("ascii"), i) for i, m in enumerate(msgs)]


# frugal: verifies ISS-221
@pytest.mark.parametrize("kind", KINDS)
def test_kind_file_routes_to_its_kind(corpus, kind):
    n, outs = _route(corpus / f"{kind}.hl7")
    assert n == PER_KIND
    assert [o for o in outs if o.error] == []
    assert [o.kind for o in outs if o.kind != kind] == []   # 0 unrouted, none misrouted


# frugal: verifies ISS-221
def test_mixed_ratio(corpus):
    n, outs = _route(corpus / "mixed.hl7")
    assert n == MIXED
    assert [o for o in outs if o.error] == []
    counts = {k: sum(o.kind == k for o in outs) for k in KINDS}
    assert sum(counts.values()) == MIXED   # nothing unrouted
    for k, want in RATIO.items():
        assert abs(counts[k] / MIXED - want) <= 0.2, (k, counts)
