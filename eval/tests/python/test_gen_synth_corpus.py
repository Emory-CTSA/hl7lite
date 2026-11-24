"""Synthetic corpus (eval/benches/gen_synth_corpus.py) routes cleanly through hl7core.Session with the emory profile; the visit
model's stream is consistent (visit numbers, readmissions, concurrent visits, the unit-only location, merges)."""
import importlib.util
import random
import subprocess
import sys
from pathlib import Path

import pytest

hl7core = pytest.importorskip("hl7core")

ROOT = Path(__file__).resolve().parents[3]
GEN = ROOT / "eval" / "benches" / "gen_synth_corpus.py"
PROFILE = ROOT / "profiles" / "sites" / "emory.profile.json"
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
    s = hl7core.Session(hl7core.load_site(str(PROFILE)))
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


def test_out_is_required():
    """No default --out: a run without it is an argparse error (exit 2) and writes nothing, so no set is overwritten."""
    r = subprocess.run([sys.executable, str(GEN), "--per-kind", "1", "--mixed", "1"], capture_output=True, text=True)
    assert r.returncode == 2 and "--out" in r.stderr and r.stdout == ""


# The visit model (--visits): visit numbers, readmissions, concurrent visits, the unit-only location, merges.

@pytest.fixture(scope="module")
def gen():
    spec = importlib.util.spec_from_file_location("gen_synth_corpus", GEN)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope="module")
def visits_corpus(tmp_path_factory):
    out = tmp_path_factory.mktemp("synth_visits")
    subprocess.run([sys.executable, str(GEN), "--visits", "--per-kind", str(PER_KIND), "--mixed", str(MIXED), "--out", str(out)],
                   check=True, capture_output=True)
    return out


@pytest.mark.parametrize("kind", KINDS)
def test_visits_kind_file_routes_to_its_kind(visits_corpus, kind):
    n, outs = _route(visits_corpus / f"{kind}.hl7")
    assert n == PER_KIND
    assert [o for o in outs if o.error] == []
    assert [o.kind for o in outs if o.kind != kind] == []


def _msgs(path):
    """Each message as {segment name: fields} (first of each; fields[k] is field k, MSH counted as in HL7)."""
    out = []
    with open(path, newline="", encoding="ascii") as f:
        text = f.read()
    for m in text.split("\n\n"):
        segs = {}
        for s in m.split("\r"):
            f = s.split("|")
            segs.setdefault(f[0], f if f[0] != "MSH" else ["MSH", "|", *f[1:]])
        out.append(segs)
    return out


def _f(segs, name, k):
    f = segs.get(name)
    return f[k] if f and len(f) > k else ""


def _check(path, gen, seed):
    """Replays the file's ADT stream (location -> [mrn, visit]) and checks each message against it; the counts seen. The
    ward's first stays (no A01) come from a ward built as gen_file builds it."""
    w = gen.VisitWard(random.Random(f"{seed}:adt"))
    loc = {b: [w.pat[b][0], w.visit[b]] for b in w.pat}
    seen_visits, gone, last_a03, c = set(w.visit.values()), set(), {}, {}
    count = lambda k: c.__setitem__(k, c.get(k, 0) + 1)   # noqa: E731
    for segs in _msgs(path):
        ev = _f(segs, "MSH", 9).split("^")[-1]
        mrn, v18, v19, bed = _f(segs, "PID", 3), _f(segs, "PID", 18), _f(segs, "PV1", 19), _f(segs, "PV1", 3)
        v = v18 or v19
        count("both" if v18 else "pv1" if v19 else "none")
        assert not (v18 and v19) or v18 == v19
        assert v or ev in ("R01", "A08"), "visit-less only on an observation"
        assert mrn not in gone and v not in gone, "a merged-away id came back"
        if ev in ("A40", "A41", "A42", "A47"):
            count(ev)
            mrg = segs["MRG"]
            prior = mrg[{"A40": 1, "A47": 1, "A41": 3, "A42": 5}[ev]].split("^")[0]   # MRG-1 / MRG-3 / MRG-5
            assert mrg[1].endswith("^^^^MR") and prior and prior != (mrn if ev in ("A40", "A47") else v)
            assert ("PV1" in segs) == (ev != "A47")
            assert v, "a merge carries the surviving visit"
            gone.add(prior)
            for b, (pm, pv) in list(loc.items()):
                if ev in ("A40", "A47") and pm == prior:
                    if any(m == mrn for bb, (m, _) in loc.items() if bb != b):   # both in beds: the prior's stay ends
                        count(f"{ev}_both")
                        del loc[b]
                    else:
                        loc[b] = [mrn, pv]
                elif ev in ("A41", "A42") and pv == prior:
                    if b != bed and bed in loc:   # A42 both in beds: the prior visit's stay ends
                        count("A42_both")
                        del loc[b]
                    else:
                        loc[b] = [pm, v]
            seen_visits.add(v)
            continue
        if ev == "A01":
            assert bed not in loc and v not in seen_visits, "an admission: a free location, a new visit"
            if any(m == mrn for m, _ in loc.values()):
                count("concurrent")
            elif last_a03.get(mrn) == bed:
                count("readmit")
            loc[bed] = [mrn, v]
        elif ev == "A02":
            prior_loc = _f(segs, "PV1", 6)
            assert bed not in loc and loc.pop(prior_loc) == [mrn, v], "a transfer keeps patient and visit"
            loc[bed] = [mrn, v]
        elif ev == "A03":
            assert loc.pop(bed) == [mrn, v]
            last_a03[mrn] = bed
        elif ev == "A08":
            assert loc[bed][0] == mrn and v in ("", loc[bed][1])
        if ev in ("A01", "A02") and bed == gen.UNIT_ONLY:
            count("unit_only")
        seen_visits.add(v)
    return c


# frugal: verifies ISS-221
def test_visits_adt_stream_default_rates(gen, tmp_path):
    n = 10000
    path = tmp_path / "adt.hl7"
    gen.gen_file(path, "adt", 20260101, n, gen.VisitWard)
    c = _check(path, gen, 20260101)
    for k, share in (("both", gen.VISIT_MIX["pid18_pv119"]), ("pv1", gen.VISIT_MIX["pv119"]), ("none", gen.VISIT_MIX["none"])):
        assert abs(c.get(k, 0) / n - share) <= 0.03, (k, c)
    merges = sum(c.get(e, 0) for e in ("A40", "A41", "A42", "A47"))
    assert 0.4 * gen.P_MERGE <= merges / n <= 2 * gen.P_MERGE, c
    assert all(c.get(e) for e in ("A40", "A41", "A42", "A47", "A40_both", "readmit")), c


# frugal: verifies ISS-221
def test_visits_rare_cases_hold_at_high_rates(gen, tmp_path, monkeypatch):
    """The rare cases, made frequent, keep the stream consistent: concurrent visits, A42 both in beds, the unit-only location."""
    monkeypatch.setattr(gen, "P_CONCURRENT", 0.3)
    monkeypatch.setattr(gen, "P_UNIT_ONLY", 0.5)
    monkeypatch.setattr(gen, "P_MERGE", 0.05)
    path = tmp_path / "adt.hl7"
    gen.gen_file(path, "adt", 7, 5000, gen.VisitWard)
    c = _check(path, gen, 7)
    assert all(c.get(k) for k in ("concurrent", "A42_both", "A40_both", "unit_only", "readmit")), c
    _, outs = _route(path)
    assert [o for o in outs if o.error] == []


# The churn model (--churn, ISS-518): a new patient per message in a random bed, message time increasing per stream.

def _utc(ts):
    import datetime as dt
    off = dt.timedelta(hours=int(ts[15:17]), minutes=int(ts[17:19])) * (1 if ts[14] == "+" else -1)
    return dt.datetime.strptime(ts[:14], "%Y%m%d%H%M%S") - off


# frugal: verifies ISS-518
@pytest.mark.parametrize("name", ("vitals", "adt", "mixed"))
def test_churn_times_increase_per_stream_and_nothing_is_stale(gen, tmp_path, name):
    path = tmp_path / f"{name}.hl7"
    gen.gen_file(path, name, 20260101, 300, gen.ChurnWard)
    times = [_utc(_f(s, "MSH", 7)) for s in _msgs(path)]
    assert len(times) == 300 and all(a < b for a, b in zip(times, times[1:]))
    mrns = [_f(s, "PID", 3) for s in _msgs(path)]
    assert len(set(mrns)) == 300   # a new patient per message
    s = hl7core.Session(hl7core.load_site(str(PROFILE)))
    with open(path, newline="", encoding="ascii") as f:
        msgs = [m.strip("\r\n") for m in f.read().split("\n\n") if m.strip()]
    for i, m in enumerate(msgs):
        s.add(m.encode("ascii"), i)
    v = s.report().visit_to_bed
    assert v["stale"] == 0 and v["displaced"] >= 0.6 * len(msgs), v   # about one per message (A03 ends a stay instead: about 3 in 4 on adt)
