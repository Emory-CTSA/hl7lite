"""eval/stats/adt_feed_counts.py (ISS-558): every count on a synthetic ADT stream with known delays, merges and later mentions,
and no ID or message text in the output."""
# frugal: verifies ISS-558
import json
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
TOOL = ROOT / "eval" / "stats" / "adt_feed_counts.py"
SITE = ROOT / "profiles" / "sites" / "emory.profile.json"
hc = pytest.importorskip("hl7core")
pytest.importorskip("hl7core_testing")

H, D = 60, 1440   # minutes


def _stamp(m):
    """yyyymmddhhmm of minute m after 2024-01-02 00:00 (-0500: the site day is the stamp's day)"""
    return f"202401{2 + m // D:02d}{(m // 60) % 24:02d}{m % 60:02d}"


def _adt(ev, m, pid, visit="", acct="", mrg="", bed="ZQBED-4TN-T410"):
    ts = _stamp(m)
    s = [f"MSH|^~\\&|ZQAPP|ZQFAC|R|R|{ts}00-0500||ADT^{ev}|ZQCTL{m}{pid}|P|2.6", f"EVN|{ev}|{ts}00-0500",
         f"PID|1||{pid}^^^^MR||ZQFAMILY^ZQGIVEN||19800101|F" + "|" * 10 + acct]
    if mrg:
        s.append(f"MRG|{mrg}")
    s.append(f"PV1|1|I|{bed}" + "|" * 16 + visit)
    return "\r".join(s)


def _stream():
    v = [(k, _adt("A01", k, f"ZQPAT{k}", f"ZQVIS{k}")) for k in range(1, 8)]
    # A03 -> A13 per visit: 30 min, 5 h, 2 d, 5 d, 10 d; an A13 with no A03 (visit 6)
    for k, a03, delay in ((1, 60, 30), (2, 100, 5 * H), (3, 120, 2 * D), (4, 130, 5 * D), (5, 140, 10 * D)):
        v += [(a03, _adt("A03", a03, f"ZQPAT{k}", f"ZQVIS{k}")), (a03 + delay, _adt("A13", a03 + delay, f"ZQPAT{k}", f"ZQVIS{k}"))]
    v.append((200, _adt("A13", 200, "ZQPAT6", "ZQVIS6")))
    # merges on 2024-01-03: A40 OLD1 -> PAT1 (named again +2 h and +30 h), A40 OLD2 -> PAT2 (never again),
    # A42 visit VIS7 -> VIS7B (named again +10 min); on 2024-01-05: A35 account ACCOLD -> ACCNEW (named again +4 d)
    v += [(1500, _adt("A40", 1500, "ZQPAT1", mrg="ZQOLD1^^^^MR")), (1620, _adt("A08", 1620, "ZQOLD1", "ZQVIS9")),
          (1500 + 30 * H, _adt("A08", 1500 + 30 * H, "ZQOLD1", "ZQVIS9")),
          (1510, _adt("A40", 1510, "ZQPAT2", mrg="ZQOLD2^^^^MR")),
          (1520, _adt("A42", 1520, "ZQPAT7", "ZQVIS7B", mrg="ZQPAT7^^^^MR||||ZQVIS7")),
          (1530, _adt("A08", 1530, "ZQPAT7", "ZQVIS7")),
          (4400, _adt("A35", 4400, "ZQPAT4", acct="ZQACCNEW", mrg="ZQPAT4^^^^MR||ZQACCOLD^^^^ZQAUTH")),
          (4400 + 4 * D, _adt("A08", 4400 + 4 * D, "ZQPAT4", acct="ZQACCOLD^^^^ZQAUTH"))]   # pid_18 (base): 1 or 5 components
    msgs = [m for _, m in sorted(v, key=lambda x: x[0])]
    oru = "MSH|^~\\&|ZQAPP|ZQFAC|R|R|20240102000500-0500||ORU^R01|ZQCTLORU|P|2.6\rPID|1||ZQPATORU^^^^MR\rOBX|1|NM|a||5\r"
    return msgs[:3] + [oru, "MSH"] + msgs[3:]   # "MSH": a message too short to parse


IDS = ("ZQPAT", "ZQVIS", "ZQOLD", "ZQACC", "ZQAUTH", "ZQFAMILY", "ZQGIVEN", "ZQBED", "ZQCTL", "ZQAPP", "ZQFAC")


def _run(tmp_path, *extra):
    msgs = _stream()
    d = tmp_path / "feed"
    d.mkdir(exist_ok=True)
    (d / "b.hl7").write_text("\r".join(msgs[10:]) + "\r")     # two files, read in name order as one feed
    (d / "a.hl7").write_text("\r".join(msgs[:10]) + "\r")
    (d / "skip.txt").write_text("not read")
    p = subprocess.run([sys.executable, str(TOOL), "--site", str(SITE), "--glob", "*.hl7", str(d), *extra],
                       capture_output=True, text=True, check=True)
    assert not any(s in p.stdout or s in p.stderr for s in IDS)   # no ID, name or message text
    return p.stdout, len(msgs)


def test_counts(tmp_path):
    out, n = _run(tmp_path, "--json")
    r = json.loads(out)
    t = r["totals"]
    assert (t["messages"], t["adt_messages"], t["parse_errors"]) == (n, n - 2, 1)
    assert (t["first_date"], t["last_date"], t["days"], t["zone"]) == ("2024-01-02", "2024-01-12", 11, "America/New_York")
    a = r["a03_a13"]
    assert (a["a13_total"], a["a13_no_earlier_a03"], a["a13_no_visit_id"]) == (6, 1, 0)
    assert a["delay"] == {"buckets": {"< 1 h": 1, "1-24 h": 1, "1-3 d": 1, "3-7 d": 1, "> 7 d": 1}, "negative": 0, "null_time": 0}
    m = r["merges_per_day"]
    assert m["all"] == {"min": 0, "median": 0, "p95": 3, "max": 3, "total": 4} and m["null_time"] == 0
    assert m["by_event"]["A40"] == {"min": 0, "median": 0, "p95": 2, "max": 2, "total": 2}
    assert m["by_event"]["A42"]["total"] == m["by_event"]["A35"]["total"] == 1 and m["by_event"]["A35"]["max"] == 1
    assert all(m["by_event"][e]["total"] == 0 for e in ("A34", "A36", "A41", "A44", "A47", "A50"))
    p = r["prior_id_lag"]
    assert (p["merges"], p["never_named_again"], p["no_prior_id"]) == (4, 1, 0)
    assert p["lag"]["buckets"] == {"< 1 h": 1, "1-24 h": 0, "1-3 d": 1, "3-7 d": 1, "> 7 d": 0}


def test_text_table_and_zone(tmp_path):
    out, n = _run(tmp_path)
    lines = out.splitlines()
    assert f"  {'messages read':<32}{n:>12}" in lines and f"  {'A13 total':<32}{6:>12}" in lines
    assert any(ln.split()[:1] == ["A40"] and ln.split()[-1] == "2" for ln in lines)
    r = json.loads(_run(tmp_path, "--json", "--zone", "UTC")[0])
    assert r["totals"]["zone"] == "UTC" and r["a03_a13"]["a13_total"] == 6
