"""Leap second 23:59:60 across pinned baselines (owner decision): v0.2.0 treats it on 06-30/12-31 as 00:00:00 the next
day and rejects every other 60/61; v0.1.5 rejects it for offset-less input (explicit offsets are accepted by strptime)."""
import json
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
PROFILE_OFF = "-0500"
CODE = """
import sys, json
sys.path.insert(0, sys.argv[1])
from hl7lite.hl7_datatypes import parse_time as pt
try:
    from hl7lite.hl7_time import parse_time_ns as ns
except ImportError:
    ns = lambda t: int(pt(t, as_epoch_ns=True))
out = {}
for t in json.loads(sys.argv[2]):
    try:
        out[t] = ns(t)
    except ValueError:
        out[t] = None
print(json.dumps(out))
"""
LEAP = ["20161231235960", "20160630235960"]
NEXT = {"20161231235960": "20170101000000", "20160630235960": "20160701000000"}
PRE = {"20161231235960": "20161231235959", "20160630235960": "20160630235959"}
BAD = ["20240314101560", "20161231235961", "20161130235960", "20161231225960"]
ALL = sorted({*LEAP, *NEXT.values(), *PRE.values(), *BAD, *[t + PROFILE_OFF for t in (*LEAP, *NEXT.values(), *PRE.values())]})


def _ref(version):
    try:
        r = subprocess.run([str(ROOT / "tools" / "hl7lite_ref.sh"), version], cwd=ROOT, capture_output=True, text=True,
                           timeout=600)
    except (OSError, subprocess.SubprocessError) as e:
        pytest.skip(f"ref {version} unavailable: {e}")
    if r.returncode != 0:
        pytest.skip(f"ref {version} unavailable: {r.stderr.strip()[-200:]}")
    return r.stdout.strip().splitlines()[-1]


def _eval(version):
    ref = _ref(version)
    r = subprocess.run(["python", "-I", "-c", CODE, ref, json.dumps(ALL)], capture_output=True, text=True, timeout=120,
                       env={"PATH": str(ROOT / ".venv" / "bin") + ":/usr/bin:/bin", "TZ": "UTC"})
    if r.returncode != 0:
        pytest.skip(f"ref {version} not runnable: {r.stderr.strip()[-200:]}")
    return json.loads(r.stdout.strip().splitlines()[-1])


def test_v020_leap_second_is_next_day_midnight():
    got = _eval("0.2.0")
    for t in LEAP:
        for z in ("", PROFILE_OFF):
            assert got[t + z] is not None
            assert got[t + z] == got[NEXT[t] + z] == got[PRE[t] + z] + 10**9
    for t in BAD:
        assert got[t] is None, t


def test_v015_leap_second_offsetless_rejected():
    got = _eval("0.1.5")
    for t in LEAP + BAD:
        assert got[t] is None, t  # explicit-offset input is accepted by strptime in 0.1.5 (not asserted)
