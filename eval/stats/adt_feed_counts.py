#!/usr/bin/env python3
"""Counts from an ADT feed for the ADT store defaults (ISS-558, REQ-084). The data owner runs it on the real corpus; the
output is COUNTS ONLY, safe to paste into a session: no patient, visit or account ID, no name, no message text and
nothing derived from them (no hash). Dates appear only as the first and last MSH-7 calendar day.

  python eval/stats/adt_feed_counts.py --site SITE.profile.json [--zone ZONE] [--glob PATTERN] [--json] PATH...

PATH: files or directories (recursive, sorted; --glob filters file names, default *). The files are one ordered feed, read
one at a time (mmap) and framed by hl7core's splitter (hl7core_testing.split_buffer, auto: MLLP or MSH lines); messages
go to one hl7core Session in groups (add_list), its adt_event rows give every count:
1. A03 -> A13 delay per visit (adt_event.visit_id: the site's options.visit_id_sources, as visit_to_bed uses it; MSH-7):
   the latest earlier A03 of the A13's visit; histogram, A13 with no earlier A03, A13 with no visit ID, A13 total.
2. Merges per MSH-7 calendar day in the site zone (A34 A35 A36 A40 A41 A42 A44 A47 A50; one per adt_event row, i.e. per
   PID/MRG pair): min, median, p95 (nearest rank), max per day over every day from the first to the last ADT day, totals.
3. Prior-ID lag: per merge, the time from the merge to the last later message that still names the prior ID, mapped as
   the ADT state maps it (A34/A40/A44/A47 MRG-1 vs PID-3, both via pid_3; A35/A41 MRG-3.1 vs PID-18 via pid_18, which
   the state also applies to MRG-3: the two agree where the recipe takes CX.1; A36 both; A42/A50 MRG-5.1 vs PV1-19.1);
   histogram, merges whose prior ID is never named again, merges with no prior ID.
4. Totals: messages read, ADT messages (an adt-family site kind), rejects by code, first and last MSH-7 date (ADT).
Histogram buckets: < 1 h, 1-24 h, 1-3 d, 3-7 d, > 7 d; a negative delay (MSH-7 out of order) and a null MSH-7 are
counted apart. Needs the hl7core package with its test extension (a build tree's python dir: PYTHONPATH=build/python, or
--build TREE; default ./build of this checkout)."""
# frugal: ISS-558
from __future__ import annotations

import argparse
import fnmatch
import json
import math
import mmap
import os
import statistics
import sys
import warnings
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
MERGE_EVENTS = ("A34", "A35", "A36", "A40", "A41", "A42", "A44", "A47", "A50")
PATIENT_MERGES = {"A34", "A36", "A40", "A44", "A47"}   # MRG-1 -> PID-3
ACCOUNT_MERGES = {"A35", "A36", "A41"}                  # MRG-3 -> PID-18
VISIT_MERGES = {"A42", "A50"}                           # MRG-5 -> PV1-19
BUCKETS = ("< 1 h", "1-24 h", "1-3 d", "3-7 d", "> 7 d")
_HOUR = 3600 * 10**9
_EDGES = (_HOUR, 24 * _HOUR, 72 * _HOUR, 168 * _HOUR)
_NULL = -(2**63)
GROUP = 4096


def _import_hl7core(build):
    """hl7core and hl7core_testing: as installed / on PYTHONPATH, else from <build>/python."""
    try:
        import hl7core  # noqa: F401
        import hl7core_testing  # noqa: F401
    except ImportError:
        sys.path.insert(0, str(Path(build).resolve() / "python"))
        for m in [m for m in sys.modules if m == "hl7core" or m.startswith("hl7core.")]:
            del sys.modules[m]
    import hl7core
    import hl7core_testing
    return hl7core, hl7core_testing


def bucket(delta_ns):
    for i, e in enumerate(_EDGES):
        if delta_ns < e:
            return i
    return len(_EDGES)


def _hist():
    return {"buckets": dict.fromkeys(BUCKETS, 0), "negative": 0, "null_time": 0}


def _add(h, delta_ns):
    if delta_ns < 0:
        h["negative"] += 1
    else:
        h["buckets"][BUCKETS[bucket(delta_ns)]] += 1


def corpus_files(paths, pattern="*"):
    out = []
    for p in map(Path, paths):
        if p.is_dir():
            out += sorted(f for f in p.rglob("*") if f.is_file() and fnmatch.fnmatch(f.name, pattern))
        else:
            out.append(p)
    return out


def load_site(hc, path, zone=None):
    """The site profile (compiled JSON); --zone replaces its zone (and drops a fixed offset)."""
    with open(path, encoding="utf-8") as f:
        d = json.load(f)
    if zone:
        tz = d.setdefault("tz", {})
        tz.pop("fixed_offset_minutes", None)
        tz["zone"] = zone
    return hc.load_site(d)


class Counter:
    """Accumulates the counts; holds IDs only in memory, never in its result."""

    def __init__(self, hc, site):
        self.hc, self.site = hc, site
        self.adt_kinds = {k.name for k in site.kinds() if k.family == "adt"}
        self.messages = self.adt_messages = 0
        self.rejects = {}
        self.t_min = self.t_max = None
        self.a13 = {"total": 0, "no_earlier_a03": 0, "no_visit_id": 0, "delay": _hist()}
        self.last_a03 = {}                       # visit ID -> MSH-7 ns of its latest A03
        self.merge_days = {e: {} for e in MERGE_EVENTS}   # event -> {MSH-7 ns: count}, days formatted at the end
        self.merges = []                          # [merge MSH-7 ns or None, ordinal, last mention ns or None, named again]
        self.merge_no_prior = 0
        self.watch = {}                           # (namespace, prior ID) -> [merge index]

    def add_group(self, session, msgs, base):
        """msgs: buffers of one file; base: the stream ordinal of msgs[0]."""
        o = session.add_list(msgs, base=base)
        self.messages += len(msgs)
        for k, e in zip(o.kinds, o.errors):
            if e:
                self.rejects[e] = self.rejects.get(e, 0) + 1
            elif k in self.adt_kinds:
                self.adt_messages += 1
        self._rows(session.take().adt_events, msgs, base)

    def _rows(self, a, msgs, base):
        n = a.rows
        if not n:
            return
        t = a.column("msg_time_ns")
        ok = t != _NULL
        if ok.any():
            lo, hi = int(t[ok].min()), int(t[ok].max())
            self.t_min = lo if self.t_min is None else min(self.t_min, lo)
            self.t_max = hi if self.t_max is None else max(self.t_max, hi)
        cols = {c: a.strings(c) for c in ("event_code", "visit_id", "patient_id", "visit_id_pid18", "visit_id_pv119",
                                          "mrg_patient_id", "mrg_account", "mrg_visit")}
        off = a.column("source_offset")
        ev, vis = cols["event_code"], cols["visit_id"]
        for i in range(n):
            ti = int(t[i]) if ok[i] else None
            o = int(off[i])
            self._mentions(i, o, ti, cols)
            e = ev[i]
            if e == "A03":
                if vis[i] and ti is not None:
                    self.last_a03[vis[i]] = ti
            elif e == "A13":
                self._a13(vis[i], ti)
            elif e in self.merge_days:
                self._merge(e, i, o, ti, cols, msgs[o - base])

    def _a13(self, visit, t):
        a = self.a13
        a["total"] += 1
        if not visit:
            a["no_visit_id"] += 1
        elif visit not in self.last_a03:
            a["no_earlier_a03"] += 1
        elif t is None:
            a["delay"]["null_time"] += 1
        else:
            _add(a["delay"], t - self.last_a03[visit])

    def _mentions(self, i, o, t, cols):
        if not self.watch:
            return
        for key in (("P", cols["patient_id"][i]), ("A", cols["visit_id_pid18"][i]), ("V", cols["visit_id_pv119"][i])):
            for m in self.watch.get(key, ()):
                rec = self.merges[m]
                if o > rec[1]:   # a later message than the merge's own
                    rec[2] = t if t is not None else rec[2]
                    rec[3] = True

    def _merge(self, e, i, o, t, cols, raw):
        days = self.merge_days[e]
        days[t] = days.get(t, 0) + 1
        keys = []
        if e in PATIENT_MERGES and cols["mrg_patient_id"][i]:
            keys.append(("P", cols["mrg_patient_id"][i]))
        if e in ACCOUNT_MERGES and cols["mrg_account"][i]:
            keys.append(("A", self._cx1(raw, 3, cols["mrg_account"][i])))
        if e in VISIT_MERGES and cols["mrg_visit"][i]:
            keys.append(("V", self._cx1(raw, 5, cols["mrg_visit"][i])))
        keys = [k for k in keys if k[1]]
        if not keys:
            self.merge_no_prior += 1
            return
        self.merges.append([t, o, None, False])
        for k in keys:
            self.watch.setdefault(k, []).append(len(self.merges) - 1)

    def _cx1(self, raw, field, whole):
        """Component 1 of the MRG field of this row (the MRG whose field equals the row's), via hc.Message."""
        m = self.hc.Message(raw)
        want = whole.encode("utf-8")
        j = m.find_segment("MRG")
        while j >= 0:
            if m.get(j, field) == want:
                c = m.get(j, field, 1, 1)
                return c.decode("utf-8", "replace") if c else None
            j = m.find_segment("MRG", j + 1)
        return None

    def result(self, zone_label):
        days = self._days()
        lag = _hist()
        never = 0
        for t, _, last, named in self.merges:
            if not named:
                never += 1
            elif t is None or last is None:
                lag["null_time"] += 1
            else:
                _add(lag, last - t)
        per_event = {}
        all_days = dict.fromkeys(days, 0)
        for e in MERGE_EVENTS:
            by_day = dict.fromkeys(days, 0)
            for t, c in self.merge_days[e].items():
                d = self._day(t)
                if d in by_day:
                    by_day[d] += c
                    all_days[d] += c
            per_event[e] = _stats(list(by_day.values()), sum(self.merge_days[e].values()))
        null_merges = sum(self.merge_days[e].get(None, 0) for e in MERGE_EVENTS)
        return {
            "totals": {"messages": self.messages, "adt_messages": self.adt_messages,
                       "parse_errors": self.rejects.get("parse", 0), "rejects": dict(sorted(self.rejects.items())),
                       "first_date": days[0].isoformat() if days else None,
                       "last_date": days[-1].isoformat() if days else None, "days": len(days), "zone": zone_label},
            "a03_a13": {"a13_total": self.a13["total"], "a13_no_earlier_a03": self.a13["no_earlier_a03"],
                        "a13_no_visit_id": self.a13["no_visit_id"], "delay": self.a13["delay"]},
            "merges_per_day": {"all": _stats(list(all_days.values()), sum(sum(d.values()) for d in self.merge_days.values())),
                               "by_event": per_event, "null_time": null_merges},
            "prior_id_lag": {"merges": len(self.merges) + self.merge_no_prior, "never_named_again": never,
                             "no_prior_id": self.merge_no_prior, "lag": lag},
        }

    def _day(self, t):
        if t is None:
            return None
        return date.fromisoformat(self.hc.format_time(t, self.site, "iso", "site")[:10])

    def _days(self):
        if self.t_min is None:
            return []
        a, b = self._day(self.t_min), self._day(self.t_max)
        return [a + timedelta(days=k) for k in range((b - a).days + 1)]


def _stats(per_day, total):
    if not per_day:
        return {"min": 0, "median": 0, "p95": 0, "max": 0, "total": total}
    s = sorted(per_day)
    med = statistics.median(s)
    return {"min": s[0], "median": int(med) if med == int(med) else med, "p95": s[max(0, math.ceil(0.95 * len(s)) - 1)],
            "max": s[-1], "total": total}


def run(paths, site_path, zone=None, pattern="*", build=ROOT / "build"):
    hc, ht = _import_hl7core(build)
    site = load_site(hc, site_path, zone)
    warnings.simplefilter("ignore", hc.Hl7CoreWarning)   # per-call problem counts; the report has its own
    session = hc.Session(site, visit_to_bed=False)
    c = Counter(hc, site)
    base = 0
    for f in corpus_files(paths, pattern):
        if os.path.getsize(f) == 0:
            continue
        session.reset_stream()   # a new file: a new DST fold stream
        with open(f, "rb") as fh, mmap.mmap(fh.fileno(), 0, access=mmap.ACCESS_READ) as mm:
            data = memoryview(mm)
            try:
                off, ln, _ = ht.split_buffer(data, "auto")
                off, ln = off.tolist(), ln.tolist()
                for g in range(0, len(off), GROUP):
                    msgs = [data[o:o + n] for o, n in zip(off[g:g + GROUP], ln[g:g + GROUP])]
                    c.add_group(session, msgs, base)
                    base += len(msgs)
                    for m in msgs:
                        m.release()
                    del msgs
            finally:
                data.release()
    return c.result(site.zone)


def _hist_lines(h):
    rows = [(k, v) for k, v in h["buckets"].items()]
    rows += [("negative (MSH-7 out of order)", h["negative"]), ("null MSH-7", h["null_time"])]
    return [f"  {k:<32}{v:>12}" for k, v in rows]


def render(r):
    t, a, m, p = r["totals"], r["a03_a13"], r["merges_per_day"], r["prior_id_lag"]
    out = ["ADT feed counts (ISS-558; counts only)", "", "Totals"]
    out += [f"  {k:<32}{v:>12}" for k, v in (("messages read", t["messages"]), ("ADT messages", t["adt_messages"]),
                                              ("parse errors", t["parse_errors"]))]
    out += [f"  {'reject: ' + k:<32}{v:>12}" for k, v in t["rejects"].items() if k != "parse"]
    out += [f"  {'first MSH-7 date (ADT)':<32}{t['first_date'] or '-':>12}", f"  {'last MSH-7 date (ADT)':<32}{t['last_date'] or '-':>12}",
            f"  {'days covered':<32}{t['days']:>12}", f"  {'zone':<32}{t['zone']:>12}", "", "A03 -> A13 delay per visit (MSH-7)"]
    out += _hist_lines(a["delay"])
    out += [f"  {k:<32}{v:>12}" for k, v in (("A13 with no earlier A03", a["a13_no_earlier_a03"]),
                                              ("A13 with no visit ID", a["a13_no_visit_id"]), ("A13 total", a["a13_total"]))]
    out += ["", "Merges per MSH-7 day (site zone)", f"  {'event':<8}{'min':>8}{'median':>8}{'p95':>8}{'max':>8}{'total':>10}"]
    for e, s in [*m["by_event"].items(), ("all", m["all"])]:
        out.append(f"  {e:<8}{s['min']:>8}{s['median']:>8}{s['p95']:>8}{s['max']:>8}{s['total']:>10}")
    out += [f"  {'merges with a null MSH-7':<32}{m['null_time']:>12}", "", "Prior-ID lag after a merge (to the last later message naming it)"]
    out += _hist_lines(p["lag"])
    out += [f"  {k:<32}{v:>12}" for k, v in (("prior ID never named again", p["never_named_again"]),
                                              ("merge with no prior ID", p["no_prior_id"]), ("merges", p["merges"]))]
    return "\n".join(out) + "\n"


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("paths", nargs="+", help="corpus files or directories (one ordered feed)")
    ap.add_argument("--site", required=True, help="the site profile (compiled JSON, e.g. profiles/sites/emory.profile.json)")
    ap.add_argument("--zone", help="IANA zone that replaces the site's (MSH-7 resolution and calendar days)")
    ap.add_argument("--glob", default="*", help="file name pattern inside directories (default *)")
    ap.add_argument("--json", action="store_true", help="the same counts as JSON")
    ap.add_argument("--build", default=str(ROOT / "build"), help="build tree with python/hl7core when hl7core does not import")
    a = ap.parse_args(argv)
    r = run(a.paths, a.site, a.zone, a.glob, a.build)
    sys.stdout.write(json.dumps(r, indent=1) + "\n" if a.json else render(r))
    return 0


if __name__ == "__main__":
    sys.exit(main())
