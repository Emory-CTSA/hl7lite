"""Store wheel round trip (REQ-084, DES-059, ISS-561): clean_install_test.py runs this with `python -I` in a fresh venv that has
`hl7core[store]` installed (the plain hl7core wheel plus the hl7core-store wheel of tools/build_store_wheel.sh), with no libduckdb on
the loader path. argv: the site profile JSON, a work directory. For DuckDB and SQLite: a writer Session feeds a synthetic ADT stream
(admission, update, merge, move) into a store, checkpoints, closes it; a new Session on the reopened file loads the checkpoint at
the same position. libduckdb and libsqlite3 must be the copies the store wheel bundles (hl7core_store.libs). One line out; exit 0
on pass."""
# frugal: verifies REQ-084
# frugal: verifies ISS-561
import sys
from pathlib import Path

import hl7core as hc
from hl7core import store


def adt(ev, pid, bed, visit, m, mrg=""):
    ts = f"2024010210{m:02d}"
    s = [f"MSH|^~\\&|APP|FAC|R|R|{ts}00-0500||ADT^{ev}|C{m}{pid}|P|2.6", f"EVN|{ev}|{ts}00-0500",
         f"PID|1||{pid}^^^^MR||DOE^JANE||19800101|F"]
    if mrg:
        s.append(f"MRG|{mrg}")
    if bed or visit:
        s.append(f"PV1|1|I|{bed}" + "|" * 16 + visit)
    return "\r".join(s)


MSGS = [adt("A01", "P1", "EUH-4TN-T401", "V1", 0), adt("A08", "P1", "EUH-4TN-T401", "V1", 1),
        adt("A01", "P2", "EUH-4TN-T402", "V2", 2), adt("A40", "P1", "", "", 3, "X1^^^^MR"),
        adt("A02", "P2", "EUH-5TS-T501", "V2", 4)]


def round_trip(site, Store, path):
    with Store(path) as st:
        s = hc.Session(site)
        s.attach_adt_store(st, "feed", writer=True)
        out = s.add_list(MSGS)
        assert all(e is None for e in out.errors), out.errors
        s.adt_checkpoint()
        pos = s.adt_position
        assert pos.committed and pos.source_offset == len(MSGS) - 1, pos
        s.attach_adt_store(None)
    assert st.closed
    with Store(path) as st2:
        t = hc.Session(site)
        t.attach_adt_store(st2, "feed")
        assert t.adt_load() is True
        assert t.adt_position == pos, (t.adt_position, pos)
        t.attach_adt_store(None)


def mapped(name):
    """the file paths of the mapped libraries whose name starts with `name`"""
    return {ln.split(None, 5)[5] for ln in Path("/proc/self/maps").read_text().splitlines()
            if len(ln.split(None, 5)) == 6 and Path(ln.split(None, 5)[5]).name.startswith(name)}


def main():
    site, work = hc.load_site(Path(sys.argv[1])), Path(sys.argv[2])
    assert store.HAS_DUCKDB and store.HAS_SQLITE, (store.HAS_DUCKDB, store.HAS_SQLITE)
    round_trip(site, store.DuckDBStore, work / "rt.duckdb")
    round_trip(site, store.SQLiteStore, work / "rt.sqlite")
    for lib in ("libduckdb", "libsqlite3"):
        paths = mapped(lib)
        assert paths and all("hl7core_store.libs" in p for p in paths), (lib, paths)
    print(f"store: duckdb + sqlite round trip ok; libduckdb from {Path(next(iter(mapped('libduckdb')))).parent.name}")


if __name__ == "__main__":
    main()
