"""Include layers of core/ and cabi/ (frugal: ISS-402, verifies ISS-402): a file may include its own module or a module of lower rank.

LAYERS is the one layer table (docs/ARCHITECTURE.md points here). Every `#include` line of every .h/.hpp/.cpp under core/ and cabi/
counts, also inside `#if`. A cycle between modules needs an upward or same-rank edge, so a clean scan has none.
"""
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[4]

# (rank, module, path prefixes). The longest prefix of a file's path decides its module; a prefix ending in "/" is a directory.
LAYERS = [
    (0, "generated", ["core/generated/"]),
    (1, "parsers", ["core/parse/parsers/"]),
    (2, "records", ["core/parse/records/"]),
    (3, "engines", ["core/parse/dispatch/engines/"]),
    (4, "dispatch", ["core/parse/dispatch/"]),
    (5, "sites", ["core/parse/sites/"]),
    (6, "extract", ["core/parse/"]),   # the rest of core/parse: extract*, validate, site_types.hpp, batch_report.hpp, parse_batch.hpp
    (7, "session", ["core/parse/session.cpp", "core/parse/include/hl7core/parse/session.hpp"]),
    (8, "cabi", ["cabi/"]),
]
ROOTS = ("core/", "cabi/")
SUFFIXES = (".h", ".hpp", ".cpp")
INCLUDE = re.compile(r'^[ \t]*#[ \t]*include[ \t]*[<"]([^>"]+)[>"]', re.M)
MIN_EDGES = 100   # an empty or truncated scan must not pass


def module_of(path, layers=LAYERS):
    best = None
    for rank, name, prefixes in layers:
        for p in prefixes:
            if path.startswith(p) and (best is None or len(p) > best[0]):
                best = (len(p), rank, name)
    return None if best is None else best[1:]


def check_layers(sources, layers=LAYERS):
    """sources: {repo-relative path: text}. Returns (problems, edge count); a problem is one terse line."""
    spelled = {}   # include spelling (the path after "/include/") -> file
    by_name = {}   # basename -> files
    for p in sources:
        if p.endswith((".h", ".hpp")):
            by_name.setdefault(p.rsplit("/", 1)[-1], []).append(p)
            if "/include/" in p:
                spelled[p.split("/include/", 1)[1]] = p
    problems, edges = [], 0
    for path in sorted(sources):
        mod = module_of(path, layers)
        if mod is None:
            problems.append(f"{path}: in no module (add it to the LAYERS table)")
            continue
        for m in INCLUDE.finditer(sources[path]):
            spelling, line = m.group(1), sources[path].count("\n", 0, m.start()) + 1
            target = spelled.get(spelling)
            if target is None:
                near = str(Path(path).parent / spelling)
                if near in sources:
                    target = near
                elif "/" not in spelling and spelling in by_name:   # a private header found through an include dir
                    if len(by_name[spelling]) > 1:
                        problems.append(f"{path}:{line} \"{spelling}\" matches {len(by_name[spelling])} headers")
                        continue
                    target = by_name[spelling][0]
            if target is None:
                continue   # a system or third-party header
            tmod = module_of(target, layers)
            if tmod is None:
                problems.append(f"{target}: in no module (add it to the LAYERS table)")
                continue
            edges += 1
            if tmod[1] != mod[1] and tmod[0] >= mod[0]:
                problems.append(f"{path}:{line} {mod[1]} -> {tmod[1]}")
    return problems, edges


def scan_tree():
    sources = {}
    for top in ROOTS:
        for f in sorted((ROOT / top).rglob("*")):
            if f.is_file() and f.suffix in SUFFIXES:
                sources[f.relative_to(ROOT).as_posix()] = f.read_text(errors="replace")
    return sources


def test_include_layers():  # frugal: verifies ISS-402
    problems, edges = check_layers(scan_tree())
    assert not problems, "include layer violations:\n" + "\n".join(problems)
    assert edges >= MIN_EDGES, f"only {edges} include edges scanned (an empty scan?)"


def test_checker_flags_an_upward_edge():  # frugal: verifies ISS-402
    lo = "core/parse/parsers/include/hl7core/parse/parsers/a.hpp"
    hi = "core/parse/sites/include/hl7core/parse/sites/b.hpp"
    problems, edges = check_layers({lo: '#pragma once\n#include "hl7core/parse/sites/b.hpp"\n', hi: "#pragma once\n"})
    assert edges == 1 and problems == [f"{lo}:2 parsers -> sites"]
    assert check_layers({lo: "#pragma once\n", hi: '#include "hl7core/parse/parsers/a.hpp"\n'})[0] == []
    assert check_layers({"core/parse/extract.cpp": '#include "hl7core/parse/session.hpp"\n',
                         "core/parse/include/hl7core/parse/session.hpp": ""})[0] != []   # the extractor never includes session.hpp
    assert check_layers({"core/other/x.cpp": ""})[0] == ["core/other/x.cpp: in no module (add it to the LAYERS table)"]
