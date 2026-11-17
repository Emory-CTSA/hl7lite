"""The user docs stay true to the hl7core package: every `hc.NAME[.ATTR]` they cite exists (ISS-010).

A line containing "no such call exists" documents a call that was never built and is not checked.
"""
import re
from pathlib import Path

import pytest

hc = pytest.importorskip("hl7core")

ROOT = Path(__file__).resolve().parents[1]
NOTE = ROOT / "docs" / "MIGRATION.md"
DOCS = [NOTE, ROOT / "docs" / "HL7CORE_PY.md"]
NOT_BUILT = "no such call exists"
NAME = re.compile(r"\bhc\.([A-Za-z_][\w.]*[A-Za-z_\d])")


def _cited_names(doc: Path) -> list[str]:
    lines = doc.read_text(encoding="utf-8").splitlines()
    return sorted({n for line in lines if NOT_BUILT not in line for n in NAME.findall(line)})


def _missing(names: list[str]) -> list[str]:
    out = []
    for name in names:
        obj = hc
        for part in name.split("."):
            if not hasattr(obj, part):
                out.append(f"hc.{name}")
                break
            obj = getattr(obj, part)
    return out


# frugal: verifies ISS-010
@pytest.mark.parametrize("doc", DOCS, ids=lambda p: p.name)
def test_every_hl7core_name_in_the_doc_exists(doc):
    names = _cited_names(doc)
    assert names, f"no hc.* names found in {doc.name}"
    missing = _missing(names)
    assert not missing, f"{doc.name} cites names hl7core does not have: {missing}"


# frugal: verifies ISS-010
def test_the_note_call_table_is_not_empty():
    assert len(_cited_names(NOTE)) >= 10, f"too few hc.* names in {NOTE.name}"


# frugal: verifies ISS-010
def test_every_doc_and_tool_the_note_points_to_exists():
    paths = set(re.findall(r"`((?:docs|tools|profiles)/[\w./-]+)`", NOTE.read_text(encoding="utf-8")))
    assert paths, "no docs/ tools/ profiles/ paths found"
    missing = sorted(p for p in paths if not (ROOT / p).exists())
    assert not missing, f"{NOTE.name} points to missing files: {missing}"
