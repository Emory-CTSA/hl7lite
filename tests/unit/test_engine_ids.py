"""Engine ids come from one file (REQ-060): the generated header is current and the ids already stored in table files never move."""
import re, sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tools"))
import gen_engine_ids as E  # noqa: E402
import gen_field_engines as G  # noqa: E402

PINNED = ["none", "i16", "i32", "i64", "f32", "f64", "dt", "dec", "u16", "u32", "tod", "code", "cmp"]   # ids stored in the committed .h7fe file: append-only


def test_header_is_current():  # frugal: verifies REQ-060
    assert (ROOT / "core/include/hl7core/generated/engine_ids.hpp").read_text() == E.header(E.engines())


def test_ids_are_append_only():  # frugal: verifies REQ-060
    assert E.engines()[:len(PINNED)] == PINNED


def test_field_generator_and_cpp_agree():  # frugal: verifies REQ-060
    assert G.ENGINES == E.engines()
    hpp = (ROOT / "core/include/hl7core/engine.hpp").read_text()
    assert not re.search(r"enum class EngineId", hpp) and "generated/engine_ids.hpp" in hpp   # no second list in the registry
