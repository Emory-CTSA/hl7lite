"""Engine ids come from one file (REQ-060): the generated header is current and the ids already stored in table files never move."""
import re, sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tools"))
import gen_engine_ids as E  # noqa: E402
import gen_field_engines as G  # noqa: E402

PINNED = ["none", "i16", "i32", "i64", "f32", "f64", "dt", "dec", "u16", "u32", "tod", "code", "cmp"]   # ids stored in the committed .h7fe file: append-only; "u32" (9) is retired, no engine, id reserved (ISS-212)


def test_header_is_current():  # frugal: verifies REQ-060
    assert (ROOT / "core/include/hl7core/generated/engine_ids.hpp").read_text() == E.header(E.engines())


def test_ids_are_append_only():  # frugal: verifies REQ-060
    assert E.engines()[:len(PINNED)] == PINNED


def test_targets_match_policy_and_routing_tables():  # frugal: verifies ISS-227
    import yaml
    names = [t["name"] for t in E.targets()]
    assert names == yaml.safe_load((ROOT / "tools/data/engine_policy.yaml").read_text())["targets"]
    routing = (ROOT / "core/include/hl7core/generated/routing_tables.hpp").read_text()
    m = re.search(r"kRoutingTargets\[\] = \{([^}]*)\}", routing)
    assert [s.strip().strip('"') for s in m.group(1).split(",")] == names   # replaces the static_assert in extract.cpp
    hpp = (ROOT / "core/include/hl7core/generated/engine_ids.hpp").read_text()
    assert f"kTargetCount = {len(names)}" in hpp and "enum Tgt" in hpp
    ext = (ROOT / "core/src/extract.cpp").read_text()
    assert "enum Tgt" not in ext   # no second list


def test_first_generation_type_map_follows_the_policy():  # frugal: verifies ISS-212
    assert G.TYPE_ENGINE["SI"] == "u16" and G.TYPE_ENGINE["NM"] == "f32" and G.COMPONENT["CQ"] == (1, "f32")
    assert G.TYPE_ENGINE["SN"] == "cmp" and G.COMPONENT["SN"] == (1, "cmp")


def test_sn_code_tables_generated():  # frugal: verifies ISS-232
    cts = {c["name"]: c for c in E.code_tables()}
    assert [t for _, t in cts["sn_comparator"]["values"]] == ["", "<", "<=", "=", ">=", ">", "<>"]
    assert [t for _, t in cts["sn_separator"]["values"]] == ["", "-", "+", "/", ".", ":"]
    hpp = (ROOT / "core/include/hl7core/generated/engine_ids.hpp").read_text()
    assert 'kSnSepText[kSnSepCount] = {"", "-", "+", "/", ".", ":"}' in hpp and "enum class CmpOp" in hpp
    assert "enum class CmpOp" not in (ROOT / "core/include/hl7core/cmp.hpp").read_text()   # no second list
    capi = (ROOT / "core/include/hl7core/hl7core_c.h").read_text()
    assert all(c["group"] in capi for c in cts.values())


def test_field_generator_and_cpp_agree():  # frugal: verifies REQ-060
    assert G.ENGINES == E.engines()
    hpp = (ROOT / "core/include/hl7core/engine.hpp").read_text()
    assert not re.search(r"enum class EngineId", hpp) and "generated/engine_ids.hpp" in hpp   # no second list in the registry
