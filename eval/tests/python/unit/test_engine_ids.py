"""Engine ids come from one file (REQ-060): the generated header is current and the ids already stored in table files never move."""
import re, sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(ROOT / "tools" / "codegen"))
import gen_engine_ids as E  # noqa: E402
import gen_routing_tables as G  # noqa: E402

PINNED = ["none", "i16", "i32", "i64", "f32", "f64", "dt", "dec", "u16", "u32", "tod", "code", "cmp"]   # ids stored in the committed .h7fe file: append-only; "u32" (9) built again 2026-11-08 (ISS-212)


def test_header_is_current():  # frugal: verifies REQ-060
    assert (ROOT / "core/generated/hl7/include/hl7core/generated/hl7/engine_ids.hpp").read_text() == E.header(E.engines())


def test_ids_are_append_only():  # frugal: verifies REQ-060
    assert E.engines()[:len(PINNED)] == PINNED


def test_targets_match_policy_and_routing_tables():  # frugal: verifies ISS-227
    import yaml
    names = [t["name"] for t in E.targets()]
    assert names == yaml.safe_load((ROOT / "tools/codegen/data/engine_policy.yaml").read_text())["targets"]
    routing = (ROOT / "core/generated/hl7/include/hl7core/generated/hl7/routing_tables.hpp").read_text()
    m = re.search(r"kPlanRoutingTargets\[\] = \{([^}]*)\}", routing)
    assert [s.strip().strip('"') for s in m.group(1).split(",")] == names   # replaces the static_assert in extract.cpp
    hpp = (ROOT / "core/generated/hl7/include/hl7core/generated/hl7/engine_ids.hpp").read_text()
    assert f"kTargetCount = {len(names)}" in hpp and "enum Tgt" in hpp
    ext = "".join(p.read_text() for p in sorted((ROOT / "core/parse").glob("extract*.[ch]pp")))   # ISS-290: extract.cpp is split
    assert "enum Tgt" not in ext   # no second list


def test_first_generation_type_map_follows_the_policy():  # frugal: verifies ISS-212
    assert G.TYPE_ENGINE["SI"] == "u16" and G.TYPE_ENGINE["NM"] == "f32" and G.COMPONENT["CQ"] == (1, "f32")
    assert G.TYPE_ENGINE["SN"] == "cmp" and G.COMPONENT["SN"] == (1, "cmp")


def test_retired_engine_is_rejected_by_the_policy_check(tmp_path):  # frugal: verifies ISS-212
    """Regression (5d): a plan naming an id with no C++ engine passed the generator and failed only at router load. u32 is built again."""
    import copy, pytest, yaml
    assert G.RETIRED == E.retired() and "u32" not in G.RETIRED
    edir = ROOT / "core/parse/dispatch/engines/include/hl7core/parse/dispatch/engines"
    assert "U32 = IntEngine<std::uint32_t, EngineId::u32" in (edir / "int_engine.hpp").read_text()
    assert re.search(r"EngineList<[^>]*\bU32\b", (edir / "registry.hpp").read_text())
    raw = yaml.safe_load((ROOT / "tools/codegen/data/engine_policy.yaml").read_text())
    assert G.check_policy(copy.deepcopy(raw))["plans"]["nm_u32"]["entries"][0]["engine"] == "u32"
    with pytest.raises(G.PolicyError, match="'u32' is retired"):   # synthetic retired entry
        G.check_policy(copy.deepcopy(raw), retired=["u32"])
    ids = yaml.safe_load((ROOT / "tools/codegen/data/engine_ids.yaml").read_text())
    f = tmp_path / "ids.yaml"
    f.write_text(yaml.safe_dump({**ids, "retired": ["u32"]}))
    assert E.retired(f) == ["u32"]   # the retired set is read from engine_ids.yaml
    for bad in (["none"], ["f16"], ["u32", "u32"]):   # a retired name is an existing id other than none, listed once
        f.write_text(yaml.safe_dump({**ids, "retired": bad}))
        with pytest.raises(AssertionError):
            E.retired(f)


def test_sn_code_tables_generated():  # frugal: verifies ISS-232
    cts = {c["name"]: c for c in E.code_tables()}
    assert [t for _, t in cts["sn_comparator"]["values"]] == ["", "<", "<=", "=", ">=", ">", "<>"]
    assert [t for _, t in cts["sn_separator"]["values"]] == ["", "-", "+", "/", ".", ":"]
    hpp = (ROOT / "core/generated/hl7/include/hl7core/generated/hl7/engine_ids.hpp").read_text()
    assert 'kSnSepText[kSnSepCount] = {"", "-", "+", "/", ".", ":"}' in hpp and "enum class CmpOp" in hpp
    assert "enum class CmpOp" not in (ROOT / "core/parse/dispatch/engines/include/hl7core/parse/dispatch/engines/cmp.hpp").read_text()   # no second list
    capi = (ROOT / "cabi/include/hl7core/cabi/hl7core_c.h").read_text()
    assert all(c["group"] in capi for c in cts.values())


def test_field_generator_and_cpp_agree():  # frugal: verifies REQ-060
    assert G.ENGINES == E.engines()
    hpp = (ROOT / "core/parse/dispatch/engines/include/hl7core/parse/dispatch/engines/engine.hpp").read_text()
    assert not re.search(r"enum class EngineId", hpp) and "generated/hl7/engine_ids.hpp" in hpp   # no second list in the registry
