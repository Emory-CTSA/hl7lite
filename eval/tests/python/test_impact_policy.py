"""The test-impact policy (.frugal/impact.json, REQ-074, DES-048): valid for frugal's own validator, scenarios classify as `all`, and a
contestant's runner source selects only that contestant's component. frugal: verifies REQ-074, verifies ISS-253, verifies ISS-254
"""
import json
from pathlib import Path

import pytest

select = pytest.importorskip("frugal.testing.select")

ROOT = Path(__file__).resolve().parents[3]
CFG = json.loads((ROOT / ".frugal" / "impact.json").read_text())
LOOKUPS = select.build_lookups(CFG, ROOT)

SCENARIOS = [
    "tools/codegen/data/engine_ids.yaml", "tools/codegen/data/engine_policy.yaml", "profiles/records/numeric_sample.yaml", "core/generated/records/include/hl7core/generated/records/records.hpp",
    "eval/benches/profiles/extract4.profile.json", "CMakeLists.txt", "pyproject.toml", "conftest.py", "eval/tests/python/conftest.py",
    "requirements.txt",
    # one component each is too narrow until frugal ISS-288 (multi-component mapping): other consumers exist
    "eval/tests/support/CMakeLists.txt", "tools/codegen/profile/CMakeLists.txt",
]
# Multi-component data (one path -> one component in the policy today, so they keep `all`; see the plan notes).
SHARED_DATA = ["eval/tests/fixtures/adt.hl7", "eval/tests/fixtures/conformance/01_vitals_nm.hl7", "eval/tests/fixtures/profile/time.json",
               "eval/tests/core/fixtures/profile/base.yaml", "profiles/sites/emory.profile.json", "profiles/vendors/default.yaml",
               "profiles/coding/hl7_value_coding.csv", "core/generated/hl7/field_engines.v2.h7fe", "eval/benches/data/synth/adt.hl7"]


def test_policy_is_valid_and_every_tracked_path_is_classified():
    assert select.validate_policy(CFG, ROOT) == []


@pytest.mark.parametrize("path", SCENARIOS)
def test_scenario_paths_run_everything(path):
    assert select.classify(path, CFG["class_rules"]) == "all"
    res = select.decide(CFG, [path], {"affected": []}, lookups=LOOKUPS)
    assert res["mode"] == "full"


@pytest.mark.parametrize("path", SHARED_DATA)
def test_shared_data_with_several_consumer_components_runs_everything(path):
    assert select.classify(path, CFG["class_rules"]) == "all"


@pytest.mark.parametrize("path,comp", [
    ("eval/tests/fixtures/golden/adt.json", "hl7lite-legacy"),      # read by eval/tests/python/hl7lite/test_golden.py only
    ("eval/tests/core/fixtures/perf/adt.hl7", "core"),              # perf_hash_test only
    ("profiles/base.yaml", "profile"),                         # profile_tool_test only
    ("core/CMakeLists.txt", "core"),
    ("tools/codegen/schemagen/CMakeLists.txt", "schemagen"), ("eval/benches/runners/hl7core/CMakeLists.txt", "bench-hl7core"),
    ("bindings/python/CMakeLists.txt", "pybind"),
    ("eval/tests/core/CMakeLists.txt", "core"), ("cabi/CMakeLists.txt", "cabi"),   # per-component build files feed their component only (dev-loop speed)
    ("eval/benches/c/CMakeLists.txt", "scan"), ("hl7core_pybuild.py", "pybind"),
])
def test_data_and_cmake_with_one_consumer_component_select_that_component(path, comp):
    assert select.classify(path, CFG["class_rules"]) == "select"
    assert select.decide(CFG, [path], {"affected": []}, lookups=LOOKUPS)["components"] == [comp]


def test_glue_cmake_selects_nothing():
    assert select.classify("eval/benches/glue/CMakeLists.txt", CFG["class_rules"]) == "none"


@pytest.mark.parametrize("path", ["cmake/hl7core-config.cmake.in", "eval/tests/python/packaging/CMakeLists.txt",
                                  "eval/tests/python/packaging/clean_install_test.py", "eval/tests/python/packaging/consumer.c", "bindings/python/pyproject.toml"])
def test_packaging_inputs_select_only_the_packaging_component(path):
    assert select.classify(path, CFG["class_rules"]) == "select"
    res = select.decide(CFG, [path], {"affected": []}, lookups=LOOKUPS)
    assert res["components"] == ["packaging"]
    assert CFG["component_ctest"]["packaging"] == ["^packaging_clean_install$"]


@pytest.mark.parametrize("path,comp", [
    ("core/parse/parsers/include/hl7core/parse/parsers/text.hpp", "core"),            # ISS-254: was `none`
    ("eval/tests/core/simd_parity_test.cpp", "core"),
    ("cabi/src/c_api.cpp", "cabi"),
    ("eval/benches/c/src/scan.cpp", "scan"),
    ("bindings/python/hl7core/session.py", "pybind"),
    ("eval/tests/python/hl7core_py/compat.py", "pybind"),             # owner A3
    ("eval/benches/run_bench.py", "bench-harness"),
    ("eval/benches/tests/bench_support.py", "bench-harness"),
])
def test_source_belongs_to_its_module_and_is_not_none(path, comp):
    assert select.classify(path, CFG["class_rules"]) == "select"
    assert select.component_of(path, LOOKUPS) == comp


@pytest.mark.parametrize("path,comp", [
    ("eval/benches/runners/java/Runner.java", "bench-ext-java"),
    ("eval/benches/runners/rust/src/main.rs", "bench-ext-rust"),
    ("eval/benches/runners/go/main.go", "bench-ext-go"),
    ("eval/benches/runners/cpp/split_baseline.cpp", "bench-ext-cppsplit"),
    ("eval/benches/runners/hl7core/hl7core_runner.cpp", "bench-hl7core"),
])
def test_an_ext_runner_edit_names_only_its_own_component(path, comp):
    """The edit reaches exactly its component and runs only that component's own Python test files (frugal ISS-296)."""
    res = select.decide(CFG, [path], {"affected": []}, lookups=LOOKUPS)
    assert res["mode"] == "narrow" and res["components"] == [comp]
    owned = sorted(f for f, c in select.test_component(CFG, ROOT).items() if c == comp)
    assert owned and res["python_targets"] == owned


def test_each_contestant_test_file_is_owned_by_one_component():
    owners = select.test_component(CFG, ROOT)
    for f, comp in (("eval/benches/tests/test_bench_runner_hl7core.py", "bench-hl7core"), ("eval/benches/tests/test_bench_hl7core_py.py", "bench-hl7core-py"),
                    ("eval/benches/tests/test_bench_ext_python.py", "bench-ext-python"), ("eval/benches/tests/test_bench_ext_java.py", "bench-ext-java"),
                    ("eval/benches/tests/test_bench_ext_rust.py", "bench-ext-rust"), ("eval/benches/tests/test_bench_ext_go.py", "bench-ext-go"),
                    ("eval/benches/tests/test_bench_ext_cppsplit.py", "bench-ext-cppsplit")):
        assert owners[f] == comp


# frugal: verifies ISS-257  the C header is the cabi surface (owner 2026-11-14), not a run-everything scenario
def test_c_header_edit_runs_cabi_and_its_dependents():
    path = "cabi/include/hl7core/cabi/hl7core_c.h"
    assert select.classify(path, CFG["class_rules"]) != "all"
    res = select.decide(CFG, [path], {"affected": []}, lookups=LOOKUPS)
    assert res["mode"] == "narrow"
