"""The test-impact policy (.frugal/impact.json, REQ-074, DES-048): valid for frugal's own validator, scenarios classify as `all`, and a
contestant's runner source selects only that contestant's component. frugal: verifies REQ-074, verifies ISS-253, verifies ISS-254
"""
import json
from pathlib import Path

import pytest

select = pytest.importorskip("frugal.testing.select")

ROOT = Path(__file__).resolve().parent.parent
CFG = json.loads((ROOT / ".frugal" / "impact.json").read_text())
LOOKUPS = select.build_lookups(CFG, ROOT)

SCENARIOS = [
    "tools/data/engine_ids.yaml", "tools/data/engine_policy.yaml", "schema/numeric_sample.yaml", "schema/generated/records.hpp",
    "core/include/hl7core/hl7core_c.h", "bench/profiles/extract4.profile.json", "CMakeLists.txt", "pyproject.toml", "bindings/python/pyproject.toml", "conftest.py", "tests/conftest.py",
    "hl7core_pybuild.py", "environment.yml",
]
# Multi-component data (one path -> one component in the policy today, so they keep `all`; see the plan notes).
SHARED_DATA = ["tests/fixtures/adt.hl7", "tests/fixtures/conformance/01_vitals_nm.hl7", "tests/fixtures/profile/time.json",
               "core/tests/fixtures/profile/base.yaml", "profiles/site/emory.profile.json", "profiles/vendor/default.yaml",
               "profiles/coding/hl7_value_coding.csv", "profiles/field_engines/field_engines.v2.h7fe", "bench/data/synth/adt.hl7"]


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
    ("tests/fixtures/golden/adt.json", "hl7lite-legacy"),      # read by tests/hl7lite/test_golden.py only
    ("core/tests/fixtures/perf/adt.hl7", "core"),              # perf_hash_test only
    ("profiles/base.yaml", "profile"),                         # profile_tool_test only
    ("core/CMakeLists.txt", "core"), ("core/tests/CMakeLists.txt", "core"), ("core/testing/CMakeLists.txt", "core"),
    ("core/bench_c/CMakeLists.txt", "scan"), ("core/tools/profile/CMakeLists.txt", "profile"),
    ("core/tools/schemagen/CMakeLists.txt", "schemagen"), ("bench/runners/hl7core/CMakeLists.txt", "bench-hl7core"),
    ("bindings/python/CMakeLists.txt", "pybind"),
])
def test_data_and_cmake_with_one_consumer_component_select_that_component(path, comp):
    assert select.classify(path, CFG["class_rules"]) == "select"
    assert select.decide(CFG, [path], {"affected": []}, lookups=LOOKUPS)["components"] == [comp]


@pytest.mark.parametrize("path", ["bench/glue/CMakeLists.txt", "tests/packaging/CMakeLists.txt"])
def test_glue_and_packaging_cmake_select_nothing(path):
    assert select.classify(path, CFG["class_rules"]) == "none"


@pytest.mark.parametrize("path,comp", [
    ("core/include/hl7core/text.hpp", "core"),            # ISS-254: was `none`
    ("core/tests/simd_parity_test.cpp", "core"),
    ("core/src/c_api.cpp", "cabi"),
    ("core/bench_c/src/scan.cpp", "scan"),
    ("bindings/python/hl7core/session.py", "pybind"),
    ("tests/hl7core_py/compat.py", "pybind"),             # owner A3
    ("bench/run_bench.py", "bench-harness"),
    ("tests/bench_support.py", "bench-harness"),
])
def test_source_belongs_to_its_module_and_is_not_none(path, comp):
    assert select.classify(path, CFG["class_rules"]) == "select"
    assert select.component_of(path, LOOKUPS) == comp


@pytest.mark.parametrize("path,comp", [
    ("bench/runners/java/Runner.java", "bench-ext-java"),
    ("bench/runners/rust/src/main.rs", "bench-ext-rust"),
    ("bench/runners/go/main.go", "bench-ext-go"),
    ("bench/runners/cpp/split_baseline.cpp", "bench-ext-cppsplit"),
    ("bench/runners/hl7core/hl7core_runner.cpp", "bench-hl7core"),
])
def test_an_ext_runner_edit_names_only_its_own_component(path, comp):
    """With no cross-language edge in the closure (frugal F2 is not in yet), the edit reaches exactly its component and no Python suite."""
    res = select.decide(CFG, [path], {"affected": []}, lookups=LOOKUPS)
    assert res["mode"] == "narrow" and res["components"] == [comp]
    assert res["python"] is False


def test_each_contestant_test_file_is_owned_by_one_component():
    owners = select.test_component(CFG, ROOT)
    for f, comp in (("tests/test_bench_runner_hl7core.py", "bench-hl7core"), ("tests/test_bench_hl7core_py.py", "bench-hl7core-py"),
                    ("tests/test_bench_ext_python.py", "bench-ext-python"), ("tests/test_bench_ext_java.py", "bench-ext-java"),
                    ("tests/test_bench_ext_rust.py", "bench-ext-rust"), ("tests/test_bench_ext_go.py", "bench-ext-go"),
                    ("tests/test_bench_ext_cppsplit.py", "bench-ext-cppsplit")):
        assert owners[f] == comp
