#!/bin/sh
# Fail-fast pre-check: the cheap checks that otherwise fail only after a full run (policy classification, generated files, ABI snapshot).
# Run before `frugal test --changed`: `frugal test --cmd-file eval/perf/precheck.cmd`.
set -e
.venv/bin/python -m pytest -q -x \
    eval/tests/python/test_impact_policy.py::test_policy_is_valid_and_every_tracked_path_is_classified \
    eval/tests/python/unit/test_engine_ids.py::test_header_is_current \
    eval/tests/python/unit/test_engine_parity.py::test_doc_is_current \
    eval/tests/python/unit/test_engine_policy.py::test_live_tables_are_current_and_cover_the_listed_cases
ctest --test-dir build -R '^abi_surface(_shared)?$' --output-on-failure -Q
