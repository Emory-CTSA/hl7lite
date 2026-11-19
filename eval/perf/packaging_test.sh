#!/bin/sh
# Opt-in packaging test (REQ-069, ISS-256): install into a temp prefix, C consumer via find_package(hl7core), wheel clean-install.
# Runs at release, at phase close-out and when a packaging input changes (cmake/*, bindings/python/pyproject.toml,
# bindings/python/CMakeLists.txt, eval/tests/python/packaging/*, install rules). Use through `frugal test --cmd-file eval/perf/packaging_test.cmd`.
cd "$(dirname "$0")/../.." || exit 2
cmake -S . -B build/pkg -DHL7CORE_PKG_TEST=ON -DHL7CORE_BUILD_TESTS=OFF >/dev/null && ctest --test-dir build/pkg -L packaging --output-on-failure
