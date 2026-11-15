cmake_minimum_required(VERSION 3.25)
# Quiet configure by default (as rapids): only warnings/errors. --log-level=STATUS shows more.
if(NOT DEFINED CMAKE_MESSAGE_LOG_LEVEL)
    set(CMAKE_MESSAGE_LOG_LEVEL NOTICE)
endif()
project(hl7core VERSION 0.1.0 LANGUAGES C CXX)

set(CMAKE_C_STANDARD 11)
set(CMAKE_C_STANDARD_REQUIRED ON)
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)

# ── Build options ─────────────────────────────────────────────────────────────
option(HL7CORE_BUILD_TESTS     "Build tests (needs Catch2 3)"                         ON)
option(HL7CORE_BUILD_SCHEMAGEN "Build the schema generator (needs yaml-cpp)"           OFF)
option(HL7CORE_BUILD_PROFILE_TOOL "Build hl7core-profile, the profile and coding-table compiler (needs yaml-cpp)" OFF)
option(HL7CORE_BUILD_PYTHON    "Build the pybind11 module (bindings/python)"            OFF)
option(HL7CORE_BUILD_MICROBENCH "Build the SIMD micro-benchmarks (core/bench, target hl7core_simd_bench)" OFF)
option(HL7CORE_BUILD_BENCH     "Build the benchmark runner (bench/runners/hl7core)"    OFF)
option(HL7CORE_PKG_TEST      "Register the clean-install packaging ctest (label: packaging; slow; ON in the dev preset, skips itself unless selected)" OFF)
option(HL7CORE_ENABLE_ASAN    "Enable AddressSanitizer + UBSan"                       OFF)
option(HL7CORE_WERROR        "Make compiler warnings fatal (ISS-110; ON in the test-avx2 preset)" OFF)
option(HL7CORE_ENABLE_TSAN    "Enable ThreadSanitizer (testing only; excludes ASan)"   OFF)

# ── Compiler flags (as rapids) ────────────────────────────────────────────────
if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
    set(CMAKE_BUILD_TYPE Debug CACHE STRING "Build type" FORCE)
endif()
add_compile_options(-Wall -Wextra -Wpedantic)
if(HL7CORE_WERROR)
    add_compile_options(-Werror)  # ISS-110
endif()
# frugal: ISS-291
# -march applies to every build type, so Debug runs the production tier. x86-64-v3 is a portable floor (AVX2 needed);
# set HL7CORE_MARCH=x86-64 (SSE2) or native on a CPU without AVX2.
if(NOT HL7CORE_MARCH)
    set(HL7CORE_MARCH "x86-64-v3")
endif()
add_compile_options(-march=${HL7CORE_MARCH})
if(CMAKE_BUILD_TYPE STREQUAL "Debug")
    add_compile_options(-g3 -O0)
elseif(CMAKE_BUILD_TYPE STREQUAL "Release")
    add_compile_options(-O3)
    add_compile_definitions(NDEBUG)
endif()
if(HL7CORE_ENABLE_ASAN)
    # -fno-sanitize-recover=all makes a UBSan finding fail the run.
    add_compile_options(-fsanitize=address,undefined -fno-sanitize-recover=all -fno-omit-frame-pointer)
    add_link_options(-fsanitize=address,undefined -fno-sanitize-recover=all)
endif()
if(HL7CORE_ENABLE_TSAN)
    if(HL7CORE_ENABLE_ASAN)
        message(FATAL_ERROR "HL7CORE_ENABLE_TSAN and HL7CORE_ENABLE_ASAN are separate builds")
    endif()
    add_compile_options(-fsanitize=thread -fno-omit-frame-pointer)
    add_link_options(-fsanitize=thread)
endif()

if(HL7CORE_BUILD_TESTS)
    enable_testing()
endif()

add_subdirectory(core)
if(HL7CORE_BUILD_BENCH)
    add_subdirectory(bench/runners/hl7core)
endif()
if(HL7CORE_BUILD_PYTHON)
    add_subdirectory(bindings/python)
endif()

# Clean-install test (REQ-069): opt-in, run with `ctest -L packaging` (see docs/TESTING.md).
if(HL7CORE_PKG_TEST)
    enable_testing()
    find_package(Python3 REQUIRED COMPONENTS Interpreter)
    add_test(NAME packaging_clean_install
             COMMAND ${Python3_EXECUTABLE} ${PROJECT_SOURCE_DIR}/tests/packaging/clean_install_test.py)
    # Exit 77 = skipped: the script runs only when ctest is told to (-L/-R naming packaging, or HL7CORE_PKG_RUN=1), so a
    # plain `ctest` or an unfiltered `frugal test` never pays for it.
    set_tests_properties(packaging_clean_install PROPERTIES LABELS "unit;integration;packaging;slow" TIMEOUT 900 SKIP_RETURN_CODE 77
                         ENVIRONMENT "HL7CORE_PKG_OFFLINE=1")  # no package index: host numpy via .pth (sandbox-safe)
endif()
