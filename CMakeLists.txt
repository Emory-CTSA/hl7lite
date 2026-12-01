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
option(HL7CORE_BUILD_PYTHON    "Build the nanobind module (bindings/python)"            OFF)
option(HL7CORE_PY_STABLE_ABI   "Build the Python modules for the stable ABI (abi3, CPython >= 3.12; ISS-390)" ON)
option(HL7CORE_BUILD_MICROBENCH "Build the SIMD micro-benchmarks (eval/benches/micro, target hl7core_simd_bench)" OFF)
option(HL7CORE_BUILD_BENCH     "Build the benchmark runner (eval/benches/runners/hl7core)"    OFF)
option(HL7CORE_BUILD_STORE     "Build hl7store, the ADT store adapters (tools/store: DuckDB, SQLite; REQ-084)" OFF)
option(HL7CORE_PKG_TEST      "Register the clean-install packaging ctest (label: packaging; slow; ON in the dev preset, skips itself unless selected)" OFF)
option(HL7CORE_ENABLE_ASAN    "Enable AddressSanitizer + UBSan"                       OFF)
option(HL7CORE_WERROR        "Make compiler warnings fatal (ISS-110; ON in the test-avx2 preset)" OFF)
option(HL7CORE_ENABLE_TSAN    "Enable ThreadSanitizer (testing only; excludes ASan)"   OFF)

# ── Compiler flags (as rapids) ────────────────────────────────────────────────
if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
    set(CMAKE_BUILD_TYPE Debug CACHE STRING "Build type" FORCE)
endif()
# frugal: ISS-331  ccache as the compiler launcher when it is on PATH (-DHL7CORE_CCACHE=OFF: none). Base dir = this source root
# and the source/build roots mapped out of the objects, so a gate base tree (build/cmp/SHA/src) hits the main tree's cache for
# unchanged files. Each compile uses ccache only while its cache dir is writable (a sandboxed agent may not write it), else
# the compiler directly: a tree configured outside a sandbox still builds inside one.
find_program(HL7CORE_CCACHE ccache)
if(HL7CORE_CCACHE AND NOT CMAKE_CXX_COMPILER_LAUNCHER)
    # owner 2026-11-16: the cache lives in the project (writable inside the sandbox); a gate base tree passes the main tree's dir
    set(HL7CORE_CCACHE_DIR "${PROJECT_SOURCE_DIR}/.ccache" CACHE PATH "ccache cache directory")
    set(_ccache_dir "${HL7CORE_CCACHE_DIR}")
    foreach(lang C CXX)
        set(CMAKE_${lang}_COMPILER_LAUNCHER ${CMAKE_COMMAND} -E env CCACHE_DIR=${_ccache_dir}
            CCACHE_BASEDIR=${PROJECT_SOURCE_DIR} CCACHE_NOHASHDIR=true
            sh -c "mkdir -p '${_ccache_dir}' 2>/dev/null && [ -w '${_ccache_dir}' ] && exec \"$0\" \"$@\" || exec \"$@\""
            ${HL7CORE_CCACHE})
    endforeach()
    add_compile_options(-ffile-prefix-map=${PROJECT_SOURCE_DIR}/= -ffile-prefix-map=${PROJECT_BINARY_DIR}/=)
    include(cmake/CcacheSize.cmake)  # max_size derived from the presets and this tree's objects
    hl7core_ccache_size(${HL7CORE_CCACHE} ${_ccache_dir})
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
include(cmake/JccAlign.cmake)  # ISS-571: HL7CORE_JCC_ALIGN (default ON on x86-64 GNU/Clang) pads branches off 32-byte boundaries
# frugal: ISS-329  Debug (dev and sanitizer trees) is -O1 -g with asserts: ctest and ASan/TSan run several times faster than at
# -O0; the debug-o0 preset (HL7CORE_DEBUG_OPT=0) keeps a plain -O0 tree for stepping in a debugger.
set(HL7CORE_DEBUG_OPT "1" CACHE STRING "Debug -O level: 1 (dev loop, sanitizers) or 0 (debugger, debug-o0 preset)")
if(CMAKE_BUILD_TYPE STREQUAL "Debug")
    add_compile_options(-g -O${HL7CORE_DEBUG_OPT})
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
if(HL7CORE_BUILD_STORE)   # frugal: REQ-084  optional; each adapter only where its library is found (tools/store/CMakeLists.txt)
    add_subdirectory(tools/store)
endif()
if(HL7CORE_BUILD_BENCH)
    add_subdirectory(eval/benches/runners/hl7core)
    add_subdirectory(eval/stats)
endif()
if(HL7CORE_BUILD_PYTHON)
    add_subdirectory(bindings/python)
endif()

# Clean-install test (REQ-069): opt-in, run with `ctest -L packaging` (see docs/TESTING.md).
if(HL7CORE_PKG_TEST)
    enable_testing()
    find_package(Python3 REQUIRED COMPONENTS Interpreter)
    add_test(NAME packaging_clean_install
             COMMAND ${Python3_EXECUTABLE} ${PROJECT_SOURCE_DIR}/eval/tests/python/packaging/clean_install_test.py)
    # Exit 77 = skipped: the script runs only when ctest is told to (-L/-R naming packaging, or HL7CORE_PKG_RUN=1), so a
    # plain `ctest` or an unfiltered `frugal test` never pays for it.
    set_tests_properties(packaging_clean_install PROPERTIES LABELS "unit;integration;packaging;slow" TIMEOUT 900 SKIP_RETURN_CODE 77
                         ENVIRONMENT "HL7CORE_PKG_OFFLINE=1")  # no package index: host numpy via .pth (sandbox-safe)
endif()
