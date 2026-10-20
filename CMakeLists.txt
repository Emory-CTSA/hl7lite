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
option(HL7CORE_BUILD_PYTHON    "Build the pybind11 module (bindings/python)"            OFF)
option(HL7CORE_BUILD_BENCH     "Build the benchmark runner (bench/runners/hl7core)"    OFF)
option(HL7CORE_ENABLE_ASAN    "Enable AddressSanitizer + UBSan"                       OFF)

# ── Compiler flags (as rapids) ────────────────────────────────────────────────
if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
    set(CMAKE_BUILD_TYPE Debug CACHE STRING "Build type" FORCE)
endif()
add_compile_options(-Wall -Wextra -Wpedantic)
if(CMAKE_BUILD_TYPE STREQUAL "Debug")
    add_compile_options(-g3 -O0)
elseif(CMAKE_BUILD_TYPE STREQUAL "Release")
    # x86-64-v3 is a portable floor; set HL7CORE_MARCH=native for host-only builds.
    if(NOT HL7CORE_MARCH)
        set(HL7CORE_MARCH "x86-64-v3")
    endif()
    add_compile_options(-O3 -march=${HL7CORE_MARCH})
    add_compile_definitions(NDEBUG)
endif()
if(HL7CORE_ENABLE_ASAN)
    # -fno-sanitize-recover=all makes a UBSan finding fail the run.
    add_compile_options(-fsanitize=address,undefined -fno-sanitize-recover=all -fno-omit-frame-pointer)
    add_link_options(-fsanitize=address,undefined -fno-sanitize-recover=all)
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
