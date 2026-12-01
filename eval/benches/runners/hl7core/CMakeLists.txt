# hl7core benchmark runner (hl7bench/1). Built by the `release` preset (HL7CORE_BUILD_BENCH=ON).
find_package(Threads REQUIRED)
if(CMAKE_BUILD_TYPE STREQUAL "Release")
    set(HL7CORE_RUNNER_FLAGS "-O3 -march=${HL7CORE_MARCH}")
    if(HL7CORE_JCC_ALIGN_FLAG)
        string(APPEND HL7CORE_RUNNER_FLAGS " ${HL7CORE_JCC_ALIGN_FLAG}")   # ISS-571: provenance in the runner's header
    endif()
else()
    set(HL7CORE_RUNNER_FLAGS "${CMAKE_BUILD_TYPE}")
endif()
add_executable(hl7core_runner hl7core_runner.cpp)
target_link_libraries(hl7core_runner PRIVATE hl7core hl7core_c hl7core_io hl7core_split hl7core_source_root Threads::Threads)   # ISS-435: hl7core_c for --c-store; hl7core_source_root: source_root() for the profile dirs
target_compile_definitions(hl7core_runner PRIVATE HL7CORE_RUNNER_FLAGS="${HL7CORE_RUNNER_FLAGS}")
# --number-stats (shape counters of the number decode, counts only) needs this; off by default (no counter code).
option(HL7CORE_RUNNER_NUMBER_STATS "Build hl7core_runner with the number-decode shape counters (HL7CORE_NUMBER_STATS)" OFF)
if(HL7CORE_RUNNER_NUMBER_STATS)
    target_compile_definitions(hl7core_runner PRIVATE HL7CORE_NUMBER_STATS=1)
endif()
