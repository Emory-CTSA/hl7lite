# hl7core: C++20 library with no third-party dependencies, plus its plain-C ABI.
# Include roots of the generated headers (step-10 S5): the spelling mirrors the directory, hl7core/generated/{records,hl7}/NAME.
# core/generated/records holds the schemagen output (hl7core_schema.h, records.hpp, schema.json, DDL); core/generated/hl7 the
# generator output of tools/codegen/gen_*.py and the field-engine tables.
set(HL7CORE_GENERATED_DIR ${PROJECT_SOURCE_DIR}/core/generated/records/include)
set(HL7CORE_GENERATED_HL7_DIR ${PROJECT_SOURCE_DIR}/core/generated/hl7/include)

# Modules (step-10 S5): sources by module path; each module has a PUBLIC include root (headers spelled hl7core/<module path>/X) and, where
# its private headers are used from another module, a PRIVATE include dir.
add_library(hl7core parse/parsers/message.cpp parse/parsers/time.cpp
            parse/dispatch/plan_routing.cpp parse/dispatch/field_rules.cpp parse/dispatch/sha256.cpp parse/validate.cpp
            parse/extract.cpp parse/extract_put.cpp parse/extract_decode.cpp parse/extract_prepare.cpp
            parse/extract_site.cpp parse/adt_state.cpp parse/adt_closed.cpp parse/extract_named.cpp parse/session.cpp parse/session_cold.cpp
            parse/plan_extractor_holder.cpp parse/parsers/time_format.cpp
            parse/records/batch.cpp parse/records/batch_runs.cpp parse/records/batch_pool.cpp
            parse/sites/json.cpp parse/sites/site.cpp parse/sites/recipe_compile.cpp parse/sites/recipe.cpp
            parse/sites/value_rules.cpp parse/sites/matcher.cpp)
set(HL7CORE_MODULE_INCLUDE_DIRS parse/include parse/records/include parse/sites/include parse/dispatch/include
    parse/dispatch/engines/include parse/parsers/include)
list(TRANSFORM HL7CORE_MODULE_INCLUDE_DIRS PREPEND ${CMAKE_CURRENT_SOURCE_DIR}/)
target_include_directories(hl7core PUBLIC
    "$<BUILD_INTERFACE:${HL7CORE_MODULE_INCLUDE_DIRS}>"
    $<BUILD_INTERFACE:${HL7CORE_GENERATED_DIR}>
    $<BUILD_INTERFACE:${HL7CORE_GENERATED_HL7_DIR}>
    $<INSTALL_INTERFACE:include>
    PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/parse/records   # batch_pool.hpp (also used by session.cpp)
            ${CMAKE_CURRENT_SOURCE_DIR}/parse/sites)    # text_memo.hpp (also used by extract_site.cpp)
target_compile_features(hl7core PUBLIC cxx_std_20)
option(HL7CORE_FORCE_SCALAR "Disable the SIMD delimiter scan (scalar loop only); the scalar reference stays testable" OFF)
if(HL7CORE_FORCE_SCALAR)
    target_compile_definitions(hl7core PUBLIC HL7CORE_FORCE_SCALAR=1)
endif()

# ISS-410: kLinearMax (CodeEngine) and kJump (tools/io/split.cpp, below) are measured on the build host at configure time; see cmake/Calibrate.cmake
include(${PROJECT_SOURCE_DIR}/cmake/Calibrate.cmake)
hl7core_calibrate()
target_compile_definitions(hl7core PUBLIC HL7CORE_LINEAR_MAX=${HL7CORE_LINEAR_MAX_VALUE})

add_subdirectory(${PROJECT_SOURCE_DIR}/cabi ${CMAKE_CURRENT_BINARY_DIR}/cabi)   # step-10 S4: hl7core_c, hl7core_c_shared

# Catch2 cases as ctest entries, one per TEST_CASE, named PREFIX + the TEST_CASE name with '_' for ' ' (frugal selects by name,
# ISS-371): eval/tests/core/ctest_names.cmake rewrites the discovered names after catch_discover_tests' own POST_BUILD step; the TEST_CASE
# argument is unchanged. Callers include(Catch) first. frugal: implements ISS-248
set(HL7CORE_CTEST_NAMES_SCRIPT ${PROJECT_SOURCE_DIR}/eval/tests/core/ctest_names.cmake)
function(hl7core_catch_tests target prefix)
    catch_discover_tests(${target} TEST_PREFIX "${prefix}" DISCOVERY_MODE POST_BUILD PROPERTIES LABELS unit)
    add_custom_command(TARGET ${target} POST_BUILD
        COMMAND ${CMAKE_COMMAND} -DMODE=rewrite -DDIR=${CMAKE_CURRENT_BINARY_DIR} -DTARGET=${target}
                -P ${HL7CORE_CTEST_NAMES_SCRIPT}
        VERBATIM)
endfunction()

if(HL7CORE_BUILD_TESTS OR HL7CORE_BUILD_BENCH)   # hl7core_testing is tests-only (a wheel/sdist tree needs no eval/tests); the bench runner links hl7core_source_root
    add_subdirectory(${PROJECT_SOURCE_DIR}/eval/tests/support ${CMAKE_CURRENT_BINARY_DIR}/testing)   # ISS-182: fixtures live outside the library (step-10 S1)
endif()
if(HL7CORE_BUILD_TESTS OR HL7CORE_BUILD_BENCH)   # Python alone needs no bench_c: _bench is built only with HL7CORE_BUILD_BENCH (ISS-313)
    add_subdirectory(${PROJECT_SOURCE_DIR}/eval/benches/c ${CMAKE_CURRENT_BINARY_DIR}/bench_c)   # ISS-184: scan hooks live outside hl7core_c
endif()
# step-10 S7: tools/ sources, build outputs stay under build/core/tools/...
if(HL7CORE_BUILD_SCHEMAGEN)
    add_subdirectory(${PROJECT_SOURCE_DIR}/tools/codegen/schemagen ${CMAKE_CURRENT_BINARY_DIR}/tools/schemagen)
endif()
if(HL7CORE_BUILD_PROFILE_TOOL OR HL7CORE_BUILD_TESTS OR HL7CORE_BUILD_BENCH OR HL7CORE_BUILD_MICROBENCH)
    add_subdirectory(${PROJECT_SOURCE_DIR}/tools/io ${CMAKE_CURRENT_BINARY_DIR}/tools/io)   # MappedFile (Q3): tests, benches, the coding reader
elseif(EXISTS ${PROJECT_SOURCE_DIR}/tools/io)   # the bench glue's core tree (build/a-glue) builds hl7core_split on request
    # (--target hl7core hl7core_split); a source package without tools/ (packaging clean install) skips it
    add_subdirectory(${PROJECT_SOURCE_DIR}/tools/io ${CMAKE_CURRENT_BINARY_DIR}/tools/io EXCLUDE_FROM_ALL)
endif()
if(HL7CORE_BUILD_PROFILE_TOOL OR HL7CORE_BUILD_TESTS)
    add_subdirectory(${PROJECT_SOURCE_DIR}/tools/codegen/profile ${CMAKE_CURRENT_BINARY_DIR}/tools/profile)   # ISS-207: the coding compiler and reader lib builds for tests; the yaml tool only with HL7CORE_BUILD_PROFILE_TOOL
endif()
if(HL7CORE_BUILD_MICROBENCH)
    # ISS-379: simd_bench.cpp compiles for 150-200 s and is rebuilt on any kernel-header edit; it leaves the default build and is
    # built on demand (`--target hl7core_simd_bench`, or by the ctest fixture core:simd_bench_build below).
    set(HL7CORE_MICROBENCH_DIR ${PROJECT_SOURCE_DIR}/eval/benches/micro)   # step-10 S2: sources moved out of core/bench; targets stay here
    add_executable(hl7core_simd_bench EXCLUDE_FROM_ALL ${HL7CORE_MICROBENCH_DIR}/simd_bench.cpp)
    target_link_libraries(hl7core_simd_bench PRIVATE hl7core hl7core_io hl7core_split)
    add_executable(hl7core_floats_bench ${HL7CORE_MICROBENCH_DIR}/floats_bench.cpp)
    target_link_libraries(hl7core_floats_bench PRIVATE hl7core)
    add_executable(hl7core_ints_bench ${HL7CORE_MICROBENCH_DIR}/ints_bench.cpp)
    target_link_libraries(hl7core_ints_bench PRIVATE hl7core)
    add_executable(hl7core_time_bench ${HL7CORE_MICROBENCH_DIR}/time_bench.cpp)
    target_link_libraries(hl7core_time_bench PRIVATE hl7core)
    add_executable(hl7core_doubles_bench ${HL7CORE_MICROBENCH_DIR}/doubles_bench.cpp)
    target_link_libraries(hl7core_doubles_bench PRIVATE hl7core)
    add_executable(hl7core_engines_bench ${HL7CORE_MICROBENCH_DIR}/engines_bench.cpp)
    target_link_libraries(hl7core_engines_bench PRIVATE hl7core)
    add_executable(hl7core_plan_routing_bench ${HL7CORE_MICROBENCH_DIR}/plan_routing_bench.cpp)
    target_link_libraries(hl7core_plan_routing_bench PRIVATE hl7core)
    add_executable(hl7core_dispatch_bench ${HL7CORE_MICROBENCH_DIR}/dispatch_bench.cpp)   # ISS-217
    target_link_libraries(hl7core_dispatch_bench PRIVATE hl7core hl7core_split)
    add_executable(hl7core_kernel_bench ${HL7CORE_MICROBENCH_DIR}/kernel_bench.cpp)  # ISS-220: kernel x tier x input record; HL7CORE_MARCH: provenance
    target_link_libraries(hl7core_kernel_bench PRIVATE hl7core hl7core_split)
    target_compile_definitions(hl7core_kernel_bench PRIVATE "HL7CORE_MARCH=\"${HL7CORE_MARCH}\"")
    if(HL7CORE_BUILD_TESTS)   # smoke: the time rows' premise (too-short input is rejected) still holds; dev preset only
        add_test(NAME core:simd_bench_build
                 COMMAND ${CMAKE_COMMAND} --build ${CMAKE_BINARY_DIR} --target hl7core_simd_bench)
        # Labels: `slow` is the frugal ctest slow tag ([tests.slow] ctest; `frugal test --slow exclude` -> ctest -LE slow), so the
        # 114-132 s rebuild stays out of dev runs; `microbench` selects them: `ctest -L microbench`, or frugal's path_ctest rule
        # on eval/benches/micro/simd_bench.cpp (run with --slow include).
        set_tests_properties(core:simd_bench_build PROPERTIES FIXTURES_SETUP simd_bench_built LABELS "slow;microbench")
        add_test(NAME core:simd_bench_time_smoke
                 COMMAND hl7core_simd_bench --filter=time/ --reps=1 --warm-mb=1 --no-cold)
        set_tests_properties(core:simd_bench_time_smoke PROPERTIES FIXTURES_REQUIRED simd_bench_built LABELS "slow;microbench")
        # ISS-220: every tier equals the scalar tier on the kernel_bench inputs (dev preset only, owner 2026-11-17 Q5)
        add_test(NAME core:kernel_bench_check COMMAND hl7core_kernel_bench --check)
    endif()
endif()
if(HL7CORE_BUILD_TESTS)
    add_subdirectory(${PROJECT_SOURCE_DIR}/eval/tests/core ${CMAKE_CURRENT_BINARY_DIR}/tests)   # step-10 S1
endif()

# ── Install / export (REQ-069) ────────────────────────────────────────────────
# frugal: REQ-069
option(HL7CORE_INSTALL "Install hl7core (libraries, headers, CMake package)" ON)
if(HL7CORE_INSTALL)
    include(GNUInstallDirs)
    include(CMakePackageConfigHelpers)
    set_target_properties(hl7core PROPERTIES EXPORT_NAME hl7core VERSION ${PROJECT_VERSION})
    set_target_properties(hl7core_c PROPERTIES EXPORT_NAME hl7core_c VERSION ${PROJECT_VERSION})
    set_target_properties(hl7core_c_shared PROPERTIES EXPORT_NAME hl7core_c_shared)   # ISS-312
    install(TARGETS hl7core hl7core_c hl7core_c_shared EXPORT hl7core-targets
            ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
            LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
            INCLUDES DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
    install(DIRECTORY ${PROJECT_SOURCE_DIR}/cabi/include/hl7core DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
            FILES_MATCHING PATTERN "*.h")   # include/hl7core/cabi/hl7core_c.h (step-10 S4)
    # Generated headers: include/hl7core/generated/records/ (hl7core_schema.h, records.hpp) and generated/hl7/ (the tables).
    install(DIRECTORY ${HL7CORE_GENERATED_DIR}/hl7core ${HL7CORE_GENERATED_HL7_DIR}/hl7core DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
            FILES_MATCHING PATTERN "*.h" PATTERN "*.hpp")
    foreach(_inc IN LISTS HL7CORE_MODULE_INCLUDE_DIRS)   # each module's include/hl7core/<module path>/ merges into include/hl7core
        install(DIRECTORY ${_inc}/hl7core DESTINATION ${CMAKE_INSTALL_INCLUDEDIR} FILES_MATCHING PATTERN "*.h" PATTERN "*.hpp")
    endforeach()
    install(EXPORT hl7core-targets NAMESPACE hl7core:: FILE hl7core-targets.cmake
            DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/hl7core)
    configure_package_config_file(${PROJECT_SOURCE_DIR}/cmake/hl7core-config.cmake.in
        ${CMAKE_CURRENT_BINARY_DIR}/hl7core-config.cmake
        INSTALL_DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/hl7core)
    write_basic_package_version_file(${CMAKE_CURRENT_BINARY_DIR}/hl7core-config-version.cmake
        VERSION ${PROJECT_VERSION} COMPATIBILITY SameMajorVersion)
    install(FILES ${CMAKE_CURRENT_BINARY_DIR}/hl7core-config.cmake
                  ${CMAKE_CURRENT_BINARY_DIR}/hl7core-config-version.cmake
            DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/hl7core)
endif()
