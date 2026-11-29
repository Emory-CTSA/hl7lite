find_package(Catch2 3 REQUIRED)

set(DIGESTS_FILE ${CMAKE_CURRENT_SOURCE_DIR}/digests.txt)

find_package(Threads REQUIRED)
add_executable(hl7core_tests batch_test.cpp canonical_test.cpp
               message_test.cpp text_test.cpp corpus_test.cpp fuzz_test.cpp
               json_test.cpp site_test.cpp recipe_test.cpp coding_test.cpp emory_test.cpp time_test.cpp simd_parity_test.cpp decode_ints_test.cpp decode_floats_test.cpp tiny_fields_test.cpp engine_test.cpp tod_test.cpp code_test.cpp cmp_test.cpp dec_test.cpp plan_routing_test.cpp validate_test.cpp slicer_test.cpp extract_test.cpp e2e_test.cpp deprecated_api_test.cpp
               session_test.cpp perf_hash_test.cpp kernel_tier_test.cpp matcher_test.cpp)
target_link_libraries(hl7core_tests PRIVATE hl7core hl7core_split hl7core_c hl7core_testing hl7core_coding_compile Catch2::Catch2WithMain Threads::Threads)
target_include_directories(hl7core_tests PRIVATE ${PROJECT_SOURCE_DIR}/core/parse/sites)   # matcher.hpp (ISS-392)
set_source_files_properties(simd_parity_test.cpp PROPERTIES COMPILE_DEFINITIONS HL7CORE_TEST_MARCH="${HL7CORE_MARCH}")
# GCC 15 at -O2 -march=x86-64-v3 warns -Warray-bounds on short literals passed to for_each_number_f64: it cannot carry the
# `end - p >= 32` window guard across the walk loop, so it flags the 32-byte lock loads that never run on them (asan-avx2 clean).
if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU" AND CMAKE_CXX_COMPILER_VERSION VERSION_GREATER_EQUAL 15)
    set_source_files_properties(text_test.cpp PROPERTIES COMPILE_OPTIONS -Wno-array-bounds)
endif()
include(Catch)
# One ctest entry per TEST_CASE (hl7core_catch_tests, core/CMakeLists.txt: prefix + name, '_' for ' '); frugal: implements ISS-248
hl7core_catch_tests(hl7core_tests "core:")
# No registered ctest name contains a space (frugal matches names with '_' for ' ', ISS-371).
add_test(NAME ctest_names_no_spaces
    COMMAND ${CMAKE_COMMAND} -DMODE=check -DCTEST=${CMAKE_CTEST_COMMAND} -DDIR=${PROJECT_BINARY_DIR}
            -P ${CMAKE_CURRENT_SOURCE_DIR}/ctest_names.cmake)

# C ABI and conformance cases: their own binary so the cabi module's tests select by prefix (ISS-248)
add_executable(hl7core_cabi_tests capi_test.cpp conformance/conformance_test.cpp)
target_link_libraries(hl7core_cabi_tests PRIVATE hl7core hl7core_split hl7core_c hl7core_testing Catch2::Catch2WithMain Threads::Threads)
hl7core_catch_tests(hl7core_cabi_tests "cabi:")   # frugal: implements ISS-248

# ISS-074 / ISS-198 / DES-034: the float, double (_f64 engine) and forwarding number API names must all compile warning-free.
add_test(NAME no_double_number_api
    COMMAND ${CMAKE_COMMAND} -DCXX=${CMAKE_CXX_COMPILER} -DSTD=c++20
            "-DINCLUDES=$<TARGET_PROPERTY:hl7core,INTERFACE_INCLUDE_DIRECTORIES>"
            -DWORK=${CMAKE_CURRENT_BINARY_DIR}/no_double_number_api
            -P ${CMAKE_CURRENT_SOURCE_DIR}/no_double_number_api.cmake)

# Shape counters (REQ-049): their own binary, because HL7CORE_NUMBER_STATS changes text.hpp's inline code.
# number_digest (ISS-197): test/profiling tool, FNV-1a over decoded number bits; not in the library or C ABI.
add_executable(number_digest number_digest.cpp)
target_link_libraries(number_digest PRIVATE hl7core hl7core_io hl7core_split)
add_test(NAME number_digest
    COMMAND ${CMAKE_COMMAND} -DTOOL=$<TARGET_FILE:number_digest> -DFIXTURE=${PROJECT_SOURCE_DIR}/eval/tests/fixtures/vitals.hl7
            -P ${CMAKE_CURRENT_SOURCE_DIR}/number_digest.cmake)

add_executable(hl7core_number_stats_test number_stats_test.cpp)
target_link_libraries(hl7core_number_stats_test PRIVATE hl7core Catch2::Catch2WithMain)
target_compile_definitions(hl7core_number_stats_test PRIVATE HL7CORE_NUMBER_STATS=1)
hl7core_catch_tests(hl7core_number_stats_test "core:")   # frugal: implements ISS-248

# Plain C11 consumer + C++ reference writer, compared byte for byte per (kind, seed) in digests.txt.
add_executable(c_abi_test c/c_abi_test.c)
target_link_libraries(c_abi_test PRIVATE hl7core_c hl7core_testing)
set_target_properties(c_abi_test PROPERTIES C_STANDARD 11 C_EXTENSIONS OFF)
add_executable(canon_dump canon_dump.cpp)
target_link_libraries(canon_dump PRIVATE hl7core hl7core_testing)

# R26 conformance suite, plain-C layer (the C++ layer is "cabi:conformance: ..." in hl7core_cabi_tests, Python is
# eval/tests/bindings/python/test_conformance.py): same fixtures, same expected canonical text (eval/tests/fixtures/conformance).
# frugal: verifies REQ-069
add_executable(conformance_client c/conformance_client.c)
target_link_libraries(conformance_client PRIVATE hl7core_c)
set_target_properties(conformance_client PROPERTIES C_STANDARD 11 C_EXTENSIONS OFF)
add_test(NAME conformance_c
    COMMAND ${CMAKE_COMMAND} -DC_EXE=$<TARGET_FILE:conformance_client>
            -DPROFILE=${PROJECT_SOURCE_DIR}/profiles/sites/emory.profile.json
            -DFIXTURES=${PROJECT_SOURCE_DIR}/eval/tests/fixtures/conformance
            -DEXPECTED=${PROJECT_SOURCE_DIR}/eval/tests/fixtures/conformance/expected
            -DWORK=${CMAKE_CURRENT_BINARY_DIR}/conformance -P ${CMAKE_CURRENT_SOURCE_DIR}/c/conformance.cmake)

# C ABI surface lock (ISS-185): header text + layout probe + exported symbols vs abi_surface.txt.
# Intended change: cmake --build <dir> --target abi_surface_update (additive / version bump), then docs/ABI_CHANGES.md.
set(ABI_SNAPSHOT ${CMAKE_CURRENT_SOURCE_DIR}/abi_surface.txt)
add_executable(abi_surface_test abi_surface_test.cpp)
target_link_libraries(abi_surface_test PRIVATE hl7core_c hl7core_testing)
find_program(HL7C_NM nm)
if(NOT HL7C_NM)
    set(HL7C_NM nm)
endif()
add_test(NAME abi_surface COMMAND abi_surface_test check $<TARGET_FILE:hl7core_c> ${HL7C_NM})
# frugal: verifies ISS-312 the shared libhl7core-c: same surface, and its dynamic symbol table exports hl7c_* only
add_test(NAME abi_surface_shared COMMAND abi_surface_test check $<TARGET_FILE:hl7core_c_shared> ${HL7C_NM})
add_test(NAME abi_surface_detects_drift COMMAND abi_surface_test selftest)
# frugal: verifies ISS-312 the export check itself: a stub nm adds one non-hl7c_* symbol, which check must report (and fail on)
if(UNIX)
    add_test(NAME abi_surface_detects_foreign_export COMMAND abi_surface_test check $<TARGET_FILE:hl7core_c_shared>
             "sh ${CMAKE_CURRENT_SOURCE_DIR}/nm_foreign_stub.sh")
    set_tests_properties(abi_surface_detects_foreign_export PROPERTIES ENVIRONMENT HL7C_REAL_NM=${HL7C_NM}
        PASS_REGULAR_EXPRESSION "abi_surface: PROBLEM: shared library exports a non-hl7c_\\* symbol: stub_foreign_export"
        FAIL_REGULAR_EXPRESSION "abi_surface: ok")
endif()
add_custom_target(abi_surface_update COMMAND abi_surface_test update $<TARGET_FILE:hl7core_c> ${HL7C_NM}
                  COMMENT "Rewrite eval/tests/core/abi_surface.txt (record the change in docs/ABI_CHANGES.md)")
add_custom_target(abi_surface_update_breaking COMMAND abi_surface_test update --allow-breaking $<TARGET_FILE:hl7core_c> ${HL7C_NM}
                  COMMENT "Rewrite eval/tests/core/abi_surface.txt including breaking changes (needs an ABI bump)")

# ABI compatibility (ISS-186): an old client built against a PINNED baseline header (compat/abiN/, see its README.md) must keep
# working against this library; the live header must still contain everything the baseline declares; a live client's feature
# detection must cope with an older library (stand-ins). A baseline whose ABI version is not the current one is skipped (a bump
# is where breaking changes are allowed): pin the new baseline then.
set(HL7C_LIVE_ABI "")
file(STRINGS ${PROJECT_SOURCE_DIR}/cabi/include/hl7core/cabi/hl7core_c.h _abi_line REGEX "^#define HL7C_ABI_VERSION [0-9]+")
# the number after the name (a bare "[0-9]+" matched the 7 of "HL7C", so every baseline looked current; ISS-208)
string(REGEX MATCH "HL7C_ABI_VERSION ([0-9]+)" _m "${_abi_line}")
set(HL7C_LIVE_ABI "${CMAKE_MATCH_1}")
# frugal: verifies REQ-069
# regression for the parse above: the configured ABI must equal hl7c_abi_version() of the built library
add_executable(abi_version_check c/abi_version_check.c)
target_link_libraries(abi_version_check PRIVATE hl7core_c)
set_target_properties(abi_version_check PROPERTIES C_STANDARD 11 C_EXTENSIONS OFF)
add_test(NAME abi_version_configured_matches_library COMMAND abi_version_check "${HL7C_LIVE_ABI}")
file(GLOB _compat_dirs RELATIVE ${CMAKE_CURRENT_SOURCE_DIR}/compat ${CMAKE_CURRENT_SOURCE_DIR}/compat/abi*)
foreach(tag IN LISTS _compat_dirs)
    set(dir ${CMAKE_CURRENT_SOURCE_DIR}/compat/${tag})
    if(NOT IS_DIRECTORY ${dir})
        continue()
    endif()
    file(STRINGS ${dir}/hl7core_c.h _pin_line REGEX "^#define HL7C_ABI_VERSION [0-9]+")
    string(REGEX MATCH "HL7C_ABI_VERSION ([0-9]+)" _m "${_pin_line}")
    set(pin_abi "${CMAKE_MATCH_1}")
    if(NOT pin_abi STREQUAL HL7C_LIVE_ABI)
        message(STATUS "compat baseline ${tag} (ABI ${pin_abi}) skipped: live ABI is ${HL7C_LIVE_ABI}")
        continue()
    endif()
    # Each baseline keeps its own old client (compat/abiN/compat_client.c) and stand-ins (compat/abiN/stand_ins.cmake), so
    # the client of an earlier ABI stays as it was written. Only the pinned dir is on the include path; the library is linked
    # by LINK_ONLY (no live include directories).
    add_executable(compat_client_${tag} ${dir}/compat_client.c)
    target_include_directories(compat_client_${tag} PRIVATE ${dir})
    target_link_libraries(compat_client_${tag} PRIVATE $<LINK_ONLY:hl7core_c>)
    set_target_properties(compat_client_${tag} PROPERTIES C_STANDARD 11 C_EXTENSIONS OFF LINKER_LANGUAGE CXX)
    add_test(NAME abi_compat_${tag}
        COMMAND compat_client_${tag} run ${PROJECT_SOURCE_DIR}/profiles/sites/emory.profile.json ${PROJECT_SOURCE_DIR}/eval/tests/fixtures)
    # the pinned schema header: beside hl7core_c.h up to ABI 6, at hl7core/hl7core_schema.h in ABI 7 (ISS-384), at
    # hl7core/generated/records/hl7core_schema.h from ABI 8 (the path the live header includes)
    set(pin_schema ${dir}/hl7core_schema.h)
    if(EXISTS ${dir}/hl7core/generated/records/hl7core_schema.h)
        set(pin_schema ${dir}/hl7core/generated/records/hl7core_schema.h)
    elseif(EXISTS ${dir}/hl7core/hl7core_schema.h)
        set(pin_schema ${dir}/hl7core/hl7core_schema.h)
    endif()
    add_test(NAME abi_compat_${tag}_surface
        COMMAND abi_surface_test compat $<TARGET_FILE:compat_client_${tag}> ${dir}/hl7core_c.h ${pin_schema}
                $<TARGET_FILE:hl7core_c> ${HL7C_NM})
    add_test(NAME abi_compat_${tag}_detects_break
        COMMAND abi_surface_test compat --selftest $<TARGET_FILE:compat_client_${tag}> ${dir}/hl7core_c.h ${pin_schema})
    # Older-library stand-ins and the live client's feature-detection test (ctest abi_compat_older_library_detection).
    add_library(compat_shim_notlib MODULE compat/notlib.c)
    set_target_properties(compat_shim_notlib PROPERTIES PREFIX "")
    include(${dir}/stand_ins.cmake)
endforeach()

set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS ${DIGESTS_FILE})
file(STRINGS ${DIGESTS_FILE} digest_lines)
foreach(line IN LISTS digest_lines)
    string(REPLACE " " ";" parts "${line}")
    list(GET parts 0 kind)
    list(GET parts 1 seed)
    list(GET parts 2 digest)
    add_test(NAME c_abi_${kind}_${seed}
        COMMAND ${CMAKE_COMMAND} -DC_EXE=$<TARGET_FILE:c_abi_test> -DREF_EXE=$<TARGET_FILE:canon_dump>
                -DKIND=${kind} -DSEED=${seed} -DDIGEST=${digest}
                -DWORK=${CMAKE_CURRENT_BINARY_DIR}/parity -P ${CMAKE_CURRENT_SOURCE_DIR}/c/parity.cmake)
endforeach()

if(HL7CORE_BUILD_SCHEMAGEN)
    set(CASE ${CMAKE_CURRENT_SOURCE_DIR}/schemagen/case.cmake)
    set(SG ${CMAKE_CURRENT_SOURCE_DIR}/schemagen)
    function(sg_case name)
        cmake_parse_arguments(A "" "MODE;VARIANT;RC;TEXT;SCHEMA_DIR" "" ${ARGN})
        set(args -DSCHEMAGEN=$<TARGET_FILE:schemagen> -DMODE=${A_MODE} -DEXPECT_RC=${A_RC}
                 -DWORK=${CMAKE_CURRENT_BINARY_DIR}/sg_${name}
                 -DCOMMITTED=${HL7CORE_GENERATED_DIR}/hl7core/generated/records
                 -DCOMMITTED_DDL=${PROJECT_SOURCE_DIR}/tools/pipeline/ddl)
        if(A_VARIANT)
            list(APPEND args -DVARIANT=${SG}/${A_VARIANT})
        endif()
        if(A_SCHEMA_DIR)
            list(APPEND args -DSCHEMA_DIR=${A_SCHEMA_DIR})
        endif()
        if(A_TEXT)
            list(APPEND args "-DEXPECT_TEXT=${A_TEXT}")
        endif()
        add_test(NAME schemagen_${name} COMMAND ${CMAKE_COMMAND} ${args} -P ${CASE})
    endfunction()

    # committed generated files match a fresh generation; an edited schema is caught
    sg_case(regen_matches_committed MODE diff RC 0 SCHEMA_DIR ${PROJECT_SOURCE_DIR}/profiles/records)
    sg_case(diff_detects_schema_edit MODE diff RC 1 SCHEMA_DIR ${SG}/base)
    # validation
    sg_case(rejects_duplicate_column MODE gen VARIANT invalid_dup RC 1 TEXT "duplicate column")
    sg_case(rejects_unknown_type MODE gen VARIANT invalid_type RC 1 TEXT "unknown type")
    sg_case(accepts_base MODE gen VARIANT base RC 0)
    sg_case(rejects_unknown_group MODE gen VARIANT unknown_group RC 1 TEXT "unknown column group")
    # evolution (REQ-024)
    sg_case(compat_additive_ok MODE compat VARIANT additive RC 0)
    sg_case(compat_new_kind_ok MODE compat VARIANT newkind RC 0)
    sg_case(compat_same_ok MODE compat VARIANT base RC 0)
    sg_case(compat_removed_fails MODE compat VARIANT removed RC 1 TEXT "removed or renamed")
    sg_case(compat_retyped_fails MODE compat VARIANT retyped RC 1 TEXT "type changed")
    sg_case(compat_tightened_fails MODE compat VARIANT tightened RC 1 TEXT "made non-nullable")
    sg_case(compat_nonnull_added_fails MODE compat VARIANT nonnull_added RC 1 TEXT "must be nullable")
    sg_case(compat_no_version_bump_fails MODE compat VARIANT no_bump RC 1 TEXT "record_version not increased")
endif()

# hl7core-profile library and CLI tests: only with the tool (they need yaml-cpp through it)
if(HL7CORE_BUILD_PROFILE_TOOL)
    add_executable(hl7core_profile_tests profile_tool_test.cpp)
    target_link_libraries(hl7core_profile_tests PRIVATE hl7core_profile_yaml hl7core_testing Catch2::Catch2WithMain)
    hl7core_catch_tests(hl7core_profile_tests "profile:")   # frugal: implements ISS-248

    # eval/parity/profile_parity.py on a synthetic list (REQ-021): skipped unless an interpreter that imports hl7lite is found.
    # Set HL7CORE_PARITY_PYTHON to a python that imports hl7lite; by default the repo .venv python, else Python3_EXECUTABLE.
    set(HL7CORE_PARITY_PYTHON "" CACHE FILEPATH "python that imports hl7lite (repo .venv) for the profile_parity ctest")
    if(NOT HL7CORE_PARITY_PYTHON)
        if(EXISTS "${PROJECT_SOURCE_DIR}/.venv/bin/python")
            set(parity_python "${PROJECT_SOURCE_DIR}/.venv/bin/python")
        elseif(Python3_EXECUTABLE)
            set(parity_python "${Python3_EXECUTABLE}")
        else()
            set(parity_python "")
        endif()
    else()
        set(parity_python "${HL7CORE_PARITY_PYTHON}")
    endif()
    foreach(mode agree detect)
        add_test(NAME profile_parity_script_${mode}
            COMMAND ${CMAKE_COMMAND} -DPYTHON=${parity_python} -DMODE=${mode}
                    -DSCRIPT=${PROJECT_SOURCE_DIR}/eval/parity/profile_parity.py -DTOOL=$<TARGET_FILE:hl7core-profile>
                    -DLIST=${PROJECT_SOURCE_DIR}/eval/tests/fixtures/profile/parity_list.txt
                    -DPROFILE=${PROJECT_SOURCE_DIR}/profiles/sites/emory.profile.json
                    -DOTHER_PROFILE=${PROJECT_SOURCE_DIR}/eval/tests/fixtures/profile/parity_other.json
                    -DROOT=${PROJECT_SOURCE_DIR} -P ${CMAKE_CURRENT_SOURCE_DIR}/profile_parity.cmake)
        set_tests_properties(profile_parity_script_${mode} PROPERTIES SKIP_REGULAR_EXPRESSION "SKIP:")
    endforeach()
endif()

# ISS-500: the pinned visit_to_bed / adt_event rows over the 9 corpus files (hidden test, slow); a missing corpus skips it.
# adt_pins_update regenerates its pin file and perf_hashes.txt (the update variable is set here, no environment prefix needed).
add_test(NAME core:adt_corpus_rows COMMAND hl7core_tests "[adt_corpus]")
set_tests_properties(core:adt_corpus_rows PROPERTIES LABELS "slow" TIMEOUT 900 SKIP_RETURN_CODE 4)
# ISS-514: the replay invariant over the 9 corpus files (hidden test, slow): the visit_to_bed rows alone give the open placements
add_test(NAME core:adt_replay COMMAND hl7core_tests "[adt_replay]")
set_tests_properties(core:adt_replay PROPERTIES LABELS "slow" TIMEOUT 900 SKIP_RETURN_CODE 4)
# REQ-084 (ISS-496): a session restored from a checkpoint at sampled messages of the 9 corpus files stores the uninterrupted rows
add_test(NAME core:adt_restore COMMAND hl7core_tests "[adt_restore]")
# (about 2.5 passes over the corpus: some 20 s here, about 16 min in the ASan build of test_matrix.sh)
set_tests_properties(core:adt_restore PROPERTIES LABELS "slow" TIMEOUT 1800 SKIP_RETURN_CODE 4)
# ISS-552: merge-group eviction: the 9 corpus files and a merge-heavy synthetic stream give the uncapped rows with a tiny cap; a
# capped writer restored at sampled checkpoints stores the uninterrupted rows (hidden tests, slow; own tests: the ASan and TSan
# builds of test_matrix.sh run each for minutes)
add_test(NAME core:adt_eviction_rows COMMAND hl7core_tests "[adt_eviction_rows]")
set_tests_properties(core:adt_eviction_rows PROPERTIES LABELS "slow" TIMEOUT 1800 SKIP_RETURN_CODE 4)
add_test(NAME core:adt_eviction_restore COMMAND hl7core_tests "[adt_eviction_restore]")
set_tests_properties(core:adt_eviction_restore PROPERTIES LABELS "slow" TIMEOUT 1800 SKIP_RETURN_CODE 4)
add_custom_target(adt_pins_update COMMAND ${CMAKE_COMMAND} -E env HL7CORE_UPDATE_HASHES=1 $<TARGET_FILE:hl7core_tests> "[adt_corpus],[perf_hash]"
                  DEPENDS hl7core_tests
                  COMMENT "Rewrite eval/tests/core/adt_corpus_hashes.txt and perf_hashes.txt (review the diff)")

# The glue's core tree (everything optional OFF) builds hl7core_split; a scratch tree under the build tree, incremental on rerun.
add_test(NAME glue_core_tree_builds_split
    COMMAND ${CMAKE_COMMAND} -DSRC=${PROJECT_SOURCE_DIR} -DBLD=${PROJECT_BINARY_DIR}/glue-core-tree
            -P ${CMAKE_CURRENT_SOURCE_DIR}/glue_core_tree_test.cmake)
set_tests_properties(glue_core_tree_builds_split PROPERTIES LABELS "slow;integration" TIMEOUT 900)

# frugal's ctest suites select by label (`ctest -L ^unit$`, `-L ^integration$`). Every test registered here is in the unit
# suite, because the policy's component_ctest patterns (.frugal/impact.json) narrow through the unit filter. The tests that
# run the built library or a tool end to end (C ABI over fixtures, digest runs, ABI surface/compat, schemagen, profile
# parity script) are also `integration`, so `ctest -L integration` runs just them. Catch-discovered tests carry `unit` via
# catch_discover_tests(... PROPERTIES LABELS unit).
get_property(_dir_tests DIRECTORY PROPERTY TESTS)
set_property(TEST ${_dir_tests} APPEND PROPERTY LABELS unit)
foreach(_t IN LISTS _dir_tests)
    if(_t MATCHES "^(conformance_c|c_abi_|abi_surface$|abi_surface_shared$|abi_compat_|schemagen_|profile_parity_script_)")
        set_property(TEST ${_t} APPEND PROPERTY LABELS integration)
    endif()
endforeach()
