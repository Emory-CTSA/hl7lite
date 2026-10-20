find_package(Catch2 3 REQUIRED)

set(DIGESTS_FILE ${CMAKE_CURRENT_SOURCE_DIR}/digests.txt)

add_executable(hl7core_tests batch_test.cpp canonical_test.cpp capi_test.cpp
               message_test.cpp text_test.cpp corpus_test.cpp fuzz_test.cpp)
target_link_libraries(hl7core_tests PRIVATE hl7core hl7core_c Catch2::Catch2WithMain)
target_compile_definitions(hl7core_tests PRIVATE HL7CORE_DIGESTS_FILE="${DIGESTS_FILE}"
                           HL7CORE_FIXTURES_DIR="${PROJECT_SOURCE_DIR}/tests/fixtures")
include(Catch)
catch_discover_tests(hl7core_tests)   # one ctest entry per TEST_CASE, named as in the source (frugal selects by name)

# Plain C11 consumer + C++ reference writer, compared byte for byte per (kind, seed) in digests.txt.
add_executable(c_abi_test c/c_abi_test.c)
target_link_libraries(c_abi_test PRIVATE hl7core_c)
set_target_properties(c_abi_test PROPERTIES C_STANDARD 11 C_EXTENSIONS OFF)
add_executable(canon_dump canon_dump.cpp)
target_link_libraries(canon_dump PRIVATE hl7core)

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
                 -DCOMMITTED=${PROJECT_SOURCE_DIR}/schema/generated)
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
    sg_case(regen_matches_committed MODE diff RC 0 SCHEMA_DIR ${PROJECT_SOURCE_DIR}/schema)
    sg_case(diff_detects_schema_edit MODE diff RC 1 SCHEMA_DIR ${SG}/base)
    # validation
    sg_case(rejects_duplicate_column MODE gen VARIANT invalid_dup RC 1 TEXT "duplicate column")
    sg_case(rejects_unknown_type MODE gen VARIANT invalid_type RC 1 TEXT "unknown type")
    sg_case(accepts_base MODE gen VARIANT base RC 0)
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
