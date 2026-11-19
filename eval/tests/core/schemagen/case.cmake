# Runs one schemagen case and checks its exit code (and optional stderr text).
#   -DMODE=diff   -DSCHEMA_DIR=dir -DCOMMITTED=dir   generate to WORK/gen, compare with COMMITTED
#   -DMODE=gen    -DVARIANT=dir                       base common.yaml + VARIANT/*.yaml, generate
#   -DMODE=compat -DVARIANT=dir                       generate BASE, then --check-compat against the variant
# Common: -DSCHEMAGEN=exe -DWORK=dir -DEXPECT_RC=n [-DEXPECT_TEXT=text]
file(REMOVE_RECURSE ${WORK})
file(MAKE_DIRECTORY ${WORK})
set(BASE ${CMAKE_CURRENT_LIST_DIR}/base)

if(MODE STREQUAL "diff")
    execute_process(COMMAND ${SCHEMAGEN} --schema-dir ${SCHEMA_DIR} --out ${WORK}/gen
                    RESULT_VARIABLE rc ERROR_VARIABLE err)
    if(rc EQUAL 0)
        file(GLOB gen_files RELATIVE ${WORK}/gen ${WORK}/gen/*)
        file(GLOB old_files RELATIVE ${COMMITTED} ${COMMITTED}/*)
        list(SORT gen_files)
        list(SORT old_files)
        if(NOT gen_files STREQUAL old_files)
            set(rc 1)
            set(err "file lists differ: ${gen_files} vs ${old_files}")
        endif()
        foreach(f IN LISTS gen_files)
            execute_process(COMMAND ${CMAKE_COMMAND} -E compare_files ${WORK}/gen/${f} ${COMMITTED}/${f}
                            RESULT_VARIABLE r1)
            if(NOT r1 EQUAL 0)
                set(rc 1)
                set(err "${err} ${f} differs;")
            endif()
        endforeach()
    endif()
else()
    file(MAKE_DIRECTORY ${WORK}/new)
    file(COPY ${BASE}/common.yaml DESTINATION ${WORK}/new)
    file(GLOB kinds ${VARIANT}/*.yaml)
    file(COPY ${kinds} DESTINATION ${WORK}/new)
    if(MODE STREQUAL "gen")
        execute_process(COMMAND ${SCHEMAGEN} --schema-dir ${WORK}/new --out ${WORK}/gen
                        RESULT_VARIABLE rc ERROR_VARIABLE err)
    else()
        execute_process(COMMAND ${SCHEMAGEN} --schema-dir ${BASE} --out ${WORK}/old
                        RESULT_VARIABLE rc ERROR_VARIABLE err)
        if(NOT rc EQUAL 0)
            message(FATAL_ERROR "base schema failed to generate: ${err}")
        endif()
        execute_process(COMMAND ${SCHEMAGEN} --check-compat ${WORK}/old/schema.json ${WORK}/new
                        RESULT_VARIABLE rc ERROR_VARIABLE err)
    endif()
endif()

if(EXPECT_RC EQUAL 0)
    if(NOT rc EQUAL 0)
        message(FATAL_ERROR "expected success, got rc=${rc}: ${err}")
    endif()
else()
    if(rc EQUAL 0)
        message(FATAL_ERROR "expected failure, got success")
    endif()
    if(DEFINED EXPECT_TEXT AND NOT err MATCHES "${EXPECT_TEXT}")
        message(FATAL_ERROR "stderr lacks '${EXPECT_TEXT}': ${err}")
    endif()
endif()
