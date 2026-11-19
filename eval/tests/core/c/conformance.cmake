# R26 conformance suite, plain-C layer: run conformance_client over eval/tests/python/fixtures/conformance/*.hl7 (file-name order). The
# client writes WORK/{session,extract}.canon, compares them byte for byte with EXPECTED/*.canon (first differing line on a
# mismatch) and its digests with EXPECTED/digests.txt.
#   -DC_EXE -DPROFILE -DFIXTURES -DEXPECTED -DWORK
file(MAKE_DIRECTORY ${WORK})
file(GLOB fx LIST_DIRECTORIES false ${FIXTURES}/*.hl7)
list(SORT fx)
if(NOT fx)
    message(FATAL_ERROR "no fixtures in ${FIXTURES}")
endif()
execute_process(COMMAND ${C_EXE} ${PROFILE} ${WORK} ${EXPECTED} ${fx} RESULT_VARIABLE rc OUTPUT_VARIABLE out ERROR_VARIABLE err)
if(NOT rc EQUAL 0)
    message(FATAL_ERROR "conformance_client rc=${rc}\n${out}${err}")
endif()
message(STATUS "${out}")
