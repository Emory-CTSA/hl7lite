# The glue's core tree (build/a-glue, eval/benches/glue/CMakeLists.txt) configures with tests, bench, profile-tool and microbench OFF
# and must still build hl7core_split (regression: that target failed to build in such a tree, fixed in f68aed9).
# Run: cmake -DSRC=<repo> -DBLD=<scratch dir under the build tree> -P glue_core_tree_test.cmake

# Build jobs: half the logical cores (min 1), so the full suite never runs a second full-width build beside ctest's own workers.
cmake_host_system_information(RESULT _cores QUERY NUMBER_OF_LOGICAL_CORES)
math(EXPR _jobs "${_cores} / 2")
if(_jobs LESS 1)
    set(_jobs 1)
endif()

function(run_step name)
    execute_process(COMMAND ${ARGN} RESULT_VARIABLE rc OUTPUT_VARIABLE out ERROR_VARIABLE out)
    if(NOT rc EQUAL 0)
        string(LENGTH "${out}" n)
        math(EXPR from "${n} - 1500")
        if(from LESS 0)
            set(from 0)
        endif()
        string(SUBSTRING "${out}" ${from} -1 tail)
        message(FATAL_ERROR "glue core tree: ${name} failed (${rc})\n${tail}")
    endif()
endfunction()

run_step(configure ${CMAKE_COMMAND} -S ${SRC} -B ${BLD} -G Ninja -DCMAKE_BUILD_TYPE=Release
         -DHL7CORE_BUILD_TESTS=OFF -DHL7CORE_BUILD_BENCH=OFF -DHL7CORE_BUILD_PROFILE_TOOL=OFF -DHL7CORE_BUILD_MICROBENCH=OFF
         -DHL7CORE_BUILD_PYTHON=OFF -DHL7CORE_BUILD_SCHEMAGEN=OFF)
run_step(build ${CMAKE_COMMAND} --build ${BLD} --parallel ${_jobs} --target hl7core_split)
message(STATUS "glue core tree: hl7core_split built")
