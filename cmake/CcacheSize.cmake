# ccache max_size from data (docs/TESTING.md "C++ and binding tests"). The cache must hold every configure preset's objects for
# several source revisions (gate base trees, branch switches, agent worktrees on older bases):
#   max_size = non-hidden configure presets x this tree's object bytes / the cache's compression ratio x revisions
# The object bytes come from this tree's previous build (compile_commands.json outputs), so a tree not built yet leaves the size
# alone. The size only grows (never below what ccache.conf or ccache's default holds): the largest tree is the closest estimate.
# Written with `ccache --max-size` to <cache dir>/ccache.conf, which is git-ignored, so every clone derives its own.
set(_hl7core_ccache_revisions 8)  # policy, not hardware: source revisions of every preset the cache keeps

function(hl7core_ccache_size ccache dir)
    set(cc "${PROJECT_BINARY_DIR}/compile_commands.json")
    if(NOT EXISTS "${cc}" OR NOT EXISTS "${PROJECT_SOURCE_DIR}/CMakePresets.json" OR NOT IS_DIRECTORY "${dir}")
        return()
    endif()
    file(READ "${cc}" json)
    string(REGEX MATCHALL "\"output\": \"[^\"]+\"" outs "${json}")
    set(bytes 0)
    foreach(o IN LISTS outs)
        string(REGEX REPLACE "^\"output\": \"(.*)\"$" "\\1" o "${o}")
        if(EXISTS "${PROJECT_BINARY_DIR}/${o}")
            file(SIZE "${PROJECT_BINARY_DIR}/${o}" s)
            math(EXPR bytes "${bytes} + ${s}")
        endif()
    endforeach()
    file(READ "${PROJECT_SOURCE_DIR}/CMakePresets.json" presets)
    string(JSON n LENGTH "${presets}" configurePresets)
    set(configs 0)
    math(EXPR last "${n} - 1")
    foreach(i RANGE ${last})
        string(JSON hidden ERROR_VARIABLE err GET "${presets}" configurePresets ${i} hidden)
        if(err OR NOT hidden)
            math(EXPR configs "${configs} + 1")
        endif()
    endforeach()
    execute_process(COMMAND ${CMAKE_COMMAND} -E env CCACHE_DIR=${dir} ${ccache} --show-compression
                    OUTPUT_VARIABLE comp ERROR_QUIET RESULT_VARIABLE rc1)
    execute_process(COMMAND ${CMAKE_COMMAND} -E env CCACHE_DIR=${dir} ${ccache} --print-stats
                    OUTPUT_VARIABLE stats ERROR_QUIET RESULT_VARIABLE rc2)
    if(bytes EQUAL 0 OR NOT rc1 EQUAL 0 OR NOT rc2 EQUAL 0
       OR NOT comp MATCHES "Compression ratio: *[0-9]+\\.[0-9]"
       OR NOT stats MATCHES "max_cache_size_kibibyte[ \t]+[0-9]+")
        return()  # no objects yet, an empty cache (no ratio) or an unexpected ccache output: keep the current size
    endif()
    string(REGEX MATCH "Compression ratio: *([0-9]+)\\.([0-9])" _ "${comp}")
    math(EXPR ratio_tenths "${CMAKE_MATCH_1} * 10 + ${CMAKE_MATCH_2}")
    string(REGEX MATCH "max_cache_size_kibibyte[ \t]+([0-9]+)" _ "${stats}")
    set(current ${CMAKE_MATCH_1})
    if(ratio_tenths LESS 10)
        set(ratio_tenths 10)
    endif()
    math(EXPR want "${bytes} * 10 / ${ratio_tenths} / 1024 * ${configs} * ${_hl7core_ccache_revisions}")
    if(want GREATER current)
        execute_process(COMMAND ${CMAKE_COMMAND} -E env CCACHE_DIR=${dir} ${ccache} --max-size=${want}Ki
                        OUTPUT_QUIET ERROR_QUIET)
        math(EXPR mib "${want} / 1024")
        message(NOTICE "hl7core: ccache max_size ${mib} MiB (${configs} presets x ${_hl7core_ccache_revisions} revisions of this tree's objects)")
    endif()
endfunction()
