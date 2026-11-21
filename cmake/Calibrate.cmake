# Build-time calibrated constants (ISS-410, docs/DESIGN.md "Build-time calibrated constants"):
#   HL7CORE_KJUMP       kJump of the AVX2 boundary search (tools/io/split.cpp); default 8
#   HL7CORE_LINEAR_MAX  kLinearMax of CodeEngine (linear scan up to this many codes, then the hash); default 4
# With HL7CORE_CALIBRATE=ON tools/calibrate/calibrate.cpp runs once at configure time on the build host (synthetic data; it repeats each measurement 5 times and takes the median pick, so trees on one host agree; a few tens of seconds; the
# result is cached in the build tree, so a reconfigure does not repeat it) and the measured values are compiled in: the values are tied to the
# build host. HL7CORE_KJUMP / HL7CORE_LINEAR_MAX set a value by hand (they win over the measurement); HL7CORE_CALIBRATE=OFF uses the defaults.
# A cross build, a failed run and a Python wheel build (scikit-build: the wheel runs on other machines) use the defaults. Results are
# identical for any value; only the speed changes.
if(DEFINED SKBUILD)
    set(_hl7core_cal_default OFF)
else()
    set(_hl7core_cal_default ON)
endif()
option(HL7CORE_CALIBRATE "Measure the kernel crossovers (kJump, kLinearMax) on the build host at configure time (OFF: the documented defaults)" ${_hl7core_cal_default})
set(HL7CORE_KJUMP "" CACHE STRING "kJump of the AVX2 boundary search; empty: calibrated, or 8 when not calibrating")
set(HL7CORE_LINEAR_MAX "" CACHE STRING "kLinearMax of CodeEngine; empty: calibrated, or 4 when not calibrating")

# Sets HL7CORE_KJUMP_VALUE and HL7CORE_LINEAR_MAX_VALUE in the caller's scope.
function(hl7core_calibrate)
    set(kjump 8)
    set(linear 4)
    if(HL7CORE_CALIBRATE AND (HL7CORE_KJUMP STREQUAL "" OR HL7CORE_LINEAR_MAX STREQUAL ""))
        if(DEFINED CACHE{_HL7CORE_CAL_KJUMP})
            set(kjump ${_HL7CORE_CAL_KJUMP})
            set(linear ${_HL7CORE_CAL_LINEAR_MAX})
        elseif(CMAKE_CROSSCOMPILING)
            message(NOTICE "hl7core: cross build, calibration skipped (kJump=${kjump}, kLinearMax=${linear})")
        else()
            set(root ${PROJECT_SOURCE_DIR})
            set(incs ${root}/core/parse/parsers/include ${root}/core/parse/dispatch/engines/include ${root}/core/parse/include
                ${root}/core/parse/dispatch/include ${root}/core/parse/records/include ${root}/core/parse/sites/include
                ${root}/tools/io/include ${HL7CORE_GENERATED_DIR} ${HL7CORE_GENERATED_HL7_DIR})
            string(REPLACE ";" "\\;" incs_arg "${incs}")
            string(TIMESTAMP t0 "%s")
            try_run(run_rc compile_ok ${CMAKE_BINARY_DIR}/calibrate ${root}/tools/calibrate/calibrate.cpp
                    CMAKE_FLAGS "-DINCLUDE_DIRECTORIES=${incs_arg}" "-DCMAKE_CXX_STANDARD=20"
                    COMPILE_DEFINITIONS -O2 -DNDEBUG -march=${HL7CORE_MARCH}
                    COMPILE_OUTPUT_VARIABLE compile_out RUN_OUTPUT_VARIABLE run_out)
            string(TIMESTAMP t1 "%s")
            math(EXPR secs "${t1} - ${t0}")
            if(compile_ok AND run_rc STREQUAL "0"
               AND run_out MATCHES "KJUMP=([0-9]+)" )
                set(kjump ${CMAKE_MATCH_1})
                if(run_out MATCHES "LINEAR_MAX=([0-9]+)")
                    set(linear ${CMAKE_MATCH_1})
                endif()
                set(_HL7CORE_CAL_KJUMP ${kjump} CACHE INTERNAL "calibrated kJump")
                set(_HL7CORE_CAL_LINEAR_MAX ${linear} CACHE INTERNAL "calibrated kLinearMax")
                message(NOTICE "hl7core: calibrated on this host in ${secs} s: kJump=${kjump}, kLinearMax=${linear}")
            else()
                message(NOTICE "hl7core: calibration failed (compiled: ${compile_ok}, exit: ${run_rc}), using kJump=${kjump}, kLinearMax=${linear}")
            endif()
        endif()
    endif()
    if(NOT HL7CORE_KJUMP STREQUAL "")
        set(kjump ${HL7CORE_KJUMP})
    endif()
    if(NOT HL7CORE_LINEAR_MAX STREQUAL "")
        set(linear ${HL7CORE_LINEAR_MAX})
    endif()
    set(HL7CORE_KJUMP_VALUE ${kjump} PARENT_SCOPE)
    set(HL7CORE_LINEAR_MAX_VALUE ${linear} PARENT_SCOPE)
endfunction()
