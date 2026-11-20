# Python binding (DES-014): pybind11 module hl7core._core over the plain-C ABI.
find_package(Python3 REQUIRED COMPONENTS Interpreter Development.Module)
if(NOT pybind11_DIR)
    execute_process(COMMAND ${Python3_EXECUTABLE} -m pybind11 --cmakedir
                    OUTPUT_VARIABLE _pb11_dir OUTPUT_STRIP_TRAILING_WHITESPACE)
    list(APPEND CMAKE_PREFIX_PATH ${_pb11_dir})
endif()
find_package(pybind11 CONFIG REQUIRED)

pybind11_add_module(_core src/bindings.cpp)
target_link_libraries(_core PRIVATE hl7core_c)
target_include_directories(_core PRIVATE src)
install(TARGETS _core DESTINATION hl7core)
# ISS-182: fixture_batch lives in hl7core._testing (wrapped by hl7core_testing), built only with the tests; not installed.
if(HL7CORE_BUILD_TESTS)
    pybind11_add_module(_testing src/testing.cpp)
    target_link_libraries(_testing PRIVATE hl7core_testing hl7core_c hl7core_split)   # ISS-409: split_buffer on hl7io_split_buffer
    target_include_directories(_testing PRIVATE src)
endif()
# ISS-184: scan / scan_one / scan_buffer live in hl7core._bench (wrapped by hl7core_bench; bench component hl7core_bench_c); not installed. Built and staged
# only with HL7CORE_BUILD_BENCH (ON in the dev and release presets; ISS-313), so a wheel build never compiles it.
# frugal: ISS-313
if(HL7CORE_BUILD_BENCH)
    pybind11_add_module(_bench src/bench.cpp)
    target_link_libraries(_bench PRIVATE hl7core_bench_c hl7core_split)   # ISS-409: HL7IO_SPLIT_* for scan_buffer
    target_include_directories(_bench PRIVATE src)
endif()

# Stage an importable package <build>/python/hl7core: symlinks to the package sources (edits are live) plus the built
# extensions, so pytest (root conftest.py, env HL7CORE_PY_BUILD) tests exactly what `cmake --build` just produced.
set(HL7CORE_PY_STAGE ${CMAKE_BINARY_DIR}/python/hl7core)
file(MAKE_DIRECTORY ${HL7CORE_PY_STAGE})
file(GLOB _pkg_entries CONFIGURE_DEPENDS RELATIVE ${CMAKE_CURRENT_SOURCE_DIR}/hl7core ${CMAKE_CURRENT_SOURCE_DIR}/hl7core/*)
foreach(_e IN LISTS _pkg_entries)
    if(NOT _e STREQUAL "__pycache__")
        file(CREATE_LINK ${CMAKE_CURRENT_SOURCE_DIR}/hl7core/${_e} ${HL7CORE_PY_STAGE}/${_e} SYMBOLIC)
    endif()
endforeach()
# ISS-347: the wrappers of the two optional extensions live under eval/ (packages hl7core_testing, hl7core_bench), staged next to hl7core
# only with the extension they wrap; neither is part of the wheel or the sdist.
if(HL7CORE_BUILD_TESTS)
    file(CREATE_LINK ${PROJECT_SOURCE_DIR}/eval/tests/support/python/hl7core_testing ${CMAKE_BINARY_DIR}/python/hl7core_testing SYMBOLIC)
endif()
if(HL7CORE_BUILD_BENCH)
    file(CREATE_LINK ${PROJECT_SOURCE_DIR}/eval/benches/hl7core_bench ${CMAKE_BINARY_DIR}/python/hl7core_bench SYMBOLIC)
endif()
set(_stage_targets _core)
if(HL7CORE_BUILD_BENCH)
    list(APPEND _stage_targets _bench)
endif()
if(HL7CORE_BUILD_TESTS)
    list(APPEND _stage_targets _testing)
endif()
foreach(_t IN LISTS _stage_targets)
    set_target_properties(${_t} PROPERTIES LIBRARY_OUTPUT_DIRECTORY ${HL7CORE_PY_STAGE})
endforeach()
