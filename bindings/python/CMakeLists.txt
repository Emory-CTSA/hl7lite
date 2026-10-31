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
# ISS-182: fixture_batch lives in hl7core._testing, built only with the tests; not installed.
if(HL7CORE_BUILD_TESTS)
    pybind11_add_module(_testing src/testing.cpp)
    target_link_libraries(_testing PRIVATE hl7core_testing hl7core_c)
    target_include_directories(_testing PRIVATE src)
endif()
# ISS-184: scan / scan_one / scan_buffer live in hl7core._bench (bench component hl7core_bench_c); not installed.
pybind11_add_module(_bench src/bench.cpp)
target_link_libraries(_bench PRIVATE hl7core_bench_c)
target_include_directories(_bench PRIVATE src)
