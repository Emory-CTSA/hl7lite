# Benchmark / diagnostic scan hooks (ISS-184): hl7c_scan_messages / hl7c_scan_buffer over the public C++ parse API. Not part of
# hl7core or hl7core_c and not installed; built only for the bench runner, the tests or the Python binding.
add_library(hl7core_bench_c STATIC src/scan.cpp src/eq.cpp)
target_include_directories(hl7core_bench_c PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(hl7core_bench_c PUBLIC hl7core hl7core_c hl7core_split)
set_target_properties(hl7core_bench_c PROPERTIES POSITION_INDEPENDENT_CODE ON)
if(HL7CORE_BUILD_TESTS)
    find_package(Catch2 3 REQUIRED)
    include(Catch)
    add_executable(hl7core_bench_c_tests tests/scan_test.cpp tests/eq_test.cpp)
    target_link_libraries(hl7core_bench_c_tests PRIVATE hl7core_bench_c Catch2::Catch2WithMain)
    target_compile_definitions(hl7core_bench_c_tests PRIVATE HL7CORE_FIXTURES_DIR="${PROJECT_SOURCE_DIR}/eval/tests/fixtures"
                           HL7CORE_BENCH_DIR="${PROJECT_SOURCE_DIR}/eval/benches"
                           HL7CORE_BENCH_CORPUS_DIR="${PROJECT_SOURCE_DIR}/eval/benches/corpus")
    hl7core_catch_tests(hl7core_bench_c_tests "scan:")
    # ISS-289: the Python _bench glue binds the C entry points only
    add_test(NAME bench_py_c_only
        COMMAND ${CMAKE_COMMAND} -DFILE=${PROJECT_SOURCE_DIR}/bindings/python/src/bench.cpp -P ${CMAKE_CURRENT_SOURCE_DIR}/tests/bench_py_c_only.cmake)   # frugal: implements ISS-248
endif()
