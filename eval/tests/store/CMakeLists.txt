# hl7store tests (REQ-084): built only with HL7CORE_BUILD_STORE (and tests on), from tools/store/CMakeLists.txt. One ctest entry per
# TEST_CASE, prefix store: (hl7core_catch_tests, core/CMakeLists.txt). The SQLite case forks a writer process.
# frugal: verifies REQ-084
find_package(Catch2 3 REQUIRED)
find_package(Threads REQUIRED)
add_executable(hl7store_tests adt_store_test.cpp)
target_link_libraries(hl7store_tests PRIVATE hl7store hl7core_c hl7core hl7core_testing Catch2::Catch2WithMain Threads::Threads)   # hl7core_c: the C face test
target_compile_definitions(hl7store_tests PRIVATE HL7STORE_TEST_DIR="${CMAKE_CURRENT_BINARY_DIR}")   # the database files
include(Catch)
# core/CMakeLists.txt sets this in its own directory scope; tools/store is added from the top level
set(HL7CORE_CTEST_NAMES_SCRIPT ${PROJECT_SOURCE_DIR}/eval/tests/core/ctest_names.cmake)
hl7core_catch_tests(hl7store_tests "store:")
