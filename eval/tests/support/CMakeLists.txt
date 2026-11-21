# Test support (ISS-182): seeded synthetic fixture batches and their C shim. Not part of hl7core,
# hl7core_c or the install; hl7core_testing is built only when tests or the Python binding are.
# hl7core_source_root (source_root() only) is also linked by the benchmark runner (HL7CORE_BUILD_BENCH).
add_library(hl7core_source_root STATIC src/source_root.cpp)
target_include_directories(hl7core_source_root PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
set_target_properties(hl7core_source_root PROPERTIES POSITION_INDEPENDENT_CODE ON)
# The only compile command carrying the absolute source root (ccache hits in any tree location).
set_source_files_properties(src/source_root.cpp PROPERTIES COMPILE_DEFINITIONS HL7CORE_SOURCE_ROOT="${PROJECT_SOURCE_DIR}")

if(HL7CORE_BUILD_TESTS)
    add_library(hl7core_testing STATIC src/fixtures.cpp src/fixtures_c.cpp src/canonical.cpp)
    target_include_directories(hl7core_testing PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
    target_include_directories(hl7core_testing PRIVATE ${PROJECT_SOURCE_DIR}/cabi/src)   # fixtures_c.cpp: batch_internal.hpp (step-10 S4)
    target_link_libraries(hl7core_testing PUBLIC hl7core hl7core_source_root PRIVATE hl7core_c)
    set_target_properties(hl7core_testing PROPERTIES POSITION_INDEPENDENT_CODE ON)
endif()
