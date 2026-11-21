# Test support (ISS-182): seeded synthetic fixture batches and their C shim. Not part of hl7core,
# hl7core_c or the install; built only when tests or the Python binding are.
add_library(hl7core_testing STATIC src/fixtures.cpp src/fixtures_c.cpp src/canonical.cpp src/source_root.cpp)
target_include_directories(hl7core_testing PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_include_directories(hl7core_testing PRIVATE ${PROJECT_SOURCE_DIR}/cabi/src)   # fixtures_c.cpp: batch_internal.hpp (step-10 S4)
target_link_libraries(hl7core_testing PUBLIC hl7core PRIVATE hl7core_c)
set_target_properties(hl7core_testing PROPERTIES POSITION_INDEPENDENT_CODE ON)
# The only compile command carrying the absolute source root (ccache hits in any tree location).
set_source_files_properties(src/source_root.cpp PROPERTIES COMPILE_DEFINITIONS HL7CORE_SOURCE_ROOT="${PROJECT_SOURCE_DIR}")
