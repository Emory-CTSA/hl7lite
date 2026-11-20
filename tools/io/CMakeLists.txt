# MappedFile (step-10 S7, owner Q3): file input for tools, tests and benchmarks; not part of libhl7core or its install set.
add_library(hl7core_io STATIC mapped_file.cpp)
target_include_directories(hl7core_io PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_compile_features(hl7core_io PUBLIC cxx_std_20)

# Record splitting and message framing (ISS-409): test, tool and benchmark support, not part of libhl7core. PUBLIC hl7core for
# kernels/simd.hpp (HL7CORE_HAVE_AVX2, HL7CORE_FORCE_SCALAR). Built only where hl7core_io is (the wheel build never compiles it).
add_library(hl7core_split STATIC split.cpp)
target_include_directories(hl7core_split PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(hl7core_split PUBLIC hl7core)
set_target_properties(hl7core_split PROPERTIES POSITION_INDEPENDENT_CODE ON)
target_compile_definitions(hl7core_split PRIVATE HL7CORE_KJUMP=${HL7CORE_KJUMP_VALUE})   # ISS-410: calibrated at configure time (cmake/Calibrate.cmake)
