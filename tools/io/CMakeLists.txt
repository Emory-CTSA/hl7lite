# MappedFile (step-10 S7, owner Q3): file input for tools, tests and benchmarks; not part of libhl7core or its install set.
add_library(hl7core_io STATIC mapped_file.cpp)
target_include_directories(hl7core_io PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_compile_features(hl7core_io PUBLIC cxx_std_20)
