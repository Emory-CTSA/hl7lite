# digit_stats: digit statistics of the numeric tokens of a corpus (ISS-346; was hl7core_runner --digit-stats). HL7CORE_BUILD_BENCH.
add_executable(digit_stats digit_stats.cpp)
target_link_libraries(digit_stats PRIVATE hl7core hl7core_io hl7core_split)
