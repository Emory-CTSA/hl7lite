# ctest bench_py_c_only (ISS-289, CON-011): bindings/python/src/bench.cpp includes no hl7core C++ header. Needs -DFILE=path.
# frugal: verifies ISS-289
file(STRINGS ${FILE} lines REGEX "^[ \t]*#[ \t]*include[ \t]*\"hl7core/[^\"]*\\.hpp\"")
if(lines)
    message(FATAL_ERROR "bench.cpp includes C++ headers of hl7core: ${lines}")
endif()
