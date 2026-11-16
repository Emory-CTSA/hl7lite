# ctest no_double_number_api (ISS-074, ISS-198, DES-034): the double number API (the f64 engine and its forwarders) is
# not deprecated: every name must compile warning-free (-Werror=deprecated-declarations). Needs -DCXX= -DSTD= -DINCLUDES=a;b -DWORK=dir.
# frugal: verifies DES-034
set(prelude "#include <string_view>\n#include \"hl7core/text.hpp\"\nusing namespace hl7core;\nvoid f(std::string_view s, const Separators& sp, NumberCounts& c) {\n")

function(try_compile_snippet name body)
    file(WRITE ${WORK}/${name}.cpp "${prelude}${body}\n}\n")
    set(inc "")
    foreach(d IN LISTS INCLUDES)
        list(APPEND inc -I${d})
    endforeach()
    execute_process(COMMAND ${CXX} -std=${STD} -fsyntax-only -Werror=deprecated-declarations ${inc} ${WORK}/${name}.cpp
                    RESULT_VARIABLE rc OUTPUT_VARIABLE out ERROR_VARIABLE err)
    if(NOT rc EQUAL 0)
        message(FATAL_ERROR "${name}: expected to compile, failed:\n${err}")
    endif()
endfunction()

file(MAKE_DIRECTORY ${WORK})
try_compile_snippet(decode_double "  double o[4]; decode_numbers(s, sp, o, 4, c);")
try_compile_snippet(for_each "  for_each_number(s, sp, [](double) {});")
try_compile_snippet(good_float "  float o[4]; double d[4]; decode_numbers(s, sp, o, 4, c); decode_floats(s, sp, o, 4, c); decode_numbers_f64(s, sp, d, 4, c); for_each_number_f64(s, sp, [](double) {});")
