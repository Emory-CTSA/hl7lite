# ctest no_double_number_api (ISS-074, DES-034): the deprecated double number API must not compile under
# -Werror=deprecated-declarations, and the float / _f64 names must. Needs -DCXX= -DSTD= -DINCLUDES=a;b -DWORK=dir.
# frugal: verifies DES-034
set(prelude "#include <string_view>\n#include \"hl7core/text.hpp\"\nusing namespace hl7core;\nvoid f(std::string_view s, const Separators& sp, NumberCount& c) {\n")

function(try_compile_snippet name body expect_ok)
    file(WRITE ${WORK}/${name}.cpp "${prelude}${body}\n}\n")
    set(inc "")
    foreach(d IN LISTS INCLUDES)
        list(APPEND inc -I${d})
    endforeach()
    execute_process(COMMAND ${CXX} -std=${STD} -fsyntax-only -Werror=deprecated-declarations ${inc} ${WORK}/${name}.cpp
                    RESULT_VARIABLE rc OUTPUT_VARIABLE out ERROR_VARIABLE err)
    if(expect_ok AND NOT rc EQUAL 0)
        message(FATAL_ERROR "${name}: expected to compile, failed:\n${err}")
    endif()
    if(NOT expect_ok AND rc EQUAL 0)
        message(FATAL_ERROR "${name}: expected a deprecation error, but it compiled")
    endif()
    if(NOT expect_ok AND NOT err MATCHES "deprecated")
        message(FATAL_ERROR "${name}: failed, but not with a deprecation diagnostic:\n${err}")
    endif()
endfunction()

file(MAKE_DIRECTORY ${WORK})
try_compile_snippet(bad_decode_double "  double o[4]; decode_numbers(s, sp, o, 4, c);" FALSE)
try_compile_snippet(bad_for_each "  for_each_number(s, sp, [](double) {});" FALSE)
try_compile_snippet(good_float "  float o[4]; double d[4]; decode_numbers(s, sp, o, 4, c); decode_floats(s, sp, o, 4, c); decode_numbers_f64(s, sp, d, 4, c); for_each_number_f64(s, sp, [](double) {});" TRUE)
