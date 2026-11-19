// C++ reference writer: canon_dump KIND SEED OUTFILE -> writes canonical text, prints "<kind> <seed> <digest>".
// Used by ctest to compare byte-for-byte with the plain-C program (REQ-035).
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <string>

#include "hl7core/canonical.hpp"
#include "hl7core/testing/fixtures.hpp"

// frugal: verifies REQ-035
// frugal: verifies ISS-182
int main(int argc, char** argv) {
  if (argc != 4) {
    std::fputs("usage: canon_dump KIND SEED OUTFILE\n", stderr);
    return 2;
  }
  int kind = -1;
  for (int i = 0; i < HL7C_RECORD_COUNT; ++i)
    if (std::strcmp(hl7core::schema::kinds[i].name, argv[1]) == 0) kind = i;
  if (kind < 0) {
    std::fputs("canon_dump: unknown kind\n", stderr);
    return 2;
  }
  const auto seed = std::strtoull(argv[2], nullptr, 10);
  std::string text;
  hl7core::write_canonical(hl7core::fixture_batch(kind, seed), text);
  std::ofstream(argv[3], std::ios::binary) << text;
  std::printf("%s %s %s\n", argv[1], argv[2], hl7core::digest_hex(hl7core::fnv1a64(text)).c_str());
  return 0;
}
