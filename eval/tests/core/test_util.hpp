// Shared helpers for the parser tests: synthetic sample messages and fixture file reading.
#pragma once

#include <fstream>
#include "hl7core/testing/source_root.hpp"
#include <iterator>
#include <string>
#include <vector>

#include "hl7core/io/split.hpp"

namespace testutil {

inline std::string read_fixture(const char* name) {
  std::ifstream f(std::string(HL7CORE_FIXTURES_DIR) + "/" + name, std::ios::binary);
  return std::string(std::istreambuf_iterator<char>(f), {});
}

inline std::string read_text(const std::string& path) {
  std::ifstream f(path, std::ios::binary);
  return std::string(std::istreambuf_iterator<char>(f), {});
}

inline std::vector<std::string> fixture_records(const char* name) {
  const std::string data = read_fixture(name);
  std::vector<std::string> out;
  hl7core::RecordSplitter sp(data);
  std::string_view r;
  while (sp.next(r)) out.emplace_back(r);
  return out;
}

inline const char* const kFixtureFiles[] = {"adt.hl7", "alarm.hl7", "corpus_crlf.hl7", "corpus_lf.hl7",
                                            "lab.hl7", "repeats.hl7", "vitals.hl7",     "waveform.hl7"};

// Synthetic messages covering terminator styles, empty fields, repetitions and escapes.
inline std::vector<std::string> samples() {
  return {
      "MSH|^~\\&|A|B|C|D|20240101||ORU^R01|1|P|2.3\rPID|1||X1\rOBX|1|NM|X||1.5~2.5^3",
      "MSH|^~\\&|A|B|C|D|20240101||ORU^R01|2|P|2.3\r\nPID|1||X2\r\nOBX|1|NM|X||7\r\n",
      "MSH|^~\\&|A\nPID|1\n\nOBX|1|ST|x||a\\F\\b\\.br\\c\\X41\\\r",
      "MSH|#*~\\&|A|B\rPID|1||X#Y*Z",
      "MSH|^~\\|A|B|C",
      "MSH|^~\\&|\r\r\rPID||||\rZZZ\rEVN|",
      "MSH|^~\\&||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||||",
  };
}

}  // namespace testutil
