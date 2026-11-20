// Runtime check of the ISA this build was compiled for (ISS-406): a binary built with -march=x86-64-v3 raises SIGILL on an older CPU;
// the C handle constructors call isa_error() first and return a clear error instead.
// frugal: ISS-406
#pragma once

#include <cstdint>

namespace hl7core {

// The level the compiler flags demand, from the compiler's own macros (-march=...), highest first. Not HL7CORE_HAVE_*: those
// are switched off by HL7CORE_FORCE_SCALAR, but the compiler still emits the flagged instructions.
enum class IsaLevel : std::uint8_t { baseline, v2, v3 };

inline constexpr IsaLevel kBuildIsa =
#if defined(__AVX2__)
    IsaLevel::v3;
#elif defined(__SSE4_2__)
    IsaLevel::v2;
#else
    IsaLevel::baseline;
#endif

// Whether this CPU runs code built for `level` (always true off x86 or for the baseline).
inline bool cpu_has(IsaLevel level) {
#if defined(__x86_64__) || defined(__i386__)
  __builtin_cpu_init();
  switch (level) {
    case IsaLevel::v3: return __builtin_cpu_supports("avx2");
    case IsaLevel::v2: return __builtin_cpu_supports("sse4.2");
    case IsaLevel::baseline: return true;
  }
#endif
  (void)level;
  return true;
}

// nullptr when `has` (default: this CPU) covers `need` (default: the build's level), else the message. `need` and `has` are
// parameters so a test can force a level without an old CPU.
inline const char* isa_error(IsaLevel need = kBuildIsa, bool (*has)(IsaLevel) = cpu_has) {
  if (need == IsaLevel::baseline || has(need)) return nullptr;
  return need == IsaLevel::v3 ? "needs x86-64-v3 (AVX2)" : "needs x86-64-v2 (SSE4.2)";
}

}  // namespace hl7core
