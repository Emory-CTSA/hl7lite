// Parity net for the number decode (plan dynamic-dazzling-rivest, S1): for_each_number_f64 must equal split-then-parse
// (detail::for_each_number_split on parse_double): same doubles in the same order (bit patterns, so -0.0 and rounding
// are compared exactly), same parsed and bad counts. Every window variant (scalar, w16, w32, lock4, lock8) and the bulk API
// decode_numbers_f64 (full capacity, and capacity limits: stored prefix plus whole-text counts) is checked the same way.
// Each input is copied into an exact-size heap buffer, and each bulk output array is exact-size too, so a read past
// the last input byte or a write past capacity is an ASan finding.
#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <memory>
#include <random>
#include <string>
#include <vector>

#include "hl7core/parse/parsers/message.hpp"
#include "hl7core/parse/parsers/text.hpp"

using namespace hl7core;
using std::string;
using std::string_view;

namespace {

struct Result {
  std::vector<std::uint64_t> bits;
  NumberCounts c;
};

std::uint64_t bits_of(double v) {
  std::uint64_t u;
  std::memcpy(&u, &v, sizeof u);
  return u;
}

template <class Fn>
Result run(string_view s, const Separators& sp, Fn&& fn) {
  Result r;
  r.c = fn(s, sp, [&](double v) { r.bits.push_back(bits_of(v)); });
  return r;
}

struct Tally {
  std::size_t cases = 0, tokens_ok = 0, tokens_bad = 0, mismatches = 0;
  std::vector<string> samples;
};

string show(string_view s) {
  string o;
  for (const char ch : s) {
    const unsigned char c = static_cast<unsigned char>(ch);
    if (c >= 0x20 && c < 0x7F) o.push_back(ch);
    else {
      char b[8];
      std::snprintf(b, sizeof b, "\\x%02x", c);
      o += b;
    }
  }
  return o;
}

// One explicit window variant of number_walk_as through the callback sink.
template <detail::NumWin W>
Result run_win(string_view s, const Separators& sp) {
  Result r;
  auto f = [&](double v) { r.bits.push_back(bits_of(v)); };
  detail::CallSink<decltype(f)> sink{f};
  r.c = detail::number_walk_as<W>(s, sp, sink);
  return r;
}

// decode_numbers_f64 (or an explicit variant's array sink) into an exact-size heap array of `cap` doubles (an overrun is
// an ASan finding); returns the stored values and the counts, with `stored` checked against min(parsed, cap).
template <class Decode>
Result run_bulk(string_view s, const Separators& sp, std::size_t cap, bool& stored_ok, Decode&& decode) {
  const std::unique_ptr<double[]> out(new double[cap ? cap : 1]);
  Result r;
  const std::size_t stored = decode(s, sp, out.get(), cap, r.c);
  stored_ok = stored == std::min(r.c.parsed, cap);
  for (std::size_t i = 0; i < stored; ++i) r.bits.push_back(bits_of(out[i]));
  return r;
}

template <detail::NumWin W>
std::size_t decode_win(string_view s, const Separators& sp, double* out, std::size_t cap, NumberCounts& c) {
  detail::ArraySink sink{out, cap};
  c = detail::number_walk_as<W>(s, sp, sink);
  return sink.n;
}

// Runs the library, every window variant and the bulk API (full and limited capacity) against the reference on
// `text` (copied to an exact-size heap buffer, after `off` leading bytes: the text ends exactly at the allocation end,
// starting at a chosen alignment) and records any difference.
void check_case(const string& text, const Separators& sp, Tally& t, std::size_t off = 0) {
  const std::size_t n = text.size();
  const std::unique_ptr<char[]> buf(new char[off + n ? off + n : 1]);  // exact size: no slack for an over-read
  std::memset(buf.get(), '7', off);  // digits before the field: must not change any result (off 0: ASan left redzone)
  if (n) std::memcpy(buf.get() + off, text.data(), n);
  const string_view sv(buf.get() + off, n);
  const Result ref = run(sv, sp, [](string_view s, const Separators& x, auto&& f) { return detail::for_each_number_split(s, x, f); });
  ++t.cases;
  t.tokens_ok += ref.c.parsed;
  t.tokens_bad += ref.c.bad;
  const auto differs = [&](const Result& got, const char* name) {
    if (got.bits == ref.bits && got.c.parsed == ref.c.parsed && got.c.bad == ref.c.bad) return;
    ++t.mismatches;
    if (t.samples.size() < 5) {
      t.samples.push_back(string(name) + " text=[" + show(text) + "] rep=" + sp.rep + " comp=" + sp.comp + " got " +
                          std::to_string(got.c.parsed) + "/" + std::to_string(got.c.bad) + " ref " +
                          std::to_string(ref.c.parsed) + "/" + std::to_string(ref.c.bad));
    }
  };
  differs(run(sv, sp, [](string_view s, const Separators& x, auto&& f) { return for_each_number_f64(s, x, f); }), "for_each_number_f64");
  differs(run_win<detail::NumWin::scalar>(sv, sp), "scalar");
  differs(run_win<detail::NumWin::w16>(sv, sp), "w16");
  differs(run_win<detail::NumWin::w32>(sv, sp), "w32");
  differs(run_win<detail::NumWin::lock4>(sv, sp), "lock4");
  differs(run_win<detail::NumWin::lock8>(sv, sp), "lock8");
  bool ok = true;
  differs(run_bulk(sv, sp, ref.c.parsed, ok, decode_numbers_f64), "decode_numbers_f64");
  differs(run_bulk(sv, sp, ref.c.parsed, ok, decode_win<detail::NumWin::w16>), "bulk_w16");
  differs(run_bulk(sv, sp, ref.c.parsed, ok, decode_win<detail::NumWin::w32>), "bulk_w32");
  differs(run_bulk(sv, sp, ref.c.parsed, ok, decode_win<detail::NumWin::lock4>), "bulk_lock4");
  differs(run_bulk(sv, sp, ref.c.parsed, ok, decode_win<detail::NumWin::lock8>), "bulk_lock8");
  // Capacity limits: the stored prefix equals the reference prefix, the counts still cover the whole text.
  const std::size_t caps[] = {0, 1, ref.c.parsed / 2, ref.c.parsed ? ref.c.parsed - 1 : 0, ref.c.parsed + 3};
  for (const std::size_t cap : caps) {
    for (int v = 0; v < 2; ++v) {
      bool sok = true;
      Result got = v ? run_bulk(sv, sp, cap, sok, decode_win<detail::NumWin::w16>) : run_bulk(sv, sp, cap, sok, decode_numbers_f64);
      const std::size_t k = std::min(cap, ref.bits.size());
      const bool prefix = got.bits.size() == k && std::equal(got.bits.begin(), got.bits.end(), ref.bits.begin());
      if (!sok || !prefix) got.bits.push_back(~0ull);  // force a mismatch
      else got.bits = ref.bits;                         // prefix matched: compare the counts only
      ok = ok && sok;
      differs(got, v ? "bulk_w16_cap" : "decode_numbers_cap");
    }
  }
  if (!ok) ++t.mismatches;
}

void report(const char* name, const Tally& t) {
  for (const string& s : t.samples) UNSCOPED_INFO(s);
  CHECK(t.mismatches == 0);
  std::printf("simd_parity %-22s cases=%zu parsed=%zu bad=%zu mismatches=%zu\n", name, t.cases, t.tokens_ok, t.tokens_bad,
              t.mismatches);
}

// Separator pairs: the default, both orders of the usual characters, and a few others.
const Separators kSepPairs[] = {
    [] { Separators s; s.rep = '~'; s.comp = '^'; return s; }(),
    [] { Separators s; s.rep = '^'; s.comp = '~'; return s; }(),
    [] { Separators s; s.rep = '~'; s.comp = '&'; return s; }(),
    [] { Separators s; s.rep = '#'; s.comp = '^'; return s; }(),
};

string digits(std::mt19937_64& g, unsigned n, bool lead_nonzero = false) {
  string o;
  for (unsigned i = 0; i < n; ++i) o.push_back(static_cast<char>('0' + (i == 0 && lead_nonzero ? 1 + g() % 9 : g() % 10)));
  return o;
}

// One token of a random kind (valid, edge and junk shapes).
string random_token(std::mt19937_64& g) {
  switch (g() % 30) {
    case 0: return "";
    case 1: return digits(g, 1 + g() % 9);                     // 1-9 digits
    case 2: return digits(g, 1 + g() % 5, true);                // realistic short integers
    case 3: return "-" + digits(g, 1 + g() % 9);
    case 4: return "+" + digits(g, 1 + g() % 9);
    case 5: return string(1 + g() % 6, '0') + digits(g, 1 + g() % 6);  // leading zeros
    case 6: return digits(g, 15, true);
    case 7: return digits(g, 16, true);
    case 8: return digits(g, 17 + g() % 12, true);              // long mantissa
    case 9: return digits(g, 1 + g() % 4, true) + "." + digits(g, 1 + g() % 4);
    case 10: return "-" + digits(g, 1 + g() % 3, true) + "." + digits(g, 2);
    case 11: return digits(g, 1 + g() % 8) + "." + digits(g, 1 + g() % 8);   // up to 16 digits
    case 12: return digits(g, 1 + g() % 12) + "." + digits(g, 1 + g() % 12); // up to 24 digits
    case 13: return "." + digits(g, 1 + g() % 6);
    case 14: return digits(g, 1 + g() % 6) + ".";
    case 15: return digits(g, 1 + g() % 3) + "." + digits(g, 1 + g() % 3) + "." + digits(g, 1 + g() % 3);  // two dots
    case 16: return string(1 + g() % 3, '.');                  // ".", "..", "..."
    case 17: return digits(g, 1 + g() % 5, true) + (g() % 2 ? "e" : "E") + (g() % 2 ? "-" : "+") + digits(g, 1 + g() % 3);
    case 18: return digits(g, 1 + g() % 3, true) + "." + digits(g, 1 + g() % 3) + "e" + digits(g, 1 + g() % 2);
    case 19: return digits(g, 1 + g() % 3, true) + "e" + string(g() % 2 ? "999" : "");  // "1e", "1e999" (overflow)
    case 20: {
      static const char* junk[] = {"abc", "1a", "a1", "--1", "+-1", "-+1", "1-", "1+", " 1", "1 ", "12 34", "-", "+", "+.", "-.",
                                   "+.5", "-.5", "nan", "inf", "-inf", "0x10", "1,5", "1_0", "e5", "1e+", "++1", "\t7", "0e0"};
      return junk[g() % (sizeof junk / sizeof *junk)];
    }
    case 21: return string(1, static_cast<char>(1 + g() % 255)) + digits(g, g() % 4);  // arbitrary byte (not NUL)
    case 22: return digits(g, 1 + g() % 4) + static_cast<char>(' ' + g() % 90) + digits(g, g() % 4);  // junk inside
    case 23: return "0";
    case 24: return "-0";
    case 25: return "-0.0";
    case 26: return string(8 + g() % 8, '9');
    case 27: return digits(g, 1 + g() % 22, true) + "." + digits(g, 1 + g() % 3);  // 22+ fraction / sig edge
    case 28: return "0." + string(g() % 24, '0') + digits(g, 1 + g() % 4, true);   // tiny fractions, many zeros
    default: return digits(g, 1 + g() % 8);
  }
}

}  // namespace

// Every curated token alone and at every offset 0..40 behind a prefix of short tokens, in both separator orders and
// as the last token (ending exactly at the buffer end) or followed by more tokens: windows end mid-token.
// frugal: verifies REQ-034
// frugal: verifies DES-018
// frugal: verifies REQ-043
// frugal: verifies REQ-045
// frugal: verifies REQ-044
// frugal: verifies DES-024
TEST_CASE("simd parity: curated tokens at every window offset") {
  std::vector<string> toks = {"",    "0",      "1",         "9",        "12",       "123",       "1234",     "12345",
                              "123456", "1234567", "12345678", "123456789", "-1",       "-12345678", "+1",      "+123",
                              "007",    "00000000", "999999999999999", "9999999999999999", "123456789012345678", ".",
                              ".5",     "5.",     "..",        "1..2",     "1.2.3",    "-.5",       "+.5",     "-",
                              "+",      "1e5",    "1E-3",      "1.5e2",    "1e999",    "abc",       "1a",      "--1",
                              "12 34",  "3.14159", "-0.000123", "123456789.123456", "0.1",   "100.25",    "99999999.99999999"};
  Tally t;
  for (const Separators& sp : kSepPairs) {
    for (const string& tok : toks) {
      check_case(tok, sp, t);
      for (unsigned pre = 0; pre <= 40; ++pre) {
        string prefix;
        while (prefix.size() < pre) prefix += (prefix.empty() ? "" : string(1, sp.comp)) + string(1 + prefix.size() % 3, '7');
        prefix.resize(pre, '1');  // exactly `pre` bytes of digits/separators (may merge into one token: also a case)
        const string sep1(1, sp.rep), sep2(1, sp.comp);
        for (const string& s : {sep1, sep2}) {
          check_case(prefix + s + tok, sp, t);                        // token last, ends at the buffer end
          check_case(prefix + s + tok + s + "42", sp, t);             // token followed by another
          check_case(prefix + s + tok + s + tok, sp, t);              // twice
          check_case(prefix + s + tok + sep1 + sep2 + "5", sp, t);    // both separators in a row
          check_case(prefix + s + tok + sep2 + sep1 + "5", sp, t);
        }
      }
    }
  }
  report("curated", t);
}

// Runs of uniform-length tokens (the regime of waveform data): length 1..20, 1..90 tokens, both separators, signs.
// frugal: verifies REQ-034
// frugal: verifies DES-018
// frugal: verifies REQ-043
// frugal: verifies REQ-045
// frugal: verifies REQ-044
// frugal: verifies DES-024
TEST_CASE("simd parity: uniform-length runs") {
  std::mt19937_64 g(0xC0FFEE01u);
  Tally t;
  const unsigned lens[] = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 15, 16, 17, 20};
  for (const Separators& sp : kSepPairs) {
    for (const unsigned L : lens) {
      for (unsigned n = 1; n <= 90; n += (n < 12 ? 1 : 7)) {
        for (unsigned variant = 0; variant < 4; ++variant) {
          string s;
          for (unsigned i = 0; i < n; ++i) {
            if (i) s.push_back(variant & 1 ? sp.comp : sp.rep);
            if (variant & 2 && g() % 2) s.push_back('-');
            s += digits(g, L, L > 1);
          }
          check_case(s, sp, t);
        }
      }
    }
  }
  report("uniform_runs", t);
}

// Fields made of runs of one shape each (uniform length 1..10, optional sign, fixed-fraction decimal, junk), the shape
// changing mid-field after 1..40 tokens: every shape-specialized path must hand over to the next one or to the
// general path at the change, with the same values as the reference.
// frugal: verifies REQ-043
// frugal: verifies REQ-045
// frugal: verifies DES-024
TEST_CASE("simd parity: shape changes mid-field") {
  std::mt19937_64 g(0x5A4E0003u);
  Tally t;
  for (unsigned f = 0; f < 20000; ++f) {
    const Separators& sp = kSepPairs[g() % (sizeof kSepPairs / sizeof *kSepPairs)];
    string s;
    for (unsigned runs = 1 + g() % 5; runs; --runs) {
      const unsigned kind = g() % 6, L = 1 + g() % 10, n = 1 + g() % 40, frac = 1 + g() % 3;
      for (unsigned i = 0; i < n; ++i) {
        if (!s.empty()) s.push_back(g() % 4 ? sp.rep : sp.comp);
        switch (kind) {
          case 0: s += digits(g, L, L > 1); break;                                   // uniform unsigned
          case 1: s += "-" + digits(g, L, L > 1); break;                             // uniform negative
          case 2: s += (g() % 2 ? "-" : "") + digits(g, L, L > 1); break;            // mixed sign, uniform digits
          case 3: s += digits(g, 1 + L % 4, true) + "." + digits(g, frac); break;    // fixed-fraction decimal
          case 4: s += (g() % 3 ? "+" : "") + digits(g, 1 + g() % L, false); break;  // varying length, '+'
          default: s += random_token(g); break;                                      // anything
        }
      }
    }
    check_case(s, sp, t);
  }
  report("shape_changes", t);
}

// A uniform run (length L, optional sign) with one deviating token at index d around the group, sniff and window
// boundaries (3..5, 7..9, 15..17, 31..33), then the run going on: the deviation must hand over exactly there.
// frugal: verifies REQ-043
// frugal: verifies REQ-045
// frugal: verifies DES-024
TEST_CASE("simd parity: deviating token at sniff boundaries") {
  std::mt19937_64 g(0xB0DA0004u);
  Tally t;
  const char* devs[] = {"1.5", "-", "123456789", "12a", "", "+7", "-0", "99999", "1e3", "7"};
  const unsigned at[] = {0, 1, 3, 4, 5, 7, 8, 9, 15, 16, 17, 31, 32, 33};
  for (const Separators& sp : kSepPairs) {
    for (unsigned L = 1; L <= 8; ++L) {
      for (const unsigned d : at) {
        for (const char* dv : devs) {
          for (unsigned sign = 0; sign < 2; ++sign) {
            string s;
            for (unsigned i = 0; i < 48; ++i) {
              if (i) s.push_back(i % 5 ? sp.rep : sp.comp);
              if (i == d) s += dv;
              else s += (sign ? "-" : "") + digits(g, L, L > 1);
            }
            check_case(s, sp, t);
            check_case(s.substr(0, s.size() / 2), sp, t);  // ends mid-run at the buffer end
          }
        }
      }
    }
  }
  report("boundary_deviation", t);
}

// Shape-locked kernels (S2b): uniform runs of every length L 1..8 (sign included), no sign, '-' or '+' at every token
// start, one separator per field (so the lock engages), 1..80 tokens (every tail size), cut to every byte length up to
// 80 (ending mid-token) and placed at every start offset 0..31 of an exact-size buffer.
// frugal: verifies REQ-043
// frugal: verifies REQ-045
// frugal: verifies DES-026
TEST_CASE("simd parity: locked uniform runs, tails and offsets") {
  std::mt19937_64 g(0x10C40001u);
  Tally t;
  const char signs[] = {0, '-', '+'};
  for (const Separators& sp : kSepPairs) {
    for (unsigned L = 1; L <= 8; ++L) {
      for (const char sg : signs) {
        if (sg && L == 1) continue;
        for (const char sep : {sp.rep, sp.comp}) {
          string s;
          for (unsigned i = 0; i < 80; ++i) {
            if (i) s.push_back(sep);
            if (sg) s.push_back(sg);
            s += digits(g, sg ? L - 1 : L, L > 2);
          }
          for (unsigned n = 1; n <= 80; ++n) check_case(s.substr(0, n * (L + 1) - 1), sp, t);  // n whole tokens
          for (unsigned len = 1; len <= 80; ++len) check_case(s.substr(0, len), sp, t, len % 32);
          for (unsigned off = 0; off < 32; ++off) check_case(s.substr(0, 40 + off), sp, t, off);
        }
      }
    }
  }
  report("locked_runs", t);
}

// A locked run (L 1..8, no sign or '-', one separator) with one deviating token at every index 0..40 (group and sniff
// boundaries of 4- and 8-token groups), then the run going on: the lock must hand over exactly there and re-lock.
// Deviations: decimal, lone sign, 9+ digits, junk, empty token, other sign, -0, other length, the other separator.
// frugal: verifies REQ-043
// frugal: verifies REQ-045
// frugal: verifies DES-026
TEST_CASE("simd parity: locked run with a deviating token at every index") {
  std::mt19937_64 g(0x10C40002u);
  Tally t;
  const char* devs[] = {"1.5", "-", "+", "123456789", "1234567890123", "12a4", "", "+7", "-0", "7", "99999", "-1234567"};
  for (const Separators& sp : kSepPairs) {
    for (unsigned L = 1; L <= 8; ++L) {
      for (unsigned sign = 0; sign < 2; ++sign) {
        if (sign && L == 1) continue;
        for (unsigned d = 0; d <= 40; ++d) {
          for (unsigned k = 0; k <= sizeof devs / sizeof *devs; ++k) {  // k == size: the other separator before d
            string s;
            for (unsigned i = 0; i < 72; ++i) {
              if (i) s.push_back(k == sizeof devs / sizeof *devs && i == d ? sp.comp : sp.rep);
              if (i == d && k < sizeof devs / sizeof *devs) s += devs[k];
              else s += (sign ? "-" : "") + digits(g, sign ? L - 1 : L, L > 2);
            }
            check_case(s, sp, t);
          }
        }
      }
    }
  }
  report("locked_deviation", t);
}

// Per-token sign shapes (REQ-059): fixed-width tokens whose first byte is '+' or '-' chosen per token (L 2..8, sign included), 1..80
// tokens (every tail size), cut to every byte length (ending mid-token) at every start offset, each token position replaced once by a
// deviation (no sign, 9+ digits, decimal, junk, empty, other length, other separator), and blocks of a pm shape between other shapes.
// frugal: verifies REQ-043
// frugal: verifies REQ-045
// frugal: verifies REQ-059
// frugal: verifies DES-026
TEST_CASE("simd parity: locked per-token sign shapes") {
  std::mt19937_64 g(0x10C40004u);
  Tally t;
  const auto pm_tok = [&](unsigned L) { return string(1, g() % 2 ? '-' : '+') + digits(g, L - 1, L > 2); };
  for (const Separators& sp : kSepPairs) {
    for (unsigned L = 2; L <= 8; ++L) {
      for (const char sep : {sp.rep, sp.comp}) {
        string s;
        for (unsigned i = 0; i < 80; ++i) {
          if (i) s.push_back(sep);
          s += pm_tok(L);
        }
        for (unsigned n = 1; n <= 80; ++n) check_case(s.substr(0, n * (L + 1) - 1), sp, t);
        for (unsigned len = 1; len <= 80; ++len) check_case(s.substr(0, len), sp, t, len % 32);
        for (unsigned off = 0; off < 32; ++off) check_case(s.substr(0, 40 + off), sp, t, off);
      }
      const char* devs[] = {"7", "12", "1.5", "-", "+", "123456789", "12a4", "", "-0", "--1", "+-1"};
      for (unsigned d = 0; d <= 40; d += 1 + d / 12) {
        for (unsigned k = 0; k <= sizeof devs / sizeof *devs; ++k) {  // k == size: a token of another length
          string s;
          for (unsigned i = 0; i < 72; ++i) {
            if (i) s.push_back(sp.rep);
            if (i == d) s += k < sizeof devs / sizeof *devs ? string(devs[k]) : pm_tok(L == 8 ? 5 : L + 1);
            else s += pm_tok(L);
          }
          check_case(s, sp, t);
        }
      }
    }
  }
  for (unsigned f = 0; f < 6000; ++f) {  // pm blocks between locked shapes of other kinds and non-lockable tokens
    const Separators& sp = kSepPairs[g() % (sizeof kSepPairs / sizeof *kSepPairs)];
    string s;
    for (unsigned blocks = 2 + g() % 6; blocks; --blocks) {
      const unsigned kind = g() % 4, L = 2 + g() % 7, n = 1 + g() % 40;
      for (unsigned i = 0; i < n; ++i) {
        if (!s.empty()) s.push_back(sp.rep);
        if (kind <= 1) s += pm_tok(L);
        else if (kind == 2) s += (g() % 2 ? "-" : "") + digits(g, L - 1, true);
        else s += random_token(g);
      }
    }
    check_case(s, sp, t, g() % 32);
  }
  report("locked_pm", t);
}

// Decimal shapes (REQ-043, DES-029): fixed-width tokens [sign]digits '.' digits with the dot at byte K of every token (L 3..8, sign
// counted, K 0..L-1 so the unlockable dot positions are covered; fraction lengths 0..6), no sign / '-' / '+' / per-token '+'|'-', 1..40
// tokens (every tail size), cut to every few byte lengths at several start offsets, each token position replaced once by a deviation (second
// dot, junk, integer, exponent, empty, no digit after the dot, 9+ digits, other length, other separator), uniform runs of the shapes the
// lock declines (7 fraction digits, dot first or last), and random blocks of decimal shapes between other kinds.
// frugal: verifies REQ-043
// frugal: verifies REQ-045
// frugal: verifies DES-029
TEST_CASE("simd parity: locked decimal shapes") {
  std::mt19937_64 g(0x10C40005u);
  Tally t;
  const auto tok = [&](unsigned L, unsigned K, int mode) {  // mode 0 none, 1 '-', 2 '+', 3 '+' or '-' per token
    string s = mode == 1 ? "-" : mode == 2 ? "+" : mode == 3 ? string(1, g() % 2 ? '-' : '+') : "";
    for (unsigned i = static_cast<unsigned>(s.size()); i < L; ++i) s.push_back(i == K ? '.' : static_cast<char>('0' + g() % 10));
    return s;
  };
  const auto run_of = [&](unsigned L, unsigned K, int mode, char sep, unsigned n) {
    string s;
    for (unsigned i = 0; i < n; ++i) {
      if (i) s.push_back(sep);
      s += tok(L, K, mode);
    }
    return s;
  };
  for (const Separators* sp : {&kSepPairs[0], &kSepPairs[3]})
    for (unsigned L = 3; L <= 8; ++L)
      for (unsigned K = 0; K < L; ++K)
        for (int mode = 0; mode < 4; ++mode) {
          const string s = run_of(L, K, mode, sp->rep, 80);
          for (unsigned n = 1; n <= 40; ++n) check_case(s.substr(0, n * (L + 1) - 1), *sp, t);
          for (unsigned len = 1; len <= 80; len += 3) check_case(s.substr(0, len), *sp, t, len % 32);
          for (unsigned off = 0; off < 32; off += 5) check_case(s.substr(0, 40 + off), *sp, t, off);
          if (K < 1 || K + 2 > L || (mode && K < 2)) continue;  // the dot positions the lock takes: deviations
          const char* devs[] = {"7", "1.5", "12.3.4", "1e5", "-", "", "123456789.5", "1.", ".5", "12a.4", "-1.5", "+1.5", "0.0", "-0.0", "1..5"};
          for (unsigned d = 0; d <= 40; d += 1 + d / 12)
            for (unsigned k = 0; k <= sizeof devs / sizeof *devs + 1; ++k) {  // k == size: another length; size + 1: another separator
              string f;
              for (unsigned i = 0; i < 72; ++i) {
                if (i) f.push_back(i == d && k == sizeof devs / sizeof *devs + 1 ? sp->comp : sp->rep);
                if (i == d && k < sizeof devs / sizeof *devs) f += devs[k];
                else if (i == d && k == sizeof devs / sizeof *devs) f += tok(L == 8 ? 6 : L + 1, K, mode == 3 ? 1 : mode);
                else f += tok(L, K, mode);
              }
              check_case(f, *sp, t);
            }
        }
  for (const char* shape : {"0.1234567", "12.1234567", "1.1234567", "-0.1234567", ".1234567", "1234567.", "0.0000001", "-0.000001", "0000.5", "00.000"}) {
    string s;
    for (unsigned i = 0; i < 60; ++i) s += (i ? "~" : "") + string(shape);
    for (unsigned n : {1u, 3u, 7u, 20u, 60u}) check_case(s.substr(0, n * (string(shape).size() + 1) - 1), kSepPairs[0], t);
  }
  for (unsigned f = 0; f < 6000; ++f) {  // decimal blocks between locked shapes of other kinds and non-lockable tokens
    const Separators& sp = kSepPairs[g() % (sizeof kSepPairs / sizeof *kSepPairs)];
    const char sep = g() % 2 ? sp.rep : sp.comp;
    string s;
    for (unsigned blocks = 2 + g() % 6; blocks; --blocks) {
      const unsigned kind = g() % 6, L = 4 + g() % 5, n = 1 + g() % 40;
      const int mode = static_cast<int>(g() % 4);
      const unsigned K = (mode ? 2 : 1) + g() % (L - (mode ? 3 : 2));  // lockable dot position (1 <= K <= L - 2, K >= 2 behind a sign)
      for (unsigned i = 0; i < n; ++i) {
        if (!s.empty()) s.push_back(sep);
        if (kind <= 2) s += tok(L, K, mode);
        else if (kind == 3) s += digits(g, 1 + g() % 6, true);
        else if (kind == 4) s += (g() % 2 ? "-" : "") + digits(g, 1 + g() % 3, true) + "." + digits(g, 1 + g() % 4);
        else s += random_token(g);
      }
    }
    check_case(s, sp, t, g() % 32);
  }
  report("locked_decimals", t);
}

// Fields whose shape changes several times: blocks of 1..40 tokens of one locked shape (L 1..8, no sign / '-' / '+')
// or of a non-lockable kind (mixed lengths, decimals, junk), one separator per field.
// frugal: verifies REQ-043
// frugal: verifies REQ-045
// frugal: verifies DES-026
TEST_CASE("simd parity: locked shapes changing mid-field") {
  std::mt19937_64 g(0x10C40003u);
  Tally t;
  for (unsigned f = 0; f < 20000; ++f) {
    const Separators& sp = kSepPairs[g() % (sizeof kSepPairs / sizeof *kSepPairs)];
    const char sep = g() % 2 ? sp.rep : sp.comp;
    string s;
    for (unsigned blocks = 2 + g() % 6; blocks; --blocks) {
      const unsigned kind = g() % 8, L = 1 + g() % 8, n = 1 + g() % 40;
      const char sg = kind == 1 && L > 1 ? '-' : kind == 2 && L > 1 ? '+' : 0;
      for (unsigned i = 0; i < n; ++i) {
        if (!s.empty()) s.push_back(sep);
        if (kind <= 4) {  // locked shapes, the most common
          if (sg) s.push_back(sg);
          s += digits(g, sg ? L - 1 : L, L > 2);
        } else if (kind == 5) {
          s += digits(g, 1 + g() % 8, true);
        } else if (kind == 6) {
          s += digits(g, 1 + g() % 3, true) + "." + digits(g, 2);
        } else {
          s += random_token(g);
        }
      }
    }
    check_case(s, sp, t, g() % 32);
  }
  report("locked_shape_changes", t);
}

// Randomized fields: random token kinds joined by random separators (either one, runs of them, leading and trailing).
// frugal: verifies REQ-034
// frugal: verifies DES-018
// frugal: verifies REQ-043
// frugal: verifies REQ-045
// frugal: verifies REQ-044
// frugal: verifies DES-024
TEST_CASE("simd parity: randomized fields") {
  std::mt19937_64 g(0x5EEDF00Du);
  Tally t;
  constexpr unsigned kFields = 120000;
  for (unsigned i = 0; i < kFields; ++i) {
    const Separators& sp = kSepPairs[g() % (sizeof kSepPairs / sizeof *kSepPairs)];
    const unsigned ntok = g() % 4 == 0 ? g() % 3 : g() % 70;  // short fields (no window) and long ones
    string s;
    if (g() % 16 == 0) s.push_back(g() % 2 ? sp.rep : sp.comp);
    for (unsigned k = 0; k < ntok; ++k) {
      if (k) {
        s.push_back(g() % 2 ? sp.rep : sp.comp);
        if (g() % 12 == 0) s.push_back(g() % 2 ? sp.rep : sp.comp);  // empty token between
      }
      s += random_token(g);
    }
    if (g() % 16 == 0) s.push_back(g() % 2 ? sp.rep : sp.comp);
    check_case(s, sp, t);
  }
  report("randomized", t);
}

// A separator that is itself a number character takes the split-first path; it must still agree.
// frugal: verifies REQ-034
// frugal: verifies DES-018
// frugal: verifies REQ-043
// frugal: verifies REQ-045
// frugal: verifies REQ-044
// frugal: verifies DES-024
TEST_CASE("simd parity: number characters as separators") {
  std::mt19937_64 g(0xABCD0002u);
  Tally t;
  const char seps[] = {'-', '+', '.', '5'};
  for (const char a : seps) {
    for (const char b : {'~', '^', '-', '.'}) {
      Separators sp;
      sp.rep = a;
      sp.comp = b;
      for (unsigned i = 0; i < 300; ++i) {
        string s;
        for (unsigned k = g() % 40; k; --k) s += random_token(g) + string(1, g() % 2 ? a : b);
        check_case(s, sp, t);
      }
    }
  }
  report("number_char_seps", t);
}

// The build's -march tier is the one compiled (every build type), and HL7CORE_FORCE_SCALAR turns off every vector tier
// (HL7CORE_HAVE_SSE2 gates the SSE2 list_gaps in extract.cpp too).
// frugal: verifies ISS-291, REQ-065
TEST_CASE("simd tier: -march and FORCE_SCALAR reach the compiled tier") {
  [[maybe_unused]] const std::string march = HL7CORE_TEST_MARCH;
#if defined(HL7CORE_FORCE_SCALAR)
#if defined(HL7CORE_HAVE_SSE2) || defined(HL7CORE_HAVE_AVX2)
  FAIL("FORCE_SCALAR build defines a vector tier macro");
#endif
  SUCCEED("scalar build: no vector tier macro");
#else
  const bool avx2 =
#if defined(HL7CORE_HAVE_AVX2)
      true;
#else
      false;
#endif
  if (march == "x86-64-v3") CHECK(avx2);
  if (march == "x86-64") CHECK_FALSE(avx2);
#endif
}
