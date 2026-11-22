// The profile regex matcher (core/parse/sites/matcher.hpp) against libstdc++ std::regex, the engine it replaces (ISS-392).
// std::regex appears only here, as the oracle.
#include <catch2/catch_test_macros.hpp>
#include "hl7core/testing/source_root.hpp"

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <random>
#include <regex>
#include <string>
#include <utility>
#include <vector>

#include "matcher.hpp"

using std::string;
namespace rx = hl7core::rx;

namespace {

// Oracle inputs stay short: the libstdc++ executor backtracks recursively, exponentially on some generated patterns.
constexpr int kGenPatterns = 3000;       // generated patterns
constexpr int kGenInputs = 24;           // random inputs per generated pattern
constexpr std::size_t kGenInputMax = 8;  // bytes per generated input
constexpr int kMutations = 4000;         // mutated patterns
constexpr int kFixedInputs = 60;         // random inputs per shipped pattern
constexpr std::size_t kFixedInputMax = 24;
constexpr int kMaxReported = 12;         // mismatches printed

// Every pattern profiles, fixtures and tests use today (plan section 0).
const std::vector<string> kShipped = {
    "-..$", "[A-Z]+(\\d{3})$", "^((?:ER|PA)[A-Za-z]*)\\d{2}(-?)01$", "^(([^-]*)-[^-]*-CART)-", "^(?:CV.?|ICU)$",
    "^(?:CV.|ICU)[^ ]", "^(?:ER|PA)", "^([A-Za-z]\\d)\\d{2}(-01)?$", "^([^-]*)-([^-]*)-([^-]*)$",
    "^([^-]*)-(\\d\\d[^-]*)-([^-]*)$", "^NICU.*-0[12]$", "^NICU.*[AB]$", "^PICU L(.*)$", "^PICU L(..)$", "^[A-Z]\\d{3}$",
    "^[A-Za-z]\\d..", "^[^-]*--[^-]*$", "^[^-]*-\\d-[^-]*$", "\\d[A-Za-z]$", "\\d{2}$", "\\d{1,2}$",
    "^(([^-]+)-[^-]+-CART)(?:-.*)?$", "^(410[78])-(\\d)$", "^(410[78])-(\\d{1,2})$", "^([^-]+)-([^-]+)-([^-]+)$",
    "^([^-]+)-(\\d\\d[^-]*)-([^-]+)$", "^[A-Z]\\d{3}(?:-01)?$", "^a.c$", "b", "^B", "^a\\^b$", "^(\\d+)-(\\w+)$",
    "^(a)(b)?$", "^(.)(.)$", "^(\\w)(\\w)$", "(\\d+)-(\\d+)", "\\d+", "^(.).*$", "^(x)$", "^(x)(y)$", "-(.*)$", "^(a)$"};

const std::vector<string> kFormats = {"??", "$2:$1", "#", "$1", "$&", "$$", "$`", "$'", "$12", "$", "$x", "<$0>", "$01$9"};

const std::vector<string> kBeds = {"ER01-01", "PA12-01", "ER0101", "PAab12-01", "NICU-01", "NICU-02", "NICU A", "NICUxB",
                                   "PICU L12", "PICU Lx", "CV1", "CVA", "ICU", "CV1x", "A123", "a1bc", "4107-3", "4108-12",
                                   "1-2-3", "a-12b-c", "ab--cd", "x-1-y", "W1-B2-CART-9", "W1-B2-CART", "12-34", "a1b22",
                                   "", "-", "--", "abc", "a^b", "xy", "B12", "b"};

struct Outcome {
  bool found = false;
  std::vector<std::pair<int, int>> caps;
  std::vector<string> repl;
  bool operator==(const Outcome&) const = default;
};

string show(const string& s) {
  string o;
  for (unsigned char c : s) {
    if (c >= 0x20 && c < 0x7F) o += static_cast<char>(c);
    else o += "\\x" + string(1, "0123456789abcdef"[c >> 4]) + "0123456789abcdef"[c & 15];
  }
  return o;
}

string show(const Outcome& o) {
  string s = o.found ? "match" : "none";
  for (const auto& c : o.caps) s += " (" + std::to_string(c.first) + "," + std::to_string(c.second) + ")";
  for (const auto& r : o.repl) s += " [" + show(r) + "]";
  return s;
}

struct Diff {
  int compared = 0, mismatches = 0;
  string report;
  void add(const string& pat, bool icase, const string& in, const Outcome& ours, const Outcome& theirs) {
    if (++mismatches > kMaxReported) return;
    report += "/" + show(pat) + "/" + (icase ? "i" : "") + " on '" + show(in) + "'\n  ours:   " + show(ours) +
              "\n  libstd: " + show(theirs) + "\n";
  }
};

// Compares one pattern on the inputs: search, groups, and every format through replace. False when std::regex rejects it.
bool compare(const string& pat, bool icase, const std::vector<string>& inputs, Diff& d) {
  const auto prog = rx::compile(pat, icase);
  REQUIRE(prog);
  std::regex re;
  try {
    re.assign(pat, icase ? std::regex::ECMAScript | std::regex::icase : std::regex::ECMAScript);
  } catch (const std::regex_error&) {
    return false;
  }
  CHECK(prog->groups() == re.mark_count());
  rx::Scratch scratch;
  std::vector<rx::Format> fmts;
  for (const auto& f : kFormats) fmts.push_back(rx::parse_format(f));
  for (const string& in : inputs) {
    Outcome ours, theirs;
    std::cmatch m;
    try {
      theirs.found = std::regex_search(in.data(), in.data() + in.size(), m, re);
      if (theirs.found)
        for (std::size_t g = 0; g < m.size(); ++g)
          theirs.caps.emplace_back(m[g].matched ? static_cast<int>(m[g].first - in.data()) : -1,
                                   m[g].matched ? static_cast<int>(m[g].length()) : 0);
      for (const auto& f : kFormats) theirs.repl.push_back(std::regex_replace(in, re, f));
    } catch (const std::regex_error&) {
      continue;  // the oracle gave up (complexity); nothing to compare
    }
    ours.found = rx::search(scratch, 0, *prog, in);
    if (rx::captures(scratch, *prog, in, ours.caps) != ours.found) ours.caps.push_back({-9, -9});
    if (!ours.found) ours.caps.clear();
    string out;
    for (const auto& f : fmts) {
      rx::replace_all(scratch, 0, *prog, f, in, out);
      ours.repl.push_back(out);
    }
    ++d.compared;
    if (!(ours == theirs)) d.add(pat, icase, in, ours, theirs);
  }
  return true;
}

string random_input(std::mt19937_64& rng, const string& alphabet, std::size_t max_len) {
  string s(rng() % (max_len + 1), ' ');
  for (char& c : s) c = alphabet[rng() % alphabet.size()];
  return s;
}

// Random patterns over the whole grammar, nullable and nested repeats included.
struct Gen {
  std::mt19937_64& rng;
  unsigned pick(unsigned n) { return static_cast<unsigned>(rng() % n); }
  string alt(int depth) {
    string s = concat(depth);
    for (unsigned k = pick(3) == 0 ? 1 + pick(2) : 0; k > 0; --k) s += "|" + concat(depth);
    return s;
  }
  string concat(int depth) {
    string s;
    for (unsigned k = pick(4); k > 0; --k) s += piece(depth);
    return s;
  }
  string piece(int depth) {
    static const char* const kAsserts[] = {"^", "$", "\\b", "\\B"};
    if (pick(8) == 0) return kAsserts[pick(4)];
    string a = atom(depth);
    static const char* const kQuant[] = {"*", "+", "?", "{1}", "{0,2}", "{2,}", "{1,3}", "{2}", "{0,1}"};
    if (pick(3) == 0) {
      a += kQuant[pick(9)];
      if (pick(3) == 0) a += "?";
    }
    return a;
  }
  string atom(int depth) {
    static const char* const kLeaves[] = {"a", "b", "-", "0", "A", " ", ".", "[ab]", "[^a-]", "[a-b0]", "\\d", "\\w", "\\s",
                                          "\\D", "\\W", "\\S", "[\\w-]", "\\-", "\\.", "[A-Z]", "\\x61", "[^\\d]"};
    if (depth > 0 && pick(3) == 0) return (pick(2) ? "(" : "(?:") + alt(depth - 1) + ")";
    return kLeaves[pick(sizeof(kLeaves) / sizeof(kLeaves[0]))];
  }
};

}  // namespace

// frugal: verifies DES-021
TEST_CASE("matcher equals std::regex on every shipped pattern", "[matcher][iss392]") {
  std::mt19937_64 rng(0x5EED0392ULL);
  Diff d;
  for (const string& pat : kShipped) {
    for (const bool icase : {false, true}) {
      string alphabet = "- \n\r\x80" "aA0";
      for (char c : pat)
        if ((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == ' ') alphabet += c;
      std::vector<string> inputs = kBeds;
      for (int k = 0; k < kFixedInputs; ++k) inputs.push_back(random_input(rng, alphabet, kFixedInputMax));
      INFO(pat);
      REQUIRE(compare(pat, icase, inputs, d));
    }
  }
  INFO(d.report);
  CHECK(d.mismatches == 0);
  CHECK(d.compared > 0);
}

// frugal: verifies DES-021
TEST_CASE("matcher equals std::regex on generated patterns", "[matcher][iss392]") {
  const std::uint64_t seed = 0x6E4E0392ULL;
  std::mt19937_64 rng(seed);
  Gen g{rng};
  Diff d;
  int accepted = 0, rejected = 0;
  for (int k = 0; k < kGenPatterns; ++k) {
    const string pat = g.alt(4);
    const bool icase = rng() % 4 == 0;
    if (!rx::compile(pat, icase)) {
      ++rejected;
      continue;
    }
    ++accepted;
    std::vector<string> inputs;
    for (int j = 0; j < kGenInputs; ++j) inputs.push_back(random_input(rng, "ab-0A _\nB", kGenInputMax));
    INFO("seed " << seed << " pattern /" << pat << "/");
    CHECK(compare(pat, icase, inputs, d));
  }
  INFO("seed " << seed << "\n" << d.report);
  CHECK(d.mismatches == 0);
  CHECK(accepted > kGenPatterns / 2);
  CHECK(rejected > 0);  // the nullable-repeat-with-capture shape is generated and rejected
}

// frugal: verifies REQ-019
TEST_CASE("matcher rejects patterns outside the subset", "[matcher][iss392]") {
  const std::vector<string> bad = {
      // today's rejects: backreferences, lookaround, named groups, inline flags, unbalanced
      "(a)\\1", "(a)\\k<n>", "(?=a)", "(?!a)", "(?<=a)b", "(?<!a)b", "(?<n>a)", "(?P<n>a)", "(?i)a", "(a", "[a", "(()", "a)",
      "a\\",
      // new: escapes outside the subset
      "\\0", "\\cA", "\\u0041", "\\p{L}", "\\q", "\\ ", "\\x80", "\\xZZ", "\\x4",
      // POSIX bracket forms, empty classes, class escapes in ranges, reverse ranges, non-ASCII in a class
      "[[:alpha:]]", "[[.a.]]", "[[=a=]]", "[]", "[^]", "[\\d-z]", "[a-\\d]", "[z-a]", "[a-b-c]", "[--a]", "[\xc3\xa9]",
      "[\\x80]", "[\\1]", "[\\B]",
      // bare braces and brackets, nothing to repeat, quantified assertions
      "a{", "a{,2}", "a{2", "{", "}", "]", "a]", "*a", "a**", "a+*", "a*??", "a{2}{3}", "|*", "(*a)", "^*", "$+", "\\b?",
      "a{3,2}",
      // counts over the limit
      "a{1001}", "a{0,1001}", "(?:a{100}){11}", "((a{10}){10}){11}",
      // an unbounded repeat of a body that can match empty (libstdc++ gives other matches and groups there)
      "(a*)*", "(a|)*", "(a*)+", "(a?){2,}", "(?:(a)|b?)*", "()*", "(?:a*)*", "(?:a|)*", "((?:.?" "?)*)", "(?:^)+", "(?:\\b)*"};
  for (const string& p : bad) {
    INFO("/" << show(p) << "/");
    CHECK(rx::compile(p, false) == nullptr);
  }
  const std::vector<string> good = {"", "a|", "(|a)", "()", "a{1000}", "(?:a{10}){100}", "a{0}", "[-a]", "[a-]", "[-]",
                                    "[!--]", "[\\w-]", "[\\-a]", "[\\b]", "[\\x41-\\x5a]", "\\b\\B", "a{1,2}?", "(a*){2}",
                                    "(?:a?){0,3}", "(a+)+$", "(a|a)*b", "\xc3\xa9", "\\$\\(\\)", "[[]", "[a^]", "\\x7f"};
  for (const string& p : good) {
    INFO("/" << show(p) << "/");
    const auto prog = rx::compile(p, false);
    REQUIRE(prog);
    std::regex re(p, std::regex::ECMAScript);
    CHECK(prog->groups() == re.mark_count());
  }
}

// frugal: verifies REQ-019
TEST_CASE("matcher mutated patterns never crash and accepted ones equal std::regex", "[matcher][iss392]") {
  const std::uint64_t seed = 0xF022E392ULL;
  std::mt19937_64 rng(seed);
  static const string kBytes = "()[]{}|*+?.^$\\-,:=!<>dwsbBx0123456789aA ";
  Diff d;
  int accepted = 0;
  for (int k = 0; k < kMutations; ++k) {
    string p = kShipped[rng() % kShipped.size()];
    for (unsigned e = 1 + static_cast<unsigned>(rng() % 3); e > 0; --e) {
      const std::size_t at = p.empty() ? 0 : rng() % (p.size() + 1);
      switch (rng() % 3) {
        case 0: p.insert(at, 1, kBytes[rng() % kBytes.size()]); break;
        case 1:
          if (at < p.size()) p.erase(at, 1);
          break;
        default:
          if (at < p.size()) p[at] = kBytes[rng() % kBytes.size()];
          break;
      }
    }
    const bool icase = rng() % 2 == 0;
    if (!rx::compile(p, icase)) continue;
    ++accepted;
    std::vector<string> inputs = kBeds;
    for (int j = 0; j < kGenInputs; ++j) inputs.push_back(random_input(rng, "ab-0A _\nB12CER", kGenInputMax));
    INFO("seed " << seed << " pattern /" << show(p) << "/");
    CHECK(compare(p, icase, inputs, d));  // std::regex must accept what the subset accepts
  }
  INFO("seed " << seed << "\n" << d.report);
  CHECK(d.mismatches == 0);
  CHECK(accepted > kMutations / 10);
}

// frugal: verifies DES-021
TEST_CASE("matcher DFA scans once per byte and falls back to the Pike VM past its cache bound", "[matcher][iss392]") {
  std::mt19937_64 rng(0xDFA0392ULL);
  string text;
  for (int i = 0; i < 4096; ++i) text += "ab"[rng() % 2];
  // a cached DFA reads each byte once: a repeated search costs exactly the text length in steps
  {
    const auto p = rx::compile("\\d{2}$", false);
    rx::Scratch s;
    const string in = text + "12";
    CHECK(rx::search(s, 0, *p, in));
    const std::uint64_t before = s.steps;
    CHECK(rx::search(s, 0, *p, in));
    CHECK(s.steps - before == in.size());
  }
  // (a|b)*a(a|b){12} needs about 2^13 DFA states, far above the bound (the program size): the search runs on the Pike VM,
  // which costs more than one step per byte, and gives the same answer
  for (const char* tail : {"a" "bbbbbbbbbbbb", "b" "bbbbbbbbbbbb"}) {
    const auto p = rx::compile("(a|b)*a(a|b){12}$", false);
    rx::Scratch s;
    const string in = text + tail;
    std::vector<std::pair<int, int>> caps;
    const bool pike = rx::captures(s, *p, in, caps);
    CHECK(rx::search(s, 0, *p, in) == pike);
    const std::uint64_t before = s.steps;
    CHECK(rx::search(s, 0, *p, in) == pike);
    CHECK(s.steps - before > 2 * in.size());
    CHECK(s.dfas[0].flags.size() <= p->size());
  }
}

// frugal: verifies ISS-392
TEST_CASE("matcher replace_all steps grow linearly with the text", "[matcher][iss392]") {
  // 4x the text must cost about 4x the steps: dead (state, position) pairs are skipped by later searches
  const auto steps = [](const char* pattern, const string& unit, std::size_t bytes) {
    const auto p = rx::compile(pattern, false);
    REQUIRE(p);
    string in;
    while (in.size() < bytes) in += unit;
    rx::Scratch s;
    string out;
    rx::replace_all(s, 0, *p, rx::parse_format("x"), in, out);
    return static_cast<double>(s.steps);
  };
  struct Case { const char* pattern; const char* unit; };
  for (const Case& c : {Case{"a*b|a", "a"}, Case{"(a|ab)*c|a", "a"}, Case{"\\ba*b|a", "a"}, Case{"a*$|a", "ab"}, Case{"[a-z]*\\d|[a-z]", "ab"}}) {
    INFO(c.pattern);
    const double small = steps(c.pattern, c.unit, 256 << 10), big = steps(c.pattern, c.unit, 1 << 20);
    CHECK(big / small <= 4.5);
  }
}

// frugal: verifies ISS-392
TEST_CASE("matcher replace_all: the dead-bit budget caps the pruning memory and release frees it", "[matcher][iss392]") {
  const auto p = rx::compile("a*b|a", false);
  REQUIRE(p);
  const std::size_t dw = (p->size() + 63) / 64;
  const string in(4096, 'a');
  const rx::Format f = rx::parse_format("x");
  string with, without, out;
  rx::Scratch s;
  rx::replace_all(s, 0, *p, f, in, with);
  CHECK(s.dead.size() >= (in.size() + 1) * dw);   // within the policy default: pruned
  // the same input over a budget one word short: the pruning memory stays within the budget (a window of rows), the result is the same
  rx::Scratch capped;
  capped.dead_budget = ((in.size() + 1) * dw - 1) * sizeof(std::uint64_t);
  rx::replace_all(capped, 0, *p, f, in, without);
  CHECK(capped.dead.size() * sizeof(std::uint64_t) <= capped.dead_budget);
  CHECK(without == with);
  // at exactly the budget the input is pruned again
  capped.dead_budget = (in.size() + 1) * dw * sizeof(std::uint64_t);
  rx::replace_all(capped, 0, *p, f, in, out);
  CHECK(capped.dead.size() >= (in.size() + 1) * dw);
  CHECK(out == with);
  // release (the Session's outlier rule) drops the capacity
  s.release_dead();
  CHECK(s.dead.capacity() == 0);
  rx::replace_all(s, 0, *p, f, in, out);   // and a later call regrows it
  CHECK(out == with);
}

// frugal: verifies ISS-449
TEST_CASE("matcher replace_all past the dead-bit budget: steps stay linear, results unchanged", "[matcher][iss449]") {
  // the budget below the full need keeps a window of rows: 4x the text (and budget) costs about 4x the steps
  const rx::Format f = rx::parse_format("x");
  struct Case { const char* pattern; std::size_t den; };  // budget = need / den, one byte short
  for (const Case& c : {Case{"a.*b|a", 1}, Case{"a.*b|a", 8}, Case{"a*b|a", 1}, Case{"(a|ab)*c|a", 3}}) {
    INFO(c.pattern << " budget 1/" << c.den);
    const auto p = rx::compile(c.pattern, false);
    REQUIRE(p);
    const std::size_t dw = (p->size() + 63) / 64;
    const auto steps = [&](std::size_t bytes) {
      const string in(bytes, 'a');
      string free_out, capped_out;
      rx::Scratch free_s;
      rx::replace_all(free_s, 0, *p, f, in, free_out);
      rx::Scratch s;
      s.dead_budget = (in.size() + 1) * dw * sizeof(std::uint64_t) / c.den - 1;
      rx::replace_all(s, 0, *p, f, in, capped_out);
      CHECK(capped_out == free_out);
      CHECK(s.dead.size() * sizeof(std::uint64_t) <= s.dead_budget);
      return static_cast<double>(s.steps);
    };
    const double small = steps(16 << 10), big = steps(64 << 10);
    CHECK(big / small <= 4.5);
  }
}

// frugal: verifies DES-021
TEST_CASE("matcher rewrite walks empty matches like regex_iterator","[matcher][iss392]") {
  // after an empty first match libstdc++ retries at the same place without match_prev_avail: ^ and \b see a fresh start there
  Diff d;
  const std::vector<string> inputs = {"", "a", "ab", "a b", "ba", "aab", "b-a", "abc"};
  for (const char* p : {"x*", "\\b", "\\B", "^", "$", "a|", "\\Bc?|^b", "\\Bc?|\\bb", "a??", "(?:)", "b*?", "$|a"}) {
    INFO(p);
    REQUIRE(compare(p, false, inputs, d));
  }
  INFO(d.report);
  CHECK(d.mismatches == 0);
  rx::Scratch s;
  string out;
  rx::replace_all(s, 0, *rx::compile("\\Bc?|^b", false), rx::parse_format("X"), "ab", out);
  CHECK(out == "aXX");
}

// frugal: verifies ISS-392
TEST_CASE("no installed core header includes <regex>", "[matcher][iss392]") {
  // review D1: the installed C++ headers (every core/**/include tree) must not pull std::regex into client code
  int headers = 0;
  for (const auto& e : std::filesystem::recursive_directory_iterator(HL7CORE_CORE_DIR)) {
    const string path = e.path().generic_string();
    if (!e.is_regular_file() || path.find("/include/") == string::npos) continue;
    std::ifstream f(e.path(), std::ios::binary);
    const string text((std::istreambuf_iterator<char>(f)), std::istreambuf_iterator<char>());
    ++headers;
    INFO(path);
    CHECK(text.find("#include <regex>") == string::npos);
  }
  CHECK(headers > 0);
}

// frugal: verifies DES-021
TEST_CASE("matcher replacement format follows libstdc++ match_results::format", "[matcher][iss392]") {
  const auto p = rx::compile("(\\d)(x)?", false);
  REQUIRE(p);
  rx::Scratch s;
  string out;
  const auto run = [&](const string& fmt, const string& in) {
    rx::replace_all(s, 0, *p, rx::parse_format(fmt), in, out);
    return out;
  };
  CHECK(run("[$1|$2]", "a1x2") == "a[1|x][2|]");
  CHECK(run("$$", "1") == "$");
  CHECK(run("$", "1") == "$");
  CHECK(run("$x", "1") == "$x");
  CHECK(run("$`", "ab1cd") == "ababcd");
  CHECK(run("$'", "ab1cd") == "abcdcd");
  CHECK(run("$10", "1") == "");  // two digits: group 10, which does not exist
  CHECK(run(string("a\0b", 3), "1") == "a");  // the replacement ends at a NUL (c_str)
  CHECK(run("#", "none") == "none");
}
