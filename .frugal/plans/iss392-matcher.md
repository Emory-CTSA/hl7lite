# ISS-392 matcher plan (planner 2026-11-19; owner answers pending)

## Plan: ISS-392 (S1 + D1), a linear-time matcher for the DES-021 regex subset

Context I checked (read-only, nothing edited, built or run):
- Items: ISS-392 is part_of ISS-391 (accepted). It serves DES-021 (recipe engine; it says "RE2-subset regex") and REQ-019 (the validator rejects bad profiles). Both sit under CAP-002 > OBJ-001.
- **Stale finding reference.** The review cites `profile.hpp:17,89,111`. That file is now `core/parse/sites/include/hl7core/parse/sites/site.hpp` (same lines).
- **Second leak, not in the review.** `recipe.hpp:120` has `std::cmatch work;` in the private `Resolver::Frame`. That public header also needs `<regex>`, so D1 is not fixed by cleaning `site.hpp` alone. It is in scope below.
- **Rewrites ignore `icase`.** `regex_rewrite` is always compiled with `icase=false` (`recipe_compile.cpp:439`). The plan keeps that.

### 0. Every pattern used today (all must load and give identical results)

| Source | Patterns |
|---|---|
| `profiles/sites/emory.yaml` / `.profile.json` (predicates) | `-..$`, `[A-Z]+(\d{3})$`, `^((?:ER\|PA)[A-Za-z]*)\d{2}(-?)01$`, `^(([^-]*)-[^-]*-CART)-`, `^(?:CV.?\|ICU)$`, `^(?:CV.\|ICU)[^ ]`, `^(?:ER\|PA)`, `^([A-Za-z]\d)\d{2}(-01)?$`, `^([^-]*)-([^-]*)-([^-]*)$`, `^([^-]*)-(\d\d[^-]*)-([^-]*)$`, `^NICU.*-0[12]$`, `^NICU.*[AB]$`, `^PICU L(.*)$`, `^PICU L(..)$`, `^[A-Z]\d{3}$`, `^[A-Za-z]\d..`, `^[^-]*--[^-]*$`, `^[^-]*-\d-[^-]*$` |
| emory rewrites | `\d[A-Za-z]$`, `\d{2}$`, `\d{1,2}$` (replacement `??`) |
| `eval/tests/core/fixtures/profile/site_a.{yaml,json}` | the emory set with `+` variants, plus `^(([^-]+)-[^-]+-CART)(?:-.*)?$`, `^(410[78])-(\d)$`, `^(410[78])-(\d{1,2})$` |
| `recipe_test.cpp` | `^a.c$`, `b`, `^B` (icase), `^a\^b$`, `^(\d+)-(\w+)$`, `^(a)(b)?$`, `^(.)(.)$`, `^(\w)(\w)$`; rewrites `(\d+)-(\d+)`→`$2:$1`, `\d+`→`#` |
| `session_test.cpp` | rewrite `^(.).*$`→`$1` |
| `site_test.cpp` (must be rejected) | `(?=a)`, `(?!a)`, `(?<=a)b`, `(?<!a)b`, `(?<n>a)`, `(a)\1`, `(a`, `[a`, `(()`, rewrite `(`; accepted: `^[A-Z]\d{3}(?:-01)?$`, `^(x)$`, `^(x)(y)$` |
| fixtures | `err_bad_regex.json` `^(a)\1$`, `err_bad_capture.json` `^(a)$` |
| `profiles/vendors/*`, `docs/PROFILES.md` | vendors: none; docs example `-(.*)$` |

Constructs these use: literals, `.`, `^`, `$`, `[...]`, `[^...]`, ranges, `\d`/`\w`, `\^`, groups `(...)` and `(?:...)`, `|`, `* + ?`, `{n}`, `{n,m}`, icase. Not used anywhere: lazy quantifiers, `\b`, `\s`, `\x`.

### 1. Supported grammar (byte-oriented; pattern ASCII except literal bytes outside classes)

```
regex  := alt
alt    := concat ('|' concat)*            empty branches allowed: (|a), a|
concat := piece*
piece  := atom quant? | assert            an assertion cannot be quantified
quant  := ('*'|'+'|'?'|'{'n'}'|'{'n',}'|'{'n','m'}') '?'?     '?' suffix = lazy
atom   := '(' alt ')' | '(?:' alt ')' | '.' | class | esc | lit
assert := '^' | '$' | '\b' | '\B'
esc    := '\' (d D w W s S | t n r f v | x HH (HH <= 7F) | any ASCII punctuation)
class  := '[' '^'? item+ ']'              '-' is literal first or last
item   := cc | cc '-' cc (lo <= hi) | '\' (d D w W s S)
cc     := ASCII except '\' ']' | '\' (t n r f v b=0x08 | x HH | punct)
lit    := any byte except ^ $ \ . * + ? ( ) [ ] { } |
```

Meaning (same as libstdc++ in the "C" locale, and as `docs/PROFILES.md` documents):
- **Search and anchors.** Matching is a search (unanchored). `^` matches only at position 0 and `$` only at the end (no multiline; `match_prev_avail` keeps `^` false at later rewrite positions).
- **`.`** matches any byte except `\n` and `\r` (libstdc++ `_AnyMatcher<ecma>`).
- **Classes.** `\d`=`[0-9]`, `\w`=`[A-Za-z0-9_]`, `\s`=`[ \t\n\v\f\r]`. Bytes 0x80 and above are in no class and are matched only by `.`, negated classes or literal bytes.
- **icase.** ASCII folding only. A literal matches either case. A class or range member matches if `c`, `tolower(c)` or `toupper(c)` is inside it (libstdc++ `_M_in_range_icase`). Bytes 0x80 and above are never folded.
- **Counts.** `n, m <= 1000`, and the product of nested counts must be <= 1000. This is RE2's documented limit, so DES-021's "RE2 subset" stays true. It also bounds the program to about 1000 × the pattern length.

Rejected at load with `SiteErr::bad_regex` (today's rejects plus parse errors, all made explicit):
- today's set: backreferences `\1`-`\9` and `\k`; `(?=`, `(?!`, `(?<=`, `(?<!`, `(?<name>`, any `(?` other than `(?:`; unbalanced `(`, `[`, `)`.
- new: `\0`, `\c`, `\u`, `\p`, unknown letter escapes; POSIX `[[:x:]]`, `[[.x.]]`, `[[=x=]]`; `[]` and `[^]`; unescaped `{`, `}`, `]` outside a class; nothing to repeat (`*a`, `a**`); a quantified assertion; a reverse range; a class escape as a range end; non-ASCII bytes or `\x80`+ inside a class; counts over the limit.
- `regex_in_subset()` (public in `site.hpp`, used by `site_test`) becomes "the parser accepts it". The parser is the one source of truth, and the second check in `recipe_compile.cpp:10` disappears.

### 2. Design

| Stage | Choice |
|---|---|
| Parser | Iterative, with an explicit operator stack (no recursion, so deeply nested patterns cannot overflow the stack). Output is an AST in one vector plus a group count. |
| Compile | Thompson NFA ("Prog"): `byte-set`, `split(pri, alt)`, `save k`, `assert ^/$/\b/\B`, `match`. Counted repeats are expanded. Byte classes are 256→k equivalence classes computed from the Prog's sets (k is derived from the pattern). Patterns that are identical (same text and icase) share one Prog. |
| Lazy DFA (search, bool) | Used for `Matcher` with `store=false` and as the first step for every other call. Unanchored unless the pattern starts with `^`. Stops at the first accepting state. `^`/`$` are handled in the start state and the end-of-text step. A Prog containing `\b`/`\B` skips the DFA and uses the Pike VM. **Cache limit = the Prog's instruction count `m` states** (memory O(m·(k+m)), derived from the pattern, not a tuned number). When the cache is full, no new states are added and the rest of that search runs on the Pike VM over the same input (still linear). States persist across calls. |
| Pike VM (captures) | Threads are kept in priority order (leftmost-first, greedy/lazy = ECMAScript backtracking order) in sparse sets of size `m`, with 2·(groups+1) capture slots each, and a `not_null` mode for rewrites. The epsilon closure uses an explicit stack. Cost is O(m·n) time and O(m·groups) memory per call. |
| Predicate with `store` | DFA first (most rules do not match). On a hit, the Pike VM fills `f.cap`. The `(offset, length)` format and `-1` for an unmatched group stay as they are. |
| `regex_rewrite` | DFA check first; no match leaves `dst` unchanged. Otherwise the replace loop follows libstdc++ `regex_iterator` exactly: after an empty match at p, retry at p with `not_null`+`continuous`; if that fails, advance one byte. Assertions always see the whole subject. Every match is replaced (`format_default`). Replacement format follows libstdc++ `match_results::format` (bits/regex.tcc:400-455): `$$`→`$`; `$&` or `$0`→whole match; `` $` ``/`$'`→prefix/suffix; `$d` or `$dd` (two digits taken greedily) → that group if it exists and matched, else nothing; a lone `$` or `$x` → `$`. The replacement is pre-parsed at load into literal/group/prefix/suffix parts. |
| Thread model | The `Site` holds only immutable Progs and is shared. DFA caches and Pike scratch live in the `Resolver`, which belongs to one thread. Scratch is sized at `Resolver` construction to the largest Prog, so a memo miss does not allocate for matching. |
| Errors | Matching never throws. The `try/catch regex_error` blocks go away. Today a libstdc++ error makes a rewrite fail the template; that behavior ends, which is the S1 fix. |

Known places where results could differ (the differential test decides):
- a repeat whose body can match empty and contains captures, e.g. `(a|)*`, `(a*)+`. libstdc++ allows two visits per repeat at one position (`_M_rep_once_more`).
- capture values from earlier iterations (neither libstdc++ nor the Pike VM resets them; ECMAScript would).

None of the shipped patterns has either shape. If a difference shows up, reject the shape at load rather than copy it (see Q2).

### 3. API and file layout

| File | Change |
|---|---|
| `core/parse/sites/matcher.hpp` (new, private, next to `site_loader.hpp`, not installed) | `namespace hl7core::rx`: `compile(pattern, icase) -> shared_ptr<const Prog>` or null; `Prog::groups()`; `struct Scratch` (per-thread DFA caches indexed by regex id, Pike lists); `search(scratch, id, prog, text) -> bool`; `captures(scratch, prog, text, std::vector<pair<int,int>>&) -> bool`; `parse_format(repl) -> Format`; `replace_all(scratch, id, prog, fmt, in, std::string& out)` |
| `core/parse/sites/matcher.cpp` (new) | parser, compile, DFA, Pike VM, format |
| `core/parse/sites/include/hl7core/parse/sites/site.hpp` | Drop `#include <regex>`. Forward-declare `namespace rx { struct Prog; struct Format; }`. `Matcher::re` → `std::uint32_t rx = kNone`; `Step::re` → `rx` plus `std::shared_ptr<const rx::Format> fmt`. `Site` gains `std::vector<std::shared_ptr<const rx::Prog>> regexes`; this reuses the `tables`/`m.table` index pattern, and a `shared_ptr` to an incomplete type is fine in a header. Update the `regex_in_subset` comment. |
| `core/parse/sites/include/hl7core/parse/sites/recipe.hpp` | Drop `std::cmatch work`. Add a private `std::unique_ptr<rx::Scratch> rx_` (the `Resolver` destructor is already out of line). |
| `core/parse/sites/site_loader.hpp` | Drop `<regex>`. `Loader::regex(pat, icase, std::uint32_t& id)`, with dedup into `p_.regexes`. |
| `core/parse/sites/recipe_compile.cpp` | `Loader::regex` calls `rx::compile`; null → `fail(bad_regex)`. `mark_count()` → `groups()` (line 89). The rewrite pre-parses `s.text` into `fmt`. |
| `core/parse/sites/recipe.cpp` | `match()` regex case → `rx::search` / `rx::captures`. `render()` rewrite → `rx::replace_all`. The `Resolver` constructor builds `rx_` from `prof_->regexes`. |
| `core/parse/sites/site.cpp` | `regex_in_subset` → `rx::compile(p, false) != nullptr` (keeps its `frugal: REQ-019 / DES-021` markers). |
| `core/CMakeLists.txt` | Add `parse/sites/matcher.cpp` to the line 16 source list (not an install-rule change). |

No other code reads `.re` or `cmatch` (checked: only `recipe.cpp`, `recipe_compile.cpp`). `bindings.cpp:510` `make_shared<Site>` is the binding's own wrapper and is not affected.

### 4. Proof of equivalence and the adversarial tests

All new tests go in the existing `eval/tests/core` suite; `std::regex` stays only in test code.

| Test | Where | What |
|---|---|---|
| Differential, fixed set | `eval/tests/core/matcher_test.cpp` (new, registered in `eval/tests/core/CMakeLists.txt`) | Every pattern in §0, icase off and on. Inputs: the fixture bed/unit strings plus generated strings over each pattern's alphabet plus `- \n\r\x80`. Compare search bool, all capture spans, and `regex_replace` output for the replacements `??`, `$2:$1`, `#`, `$1`, `$&`, `$$`, `` $` ``, `$'`, `$12`, `$`, `$x`. |
| Differential, generated | same file | Seeded generator over the §1 grammar (small alphabet `ab-0A `, depth ≤ 4, every construct including lazy, `\b`, `{n,m}`, empty branches, nested nullable repeats), on random inputs. Seed printed on failure. Oracle inputs stay short (≤ 64 bytes), because the libstdc++ backtracking executor recurses per byte. Iteration counts are named test constants, like `kFuzzIterations` in `fuzz_test.cpp`. |
| Parser rejects | `eval/tests/core/site_test.cpp` (extends the test at :325) | Each newly rejected form → `regex_in_subset` false, and the loader reports `bad_regex` at the right path. Also: every grammar construct std::regex accepts and we accept has the same group count. |
| Fuzzed patterns | `matcher_test.cpp` | Deterministic mutation of the pattern set (as in `fuzz_test.cpp`): compile must never crash. Every pattern we accept must also compile in std::regex with the same `mark_count`, and give the same results on the generated inputs. |
| DFA fallback | `matcher_test.cpp` | `(a\|b)*a(a\|b){12}` (needs about 2^13 DFA states, far above `m`) on a long input: same result as the Pike VM, and the fallback path is taken (a test-visible counter on `Scratch`; ask before adding one). |
| Adversarial (review §82) | `eval/tests/core/recipe_test.cpp` | A 1 MiB field (built in the test) through: a `regex` predicate `.*` with `store` (captures); `regex_rewrite('.*','x')`; `(a+)+$`, `(a\|a)*b`, `(a*)*c` on `a`×1 MiB. Results are checked. Runs under `tools/test_matrix.sh stage` (asan-avx2, ASan+UBSan) to show no stack growth or overflow. Linearity: time and work at 1 MiB versus 256 KiB, given as a ratio bound, not wall-clock literals. Ask whether a step-count probe or the timing ratio is preferred (Q5). |
| Existing coverage | `emory_test`, `profile_tool_test`, `session_test`, `site_test`, `recipe_test` (memo hit allocates nothing; memo equals unmemo) | Must pass unchanged; the emory goldens are the end-to-end equivalence check. |
| D1 check | `eval/tests/core/abi_surface_test.cpp` or a new small check | No installed header under `core/**/include` contains `#include <regex>`. Reuse the header scan in abi_surface_test if it fits, otherwise ask. |

### 5. Performance

- **Where it runs.** Recipes run only on memo misses (`TextMemo` per set), for PV1-3, OBX-3 and dispatch fields. The gate's full-take rows load `profiles/sites/emory.profile.json` (`hl7core_runner.cpp:215`), so the matcher is on the timed path, but only on misses.
- **Expected effect.** On the synthetic corpora (few distinct locations), neutral within noise. On misses it should be faster: no per-call allocations as in libstdc++ `_Executor`, and most rules fail early in the DFA. Profile load also gets faster, but it is not timed.
- **Gate.** `eval/perf/rowmap.py` maps `core/parse/sites/*` to `all`.
  1. Instruction screen: `eval/perf/pstat.py BASE_RUNNER HEAD_RUNNER` (base = 3cd6768 build from `gate_base`, head = after step C). Look at instructions:u on the full-take g100 and g1 rows and extract-bed.
  2. If the screen is not clearly neutral or better: `.venv/bin/python eval/perf/gate.py reg --base-sha 3cd6768 build/release/eval/benches/runners/hl7core/hl7core_runner`, on a quiet machine, one heavy job at a time.
- **No hardware constants.** The DFA cache size is `m` (from the Prog), byte classes come from the pattern, scratch comes from the largest Prog, and the count limit 1000 is a language rule (RE2), not tuning.

### 6. Commit sequence (branch `phase-d`; each step after its selected tests pass)

| # | Commit | Files | Tests |
|---|---|---|---|
| A | Parser, NFA, Pike VM and format for the DES-021 subset (ISS-392) | `core/parse/sites/matcher.hpp`, `core/parse/sites/matcher.cpp`, `core/CMakeLists.txt`, `eval/tests/core/matcher_test.cpp`, `eval/tests/core/CMakeLists.txt` | differential (captures, replace), parser rejects, fuzzed patterns |
| B | Lazy DFA with a cache bounded by the Prog and Pike fallback (ISS-392) | `core/parse/sites/matcher.cpp`, `core/parse/sites/matcher.hpp`, `eval/tests/core/matcher_test.cpp` | differential bool, fallback |
| C | Recipe engine uses the matcher; `<regex>` leaves public headers (ISS-392) | `core/parse/sites/include/hl7core/parse/sites/site.hpp`, `core/parse/sites/include/hl7core/parse/sites/recipe.hpp`, `core/parse/sites/site_loader.hpp`, `core/parse/sites/recipe_compile.cpp`, `core/parse/sites/recipe.cpp`, `core/parse/sites/site.cpp`, `eval/tests/core/recipe_test.cpp`, `eval/tests/core/site_test.cpp`, `eval/tests/core/abi_surface_test.cpp` | `frugal select` (expect `full`: public header), 1 MiB adversarial |
| D | Docs: the regex grammar, linear time, std::regex removed (ISS-392) | `docs/PROFILES.md` (lines 32, 200-206, 240, 360, 592: "run with std::regex" → the in-house matcher; grammar and rejects table; `$` format), `docs/reviews/2026-11-19-code-review.md` (only if the owner wants the resolution noted) | none |
| — | Stage end | — | `tools/test_matrix.sh stage`; packaging (`frugal test --cmd-file tools/packaging_test.cmd`), because the installed `site.hpp`/`recipe.hpp` change; pstat screen, then `gate.py reg` if needed |

Markers the implementation adds: `// frugal: ISS-392` and `// frugal: DES-021` on `rx::compile`, `rx::search`, `rx::captures` and `rx::replace_all`; `// frugal: REQ-019` on the parser entry; `// frugal: verifies DES-021` and `verifies REQ-019` on the new test cases; `// frugal: verifies ISS-392` on the adversarial test. After the edits: `frugal index`, `frugal annotate check`, then `frugal design baseline DES-021` and `frugal req baseline REQ-019` once they are re-verified.

Item proposal (for `.frugal/plans/iss392-matcher-items.json`, frugal-capture style):
```
[{"ref":"$rx","type":"design","title":"Linear-time regex matcher for the DES-021 subset: iterative parser, Thompson NFA, lazy DFA (cache = Prog size, Pike fallback), Pike VM for captures and rewrite; libstdc++-identical results","body":"Grammar and rejects: docs/PROFILES.md; counts <= 1000, product <= 1000 (RE2). Plan: .frugal/plans/iss392-matcher.md.","links":{"part_of":["DES-021"]}}]
```
Optional, owner's choice: a REQ under CAP-002, "regex evaluation is linear in field length, bounded memory, never throws". No sub-task issues are needed; steps A-D stay under ISS-392.

### 7. Risks

| Risk | Mitigation |
|---|---|
| Capture differences on nullable repeats (`(a\|)*`) | The differential generator targets them. Reject the shape at load rather than copy it (Q2). |
| libstdc++ `$dd` and `$x` format quirks | Copied exactly; the oracle test covers each. |
| Locale: std::regex used `std::locale()` at construction, the matcher is fixed ASCII | This is a deliberate fix and matches `PROFILES.md`. It only differs if an embedding program calls `std::locale::global` with a non-C locale. |
| Out-of-tree C++ users of `Matcher::re` / `Step::re` or a transitive `<regex>` | Installed C++ header change; packaging test; Q4. |
| DFA states for `$` and `\b` | `\b` patterns are Pike-only; `$` is handled at end-of-text; the differential test covers both. |
| 1 MiB ASan test time | Pike VM at about 1M × small m; expected under 1 s in ASan; it can carry the `slow` mark if needed. |

### 8. Open questions for the owner

| # | Question | Options | Recommendation |
|---|---|---|---|
| Q1 | Narrowing the accepted syntax (§1 new rejects: `\0 \c \u`, POSIX bracket classes, bare `{ } ]`, `[]`, non-ASCII in classes, counts over 1000) | (a) explicit grammar as in §1; (b) copy everything libstdc++ ECMAScript accepts | (a). No shipped or test pattern uses these, and it makes DES-021's "RE2 subset" literally true. |
| Q2 | A construct where the differential test finds a capture difference | (a) reject it at load (`bad_regex`); (b) copy libstdc++'s two-visit rule in the Pike VM | (a). Smaller, and it is never used. |
| Q3 | `\b` / `\B` | (a) keep, Pike VM only; (b) reject | (a). It is in today's subset and cheap in the Pike VM. |
| Q4 | `site.hpp` / `recipe.hpp` are installed C++ headers: does removing `Matcher::re` / `Step::re` belong in the ABI 8 bundle or need a changelog note? | (a) changelog note only (the C ABI is unchanged); (b) include in the ABI 8 bundle | (a). |
| Q5 | How the adversarial test shows linearity | (a) the 1 MiB / 256 KiB timing ratio; (b) a test-visible step counter on `Scratch` | (b). Deterministic, independent of hardware; it is test-only, so it needs your OK (no unasked options). |
| Q6 | Is the count limit 1000 (RE2) acceptable as a documented policy constant under D10? | (a) yes, documented in PROFILES.md; (b) derive it from something | (a). It is a language rule, not tuning. |

Paths: /home/tpan/src/hl7lite/core/parse/sites/{site.cpp,recipe.cpp,recipe_compile.cpp,site_loader.hpp}, /home/tpan/src/hl7lite/core/parse/sites/include/hl7core/parse/sites/{site.hpp,recipe.hpp}, /home/tpan/src/hl7lite/core/CMakeLists.txt, /home/tpan/src/hl7lite/eval/tests/core/{recipe_test.cpp,site_test.cpp,abi_surface_test.cpp,CMakeLists.txt}, /home/tpan/src/hl7lite/docs/PROFILES.md, /usr/include/c++/13/bits/regex.tcc (format reference), /usr/include/c++/13/bits/regex_executor.tcc:176 (repeat rule).

I can record this plan as items (the DES above, plus the optional REQ) with the `frugal-capture` skill if you want.

## Owner answers 2026-11-19
Q1 explicit grammar (reject the new forms at load). Q2 a capture difference found by the differential test -> reject that shape at load. Q3 keep \\b/\\B, Pike VM only. Q4 changelog note only (C ABI unchanged; not in the ABI 8 bundle).
Q5 test-visible step counter on the scratch state (tests only). Q6 count limit 1000 (RE2) documented in PROFILES.md as a language rule.
Owner 2026-11-19: keep the regex matcher (not plain string operations); plan stands.
