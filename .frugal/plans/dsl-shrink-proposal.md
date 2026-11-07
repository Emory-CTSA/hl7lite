# Recipe DSL shrink proposal (R7, survey only, no code)

Sources: `profiles/base.yaml`, `profiles/vendor/*.yaml` (5 files), `profiles/site/emory.yaml`, `emory_tables.yaml`,
`emory_examples.yaml` (comments excluded). Counts are text counts by pattern, so approximate (+-1).
Compiler: `core/src/recipe_compile.cpp` (677 lines, after the R6 split). Interpreter: the `Resolver` rule engine in
`core/src/recipe.cpp` (489 lines in the file; about 260 of them are exec/eval/match/render/apply/run_then, the rest is
kind_for/plan_for/vendor_for/memo and stays).

## 1. DSL constructs used by shipped profiles

Totals: 114 rule/example/dispatch ids; 24 recipe rule lists in 2 files (base 5 sets, emory 5 sets).

| Construct | Uses | Where |
|---|---|---|
| rule `take` (outputs from templates) | all non-fail rules | base, emory |
| rule `fail: true` | 11 | base pid_5, emory |
| rule `then` list | 7 | base obx_3/obx_6, emory |
| set `post` list | 1 | emory pv1_3 |
| `max_components` | 2 | emory |
| `select` (repetition choice, not a step) | 1 | base pid_5 |
| condition `components:` (count or list of counts) | 26 | |
| component matcher `c1..cN:` | 41 | |
| bare-string matcher (= equals), e.g. `c1: WH-TEST`, `{unit: PACU}` | about 25 (explicit `equals:` 0) | |
| matcher `regex` | 21 (24 regex literals incl. regex_rewrite) | |
| matcher `starts_with` | 11 | |
| matcher `in_table` | 6 | |
| matcher `contains` | 4 | |
| matcher `ends_with` | 2 | |
| matcher `one_of` | 2 | |
| matcher flag `icase` | 1 | |
| condition `any` | 6 | |
| condition `not` | 6 | |
| condition `all` | 5 | |
| condition `test: {of: EXPR, in_table: T}` | 2 | |
| template refs `$n` / `$0` | 50 | |
| template refs `{output}` | 23 | |
| template refs `%n` (regex capture of the rule's `when`) | 15 | |
| step `recipe('set','out')` (sub-recipe call) | 12 | emory |
| step `table_lookup(table, default[, col])` | 12 (4 with a column index; 1 with a templated default `'{hospital}_ED'`) | emory |
| step `regex_rewrite(re, repl)` | 3 | emory bed_wildcard |
| step `take_before(sep)` | 3 | emory |
| non-recipe sections handled by the same loader: `vendors` 4 files, `dispatch` 1, `kinds` 1, `tables` 2, `coding` 1, `tz` 2, `value_rules` 0, `options` 0 | | |

## 2. Compiler constructs with zero uses in shipped profiles

Steps: `trim`, `upper`, `lower`, `prefix`, `suffix`, `replace`, `zero_pad`, `int_pad`, `take_after` (9 of 13 step kinds).
Matcher `equals` as an explicit key (the bare-string form is used). Condition `text:` (whole-input predicate, 0 uses).
`value_rules` and `options` sections are not in any shipped profile (tests only; `value_rules` is exercised by the router
tests and bed_rows tests, so it stays).

Not zero but test-dependent: the 9 steps above appear in test fixtures (`core/tests/fixtures/profile/site_a.yaml`:
`upper`, `prefix`, `int_pad`; recipe_test and profile_test cover each op). Deleting them means editing those tests.

## 3. Proposed fixed vocabulary

Keep exactly what the Emory profile needs; everything else is removed at load time with `unknown_transform` / `unknown_key`.

1. component pick: `$n`, `$0` (whole text), `{output}` (earlier output).
2. table lookup: `table_lookup(table, default[, col])`; `in_table` matcher and `test.in_table`.
3. regex capture: `regex` matcher on a component, `%n` in templates, `regex_rewrite(re, repl)` (3 uses, needed by bed_wildcard).
4. default: literal template text; table-lookup default; the final catch-all rule without `when`.
5. condition: `components` count/list, `cN` matcher (bare equals, starts_with, ends_with, contains, one_of, in_table, regex, icase), `all`/`any`/`not`.

Honest gap: five primitives alone do not express the shipped Emory profile. Three more are needed and are kept:
`recipe()` (12 uses, composes bed_wildcard into 5 callers), `take_before` (3), and rewrite lists `then`/`post` (8 uses,
conditional output rewrites such as `{bed}-01`). Dropping `recipe()` would mean duplicating the wildcard rules 12 times;
dropping `then`/`post` would mean encoding each into extra rules. Recommendation: vocabulary = the five above plus
`recipe()`, `take_before`, `then`, `post`. Removed: 9 steps, explicit `equals`, `text:`.

## 4. Size estimates after the shrink

The R7 target (compiler and interpreter become "a loader filling plain structs") holds only if `recipe()` and `then`/`post`
go too; with them kept the engine remains an interpreter. Estimates:

| Part | Now | After (vocabulary of section 3) | After (also no recipe()/then/post) |
|---|---|---|---|
| recipe_compile.cpp | 677 | about 430 (drop 9 step branches, `text:`, `equals` key; keep matchers, cond tree, template/steps parser) | about 300 (template parser reduced to `$n`/`{x}`/`%n` pieces and a lookup step) |
| interpreter in recipe.cpp (exec..run_then) | about 260 | about 190 (4 step kinds instead of 13) | about 130 |
| profile_loader.hpp (internal class) | 209 | about 190 | about 190 |
| Combined compiler + interpreter | about 937 | about 620 (-34%) | about 430 (-54%) |

Second column is the safe step (no profile edits). Third column requires rewriting emory.yaml (about 25 rules grow) and
re-verifying all 21 + 51 examples; not recommended unless the owner wants data-only rules.

## 5. What REQ-019 and REQ-021 tests need

REQ-019 (validator rejects bad profiles; one failing fixture per defect class):
- keep one fixture per remaining class: unknown_table, duplicate_id, shadowed_rule, bad_regex, unknown_transform (now
  also the way a removed step is rejected: add `trim`, `zero_pad` as unknown_transform cases), undefined_output,
  component_range, bad_capture, bad_template, bad_predicate, reserved_name, recipe_cycle, unknown_recipe, unknown_key,
  wrong_type (the 19 `err_*.json` plus yaml fixtures, no change for kept classes).
- delete or convert the cases that exercise removed steps (profile_test cases for upper/prefix/suffix/replace/
  zero_pad/int_pad/take_after; recipe_test equivalents; site_a.yaml/json uses of `upper`, `prefix`, `int_pad` with their examples).
- `unknown_hook` and the `hook` key are already gone (R13); profile_test asserts they are `unknown_key`.

REQ-021 (Emory parity with goldens): no test change if the section-3 vocabulary is chosen. The inputs are the emory
goldens (`emory_test`, `golden_replay.hpp`, `tests/fixtures/profile` goldens) and the 51-line `emory_examples.yaml`
plus the 21 `site_a` examples run through `profile_tool_test`; they must pass byte-for-byte on the compiled
`profiles/site/emory.profile.json` (the compiled JSON itself must not change, so `profile_parity.cmake` stays green).
