# Step 6 handoff (R13, R6, R7)

Status 2026-11-14: done. R6 closed by ISS-286 (examples moved to the profile tool; the loader deviation below is resolved), R7 done at the middle option (may revisit later), R13 done with leftovers (`list_push_i16` deleted, ISS-285; `BedOutputs::find` and duplicates in ISS-235; `NumberStats` in step 8).

## R13 deletions (evidence: frugal refs/grep before each)
- HookRegistry/HookFn/HookArgs/HookOutputs: product callers were only `HookRegistry{}` (extract.hpp:108 fixed; bed_rows.cpp already fixed by the other agent; legacy_rows gone). Removed the whole hook concept: DSL `hook` rule key and `hooks` section, `Rule::hook`, `Profile::hooks`, `LoadOptions` (struct removed; `load_profile(text)`), `ProfileErr::unknown_hook`, `Code::hook_failed/not_ready`, `Resolver::ready/unbound_hook`, tool `--hook`. No shipped profile uses hooks. Fixtures: site_a.json/yaml hook replaced by `take {a:$2,b:$1}` (same example result); `err_unknown_hook.json/.yaml` git rm'd. Resolver ctor now `Resolver(profile, memo_entries = 4096)`; updated emory_test, golden_replay.hpp, extract_test, time_test (one-liners outside my list).
- Resolver::engine_for: tests only (router_test); deleted, tests use `plan_for(...).single_engine()` (single_engine kept: profile.cpp value_rules uses it).
- RoutingTable::plan_narrowing/plan_unbuilt/version_name/bytes: tests only; deleted; router_test uses `generated::kRoutingVersions` and `.none()` checks.
- KEPT (used by bench): routing_version_index, obx5_plan (dispatch_bench, hl7core_runner), free engine_plan (hl7core_runner); router_bench uses the member engine_plan.
- Message::emit: needed by fuzz_test/message_test -> moved to test helper `testutil::emit(m, out)` in new core/tests/text_helpers.hpp (uses detail::MessageAccess).
- unescape() and detail::hex_val: tests plus simd_bench only -> moved to `testutil::unescape` in text_helpers.hpp (text_test, fuzz_test, simd_bench include it; simd_bench.cpp edited: include + 1 call).
- check_examples/ExampleFailure moved from recipe.hpp/cpp to the profile tool library (profile_yaml.hpp/.cpp). recipe_test "fixture examples" test removed (profile_tool_test already runs check_examples on site_a, now marked verifies REQ-021).

## R6 split
- core/src/recipe_compile.cpp (new, 677 lines): the DSL compiler (Loader::matchers..rule, regex, field_ref). core/src/profile_loader.hpp (new, 281, internal): Loader class, helpers, `Fld` descriptor. Namespace `hl7core::profile_impl`. CMake: added src/recipe_compile.cpp to hl7core.
- Section loaders options/tz/tables/vendors/dispatch/kinds/value_rules/coding rewritten over `Loader::fields(Fld table)` + `each_item/each_named/unique_id/field_at/cond_at`; marker `// frugal: REQ-019` on Fld and fields(). Error codes/paths unchanged.
- (Resolved by ISS-286.) Deviation: the `examples` LOADER stayed in profile.cpp. profile_test (must pass unchanged) asserts examples validation errors and `p.examples.size()==21`; moving it would change that test. Only `check_examples` moved out; nothing at runtime calls it (Session/Extractor do not).
- `kinds` output key: single constant `kKindOutputKey` at top of profile.cpp (used for check_keys, field read, error Seg).
- Lines: profile.cpp 1835 -> 733; recipe.cpp 557 -> 489; recipe.hpp 209 -> 150; profile.hpp 318 -> 311; new: recipe_compile.cpp 677, profile_loader.hpp 281.

## R7
.frugal/plans/dsl-shrink-proposal.md (survey only).

## For the lead
- bed_rows.cpp:392 / legacy_rows.cpp:231: nothing left to do (already `Resolver(prof_)`-compatible? check: bed_rows.cpp no longer references HookRegistry; legacy_rows.cpp is deleted).
- docs/PROFILES.md still documents hooks (lines ~243-246, 331, 345, 452) and `engine_for` (~308): not yet edited (time); to do.
- yaml tool still emits/accepts `output:` in kinds (other agent's rename).

## Fixes after review
- 4 docs/PROFILES.md: hooks removed (contents link, top-level `hooks` key, rule `hook` key, Hooks section, merge row,
  `--hook` usage, unknown_hook, LoadOptions/Resolver(…, hooks) snippet); `engine_for` -> `plan_for(...).single_engine()`;
  `check_examples(profile)` now cited in the tool library; `load_coding()` cited in coding_compile.hpp; Transforms section
  lists the four surviving steps plus the whole rule vocabulary. Kinds section already said `record`.
- 5 profile.hpp: the two `load_coding()` comments point at core/tools/profile/coding_compile.hpp; run-time reader
  `CodingTable::load(ptr, size, expect)` stays in coding.hpp.
- 6 R7 shrink (middle option): Step::Op = {take_before, regex_rewrite, table_lookup, recipe}; `Step::a/b` -> `Step::text`;
  `Frame::arg` scratch removed; removed names fall to `unknown_transform` (load_profile and hl7core-profile). Kept
  explicit `equals` (needed by vendor `match` and `test`, which have no bare-string form; the proposal missed this) and
  `text:` (shared with dispatch/value_rules; bed_rows.cpp reads Term::Src::text): owner call if they should go.
  REQ-021 marker already on Resolver::exec; REQ-019 markers unchanged.
- Lines: recipe_compile.cpp 677 -> 651, recipe.cpp 489 -> 427 (interpreter exec..run_then about 260 -> 198),
  recipe.hpp 150 -> 150. The "about 620 combined" target in the proposal is compiler + interpreter part only
  (430 + 190), not the whole recipe.cpp (kind_for/plan_for/vendor_for/memo stay); actual 651 + 198 = 849. The
  compiler estimate of 430 was optimistic: the step branches were about 30 lines; the rest (matchers, cond tree,
  template head, split_call, then/assigns/rule) all serve the kept vocabulary.
- Tests: profile_test: deleted replace('')/zero_pad(0|300)/int_pad(x) cases, converted upper(1)/upper(/prefix('x)/
  zero_pad('3')/trim/prefix('{nope}') to take_before/table_lookup equivalents, added 9 unknown_transform cases (one per
  removed name). recipe_test: deleted trim/upper/lower/prefix/suffix/replace/zero_pad/int_pad/take_after transform cases
  and the two `test.of "$1 | upper"` cases; converted prefix escape case to table_lookup default, the composite
  upper|table_lookup|lower case to two take_before/table_lookup compositions, nested `| suffix('!')` to
  `| take_before('>')`. profile_tool_test: new yaml/err_removed_step.yaml -> unknown_transform.
- Fixtures rewritten: core/tests/fixtures/profile/site_a.yaml + site_a.json rule icu41_fix (`int_pad(2) | prefix`)
  -> take `$2` + then `{bed regex ^(410[78])-(\d)$} -> %1-0%2` (same results, same rule id); err_bad_template.json
  `upper(` -> `take_before(`. tests/fixtures/profile: none used a removed step.
- ctest build/a-step6: 391/391 pass.

## Tests
- build/a-step6: hl7core, hl7core_profile_tests, hl7core-profile build; `hl7core_profile_tests`: all 283 assertions in 17 cases pass (emory goldens all equal).
- `hl7core_tests` binary NOT built: capi_test.cpp (other agent's mid-rename, HL7C_KIND_*) fails to compile; all my test objects compile. Also c_abi_test/compat clients fail (other agent). Not re-run after: router/message/text/fuzz/recipe/profile/time/emory/extract tests need a rerun once capi_test compiles.
- `frugal index` done; `frugal test --changed` not completed (build blocked as above).
