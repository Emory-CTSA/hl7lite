# REQ-076 validate plan (planner 2026-11-19; owner answers pending)

# Blueprint: REQ-076 / DES-058 / ISS-424..426 (validate)

Status: read-only. `trace-req REQ-076`: implemented_by DES-058, contains ISS-424/425/426, uncovered impl and test. Nothing was edited, built or run, apart from read-only `sha256sum` and a YAML stats script.

## 0. Findings (fix before or with ISS-424)

| # | What / where | Impact | Fix |
|---|---|---|---|
| F1 | `profiles/hl7/hl7_structures/HASHES` is stale for all 11 versions. Commit 51cc827 (S7) rewrote the header comment of every YAML (`tools/gen_hl7_structures.py` became `tools/codegen/gen_hl7_structures.py`) and did not refresh HASHES. The content is otherwise unchanged. | Nothing pins the in-repo structures today, and a generator that checks HASHES would refuse to run. | Recompute HASHES (sha256 of each file as it is now) in the ISS-424 commit. The new pin test asserts HASHES == the files, so this drift is caught next time. Proposed regression test: `test_field_rules.py::test_hashes_pin_the_yaml`. New ISS item proposed. |
| F2 | `Message::field` numbers FHS/BHS like any other segment (message.hpp:191-207: only MSH is special). So Message FHS field 1 is HL7 FHS-2, the encoding characters. | Any rule lookup by HL7 number is off by one for FHS/BHS. | In the validator, map HL7 n = Message n + 1 for FHS/BHS, and mark FHS/BHS-1/2 and MSH-1/2 as `raw` in the generator. Optional: document it in message.hpp. Test case in validate_test.cpp. (Q8) |
| F3 | DES-058 says the version comes from `PlanRoutingTable::version_index(MSH-12)`. That does not work: (a) the routing versions are v22..v291 (14, from external hl7spec) while the structures have v21..v281 (11; no v271/v282/v29/v291), so the indexes differ; (b) version_index silently falls back to v251 (plan_routing.cpp:220-235), so `unknown_version` cannot be detected. | Wrong rules for a version without a structures file; no unknown-version issue. | FieldRuleTable gets its own `version_index` using the same MSH-12 normalization (digits until the first non-digit, dots dropped), exact or nearest lower. Amend the DES-058 text. plan_routing.cpp stays untouched, which keeps the extract symbols identical. (Q1) |
| F4 (data) | v25 YAML has max `reps` 1 (only 0/1), while v24 and v251 have up to 200. v281 has `len` 0 everywhere; v27/v28 have len ≤ 256. | too_long never fires for v281. v25 repetition limits may be an extraction loss in HAPI. | Document it in the generated header; owner check (Q13). |

## 1. Rule table (ISS-424, DES-058)

**Source and lock rule:** read only `profiles/hl7/hl7_structures/v*.yaml`, which is in the repo; the external hl7spec checkout is never read. The lock is HASHES: every vNN.yaml needs a matching sha256 line, otherwise exit with nothing written (same behaviour as `check_lock`). The generated header records the sha256 of HASHES. Because the inputs are in the repo, the pin test always runs (it is not opt-in like `test_live_*`).

**Generator** `tools/codegen/gen_field_rules.py` (new; a sibling, not part of gen_routing_tables.py, because the sources and lock rules differ). It reuses `tag` and `fit` from gen_routing_tables.
- `check_hashes(sdir)`, then `load(sdir)` gives {version: (datatypes, primitives, segments)}.
- `resolve_type(v, t)` gives (check id, type record):
  - composite in `datatypes` (incl. CM_*): ncomp = len(components); per component max subcomponents = len(datatypes[c]), or 1 for a primitive, or 0 (unchecked) for NULLDT.
  - primitive (in `primitives`, or DT/DTM/ID/IS/TM/TN/TS where unlisted): type 0 (1 component, no subcomponents).
  - `Varies`, `CM`, `NULLDT`: type 1, unchecked.
- Check ids: NM, SI, DT, DTM, TS (TS.1 as DTM; also v22-v24 `TSComponentOne`), ID, IS, SN, CQ; anything else is `none`.
- Rule tuple (max_len, max_reps, type, check, flags) is deduplicated into `rules`. A per-segment run of u16 rule ids is deduplicated into `pool`, like the routing pool.
- Estimate: 1443 segments, 923 unique runs, 14,831 pooled ids, about 50 KB file (routing: 40 KB).

**Binary format** "H7FR1\0\0\0", little endian, offsets from the file start:

| block | layout |
|---|---|
| header 64 B | magic[8], u16 nver, u16 0, u32 vers_off, segs_off, nseg, pool_off, pool_len (u16 count), rules_off, nrule, types_off, ntype, subs_off, nsub, body_len, u32 0 |
| vers, nver × 24 B | name[16] NUL padded ("v251"), u32 seg_first, u32 seg_count |
| segs, nseg × 12 B | u32 tag (plan_routing_key packing), u32 pool_first, u8 nfield, u8 last_req (highest required field, 0 none), u16 0. Sorted by tag within a version. |
| pool | u16 rule id per (segment, field n), at pool_first + n − 1 |
| rules, nrule × 12 B | u32 max_len (0 = none), u16 max_reps (0 = unbounded), u16 type, u8 check (FieldCheck), u8 flags (bit0 req, bit1 raw, bit2 unchecked type), u16 0 |
| types, ntype × 4 B | u16 sub_first, u8 ncomp (0 = unchecked), u8 0. Type 0 = primitive, type 1 = unchecked. |
| subs | u8 max subcomponents per component (0 = unchecked) |
| trailer | SHA-256 of everything before it |

- Segment lookup: binary search over at most 175 tags per version, not the routing PHF. The PHF probe is private to PlanRoutingTable, and validate does one lookup per segment. Switch to the PHF only if profiling shows the lookup matters.
- Outputs:
  - `core/generated/hl7/field_rules.v1.h7fr`
  - `core/generated/hl7/include/hl7core/generated/hl7/field_rules.hpp`: `kFieldRulesFile[]`, `kFieldRulesFileSize`, `kFieldRuleVersions[]`, `enum class FieldCheck : uint8_t` and `kFieldCheckCount`, generated so the Python and C++ ids cannot drift.
- `fit()` checks every width (u16 rule ids, u8 nfield ≤ 255 (max is 72), u16 reps ≤ 65535 (max 200), pool ≤ u32).

**Versions without a structures file (Q1):** exact match, else the nearest lower structures version plus a `version_substituted` warning (v271→v27, v282/v29/v291→v281). Empty, non-numeric or below v21 gives `unknown_version` (error), and only that issue is reported for the message.

**Pin test** `eval/tests/python/unit/test_field_rules.py` (always runs):
- build(in-repo YAML) == committed .h7fr ("rerun gen_field_rules.py");
- HASHES == the files (F1);
- the generator refuses a tampered tmp copy and writes nothing;
- spot rules through a small reader in the test: v251 PID-3 req and unbounded; MSH-1/2 raw; OBX-5 unchecked type; v281 max_len 0; v251 TS check id with ncomp 2; SN ncomp 4; CQ check id.

## 2. Issue codes and API (ISS-425)

| code | name | severity | offset points at |
|---|---|---|---|
| 0 | unknown_version | error | MSH-12 start (MSH start when absent) |
| 1 | version_substituted | warning | MSH-12 start |
| 2 | unknown_segment (non-Z) | error | segment start |
| 3 | required_missing (absent, empty, or separator-only: Q3) | error | field start; segment end when absent |
| 4 | too_long (UTF-8 bytes per repetition) | warning | first repetition over max_len |
| 5 | too_many_repetitions | error | first extra repetition |
| 6 | too_many_components | error | first extra component |
| 7 | too_many_subcomponents (Q5) | error | first extra subcomponent |
| 8..14 | bad_nm, bad_si, bad_dt, bad_dtm (DTM and TS.1), bad_coded_format (ID/IS), bad_sn, bad_cq | error | the failing component |

Rule: at most one issue per (segment, field, code) (Q9). Issues are kept in message order.

C++ signatures:
- `core/parse/dispatch/include/hl7core/parse/dispatch/field_rules.hpp` (sibling of plan_routing.hpp):
  - `enum class FieldRuleErr : uint8_t { ok, truncated, bad_magic, bad_hash, bad_layout };` and `const char* field_rule_err_name(FieldRuleErr);`
  - `class FieldRuleTable`:
    - `static FieldRuleErr load(std::span<const uint8_t>, FieldRuleTable&, bool copy = true);`
    - `static const FieldRuleTable& builtin();`
    - `struct VersionMatch { int index; bool exact; }; VersionMatch version_index(std::string_view msh12) const;`
    - `const FieldRuleSeg* segment(unsigned v, uint32_t tag) const;`
    - `const FieldRule& rule(const FieldRuleSeg&, unsigned field) const;`
    - `TypeLimits type(uint16_t) const;`
  - Immutable, move-only, same as PlanRoutingTable.
  - load() checks magic, SHA, every offset and length, tags sorted and non-zero per version, pool ids < nrule, type < ntype, sub runs inside `subs`, check < kFieldCheckCount, unique non-empty version names.
- `core/parse/include/hl7core/parse/validate.hpp`:
  - `struct ValidationIssue { uint32_t segment; uint32_t offset; uint16_t field; uint8_t code; uint8_t reserved; };` 12 B, trivially copyable, integers only (static_assert). Offset is relative to `Message::body()`.
  - `struct ValidationReport { std::array<uint64_t, kValidationCodeCount> counts{}; std::span<ValidationIssue> issues; size_t kept = 0; int version = -1; uint64_t errors() const; uint64_t warnings() const; bool truncated() const; void reset(); };`
  - `class Validator { public: explicit Validator(const FieldRuleTable& = FieldRuleTable::builtin()); void validate(const Message&, ValidationReport&) const noexcept; };`
  - `const char* validation_code_name(uint8_t)` and `ValidationSeverity validation_severity(uint8_t)` return fixed ASCII.
- **Issue-list bound:** `issues` is a span of the caller's storage, and its size is the bound. Empty (the default) means counts only. No literal cap anywhere.
- **Threading:** table and Validator are immutable; validate() is const and does not allocate. The Validator owns one `TimeParser(Site{})` (no tz block, so UTC, no tzdb). The only per-thread scratch is the caller's report and span.

**Walk:** MSH-12 gives the version. Then per segment: `exact_tag`, then `segment()`. Z or unknown segments skip the fields. Fields are read through `FieldCursor` for n = 1..max(field_count, last_req):
1. absent or empty: required check only;
2. `""`: null, so present; skip the other checks (Q2);
3. raw flag: skip;
4. repetitions are split only when `has_rep(i)` (else the field is one repetition). This is correct after `escape_flag = false`, only slower;
5. per repetition: length, then the component count by memchr loop with early exit at ncomp + 1, then subcomponents only if memchr finds `sub` in the field, then the datatype check;
6. fields beyond the spec count are not checked (Q10).

## 3. Datatype checks (raw text, no unescape)

| type | accept | decoder |
|---|---|---|
| NM | `dec_parse(t).status != NumStatus::bad`: [+-]digits[.digits], ".5" and "5." ok, no exponent, no spaces; too_wide (>18 digits) is valid | decoders/dec.hpp `dec_parse` (not `parse_double`, which accepts exponents) |
| SI | first byte a digit and `i64_parse(t).status == ok`: no sign. The 4-digit limit is the len check. | ints/dec.hpp `i64_parse` |
| DT | digit count 4, 6 or 8, no offset or fraction, and `TimeParser::parse` ok (calendar) | time.hpp |
| DTM | `TimeParser::parse(t)` ok. out_of_range is valid (format ok). bad_offset (off the 15-minute grid, snap 0) and second 60 are bad. (Q7) | TimeParser (UTC Site) |
| TS | component 1 as DTM; TS.2 not checked | same |
| ID / IS | bytes 0x20..0x7E, no leading or trailing space, no escape character (Q6); table values out of scope | none (byte loop) |
| SN | SN.1 `cmp_op >= 0`, SN.2 NM or empty, SN.3 `sn_sep >= 0`, SN.4 NM or empty; more than 4 components is too_many_components | engines/cmp.hpp `cmp_op`, `sn_sep`, plus `dec_parse` |
| CQ | CQ.1 NM or empty; CQ.2 (CE/CWE) not checked | `dec_parse` |

- **Components:** for a primitive type the datatype check runs on component 1 (any excess is already counted).
- **Escapes:** escaped separators (\S\ \R\ \T\ \E\) are not separators, so the raw split is correct. An escape inside NM/SI/DT/DTM/ID/IS fails the format check. Length counts raw bytes including escape sequences (Q4).
- **Empty:** an empty component is not checked. `""` (the whole field) is null.

## 4. Tests

`eval/tests/core/validate_test.cpp`: Catch2, tag `[validate]`, synthetic messages only, no phi_* files. Each TEST_CASE carries `// frugal: verifies REQ-076`; the table cases also `verifies DES-058`.
- a clean v2.5.1 ADT and ORU give zero issues;
- unknown_segment: XYZ counted, ZPI ignored;
- required_missing: empty, absent (short segment), separator-only; `""` is not missing;
- too_long: a warning in v251, never in v281;
- too_many_repetitions: same result with `ParseOptions{false}`;
- too_many_components (SI "1^2", CX over ncomp); too_many_subcomponents;
- each datatype in section 3, with good and bad values;
- escapes: \S\ inside ST is not a component;
- version: exact, substituted (2.7.1), unknown ("", "X");
- bound: span 0 gives counts only; span 2 with 5 issues gives kept 2, truncated, counts 5;
- FHS/BHS numbering (F2);
- table: builtin loads; tampered byte gives bad_hash; truncated input; builtin bytes == `core/generated/hl7/field_rules.v1.h7fr` (via HL7CORE_CORE_DIR);
- threads: hardware_concurrency() threads (minimum 2) share one Validator and get identical counts (meaningful under TSan).

Other tests:
- Generator pin: `eval/tests/python/unit/test_field_rules.py` (section 1), `# frugal: verifies DES-058, ISS-424`.
- Runner smoke:
  - Adding `validate` to the hl7core manifest `tasks` puts it in the existing `test_native_op_checksums_match_the_oracle_on_fixtures` and `test_native_op_checksums_match_the_oracle_on_corpus_heads` (`\d+:\d+`, errors == KNOWN_ERRORS).
  - Add `test_hl7core_validate_checksum_is_pinned` to `eval/benches/tests/test_bench_operations.py`: a fixed errors:warnings per synthetic fixture, the same with `--reuse`. `# frugal: verifies ISS-426`.
- Markers the implementation adds:
  - `frugal: DES-058` on gen_field_rules.py compile/table_bytes and on FieldRuleTable;
  - `frugal: ISS-424` on check_hashes/main;
  - `frugal: REQ-076` and `frugal: ISS-425` on Validator, ValidationReport and the check functions;
  - `frugal: ISS-426` on the harness op hook and the runner's validate().
- Item coverage: give DES-058 `needs: impl, test`. REQ-076 impl and test are covered by these markers.

## 5. Performance

- parse/get/extract never call validate. Library proof: `eval/perf/symhash.sh` on release `libhl7core.a`, base 3cd6768 (gate_base tree) vs head. The diff may only *add* FieldRuleTable/Validator symbols; any changed hash for Message, parse, plan_routing or extract fails. This is why plan_routing.cpp is not touched (F3).
- Runner hook (ISS-426): the `get_task` runtime bool becomes `op_task`. The timed call is chosen at compile time: run's body becomes `template <class R, class Op>` with `GetOp` / `ValidateOp` (`Op::call(p, os)` gives `R::get` / `R::validate`), and the task string is dispatched once. A runtime `validate ? : get` branch would be inside the timer and add instructions to the get row. GetOp keeps the get loop code as it is.
- Screen:
  - `gate.py reg --base-sha 3cd6768 --rows auto --changed <ISS-426 files>`: runner files map to all rows (full-take, extract-bed), with the instruction screen at ≤ +0.2% (REG_INSTR).
  - parse and get have no pstat row, so run one-off `perf stat -e instructions:u` A/B of `hl7core_runner --task parse` and `--task get` (synth mixed/vitals/waveform, --threads 1 --budget 0, pinned). These must stay within REG_INSTR.
- validate's own cost: `--task validate` on the synth corpora (ns/msg and the ratio to parse). The benchmark row runs last (overnight priority), on a quiet machine, rerunning only the hl7core validate rows. No gate in v1 (Q14). PHI corpora: only the owner, by CLI.
- SPEC.md:
  - hl7core validate cell: "partial: `Validator::validate` field rules from the HAPI structures (unknown segment, required, length warning, repetitions, components, NM/SI/DT/DTM/TS/ID/IS/SN/CQ); no segment order or cardinality, no coded values";
  - add hl7core to the :187 list;
  - manifest `task_notes.validate`;
  - `validate/2` semantics unchanged.

## 6. ABI 8 sketch (with ISS-390; not built now)

- `typedef struct hl7c_validate_issue { uint32_t segment; uint32_t offset; uint16_t field; uint8_t code; uint8_t reserved; } hl7c_validate_issue;`
- `HL7C_API hl7c_status hl7c_validate(const char* msg, int64_t len, uint64_t* counts, int32_t ncounts, hl7c_validate_issue* issues, int64_t cap, int64_t* n_issues);` It parses internally: the C ABI has no message handle. It uses the builtin table, and `cap` is the bound.
- `HL7C_ENUM_VALIDATE = 12` (code names) and `hl7c_validate_severity(int32_t code)`. docs/ABI_CHANGES.md "ABI 8". Python: `_core.validate(buf, max_issues=0)` in the nanobind rewrite.

## 7. Sequence, scope, risks, questions

**Commits** (branch phase-d; subjects ≤ 72 chars, IDs in parentheses):
1. ISS-424: generator, generated table and header, HASHES refresh (F1), pin test, impact.json. Tests: `frugal test` (spec-tools selection).
2. ISS-425: FieldRuleTable, Validator, CMake, validate_test.cpp, impact.json. Tests: `frugal test` (core), the symhash check, then the stage-end ASan run once (`tools/test_matrix.sh stage`).
3. ISS-426: harness op hook, runner validate(), manifest, SPEC.md, bench test. Tests: `frugal test --cmd-file tools/bench_tests.cmd`, then the perf screen in section 5, then the validate row (last).

The runner's `validate()` uses a Validator built before the timer (namespace scope, or forced in prep) and a count-only report: `a` += errors(), `b` += warnings(). Guard `kHasValidate` under `HL7CORE_RUNNER_LEGACY_LIB`.

**Edit scope:**
- ISS-424:
  - `tools/codegen/gen_field_rules.py` (new)
  - `core/generated/hl7/field_rules.v1.h7fr` (new)
  - `core/generated/hl7/include/hl7core/generated/hl7/field_rules.hpp` (new)
  - `profiles/hl7/hl7_structures/HASHES`
  - `eval/tests/python/unit/test_field_rules.py` (new)
  - `.frugal/impact.json` (spec-tools tests and srcs)
- ISS-425:
  - `core/parse/dispatch/include/hl7core/parse/dispatch/field_rules.hpp` (new)
  - `core/parse/dispatch/field_rules.cpp` (new)
  - `core/parse/include/hl7core/parse/validate.hpp` (new)
  - `core/parse/validate.cpp` (new)
  - `core/CMakeLists.txt` (sources)
  - `eval/tests/core/validate_test.cpp` (new)
  - `eval/tests/core/CMakeLists.txt`
  - `.frugal/impact.json` (core tests and surface)
- ISS-426:
  - `eval/benches/runners/cpp/harness.hpp`
  - `eval/benches/runners/hl7core/hl7core_runner.cpp`
  - `eval/benches/runners/manifest.json`
  - `eval/benches/SPEC.md`
  - `eval/benches/tests/test_bench_operations.py`

New headers are installed by the existing directory globs (core/CMakeLists.txt:117-120). Run packaging at phase close-out.

**Hardware constants:** none. The issue bound is the caller's span, the test thread count comes from hardware_concurrency(), and the table widths are format checks, not tuning.

**Risks:**
- F1–F4.
- HAPI `len` meaning differs by version (characters vs bytes; v2.7+ conformance lengths).
- `CM`/`Varies` give no component checks.
- Unescaped `&` in real ST text will raise too_many_subcomponents counts.
- About 300 KB of generated header text (compile time).
- The harness template doubles the code of the op loop.

**Open questions (recommendation first):**

| Q | Options | Recommendation |
|---|---|---|
| Q1 version (F3) | (a) own exact or nearest-lower lookup, substitution warning, unknown is an error and stops; (b) routing fallback to v251, silent; (c) unknown skips with no issue | (a); amend the DES-058 text |
| Q2 `""` on a required field | present / missing | present (null), other checks skipped |
| Q3 separator-only required field ("^^") | empty / present | empty (required_missing) |
| Q4 length unit | raw bytes incl. escapes / unescaped bytes | raw bytes (cheap; matches "UTF-8 bytes") |
| Q5 subcomponent check | own code 7 / fold into 6 / drop | own code |
| Q6 ID/IS format | printable ASCII, no edge spaces, no escape / only "no escape" | the first |
| Q7 DTM edges | out_of_range valid; bad_offset and second 60 bad / all bad | as stated |
| Q8 FHS/BHS (F2) | shift in the validator / report unknown | shift; doc note in message.hpp |
| Q9 one issue per (segment, field, code) | yes / per repetition | yes |
| Q10 extra fields beyond the spec | not checked / warning | not in v1 |
| Q11 OBX-5 typed by OBX-2 | later / v1 | later |
| Q12 F1 as a new ISS item | yes / fold into ISS-424 | new item, fixed in the ISS-424 commit |
| Q13 v25 reps ≤ 1, v281 no len (F4) | accept / re-extract from HAPI | accept and document; re-extract only if wanted |
| Q14 validate cost budget | none (report) / a ceiling vs parse | report only in v1 |

Offer: this repo has `.frugal/`. I can record this plan as items with the `frugal-capture` skill: an ISS for F1 (stale HASHES), an ISS for F2 (FHS/BHS numbering), the DES-058 amendment for F3, and `needs: impl, test` on DES-058. You decide; I have not created any.

## Owner answers 2026-11-19
Q1 own version lookup: exact, else nearest lower + version_substituted warning; unknown -> unknown_version error, stop; amend DES-058. Q2 "" is present (null). Q3 separator-only is required_missing. Q4 length on raw bytes incl. escapes. Q5 too_many_subcomponents own code. Q6 ID/IS printable ASCII, no edge spaces, no escape. Q7 DTM out_of_range valid; off-grid offset and second 60 bad.
Q8 FHS/BHS shifted to HL7 numbering in the validator (doc note in message.hpp). Q9 one issue per (segment, field, code). Q10 fields beyond the spec not checked in v1. Q11 OBX-5 checked by its OBX-2 type in v1 (NM/SI/DT/DTM/TS/SN/CQ rules; unknown OBX-2 types unchecked). Q12 F1 (stale HASHES) is its own item, fixed in the ISS-424 commit with a pin test. Q13 F4 gaps accepted and documented in the generated header. Q14 validate cost reported only (ns/msg, ratio to parse).
