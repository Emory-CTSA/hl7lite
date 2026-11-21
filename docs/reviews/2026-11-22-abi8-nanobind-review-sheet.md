# ABI 8 + nanobind: owner review sheet (prepared 2026-11-21 night)

Sources: `.frugal/plans/abi8-nanobind.md` section 7 and the section 2 amendments, `cabi/include/hl7core/cabi/hl7core_c.h`,
`bindings/python/src/bindings.cpp`, `docs/ABI_CHANGES.md`, `docs/MIGRATION.md`, `git log f09ea83..HEAD`.
Commits: ABI 8 bump ccbd7fb; core get helpers dfe2bbf; hl7c_validate_* 61f87f7; abi8 compat pin 1485b2b; nanobind f66dd9e;
split API removal d782cb3; Python Message/Validator/set_extras(None) 1c11b6c; Validator cap 3656a06; to_arrow 1c70616;
hl7core-py bench rows 34a01fc. MATCH = as planned; DEVIATES = differs (stated).

## Section 7 points
| # | Point | Implemented | Verdict | Open choice (recommendation) | Risk |
|---|---|---|---|---|---|
| 1 | Message handle create + parse(m, ...) + free (not a literal parse/_free) | ccbd7fb, header 352-361; Python re-parse on one handle | MATCH | edit REQ-077 wording to create/parse/free (yes) | low |
| 2 | `flags` with only HL7C_MESSAGE_NO_ESCAPE_SCAN; unknown bits -> E_ARG pos 3; Python `escape_scan=True` | ccbd7fb | MATCH | keep the flags word (keep) | low |
| 3 | get index rules (0 = whole; field 0 = segment; NULL = absent; negative seg = absent) | dfe2bbf, ccbd7fb | MATCH + negative field/rep/comp/sub -> E_RANGE / Python ValueError | negative seg absent vs error: keep (find_segment's -1 feeds get) | low |
| 4 | D5 explicit HL7C_NO_EXTRAS; never calling set_extras stays an error | ccbd7fb, bindings.cpp:514 | MATCH | none; note: with NO_EXTRAS every column must be covered, undecoded parts are counted, not stored | medium (misreading "extras off") |
| 5 | Validate takes a parsed message; C offsets body-relative; Python converts to caller-data offsets | 61f87f7, 1c11b6c, 3656a06 | MATCH | buffer-taking Python convenience (not until asked) | low |
| 6 | Enum group 5 retired; VALIDATE = 12, PARSE_ERROR = 13; HL7C_DEPRECATED kept | ccbd7fb | MATCH | renumber (no) | low |
| 7 | S2: count views, BufferError on a store while views live; to_arrow counts | f66dd9e, 1c70616 | MATCH | (a) keep error; (b) explicit detach/copy helper if users ask (a now) | medium (users holding views across a store) |
| 8 | Message.get returns bytes (copy); span() zero-copy | 1c11b6c | MATCH | get_str convenience (leave) | low |
| 9 | Parse errors raise MessageError(code) | 1c11b6c | DEVIATES slightly: payload is the code name (str), not an int | add an int `.code` attribute if callers need it | low |
| 10 | abi3 for CPython >= 3.12, requires-python unchanged, HL7CORE_PY_STABLE_ABI fallback | f66dd9e | MATCH | check the `gate_ab --python` result (tonight's timing block) before release | medium (abi3 speed cost not yet measured) |
| 11 | _bench and _testing on nanobind, in bindings/python/src | f66dd9e | MATCH | none | low |
| 12 | NOMINSIZE; leak warnings off | f66dd9e, bindings.cpp:336 | MATCH | none | low (a real exit-time leak is silent) |
| 13 | hl7core-py parse row per message; parse/2 and get/3 tags kept | 34a01fc | MATCH | none | low |
| 14 | pybind11 dropped; keep eval/benches/glue/nb/core_nb.cpp; glue moved to hl7io | requirements.txt nanobind==3.1.0 | PARTLY DONE: core_nb.cpp and the glue directory unchanged | (a) delete core_nb.cpp now that B1 is in (yes); (b) glue move to hl7io: this phase or defer | low (stale prototype drifts) |
| 15 | Profile-tool pin errors keep coding_* names as tool codes | ccbd7fb, tools/codegen/profile/coding_compile.hpp | MATCH | none | low (C callers matching those SiteError names see them gone) |

## Decisions taken in phase E that were not in section 7
- `Message.segment_name(i)` returns str, IndexError out of range; `segment_names()` returns list[str].
- `ValidationReport.counts` omits zero codes (a missing key means 0); built on access.
- Issue offsets index the caller's data.
- `max_issues` capped at 2^20 (`kValidatorMaxIssuesCap`), clamped with Hl7CoreWarning, not refused (owner: cap and warn).
- Negative positions raise ValueError; a non-buffer argument raises TypeError and leaves the handle unchanged.
- HL7C_NO_EXTRAS = -1; any other negative column E_RANGE; never calling set_extras -> E_BINDING at the first store, position -1.
- coding_* names left HL7C_ENUM_SITE_ERROR (ISS-403), a documented ABI 8 break.
- hl7c_validate_* never allocates (caller arrays; kept may be NULL; truncated when the sum of counts exceeds kept); an unparsed or
  failed message -> E_ARG position 1; additive within ABI 8 (pin 1485b2b).
- A failed hl7c_message_parse leaves the handle empty. To check: the review reports that a failed Python `Message.parse` replaces
  the held input before raising, while the B2 report said the new input is swapped in only after a successful parse.
- Message holds a Py_buffer until re-parse or dealloc (bytearray resize raises BufferError).
- Removed in ABI 8: hl7c_split_buffer, HL7C_SPLIT_*, HL7C_ENUM_SPLIT; Python _core.split_buffer, split_names, Session.add_buffer
  (hl7core_testing keeps equivalents).
- Records.to_arrow maps extras to large_list<struct>.

## To decide, by priority
1. Delete `eval/benches/glue/nb/core_nb.cpp` (point 14; recommend yes) and whether the glue move to hl7io is still wanted.
2. Read the `gate_ab --python` result before release (point 10).
3. MessageError: add an int `.code` attribute? (point 9)
4. Edit REQ-077's wording to create/parse/free (point 1).
5. Confirm the failed-parse input-swap behaviour above and add a test pinning it.
