# ABI 8 + nanobind plan (planner 2026-11-20; implemented overnight; owner review in the morning, section 7)

I've written the ABI 8 + nanobind blueprint below; the lead saves it as `.frugal/plans/abi8-nanobind.md`. Nothing was edited, built or run. Every decision has a recommendation, and the ones the owner may want to change are listed in section 7.

Before you start: `phase-e` is at **9102f8e**, not f5b3233 (the scope commit). The work is checked against 9102f8e.

## 0. Findings (decided here; listed so the owner sees them)

| # | What / where | Impact | Fix (in this plan) |
|---|---|---|---|
| F1 | ISS-390 says "today's pybind11 _core calls C++ directly". But `bindings/python/src/bindings.cpp` includes only `hl7core_c.h` and calls only `hl7c_*` (it links the static `hl7core_c`). | CON-011 is already met; the rewrite's real reasons are speed, S2, I7 and abi3. | Lead corrects the ISS-390 text. |
| F2 | `docs/ABI_CHANGES.md` has no "ABI 8 candidates" section. D5 is recorded only in `.frugal/plans/review-2026-11-19-code.md`. | ISS-405's "record" step was never written. | A2 writes D5 straight into "## ABI 8". |
| F3 | The live header includes `hl7core/generated/records/hl7core_schema.h` (changed in 962d40b). The abi7 pin uses `hl7core/hl7core_schema.h`. `eval/tests/core/CMakeLists.txt:146-150` only knows the two older paths. | An abi8 pin copied verbatim would not find its schema header. | A4 adds the third path to the `pin_schema` lookup. |
| F4 | The `hl7c_validate` sketch in `.frugal/plans/req076-validate.md` §6 parses inside the call. | That puts the parse inside the validate timer, which SPEC `validate/2` rules out. It also parses twice when combined with `hl7c_message_*`. | Validate takes an `hl7c_message*` (section 1). |
| F5 | Python `hl7core.parse_message(site, text)` already exists and means "one message to records". | A new `parse` would collide with it. | The message API is `hl7core.Message`; `parse_message` is unchanged. |
| F6 | `eval/benches/glue/CMakeLists.txt:29` compiles `split_abi7.cpp`; `c_ref.c` and `cffi_glue.py` call `hl7c_split_buffer`. | The glue build breaks at ABI 8. | A2 moves the glue to `hl7io_split_buffer` (ISS-409 Q7: "migrate at ABI 8"). |
| F7 | ISS-426 (tonight's validate agent) edits `eval/benches/SPEC.md` and `eval/benches/tests/test_bench_operations.py`. ISS-425 edits `eval/tests/core/CMakeLists.txt`. | These files overlap with lanes C and A4. | C1 waits for ISS-426 to merge; A3 and A4 wait for ISS-425. |
| F8 | Related but not in scope: review I6, `check_binding` + `resolve_text_items` run on every C store call (`core/parse/extract.cpp:197`). | D5 makes the fast no-extras paths reachable from C, but they still pay this per-message cost. | None here; the owner may schedule it. |

## 1. ABI 8: C declarations, ownership, errors, removals

### 1.1 Removals and changes
- Removed: `hl7c_split_buffer`, `HL7C_SPLIT_AUTO/BLANK/MLLP/MSH`, `HL7C_ENUM_SPLIT` (ISS-409).
  - `cabi/src/split_abi7.cpp` is deleted (`git rm`) and its line in `cabi/CMakeLists.txt:5,26` goes.
  - The CON-010 exception is removed (item edit, lead).
- Enum group value 5 is retired, not reused or renumbered: `hl7c_enum_name(5, i)` returns NULL.
- `HL7C_DEPRECATED` stays for future deprecations.
- ISS-403: `X(coding_missing)`, `X(coding_hash_mismatch)` and `X(coding_version_mismatch)` leave `HL7CORE_PROFILE_ERRORS` (`core/parse/sites/include/hl7core/parse/sites/site.hpp:58-60`).
  - `kSiteErrCount` goes from 23 to 20, so `HL7C_ENUM_SITE_ERROR` has 20 names. No other value moves (they were the last three).
  - The profile tool gets its own carrier in `tools/codegen/profile/coding_compile.hpp`: `struct PinError { const char* code = "ok"; std::string path; bool ok() const; }`, with the same three names as text.
  - `load_pinned_coding` returns a `PinError`; `profile_yaml.cpp:781,806` copies it into `ToolError`. The tool's output strings do not change.
- `#define HL7C_ABI_VERSION 8`. SOVERSION follows the header automatically (`cabi/CMakeLists.txt:19-24`).

### 1.2 Header additions (`cabi/include/hl7core/cabi/hl7core_c.h`)
```c
#define HL7C_ABI_VERSION 8   /* ... 8: hl7c_split_buffer/HL7C_SPLIT_*/HL7C_ENUM_SPLIT removed (ISS-409); HL7C_NO_EXTRAS (ISS-405);
                                the message handle hl7c_message_* (REQ-077, ISS-432); hl7c_validate_* (REQ-076, DES-058);
                                coding_* site error names removed (ISS-403) */
/* in hl7c_enum_group: 5 retired at ABI 8 (was HL7C_ENUM_SPLIT; NULL) */
  HL7C_ENUM_VALIDATE = 12,     /* hl7c_validate_issue.code names: 0 "unknown_version" .. 14 "bad_cq" (validation_code_name) */
  HL7C_ENUM_PARSE_ERROR = 13   /* hl7c_message_error codes: 0 "ok", "empty", "not_msh", "msh_too_short", "bad_separators", "too_large" */

/* D5 (ISS-405): hl7c_parse_plan_extractor_set_extras(e, HL7C_NO_EXTRAS): the binding has no extras column; every batch column
 * must be covered by an item (else HL7C_E_BINDING, position = the column); undecoded parts and unbound fields are counted, not
 * stored (value counts per ISS-278). Any other negative col: HL7C_E_RANGE. set_extras never called: store -> HL7C_E_BINDING, -1. */
#define HL7C_NO_EXTRAS (-1)

/* ---- Message (ABI 8; REQ-077, ISS-432) ----
 * A parsed index over the CALLER'S buffer: keep buf alive and unchanged until the next parse on this handle or its free; every
 * hl7c_span returned points into buf (elem_size 1). Absent (segment/field/part out of range): ptr NULL, len 0; present but
 * empty: ptr non-NULL, len 0. One thread parses at a time; const calls may run concurrently while no parse runs. A handle
 * reuses its index capacity across parses (no allocation in steady state). */
typedef struct hl7c_message hl7c_message;
#define HL7C_MESSAGE_NO_ESCAPE_SCAN 1   /* = ParseOptions{escape_flag=false} */
HL7C_API hl7c_status hl7c_message_create(hl7c_message** out);            /* HL7C_E_INTERNAL on a CPU without the build's ISA (ISS-406) */
HL7C_API void hl7c_message_free(hl7c_message* m);                         /* NULL is a no-op */
/* BOM / single MLLP frame stripped as parse(); HL7C_E_PARSE, position = byte offset (code: hl7c_message_error); unknown flag
 * bits: HL7C_E_ARG position 3; NULL buf: HL7C_E_ARG position 1. A failed parse leaves the handle empty (count 0). */
HL7C_API hl7c_status hl7c_message_parse(hl7c_message* m, const char* buf, int64_t len, int32_t flags);
HL7C_API int32_t hl7c_message_error(const hl7c_message* m);              /* Err of the last parse (0 ok; HL7C_ENUM_PARSE_ERROR) */
HL7C_API int64_t hl7c_message_segment_count(const hl7c_message* m);      /* 0 for NULL / failed */
HL7C_API hl7c_status hl7c_message_body(const hl7c_message* m, hl7c_span* out);   /* buf after BOM/MLLP removal */
HL7C_API hl7c_status hl7c_message_segment_name(const hl7c_message* m, int64_t seg, hl7c_span* out);
/* name: 1..4 bytes, NUL-terminated (else HL7C_E_ARG position 1); from < 0: HL7C_E_RANGE; *index = -1 when none. */
HL7C_API hl7c_status hl7c_message_find_segment(const hl7c_message* m, const char* name, int64_t from, int64_t* index);
HL7C_API int32_t hl7c_message_field_count(const hl7c_message* m, int64_t seg);   /* HL7 numbering (MSH counts MSH-1) */
/* 1-based HL7 positions; 0 = whole at that level: field 0 = the whole segment, rep 0 = the whole field (all repetitions),
 * comp 0 = the whole repetition, sub 0 = the whole component. MSH-1 and MSH-2 are never split (rep/comp/sub <= 1: the field,
 * > 1: absent). seg out of range (incl. -1 from find_segment): absent, HL7C_OK. Negative field/rep/comp/sub: HL7C_E_RANGE,
 * position = the value. Raw text: no unescaping. */
HL7C_API hl7c_status hl7c_message_get(const hl7c_message* m, int64_t seg, int32_t field, int32_t rep, int32_t comp, int32_t sub,
                                      hl7c_span* out);

/* ---- Validation (ABI 8; REQ-076, DES-058) ----
 * A validator holds the built-in field-rule table; immutable, shared by any number of threads. */
typedef struct hl7c_validator hl7c_validator;
typedef struct hl7c_validate_issue {   /* = hl7core::ValidationIssue (12 bytes; static_assert in c_api.cpp) */
  uint32_t segment;   /* segment index */
  uint32_t offset;    /* byte offset into hl7c_message_body */
  uint16_t field;     /* HL7 field number */
  uint8_t code;       /* HL7C_ENUM_VALIDATE */
  uint8_t reserved;
} hl7c_validate_issue;
#define HL7C_VALIDATE_ERROR 0
#define HL7C_VALIDATE_WARNING 1
HL7C_API hl7c_status hl7c_validate_create(hl7c_validator** out);   /* HL7C_E_INTERNAL: ISA (ISS-406) or table load failure */
HL7C_API void hl7c_validate_free(hl7c_validator* v);
HL7C_API int32_t hl7c_validate_severity(int32_t code);             /* HL7C_VALIDATE_ERROR / _WARNING, -1 unknown */
/* counts[0..ncounts): per code (extra slots 0; codes >= ncounts not reported; counts NULL with ncounts 0 ok). Up to cap issues
 * in message order into issues (NULL with cap 0 = counts only); *kept = issues written (kept may be NULL); truncated when the
 * sum of counts > *kept. m not successfully parsed: HL7C_E_ARG position 1. Never allocates. */
HL7C_API hl7c_status hl7c_validate_message(const hl7c_validator* v, const hl7c_message* m, uint64_t* counts, int32_t ncounts,
                                           hl7c_validate_issue* issues, int64_t cap, int64_t* kept);
```

### 1.3 Where the logic lives (CON-010)
- `hl7c_message_get` must not split text inside `cabi/`. A1 adds two core functions, which `c_api.cpp` calls once each:
  - `hl7core::nth_split(std::string_view, char sep, std::size_t n)` (1-based, 0 = whole) in `kernels/split.hpp`.
  - `hl7core::field_part(const Message&, seg, field, rep, comp, sub)` in `parsers/text.hpp`. That header is already documented as the home for repetition and component helpers. It uses `has_rep()` to skip the repetition split and keeps the absent-vs-empty pointer rule.
- `find_segment` reuses the existing `pack_tag` helper in `c_api.cpp` (allowlisted) and `Message::find_segment`.
- Handles:
  - `struct hl7c_message { hl7core::Message m; hl7core::Err last; }`
  - `struct hl7c_validator { hl7core::Validator v; }`
- Validate issues go to the core through `std::span<ValidationIssue>(reinterpret_cast<...>(issues), cap)`, guarded by static_asserts: same size and offsets, trivially copyable, standard layout. Counts are copied into the caller's array.
- D5 is split between core and C ABI:
  - Core: `check_binding` (`core/parse/extract.cpp:163`) accepts `kNoExtras` and skips the extras mark and type test; coverage stays checked.
  - C ABI: the handle gets `bool extras_set`; `store()` returns `HL7C_E_BINDING, -1` while it is unset (an argument check, which `store`'s allowlist entry already covers).
- Every new entry runs inside `guard()`.
- `HELPER_ALLOWLIST` in `eval/tests/python/test_cabi_wrapper.py` gains only the helpers actually added (expected: none besides handle constructors).

### 1.4 abi_surface and compat procedure
1. A2: `cmake --build build --target abi_surface_update_breaking` (the `--allow-breaking` update) runs exactly once. Review the diff: only the removals, additions, version and enum changes listed above.
2. A3 (validate, if ISS-425 lands after A2): `abi_surface_update`, additive only. It never uses `--allow-breaking`.
3. A4 pins `eval/tests/core/compat/abi8/` once, after A3, so it is never re-pinned:
   - Copy `hl7core_c.h` and `hl7core/generated/records/hl7core_schema.h` verbatim.
   - Add `compat_client.c` (abi7 flows minus split, plus message, validate and no-extras flows), `older_lib_shim.c` + `detect_client.c` + `stand_ins.cmake` (an ABI 7 stand-in refused by version, the ABI 8 shape, the non-hl7core module), and `README.md`.
   - Add the F3 path to `eval/tests/core/CMakeLists.txt`.
   - `compat/abi7/` stays as written and is skipped at 8, like abi5 and abi6. Its README gains one line, "skipped from ABI 8 on".
4. `docs/ABI_CHANGES.md` gets "## ABI 8 (current ...)", and the "Compatibility test" paragraph now names abi8.
   - Bullets: removed (ISS-409), D5, message, validate, enum groups 12/13 and retired 5, SITE_ERROR 23→20 (ISS-403).
   - A "Python:" bullet: `_core.split_buffer`, `split_names` and `Session.add_buffer` removed (use `hl7core_testing`); `Message`, `Validator`, `set_extras(None)`, the BufferError rule.
   - ABI 7's header becomes "frozen".
5. `docs/MIGRATION.md` gets "## ABI 8" (lead, last commit).

## 2. Python binding (nanobind, ISS-390/433)

| Topic | Decision |
|---|---|
| Files | Ported in place, same names: `bindings/python/src/bindings.cpp` (_core), `testing.cpp` (_testing), `bench.cpp` (_bench), `batch_handle.hpp` (Batch + view helper), `extras_view.hpp` (unchanged unless the build needs it). New `bindings/python/src/py_input.hpp`: the one message-input helper, removing three copies of `msg_view`. Keeping the names keeps the `test_threading.py:71` GIL lint, the pybuild guard and the `.frugal/impact.json` keys valid. |
| _bench / _testing | Ported to nanobind. This is forced: `_testing.fixture_batch` and `_bench` take or return `_core.Batch`, and nanobind shares types only between modules of the same framework and build flags. They stay in `bindings/python/src`, are built only with `HL7CORE_BUILD_TESTS` / `HL7CORE_BUILD_BENCH`, and are never in the wheel (CON-011 satisfied: not shipped). |
| Build | `bindings/python/CMakeLists.txt`: `find_package(Python 3.9 COMPONENTS Interpreter Development.Module Development.SABIModule)` (set `Python_EXECUTABLE` from `Python3_EXECUTABLE` when only that is given). Find nanobind via `python -m nanobind --cmake_dir` when `nanobind_DIR` is unset. One local function `hl7core_nb_module(name src)` = `nanobind_add_module(${name} NB_STATIC NOMINSIZE $<STABLE_ABI if HL7CORE_PY_STABLE_ABI> ${src})`, used for all three so their flags are identical. Link and staging as today. Root `CMakeLists.txt:19` option text says nanobind. |
| Packaging | `pyproject.toml`: requires `["scikit-build-core>=0.10", "nanobind>=3.0,<4"]` (venv has 3.1.0); `[tool.scikit-build] wheel.py-api = "cp312"`; `requires-python` stays `>=3.9` (older Pythons get version-specific wheels). `requirements.txt`: `pybind11==3.0.4` → `nanobind==3.1.0`. |
| abi3 | **Adopt** for CPython ≥3.12: nanobind `STABLE_ABI` plus `py-api cp312` gives one wheel `hl7core-*-cp312-abi3-*.whl`. The `HL7CORE_PY_STABLE_ABI` CMake cache option (default ON) is the measured fallback if `gate_ab --python` fails. Limited-API constraints: `PyList_SET_ITEM` → `PyList_SetItem` (`column_strings`); `PyObject_GetBuffer` (3.11+) and `PyUnicode_AsUTF8AndSize` (3.10+) are available; no `py::detail` internals. |
| S2 view lifetime | **Count exports; refuse a store while any exist** (the CPython `bytearray` rule). `Batch` gains `int64_t exports`. Every `data()/validity()/offsets()` array is an `nb::ndarray<nb::numpy, nb::ro, nb::ndim<1>>` whose owner is an `nb::capsule`: it holds a strong ref to the Batch, increments `exports` on creation, and its deleter decrements and DECREFs. `to_arrow()` builds on those arrays (`pa.py_buffer`), so a live table counts. `ParsePlanExtractor.store_message/store_rows/store_outputs` raise `BufferError` ("Batch has N live views ...; drop them or store into a new batch") when `exports > 0`. Copies (`strings()`, `column()` with nulls) do not count. Read-only `Batch.exports` exists for tests. Cost is one capsule per view, about 1% of a ~60-view take. Rejected: copy-on-export (loses zero-copy); freeze-on-first-export (breaks store, read, store again). |
| I7 zero-copy input | `py_input.hpp`: `bytes` (`PyBytes_AsStringAndSize`), `str` (its UTF-8 cache, `PyUnicode_AsUTF8AndSize`), or any C-contiguous buffer (`PyObject_GetBuffer`, `PyBUF_SIMPLE`; memoryview, bytearray, mmap), released after the call. Used by `Session.add/add_list`, `store_*` (replaces the copying `text_view`, `bindings.cpp:101-108`), `Message`, and `_bench`. `hl7core_testing.add_buffer` passes `memoryview(data)[o:o+n]` slices instead of copies (`eval/tests/support/python/hl7core_testing/files.py:26`). |
| Message (ISS-433) | `_core.Message`, re-exported as `hl7core.Message`: `Message(data, *, escape_scan=True)`; `.parse(data, *, escape_scan=True)` re-parses on the same handle; `len(m)`; `segment_name(i)`, `segment_names()`; `find_segment(name, start=0) -> int` (-1 none); `field_count(i)`; `get(segment, field, repetition=0, component=0, subcomponent=0) -> bytes | None` (a copy of the raw text; None = absent); `span(...) -> (start, end) | None` (zero-copy byte offsets into `data`, the UTF-8 bytes for str). The handle holds the source object and, for buffers, the `Py_buffer` until re-parse or dealloc, so bytearray resize raises BufferError while it is held. A parse error raises `hl7core.MessageError(code)` with code from HL7C_ENUM_PARSE_ERROR; `hl7core/__init__.py` sets `_core.MessageError = MessageError` and `_core` falls back to ValueError before that. |
| Validator | `hl7core.Validator()`; `.validate(message, max_issues=0) -> ValidationReport` (nanobind class: `errors`, `warnings`, `truncated`, `counts` dict built on access, `issues` list of `(segment, field, code_name, offset)` built on access, offsets converted to `data` offsets using `hl7c_message_body`). |
| D5 Python | `ParsePlanExtractor.set_extras(col: int | None)`: None → `HL7C_NO_EXTRAS`. |
| ISS-409 Python | `_core.split_buffer`, `_core.split_names` and `Session.add_buffer` are removed (B0). `hl7core_testing.split_buffer/add_buffer` already exist. |
| Misc | GIL never released (Q27; the lint regex also matches nanobind's names). `nb::set_leak_warnings(false)` in all three modules (terse console). The ISA probe at import becomes ImportError, as today. |

Amendments (decided 2026-11-20):
- `Message.segment_name(i)` returns `str` and raises `IndexError` out of range; `segment_names()` returns `list[str]`.
- `ValidationReport.counts` holds nonzero codes only.
- Issue offsets index into the caller's data.
- A negative field/rep/comp/sub raises `ValueError`.
- A non-buffer argument raises `TypeError` and leaves the handle unchanged.

Data flow: Python object → `py_input` (pointer, len, optional Py_buffer) → `hl7c_*` → `hl7c_span` / status → nanobind (bytes, ndarray with capsule owner, tuple). Validation happens at the C boundary (status codes); the binding maps them to ValueError, IndexError, BufferError or MessageError.

## 3. Commit sequence (lanes with disjoint files; at most 3 agents with tonight's validate agent; one worktree each; lead merges and commits)

| Commit | Lane | Depends on | Edit scope |
|---|---|---|---|
| A1 core get helpers (REQ-077) | A | – | `core/parse/parsers/include/hl7core/parse/parsers/kernels/split.hpp`, `core/parse/parsers/include/hl7core/parse/parsers/text.hpp`, `eval/tests/core/message_test.cpp` |
| B0 Python split API out of _core (ISS-409), still pybind11, ABI 7 | B | – | `bindings/python/src/bindings.cpp`, `bindings/python/src/bench.cpp` (HL7IO_SPLIT_*), `bindings/python/CMakeLists.txt` (_bench links `hl7core_split`), `bindings/python/hl7core/session.py`, `eval/tests/python/hl7core_py/test_session.py` (add_buffer tests → test_testing), `eval/tests/python/hl7core_py/test_testing.py` (line 180 reference via add_list), `eval/tests/bindings/python/test_abi.py` (split_names and split tests out), `eval/benches/hl7core_bench/__init__.py` (docstring), `docs/HL7CORE_PY.md` |
| A2 ABI 8 bump: removals, D5, message, ISS-403 | A | A1, B0 merged | `cabi/include/hl7core/cabi/hl7core_c.h`, `cabi/src/c_api.cpp`, `cabi/src/split_abi7.cpp` (git rm), `cabi/CMakeLists.txt`, `core/parse/extract.cpp`, `core/parse/include/hl7core/parse/extract.hpp` (store_record comment), `core/parse/sites/include/hl7core/parse/sites/site.hpp`, `tools/codegen/profile/coding_compile.hpp`, `tools/codegen/profile/coding_compile.cpp`, `tools/codegen/profile/profile_yaml.cpp`, `eval/tests/core/coding_test.cpp`, `eval/tests/core/capi_test.cpp`, `eval/tests/core/c/conformance_client.c`, `eval/tests/core/abi_surface.txt`, `eval/tests/python/test_cabi_wrapper.py`, `eval/benches/c/include/hl7core/eval/benches/c/scan_c.h`, `eval/benches/c/tests/scan_test.cpp`, `eval/benches/glue/CMakeLists.txt` (link `libhl7core_split.a`, version script `hl7c_*; hl7io_*`), `eval/benches/glue/c_ref.c`, `eval/benches/glue/cffi_glue.py`, `docs/ABI_CHANGES.md`, `docs/PROFILES.md` (line 414 wording: tool codes, not site codes) |
| B1 nanobind port + S2 + I7 + abi3 (ISS-390); works at ABI 7 or 8 | B | B0 | `bindings/python/src/bindings.cpp`, `bindings/python/src/testing.cpp`, `bindings/python/src/bench.cpp`, `bindings/python/src/batch_handle.hpp`, `bindings/python/src/extras_view.hpp`, `bindings/python/src/py_input.hpp` (new), `bindings/python/CMakeLists.txt`, `bindings/python/pyproject.toml`, `CMakeLists.txt`, `requirements.txt`, `eval/tests/support/python/hl7core_testing/files.py`, `eval/tests/bindings/python/test_views.py` (new), `eval/tests/python/unit/test_python_env.py` (`nanobind_DIR` key), `eval/tests/python/packaging/clean_install_test.py`, `docs/HL7CORE_PY.md` |
| A3 hl7c_validate_* (additive) | A | A2, ISS-425 merged | `cabi/include/hl7core/cabi/hl7core_c.h`, `cabi/src/c_api.cpp`, `eval/tests/core/capi_test.cpp`, `eval/tests/core/abi_surface.txt`, `eval/tests/python/test_cabi_wrapper.py`, `docs/ABI_CHANGES.md` |
| A4 pin compat/abi8 | A | A3 | `eval/tests/core/compat/abi8/README.md`, `.../abi8/hl7core_c.h`, `.../abi8/hl7core/generated/records/hl7core_schema.h`, `.../abi8/compat_client.c`, `.../abi8/detect_client.c`, `.../abi8/older_lib_shim.c`, `.../abi8/stand_ins.cmake`, `eval/tests/core/compat/abi7/README.md`, `eval/tests/core/CMakeLists.txt`, `docs/ABI_CHANGES.md` |
| B2 Message + set_extras(None) (ISS-433, ISS-405) — done | B | A2, B1 | `bindings/python/src/bindings.cpp`, `bindings/python/hl7core/__init__.py`, `bindings/python/hl7core/site.py` (MessageError doc), `eval/tests/bindings/python/test_message.py` (new), `eval/tests/bindings/python/test_extract.py`, `docs/HL7CORE_PY.md` |
| B3 Validator (REQ-076 Python) — done | B | A3, B2 | `bindings/python/src/bindings.cpp`, `bindings/python/hl7core/__init__.py`, `eval/tests/bindings/python/test_validate.py` (new), `docs/HL7CORE_PY.md` |
| C1 hl7core-py parse + get rows (ISS-434) | C | B2, ISS-426 merged | `eval/benches/run_bench.py` (PY_TASKS `"hl7core-py": ("parse", "get")`; parse = reused `Message.parse` with segments sinked and counts untimed as today; remove `("hl7core-py","parse")` and `("hl7core-py","tokenize")` from GROUPABLE; get = prep `Message(raw)` + last-OBX index, timed `find_segment` + 6 `get` as the C++ runner), `eval/benches/SPEC.md` (hl7core-py row: parse ✓, get partial index-based; `parse/2` and `get/3` semantics unchanged), `eval/benches/tests/test_bench_operations.py`, `eval/benches/tests/test_bench_hl7core_py.py`, `eval/benches/tests/test_bench_tokenize_pure.py`, `eval/benches/glue/glue_bench.py` (label "_core (nanobind)"), `eval/benches/RESULTS_NOTES.md` |
| C2 hl7core-py validate row | C | B3, C1 | `eval/benches/run_bench.py`, `eval/benches/SPEC.md`, `eval/benches/tests/test_bench_operations.py` |
| L1 registration + docs | lead | each merge / end | `.frugal/impact.json` (new tests, compat/abi8, py_input.hpp; after B1 and A4), `docs/MIGRATION.md` (end); item edits: CON-010 (drop exception), ISS-390 text (F1) |

Lanes A and B can run concurrently. C starts after B2. A2 waits only for B0, not B1.

## 4. Gates per commit

| Commit | Gates |
|---|---|
| A1 | `frugal test` (selection); `eval/perf/symhash.sh` release libhl7core.a: no changed symbol for Message, parse or extract (the new helpers are unused inline) |
| B0 | `frugal test`; `frugal test --cmd-file tools/bench_tests.cmd` (_bench touched) |
| A2 | `frugal test --all`; ctest `abi_surface`, `abi_surface_shared`, `abi_surface_detects_*`, `abi_version_configured_matches_library` (compat: abi7 skipped, abi8 not yet pinned); `test_cabi_wrapper.py` lint; C runner speed: `gate.py reg --rows auto --changed core/parse/extract.cpp core/parse/sites/include/hl7core/parse/sites/site.hpp` instruction screen ≤ +0.2% (REG_INSTR), runner gate unchanged; glue builds (`cmake -S eval/benches/glue`) and `test_bench_glue_layout.py` |
| B1 | `frugal test --all`; packaging (`frugal test --cmd-file tools/packaging_test.cmd`): wheel tag `cp312-abi3`, wheel holds only `hl7core/` + `_core.abi3.so`, sdist rebuild, fresh-venv install. Second interpreter: `_core` loaded straight from the unpacked wheel with `importlib.util.spec_from_file_location`, `abi_version()` + Message parse/get with no numpy needed. The interpreter comes from env `HL7CORE_PKG_EXTRA_PYTHONS`, else `python3.N` on PATH (N≥12, ≠ current); if none, a SKIP line. Lead sets it tonight to uv's cpython-3.13. `gate_ab.py --python --base-sha 9102f8e`: g100 not slower, g1 faster, full-rows within noise (timing run, exclusive, end of night). If it fails, rebuild with `-DHL7CORE_PY_STABLE_ABI=OFF` and re-gate. |
| A3 | `frugal test` (core + capi); `abi_surface` additive only |
| A4 | ctest `abi_compat_abi8`, `_surface`, `_detects_break`, `abi_compat_older_library_detection`; packaging (SOVERSION 8 shared-lib consumer) |
| B2, B3 | `frugal test` (python selection, then `--all` after B3) |
| C1, C2 | `frugal test --cmd-file tools/bench_tests.cmd`; op checksums of hl7core-py get/validate equal the hl7core C++ runner on fixtures and corpus heads; benchmark rows run last (quiet machine, rerun changed rows only) |
| Stage end (all merged) | `tools/test_matrix.sh stage` (asan-avx2, once); `frugal annotate check`; `frugal usage collect` + phase label |

No hardware-dependent constants are introduced. The 256-byte split cap disappears with the split. The interpreter for the second import is found at run time. Thread counts in tests use `hardware_concurrency()`.

## 5. Regression tests (where they live)
- `eval/tests/core/message_test.cpp` (`// frugal: verifies REQ-077`):
  - `field_part`: absent (NULL) vs empty (non-NULL), MSH-1/MSH-2 unsplit, rep/comp/sub, the 0 = whole rule.
  - The same results with `ParseOptions{false}` (has_rep true).
- `eval/tests/core/capi_test.cpp`:
  - Message lifecycle and errors (NULLs, flags, parse error name, failed-parse handle).
  - `find_segment`.
  - get parity with C++ `Message`/`field_part` on every position of the conformance fixtures (`verifies REQ-077, ISS-432`).
  - D5: `set_extras(-1)` stores; never set → `E_BINDING -1`; a gap → `E_BINDING` col (`verifies ISS-405`).
  - Enum groups: SITE_ERROR = 20, 5 → NULL, VALIDATE, PARSE_ERROR (line 726 table).
  - Validate: counts, cap, truncation, failed parse → `E_ARG 1`, severity (`verifies REQ-076`).
- `eval/tests/core/coding_test.cpp`: PinError names (`verifies ISS-403`).
- `eval/tests/core/c/conformance_client.c`: group counts.
- compat/abi8 client: as section 1.4.
- `eval/tests/bindings/python/test_views.py` (`verifies ISS-390`):
  - A store with a live `data()` / `validity()` / `offsets()` / `to_arrow()` raises BufferError; `exports` returns to 0 after `del`, then the store works.
  - A view keeps its Batch alive after `del` of the Batch.
  - memoryview and bytearray input accepted.
- `test_message.py` (`verifies REQ-077, ISS-433`):
  - `get`/`span` equal an independent pure-Python split oracle on the conformance fixtures; the same for str and bytes.
  - Reuse via `parse()`; MessageError codes; bytearray resize blocked while a Message holds it.
- `test_validate.py`: synthetic issue classes equal the C counts.
- `test_extract.py`: `set_extras(None)`.
- `eval/tests/python/packaging/clean_install_test.py`: abi3 tag + second-interpreter import.
- Bench: `test_bench_operations.py` hl7core-py get/validate checksum == C++ runner (`verifies ISS-434`).

Markers to add:
- `frugal: REQ-077, ISS-432` on `hl7c_message_*` and `field_part`/`nth_split`.
- `frugal: REQ-076, DES-058` on `hl7c_validate_*`.
- `frugal: ISS-405` on `check_binding` and `set_extras`.
- `frugal: ISS-403` on `PinError`.
- `frugal: ISS-390` on the export counting, `py_input.hpp` and the module init.
- `frugal: ISS-433` on Python Message/Validator.
- `frugal: ISS-434` on the run_bench makers.
- Tests carry the matching `verifies` markers.

## 6. Risks
- nanobind stable ABI may be slower than the version-specific build at g1 or g100. Fallback: the `HL7CORE_PY_STABLE_ABI=OFF` switch, re-gated.
- Sharing types across `_core`, `_testing` and `_bench` needs identical nanobind flags. This is why one CMake function builds all three. A mismatch shows up as a TypeError on `fixture_batch`.
- The ISS-425 Validator API may land late or differ from req076 §2. A3 adapts, and only A3/A4/B3/C2 slip. A2 and A4 never re-pin.
- `reinterpret_cast` of the caller's issue array is formally an aliasing gray area, made safe in practice by the static_asserts and the separate translation unit. Alternative if the owner objects: a per-message-handle scratch buffer plus memcpy.
- The second-interpreter check loads `_core` without the package (`hl7core/__init__` imports numpy, and there is no numpy offline for 3.13). It proves import and the C calls, not numpy views on 3.13.
- SPEC.md and `test_bench_operations.py` overlap with ISS-426: C1 must rebase after it merges.
- hl7core-py parse rows from the new adapter are not comparable with the old `_bench` pure-scan rows in the ledger. RESULTS_NOTES records this.
- No-extras store value counts differ by design (ISS-278); documented in the header.
- Windows is untested (as today).

## 7. Owner-review points (decided; change in the morning if wanted)
1. Message handle as `create` + `parse(m, …)` for reuse, rather than REQ-077's literal "parse/_free".
2. The `flags` argument with only `HL7C_MESSAGE_NO_ESCAPE_SCAN`.
3. `get` index rules: 0 = whole at each level, field 0 = whole segment, absent shown by a NULL pointer, negative seg = absent.
4. D5: explicit `HL7C_NO_EXTRAS`; never calling set_extras stays an error (protects REQ-068's "extras keep every undecoded value").
5. Validate takes a parsed message (not a buffer); C offsets are relative to the message body, Python converts them to offsets into the caller's data.
6. Enum 5 retired, not reused; VALIDATE = 12, PARSE_ERROR = 13; `HL7C_DEPRECATED` kept.
7. S2: count views and raise BufferError on a store (not copy, not freeze).
8. `Message.get` returns `bytes` (a copy), with `span()` for zero-copy offsets; not `str` and not memoryview.
9. Parse errors raise the existing `MessageError(code)`.
10. abi3 for ≥3.12 with `requires-python` unchanged, plus the fallback CMake switch.
11. `_bench` and `_testing` ported to nanobind and left in `bindings/python/src`, not moved to eval/.
12. `NOMINSIZE`; leak warnings off.
13. hl7core-py parse row is per message only (no group sweep); `parse/2` and `get/3` tags kept.
14. pybind11 dropped from requirements; `eval/benches/glue/nb/core_nb.cpp` prototype kept (delete after B1?); glue moved to hl7io.
15. Profile-tool pin errors keep their `coding_*` names as tool codes.

Offer: this repo has `.frugal/`. I can record this plan as items with the `frugal-capture` skill:
- an ISS for C and Python validate (part_of REQ-076);
- an ISS for the ABI 8 bump and abi8 pin (part_of CAP-004);
- an ISS for the glue migration (part_of ISS-409);
- the F1 amendment to ISS-390 and the CON-010 edit;
- `needs: impl, test` coverage noted on REQ-077 and DES-058.

You decide; I have not created any.
