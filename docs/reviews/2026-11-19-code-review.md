# hl7core review (phase-d, d036b2f) — read-only

## Scope notes
- A rename was in flight in the working tree while I read: `core/parse/dispatch/router.{hpp,cpp}` -> `plan_routing.{hpp,cpp}`, `RoutingTable` -> `PlanRoutingTable`, plus about 25 modified files. Router line numbers below are from the pre-rename files; the rest are from the working tree at read time.
- Status: C = confirmed (I read the code path), S = suspected (path read, effect not run or inferred).
- Not audited: `time.cpp` beyond the debug line; `extract_put.cpp` `put_general`; `extract_prepare.cpp`; `recipe_compile.cpp`; the f32/f64/ints/dec decoders beyond sampled bounds guards; `tools/codegen` Python and `profile_yaml`; `eval/`.
- Sampled SIMD bounds with no over-read found: `message.cpp` `parse_impl`, `framing.cpp` `scan_blocks`, `split.hpp` `split_mask`, `slicer.hpp` `delim_mask16`, `f64.hpp` `number_window32` (40-byte guard at 241), `f32.hpp` `floats_window` (guards at 251 and 712), `ints.hpp` `int_token`.
- `frugal analyze` ran only cppcheck and ruff (clang-tidy, compiler-warnings, bandit and others are not installed). It also tried `registry.npmjs.org` (blocked) and took over 120 s.
- The binding is pybind11 (`bindings/python/src/bindings.cpp:20,280`), not nanobind as the brief says.

## Security

| id | sev | file:line | finding | impact | fix | effort | st |
|---|---|---|---|---|---|---|---|
| S1 | high | `core/parse/sites/recipe.cpp:106,193`; `recipe_compile.cpp:12-14`; `profile.cpp:66-88` | `std::regex_search` / `regex_replace` run on message field text with no length cap. libstdc++ uses its backtracking executor by default. `regex_in_subset` rejects only backreferences and lookaround, not nested quantifiers. `catch (regex_error)` cannot catch a stack overflow. | A long or crafted field (PV1-3, OBX-3, a dispatch field) can crash the process or take exponential time. | Cap subject length (profile option; over the cap = no match + counter) and compile with `std::regex_constants::__polynomial` under `__GLIBCXX__`. Longer term: a linear-time matcher for the DES-021 subset, which also removes `<regex>` from `profile.hpp`. | S (cap + flag) / L (matcher) | C path, S crash |
| S2 | high | `bindings/python/src/bindings.cpp:49-54,314-330,405-415,445-454`; `hl7core/records.py:70-102,158-181` | `Batch.data()/validity()/offsets()` and `to_arrow()` return zero-copy views into `std::vector` buffers. `Extractor.store_message/store_rows/store_outputs` can append to the same Batch afterwards and reallocate. | Use-after-free read from ordinary Python code. Batches from `Session.take()` are not affected. | Count exports on `Batch`; refuse a store (or copy on export) once a view exists. | S-M | C |
| S3 | med | `cabi/src/c_api.cpp:327-330`; `core/parse/records/batch.cpp:33-38` | `hl7c_batch_create_columns` does not validate `elem_type`. A LIST column with `elem_type` LIST makes `make_column` recurse without end. Reachable from Python `new_batch([("x","list",False,"list")])`. | Stack overflow from an API argument. | Accept only fixed-width, string or bytes as `elem_type`; else `HL7C_E_RANGE`. | S | C |
| S4 | med | `core/parse/extract_site.cpp:541-546` (called per OBR at 1171) | `dispatch()` scans every segment for each dispatch ref tag; when the tag is absent it scans all of them, once per OBR. | O(OBRs x segments) on a message with many OBRs and no PV1 (or other ref segment). | Record the first index of each dispatch ref tag in the existing tag loop (1129-1148). | S | C |
| S5 | med | `core/parse/text_memo.hpp:16-44,58,86`; `extract_site.cpp:576-609,1119`; `extract.hpp:57-65` | `text_hash` is unkeyed and feeds linear probing over message-chosen keys. The OBX-3 memo is bounded only at message start, so it grows without limit inside one message. `TextDictionary` uses `std::hash`. | Colliding OBX-3 texts give O(n^2) probes with string compares in one message. | Mix a per-process random seed into `text_hash`; apply the entry cap inside `obx3()`. | S | S |
| S6 | med | `core/parse/parsers/message.cpp:122,206-228`; `message.hpp:80-88`; `sites/json.cpp:344`; `records/batch_pool.cpp:100-111` | The only message size limit is 4 GiB. Index arrays cost up to about 10x the message bytes (five uint32 arrays per 2-byte segment) and `IndexBuf` never shrinks. JSON nodes cost about 8x the text. `BatchPool` keeps the largest columns, unzeroed, for the session's life. | Memory amplification from one outlier message; clinical bytes stay in spare buffers. | Add a max-message-bytes option (reject with `too_large`); release `IndexBuf` and spare capacity after an outlier; optionally zero spares on give. | M | C |
| S7 | low | `cabi/src/c_api.cpp:380-389,414-428,436-457,609-628,663-667,737-743`; `extract_site.cpp:1271-1274` | Several `extern "C"` entries have no try/catch or catch only `bad_alloc`: `store_outputs` (`ptrs.push_back`), `reset_report` (allocates in `init_kinds`), `split_buffer`, both counter calls, `set_dictionaries`, `dictionary_text`. | An exception crossing the C boundary calls `std::terminate`. | One `guard(fn)` wrapper for every entry. No ABI change. | S | C |
| S8 | low | `core/parse/parsers/time.cpp:957-961` | The debug line prints up to 16 bytes of the segment name taken from the message. | Message bytes reach a log. In practice it is a bound 3-letter tag. | Print the name only when it matches `[A-Z0-9]{3}`, else `?`. | S | S |
| S9 | low | `tools/io/mapped_file.cpp:39,50-51`; `tools/codegen/profile/coding.cpp:110,133-145` | A mapped file truncated later raises SIGBUS. `read()` does not retry on EINTR. `CodingTable::load` without a pin skips the hash and never checks the row order the binary search needs. | Tool crash, or silent wrong lookups from a damaged `.h7ct`. | Retry EINTR; always verify the body hash; check key order at load. | S | C |
| S10 | low | `core/parse/extract_site.cpp:773-776` | `fx_.text` is a view of a local `std::string` and outlives it (cppcheck `danglingLifetime`). Nothing reads it later today. | Latent use-after-free. | Make the text a member buffer; this also removes an allocation per rejected message. | S | C |

## Design

| id | sev | file:line | finding | impact | fix | effort | st |
|---|---|---|---|---|---|---|---|
| D1 | med | `core/parse/sites/include/hl7core/parse/sites/profile.hpp:17,89,111` | The public `Profile` holds compiled `std::regex` objects, so `<regex>` reaches every includer (`time.hpp`, `session.hpp`, `extract.hpp`, `c_api.cpp`). | Internals leak through public headers; the matcher choice (S1) is fixed in the API. | Hold compiled matchers behind an opaque handle in `sites/`. | M | C |
| D2 | med | `parsers/time.hpp:38`; `message.hpp:19,359-452`; `parsers/time.cpp:4`; `records/batch_pool.hpp:13`; `parse/extract.hpp:42` | Header cycles: parsers -> sites (and back), parsers -> parse top via `report.hpp`, parsers -> dispatch (and back), records -> `session.hpp`. `extract.hpp` includes `session.hpp` because `PlanExtractor` returns `Session::Outcome` and takes `SessionOptions`. `BatchReport` with extract-layer counters lives in `message.hpp`. | The directories are not layers; the engine depends on its wrapper's types. | Move `Outcome`, `SessionOptions`, `SessionOutputs` to a site-types header owned by the extractor; move `BatchReport` and `parse_batch` out of `message.hpp`; pass the zone to `TimeParser` instead of `Profile`. | M | C |
| D3 | med | `core/parse/sites/profile.cpp:539-556`; `profile.hpp:54-56,266-270`; `tools/codegen/profile/coding.cpp` | Core parses `coding` pins and defines `coding_*` errors, but nothing in `core/` or `cabi/` opens or verifies a `.h7ct`; the reader lives in `tools/`. | A Session runs with missing or mismatched pinned tables and no error. | Either verify pins in `hl7c_site_load` or document that pins are tool-time only and drop the runtime error codes. | S-M | C |
| D4 | med | `core/parse/include/hl7core/parse/extract.hpp:697`; `extract.cpp:876`; `records/batch_pool.cpp:67`; `batch.hpp:207` | The run token is the extractor's address, and copy and move-assign carry it. Staleness is detected by token + batch address + row count. Move-assigning another batch last written by the same extractor with the same row count passes the check. Appenders on a run column only assert in debug. | Possible write through stale `RunCol` pointers from C++ callers; not reachable through C handles. | Per-batch epoch, bumped on trim, discard, copy and move-assign; runs valid only for (batch, epoch). | S | S |
| D5 | med | `core/parse/extract.cpp:161` | `check_binding` rejects a binding without an extras column, so the no-extras paths (runs, lean, row program) cannot be reached through `hl7c_parse_plan_extractor_store` or Python `Extractor.store_*`. | The fastest store path is C++-only and site-only. | Decide; if wanted, allow it in ABI 8. | S | C |
| D6 | low | `CMakeLists.txt:53-58` | The default is `-march=x86-64-v3` and there is no runtime CPU check anywhere. Still open from R14/R24 of the earlier review. | SIGILL on import or first call on a CPU without AVX2. | One `__builtin_cpu_supports("avx2")` check at module init and handle creation with a clear error, until multi-versioning lands. | S | C |
| D7 | low | `core/parse/session.cpp:61-64`; `cabi/src/c_api.cpp:553-555,638` | `Session::outputs() const` trims every run, and `hl7c_session_bed_count` goes through it. | A const getter mutates the batches and forces a reopen and zero-fill on the next add. | Add a `bed_kinds()` accessor that does not trim. | S | C |
| D8 | low | `core/parse/dispatch/router.cpp:124-130,211-217` | The H7FE2 SHA-256 trailer is integrity only. If the builtin table fails to load, the result is a silently empty table. | Every plan becomes empty with no error. | Fail loudly on builtin load failure; document the trailer as a checksum. | S | C |
| D9 | low | `core/parse/framing/framing.cpp:156,166-172` | Auto mode picks MLLP on any 0x0B byte anywhere and silently ignores bytes outside frames. A frame with no end block merges with the following frames. | Messages silently dropped or merged. | End a frame at the next 0x0B as well; count ignored bytes and unterminated frames. | S | C |
| D10 | low | `sites/recipe.hpp:64`; `profile.hpp:321`; `framing.cpp:23`; `extract_site.cpp:819-822`; `router.cpp:232`; `extract.cpp:250` | Literals in core: memo size 4096, error text cap 1 MiB, `kJump` 8, the period unit list, the `v251` fallback, tables {76, 3}. | Conflicts with the owner rules (derived defaults, spec-driven). | Owner decision per item: profile, generated table, or documented constant. | S each | C |

## Implementation

| id | sev | file:line | finding | impact | fix | effort | st |
|---|---|---|---|---|---|---|---|
| I1 | med | `core/parse/dispatch/router.cpp:254` | `RoutingTable::spec()` reads `b_ + 16` unconditionally; `b_` is null for an empty table. | Null dereference after a failed builtin load or on a default table. | Return an empty spec when `b_` is null. | S | C |
| I2 | med | `core/parse/dispatch/slicer.hpp:14,266`; `extract_put.cpp:497`; `extract_decode.cpp:33` | `slice_field` sends every field to the byte-at-a-time machine when `has_escape()` is true. The header says all three methods give the same records. `has_escape()` is true for any message with one escape character, and always after `escape_flag = false`. | Slow slicer for whole messages for no stated reason. | Drop the branch if the parity test confirms it is not needed. | S | C path, S need |
| I3 | med | `core/parse/extract_site.cpp:1114-1117`; `message.cpp:155` | `trusted_` tests separators for bytes >= 0x80, but `parse()` already rejects those. It is always true. | Dead computation and dead untrusted branches in the site path. | Remove `trusted_` and its false branches. | S | C |
| I4 | low | `core/parse/extract.cpp:49-64,99-150,193-209` | `store_lean` has no `OpenRowsGuard`. A throw mid-row (`bad_alloc`, a wrong column type) leaves columns unbalanced. | Every later `end_row` on that batch throws; C callers get `HL7C_E_INTERNAL` from then on. | Put the guard in `store_message`. | S | C |
| I5 | low | `core/parse/include/hl7core/parse/session.hpp:235-243`; `extract_site.cpp:1088-1100,1156,1183`; `c_api.cpp:571,591-596` | `Outcome` carries two `std::string`s by value per message. `add_many` keeps n of them. | A heap allocation per message when MSH-10 exceeds 15 bytes. | Keep one `Outcome` in the site and return a reference; the ABI pointers keep their lifetime. | S | C |
| I6 | low | `core/parse/extract.cpp:195-196,747`; `c_api.cpp:355,372,404` | The C store path runs `check_binding`, `resolve_text_items` and a full item-vector compare on every message, because `c_api` never sets `sb.version`. | O(items + columns) overhead per message. | Bump `sb.version` in bind, bind_kind and set_extras; cache the check per (version, batch). | S | C |
| I7 | low | `bindings/python/src/bindings.cpp:101-108,445-454` | `text_view` copies each message into a `std::string`; its two branches are identical. `msg_view` (180-194) is already zero-copy. | A copy and allocation per message in `Extractor.store_*`. | Use `msg_view`. | S | C |
| I8 | low | `router.cpp:33-38` vs `router.hpp:185-190`; `router.cpp:18` vs `router.hpp:174`; `json.cpp:33-51` vs `batch.hpp:168-183`; `c_api.cpp:122-129`, `router.hpp:95`, `message.hpp:331`, `extract_site.cpp:122`, `recipe_compile.cpp:24-28`; `router.hpp:203`; `router.cpp:206` | Duplicates: the hash mix, entry sizes, two UTF-8 validators, five tag packers. `n_` is unused. One comment is stale. | Drift risk. | One helper each; delete the rest. | S | C |
| I9 | low | `router.cpp:138`; `router.hpp:33-34` | A table may hold 256 plans, but plan id 255 also means "made from a profile engine key". | Ambiguous id for the last plan. | Limit tables to 255 plans. | S | C |
| I10 | low | `cabi/src/c_api.cpp:644-653` | If allocating a handle throws after `rb.take()`, the taken batches are destroyed. | Rows lost on out-of-memory. | Allocate the handles first, then take. | S | C |
| I11 | low | `core/parse/extract_site.cpp:817` | `std::tolower` is locale-dependent. | Unit matching varies with the host locale. | ASCII lower-case. | S | C |
| I12 | low | `eval/tests/python/hl7core_py/test_threading.py:82,84` | ruff F821: undefined name `s`. From the analyzer; I did not read the file. | The test raises `NameError` if that line runs. | Fix the name. | S | S |
| I13 | low | `core/parse/framing/framing.cpp:177-182`; `c_api.cpp:616-623`; `bindings.cpp:203-217` | MSH mode compares at every byte. `hl7c_split_buffer` builds a vector and then copies it. Python calls it twice when spans exceed size/256 + 1. | Slow split of large buffers. | Search for line ends with `memchr`, then test "MSH"; write spans straight to the caller's arrays. | S | C |

## Simplifications
- Remove `trusted_` (I3).
- Remove the `has_escape` branch in `slice_field` (I2), after parity.
- One tag packer, one UTF-8 validator, one hash mix (I8).
- One exception guard for every C entry (S7).
- `text_view` -> `msg_view` (I7).
- `Session::bed_kinds()` instead of `outputs()` for counts (D7).
- Move the four `.cpp` files of each module that only exist to steer GCC inlining (`batch_runs.cpp`, `batch_pool.cpp`) under a comment in one place; no code change proposed.

## Optimizations
Expected effects are estimates; nothing was measured. Measure each with the instruction screen first, then `eval/perf/gate.py` on a quiet machine.

| id | change | expected effect |
|---|---|---|
| O1 | Fold a non-ASCII accumulator into the `parse()` block scan (`message.cpp:239-275`) and run `valid_utf8` (`extract_site.cpp:1111`) only when a byte >= 0x80 was seen. | Removes one full pass per ASCII-only message in `Session::add`. |
| O2 | I2: mask slicer for messages with escapes. | Fewer instructions per sliced field on messages that contain an escape character. |
| O3 | I5: reuse `Outcome`. | Up to one malloc/free less per message; check with an allocation count. |
| O4 | I6: versioned binding in the C store path. | Removes the per-message binding check and vector compare. |
| O5 | S4: first-index table for dispatch tags. | Removes the per-OBR segment scan; visible on messages with many OBRs. |
| O6 | I7: zero-copy Python store. | One copy and allocation less per message in the Python `Extractor`. |
| O7 | D7: no trim on `bed_count`. | Avoids a reopen and zero-fill after each count call. |

## Regression tests to consider (owner decides)
- S1: a 1 MiB field through a `.*` recipe in the recipe test, in the ASan stage.
- S2: pytest that a store after `data()` raises.
- S3: C API test that LIST of LIST returns `HL7C_E_RANGE`.
- S4: a timing-free instruction-count test with many OBRs and no PV1.
- I1: `spec()` on a default table.
- I4: a store that throws mid-row leaves the batch usable.
- D9: an MLLP buffer with a missing end block yields two messages.
