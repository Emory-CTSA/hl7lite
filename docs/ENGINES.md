# Value engines

An engine turns the tokens of one HL7 field into a typed array (`core/parse/dispatch/engines/include/hl7core/parse/dispatch/engines/`: `engine.hpp` is the interface, one `<name>_engine.hpp` per engine, `registry.hpp` the `Engines` list). The parse_plan_routing picks an
engine per field; everything generic (conformance test, batch builders, reports) is instantiated from `Engines`.

| id | value_type | wraps | notes |
|---|---|---|---|
| `i16`, `i32`, `u16`, `u32` | `int16_t`, `int32_t`, `uint16_t`, `uint32_t` | `decode_ints<I>` | out-of-range integers are `bad` (also negatives for `u16`/`u32`); `u16`/`u32` take the unsigned integer NM overrides `nm_u16`/`nm_u32` (ISS-212). A retired id (engine_ids.yaml `retired`, none today) has no engine and is rejected by the generator |
| `f32` | `float` | `decode_floats` | D2 range rules: an integer beyond int32 or a decimal of more than 8 significant digits is `too_wide`: stored as the nearest float (`from_chars<float>`; beyond the float range +-infinity), counted in `parsed` and `too_wide`, so the output stays aligned with the tokens and the caller decides what `too_wide > 0` means; exponent forms are `bad` (not stored); an integer above 2^24 or a decimal with at most 8 digits and a mantissa above 2^24 is `rounded`: stored as the nearest float and counted |
| `f64` | `double` | `decode_numbers_f64` (`decode_numbers(double*)` / `for_each_number` forward to it; `decode_numbers(float*)` is `decode_floats`) | selected by the parse_plan for float64 fields |
| `dt` | `int64_t` UTC ns | `decode_times_brief` over `TimeParser::parse` | `DtEngine<Div>` gives s/ms by floor division; `decode_times` adds a `TimeCount` (errors by class, accepted shapes by digit count, fractions, offsets, first bad position); a separator byte is never part of a token |
| `tod` | `int64_t` ns since midnight | `parse_tod` (SWAR for HHMMSS) over `decode_tods_brief` | TM; see "P5 engines" |
| `code` | `uint16_t` (`Code16`; `Code8` for `uint8_t`) | `CodeEngine` over a generated dictionary | closed HL7 tables, 0136/0532 tri-state; see "P5 engines" |
| `cmp` | `uint8_t` `CmpOp` | `cmp_op` | SN.1 comparator; whole SN fields through the `sn_cmp` plan; see "P5 engines" |
| `i64` | `int64_t` | `i64_parse` (`dec.hpp`) | decimal integers that fit int64; a value beyond the range is `bad`; see "i64 and dec" |
| `dec` | `DecValue{int64_t mantissa; int8_t scale}` (16 bytes) | `dec_parse` (`dec.hpp`) | exact scaled decimal; more than 18 significant digits is `too_wide`; see "i64 and dec" |
| `date32`, `b64` | | none | target names only (docs/BATCH_TARGETS.md); no engine and no id; parse_plans naming them are `unbuilt` |

## Interface (the `Engine` concept)

- `value_type`, `static constexpr EngineId kId`, `static constexpr EngineCaps kCaps`, constructor from `const EngineContext&`.
- `ValueCount decode(field, seps, out, cap) const`: tokens split on `seps.rep`/`seps.comp`, empty tokens skipped; the first
  `min(parsed, cap)` values are stored; counting continues past a full array; nothing at or past `out + cap` is written.
- `EngineResult<value_type> reference(token) const`: the scalar oracle for one token (verdict `ok`/`bad`/`too_wide`, `rounded`,
  `err_class`). Plain, obviously correct code that shares no fast path with `decode`.
- `ValueCount` fields an engine cannot produce stay 0. `first_bad_pos` only if `kCaps.reports_bad_pos`.

## Adding an engine

1. Write the type in `engine.hpp` (header-only, thin: call the existing decoder, map its counters to `ValueCount`, no logic
   of its own beyond that). Stateless engines ignore the context; others keep a pointer to what they need (see `DtEngine`).
2. Append the name to `tools/codegen/data/engine_ids.yaml` (append-only; ids are stored in table files), run `tools/codegen/gen_engine_ids.py` (it writes `generated/engine_ids.hpp`: `EngineId`, `kEngineNames`, `kEngineIdCount`), and add the `ValueKind`.
3. Append the type to `Engines` (the only list). `static_assert(Engine<E>)` and the distinct-id check run at compile time.
4. Run `engines: generic conformance over every registered engine` (ctest). It needs no edit: it takes every token of the
   pool in `eval/tests/core/engine_test.cpp` (add shapes your type cares about), alone, wrapped in separators, as uniform arrays of
   2..64 tokens, with one corrupted token at every position, as random soup, at six capacities, in exact-size buffers
   (run the `asan` preset) with a canary past `cap`. Counts, values (bitwise) and, for `dt`, first bad position and `TimeErr` must equal the oracle's.
5. Add the data types it serves to `tools/codegen/data/engine_policy.yaml` (parse_plans; `tools/codegen/gen_routing_tables.py` compiles it) and its benchmark rows
   `engine/<name>/<regime>`; check that the adapter inlines (benchmark rows unchanged within noise).
6. Register the requirement/design items first (`frugal-capture`), then put `frugal: REQ-nnn` on the type.

## Dispatch

- `Engines::visit(set, id, f)`: `f(const E&)` per engine, inlined (a compare chain over a handful of ids). Hot code uses this.
- `engine_ops(id)`: table of function pointers (`decode`, `reference`) taking `Set::erased(id)`; for generic callers.
- `engine_name(id)` / `engine_from_name(s)`; `engine_instantiated(id)` is false only for `none` (a rule naming such
  an engine is a site load error).

## P5 engines (ISS-079, ISS-080, ISS-081)

Ids are append-only (`tod` 10, `code` 11, `cmp` 12). Their plans in `tools/codegen/data/engine_policy.yaml` are built
(`tod_whole`, `code_hl7`, `code_c1`, `tristate`, `sn_cmp`); `unbuilt_engines` is down to `date32`, `b64` (`dec`, `i64`: see below). Scalar oracles and benchmark
rows (`eval/benches/micro/engines_bench.cpp`, `engine/<variant>/<shape>`: `ref` = oracle loop, `eng` = the engine, `full`/`sn` = companions) are in
`docs/ENGINE_PARITY.md`; tests are `eval/tests/core/{tod,code,cmp}_test.cpp` plus the generic conformance (`engine_test.cpp`), which now also runs `Code8`.

**tod** (`time.hpp`, `Tod` in `engine.hpp`). TM -> `int64_t` nanoseconds since midnight (0 .. 86399999900000) of the wall clock as written. Forms:
`HH`, `HHMM`, `HHMMSS`, `HHMMSS.S` to `HHMMSS.SSSS`, each with an optional `+/-ZZZZ`. There is no date, so nothing is converted to UTC and the
site zone is not applied. Companions (the dt convention): `digits` given (u8: 2, 4, 6, or 6 + fraction digits = 7..10) and the zone offset in
minutes (`int16_t`, `kNoZone` = -32768 when not given), repaired like dt (15-minute grid, snap tolerance of the site's `TimeParser`, 0 without a
profile). Errors reuse `TimeErr`: `bad_char` (grammar, a fraction on anything but HHMMSS, more than 4 fraction digits, more than 6 digits),
`too_short` (0, 1, 3, 5 digits), `bad_time` (hour > 23, minute > 59, second > 59; 24:00 is bad), `bad_offset`. `Tod::decode` stores the nanoseconds
(`ValueCount`: parsed, bad, first bad position, `err_class`); `Tod::decode_full` / `decode_tods` also fill `digits[]` and `offset[]` (null columns are skipped)
and a `TodCount` (errors by class, accepted by digit count 2/4/6, fractions, offsets). The oracle is `parse_tod_reference`; `parse_tod` reads HHMMSS
(with or without fraction/offset) through a 4-byte and a 2-byte SWAR load and falls back to the oracle for every other or invalid token.

**code** (`code.hpp`, `CodeEngine<T>` in `engine.hpp`, `tools/codegen/gen_code_tables.py`). Closed HL7 tables (`kind: hl7` in `tables.yaml`) -> dictionary
index: **0 = absent** (no token; the column default), **1 = not in the table**, **2 + position** of the code in the spec's order for that version. Every
non-empty token is stored (output aligned with the tokens) and counted in `parsed`; unknown ones are index 1 and also counted in `ValueCount::unknown`.
Width: `u8` when the dictionary has at most 254 codes (`code_width() == 1`), else `u16`; `Code16` is the registered engine, `Code8` the same template
for a u8 column (a code whose index does not fit is `bad`). **Tri-state** (0136, 0532): the dictionary is forced to `[N, Y]`, so the same index reads
2 = false, 3 = true, 1 = anything else (unknown; for 0532 `NA`, `UNK`, `ASKU` ... included), 0 = absent (`Tri`, `tri_of`). The raw text of an unknown
value belongs in a side column (P6). The dictionary comes from `EngineContext::code` or the constructor: `code_table(version, table)` and
`code_table_for_field(version, segment_tag, field)` (the parse_plan carries no table number, so `gen_code_tables.py` emits the field -> table map for
the fields the policy sends to a `code` parse_plan). An index is stable within (version, table) only. Lookup: open-addressing hash of the first 8 bytes and
the length (a scan up to 4 codes); the oracle is the linear scan.
Generated `generated/code_tables.hpp` (per version, identical dictionaries stored once). **Spec defects**: a "code" with whitespace, a comma,
semicolon, parenthesis or quote, over 30 characters, empty, or a bare prose word (`The`, `of-range`, `reporting.`; prose parsed into table 0125 in 2.6,
descriptions as codes in 0209, wrapped text) is dropped from the dictionary and listed in the generator's warnings (`--warnings`); a repeated code keeps its
first position. The generator never fails on them; `tools/codegen/data/code_tables_baseline.yaml` records the counts (the opt-in live test fails when one
grows; the header repeats the total). In the pinned spec only 14 of the 279 tables of 2.3 carry `kind: hl7`, so 2.3 gets few dictionaries (OBX.2/table
0125 has none there: reported to hl7spec).

**cmp** (`cmp.hpp`, `Cmp` in `engine.hpp`). The engine decodes one SN.1 comparator token to a `uint8_t` `CmpOp`: 1 `<`, 2 `<=`, 3 `=`, 4 `>=`, 5 `>`,
6 `<>` (0 = none/absent, the column default; anything else is `bad`). The routing plan `sn_cmp` slices SN and sends SN.1 to `cmp`, SN.2/SN.4 to `f32`
and SN.3 to the target `sn_sep` (engine `cmp`, `sn_sep()` in cmp.hpp; ISS-232, owner decision 2026-11-08). The cmp group is four columns: uint8
comparator, float32 SN.2, uint8 separator, float32 SN.4. SN.3 (HL7 type ST) codes: 1 `-`, 2 `+`, 3 `/`, 4 `.`, 5 `:`; an empty SN.3 is null; any
other text is null, counted `bad`, and kept as text (extras at its position, or the raw-text sibling) like other undecodable parts. With no cmp
group a lone uint8 column takes SN.3 (`sn_sep` alone). Both code tables (SN.1 comparator, SN.3 separator; not HL7 numbered tables, the values come
from the SN definition) are declared once in `tools/codegen/data/engine_ids.yaml` `code_tables`, generated into `engine_ids.hpp` (`CmpOp`/`kCmpOpText`,
`SnSep`/`kSnSepText`; cmp.hpp static_asserts its switches against them) and named through the C ABI by `hl7c_enum_name(HL7C_ENUM_SN_COMPARATOR /
HL7C_ENUM_SN_SEPARATOR, code)` (code 0 = ""; Python `_core.sn_comparator_names()` / `sn_separator_names()`). The plan is the one SN path: the whole-field `decode_sn` (with `SnValue`, `SnCount`,
`SnErr`) was removed in step 5d after the SN fixtures (comparator, num1, separator/suffix, num2) passed through `sn_cmp` (ISS-215; extract_test.cpp
"5d: SN through the sn_cmp plan", eval/tests/fixtures/conformance/14_types_sn.hl7).

## i64 and dec (ISS-097, ISS-078; owner approval 2026-10-27)

Ids `i64` 3 and `dec` 7 were reserved in `engine_ids.yaml`; the plans `nm_i64` and `nm_dec` are now built (`unbuilt_engines` is `date32`, `b64`). Routing: money moved to `nm_dec`/`mo_dec`/`cp_dec` (ISS-098, docs/BATCH_TARGETS.md); `i64` is reachable through `value_rules` only. Both parsers
(`dec.hpp`) are a scalar oracle plus a fast path that must equal it (`dec_test.cpp`: exhaustive short tokens, random long ones, boundaries). No SIMD; no timing was run.

**i64.** `[+-]digits`, the whole token, value in -9223372036854775808 .. 9223372036854775807. Any number of leading zeros; 18 digits or fewer always fit;
a 19-digit value is range-checked; **out of range is `bad`** (like the int16/int32 engines; no `too_wide`), as are `.`, exponents, spaces and any other byte.
Fast path: 8 digits per step through a 64-bit SWAR multiply chain (little-endian only; scalar elsewhere), 19+ digit tokens go to the oracle. `ValueCount`: parsed,
bad, first_bad_pos. Column: `int64`.

**dec.** `DecValue`: `int64_t mantissa` at byte 0, `int8_t scale` at byte 8, bytes 9..15 always zero (memcmp-comparable); value = mantissa * 10^-scale. In a
batch it is two columns (`target_columns("dec")`: int64 mantissa, int8 scale; `RecordBatch::append_dec`). Grammar `[+-](digits[.digits]|.digits)`; "5." and ".5" are fine,
"." "+" "1e3" "1.2.3" are `bad`. `scale` = digits after the point as written (`1.50` -> 150, 2; `-0.00` -> 0, 2, zero has no sign; `007` -> 7, 0). Up to **18 significant digits**
(integer + fraction digits without leading zeros) are exact. More is **`too_wide`**: stored as the nearest representable value (digit string rounded half away from zero to
18 significant digits, scale lowered by the digits dropped, so it can be negative) and counted in `parsed` and `too_wide`, as f32 does; so is a fraction of more than 127 digits (scale capped
at 127). A rounded scale below -128 (an integer part of 147+ significant digits) has no representation and is `bad`. `rounded` is not used. Column mapping in the extract layer: int64 (`nm_i64`, value rules) is one int64 column; dec is the (int64, int8) group
and carries money (`nm_dec`/`mo_dec`/`cp_dec`; docs/BATCH_TARGETS.md, docs/EXTRACT_WIRING.md). Without a matching group the entry goes to extras.

## `dt` precisions

DTM/TS.1 (14 digits, optional `.f{1,9}`, optional `+/-HHMM`), DT (8 digits = 00:00 of the day in the site zone) and
YYYY, YYYYMM, YYYYMMDDHH, YYYYMMDDHHMM (missing parts are the start of the period; no fraction). Other digit counts are
`too_short`. TM (time of day) has no epoch and is not a `dt` input (use `tod`); a 4- or 6-digit TM read by `dt` is YYYY / YYYYMM.

## f32 versus f64 (ISS-201, REQ-053; owner 2026-10-31)
- The static router answer is float32 (`nm_f32`, `na_f32`); waveform OBX-5 with OBX-2 = NA is always float32 and a column holds one data type, so there is no dynamic f32-to-f64 fallback. The majority of waveform values are float32.
- `f64` is used where the parse_plan names a float64 target: `ParsePlanExtractor` with a profile whose `value_rules` select `nm_f64` (`set_value_rules`, `hl7c_parse_plan_extractor_create(profile_json)`, Python `ParsePlanExtractor(site_json)`). Rules are consulted only when the site has any (one branch in `ParsePlanExtractor::plan`); `obx5(ty)` has no message and ignores them.
- A float32 token beyond the range rules (int32, 8 decimal digits, float range) is `too_wide`: stored as the nearest float (+-inf beyond range), counted, and `BatchReport::error` is set with the record index and field byte offset; never widened. Mantissa above 2^24 is `rounded`, not an error.
- Exponent forms (`1e3`): `bad` for f32; accepted by f64 through parse_double (off the hot path). The engines disagree on them by design.

## Open
- `date32` and `b64` engines do not exist (ISS-082 not done); fields routed to them are stored as text in extras.
- No SIMD and no timing for `i64`/`dec`.
- Router off/on and f32 e2e gates: see docs/SIMD_BASELINE.md (waveform 1.99/2.0, mixed 1.17/1.2 still open).
