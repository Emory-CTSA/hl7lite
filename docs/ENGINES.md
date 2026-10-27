# Value engines

An engine turns the tokens of one HL7 field into a typed array (`core/include/hl7core/engine.hpp`). The router picks an
engine per field; everything generic (conformance test, batch builders, reports) is instantiated from `Engines`.

| id | value_type | wraps | notes |
|---|---|---|---|
| `i16`, `i32`, `u16`, `u32` | `int16_t`, `int32_t`, `uint16_t`, `uint32_t` | `decode_ints<I>` | out-of-range integers are `bad` |
| `f32` | `float` | `decode_floats` | D2 range rules: an integer beyond int32 or a decimal of more than 8 significant digits is `too_wide`: stored as the nearest float (`from_chars<float>`; beyond the float range +-infinity), counted in `parsed` and `too_wide`, so the output stays aligned with the tokens and the caller decides what `too_wide > 0` means; exponent forms are `bad` (not stored); an integer above 2^24 or a decimal with at most 8 digits and a mantissa above 2^24 is `rounded`: stored as the nearest float and counted |
| `f64` | `double` | `decode_numbers_f64` (the old `decode_numbers(double*)` / `for_each_number` are deprecated forwarders; `decode_numbers(float*)` is `decode_floats`) | router only (D4) |
| `dt` | `int64_t` UTC ns | `decode_times_brief` over `TimeParser::parse` | `DtEngine<Div>` gives s/ms by floor division; `decode_times` adds a `TimeCount` (errors by class, accepted shapes by digit count, fractions, offsets, first bad position); a separator byte is never part of a token |
| `i64` | `int64_t` | none | declared in `EngineId`/`ValueKind`, not instantiated until approved |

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
2. Append the name to `tools/data/engine_ids.yaml` (append-only; ids are stored in table files), run `tools/gen_engine_ids.py` (it writes `generated/engine_ids.hpp`: `EngineId`, `kEngineNames`, `kEngineIdCount`), and add the `ValueKind`.
3. Append the type to `Engines` (the only list). `static_assert(Engine<E>)` and the distinct-id check run at compile time.
4. Run `engines: generic conformance over every registered engine` (ctest). It needs no edit: it takes every token of the
   pool in `core/tests/engine_test.cpp` (add shapes your type cares about), alone, wrapped in separators, as uniform arrays of
   2..64 tokens, with one corrupted token at every position, as random soup, at six capacities, in exact-size buffers
   (run the `asan` preset) with a canary past `cap`. Counts, values (bitwise) and, for `dt`, first bad position and `TimeErr` must equal the oracle's.
5. Add the data types it serves to the map in `tools/gen_field_engines.py` (when that exists) and its benchmark rows
   `engine/<name>/<regime>`; check that the adapter inlines (benchmark rows unchanged within noise).
6. Register the requirement/design items first (`frugal-capture`), then put `frugal: REQ-nnn` on the type.

## Dispatch

- `Engines::visit(set, id, f)`: `f(const E&)` per engine, inlined (a compare chain over a handful of ids). Hot code uses this.
- `engine_ops(id)`: table of function pointers (`decode`, `reference`) taking `Set::erased(id)`; for generic callers.
- `engine_name(id)` / `engine_from_name(s)`; `engine_instantiated(id)` is false for `none` and `i64` (a rule naming such
  an engine is a profile load error).

## `dt` precisions

DTM/TS.1 (14 digits, optional `.f{1,9}`, optional `+/-HHMM`), DT (8 digits = 00:00 of the day in the profile zone) and
YYYY, YYYYMM, YYYYMMDDHH, YYYYMMDDHHMM (missing parts are the start of the period; no fraction). Other digit counts are
`too_short`. TM (time of day) has no epoch and is unsupported; a 4- or 6-digit TM reads as YYYY / YYYYMM.
