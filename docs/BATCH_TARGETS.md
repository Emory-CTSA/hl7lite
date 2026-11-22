# Batch targets (P6a; REQ-054, REQ-062, REQ-066, DES-043)

The engine decodes, the target is what the batch stores. `target_columns(name)` in `core/parse/records/include/hl7core/parse/records/batch.hpp` is the one table
mapping a plan target (`tools/codegen/data/engine_policy.yaml`) to its column type(s). A built plan whose target has no entry is a load error:
the Python policy check (`COLUMN_TARGETS` in `tools/codegen/gen_routing_tables.py`) and the C++ `value_rules` loader (`site.cpp`).

## Column types and appenders
Schema types: bool, int8/16/32/64, **uint8, uint16, uint32 (new, enum values appended after EXTRAS so existing values stay; uint32 ISS-212)**, float32, float64,
string, bytes, timestamp_ns, list<scalar>, extras. Appenders write straight into the column bytes; the column type must match exactly.

| target | columns (consecutive, from the given index) | appender |
|---|---|---|
| int16 / int32 / uint16 / uint32 / float | one column of that type | `append_i16` / `append_i32` / `append_u16` / `append_u32` / `append_f32` |
| int64 (source_offset, other non-value columns) | int64 | `append_int` / `append_i64` (exact type) |
| float_list (waveforms) | `list<float32>` | `list_push_f32` + `end_list` (`list_push_i32/i16` for int lists) |
| dt | timestamp_ns, uint8 precision, int16 zone minutes | `append_dt` |
| tod | int64 ns since midnight, uint8 precision, int16 zone | `append_tod` |
| code | uint8 (uint16 when the table has >255 entries) index, string raw text | `append_code` (0 absent, 1 not in table + raw text) |
| tristate | uint8 (0 false, 1 true, 2 unknown) | `append_tri` |
| cmp | uint8 comparator (SN.1), float32 SN.2, uint8 separator (SN.3, 1..5; null when empty or bad), float32 SN.4 (numbers nullable; ISS-232) | `append_cmp` |
| sn_sep | uint8 separator code (SN.3 alone, no cmp group; ISS-232) | `append_u8` |
| double | float64, **no column in any kind yet**; no longer used for money (ISS-098), still for NM(20) durations/quantities | `append_f64` |
| dec | int64 mantissa, int8 scale (value = mantissa * 10^-scale) | `append_dec` |
| none, date32, b64 | no column: a plan using them is rejected | - |

`append_f64` / `list_push_f64` into a float32 column throws (no narrowing). Kinds change only where a value is OBX.5 numeric:
`numeric_sample.value`, `lab_result.value_num` float32, `waveform_segment.samples` list<float32> (record_version 2 each). No other
column is added; dt/tod/code/tri/cmp/int16/uint16/int32 columns appear in a kind when its extract wiring (P6b) needs them.

## parse_batch (REQ-066)
`parse_batch` returns a `BatchReport`: records, parsed, quarantined, too_wide, rounded, bad, `error` (too_wide > 0), index of the first
message with a too_wide value and the byte offset of its field. parse() decodes no numbers, so an `on_ok(i, msg, BatchReport&)` callback
adds the engine's `ValueCount` with `add_values`. Parsing never stops; no input text is held. `Err::value_too_wide` does not exist in code
(only in the old plan text): the flag replaces it. The position is the field start; `ValueCount` carries no token position.
A float32 target never widens: a too-wide token is stored as the nearest float (+-inf beyond range), counted and reported as above (REQ-053).
Float64 targets come only from a parse_plan chosen by site `value_rules` (`nm_f64`); float32 exponent forms are `bad`, float64 accepts them (docs/ENGINES.md).

## Digest changes (core/tests/digests.txt; alarm unchanged; adt_event later changed by ISS-445: kind column, record_version 3)
- lab_result 1/42, numeric_sample 1/42: value column float64 -> float32, fixture values drawn from the float32 edge set.
- waveform_segment 1/42: samples list<float64> -> list<float32>, same reason.
- Python bindings: the installed extension must be rebuilt (`pip install -e bindings/python`) before `eval/tests/bindings/python` pass.

## Money and wide integers: stored form (ISS-098, decision 10; replaces decision 3 for money)
Decision: **money is stored as `dec`** (int64 mantissa + int8 scale), not double and not int64. Money fields: the NM money overrides in
`tools/codegen/data/engine_policy.yaml` (PV1-26/32/33/46..49, GP2-14, CM0-7, v2.2 FT1/IN1/DG1) -> plan `nm_dec`; MO -> `mo_dec`; CP.1.1 -> `cp_dec`
(CP.3/4 stay float32). Wide integers (identifiers of 19+ digits are not stored; counts/offsets beyond int32) use `nm_i64` -> `int64` by a
`value_rules` plan, exact.
Reasons:
- Exact: 1234.50 is mantissa 123450 scale 2 with no binary rounding; a double carries 15-17 digits and the data holds 570,343 money values
  that do not fit float32 (decision 3's motive) and decimal cents that no double represents. Sums of money columns are exact in integers.
- int64 alone cannot hold the scale (cents vs yen vs 4-decimal tariffs), so it would lose information the text carries.
- Cost: 9 bytes/value (8 + 1), nullable; the dec engine has no float parse, so it is also faster than f64 on the digit-string path.
- Truthful counters: more than 18 significant digits (or scale past +-127) is stored rounded half away from zero, counted `too_wide`
  (`BatchReport::error`, first position) and, in the extras path, the exact text is also kept as an extra (position of the field); a
  non-number is null and counted `bad`, its text kept in extras. A dec group in a binding whose columns are not (int64, int8) nullable is
  undecoded (text), like any mismatch. NM(20) durations/quantities stay `double` (magnitude unbounded, not money).
- No column is added to a shipped kind: no kind carries a money field today; a caller's binding declares the two columns (as the tests do).
  Through the C ABI / Python extractor a caller binds (PV1, 47) to an int64 + int8 column pair and gets dec with no ABI change.
