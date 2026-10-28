# Batch targets (P6a; REQ-054, REQ-062, REQ-066, DES-043)

The engine decodes, the target is what the batch stores. `target_columns(name)` in `core/include/hl7core/batch.hpp` is the one table
mapping a plan target (`tools/data/engine_policy.yaml`) to its column type(s). A built plan whose target has no entry is a load error:
the Python policy check (`COLUMN_TARGETS` in `tools/gen_field_engines.py`) and the C++ `value_rules` loader (`profile.cpp`).

## Column types and appenders
Schema types: bool, int8/16/32/64, **uint8, uint16 (new, enum values appended after EXTRAS so existing values stay)**, float32, float64,
string, bytes, timestamp_ns, list<scalar>, extras. Appenders write straight into the column bytes; the column type must match exactly.

| target | columns (consecutive, from the given index) | appender |
|---|---|---|
| int16 / int32 / uint16 / float | one column of that type | `append_i16` / `append_i32` / `append_u16` / `append_f32` |
| int64 (source_offset, other non-value columns) | int64 | `append_int` / `append_i64` (exact type) |
| float_list (waveforms) | `list<float32>` | `list_push_f32` + `end_list` (`list_push_i32/i16` for int lists) |
| dt | timestamp_ns, uint8 precision, int16 zone minutes | `append_dt` |
| tod | int64 ns since midnight, uint8 precision, int16 zone | `append_tod` |
| code | uint8 (uint16 when the table has >255 entries) index, string raw text | `append_code` (0 absent, 1 not in table + raw text) |
| tristate | uint8 (0 false, 1 true, 2 unknown) | `append_tri` |
| cmp | uint8 comparator, float32, float32 (numbers nullable) | `append_cmp` |
| double | float64, **no column in any kind yet** (added only when a rule needs it) | `append_f64` |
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

## Digest changes (core/tests/digests.txt; adt_event and alarm unchanged)
- lab_result 1/42, numeric_sample 1/42: value column float64 -> float32, fixture values drawn from the float32 edge set.
- waveform_segment 1/42: samples list<float64> -> list<float32>, same reason.
- Python bindings: the installed extension must be rebuilt (`pip install -e bindings/python`) before `bindings/python/tests` pass.
