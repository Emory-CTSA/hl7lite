"""Benchmark / diagnostic scan hooks (ISS-184; formerly hl7core_bench, hl7core.scan*, ISS-157, ISS-166, ISS-180): parse only, return counts. Not
part of the hl7core API or the wheel (ISS-347): the package hl7core_bench (eval/benches/hl7core_bench, staged at <build>/python) wraps the extension
hl7core._bench (built with HL7CORE_BUILD_BENCH, never installed), so `import hl7core_bench` raises ImportError when this build lacks it.
"""
from typing import NamedTuple

from hl7core import _bench

# frugal: ISS-184 - scan modes this build accepts; detect "tokenize-pure" with `"tokenize-pure" in hl7core_bench.SCAN_MODES`.
SCAN_MODES = tuple(_bench.SCAN_MODES)
scan_one = _bench.scan_one

# frugal: ISS-193 - thin wrappers over core for the benchmark's `records` / `extract` read-back of an extras column (no rule of their own):
#   extras_numbers(batch, col, segment, field, comp="^", rep="~", row=-1) -> (values float64[P], tokens int)
#       core decode_numbers_f64 over each (segment, field) entry as an OBX-5 text; P parsed numbers, `tokens` counts every token.
#   extras_epoch_ns(batch, col, segment, field, row=-1) -> (set_ids int32[N], epoch_ns int64[N], status uint8[N])
#       core TimeParser (no tz: offset-less = UTC); status 1 parsed, 0 error (also an instant beyond int64 ns).
extras_numbers = _bench.extras_numbers
extras_epoch_ns = _bench.extras_epoch_ns
# frugal: ISS-206, ISS-485 - EqExtract(profile_json).run(message) -> (touched, tokens, float64 array or None): the C++ runner's process_eq
#   route (core parse, ParsePlanExtractor::plan with the profile's value_rules for OBX-5 of OBX-2 NM/NA, the plan's engine: f32
#   decode_numbers or f64 for_each_number_f64). One array per message: every decoded number in message then token order (f32 widened,
#   exact); None when none decoded. touched = PID/PV1/OBR field bytes; tokens = 1 + '~'/'^' bytes per non-empty OBX-5. The caller only
#   sums the values in order. ValueError when the message does not parse.
EqExtract = _bench.EqExtract
# frugal: ISS-241 - segment_field_table(batch, col, segment, fields=None, row=-1) -> (set_ids int32[R], fields int32[F], columns
#   list[F] of list[R] of str): one segment's extras entries pivoted into a set_id x field table of raw texts ("" = no entry; formerly
#   hl7core.Batch.extras_table, ISS-181). The benchmark's `records` read-back.
segment_field_table = _bench.segment_field_table
HAS_SEGMENT_FIELD_TABLE = True
HAS_EQ_EXTRACT = True
HAS_EXTRAS_NUMBERS = True
HAS_EXTRAS_EPOCH = True

__all__ = ["ScanCounts", "scan", "scan_buffer", "scan_one", "SCAN_MODES", "extras_numbers", "extras_epoch_ns", "HAS_EXTRAS_NUMBERS",
           "HAS_EXTRAS_EPOCH", "EqExtract", "HAS_EQ_EXTRACT", "segment_field_table", "HAS_SEGMENT_FIELD_TABLE"]


# frugal: ISS-184
class ScanCounts(NamedTuple):
    """scan / scan_buffer result, aggregated over the call. A message that does not parse counts in errors only.
    values = 1 + the '~' and '^' bytes of each non-empty OBX-5; extract only: numbers = OBX-5 numbers decoded (OBX-2 NM/NA,
    float32), sink = their sum plus the repetition sizes of other OBX-5 and the field sizes of PID/PV1/OBR (0 for tokenize)."""
    messages: int
    errors: int
    segments: int
    obx: int
    values: int
    numbers: int
    sink: float


# frugal: ISS-184
def scan(messages, mode: str = "tokenize") -> ScanCounts:
    """Parse-only pass over a sequence of messages (str or bytes) in one C++ loop: no rows, no session, no per-message
    Python object. mode: tokenize | extract | tokenize-pure (ISS-180: segments only; see SCAN_MODES)."""
    if not isinstance(messages, (list, tuple)):
        messages = list(messages)
    return ScanCounts(*_bench.scan(messages, mode))


# frugal: ISS-184
def scan_buffer(buf, mode: str = "tokenize", *, split: str = "auto") -> ScanCounts:
    """scan() over a whole-file buffer (str or bytes) split in C++ like hl7core_testing.split_buffer (auto | blank | mllp | msh)."""
    return ScanCounts(*_bench.scan_buffer(buf, mode, split))
