"""Benchmark / diagnostic scan hooks (ISS-184; formerly hl7core.scan*, ISS-157, ISS-166, ISS-180): parse only, return counts. Not
part of the hl7core API: they live in the extension hl7core._bench (built with the tests, the bench runner or the Python option, never
installed), so `import hl7core.bench` raises ImportError when this install lacks it.
"""
from typing import NamedTuple

from .. import _bench

# frugal: ISS-184 - scan modes this build accepts; detect "tokenize-pure" with `"tokenize-pure" in hl7core.bench.SCAN_MODES`.
SCAN_MODES = tuple(_bench.SCAN_MODES)
scan_one = _bench.scan_one

__all__ = ["ScanCounts", "scan", "scan_buffer", "scan_one", "SCAN_MODES"]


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
    """scan() over a whole-file buffer (str or bytes) split in C++ like Session.add_buffer (auto | blank | mllp | msh)."""
    return ScanCounts(*_bench.scan_buffer(buf, mode, split))
