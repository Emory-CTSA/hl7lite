"""hl7core-backed extraction entry points, with the pure-Python path kept as an oracle.

Engine switch: env HL7LITE_ENGINE = auto (default: hl7core when importable, else python) | hl7core | python.
Scope today: OBX.5 numeric (NM) values per OBX row. The message -> kind routing, header/bed/patient columns
and OBR/OBX row assembly of the Python extractor are NOT available in hl7core (see overnight-log ISS-093).
"""
import os
import re

import numpy as np

from hl7lite.hl7_tokenizer import tokenize_hl7_message

try:
    import hl7core
except ImportError:  # pragma: no cover
    hl7core = None

ENV_VAR = "HL7LITE_ENGINE"
_SPLIT = re.compile(r"(?=MSH\|)")


def selected_engine(engine: str = None) -> str:
    """Resolve 'hl7core' or 'python' from the argument or HL7LITE_ENGINE (default auto)."""
    choice = (engine or os.environ.get(ENV_VAR, "auto")).lower()
    if choice not in ("auto", "hl7core", "python"):
        raise ValueError(f"{ENV_VAR} must be auto|hl7core|python, got {choice!r}")
    if choice == "hl7core" and hl7core is None:
        raise ImportError("hl7core is not importable; install the bindings or use engine='python'")
    if choice == "auto":
        return "hl7core" if hl7core is not None else "python"
    return choice


def split_messages(text: str) -> list:
    """Messages of a file's text (any line ending), each with segments joined by \\r."""
    text = text.replace("\r\n", "\n").replace("\n", "\r")
    return [m for m in _SPLIT.split(text) if m.strip()]


def extract_obx_numbers_python(message: str) -> list:
    """Oracle: one entry per OBX row, float32 of OBX.5 when OBX.2 is NM and the value parses, else None."""
    segs, _ = tokenize_hl7_message(message.replace("\r", "\n"))
    out = []
    for seg in segs:
        if seg[0] != "OBX":
            continue
        vtype = seg[2] if len(seg) > 2 else ""
        val = seg[5] if len(seg) > 5 else ""
        v = None
        if vtype == "NM" and isinstance(val, str) and val != "":
            try:
                v = float(np.float32(float(val)))
            except ValueError:
                v = None
        out.append(v)
    return out


def extract_obx_numbers_core(message: str) -> list:
    """hl7core path: same output as extract_obx_numbers_python, via Extractor.store_rows."""
    if "\rOBX|" not in message:  # store_rows emits one row when no row segment exists (EXTRACT_WIRING.md); the oracle has none
        return []
    b = hl7core.new_batch([("value", "float32", True), ("ex", "extras")])
    e = hl7core.Extractor()
    e.bind("OBX", 5, 0)
    e.set_extras(1)
    e.store_rows(b, message.encode(), "OBX")
    n = b.rows
    vals = b.data(0).view("float32")
    valid = b.validity(0)
    return [float(vals[i]) if (valid[i >> 3] >> (i & 7)) & 1 else None for i in range(n)]


# frugal: REQ-068
def extract_obx_numbers(message: str, engine: str = None) -> list:
    """Public entry point; engine per selected_engine()."""
    if selected_engine(engine) == "hl7core":
        return extract_obx_numbers_core(message)
    return extract_obx_numbers_python(message)
