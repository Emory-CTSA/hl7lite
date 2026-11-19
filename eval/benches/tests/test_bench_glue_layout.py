"""The cffi glue's struct declarations match the C ABI (eval/tests/core/abi_surface.txt): the same field names.

Regression (2026-11-15): cffi_glue.py declared hl7c_outcome without the ISS-242 `warn` counts, so the library wrote past the
struct. Needs cffi only (no build): ffi.cdef parses the declarations.
"""
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
cffi = pytest.importorskip("cffi")


def _surface_fields():
    """struct -> its field names (abi_surface.txt lists them sorted, so they compare as sets)."""
    out = {}
    for line in (ROOT / "eval/tests/core/abi_surface.txt").read_text().splitlines():
        m = re.match(r"field (\w+)\.(\w+) = ", line)
        if m:
            out.setdefault(m[1], set()).add(m[2])
    return out


def _glue_ffi():
    """The declarations passed to ffi.cdef in cffi_glue.py (importing the module would dlopen the library)."""
    src = (ROOT / "eval/benches/glue/cffi_glue.py").read_text()
    m = re.search(r'ffi\.cdef\(\s*(?:r)?"""(.*?)"""', src, re.S)
    assert m, "ffi.cdef(\"\"\"...\"\"\") not found in cffi_glue.py"
    ffi = cffi.FFI()
    ffi.cdef(m[1])
    return ffi


# frugal: verifies ISS-296
def test_cffi_glue_structs_have_the_abi_fields():
    ffi, surface = _glue_ffi(), _surface_fields()
    checked = 0
    for name, fields in surface.items():
        try:
            t = ffi.typeof(f"struct {name}")
        except ffi.error:
            continue  # a struct the glue does not declare
        if t.fields is None:
            continue  # declared opaque
        assert {f for f, _ in t.fields} == fields, name
        checked += 1
    assert checked, "no ABI struct declared in cffi_glue.py"
