"""hl7core profile and errors (split from session.py, ISS-243; docs/HL7CORE_PY.md sections 2-4)."""
from __future__ import annotations

import json
import os
from typing import NamedTuple

from . import _core

_RECORD_NAMES = list(_core.record_names())


class Error(ValueError):
    """hl7core binding error."""


class ProfileError(Error):
    """A profile that does not load or validate (incl. one without a `kinds` block). `.code`, `.path`, `.offset`."""

    def __init__(self, code: str, path: str = "", offset: int = 0, detail: str = ""):
        self.code, self.path, self.offset = code, path, offset
        super().__init__(f"profile rejected: {code}" + (f" at {path}" if path else "") + (f" ({detail})" if detail else ""))


class MessageError(Error):
    """Raised only by parse_message(..., strict=True) for a rejected message. `.code`, `.control_id`."""

    def __init__(self, code: str, control_id: str = ""):
        self.code, self.control_id = code, control_id
        super().__init__(f"message rejected: {code}" + (f" (control_id {control_id})" if control_id else ""))



class KindInfo(NamedTuple):
    """A message kind of the profile (`kinds.<name>`): the record it fills and its family."""
    name: str
    record: str  # numeric_sample, alarm, waveform_segment, adt_event, lab_result (YAML `record:`)
    family: str  # bed | adt | patient



# frugal: ISS-132
class Profile:
    """Immutable, shareable profile (hl7core.load_profile)."""

    def __init__(self, raw, json_text: str):
        self._raw = raw
        self.json = json_text

    @property
    def name(self) -> str:
        return self._raw.name

    @property
    def zone(self) -> str:
        return self._raw.zone

    @property
    def fixed_offset(self) -> int | None:
        """Minutes east of UTC when the profile zone is a fixed offset, else None (frugal: ISS-245)."""
        return self._raw.fixed_offset

    def kinds(self) -> list[KindInfo]:
        return [KindInfo(n, o, f) for n, o, f, _ in self._raw.kinds()]

    def _records(self) -> dict[str, str]:
        """profile kind name -> record name, for the kinds that have batches."""
        return {n: _RECORD_NAMES[k] for n, _, _, k in self._raw.kinds() if k >= 0}

    def __repr__(self):
        return f"Profile({self.name!r}, zone={self.zone!r})"


# frugal: ISS-132
def load_profile(src) -> Profile:
    """str path, PathLike, JSON text, bytes or dict -> Profile. Raises ProfileError."""
    if isinstance(src, dict):
        text = json.dumps(src)
    elif isinstance(src, (bytes, bytearray)):
        text = bytes(src).decode("utf-8")
    elif isinstance(src, os.PathLike) or (isinstance(src, str) and not src.lstrip().startswith("{")):
        try:
            with open(os.fspath(src), encoding="utf-8") as f:
                text = f.read()
        except OSError as e:
            raise ProfileError("io", os.fspath(src), detail=e.strerror or "") from None
    elif isinstance(src, str):
        text = src
    else:
        raise TypeError("load_profile: path, JSON text or dict expected")
    raw, code, path, offset = _core.profile_load(text)
    if raw is None:
        raise ProfileError(code, path, offset)
    return Profile(raw, text)
