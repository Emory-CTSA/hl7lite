"""hl7core site and errors (split from session.py, ISS-243; docs/HL7CORE_PY.md sections 2-4)."""
from __future__ import annotations

import json
import os
from typing import NamedTuple

from . import _core

_RECORD_NAMES = list(_core.record_names())


class Error(ValueError):
    """hl7core binding error."""


class SiteError(Error):
    """A site that does not load or validate (incl. one without a `kinds` block). `.code`, `.path`, `.offset`."""

    def __init__(self, code: str, path: str = "", offset: int = 0, detail: str = ""):
        self.code, self.path, self.offset = code, path, offset
        super().__init__(f"site rejected: {code}" + (f" at {path}" if path else "") + (f" ({detail})" if detail else ""))


class MessageError(Error):
    """Raised by parse_message(..., strict=True) for a rejected message, and by Message(...) / Message.parse for an unparsable one
    (`.name` then a parse error name: empty, not_msh, msh_too_short, bad_separators, too_large). `.name` (the code name), `.code`
    (its HL7C int: hl7c_message_error for Message, the session error code for parse_message; -1 when not given), `.control_id`."""

    # frugal: ISS-472
    def __init__(self, name: str, control_id: str = "", code: int = -1):
        self.name, self.code, self.control_id = name, int(code), control_id
        super().__init__(f"message rejected: {name}" + (f" (control_id {control_id})" if control_id else ""))


# frugal: REQ-084
class StoreError(Error):
    """The ADT store failed (Session.add / add_list / adt_checkpoint / adt_load with a store attached, or opening a store;
    docs/HL7CORE_PY.md 3.7). `.code`: the store call's code (8 a database error, 3 out of memory, 1 a call the store refused),
    -1 for a checkpoint the library rejected (another format_version, hash rule or visit_id_sources: the ADT state unchanged; an
    inconsistent one: the state cleared), None when not known (add_list). `.committed` (add, add_list): False when a reader's group
    lookup failed before the message (it was rolled back: add it again), True when the merge send or a checkpoint_every save
    failed after the commit (its rows are stored: go on with the next message; a due checkpoint is tried again at the next
    commit), None otherwise. `.index` (add_list): the failed message's index (earlier messages stay added). `.outcomes`
    (add_list, add_many): an Outcomes of messages 0..index-1 (what add_list would have returned for them), else None; go on
    with message index (committed False) or index+1 (committed True) and nothing is lost. `.detail`: the store's own message
    (e.g. "put_merge: no such table: adt_group_name")."""

    # frugal: REQ-084
    def __init__(self, message: str, code: int | None = None, committed: bool | None = None, index: int | None = None,
                 detail: str = "", outcomes=None):
        self.code, self.committed, self.index, self.detail, self.outcomes = code, committed, index, detail, outcomes
        super().__init__(message)



class KindInfo(NamedTuple):
    """A message kind of the site (`kinds.<name>`): the record it fills and its family."""
    name: str
    record: str  # numeric_sample, alarm, waveform_segment, adt_event, lab_result (YAML `record:`)
    family: str  # bed | adt | patient



# frugal: ISS-132
class Site:
    """Immutable, shareable site (hl7core.load_site)."""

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
        """Minutes east of UTC when the site zone is a fixed offset, else None (frugal: ISS-245)."""
        return self._raw.fixed_offset

    def kinds(self) -> list[KindInfo]:
        return [KindInfo(n, o, f) for n, o, f, _ in self._raw.kinds()]

    def _records(self) -> dict[str, str]:
        """site kind name -> record name, for the kinds that have batches."""
        return {n: _RECORD_NAMES[k] for n, _, _, k in self._raw.kinds() if k >= 0}

    def __repr__(self):
        return f"Site({self.name!r}, zone={self.zone!r})"


# frugal: ISS-132
def load_site(src) -> Site:
    """str path, PathLike, JSON text, bytes or dict -> Site. Raises SiteError."""
    if isinstance(src, dict):
        text = json.dumps(src)
    elif isinstance(src, (bytes, bytearray)):
        text = bytes(src).decode("utf-8")
    elif isinstance(src, os.PathLike) or (isinstance(src, str) and not src.lstrip().startswith("{")):
        try:
            with open(os.fspath(src), encoding="utf-8") as f:
                text = f.read()
        except OSError as e:
            raise SiteError("io", os.fspath(src), detail=e.strerror or "") from None
    elif isinstance(src, str):
        text = src
    else:
        raise TypeError("load_site: path, JSON text or dict expected")
    raw, code, path, offset = _core.site_load(text)
    if raw is None:
        raise SiteError(code, path, offset)
    return Site(raw, text)
