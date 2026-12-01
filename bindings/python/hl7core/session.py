"""hl7core bed-centric binding (ABI 6; ISS-132, REQ-068; docs/HL7CORE_PY.md sections 2-4).

Message in -> typed columnar batches (Records) per site message kind (numpy views over hl7core record batches), row dicts
only on request. Message kinds come from the site `dispatch` + `kinds` blocks (any ORU service type, plus ADT); each names
the record it fills (`kinds.<k>.record`); no site literal here. Two
association outputs, never merged: visit_to_bed, bed_to_observation (the bed kinds);
plus message_unrouted / message_error (whole message text; ISS-146) and one Hl7CoreWarning per add/add_many/add_list
call with that call's counts, none at take() (ISS-242).
Times are int64 UTC epoch ns; `Records.column()` gives INT64_MIN for a null timestamp (the validity mask is authoritative).

Threading (REQ-033, docs/DESIGN.md): a Site is immutable and shared by any number of threads; a Session (message buffer,
resolver, DST fold stream, batches, report) belongs to one thread. Every call holds the GIL (Q27); on a free-threaded CPython
(ISS-547) a call that meets another thread's call on the same Session raises RuntimeError (busy). docs/HL7CORE_PY.md section 2,
Threads.
"""
# frugal: ISS-547  module state: tables read once at import; _ADD_TEXT is the one mutable cache (dict; racing inserts are equal)
from __future__ import annotations

import warnings
from typing import Iterable, NamedTuple

import numpy as np

from . import _core
from .site import (Error, KindInfo, MessageError, Site, SiteError, StoreError, load_site)  # noqa: F401  (re-exported)
from .records import INT64_MIN, Records, T, TYPE_NAMES  # noqa: F401  (re-exported)

_TAKE_NAMES = tuple(_core.take_names())  # adt_event, visit_to_bed, message_unrouted, message_error
_ERR_NAMES = list(_core.session_error_names())


# frugal: ISS-145
class Hl7CoreWarning(UserWarning):
    """Session.add() / add_many() / add_list() data warnings: one per call, the counts of that call (ISS-242)."""


# frugal: ISS-242  the per-message warning counts' names, in the order of Outcome.warnings (hl7c_enum_name WARN)
_WARN_NAMES = tuple(_core.warn_names())


def _warn(where: str, counts):
    """One Hl7CoreWarning with the nonzero counts (dropped_no_pid, pid_conflict, no_period, unknown = unknown_kind
    dispatches, errors = rejected messages, ed_value / rp_value = OBX values of type ED / RP, stored undecoded: ISS-570)."""
    if any(counts):
        warnings.warn(f"hl7core {where}: " + ", ".join(f"{k}={int(v)}" for k, v in zip(_WARN_NAMES, counts) if v),
                      Hl7CoreWarning, stacklevel=3)


# frugal: ISS-294  Session.add: the zero counts (the core returns None for them) and the warning text per counts tuple, so a
# message with a nonzero count formats its text once per distinct counts (bounded), not on every add
_ZERO = (0,) * len(_WARN_NAMES)
_ADD_TEXT: dict = {}
_NEW = tuple.__new__



class Outcome(NamedTuple):
    kind: str
    error: str | None  # a reject code (utf8, parse, multiple_msh, missing_pid, too_large, adt_chain_limit), else None
    rows: int          # bed and adt_event rows stored (visit_to_bed rows not included)
    control_id: str
    warnings: tuple = ()  # frugal: ISS-242  this message's counts, in _WARN_NAMES order (dropped_no_pid, pid_conflict, no_period, unknown, errors, ed_value, rp_value)


class Outcomes(NamedTuple):
    """Session.add_list result: per-message lists, message order. visit_to_bed = its visit_to_bed rows stored."""
    kinds: list
    errors: list           # reject code or None
    rows: list             # bed and adt_event rows stored
    visit_to_bed: list
    control_ids: list
    warnings: object = None  # frugal: ISS-242  int64 array (n, 7): per message, in _WARN_NAMES order

    def outcome(self, i: int) -> Outcome:
        return Outcome(self.kinds[i], self.errors[i], self.rows[i], self.control_ids[i], tuple(int(x) for x in self.warnings[i]))


def _outcomes(raw) -> Outcomes:
    """_core add_list's tuple (kinds, error codes, rows, visit_to_bed, control_ids, warn counts) -> Outcomes"""
    k, e, r, p, c, w = raw
    return Outcomes(k, [_ERR_NAMES[x] if x else None for x in e], r, p, c, w)


# frugal: REQ-084
class AdtPosition(NamedTuple):
    """Session.adt_position: the last message the session committed (after adt_load: the checkpoint's). Re-feed the messages
    after it. committed False: none yet (the other fields are then None / "")."""
    committed: bool
    source_offset: int | None   # the source_offset given to add / add_list
    control_id: str             # MSH-10
    msh_time_ns: int | None     # MSH-7 (None: not parsed)
    seq: int = 0                # the feed's commit sequence: committed messages counted from the start (carried by checkpoints);
                                # adt_load rolls the store's closed stays back to it


class Report(dict):
    """Cumulative counters until Session.reset_report(): messages, rows[kind], errors[code], time[err], numbers{rounded,
    too_wide, bad, empty, first_too_wide_index, first_too_wide_pos (both only once a value was too wide)}, visit_to_bed{obs, null_pid, null_time, dropped_no_pid, pid_conflict,
    rows, unchanged, stale, displaced, merge_conflict, end_by_bed, unit_displaced}, bad_utf8 (text cells with invalid UTF-8 stored as null, ISS-321),
    adt_state{aliases, beds, evictions, placements, reloads} (gauges of the ADT state, ISS-476, ISS-524, ISS-531; evictions:
    merge groups evicted under adt_max_groups, reloads: groups the store gave on a miss, ISS-552). Attribute access
    mirrors the keys. visit_to_bed (ISS-145, DV-12): an observation whose own source (PID-3, or the OBX vendor mrn code)
    gives no patient id is not stored, counted dropped_no_pid (bed rows are kept; null_pid stays 0); a PID-3 id and an OBX
    mrn that are both present and differ count pid_conflict (DV-11). ISS-476: obs counts the observations, rows the
    visit_to_bed rows stored (one per change; docs/HL7CORE_PY.md 3.7)."""

    def __getattr__(self, k):
        try:
            return self[k]
        except KeyError:
            raise AttributeError(k) from None



class Outputs:
    """The batches of Session.take(): bed (= bed_to_observation, by site kind name), adt_events, visit_to_bed,
    message_unrouted (a message with an unknown dispatch: code unknown_kind, ISS-146), message_error (a rejected message:
    utf8, parse, multiple_msh, missing_pid, too_large, adt_chain_limit); `site` = the name of the site
    that parsed them (batch metadata, no longer a per-row column: ISS-144)."""

    # frugal: ISS-144
    # frugal: ISS-146
    def __init__(self, bed: dict, adt_events: Records, visit_to_bed: Records, site: str | None = None,
                 message_unrouted: Records | None = None, message_error: Records | None = None):
        self.site = site
        self.bed = bed
        self.bed_to_observation = bed  # the same objects, no copy (section 3.8)
        self.adt_events = adt_events
        self.visit_to_bed = visit_to_bed
        self.message_unrouted = message_unrouted
        self.message_error = message_error

    # frugal: ISS-156
    def to_arrow(self, copy: bool = False) -> dict:
        """kind name -> pyarrow.Table for every bed kind, adt_events, visit_to_bed, message_unrouted, message_error
        (zero-copy by default; see Records.to_arrow)."""
        bs = {**self.bed, "adt_events": self.adt_events, "visit_to_bed": self.visit_to_bed}
        for n in ("message_unrouted", "message_error"):
            if getattr(self, n) is not None:
                bs[n] = getattr(self, n)
        return {k: b.to_arrow(copy=copy) for k, b in bs.items()}

    def __repr__(self):
        b = ", ".join(f"{k}={v.rows}" for k, v in self.bed.items())
        m = "".join(f", {n}={x.rows}" for n, x in (("message_unrouted", self.message_unrouted),
                                                   ("message_error", self.message_error)) if x is not None)
        return f"Outputs(bed[{b}], adt_events={self.adt_events.rows}, visit_to_bed={self.visit_to_bed.rows}{m})"


# frugal: ISS-132
# frugal: REQ-068
# frugal: REQ-033
class Session:
    """Per-thread (per-stream) builder: add messages, take() batches. Not thread-safe; share the Site instead (a concurrent
    call from a second thread raises RuntimeError, ISS-547)."""

    # frugal: ISS-450  max_message_bytes: a longer message is errors.too_large; None: the site's options.max_message_bytes
    # frugal: REQ-084  adt_closed_window_ns: the ADT closed window (ns of message time; None: 24 h): with a store attached an A13
    # reopens a stay the store holds that closed at most this long before the newest message; a checkpoint drops older ones
    # frugal: ISS-552  adt_max_groups: the cap on merge groups held in memory (None or 0: no limit): with a store attached the least
    # recently used groups the store holds are evicted between messages and reloaded from the store when named again (same rows)
    def __init__(self, site: Site, *, kinds=None, visit_to_bed: bool = True, adt: bool = True,
                 max_message_bytes: int | None = None, adt_closed_window_ns: int | None = None,
                 adt_max_groups: int | None = None):
        if not isinstance(site, Site):
            raise TypeError("Session: a hl7core Site expected (load_site)")
        if max_message_bytes is not None and (type(max_message_bytes) is not int or max_message_bytes < 1):
            raise ValueError("Session: max_message_bytes must be a positive integer or None")
        if adt_closed_window_ns is not None and (type(adt_closed_window_ns) is not int or adt_closed_window_ns < 0
                                                 or adt_closed_window_ns >= 2**63):
            raise ValueError("Session: adt_closed_window_ns must be a non-negative integer (int64) or None")
        if adt_max_groups is not None and (type(adt_max_groups) is not int or adt_max_groups < 0 or adt_max_groups >= 2**63):
            raise ValueError("Session: adt_max_groups must be a non-negative integer (int64) or None")
        self.site = site
        try:
            self._s = _core.Session(site._raw, None if kinds is None else list(kinds), visit_to_bed, adt,
                                    max_message_bytes or 0)
        except ValueError as e:
            raise Error(str(e)) from None
        if adt_closed_window_ns is not None:
            self._s.set_adt_closed_window(adt_closed_window_ns)
        if adt_max_groups:
            self._s.set_adt_max_groups(adt_max_groups)
        self._records = site._records()
        self._names = self._infos = None
        self._store = None  # frugal: REQ-084  the attached ADT store (_core keeps its own reference too)

    @property
    def bed_kinds(self) -> list[str]:
        return list(self._s.bed_kinds())

    def add(self, message, source_offset: int = 0) -> Outcome:
        """Add one message. Warns (Hl7CoreWarning) with this message's problem counts."""
        kind, err, rows, cid, w = self._s.add(message, source_offset)  # frugal: ISS-242
        if w is None:  # frugal: ISS-294  all counts zero: no warning, the shared zero tuple
            w = _ZERO
        else:
            txt = _ADD_TEXT.get(w)
            if txt is None:
                txt = "hl7core add: " + ", ".join(f"{k}={v}" for k, v in zip(_WARN_NAMES, w) if v)
                if len(_ADD_TEXT) < 256:
                    _ADD_TEXT[w] = txt
            warnings.warn(txt, Hl7CoreWarning, stacklevel=2)
        return _NEW(Outcome, (kind, _ERR_NAMES[err] if err else None, rows, cid, w))

    def add_many(self, messages: Iterable) -> Report:
        """Add messages in order (source_offset 0). Warns (Hl7CoreWarning) once with the problem counts of the call."""
        # frugal: ISS-557  one C++ loop (add_list), every source_offset 0; the warning sums the per-message counts (ISS-242)
        if not isinstance(messages, (list, tuple)):
            messages = list(messages)
        w = self._add_list(messages, [0] * len(messages), 0)[5]
        _warn("add_many", w.sum(axis=0))
        return self.report()

    # frugal: REQ-084  _core add_list; a StoreError's raw outcomes (messages before the failed one) become an Outcomes
    def _add_list(self, messages, source_offsets, base):
        try:
            return self._s.add_list(messages, source_offsets, base)
        except StoreError as e:
            if isinstance(e.outcomes, tuple):
                e.outcomes = _outcomes(e.outcomes)
            raise

    # frugal: ISS-138
    def add_list(self, messages, source_offsets=None, *, base: int = 0) -> "Outcomes":
        """Add a sequence of messages in one C++ loop (no per-message Python call). source_offset per message:
        `source_offsets[i]`, else base + i (so taken rows map back to their message). -> Outcomes (per-message lists).
        Warns (Hl7CoreWarning) once with the problem counts of the call."""
        if not isinstance(messages, (list, tuple)):
            messages = list(messages)
        raw = self._add_list(messages, source_offsets, base)  # frugal: ISS-242
        _warn("add_list", raw[5].sum(axis=0))
        return _outcomes(raw)

    def reset_stream(self):
        """A new DST fold-resolution stream (a new file); a Session starts with none."""
        self._s.reset_stream()

    # frugal: ISS-479
    def reset_adt_state(self):
        """A new ADT state: the visit-to-bed map and the merge aliases are cleared, so each patient's next observation is a
        visit_to_bed start row. take(), reset_stream() and reset_report() keep the state (one Session per ordered stream)."""
        self._s.reset_adt_state()

    # frugal: REQ-084
    def attach_adt_store(self, store, feed: str | None = None, writer: bool = False, checkpoint_every: int | None = None):
        """Keep this session's ADT state in `store` (hl7core.store.DuckDBStore / SQLiteStore) under the name `feed` (one
        checkpoint per feed). writer=True: this is the store's one merge-group writer (it sends each merge after the commit);
        else a reader (an ID it does not know is looked up in the store first). checkpoint_every: a checkpoint after every that
        many committed messages (None: only adt_checkpoint()). store None detaches (the other arguments are ignored). A new attach
        replaces the previous store. The session holds a reference to the store while it is attached. Between messages."""
        if store is None:
            self._s.attach_adt_store(None, "", False, 0)
            self._store = None
            return
        if not isinstance(feed, str):
            raise TypeError("attach_adt_store: feed must be a str")
        if checkpoint_every is not None and (type(checkpoint_every) is not int or checkpoint_every < 1):
            raise ValueError("attach_adt_store: checkpoint_every must be a positive integer or None")
        self._s.attach_adt_store(store, feed, bool(writer), checkpoint_every or 0)
        self._store = store

    # frugal: REQ-084
    def adt_checkpoint(self):
        """Save the ADT state and the position of the last committed message to the store now (the feed's checkpoint is
        replaced; a failed save leaves the previous one and the session unchanged: StoreError)."""
        self._need_store("adt_checkpoint")
        self._s.adt_checkpoint()

    # frugal: REQ-084
    def adt_load(self) -> bool:
        """Replace the ADT state with the feed's checkpoint; False (state unchanged) when the store has none. Then re-feed the
        messages after adt_position. StoreError when the store fails or the checkpoint is rejected (code -1)."""
        self._need_store("adt_load")
        return self._s.adt_load()

    # frugal: REQ-084
    @property
    def adt_position(self) -> AdtPosition:
        """The last committed message (AdtPosition). Copies the ADT state once: a call for restarts, not per message."""
        return AdtPosition(*self._s.adt_position())

    def _need_store(self, what: str):
        if self._store is None:
            raise Error(f"{what}: no ADT store attached (Session.attach_adt_store)")

    # frugal: ISS-145
    # frugal: ISS-146
    def take(self) -> Outputs:
        """The batches so far (the session starts new ones). Does not warn (the counts arise in add)."""
        raws = self._s.take()
        if self._infos is None:  # frugal: ISS-138  a kind's batch schema is fixed for the session: read it once
            self._names = self.bed_kinds
            self._infos = [r.column_infos() for r in raws]
        names, inf = self._names, self._infos
        bed = {n: Records(r, n, self._records[n], i) for n, r, i in zip(names, raws, inf)}
        adt, v2b, unrouted, error = _TAKE_NAMES  # frugal: ISS-225  the fixed outputs' order from the ABI (hl7c_enum_name TAKE)
        # frugal: ISS-445  adt_event rows carry their site kind in the `kind` column; the batch is labelled by its record
        out = Outputs(bed, Records(raws[-4], adt, adt, inf[-4]),
                      Records(raws[-3], v2b, v2b, inf[-3]), self.site.name,
                      Records(raws[-2], unrouted, unrouted, inf[-2]),  # frugal: ISS-146
                      Records(raws[-1], error, error, inf[-1]))
        return out

    # frugal: ISS-156
    def take_arrow(self, copy: bool = False) -> dict:
        """take() then Outputs.to_arrow(): kind -> pyarrow.Table."""
        return self.take().to_arrow(copy=copy)

    def report(self) -> Report:
        return Report(self._s.report())

    def reset_report(self):
        self._s.reset_report()


class MessageRecords:
    """One message's records (parse_message): kind, error, batches (Outputs)."""

    def __init__(self, outcome: Outcome, batches: Outputs):
        self.outcome = outcome
        self.kind, self.error, self.batches = outcome.kind, outcome.error, batches

    def to_row_dicts(self, time: str = "ns") -> list[dict]:
        """Bed rows (site kind order), then adt_event rows; each dict has `kind` (the site kind name) first."""
        rows = []
        for b in list(self.batches.bed.values()) + [self.batches.adt_events]:
            rows += [{"kind": b.kind, **r} for r in b.to_row_dicts(time)]  # an adt_event row's own `kind` column wins (ISS-445)
        return rows

    def visit_to_bed(self, time: str = "ns") -> list[dict]:
        return self.batches.visit_to_bed.to_row_dicts(time)


# frugal: ISS-132
def parse_message(prof: Site, text, stream: Session | None = None, *, strict: bool = False) -> MessageRecords:
    """One-message convenience on a throwaway Session, or on `stream` (its fold stream; its pending batches are taken)."""
    s = stream if stream is not None else Session(prof)
    o = s.add(text)
    rec = MessageRecords(o, s.take())
    if strict and o.error:
        raise MessageError(o.error, o.control_id, _ERR_NAMES.index(o.error))  # frugal: ISS-472  .code = the session error code
    return rec


# frugal: ISS-132
# frugal: ISS-556  a thin call: core formats with the site zone's rules (hl7c_format_time; was zoneinfo here, ISS-244)
# frugal: ISS-245  a fixed-offset site formats with its offset (Site.fixed_offset; the site's zone rules in core)
def format_time(ns, prof: Site | None = None, style: str = "iso", zone: str = "site"):
    """Epoch ns (int or array; INT64_MIN = null -> None) -> strings: style iso | hl7, zone site | utc."""
    if style not in ("iso", "hl7") or zone not in ("site", "utc"):
        raise ValueError("style: iso | hl7; zone: site | utc")
    raw = prof._raw if prof is not None else None
    if np.ndim(ns) == 0:
        return _core.format_time(raw, np.array([int(ns)], dtype=np.int64), style == "hl7", zone == "utc")[0]
    a = np.asarray(ns, dtype=np.int64)
    out = np.empty(a.shape, dtype=object)
    out.reshape(-1)[:] = _core.format_time(raw, np.ascontiguousarray(a.reshape(-1)), style == "hl7", zone == "utc")
    return out
