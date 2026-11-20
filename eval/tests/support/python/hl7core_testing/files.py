"""HL7 file reading and splitting for tests (ISS-132). Splitting runs in C++ (hl7io_split_buffer of tools/io, through the
test-only extension hl7core._testing), not in the wheel (ISS-409)."""
from __future__ import annotations

import json
import os

from hl7core.session import Outputs, Site, Report, Session, parse_message


# frugal: ISS-409
def split_buffer(buf, split: str = "auto"):
    """(offsets, lengths, stats) of the messages of a whole-file buffer (str as UTF-8, or bytes); split: auto | blank | mllp | msh.
    offsets and lengths are int64 arrays; stats = {"ignored_bytes", "unterminated_frames"} (mllp; 0 in the other modes)."""
    from hl7core import _testing
    return _testing.split_buffer(buf, split)


# frugal: ISS-409
def add_buffer(session: Session, buf, *, split: str = "auto") -> Report:
    """Split buf (str as UTF-8, or bytes) and add the messages to session in one add_list; source_offset = byte offset.
    Warns (Hl7CoreWarning) once with the problem counts of the call. -> session.report()."""
    data = memoryview(buf.encode("utf-8") if isinstance(buf, str) else buf).cast("B")
    off, ln, _ = split_buffer(data, split)
    off = off.tolist()
    session.add_list([data[o:o + n] for o, n in zip(off, ln.tolist())], off)   # zero-copy slices (ISS-390)
    return session.report()


# frugal: ISS-132
def split_messages(text, split: str = "auto") -> list:
    """Messages of a whole-file buffer (str -> list[str], bytes -> list[bytes]); split: auto | blank | mllp | msh."""
    data = text.encode("utf-8") if isinstance(text, str) else bytes(text)
    off, ln, _ = split_buffer(data, split)
    parts = [data[o:o + n] for o, n in zip(off.tolist(), ln.tolist())]
    return [p.decode("utf-8") for p in parts] if isinstance(text, str) else parts


# frugal: ISS-132
def read_hl7_file(path, prof: Site, *, kinds=None, split: str = "auto", patient_to_bed: bool = True,
                  adt: bool = True) -> tuple[Outputs, Report]:
    """One file -> (Outputs, Report) on a fresh Session (a new fold stream per file). source_offset = byte offset."""
    with open(os.fspath(path), "rb") as f:
        data = f.read()
    s = Session(prof, kinds=kinds, patient_to_bed=patient_to_bed, adt=adt)
    add_buffer(s, data, split=split)
    return s.take(), s.report()


# frugal: ISS-132
def convert_msg_to_json(msg, prof: Site) -> str:
    """json.dumps of the message's rows (to_row_dicts(time="ns")) and its patient_to_bed observations."""
    rec = parse_message(prof, msg)
    return json.dumps({"kind": rec.kind, "error": rec.error, "rows": rec.to_row_dicts(time="ns"),
                       "patient_to_bed": rec.patient_to_bed(time="ns")})
