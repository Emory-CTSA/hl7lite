"""Parquet writers for tests (pyarrow; ISS-132). Typed layout of the hl7core batches: timestamp[ns, UTC] for timestamps,
nullable columns as arrow nulls, list<float32> samples, extras as list<struct>. Not the hl7lite parquet layouts (those
belong to the test-only compat layer, eval/tests/python/hl7core_py/compat.py, B6)."""
from __future__ import annotations

import os
import re

from hl7core.session import Outputs, Records


# frugal: ISS-132
def write_batch_parquet(batch: Records, path) -> str:
    import pyarrow.parquet as pq
    path = os.fspath(path)
    pq.write_table(batch.to_arrow(), path)
    return path


def _safe(name: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]", "_", name) or "_"


# frugal: ISS-132
def write_outputs_parquet(outputs: Outputs, out_dir, stem: str = "hl7", *, empty: bool = False) -> dict[str, str]:
    """One file per output: <stem>.bed.<kind>.parquet, <stem>.adt_events.parquet, <stem>.patient_to_bed.parquet,
    <stem>.message_unrouted.parquet, <stem>.message_error.parquet (ISS-146). Empty batches are skipped unless `empty`.
    Returns {output name: path}."""
    out_dir = os.fspath(out_dir)
    os.makedirs(out_dir, exist_ok=True)
    items = [(f"bed.{k}", b) for k, b in outputs.bed.items()]
    items += [("adt_events", outputs.adt_events), ("patient_to_bed", outputs.patient_to_bed)]
    items += [(n, b) for n, b in (("message_unrouted", outputs.message_unrouted), ("message_error", outputs.message_error))
              if b is not None]  # frugal: ISS-146
    written = {}
    for name, b in items:
        if b.rows == 0 and not empty:
            continue
        written[name] = write_batch_parquet(b, os.path.join(out_dir, f"{_safe(stem)}.{_safe(name)}.parquet"))
    return written


def read_parquet(path):
    """-> pyarrow.Table"""
    import pyarrow.parquet as pq
    return pq.read_table(os.fspath(path))
