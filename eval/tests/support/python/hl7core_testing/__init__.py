"""Test-support helpers for the hl7core binding (docs/HL7CORE_PY.md section 1 non-goals, section 4): HL7 file reading and
splitting, convert_msg_to_json, parquet writers, the reference patient-to-bed join and the canonical text writer. Not part
of hl7core or the wheel (ISS-347); they exist for tests, the differential harness and benches only.
"""
from .canonical import canonical_text, fnv1a64
from .files import add_buffer, convert_msg_to_json, read_hl7_file, split_buffer, split_messages
from .join import PATIENT_COLUMNS, assign_patients
from .parquet import read_parquet, write_batch_parquet, write_outputs_parquet

# frugal: ISS-182 - seeded synthetic batches live in the test-only extension hl7core._testing (built with the
# C++ tests, never installed); None when this install lacks it.
try:
    from hl7core._testing import fixture_batch
except ImportError:
    fixture_batch = None

__all__ = ["canonical_text", "fnv1a64", "add_buffer", "convert_msg_to_json", "read_hl7_file", "split_buffer", "split_messages", "PATIENT_COLUMNS", "assign_patients", "read_parquet",
           "write_batch_parquet", "write_outputs_parquet", "fixture_batch"]
