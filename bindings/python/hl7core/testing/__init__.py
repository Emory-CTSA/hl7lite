"""Test-support helpers for the hl7core binding (docs/HL7CORE_PY.md section 1 non-goals, section 4): HL7 file reading and
splitting, convert_msg_to_json, parquet writers and the reference patient-to-bed join. Not part of the public API; they
exist for tests, the differential harness and benches only.
"""
from .files import convert_msg_to_json, read_hl7_file, split_messages
from .join import PATIENT_COLUMNS, assign_patients
from .parquet import read_parquet, write_batch_parquet, write_outputs_parquet

__all__ = ["convert_msg_to_json", "read_hl7_file", "split_messages", "PATIENT_COLUMNS", "assign_patients", "read_parquet",
           "write_batch_parquet", "write_outputs_parquet"]
