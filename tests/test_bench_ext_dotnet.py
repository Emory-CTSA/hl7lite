""".NET bench runner (bench/runners/dotnet; ISS-319): NHapi, HL7-V2 (Efferent), HL7-dotnetcore, tokenize + extract.
Thin: bodies are tests/bench_support.py `new_contestant_tests`.
frugal: verifies ISS-314, verifies ISS-320
"""
from tests import bench_support as S
from tests.bench_support import canon, forms_dir  # noqa: F401  fixtures

globals().update(S.new_contestant_tests(S.NEW_DOTNET))
