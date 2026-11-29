"""Equal-work `records` task of the native runners (ISS-168): the manifest side. The per-runner checks (C++ hl7core, Go esequiel378, Rust
hl7-parser, Java HAPI reproduce the python-hl7 reference checksum on the fixtures and eval/benches/corpus heads; a smoke `--task records` row)
live in eval/benches/tests/test_bench_{runner_hl7core,ext_go,ext_rust,ext_java}.py with their bodies in eval/benches/tests/bench_support.py.
frugal: verifies ISS-168
"""
import json

from bench_support import BENCH, run_bench


def test_manifest_declares_records_for_every_runner():
    """frugal: verifies ISS-168  manifest tasks."""
    man = {r["name"]: r for r in json.loads((BENCH / "runners" / "manifest.json").read_text())["runners"]}
    for n in ("hl7core", "go-esequiel378-hl7", "rust-hl7-parser", "java-hapi-hl7v2"):
        assert "records" in man[n]["tasks"], n
    assert "full" in man["hl7core"]["tasks"] and "full" in man["hl7core"]["task_notes"]  # the non-comparable columnar task stays
    assert run_bench.SEMANTICS["records"] == "records/1"


def test_manifest_commands_separate_the_program_from_its_flags():
    """A runner command whose program path runs into its first flag (`split_baseline--task`, a5dfb3b..2026-11-29) reports every
    row as missing_runner; each `cmd` and `build` token holding `--` must start with it."""
    for r in json.loads((BENCH / "runners" / "manifest.json").read_text())["runners"]:
        for key in ("cmd", "build"):
            for tok in str(r.get(key, "")).split():
                assert "--" not in tok or tok.startswith("-"), (r["name"], key, tok)
