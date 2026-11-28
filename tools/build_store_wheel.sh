#!/bin/sh
# The store-enabled hl7core wheel (REQ-084, DES-059; docs/HL7CORE_PY.md 3.7): the default wheel plus hl7core._store
# (hl7core.store.DuckDBStore, SQLiteStore), with libduckdb (and libsqlite3) bundled by `auditwheel repair`, so the wheel works on a
# machine with neither library on the loader path.
#
# usage: tools/build_store_wheel.sh [-j N] [OUT_DIR]          (default OUT_DIR: dist/store)
#   -j N            CMake build jobs (CMAKE_BUILD_PARALLEL_LEVEL); default: the generator's
#   env PYTHON      the interpreter that builds (default .venv/bin/python; needs scikit-build-core, nanobind, auditwheel, patchelf:
#                   `pip install auditwheel patchelf`)
#   env DUCKDB_PREFIX  where include/duckdb.h and lib/libduckdb.so are (default ~/.local, from `tools/migrate_setup.sh --store`)
# Needs libsqlite3-dev too (both engines are required here). Writes OUT_DIR/hl7core-*.whl (the repaired wheel; the unrepaired one
# goes to OUT_DIR/raw). The tag is the pyproject default (cp312-abi3 on CPython >= 3.12); the per-version wheels take the same two
# -C defines next to [tool.cibuildwheel]'s settings. Checked by the packaging test (eval/tests/python/packaging/clean_install_test.py).
# frugal: REQ-084
set -eu
cd "$(dirname "$0")/.."
root=$PWD
if [ "${1:-}" = "-j" ]; then
  [ $# -ge 2 ] || { echo "usage: $0 [-j N] [OUT_DIR]"; exit 2; }
  CMAKE_BUILD_PARALLEL_LEVEL=$2
  export CMAKE_BUILD_PARALLEL_LEVEL
  shift 2
fi
out=${1:-dist/store}
py=${PYTHON:-.venv/bin/python}
duck=${DUCKDB_PREFIX:-$HOME/.local}
if [ ! -f "$duck/lib/libduckdb.so" ] || [ ! -f "$duck/include/duckdb.h" ]; then
  echo "no DuckDB C library under $duck (tools/migrate_setup.sh --store, or set DUCKDB_PREFIX)"
  exit 2
fi
if ! "$py" -m auditwheel --version >/dev/null 2>&1; then
  echo "auditwheel is not installed for $py (pip install auditwheel patchelf)"
  exit 2
fi
mkdir -p "$out"
rm -rf "$out/raw"
mkdir -p "$out/raw"
"$py" -m pip wheel --no-build-isolation --no-deps -q -w "$out/raw" -Cbuild-dir="$root/build/store-wheel" \
  -Ccmake.define.HL7CORE_BUILD_STORE=ON \
  -Ccmake.define.HL7STORE_DUCKDB_INCLUDE_DIR="$duck/include" \
  -Ccmake.define.HL7STORE_DUCKDB_LIBRARY="$duck/lib/libduckdb.so" \
  bindings/python
raw=$(ls "$out"/raw/hl7core-*.whl)
# both engines, or no store wheel: hl7store leaves out an engine whose library it does not find (the _store module then does not
# link that library)
"$py" -c "import sys, zipfile; z = zipfile.ZipFile(sys.argv[1]); s = [x for x in z.namelist() if x.startswith('hl7core/_store.')]; b = z.read(s[0]) if s else b''; sys.exit(0 if b'libduckdb.so' in b and b'libsqlite3.so' in b else 'no hl7core/_store with both engines in ' + sys.argv[1])" "$raw"
# auditwheel finds libduckdb through the loader path (the installed _store has no RUNPATH); it copies it (and libsqlite3) into
# hl7core.libs/ under hashed names and points _store's RUNPATH there
LD_LIBRARY_PATH="$duck/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" "$py" -m auditwheel repair -w "$out" "$raw"
ls -l "$out"/hl7core-*.whl
