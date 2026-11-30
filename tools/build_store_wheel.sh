#!/bin/sh
# The hl7core-store distribution (ISS-561, REQ-084, DES-059; docs/HL7CORE_PY.md 3.7): module hl7core_store (hl7core.store re-exports
# it), with libduckdb and libsqlite3 bundled by `auditwheel repair`, so the wheel works on a machine with neither library on the loader
# path. It pins hl7core to the same version; `pip install hl7core[store]` pulls it in.
#
# usage: tools/build_store_wheel.sh [-j N] [--core] [OUT_DIR]          (default OUT_DIR: dist/store)
#   -j N            CMake build jobs (CMAKE_BUILD_PARALLEL_LEVEL); default: the generator's
#   --core          also the plain hl7core wheel and sdist, so OUT_DIR serves `pip install --no-index --find-links OUT_DIR hl7core[store]`
#   env PYTHON      the interpreter that builds (default .venv/bin/python; needs scikit-build-core >= 0.11, nanobind, auditwheel,
#                   patchelf: `pip install auditwheel patchelf`)
#   env DUCKDB_PREFIX  where include/duckdb.h and lib/libduckdb.so are (default ~/.local, from `tools/migrate_setup.sh --store`)
# Needs libsqlite3-dev too (both engines are required here). Writes OUT_DIR/hl7core_store-*.whl (the repaired wheel; the unrepaired
# one goes to OUT_DIR/raw) and OUT_DIR/hl7core_store-*.tar.gz (the sdist, staged by tools/stage_sdist.py: it carries tools/store,
# store.cpp and the few hl7core headers the store uses). Local builds only (manylinux_2_39 on the dev host; release containers: ISS-559).
# Tags (ISS-486): this script builds the pyproject default, cp312-abi3 on CPython >= 3.12; the release's per-version wheels
# (cp312, cp313, cp314, and cp314t, free-threaded, which has no abi3: ISS-547) take [tool.cibuildwheel]'s config-settings of
# bindings/python-store/pyproject.toml, each repaired the same way. Checked by the packaging test
# (eval/tests/python/packaging/clean_install_test.py).
# frugal: REQ-084
# frugal: ISS-561
set -eu
cd "$(dirname "$0")/.."
root=$PWD
core=0
while [ $# -gt 0 ]; do
  case $1 in
    -j) [ $# -ge 2 ] || { echo "usage: $0 [-j N] [--core] [OUT_DIR]"; exit 2; }
        CMAKE_BUILD_PARALLEL_LEVEL=$2; export CMAKE_BUILD_PARALLEL_LEVEL; shift 2 ;;
    --core) core=1; shift ;;
    -*) echo "usage: $0 [-j N] [--core] [OUT_DIR]"; exit 2 ;;
    *) break ;;
  esac
done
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
rm -f "$out"/hl7core_store-*.whl "$out"/hl7core_store-*.tar.gz
"$py" -m pip wheel --no-build-isolation --no-deps -q -w "$out/raw" -Cbuild-dir="$root/build/store-dist" \
  -Ccmake.define.HL7STORE_DUCKDB_INCLUDE_DIR="$duck/include" \
  -Ccmake.define.HL7STORE_DUCKDB_LIBRARY="$duck/lib/libduckdb.so" \
  bindings/python-store
raw=$(ls "$out"/raw/hl7core_store-*.whl)
# both engines, or no store wheel: hl7store leaves out an engine whose library it does not find (the _store module then does not
# link that library); and no hl7core library code (the boundary is the hl7c_adt_store table)
"$py" -c "import sys, zipfile; z = zipfile.ZipFile(sys.argv[1]); s = [x for x in z.namelist() if x.startswith('hl7core_store/_store.')]; b = z.read(s[0]) if s else b''; sys.exit(0 if b'libduckdb.so' in b and b'libsqlite3.so' in b else 'no hl7core_store/_store with both engines in ' + sys.argv[1])" "$raw"
# auditwheel finds libduckdb through the loader path (the installed _store has no RUNPATH); it copies it (and libsqlite3) into
# hl7core_store.libs/ under hashed names and points _store's RUNPATH there
LD_LIBRARY_PATH="$duck/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" "$py" -m auditwheel repair -w "$out" "$raw"
"$py" tools/stage_sdist.py --sdist store "$out" >/dev/null
if [ "$core" = 1 ]; then
  rm -f "$out"/hl7core-*.whl "$out"/hl7core-*.tar.gz
  "$py" -m pip wheel --no-build-isolation --no-deps -q -w "$out" -Cbuild-dir="$root/build/core-wheel" bindings/python
  "$py" tools/stage_sdist.py --sdist core "$out" >/dev/null
fi
ls -l "$out"/hl7core*.whl "$out"/hl7core*.tar.gz
