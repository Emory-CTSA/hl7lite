#!/usr/bin/env python3
"""Clean-install test (REQ-069, ISS-094). Terse output; exit 0 on pass.

Steps: cmake install into a temp prefix -> C consumer via find_package(hl7core)
-> wheel + sdist (HL7CORE_PKG_OFFLINE=1: no index, host numpy via .pth) -> fresh venv: install wheel, import, use, ABI check,
`import hl7core.store` fails with the install hint (no store code in the plain wheel)
-> hl7core-store (REQ-084, ISS-561: tools/build_store_wheel.sh, its own wheel with libduckdb and libsqlite3 bundled, and its sdist;
skipped with the reason when DuckDB, SQLite headers or auditwheel are missing): fresh venv, `pip install hl7core[store]` offline
from the two local wheels, no LD_LIBRARY_PATH, DuckDB + SQLite round trip on the bundled libraries, a faked C ABI mismatch fails
the import -> both sdists rebuild to wheels.
"""
import argparse, os, re, shutil, subprocess, sys, tempfile, zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(ROOT / "tools"))
import stage_sdist  # noqa: E402  (tools/stage_sdist.py: the sdist trees of hl7core and hl7core-store; ISS-561)
step_no = 0


def run(cmd, **kw):
    r = subprocess.run([str(c) for c in cmd], capture_output=True, text=True, **kw)
    if r.returncode:
        sys.exit(f"FAIL: {' '.join(map(str, cmd))[:120]}\n" + "\n".join((r.stdout + r.stderr).splitlines()[-25:]))
    return r.stdout


def step(msg):
    global step_no
    step_no += 1
    print(f"[{step_no}] {msg}", flush=True)


def stage_sdist_tree(dst: Path):
    """hl7core's self-contained source tree (tools/stage_sdist.py core; ISS-561: no tools/store, the store is hl7core-store's)."""
    stage_sdist.stage_core(dst)


def abi_version() -> int:
    """HL7C_ABI_VERSION from the header (the shared library's SOVERSION)."""
    m = re.search(r"^#define HL7C_ABI_VERSION (\d+)", (ROOT / "cabi/include/hl7core/cabi/hl7core_c.h").read_text(), re.M)
    return int(m.group(1))


# frugal: verifies ISS-312
def check_shared_consumer(prefix: Path, exe: Path):
    """The installed libhl7core-c.so.<ABI> exists, the shared consumer links it (DT_NEEDED) and runs."""
    soname = f"libhl7core-c.so.{abi_version()}"
    if not any(prefix.glob(f"lib*/{soname}")):
        sys.exit(f"FAIL: {soname} not installed")
    if shutil.which("readelf"):
        needed = run(["readelf", "-d", exe])
        if f"[{soname}]" not in needed:
            sys.exit(f"FAIL: consumer_shared does not link {soname}")
    print("    shared: " + run([exe]).strip())


# frugal: verifies ISS-384
def check_plain_include(prefix: Path, src: Path, obj: Path):
    """The installed public header compiles with only -I<prefix>/include (hl7core_c.h includes "hl7core/generated/records/hl7core_schema.h";
    a find_package consumer also gets include/hl7core from the target, which hid a flat include)."""
    cc = os.environ.get("CC") or shutil.which("cc") or shutil.which("gcc") or shutil.which("clang")
    if not cc:
        sys.exit("FAIL: no C compiler for the plain -I consumer")
    run([cc, "-std=c11", "-Wall", "-Werror", f"-I{prefix / 'include'}", "-c", src, "-o", obj])


def wheel_metadata(wheel: Path):
    """The wheel's METADATA as an email.message.Message (Version, Requires-Dist, ...)."""
    from email.parser import Parser
    z = zipfile.ZipFile(wheel)
    name = next(n for n in z.namelist() if n.endswith(".dist-info/METADATA"))
    return Parser().parsestr(z.read(name).decode())


# frugal: verifies ISS-313
def check_wheel_contents(wheel: Path):
    """The wheel ships neither hl7core_bench nor hl7core_testing (nor the _bench / _testing extensions; ISS-347: both packages live
    under eval/, canonical is in hl7core_testing)."""
    names = zipfile.ZipFile(wheel).namelist()
    bad = [n for n in names if n.startswith(("hl7core_bench/", "hl7core_testing/", "hl7core/bench/", "hl7core/testing/", "hl7core/canonical.",
                                              "hl7core/_bench.", "hl7core/_testing."))]
    if bad:
        sys.exit(f"FAIL: wheel ships {bad[:3]}")
    # frugal: verifies ISS-561  no store code in the plain wheel (hl7core.store only re-exports hl7core_store), and the extra pins it
    store = [n for n in names if n.startswith(("hl7core/_store.", "hl7core.libs/", "hl7core_store"))]
    if store:
        sys.exit(f"FAIL: the plain wheel ships store code {store[:3]}")
    meta = wheel_metadata(wheel)
    pin = f"hl7core-store=={meta['Version']}"
    if not any(r.replace(" ", "").startswith(pin + ";") and "extra==\"store\"" in r.replace(" ", "").replace("'", '"')
               for r in meta.get_all("Requires-Dist") or []):
        sys.exit(f"FAIL: the store extra does not require {pin}: {meta.get_all('Requires-Dist')}")
    if not any(n.startswith("hl7core/_core.") for n in names):
        sys.exit("FAIL: wheel has no hl7core/_core extension")
    check_abi3(wheel, names)


def abi3_expected() -> bool:
    """The wheel is abi3 (cp312-abi3, hl7core/_core.abi3.so) on CPython >= 3.12 (ISS-390)."""
    return sys.implementation.name == "cpython" and sys.version_info >= (3, 12)


# frugal: verifies ISS-390
def check_abi3(wheel: Path, names):
    """abi3: the cp312-abi3 tag, and the wheel holds only hl7core/ (with _core.abi3.so) and its dist-info."""
    if not abi3_expected():
        return
    if "-cp312-abi3-" not in wheel.name:
        sys.exit(f"FAIL: wheel tag is not cp312-abi3: {wheel.name}")
    other = [n for n in names if not n.startswith("hl7core/") and ".dist-info/" not in n]
    if other or "hl7core/_core.abi3.so" not in names:
        sys.exit(f"FAIL: abi3 wheel content: {other[:3] or 'no hl7core/_core.abi3.so'}")
    print(f"    {wheel.name}")


def per_version_settings():
    """The -C config settings of the per-version wheel run: [tool.cibuildwheel].config-settings of pyproject.toml (ISS-486)."""
    import tomllib
    cfg = tomllib.loads((ROOT / "bindings/python/pyproject.toml").read_text())
    return [f"-C{k}={v}" for k, v in cfg["tool"]["cibuildwheel"]["config-settings"].items()]


# frugal: verifies ISS-486
def check_per_version(work: Path):
    """The release's per-version config builds cpXY-cpXY (hl7core/_core.cpython-XY*.so, no abi3), next to the abi3 wheel."""
    if not abi3_expected():
        return
    out = work / "wheels_pv"
    run([sys.executable, "-m", "pip", "wheel", "--no-build-isolation", "--no-deps", "-q", "-w", out,
         f"-Cbuild-dir={work / 'wp'}", *per_version_settings(), ROOT / "bindings/python"])
    wheel = next(out.glob("hl7core-*.whl"))
    tag = f"cp3{sys.version_info[1]}-cp3{sys.version_info[1]}"
    names = zipfile.ZipFile(wheel).namelist()
    if f"-{tag}-" not in wheel.name or any("abi3" in n for n in names) or not any(n.startswith("hl7core/_core.cpython-") for n in names):
        sys.exit(f"FAIL: per-version wheel: {wheel.name}")
    print(f"    {wheel.name}")


def extra_pythons():
    """Interpreters for the second-interpreter import: env HL7CORE_PKG_EXTRA_PYTHONS (os.pathsep-separated), else python3.N on
    PATH (N >= 12, not the current version)."""
    env = os.environ.get("HL7CORE_PKG_EXTRA_PYTHONS")
    if env:
        return [p for p in env.split(os.pathsep) if p]
    found = (shutil.which(f"python3.{n}") for n in range(12, 30) if n != sys.version_info[1])
    return [p for p in found if p][:1]


# frugal: verifies ISS-390
def check_second_interpreter(wheel: Path, work: Path):
    """The abi3 _core loads in another CPython >= 3.12 straight from the unpacked wheel (no package import: hl7core/__init__ needs
    numpy) and its C calls work."""
    if not abi3_expected():
        return
    pys = extra_pythons()
    if not pys:
        print("    SKIP second interpreter: none found (set HL7CORE_PKG_EXTRA_PYTHONS)")
        return
    unpacked = work / "unpacked"
    zipfile.ZipFile(wheel).extractall(unpacked)
    so = unpacked / "hl7core/_core.abi3.so"
    code = ("import importlib.util as u, sys; s = u.spec_from_file_location('hl7core._core', sys.argv[1]); m = u.module_from_spec(s); "
            "s.loader.exec_module(m); assert m.abi_version() == m.ABI_VERSION; assert len(m.record_names()) > 0; "
            "print(sys.version.split()[0], 'abi', m.abi_version())")
    for py in pys:
        print("    second interpreter: " + run([py, "-I", "-c", code, so], cwd=work).strip())


def duckdb_prefix() -> Path:
    """include/duckdb.h and lib/libduckdb.so: env DUCKDB_PREFIX, default ~/.local (tools/migrate_setup.sh --store)"""
    return Path(os.environ.get("DUCKDB_PREFIX") or Path.home() / ".local")


def store_unavailable():
    """Why no store wheel can be built here (None: it can): the DuckDB C library, the SQLite headers, auditwheel + patchelf."""
    duck = duckdb_prefix()
    if not ((duck / "lib/libduckdb.so").is_file() and (duck / "include/duckdb.h").is_file()):
        return f"no DuckDB C library under {duck} (tools/migrate_setup.sh --store)"
    if not Path("/usr/include/sqlite3.h").is_file():
        return "no sqlite3.h (apt libsqlite3-dev)"
    if subprocess.run([sys.executable, "-m", "auditwheel", "--version"], capture_output=True).returncode:
        return "auditwheel not installed (pip install auditwheel patchelf)"
    return None


def has_store_engines(wheel: Path) -> bool:
    """The wheel's hl7core_store/_store links both engines' libraries (hl7store leaves out an engine whose library it does not
    find)."""
    z = zipfile.ZipFile(wheel)
    so = [n for n in z.namelist() if n.startswith("hl7core_store/_store.")]
    blob = z.read(so[0]) if so else b""
    return b"libduckdb" in blob and b"libsqlite3" in blob


def host_numpy_pth(venv: Path):
    """Offline: the host interpreter's numpy (and its site-packages) on the venv's path, through a .pth file."""
    import numpy
    site = next((venv / "lib").glob("python*/site-packages"))
    (site / "host_numpy.pth").write_text(str(Path(numpy.__file__).parent.parent) + "\n")


def fresh_venv(venv: Path, wheel: Path, offline: bool) -> Path:
    """A new venv with `wheel` installed (offline: no deps, host numpy via .pth); -> its python"""
    run([sys.executable, "-m", "venv", venv])
    vpy = venv / "bin/python"
    if offline:
        run([vpy, "-m", "pip", "install", "-q", "--disable-pip-version-check", "--no-deps", wheel])
        host_numpy_pth(venv)
    else:
        run([vpy, "-m", "pip", "install", "-q", "--disable-pip-version-check", wheel])
    return vpy


# frugal: verifies ISS-561
def check_no_store(vpy: Path, work: Path):
    """The plain wheel: `import hl7core.store` raises ImportError naming `pip install hl7core[store]`."""
    code = ("import sys\ntry:\n    import hl7core.store\nexcept ImportError as e:\n    assert 'pip install hl7core[store]' in str(e), e\n"
            "    print('no store: ImportError:', str(e)[:60])\nelse:\n    sys.exit('import hl7core.store did not fail')")
    print("    " + run([vpy, "-I", "-c", code], cwd=work).strip())


def store_venv(venv: Path, links: Path) -> Path:
    """A new venv with `pip install hl7core[store]` from the wheels in `links` only (no index; numpy from the host via .pth, which
    pip counts as installed); -> its python"""
    run([sys.executable, "-m", "venv", venv])
    host_numpy_pth(venv)
    vpy = venv / "bin/python"
    run([vpy, "-m", "pip", "install", "-q", "--disable-pip-version-check", "--no-index", "--find-links", links, "hl7core[store]"])
    return vpy


# the store package's C ABI check in an installed venv: a _core that reports another ABI fails `import hl7core.store` with both numbers
ABI_MISMATCH = """import sys
import hl7core._core as c
real = c.abi_version()
c.abi_version = lambda: real + 1
try:
    import hl7core.store
except ImportError as e:
    assert f"C ABI {real}" in str(e) and f"C ABI {real + 1}" in str(e), e
    print("abi mismatch detected:", real, "vs", real + 1)
else:
    sys.exit("a faked C ABI mismatch was not detected")
"""

# both distributions installed at one version, hl7core.store re-exports hl7core_store
VERSIONS = """from importlib.metadata import version, requires
import hl7core, hl7core.store, hl7core_store
v, vs = version("hl7core"), version("hl7core-store")
assert v == vs and f"hl7core=={v}" in [r.replace(" ", "") for r in requires("hl7core-store")], (v, vs, requires("hl7core-store"))
assert hl7core.store.DuckDBStore is hl7core_store.DuckDBStore and hl7core_store.ABI_VERSION == hl7core.ABI_VERSION
print("hl7core", v, "+ hl7core-store", vs, "abi", hl7core_store.ABI_VERSION)
"""


# frugal: verifies REQ-084
# frugal: verifies ISS-561
def check_store_dist(work: Path, plain_wheel: Path):
    """hl7core-store (tools/build_store_wheel.sh): a repaired wheel (manylinux tag, hl7core_store.libs/libduckdb-*.so, _store with
    both engines, Requires-Dist hl7core==<same version>) and an sdist. A fresh venv gets `pip install hl7core[store]` offline from
    the plain hl7core wheel and the store wheel, then runs with no LD_LIBRARY_PATH: versions and re-export, a DuckDB and a SQLite
    round trip on the bundled libraries (store_round_trip.py), and a faked C ABI mismatch. -> the store sdist (None: skipped)."""
    why = store_unavailable()
    if why:
        print(f"    SKIP hl7core-store: {why}")
        return None
    out = work / "store_dist"
    run(["sh", ROOT / "tools/build_store_wheel.sh", out], env={**os.environ, "PYTHON": sys.executable,
                                                               "DUCKDB_PREFIX": str(duckdb_prefix())})
    wheel = next(out.glob("hl7core_store-*.whl"))
    sdist = next(out.glob("hl7core_store-*.tar.gz"))
    names = zipfile.ZipFile(wheel).namelist()
    if ("manylinux" not in wheel.name or not any(n.startswith("hl7core_store.libs/libduckdb") for n in names)
            or not has_store_engines(wheel) or any(n.startswith("hl7core/") for n in names)):
        sys.exit(f"FAIL: store wheel: {wheel.name} (no manylinux tag, bundled libduckdb or _store with both engines; or hl7core/ files)")
    if abi3_expected() and "-cp312-abi3-" not in wheel.name:
        sys.exit(f"FAIL: store wheel tag is not cp312-abi3: {wheel.name}")
    meta, core_meta = wheel_metadata(wheel), wheel_metadata(plain_wheel)
    if meta["Version"] != core_meta["Version"] or f"hl7core=={core_meta['Version']}" not in [
            r.replace(" ", "") for r in meta.get_all("Requires-Dist") or []]:
        sys.exit(f"FAIL: hl7core-store {meta['Version']} does not pin hl7core=={core_meta['Version']}: {meta.get_all('Requires-Dist')}")
    print(f"    {wheel.name} ({wheel.stat().st_size / 1e6:.1f} MB); plain {plain_wheel.name} "
          f"({plain_wheel.stat().st_size / 1e6:.1f} MB)")
    links = work / "links"
    links.mkdir()
    shutil.copy(wheel, links)
    shutil.copy(plain_wheel, links)
    vpy = store_venv(work / "venv_store", links)
    env = {k: v for k, v in os.environ.items() if k not in ("LD_LIBRARY_PATH", "LD_PRELOAD", "PYTHONPATH")}
    print("    " + run([vpy, "-I", "-c", VERSIONS], cwd=work, env=env).strip())
    rt = work / "store_rt"
    rt.mkdir()
    print("    " + run([vpy, "-I", ROOT / "eval/tests/python/packaging/store_round_trip.py", ROOT / "profiles/sites/emory.profile.json",
                        rt], cwd=work, env=env).strip())
    print("    " + run([vpy, "-I", "-c", ABI_MISMATCH], cwd=work, env=env).strip())
    return sdist


# frugal: verifies ISS-561
def check_store_sdist(sdist: Path, work: Path):
    """The hl7core-store sdist (tools/stage_sdist.py store) builds a wheel: hl7core_store/_store with both engines."""
    duck = duckdb_prefix()
    run([sys.executable, "-m", "pip", "wheel", "--no-build-isolation", "--no-deps", "-q", "-w", work / "w3",
         f"-Cbuild-dir={work / 'ssb'}", f"-Ccmake.define.HL7STORE_DUCKDB_INCLUDE_DIR={duck / 'include'}",
         f"-Ccmake.define.HL7STORE_DUCKDB_LIBRARY={duck / 'lib/libduckdb.so'}", sdist])
    if not has_store_engines(next((work / "w3").glob("hl7core_store-*.whl"))):
        sys.exit("FAIL: the hl7core-store sdist's wheel has no hl7core_store/_store with both engines")
    print(f"    {sdist.name}: wheel ok")


def requested(argv=None) -> bool:
    """True when this run was asked for: HL7CORE_PKG_RUN=1, run by hand, or the parent ctest names `packaging` on its command
    line. `argv` (the parent's argv as bytes) is for tests; default: read /proc/<ppid>/cmdline."""
    if os.environ.get("HL7CORE_PKG_RUN") == "1":
        return True
    if argv is None:
        try:
            argv = Path(f"/proc/{os.getppid()}/cmdline").read_bytes().split(b"\0")
        except OSError:
            return True      # no /proc: cannot tell, so run
    if b"ctest" not in Path(argv[0].decode(errors="replace")).name.encode():
        return True          # not started by ctest
    return any(b"packaging" in a for a in argv[1:])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--keep", action="store_true")
    a = ap.parse_args()
    if not requested():
        print("skipped: packaging test runs only when selected (ctest -L packaging, -R packaging_clean_install, or HL7CORE_PKG_RUN=1)")
        sys.exit(77)
    work = Path(tempfile.mkdtemp(prefix="hl7core-pkg-", dir=os.environ.get("TMPDIR")))
    try:
        build, prefix, cons = work / "build", work / "prefix", work / "consumer"
        step("cmake configure+build+install (Release, no tests)")
        run(["cmake", "-S", ROOT, "-B", build, "-DCMAKE_BUILD_TYPE=Release", "-DHL7CORE_BUILD_TESTS=OFF",
             "-DHL7CORE_BUILD_SCHEMAGEN=OFF", "-DHL7CORE_BUILD_PYTHON=OFF"])
        run(["cmake", "--build", build, "-j"])
        run(["cmake", "--install", build, "--prefix", prefix])
        for f in ("lib/cmake/hl7core/hl7core-config.cmake", "lib/cmake/hl7core/hl7core-config-version.cmake",
                  "lib/cmake/hl7core/hl7core-targets.cmake", "include/hl7core/cabi/hl7core_c.h",
                  "include/hl7core/generated/records/hl7core_schema.h"):
            if not (prefix / f).is_file():
                sys.exit(f"FAIL: missing {f}")
        for p in (prefix / "lib/cmake/hl7core").glob("*.cmake"):
            if str(ROOT) in p.read_text():
                sys.exit(f"FAIL: {p.name} references the source tree")

        step("C consumer via find_package(hl7core)")
        shutil.copytree(ROOT / "eval/tests/python/packaging", cons, ignore=shutil.ignore_patterns("*.py"))
        run(["cmake", "-S", cons, "-B", cons / "b", f"-DCMAKE_PREFIX_PATH={prefix}"])
        run(["cmake", "--build", cons / "b"])
        print("    " + run([cons / "b/consumer"]).strip())
        check_shared_consumer(prefix, cons / "b/consumer_shared")
        check_plain_include(prefix, cons / "consumer.c", cons / "plain_include.o")

        step("wheel + sdist")
        wheels, sd = work / "wheels", work / "sdist"
        run([sys.executable, "-m", "pip", "wheel", "--no-build-isolation", "--no-deps", "-q", "-w", wheels,
             f"-Cbuild-dir={work / 'wb'}", ROOT / "bindings/python"])
        wheel = next(wheels.glob("hl7core-*.whl"))
        check_wheel_contents(wheel)
        check_per_version(work)
        r = run([sys.executable, ROOT / "tools/stage_sdist.py", "--sdist", "core", sd], cwd=work)   # ISS-561: one staging
        sdist = Path(r.strip().splitlines()[-1])

        step("fresh venv: install wheel, import, use")
        # No index (HL7CORE_PKG_OFFLINE=1): install the wheel without deps; numpy comes from the host interpreter via a .pth file.
        offline = os.environ.get("HL7CORE_PKG_OFFLINE") == "1"
        vpy = fresh_venv(work / "venv", wheel, offline)
        out = run([vpy, "-c",
                   "import hl7core, json; "
                   "assert hl7core.ABI_VERSION>=2; json.loads(hl7core.schema_json());"
                   "print('hl7core', hl7core.__version__, 'abi', hl7core.ABI_VERSION, 'records', len(hl7core.record_names()))"],
                  cwd=work)
        print("    " + out.strip())
        check_no_store(vpy, work)
        check_second_interpreter(wheel, work)

        step("hl7core-store (bundled libduckdb): pip install hl7core[store] offline, no loader path, round trips, ABI check")
        store_sdist = check_store_dist(work, wheel)

        step("sdists rebuild to wheels (hl7core, hl7core-store)")
        run([sys.executable, "-m", "pip", "wheel", "--no-build-isolation", "--no-deps", "-q", "-w", work / "w2",
             f"-Cbuild-dir={work / 'sb'}", sdist])
        print(f"    {sdist.name}: wheel ok")
        if store_sdist:
            check_store_sdist(store_sdist, work)
        print("PASS")
    finally:
        if a.keep:
            print("kept", work)
        else:
            shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    main()
