#!/usr/bin/env python3
"""Clean-install test (REQ-069, ISS-094). Terse output; exit 0 on pass.

Steps: cmake install into a temp prefix -> C consumer via find_package(hl7core)
-> wheel + sdist (HL7CORE_PKG_OFFLINE=1: no index, host numpy via .pth) -> fresh venv: install wheel, import, use, ABI check
-> store wheel (REQ-084: tools/build_store_wheel.sh, libduckdb bundled; skipped with the reason when DuckDB, SQLite headers or
auditwheel are missing): fresh venv, no LD_LIBRARY_PATH, DuckDB + SQLite round trip -> sdist -> wheel rebuild (and a store-enabled one).
"""
import argparse, os, re, shutil, subprocess, sys, tempfile, zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[4]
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
    """Self-contained source tree (the wheel project's cmake.source-dir is the repo root). tools/store: the ADT store adapters of a
    store-enabled build (REQ-084; their tests, eval/tests/store, are built only with HL7CORE_BUILD_TESTS, never in a wheel)."""
    for d in ("core", "cabi", "eval/benches/c", "cmake", "tools/store"):
        top = ROOT / d

        def skip(path, names, top=top):
            # Only the top-level tests/bench/tools of each copied root go; the _bench extension's scan_c.h header
            # (eval/benches/c/include/hl7core/eval/benches/c) stays. __pycache__ anywhere.
            drop = {"__pycache__"} | ({"tests", "bench", "tools"} if Path(path) == top else set())
            return [n for n in names if n in drop]

        shutil.copytree(top, dst / d, ignore=skip)
    shutil.copy(ROOT / "CMakeLists.txt", dst)
    py = ROOT / "bindings/python"
    for n in ("src", "hl7core"):
        shutil.copytree(py / n, dst / n, ignore=shutil.ignore_patterns("__pycache__"))
    pp = (py / "pyproject.toml").read_text().replace('cmake.source-dir = "../.."', 'cmake.source-dir = "."')
    (dst / "pyproject.toml").write_text(pp)
    (dst / "bindings/python").mkdir(parents=True)
    shutil.copytree(py / "src", dst / "bindings/python/src")
    (dst / "bindings/python/CMakeLists.txt").write_text((py / "CMakeLists.txt").read_text())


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


# frugal: verifies ISS-313
def check_wheel_contents(wheel: Path):
    """The wheel ships neither hl7core_bench nor hl7core_testing (nor the _bench / _testing extensions; ISS-347: both packages live
    under eval/, canonical is in hl7core_testing)."""
    names = zipfile.ZipFile(wheel).namelist()
    bad = [n for n in names if n.startswith(("hl7core_bench/", "hl7core_testing/", "hl7core/bench/", "hl7core/testing/", "hl7core/canonical.",
                                              "hl7core/_bench.", "hl7core/_testing."))]
    if bad:
        sys.exit(f"FAIL: wheel ships {bad[:3]}")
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
    """The wheel's hl7core/_store links both engines' libraries (hl7store leaves out an engine whose library it does not find)."""
    z = zipfile.ZipFile(wheel)
    so = [n for n in z.namelist() if n.startswith("hl7core/_store.")]
    blob = z.read(so[0]) if so else b""
    return b"libduckdb" in blob and b"libsqlite3" in blob


def fresh_venv(venv: Path, wheel: Path, offline: bool) -> Path:
    """A new venv with `wheel` installed (offline: no deps, host numpy via .pth); -> its python"""
    run([sys.executable, "-m", "venv", venv])
    vpy = venv / "bin/python"
    if offline:
        run([vpy, "-m", "pip", "install", "-q", "--disable-pip-version-check", "--no-deps", wheel])
        import numpy
        site = next((venv / "lib").glob("python*/site-packages"))
        (site / "host_numpy.pth").write_text(str(Path(numpy.__file__).parent.parent) + "\n")
    else:
        run([vpy, "-m", "pip", "install", "-q", "--disable-pip-version-check", wheel])
    return vpy


# frugal: verifies REQ-084
def check_store_wheel(work: Path, offline: bool):
    """The store wheel (tools/build_store_wheel.sh): repaired (manylinux tag, hl7core.libs/libduckdb-*.so), installed in a fresh venv
    and run with no LD_LIBRARY_PATH: a DuckDB and a SQLite round trip on the bundled libraries (store_round_trip.py)."""
    why = store_unavailable()
    if why:
        print(f"    SKIP store wheel: {why}")
        return
    out = work / "store_wheels"
    run(["sh", ROOT / "tools/build_store_wheel.sh", out], env={**os.environ, "PYTHON": sys.executable,
                                                               "DUCKDB_PREFIX": str(duckdb_prefix())})
    wheel = next(out.glob("hl7core-*.whl"))
    names = zipfile.ZipFile(wheel).namelist()
    if "manylinux" not in wheel.name or not any(n.startswith("hl7core.libs/libduckdb") for n in names) or not has_store_engines(wheel):
        sys.exit(f"FAIL: store wheel: {wheel.name} (no manylinux tag, bundled libduckdb or _store with both engines)")
    print(f"    {wheel.name} ({wheel.stat().st_size / 1e6:.1f} MB)")
    vpy = fresh_venv(work / "venv_store", wheel, offline)
    env = {k: v for k, v in os.environ.items() if k not in ("LD_LIBRARY_PATH", "LD_PRELOAD", "PYTHONPATH")}
    rt = work / "store_rt"
    rt.mkdir()
    print("    " + run([vpy, "-I", ROOT / "eval/tests/python/packaging/store_round_trip.py", ROOT / "profiles/sites/emory.profile.json",
                        rt], cwd=work, env=env).strip())


# frugal: verifies REQ-084
def check_store_sdist(sdist: Path, work: Path):
    """The sdist builds a store-enabled wheel (it carries tools/store): hl7core/_store with both engines."""
    if store_unavailable():
        return
    duck = duckdb_prefix()
    run([sys.executable, "-m", "pip", "wheel", "--no-build-isolation", "--no-deps", "-q", "-w", work / "w3",
         f"-Cbuild-dir={work / 'ssb'}", "-Ccmake.define.HL7CORE_BUILD_STORE=ON",
         f"-Ccmake.define.HL7STORE_DUCKDB_INCLUDE_DIR={duck / 'include'}",
         f"-Ccmake.define.HL7STORE_DUCKDB_LIBRARY={duck / 'lib/libduckdb.so'}", sdist])
    if not has_store_engines(next((work / "w3").glob("hl7core-*.whl"))):
        sys.exit("FAIL: the sdist's store-enabled wheel has no hl7core/_store with both engines")
    print("    sdist: store-enabled wheel ok")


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
        tree = work / "sdist_tree"
        stage_sdist_tree(tree)
        r = run([sys.executable, "-c",
                 "import sys;from scikit_build_core.build import build_sdist;print(build_sdist(sys.argv[1]))", sd],
                cwd=tree)
        sdist = sd / r.strip().splitlines()[-1]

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
        check_second_interpreter(wheel, work)

        step("store wheel (bundled libduckdb): fresh venv, no loader path, DuckDB + SQLite round trip")
        check_store_wheel(work, offline)

        step("sdist rebuilds to a wheel (and to a store-enabled one)")
        run([sys.executable, "-m", "pip", "wheel", "--no-build-isolation", "--no-deps", "-q", "-w", work / "w2",
             f"-Cbuild-dir={work / 'sb'}", sdist])
        check_store_sdist(sdist, work)
        print("PASS")
    finally:
        if a.keep:
            print("kept", work)
        else:
            shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    main()
