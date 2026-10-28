import os
import shutil
from setuptools import setup
from setuptools.command.build_py import build_py
from Cython.Build import cythonize
import numpy

# Metadata is defined in pyproject.toml.
# This file exists solely to configure Cython extension modules,
# which cannot yet be fully expressed in pyproject.toml.
PROFILE = os.path.join("profiles", "site", "emory.profile.json")


class BuildPy(build_py):
    """Ship the canonical profile as hl7lite/data/ (copied at build time: one source of truth, no duplicate in git)."""

    # frugal: REQ-068
    def run(self):
        super().run()
        dst = os.path.join(self.build_lib, "hl7lite", "data")
        self.mkpath(dst)
        shutil.copyfile(PROFILE, os.path.join(dst, "emory.profile.json"))


setup(
    cmdclass={"build_py": BuildPy},
    ext_modules=cythonize([
        "hl7lite/parse_time_tz.pyx",
        "hl7lite/sanitize_unicode.pyx",
    ]),
    include_dirs=[numpy.get_include()],
    zip_safe=False,
)
