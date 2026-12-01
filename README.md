# NOTE:
created from the repo `https://github.com/Emory-CTSA/waveform_streaming#` using `git filter-repo`:

```
git filter-repo --path hl7lite/ --path emory/ --path io_utils/ --path LICENSE --path README.md --path requirements.txt --path setup.py --force
```


# hl7core

C++ HL7 v2 parser with a C ABI and a Python package, `hl7core`: messages in, typed columnar records out; vendor and site
rules are site data. Architecture: `docs/ARCHITECTURE.md`; Python API: `docs/HL7CORE_PY.md`; tests: `docs/TESTING.md`.

# Building

The Python package is built with scikit-build-core (venv first: `python3 -m venv .venv && .venv/bin/pip install -r requirements.txt`): `pip install bindings/python` (needs a C++ compiler, CMake). The ADT store adapters (`hl7core.store`, DuckDB and SQLite) are the separate distribution `hl7core-store` (`bindings/python-store`), installed by `pip install hl7core[store]`; `tools/build_store_wheel.sh --core OUT_DIR` builds both wheels locally (docs/HL7CORE_PY.md 3.7).

Build options of note: `HL7CORE_MARCH` (default `x86-64-v3`, AVX2; `x86-64` or `native` on a CPU without AVX2) and
`HL7CORE_JCC_ALIGN` (ISS-571; default ON, owner 2026-12-01): when ON (x86-64 GCC/Clang, if the assembler accepts it)
every C/C++ compile gets `-Wa,-mbranches-within-32B-boundaries`, which pads code so no jump crosses or ends on a 32-byte boundary.
Skylake-derived Intel cores with the JCC-erratum microcode otherwise run such jumps from the legacy decoder instead of the uop
cache; elsewhere the flag only grows the code by about 3%. Measured on a Skylake Xeon: parse and validate 4-12% fewer cycles,
extraction rows 0-5% more (quiet-machine measurement 2026-12-01). Opt out with `-DHL7CORE_JCC_ALIGN=OFF` (CMake) or
`pip install bindings/python --config-settings=cmake.define.HL7CORE_JCC_ALIGN=OFF` (wheel).

# hl7lite (legacy)

`hl7lite/`, `io_utils/`, `emory/`, `setup.py` and the Cython extensions were removed from `main` (B4, ISS-129); they live
in the tags `hl7lite-v0.1.0`, `hl7lite-v0.1.5`, `hl7lite-v0.2.0` (`tools/hl7lite_ref.sh VERSION` checks one out). Moving
to hl7core: `docs/MIGRATION.md`; for unchanged behaviour pin `hl7lite-v0.2.0`.



# Below is to be cleaned up.


# waveform_streaming
streaming data feed QC and wfdb conversion from Phillips Capsule

# Running:
1. convert HL7 files in a 1 hour folder into parquet files
```
   python convert_hl7aecg.py --rootdir {parent folder} --folders {list of child folders, space separated.}
```
2. qc the parquet files
3. convert the parquet files to wfdb files.

# Profiling:
to generate profile, add the ```-m cProfile -o {output}.prof``` flags immediately after ```python```

to visualize profile, use ```snakeviz {output}.prof```

# Dockerization
Reason for creating a docker image instead of going with python code with layers is because of size of layers. 
Layer sizes are limited to 50MB compressed and 250MB uncompressed.

Dockerfile simply does pip install with requirements.txt and invokes lambda handler function.

Building the actual docker image and pushing to ECR is done by the following commands:

1. Creating ECR repository
   ```aws ecr create-repository --repository-name hl7-lambda --region us-east-1```
   ```
   Sample output: 
   
   {
   "repository": {
   "repositoryArn": "arn:aws:ecr:us-east-1:471112573534:repository/hl7-lambda",
   "registryId": "471112573534",
   "repositoryName": "hl7-lambda",
   "repositoryUri": "471112573534.dkr.ecr.us-east-1.amazonaws.com/hl7-lambda",
   "createdAt": "2025-03-25T19:41:57.352000-04:00",
   "imageTagMutability": "MUTABLE",
   "imageScanningConfiguration": {
   "scanOnPush": false
   },
   "encryptionConfiguration": {
   "encryptionType": "AES256"
   }
   }
   }
   ```
2. Building the docker image
   ```docker build -t hl7-lambda .```
3. Tag the image
   ```docker tag hl7-lambda:latest 471112573534.dkr.ecr.us-east-1.amazonaws.com/hl7-lambda:latest```
4. Login to ECR
   ```aws ecr get-login-password --region us-east-1 | docker login --username AWS --password-stdin 471112573534.dkr.ecr.us-east-1.amazonaws.com```
5. Push the image to registry
   ```docker push 471112573534.dkr.ecr.us-east-1.amazonaws.com/hl7-lambda:latest```


# TODO
here are some tasks that need to be done to improve performance
1. Generate minute parquets.  This is meant for stream processing only so is separate from the hourly parquets.  The minute parquets will need to be deleted 
2. Parse and store Alarms
3. Parse and store vitals.
4. Collect patient information from vitals internal or PID, alarms PID, and any other source.
5. collect info about bed presence for each hl7 file.
6. downed connection - need to check it too.


# issues:
# a. PID|||860679383^^^BERNOULLI MRN^MR||TEST81|||||||||||||ACC860679383
#    PID.18 is should be visit id?
# b. duplicates : may be due to test vs prod, or 2 tests.

## hl7core engine (ISS-093, partial)
In tags up to `hl7lite-v0.2.0`, `hl7lite.hl7_core_path` ran extraction through `hl7core` (`HL7LITE_ENGINE=auto|hl7core|python`).
On `main` that bridge is gone: use the `hl7core` package (`docs/MIGRATION.md`); the profile is `profiles/sites/emory.profile.json`.
