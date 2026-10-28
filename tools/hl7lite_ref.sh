#!/usr/bin/env bash
# Print the path of a built hl7lite baseline checkout: tools/hl7lite_ref.sh 0.1.0|0.1.5|0.2.0
# Creates a detached git worktree of tag hl7lite-vVERSION under build/refs/ (idempotent) and builds its Cython
# extensions in place (no network, not committed). Use the printed path as HL7LITE_REF (PYTHONPATH entry).
set -euo pipefail
v="${1:?usage: hl7lite_ref.sh VERSION (0.1.0|0.1.5|0.2.0)}"
root="$(git rev-parse --show-toplevel)"
tag="hl7lite-v${v}"
git -C "$root" rev-parse -q --verify "refs/tags/${tag}" >/dev/null || { echo "no tag ${tag}" >&2; exit 1; }
dir="${HL7LITE_REF_DIR:-$root/build/refs}/hl7lite-${v}"
py="${PY:-$root/.venv/bin/python}"
if [ ! -e "$dir/.git" ]; then
  mkdir -p "$(dirname "$dir")"
  git -C "$root" worktree add --detach -f "$dir" "$tag" >&2
fi
want="$(git -C "$root" rev-parse "refs/tags/${tag}^{commit}")"
if [ "$(git -C "$dir" rev-parse HEAD)" != "$want" ]; then  # the tag moved: refresh the checkout and rebuild
  git -C "$dir" checkout -q --detach "$want" >&2
  rm -f "$dir"/hl7lite/*.so
fi
if ! ls "$dir"/hl7lite/parse_time_tz*.so >/dev/null 2>&1; then
  (cd "$dir" && "$py" setup.py build_ext --inplace -q >&2)
fi
echo "$dir"
