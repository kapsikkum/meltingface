#!/usr/bin/env bash
# Run the meltingface HF wire-compatibility suite against both pinned client lines.
#
#   tests/compat/run.sh                 # full matrix
#   tests/compat/run.sh -k download     # extra pytest args are forwarded
#   tests/compat/run.sh -m m3 --with …  # (uv flags are not forwarded; use uv directly)
#
# The suite needs real `git` + `git-lfs` (from the flake devshell) and a built
# server binary (`target/debug/melt` or $MELT_BIN).  Without the binary every
# test is skipped and both runs still exit 0.
set -uo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
root="$(cd "$here/../.." && pwd)"
cd "$root" || exit 1

if [[ -z "${MELT_COMPAT_NO_DEVSHELL:-}" ]] && ! command -v git-lfs >/dev/null 2>&1; then
  if command -v nix >/dev/null 2>&1; then
    echo "[run.sh] git-lfs not on PATH; re-executing inside 'nix develop'"
    exec nix develop -c env MELT_COMPAT_NO_DEVSHELL=1 bash "${BASH_SOURCE[0]}" "$@"
  fi
  echo "[run.sh] WARNING: git-lfs missing and nix unavailable; fixtures will skip" >&2
fi

status=0
results=()

# Xet note: every pinned client line hard-depends on hf-xet, so this matrix
# always runs with an Xet-capable client and never sets HF_HUB_DISABLE_XET.
# To also verify the no-Xet fallback, uninstall the package from the project
# env and re-run with --no-sync (see tests/compat/README.md).
run_variant() {
  local label="$1" spec="$2"
  shift 2
  echo
  echo "=== ${label} ==="
  if uv run --project tests/compat --with "huggingface_hub${spec}" pytest tests/compat "$@"; then
    results+=("PASS  ${label}")
  else
    results+=("FAIL  ${label}")
    status=1
  fi
}

# Base resolution comes from tests/compat/pyproject.toml (huggingface_hub>=2,<3);
# --with narrows the huggingface_hub range for each run of the pinned matrix.
# uv resolves against the --with requirement, so older lines still work.
run_variant "huggingface_hub<1" "<1" "$@"
run_variant "huggingface_hub>=1,<2" ">=1,<2" "$@"
run_variant "huggingface_hub>=2,<3 (pyproject default)" ">=2,<3" "$@"

echo
echo "=== summary ==="
if [[ ${#results[@]} -eq 0 ]]; then
  echo "no variants ran"
  exit 1
fi
printf '%s\n' "${results[@]}"
exit "$status"
