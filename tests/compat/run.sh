#!/usr/bin/env bash
# Mandatory meltingface HF wire-compatibility gate.
#
# The gate is fail-closed: a missing server binary, unbuildable fixtures, an
# empty test selection, a skipped required test, or a resolved client line that
# does not match MELT_COMPAT_EXPECT_HUB_MAJOR all make the run fail. Only the
# optional ML tests (marker `ml`) may skip.
#
# Local full matrix (reads + writes on 0.x/1.x/2.x, native Xet on 2.x and the
# explicit LFS fallback):
#
#   MELT_BIN=target/debug/melt tests/compat/run.sh
#
# One CI slice (one client line, one suite):
#
#   MELT_COMPAT_SUITE=read|write|all|ml
#   MELT_COMPAT_HUB_SPEC='<1'|'>=1,<2'|'>=2,<3'
#   MELT_COMPAT_EXPECT_HUB_MAJOR=0|1|2
#   MELT_COMPAT_XET_MODE=native|lfs      # lfs => HF_HUB_DISABLE_XET=1
#
# CI builds `melt` once and exports MELT_BIN; this script never builds it.
set -uo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
root="$(cd "$here/../.." && pwd)"
cd "$root" || exit 1

die() {
  echo "[run.sh] error: $*" >&2
  exit 1
}

# --------------------------------------------------------------------------- #
# preconditions
# --------------------------------------------------------------------------- #

[[ -n "${MELT_BIN:-}" ]] || die \
  "MELT_BIN must point at the built 'melt' binary (CI builds it once and exports the artifact path)"
[[ -f "$MELT_BIN" && -x "$MELT_BIN" ]] || die "MELT_BIN=$MELT_BIN is not an executable file"

if [[ -z "${MELT_COMPAT_NO_DEVSHELL:-}" ]] && ! command -v git-lfs >/dev/null 2>&1; then
  if command -v nix >/dev/null 2>&1; then
    echo "[run.sh] git-lfs not on PATH; re-executing inside 'nix develop'"
    exec nix develop -c env MELT_COMPAT_NO_DEVSHELL=1 bash "${BASH_SOURCE[0]}" "$@"
  fi
  die "git-lfs is required to build the compatibility fixtures and is not on PATH"
fi
command -v git-lfs >/dev/null 2>&1 || die "git-lfs is required"
command -v uv >/dev/null 2>&1 || die "uv is required (the flake devshell provides it)"

suite="${MELT_COMPAT_SUITE:-read}"
case "$suite" in
  read) marker="not m3 and not ml" ;;
  write) marker="m3 and not ml" ;;
  all) marker="not ml" ;;
  ml) marker="ml" ;;
  *) die "unknown MELT_COMPAT_SUITE=$suite (read|write|all|ml)" ;;
esac

xet_mode="${MELT_COMPAT_XET_MODE:-native}"
case "$xet_mode" in
  native | lfs) ;;
  *) die "unknown MELT_COMPAT_XET_MODE=$xet_mode (native|lfs)" ;;
esac

# --------------------------------------------------------------------------- #
# variant runner
# --------------------------------------------------------------------------- #

status=0
results=()

run_variant() {
  local label="$1" spec="$2" major="$3" variant_marker="$4" variant_xet="$5"
  shift 5

  echo
  echo "=== ${label} ==="
  if (
    export MELT_COMPAT_EXPECT_HUB_MAJOR="$major"
    export MELT_COMPAT_XET_MODE="$variant_xet"
    unset VIRTUAL_ENV PYTHONPATH PYTHONHOME PYTEST_ADDOPTS PYTEST_PLUGINS
    export PYTEST_DISABLE_PLUGIN_AUTOLOAD=1
    if [[ "$variant_marker" == "ml" ]]; then
      uv run --isolated --locked --project tests/compat --extra ml \
        --with "huggingface_hub${spec}" -- python -m pytest -p pytest_timeout \
        tests/compat -m "$variant_marker" "$@"
    else
      # Do not overlay a legacy client onto a 2.x project environment.
      uv run --no-project --isolated --with 'pytest>=8' --with 'pytest-timeout>=2.3' \
        --with 'requests>=2.31' --with "huggingface_hub${spec}" -- \
        python -m pytest -p pytest_timeout tests/compat -m "$variant_marker" "$@"
    fi
  ); then
    results+=("PASS  ${label}")
  else
    results+=("FAIL  ${label}")
    status=1
  fi
}

# --------------------------------------------------------------------------- #
# matrix
# --------------------------------------------------------------------------- #

single_spec="${MELT_COMPAT_HUB_SPEC:-}"
if [[ -n "$single_spec" ]]; then
  single_major="${MELT_COMPAT_EXPECT_HUB_MAJOR:-}"
  [[ -n "$single_major" ]] || die \
    "MELT_COMPAT_EXPECT_HUB_MAJOR is required when MELT_COMPAT_HUB_SPEC is set"
  run_variant \
    "${suite} / hub ${single_major}.x / xet ${xet_mode}" \
    "$single_spec" "$single_major" "$marker" "$xet_mode" "$@"
else
  [[ -z "${MELT_COMPAT_EXPECT_HUB_MAJOR:-}" ]] || die \
    "MELT_COMPAT_EXPECT_HUB_MAJOR is only valid with MELT_COMPAT_HUB_SPEC (single slice)"

  run_variant "read / hub 0.x" "<1" 0 "not m3 and not ml" lfs "$@"
  run_variant "read / hub 1.x" ">=1,<2" 1 "not m3 and not ml" lfs "$@"
  run_variant "read / hub 2.x" ">=2,<3" 2 "not m3 and not ml" native "$@"

  run_variant "write / hub 0.x (LFS)" "<1" 0 "m3 and not ml" lfs "$@"
  run_variant "write / hub 1.x (LFS)" ">=1,<2" 1 "m3 and not ml" lfs "$@"
  run_variant "write / hub 2.x (native Xet)" ">=2,<3" 2 "m3 and not ml" native "$@"
  run_variant "write / hub 2.x (explicit LFS fallback)" ">=2,<3" 2 "m3 and not ml" lfs "$@"
fi

echo
echo "=== summary ==="
if [[ ${#results[@]} -eq 0 ]]; then
  echo "no variants ran"
  exit 1
fi
printf '%s\n' "${results[@]}"
exit "$status"
