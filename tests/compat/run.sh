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
#   MELT_BIN=target/debug/melt tests/compat/run.sh -k download -q
#
# One CI slice (one client line, one suite):
#
#   MELT_COMPAT_SUITE=read|write|all|ml
#   MELT_COMPAT_HUB_SPEC='<1'|'>=1,<2'|'>=2,<3'
#   MELT_COMPAT_EXPECT_HUB_MAJOR=0|1|2
#   MELT_COMPAT_XET_MODE=native|lfs      # lfs => 2.x + HF_HUB_DISABLE_XET=1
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
[[ -x "$MELT_BIN" ]] || die "MELT_BIN=$MELT_BIN is not an executable file"

if [[ -z "${MELT_COMPAT_NO_DEVSHELL:-}" ]] && ! command -v git-lfs >/dev/null 2>&1; then
  if command -v nix >/dev/null 2>&1; then
    echo "[run.sh] git-lfs not on PATH; re-executing inside 'nix develop'"
    exec nix develop -c env MELT_COMPAT_NO_DEVSHELL=1 bash "${BASH_SOURCE[0]}" "$@"
  fi
  die "git-lfs is required to build the compatibility fixtures and is not on PATH"
fi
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

  local work
  work="$(mktemp -d "${TMPDIR:-/tmp}/melt-compat-gate-XXXXXX")" || die "mktemp failed"
  mkdir -p "$work/git" "$work/xdg" "$work/hf"
  : >"$work/git/config"

  local -a uv_extra=()
  if [[ "$variant_marker" == "ml" ]]; then
    uv_extra=(--extra ml)
  fi

  echo
  echo "=== ${label} ==="
  if (
    export MELT_COMPAT_EXPECT_HUB_MAJOR="$major"
    export MELT_COMPAT_XET_MODE="$variant_xet"
    # Per-variant isolation: no global/system git config, fresh HF and XDG dirs.
    export GIT_CONFIG_GLOBAL="$work/git/config"
    export GIT_CONFIG_SYSTEM=/dev/null
    export GIT_CONFIG_NOSYSTEM=1
    export XDG_CONFIG_HOME="$work/xdg"
    export HF_HOME="$work/hf"
    export HF_HUB_CACHE="$work/hf/hub"
    export HF_DATASETS_CACHE="$work/hf/datasets"
    export TRANSFORMERS_CACHE="$work/hf/transformers"
    uv run --project tests/compat "${uv_extra[@]}" \
      --with "huggingface_hub${spec}" \
      pytest tests/compat -m "$variant_marker" "$@"
  ); then
    results+=("PASS  ${label}")
  else
    results+=("FAIL  ${label}")
    status=1
  fi
  rm -rf "$work"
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

  run_variant "read / hub 0.x" "<1" 0 "not m3 and not ml" native "$@"
  run_variant "read / hub 1.x" ">=1,<2" 1 "not m3 and not ml" native "$@"
  run_variant "read / hub 2.x" ">=2,<3" 2 "not m3 and not ml" native "$@"

  run_variant "write / hub 0.x (LFS)" "<1" 0 "m3 and not ml" native "$@"
  run_variant "write / hub 1.x (LFS)" ">=1,<2" 1 "m3 and not ml" native "$@"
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
