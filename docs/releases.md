# Releases

Tagged releases are built and published by `.github/workflows/release.yml`.
Push a strict SemVer tag `vX.Y.Z` (for example `v0.1.0`) to the canonical
repository `kapsikkum/meltingface`. Prerelease, build-metadata, and non-SemVer
tags are rejected; the Cargo workspace version and the binary's
`melt --version` must match the tag.

## Release gates and order

Before building or publishing a tag, preflight rejects an existing release or
draft for the same tag. A tag push then runs the full
`.github/workflows/checks.yml` gate before anything is published:

1. `rustfmt`, strict `clippy`, and the workspace test suite pass.
2. The root `Dockerfile` builds the Linux amd64 image and its container
   contract and lifecycle smoke test pass.
3. All seven mandatory Hub compatibility legs pass using the one
   `melt-linux-x86_64` binary built once by `.github/workflows/compat.yml`.
4. The release jobs install the runtime SQLite library, then verify that
   binary's checksum and that `melt --version` equals the tag version before
   publishing any versioned asset.
5. The exact smoke-tested image artifact is loaded and verified (image ID,
   `linux/amd64`, source/revision labels, and version). A read-only GHCR
   metadata check runs first: a definitively missing tag is published, an
   existing tag with the same image config digest is accepted without pushing
   again (safe resume), and a tag with different content, an auth/error
   response, or an uncertain network result fails closed without overwriting.
   Only after that check is the image pushed under the matching tag
   `ghcr.io/kapsikkum/meltingface:vX.Y.Z`.
6. Only after the GHCR image push succeeds is the GitHub release created: a
   draft with the Linux x86_64 tar.gz and its `.sha256` file is uploaded, the
   draft is rechecked for a pre-existing release or draft, and each uploaded
   asset's name, size, and SHA-256 digest are verified before the draft is
   published. If a draft upload or publish response is interrupted, the draft
   is preserved with its release ID for manual recovery; the workflow never
   automatically deletes a release or draft. Existing releases are never
   overwritten or modified; a retry with an existing release fails closed.

Tag pushes never update `ghcr.io/kapsikkum/meltingface:main`. The moving
`:main` tag is published only by the main-branch `ci.yml` workflow, and only
after confirming that the remote `main` branch still points at the workflow
run's commit; a historical rerun fails closed instead of rolling `:main` back.
The reusable check workflow runs with `contents: read` only. Release preflight
uses `contents: write` solely to list releases including drafts before any
versioned publication. The verification and publishing jobs receive only the
specific token scopes they need: `contents: write` for the release publisher
and `packages: write` plus `contents: read` for the GHCR image job.

A successful `v0.1.0` release run publishes the container image
`ghcr.io/kapsikkum/meltingface:v0.1.0` and these release assets:

- `melt-v0.1.0-linux-x86_64.tar.gz`
- `melt-v0.1.0-linux-x86_64.tar.gz.sha256`

These names are outputs of the release workflow; the image tag and assets are
not available until that workflow has published them. GHCR package visibility
and private-package access have not been verified.

If a run fails after creating a draft, the log reports the preserved release ID.
Inspect that release in GitHub (or `gh api repos/kapsikkum/meltingface/releases/<id>`)
and confirm its state before removing or completing it manually; reruns refuse to
touch an existing release or draft.

## Verification limits

The workflow proves that the published binary and image are the exact artifacts
that passed the checks, verifies checksums and uploaded asset metadata, and
refuses to overwrite versioned outputs. It is not a bit-for-bit reproducible
build guarantee: base images and the Rust toolchain are pinned, but the build
environment is not fully normalized for reproducibility. It also does not
publish SLSA or GitHub artifact attestations; the `.sha256` files establish
integrity of the workflow-produced files, not independent reproducibility or
provenance attestation.

## Install the Linux x86_64 release

The tarball contains the single executable `melt`. Download the archive and its
checksum from the same release, verify the checksum, then extract and install:

```sh
VERSION=v0.1.0
BASE_URL="https://github.com/kapsikkum/meltingface/releases/download/${VERSION}"
ASSET="melt-${VERSION}-linux-x86_64.tar.gz"

curl -fLO "${BASE_URL}/${ASSET}"
curl -fLO "${BASE_URL}/${ASSET}.sha256"
sha256sum -c "${ASSET}.sha256"

tar -xzf "${ASSET}"
install -D -m 0755 melt "$HOME/.local/bin/melt"
export PATH="$HOME/.local/bin:$PATH"
melt --version   # prints melt 0.1.0 (the tag without the leading v)
```

Use `sudo install -m 0755 melt /usr/local/bin/melt` for a system-wide install.
If you prefer not to change `PATH`, run `$HOME/.local/bin/melt` directly. Run
`sha256sum -c` before extracting or executing the binary. The checksum
file names the archive in the current directory, so verify it from the
directory that contains both downloaded files.

Start the server with a data directory and a public URL:

```sh
melt serve --data-dir ./data \
  --listen 127.0.0.1:8080 --public-url http://127.0.0.1:8080
```

See the [deployment guide](deploy.md) for first-admin setup, TLS, and reverse
proxy notes. The release tarball does not include the NixOS module or the
container runtime; use Nix or the Docker image for those workflows.

## Linux runtime dependencies

The release asset is a dynamically linked glibc binary for Linux x86_64. It is
built on Ubuntu 24.04 x86_64 in CI; Ubuntu 24.04 is the tested baseline. It is
not a static/musl binary, and there are no arm64, macOS, or Windows release
assets. If it fails to start on an older distribution because of a glibc
version error, use the Docker image or build from source with the pinned Rust
toolchain.

Install the runtime dependencies (Debian/Ubuntu shown):

```sh
sudo apt-get update
sudo apt-get install -y --no-install-recommends \
  ca-certificates git git-lfs libsqlite3-0
```

- `libsqlite3-0`: shared SQLite library linked by `melt`.
- `git` and `git-lfs`: smart-HTTP clone/push and Git LFS support.
- `ca-certificates`: HTTPS upstream and package validation.

The release binary does not need Rust, Cargo, CMake, a C compiler, or the
SQLite development headers at runtime. For the container image, see the
[Docker and plain Cargo guide](docker.md); for Nix, see the root
[README](../README.md#nix).

## Container image releases

Each tagged release publishes the exact image artifact that passed the
container smoke test, under the same version tag. The tag is available only
after the workflow has published it:

```sh
docker pull ghcr.io/kapsikkum/meltingface:v0.1.0
```

The image is `linux/amd64`, runs as the non-root `10001:10001` user, and
includes `git`, `git-lfs`, `libsqlite3-0`, and `ca-certificates`. `:main`
remains the moving build of the main branch. If pulling requires
authentication, use a token that can read packages as described in the
[Docker guide](docker.md#container-image).
