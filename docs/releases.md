# Releases

Tagged releases are built and published by `.github/workflows/release.yml`.
Push a strict SemVer tag `vX.Y.Z` (for example `v0.1.0`) to the canonical
repository `kapsikkum/meltingface`. Prerelease, build-metadata, and non-SemVer
tags are rejected; the Cargo workspace version and the binary's
`melt --version` must match the tag.

## Release gates and order

A tag push runs the full `.github/workflows/ci.yml` gate before anything is
published:

1. `rustfmt`, strict `clippy`, and the workspace test suite pass.
2. The root `Dockerfile` builds the Linux amd64 image and its container
   contract and lifecycle smoke test pass.
3. All seven mandatory Hub compatibility legs pass using the one
   `melt-linux-x86_64` binary built once by `.github/workflows/compat.yml`.
4. The release jobs verify that binary's checksum and that `melt --version`
   equals the tag version before publishing any versioned asset.
5. The exact smoke-tested image artifact is loaded and verified (image ID,
   `linux/amd64`, source/revision labels, and version), then pushed to GHCR
   under the matching tag `ghcr.io/kapsikkum/meltingface:vX.Y.Z`.
6. Only after the GHCR image push succeeds is the GitHub release created: a
   draft with the Linux x86_64 tar.gz and its `.sha256` file is uploaded,
   checked for both assets, and then published. Existing releases are never
   overwritten or modified; a retry with an existing release fails closed.

Tag pushes never update `ghcr.io/kapsikkum/meltingface:main`. The moving
`:main` tag is still published only by the main-branch CI workflow. The
release job uses the workflow's default token limited to `contents: write`;
the GHCR job separately uses `packages: write` and `contents: read`.

A successful `v0.1.0` release run publishes the container image
`ghcr.io/kapsikkum/meltingface:v0.1.0` and these release assets:

- `melt-v0.1.0-linux-x86_64.tar.gz`
- `melt-v0.1.0-linux-x86_64.tar.gz.sha256`

These names are outputs of the release workflow; the image tag and assets are
not available until that workflow has published them. GHCR package visibility
and private-package access have not been verified.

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
