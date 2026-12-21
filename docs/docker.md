# Docker and plain Cargo deployment

The repository root `Dockerfile` builds a Linux image from the locked workspace
(`Cargo.lock`) without Nix. The build stage uses the official
`rust:1.99.1-bookworm` image; the runtime stage uses `debian:bookworm-slim`, so
the compiled binary matches the runtime glibc. Both base images are pinned by
their verified official multi-arch digest.

Image contract:

- Executable `/usr/local/bin/melt`, started with an exec-form entrypoint.
- Data directory `/data`, declared as a writable volume.
- Non-root runtime user `10001:10001`.
- Container listener `0.0.0.0:8080`, exposed as port `8080`.
- Readiness endpoint `GET /healthz` (returns `200` and `ok`).
- Runtime tools: `git`, `git-lfs`, `libsqlite3-0`, and `ca-certificates`.
  The image contains no credentials.

## Container image

CI publishes the image from the root `Dockerfile` to
`ghcr.io/kapsikkum/meltingface:main`; `:main` moves only when the workflow run
is for the current remote `main` tip, so historical reruns cannot roll it back.
The tagged release workflow publishes the exact smoke-tested image under the
matching version tag, for example `ghcr.io/kapsikkum/meltingface:v0.1.0`; a tag
push never updates `:main`. A versioned tag is never overwritten with different
image content; rerunning the same release may reuse an identical existing image.
Treat a tag as available only after the workflow has published it. GHCR package
visibility and private-package access have not been verified. Until then, or
for a local build, build from a checkout:

```sh
docker build --pull -t meltingface:local .
```

The `.dockerignore` is an allowlist: only `Cargo.toml`, `Cargo.lock`, `crates/`
and `migrations/` enter the build context. Hidden VCS or tooling directories,
environment files, data directories and `target/` are excluded.

If pulling requires authentication, use a GitHub token that can read packages
(for a classic token, `read:packages`):

```bash
read -r -s -p 'GHCR token: ' GHCR_TOKEN; printf '\n'
printf '%s' "$GHCR_TOKEN" | docker login ghcr.io -u YOUR_GITHUB_USERNAME --password-stdin
unset GHCR_TOKEN
```

Use `meltingface:local` below, or replace it with
`ghcr.io/kapsikkum/meltingface:main` after CI has published the image (use a
version tag such as `ghcr.io/kapsikkum/meltingface:v0.1.0` for a fixed
release). See the [release guide](releases.md) for Linux x86_64 tarball
installation, checksum verification, and runtime dependencies.

## Run with a persistent named volume

Bind the published port to localhost for local use, and always pass the
external URL that clients use as `--public-url`. The image's default command
passes `--listen 0.0.0.0:8080` so the published port reaches the container;
keep that listen address when overriding the command. It is not the public
URL.

```sh
IMAGE=meltingface:local
docker run -d --name meltingface \
  --restart unless-stopped \
  -p 127.0.0.1:8080:8080 \
  -v meltingface-data:/data \
  "$IMAGE" \
  serve --data-dir /data --listen 0.0.0.0:8080 \
  --public-url http://127.0.0.1:8080
```

Check readiness and logs:

```sh
curl --fail http://127.0.0.1:8080/healthz
docker logs meltingface
```

The named volume keeps SQLite, Git repositories, blobs, Xet data and the server
signing key across container upgrades. The image's `/data` is owned by
`10001:10001`. If you use a bind mount instead, make the host directory
writable by that UID/GID.

To expose the service through a reverse proxy or on another host, use the
external HTTPS URL in both places and keep the published port on localhost or a
private network:

```sh
... --public-url https://hf.example.com ...
```

Set `HF_ENDPOINT=http://127.0.0.1:8080` (or the external URL) on clients. See
[deployment](deploy.md#nginx-notes) for the reverse-proxy buffering and timeout
settings required for large transfers.

### Configuration and secrets

Keep configuration and credentials out of the image and out of the repository.
For example, mount a TOML config read-only and pass it with `--config`, and
supply runtime environment variables such as `HF_TOKEN` or S3 credentials from
a protected environment file:

```sh
docker run -d --name meltingface \
  --restart unless-stopped \
  -p 127.0.0.1:8080:8080 \
  -v meltingface-data:/data \
  -v /etc/meltingface/config.toml:/etc/meltingface/config.toml:ro \
  -e MELT_CONFIG=/etc/meltingface/config.toml \
  --env-file /run/secrets/meltingface.env \
  "$IMAGE" \
  serve --config /etc/meltingface/config.toml \
  --data-dir /data --listen 0.0.0.0:8080 \
  --public-url https://hf.example.com
```

Omit the config bind mount, `--config`, and `MELT_CONFIG` when using built-in
defaults, and omit `--env-file` when no runtime secrets are needed.
`--public-url` or `MELT_PUBLIC_URL` must be the external URL clients use.
Upstream tokens use the environment variable names referenced in the config;
never put token values in the Dockerfile, Compose files, build arguments or
image layers.

### First admin user and CLI

The image runs as `10001:10001` by default, including for `docker exec`. Do not
run admin or storage commands as root. The CLI opens SQLite directly (WAL keeps
concurrent use with the running server safe), so `docker exec` is enough:

```sh
docker exec -it meltingface bash -c '
  read -r -s -p "Initial password: " pw; printf "\n"
  melt admin user add --data-dir /data --username alice --password "$pw" --admin
  unset pw
'

docker exec meltingface melt admin token create --data-dir /data \
  --username alice --name cli --scope write
```

The token is printed once; store it securely. The CLI's `--password` argument
can be visible briefly in process listings inside the container, so run this on
a trusted host. Use `read` scope for download-only clients. The admin CLI has
no `--config` flag and reads `MELT_CONFIG` from the environment. When using a
mounted config, set `MELT_CONFIG` on the container as in the example above
(inherited by `docker exec`) or pass
`-e MELT_CONFIG=/etc/meltingface/config.toml` to each admin `docker exec`. If
the service uses a custom `db_url` without a config file, pass the same value
with `MELT_DB_URL`.

### Back up, restore and verify

For local storage, stop the service before a backup or restore. Never copy a
live SQLite database with `cp`. The built-in commands use `VACUUM INTO`,
verify the snapshot, and include `secret.key`; protect the backup because it
contains private repository data and the server signing key. See
[storage](storage.md) for full background.

```sh
IMAGE=meltingface:local
docker stop meltingface

sudo install -d -m 0700 -o 10001 -g 10001 /backup/meltingface
stamp="$(date +%Y%m%d-%H%M%S)"
docker run --rm --user 10001:10001 \
  --mount type=volume,source=meltingface-data,target=/data,readonly \
  --mount type=bind,source=/backup/meltingface,target=/backup \
  "$IMAGE" backup --data-dir /data --to "/backup/$stamp"

docker start meltingface
```

Restore into a fresh directory while the service remains stopped, verify it,
then switch the service to the restored data. Keep the original data untouched
until verification succeeds:

```sh
sudo install -d -m 0700 -o 10001 -g 10001 /restore/meltingface
docker run --rm --user 10001:10001 \
  --mount type=bind,source=/backup/meltingface,target=/backup,readonly \
  --mount type=bind,source=/restore/meltingface,target=/restore \
  "$IMAGE" restore --from "/backup/$stamp" --data-dir /restore/data

docker run --rm --user 10001:10001 \
  --mount type=bind,source=/restore/meltingface,target=/restore,readonly \
  "$IMAGE" fsck --data-dir /restore/data --verify all
```

The built-in backup/restore tools support local storage only. For S3-backed LFS
and other edge cases, follow [storage](storage.md). Storage reports and
dry-run GC also require all writers to be stopped; use `docker stop` before
`fsck`, `gc --offline --dry-run`, `backup` or `restore`.

## Build and run without Nix (plain Cargo)

This works on Ubuntu 24.04 and Debian 12 (bookworm) or 13 (trixie) with the
pinned Rust 1.99.1 toolchain. Native build dependencies are a C compiler and
`make` (`build-essential`), CMake for AWS-LC, `pkg-config`, and the SQLite
development/runtime libraries. OpenSSL headers are not required; TLS uses
rustls with AWS-LC. Git and Git LFS are runtime dependencies.

On Ubuntu 24.04 or Debian:

```sh
sudo apt-get update
sudo apt-get install -y --no-install-recommends \
  build-essential cmake pkg-config libsqlite3-dev libsqlite3-0 \
  git git-lfs ca-certificates curl

curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs \
  | sh -s -- -y --profile minimal --default-toolchain 1.99.1
. "$HOME/.cargo/env"
rustc --version
```

If Rust 1.99.1 is already installed through rustup, select it with
`rustup toolchain install 1.99.1 --profile minimal` and
`cargo +1.99.1 ...` instead of running the installer.

Build the locked workspace and run the server:

```sh
cargo +1.99.1 build --locked --release -p melt
./target/release/melt serve --data-dir ./data \
  --listen 127.0.0.1:8080 --public-url http://127.0.0.1:8080
```

Run the same binary for admin, import, mirror, backup and storage commands, for
example `./target/release/melt admin user add --data-dir ./data ...`. The
Cargo binary links the system `libsqlite3`, so keep `libsqlite3-0` installed
wherever you run it.
