# syntax=docker/dockerfile:1

# Build the locked workspace for Debian 12 (bookworm), matching the runtime
# image's glibc. Rust 1.99.1 is the pinned official toolchain tag; base images
# are pinned by verified multi-arch index digest.
FROM rust:1.99.1-bookworm@sha256:e6f2cff35d0f309acf8433b4f05878ed77092602c5065cc81801177da0bb3a9c AS builder

WORKDIR /src

# AWS-LC builds its C sources with CMake and a C compiler. SQLx enables
# bundled SQLite but the workspace still links the system SQLite library, so
# the development headers and pkg-config must be present at build time.
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        build-essential \
        cmake \
        libsqlite3-dev \
        pkg-config \
    && rm -rf /var/lib/apt/lists/*

# Copy only the locked workspace inputs allowed by .dockerignore. Migrations
# are embedded by `sqlx::migrate!` at compile time.
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY migrations ./migrations

RUN cargo build --locked --release -p melt \
    && install -Dm0755 target/release/melt /out/melt \
    && strip --strip-unneeded /out/melt

FROM debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c AS runtime

# Runtime dependencies: Git and Git LFS for smart-HTTP, mirroring and imports;
# the SQLite shared library linked by `melt`; and CA roots for HTTPS upstreams
# and package validation. The runtime does not include the build toolchain.
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates \
        git \
        git-lfs \
        libsqlite3-0 \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 10001 meltingface \
    && useradd --system --uid 10001 --gid 10001 \
        --home-dir /data --no-create-home --shell /usr/sbin/nologin meltingface \
    && install -d -o 10001 -g 10001 -m 0750 /data

COPY --from=builder /out/melt /usr/local/bin/melt

# Keep the home directory on the persistent, writable data volume. The
# service reads secrets from the runtime environment or mounted config, never
# from files baked into the image.
ENV HOME=/data \
    MELT_PUBLIC_URL=http://127.0.0.1:8080

WORKDIR /data
VOLUME ["/data"]
EXPOSE 8080

USER 10001:10001

# `melt serve` drains in-flight requests on SIGINT.
STOPSIGNAL SIGINT

# Exec form: `melt` is PID 1 and receives signals directly. Passing arguments
# after the image replaces CMD, so `docker run IMAGE admin ...` still works.
ENTRYPOINT ["/usr/local/bin/melt"]
# Container listener must bind all interfaces so the published port reaches it.
# The localhost public URL is only a safe default for `-p 127.0.0.1:8080:8080`;
# deployments behind a proxy or on another host must pass --public-url (or
# MELT_PUBLIC_URL) with their external URL.
CMD ["serve", "--data-dir", "/data", "--listen", "0.0.0.0:8080"]
