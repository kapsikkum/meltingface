# Storage integrity and offline recovery

For namespace limits and logical byte usage, see [Namespace storage quotas](storage-quotas.md).

The offline tools in this guide support **local LFS storage only**. The server
can instead use a private S3-compatible bucket for LFS bytes. In that mode,
`fsck`, `gc`, `backup`, and `restore` fail before issuing a local-only report or
creating an incomplete snapshot. See [S3 LFS storage](#s3-lfs-storage).

Stop the HTTP service, mirror workers, and any `melt import`, `melt mirror`,
admin, or direct Git/SQLite writers before running these commands. Keep writers
stopped until the command finishes. Use the same database and data directory
that the service uses; pair them from the same point in time. A clean service
shutdown normally removes SQLite's WAL sidecars. If any `-wal`, `-shm`, or
`-journal` file remains, inspection and backup refuse to proceed. With writers
stopped, use a normal writable SQLite connection to recover and checkpoint the
database, then close it. Do not delete sidecars by hand: they may contain
committed data not present in the main file.

`fsck` and `gc` use an immutable SQLite connection after that check. They do
not run migrations, create storage directories or secrets, or write SQLite
sidecars. The checks reject symlinks and unsupported Git layouts (including
object alternates). Use real directory paths, not symlink aliases. Neither the
path checks nor `--offline` replace quiescing writers; do not run with another
process able to substitute paths during the scan.

## S3 LFS storage

Local LFS storage is the default. For S3, provision a private bucket and a
prefix dedicated to this instance. Enable a bucket lifecycle rule to **abort
incomplete multipart uploads** after a period longer than your longest expected
upload (for example seven days). Do not expire live objects in this prefix.
The app attempts abort on errors and cancellation, but cannot do so after a
crash or when an initiation response is lost. Use HTTPS in production.

Put only non-secret settings in the service's TOML:

```toml
[lfs_s3]
bucket = "model-artifacts"
region = "us-east-1"
prefix = "meltingface-prod"
endpoint = "https://s3.example.internal"
# Omit endpoint for AWS S3. Set virtual_hosted_style = true if your
# endpoint requires bucket-as-host addressing and include the bucket name
# in the endpoint hostname in that case. Path style is the default.
```

Use an environment injection mechanism for `AWS_ACCESS_KEY_ID`,
`AWS_SECRET_ACCESS_KEY` and, if needed, `AWS_SESSION_TOKEN`. Do not put these
values in TOML, `services.meltingface.settings`, deployment arguments, or Git.
For NixOS, inject them with `services.meltingface.environmentFile` from your
secret manager outside the Nix store. The process reads explicit credentials,
not credential files or IAM metadata. S3 requests go directly to the configured
endpoint without following redirects or using ambient HTTP proxies. Restart to
rotate credentials. The non-secret config can also be injected with `MELT_LFS_S3__BUCKET`,
`MELT_LFS_S3__REGION`, `MELT_LFS_S3__PREFIX`, `MELT_LFS_S3__ENDPOINT`, etc.
When running `import`, `mirror` or `admin` against this data directory, pass the
same `MELT_CONFIG` and credential environment to the CLI.

The identity needs object `GetObject` and `PutObject` (including multipart),
`AbortMultipartUpload`, and bucket listing that permits missing-key HEADs to
return `404`, not `403`. Scope object permissions to the dedicated prefix.
The production server does not need `DeleteObject`; the disposable parity
fixture exercises deletion explicitly. The endpoint must support path- or
host-style SigV4, ranged GETs, and conditional writes (`If-None-Match: *`) on
both `PutObject` and `CompleteMultipartUpload`. The hub serves downloads itself;
it never returns bucket URLs or S3 credentials to clients. Repo authorization
and logical LFS references work the same way as for local storage.

Use a fresh data directory: enabling S3 does not migrate local blobs. Keep
`.lfs-s3` with the data directory; it binds the data to the selected S3
namespace and makes offline tools fail closed even when the server config is
missing. Do not delete it to switch storage backends. Git repositories, SQLite,
Xet CAS/metadata and all upload and mirror staging stay local. LFS uploads
are staged locally and checked against the declared SHA-256 and size before
S3 writes begin. The upload guard checks the actual local staging filesystem
against the `storage_reserve_bytes` floor (default 1 GiB). The Xet filesystem
is checked separately if it uses a different mount. Allow disk
for additional mirror staging, including both the mirror download and verified
staging file. SDK requests are retried with a bounded budget; after a download
has started, clients can resume via HTTP ranges.

Do not use the local backup drill for remote storage. For a separate operator
recovery workflow, stop all writers and pair a protected copy of the local
state (including `.lfs-s3`, database, Git, Xet and signing key) with a protected
snapshot of the dedicated bucket prefix. A coordinated S3 backup, restore and
integrity verifier is not provided by `melt`; validate your operator workflow
before using S3 for production data. Keep the prefix private and do not modify
or upload objects behind the server's back. Dedupe trusts objects already
published by a verified writer and checks their stored size, not their full
hash on each reuse. The deployment model remains single-server.

### Local S3 parity fixture

Run from the repository root. Use a disposable local service and dummy keys
only. The tests refuse endpoints that do not point at loopback. The example
pins a Nixpkgs revision with MinIO and its CLI for a local test only. Make sure
ports 19090 and 19091 are unused before starting.

```sh
nixpkgs=github:NixOS/nixpkgs/ac62194c3917d5f474c1a844b6fd6da2db95077d
nix shell "$nixpkgs#minio" "$nixpkgs#minio-client" -c bash <<'SH'
set -eu
fixture=$(mktemp -d)
mkdir "$fixture/data" "$fixture/home"
env -i HOME="$fixture/home" MINIO_UPDATE=off MINIO_BROWSER=off \
  MINIO_ROOT_USER=melt-test-key MINIO_ROOT_PASSWORD=melt-test-secret \
  "$(command -v minio)" server --address 127.0.0.1:19090 \
  --console-address 127.0.0.1:19091 "$fixture/data" >"$fixture/minio.log" 2>&1 &
pid=$!
trap 'kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; rm -r -- "$fixture"' EXIT

endpoint=http://127.0.0.1:19090
curl --noproxy '*' --fail --retry 10 --retry-connrefused "$endpoint/minio/health/ready"
kill -0 "$pid"
env -i HOME="$fixture/home" "$(command -v mc)" --config-dir "$fixture/mc" \
  alias set fixture "$endpoint" melt-test-key melt-test-secret
env -i HOME="$fixture/home" "$(command -v mc)" --config-dir "$fixture/mc" mb fixture/melt-test

export MELTFACE_TEST_S3_ADDR=127.0.0.1:19090 GIT_CONFIG_GLOBAL=/dev/null
export AWS_ACCESS_KEY_ID=melt-test-key AWS_SECRET_ACCESS_KEY=melt-test-secret
export AWS_CONFIG_FILE=/dev/null AWS_SHARED_CREDENTIALS_FILE=/dev/null AWS_EC2_METADATA_DISABLED=true
unset AWS_SESSION_TOKEN AWS_PROFILE AWS_DEFAULT_PROFILE MELT_CONFIG
nix develop -c cargo test --locked -p meltingface-store --test backend_parity
nix develop -c cargo test --locked -p meltingface-store --test backend_parity s3_parity -- --ignored --exact
nix develop -c cargo test --locked -p meltingface-web --test availability s3_lfs_browser_checks_metadata_and_preview -- --ignored --exact
nix develop -c cargo test --locked -p meltingface-web --test viewer s3_parquet_preview_uses_bounded_ranges -- --ignored --exact
nix develop -c cargo test --locked -p melt --test push_guard -- --ignored
nix develop -c cargo test --locked -p meltingface-service s3_mirror_rejects_quota_then_publishes_on_retry -- --ignored
SH
```

The dummy credentials live only in the fixture shell. The exit trap stops the
test service and discards its data. The [native Xet read regressions](../tests/xet_read/README.md)
can run in the same shell before `SH`; they use S3 when `MELTFACE_TEST_S3_ADDR`
is set. Each fixture chooses its own key prefix.

## Inspect storage

```sh
sudo -u meltingface melt fsck --data-dir /var/lib/meltingface --verify all
sudo -u meltingface melt gc --data-dir /var/lib/meltingface --offline --dry-run
```

Both commands accept `--json`. For a custom local SQLite file, pass its
`--db-url` or the service's `MELT_DB_URL`.

**`fsck`** compares on-disk LFS sizes to SQLite and to pointers in Git. It
walks commits from all refs, including merge parents, and finds missing LFS
objects even when SQLite never recorded them. It distinguishes filtered mirror
tip paths from historical-only objects that mirrors never download. A missing
object with a repository reference or active upload grant is an error, as is an
included missing object at a mirror tip, even after a failed resync. Unreadable
history and scans that hit the 200,000-commit cap also fail. `--verify all`
streams SHA-256 for every stored LFS blob; the default `sample` hashes up to 16
deterministically selected blobs. `--verify none` skips content hashing. An
integrity error or scan failure yields a nonzero exit status.

**`gc`** is a report only; it cannot delete a file or change a row.
`--offline` confirms that operators stopped every writer. The report protects
SQLite references, unexpired upload grants, and LFS pointers in reachable
history **and in other stored Git blobs** (commits can still be requested by
SHA after a ref is dropped). Queued or running jobs, mirrors marked syncing,
missing or untracked repos, unknown refs, and incomplete Git scans prevent
candidate recommendations. The stored-object walk also fails closed at two
million objects per repo. Some layout or I/O failures abort without a report.

Candidates must be at least 24 hours old by file mtime and any newer SQLite
creation or verification time. `--grace-hours` can raise that minimum.
Only actual LFS files and recognized `shard-<uuid>`, `xorb-<uuid>`, and
`manifest-<uuid>` regular files (canonical v4 UUID) in Xet staging directories
are candidates. Unknown staging files, published Xet CAS, mirror staging, and
SQLite rows alone are not candidates.
Treat the output as advisory for that stopped data directory, not as a deletion
list to reuse after the service starts. `safe: false` means candidates were
withheld; it is not a failed command if the report itself completed.

## Back up and restore

For the default layout on Linux, use the same `melt` version for backup and
restore. The steps below assume a protected backup mount and an alternate
restore parent that the service account can write. Both destinations must be
**absent**, with existing parents, and must not overlap their source trees.

1. Stop all writers as described above. Record the service version and back up
   deployment configuration and external credentials separately, including
   mirror token environment files. Prepare a private backup parent:

   ```sh
   sudo systemctl stop meltingface
   sudo install -d -m 0700 -o meltingface -g meltingface /backup/meltingface
   snapshot="/backup/meltingface/$(date +%Y%m%d-%H%M%S)"
   sudo -u meltingface melt backup --config /etc/meltingface/config.toml \
     --data-dir /var/lib/meltingface --to "$snapshot"
   ```

   This makes a full copy. It exports `meltingface.db` using `VACUUM INTO`,
   verifies SQLite integrity and foreign keys, and copies the required
   `secret.key`, Git repositories, content-addressed LFS blobs, and durable
   Xet data. Top-level `tmp/` and known Xet staging directories are not backed
   up. The manifest hashes the database, secret, and names and contents of every
   copied area. Protect the entire backup like production: it includes private
   repository content, credentials material, and the server signing key. Keep
   an independent protected copy; the manifest is not a signature and cannot
   defend against someone who can edit both it and the files.

2. Restore while stopped, to a fresh directory. For example:

   ```sh
   sudo install -d -m 0700 -o meltingface -g meltingface /restore/meltingface
   sudo -u meltingface melt restore --from "$snapshot" \
     --data-dir /restore/meltingface/data
   sudo -u meltingface melt fsck --data-dir /restore/meltingface/data --verify all
   ```

   Restore checks all copied payload bytes, validates SQLite and the secret,
   and checks LFS content against its SHA-256 filename. `--quick` skips only
   that last filename check. The output root is private (`0700`); the DB and
   secret use `0600`. LFS file modes are preserved. No WAL/SHM files are copied.
   Commands stage in a private sibling temporary directory and publish by an
   atomic no-replace rename. A verification failure leaves the named destination
   absent. After a crash, a `.melt-incomplete-*` sibling may remain; do not use
   it as a snapshot. A directory sync error after publication means the fully
   checked destination exists but power-loss durability was not confirmed.

3. Keep the original data untouched. Point a stopped service at the verified
   restore (or move it into place), set ownership to its service user if needed,
   restore deployment configuration and credentials, and then start it. Verify
   an authenticated `/api/whoami-v2`, a private download, and a mirrored
   download before ending the recovery window.

For a custom `db_url` or `secret_key_file`, the built-in backup command is not
supported. While holding the same offline window, use SQLite's backup tooling
for the actual database, copy the configured secret and the `repos/`, `blobs/`
and `xet/` trees, and record content hashes with your backup tooling. Verify the
copy and configure the restored database and secret paths before starting.
Do not accidentally snapshot a stale default path. The built-in command rejects
overrides it sees through `--config`, `MELT_CONFIG`, or the environment; pass
the service's effective config to detect them.

`fsck` does not reconstruct Xet shards or rehash Git objects by their Git IDs.
The restore manifest verifies the copied Git and Xet bytes, not their internal
wire-format semantics. These checks are not a complete substitute for a working
restore drill and authenticated download.

## Isolated regression fixtures

`cargo test -p melt --test storage_cli` drives the actual offline CLI over
temporary directories. `cargo test -p meltingface-service --test storage_restore`
also verifies bare Git refs, Xet data, SQLite rows, key reuse, hashes and modes,
and rejects unsafe destinations and altered snapshots. Neither uses real hub data.
