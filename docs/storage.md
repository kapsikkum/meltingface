# Storage integrity and offline recovery

For namespace limits and logical byte usage, see [Namespace storage quotas](storage-quotas.md).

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
Only actual LFS files and recognized `shard-<uuid>` / `xorb-<uuid>` regular
files in Xet staging directories are candidates. Unknown staging files,
published Xet CAS, mirror staging, and SQLite rows alone are not candidates.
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
