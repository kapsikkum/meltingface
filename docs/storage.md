# Storage integrity, garbage collection, backup and restore

This page covers the operator tooling around `dataDir`:

| Command | Writes? | Purpose |
|---|---|---|
| `melt fsck` | no | Verify hashes/sizes and LFS pointer reachability |
| `melt gc` | no | Dry-run report of safe orphan candidates |
| `melt backup` | snapshot only | Consistent offline copy of the data directory |
| `melt restore` | fresh directory only | Restore and verify a snapshot |

`fsck` and `gc` open SQLite **read-only** (`Db::connect_read_only`) and the blob
store without creating directories. They are safe against a stopped server, a
half-restored directory, or a read-only mount. `gc` has no delete flag: it only
prints candidates.

## Data layout

```text
$DATA/
  meltingface.db                  SQLite (WAL); users, repos, pointers, refs
  secret.key                      HMAC secret for LFS URLs and Xet tokens
  repos/{repo_uuid}.git           bare git repositories (LFS pointers only)
  blobs/sha256/ab/cd/<64 hex>     immutable LFS blobs, mode 0444
  xet/repos/{repo_uuid}/xorbs/    Xet CAS, per repository
  xet/repos/{repo_uuid}/shards/
  xet/repos/{repo_uuid}/tmp/      Xet staging (in-flight writes)
  tmp/                            LFS upload staging (in-flight writes)
```

`blobs/` is shared by every repository and content-addressed. `xet/` is
per-repository on purpose (a shard must never rebuild another repo's private
blob). `secret.key` is not optional: losing it invalidates signed upload URLs
and Xet tokens derived from it.

## `melt fsck`

```sh
sudo -u meltingface melt fsck --data-dir /var/lib/meltingface
sudo -u meltingface melt fsck --data-dir /var/lib/meltingface --verify all --json
```

Checks:

* Every blob under `blobs/sha256` is compared with its `lfs_objects.size`.
  `--verify all` re-hashes every file against its oid; the default `sample`
  hashes at most `--sample` (16) deterministic entries; `--verify none` keeps
  only the cheap size checks.
* Every LFS pointer reachable from **every reference and every commit** of every
  repository is classified:
  * `present` — the blob is in the store;
  * `missing` — no blob, and the repository either has a `repo_lfs_refs` row
    for it or the path is not excluded by its mirror filter. This is an error;
  * `filtered` — every path for this oid is rejected by the mirror's
    `--include`/`--exclude` globs. Mirror filters only decide downloads, so the
    commit still contains the pointer; this is expected;
  * `not mirrored` — no blob and no database reference, but the mirror never
    promised it: either the oid appears only in history older than the published
    tips (mirrors fetch bytes for tips only) or the mirror is not in `ready`
    state yet. Expected policy, not data loss, so no error is raised.
  * `unrecorded` — blob present but `repo_lfs_refs` is missing the edge.
    Downloads through the LFS API authorize on that row, so this is a warning
    worth fixing with a normal commit or resync.
* `lfs_objects` rows, `repo_lfs_refs` edges, blob files, and git directories are
  cross-checked in both directions. Orphan files, orphan rows, stale refs,
  missing git directories and untracked git directories are reported.
* References outside `refs/heads/`, `refs/tags/` and `refs/pr/` (for example an
  interrupted mirror import under `refs/mirror-import/`) are walked anyway and
  reported as `uncertain-ref`.

Exit status is non-zero when any `error` finding exists (missing blob, size or
hash mismatch, unreadable repository). `--json` prints the full report; the
human output ends with the same counts.

History walks are capped at
`meltingface_git::MAX_HISTORY_COMMITS` (200,000 commits). A truncated walk is an
error in the report because reachability is then incomplete; split the work or
raise the cap in code before trusting the result.

## `melt gc`

```sh
sudo -u meltingface melt gc --data-dir /var/lib/meltingface
sudo -u meltingface melt gc --data-dir /var/lib/meltingface --grace-hours 72 --json
```

This is a **dry-run**. It never deletes or updates a row. A candidate is only
reported as safe when all of the following hold:

1. It is not referenced by `repo_lfs_refs`.
2. It is not referenced by an LFS pointer in any git history reachable from any
   reference. The mark phase walks history, not just tips, because a filter can
   leave pointers without rows and an interrupted import can leave refs without
   a database edge.
3. It has no unexpired row in `lfs_upload_grants`. A grant is the only proof
   that an upload belongs to a repository before a commit references it.
4. It is older than the retention window (`--grace-hours`, default 24). Age is
   the smaller of `lfs_objects.created_at` and the file mtime, so a fresh file
   with an old row stays protected.
5. The whole data directory is unambiguous: no queued or running job, no
   `repos/*.git` directory without a row, no broken or non-public reference, no
   truncated history scan, and no unreadable repository.

If any condition fails, would-be candidates are listed under `deferred_lfs` /
`deferred_xet_staging` and `safe` is `false`. Fix the blocker (finish the job,
remove the stale ref intentionally, restore the missing directory) and rerun.

Two candidate classes exist:

* `disk-without-database-row` — bytes no row knows about (failed upload,
  interrupted mirror download before `record_object`);
* `database-row-without-references` — a row and usually a file that no repo,
  grant, or git history mentions.

Xet staging candidates are regular files under `xet/tmp/` and
`xet/repos/*/tmp/`. They are leftovers from `write_atomic` (an interrupted xorb
or shard upload). Xet uploads are HTTP requests, not jobs, so the retention
window is the only protection for in-flight writes: keep it longer than the
longest upload you allow. Xorbs and shards themselves are not GC candidates
here; per-repository CAS retention is a separate policy.

Deleting the reported candidates is intentionally manual. If you do it, delete
the file and (for `database-row-without-references`) the `lfs_objects` row in
the same maintenance window, then run `melt fsck` again.

## Backups and restore

### Backup (offline)

1. Stop writes: `systemctl stop meltingface`. Wait for the unit to exit; the
   snapshot must not race a mirror sync or an upload.
2. Check free space at least twice the current `blobs/` + `repos/` size. The
   snapshot is a full copy on first run; later copies are incremental only if
   your transport (for example `rsync --link-dest`) deduplicates.
3. Snapshot:

   ```sh
   sudo install -d -m 0700 -o meltingface -g meltingface /backup/meltingface
   sudo -u meltingface melt backup \
     --data-dir /var/lib/meltingface \
     --to "/backup/meltingface/$(date +%Y%m%d-%H%M%S)"
   ```

   `melt backup`:

   * exports the database with `VACUUM INTO` into a single consistent file;
   * copies `repos/`, `blobs/` and `xet/`, preserving modes, and skips any
     directory named `tmp` (stale staging is not state);
   * copies `secret.key` with mode `0600`;
   * writes `meltingface-backup.json` with the database sha256, the secret
     sha256, and a sha256 over each area's sorted `path\0size` list.

   The destination must be empty or absent. It must not be inside `dataDir`.

   A custom `db_url` is not supported: the command requires
   `{dataDir}/meltingface.db` so it can produce a consistent single-file copy.
   Likewise it backs up `{dataDir}/secret.key`; if `secret_key_file` points
   elsewhere, copy that file alongside the snapshot. For a custom database,
   snapshot it with the database's own tooling and record that alongside the
   manifest.

4. Copy the snapshot off-host and protect it like the live data directory. It
   contains `secret.key`, password hashes and tokens, so it is as sensitive as
   the server.

### Restore (offline)

1. Stop the service: `systemctl stop meltingface`.
2. Restore into a **fresh** directory (the command refuses a non-empty one):

   ```sh
   sudo -u meltingface melt restore \
     --from /backup/meltingface/20260101-030000 \
     --data-dir /var/lib/meltingface-restored
   ```

   The restore verifies the manifest, every area digest (file list and sizes),
   the database sha256 and `PRAGMA integrity_check`, the secret sha256, and —
   unless `--quick` is passed — re-hashes every file under `blobs/sha256`
   against its oid and fan-out directory. A mismatch aborts before the service
   starts.

3. Keep the original directory untouched until the restored copy passes checks.
   Do not copy stale `-wal`/`-shm` files: the snapshot is a single database
   file and the next start recreates WAL state.
4. `chown -R meltingface:meltingface <dataDir>` if you restored as another
   user.
5. Start the service. `melt serve` applies migrations on open. Then:

   ```sh
   sudo -u meltingface melt fsck --data-dir /var/lib/meltingface-restored --verify all
   ```

   `fsck` must exit zero. Spot-check `/api/whoami-v2`, a client download, and
   one private repo's token access.
6. Only then move the restored directory into place, or point the unit's
   `dataDir` at it.

### Regression fixture

`crates/meltingface-service/tests/storage_restore.rs` is an isolated test that
does the whole procedure against temp directories: it creates a real secret,
database rows, a bare repository with an LFS pointer and a content-addressed
blob, backs up, restores to a fresh directory, and asserts the secret bytes, the
database rows, the git ref and the blob hash all match. It also checks that a
non-empty destination is refused.

## Known gaps

* `fsck` does not reconstruct Xet shards or compare them with the LFS blobs;
  it verifies the plain `blobs/` tree that clients download. Xet CAS integrity
  (footers, chunk ranges) is covered by the Xet upload tests, not by fsck.
* `gc` reports but never deletes, and does not report unreferenced xorbs/shards,
  empty per-repo Xet trees, or old audit/job rows. A future retention job should
  add those after the same mark phase.
* `melt backup` assumes the default database path and `{dataDir}/secret.key`;
  custom `db_url` or `secret_key_file` setups need manual copies plus a note in
  the manifest (see the backup section).
* History walks are bounded and single-node. A repository with more than
  200,000 reachable commits needs a higher cap or a partial, ref-scoped run.
* Blob re-hashing reads every byte; on a multi-terabyte store use the default
  sample for routine checks and `--verify all` for a restore or a suspicion.
