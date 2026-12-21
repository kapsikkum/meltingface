# Namespace storage quotas

Quotas are optional. With no limit, a namespace is unlimited. These commands
use the same SQLite database as `melt serve` and can run while it is serving:

```sh
melt admin quota inspect --data-dir /var/lib/meltingface --namespace acme
melt admin quota set --data-dir /var/lib/meltingface --namespace acme --bytes 10737418240
melt admin quota remove --data-dir /var/lib/meltingface --namespace acme
```

Use `--namespace=-` for the shared namespace of legacy single-segment repos.
Names are case-insensitive. Limits can be set before the namespace is created.
Zero is a valid limit. Lowering a limit does not evict content or revoke accepted
reservations. While over limit, an operation can still finish a reservation or
write without increasing the namespace's logical usage.

## What counts

* `used_bytes` is the sum of exact, uncompressed LFS payload sizes associated
  with the namespace's repositories. One SHA-256 OID counts once per namespace,
  even across models, datasets, revisions, and repos. The same OID counts again
  in a different namespace, even when the store has only one physical copy.
* `reserved_bytes` is the additional capacity held for in-flight LFS PUTs,
  Xet shard reconstructions, import and mirror ingest, and verified upload
  grants awaiting publication. Reservations carry the expected byte size.
  Identical OID/size requests in one namespace share a charge, but each request
  holds its own reservation. If unverified declarations for the same OID
  disagree, accounting conservatively uses the largest outstanding size.
* Verified LFS and reconstructed Xet payloads use the same quota. Regular
  Git objects (including inline commit files that are not LFS pointers), Git
  packs and pointer text, raw Xet xorbs and shards, Xet read manifests, staging
  and temp files, and physical orphan blobs do **not** count. This is not a
  disk-space cap. Keep filesystem free-space guards and request and Xet limits
  in place independently.

## Physical disk guard

Raw Xet CAS traffic and temporary staging files bypass the logical quota.
LFS and Xet upload handlers share an in-process physical byte estimate that is
reserved before reading a body:

* LFS writes reserve the declared object size, including local staging for S3
  LFS storage.
* Xet xorb writes reserve the maximum accepted body plus the maximum rebuilt
  footer overhead before reading the stream; `Content-Length` is untrusted.
* Xet shard writes reserve the raw shard bytes plus the full planned
  reconstruction total, including local staging for S3 LFS storage.
* Raw Xet shard and xorb writes are local even when LFS uses S3.

Reservations use the data filesystem's actual `statvfs` free space and keep the
configured `storage_reserve_bytes` safety floor free. The floor defaults to
1 GiB for uploads and mirrors; set it to `0` only if the filesystem itself
provides an equivalent guard. A global cap of 8 concurrent LFS/Xet upload
writes bounds staging pressure. Upload bodies have server-side idle and total
deadlines, and LFS batch requests accept at most 1000 objects. RAII reservations
are released on completion, error, timeout, and request cancellation.

This guard bounds in-flight writes and keeps a free-space floor; it is not a
hard cap on cumulative published Xet CAS. Published xorbs, shards, and read
manifests remain on disk
and are never automatically deleted by `melt`; plan filesystem quotas,
capacity, and backups accordingly. Physical rejection returns `507 Insufficient
Storage` with `X-Error-Code: InsufficientStorage`.
* New imports require source LFS bytes for pointers in imported Git history;
  merely having the OID in the global store is not enough. Unreferenced LFS
  cache files are not copied. Mirrors charge LFS objects at selected tips that
  pass their filters. A mirror without a durable reference must verify bytes
  from its own upstream; global cache presence is not that proof. Mirror
  staging and physical deduplication are separate from logical charging.
* The accounting source is the durable repo-to-LFS reference index. Migration
  counts existing index entries and unexpired grants without scanning storage.
  Existing index omissions are not retroactively filled by this migration.
  Previously published OIDs stay charged to a repo after file, branch, or tag
  deletion, history rewrites, and mirror resyncs. Old commits can still be read
  by SHA. Deleting the repository releases its refs and holds. A move charges
  the destination for the repo's refs and live holds before releasing them in
  the source; if the move would exceed quota, the original name stays in place.
  Removing a mirror configuration alone does not delete the repo or its usage.

## Admission and recovery

SQLite serializes capacity checks with reservation writes and namespace moves.
LFS reserves when redeeming the signed PUT URL, before reading the body; LFS
batch requests do not hold capacity. Xet reserves the whole reconstruction
plan before writing reconstructed blobs; raw xorb transfer precedes this.
Imports and mirrors preflight the selected OIDs before LFS ingest. HF commits
and Git pushes require repo-scoped claims and hold publication capacity before
refs move. A reservation never authorizes downloading or claiming bytes.

HTTP quota rejection is `507 Insufficient Storage`; the typed Hub error is
`StorageQuotaExceeded`. Git reports a rejection from pre-receive. Failed
requests and mirror jobs release their own holds; previously verified, orphaned
physical blobs may remain for ordinary maintenance. Unfinished ingest holds
and unconsumed upload grants stop counting after 24 hours. A durable
publication record is different: it stays charged until the hub reconciles it
against actual Git refs, including on server restart. If the reconciliation
scan fails, it keeps the hold instead of guessing whether the write succeeded.

This uses the same byte accounting on filesystem and object-store backends.
It does not make multi-server publication or offline Git ref changes supported.
