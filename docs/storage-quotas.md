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

Raw Xet CAS traffic and temporary staging files bypass the logical quota. LFS
and Xet upload handlers share in-process physical accounting:

* LFS writes reserve the declared object size on the actual staging filesystem
  before reading the body, including when LFS uses S3.
* Xet xorb writes reserve the maximum accepted body plus the maximum rebuilt
  footer overhead before reading the stream; `Content-Length` is untrusted.
* Shard metadata is first buffered in bounded memory. Before any disk writes,
  the server reserves the raw shard on the Xet filesystem and all reconstructed
  payloads on the LFS staging filesystem. It reserves optional read manifests
  separately or falls back to standard LFS downloads.
* Raw Xet shard and xorb writes are local even when LFS uses S3.

On Linux, reservations use `statvfs` on the actual staging and publication
paths (or their nearest existing parent). Local publication needs staging and
the destination on the same filesystem; S3 staging can use a separate mount.
The server refuses an upload if the estimated space would take a target
filesystem below `storage_reserve_bytes` (default 1 GiB). Independent limits
of 4 LFS, 8 xorb and 2 shard uploads prevent a slow body from taking another
protocol's upload slots. Body reads have idle and total deadlines. An upload
worker holds its reservation until ongoing file I/O and cleanup finish, even
after the requester disconnects. LFS batch requests are capped at 1000 objects.

This admission guard protects a reserve against estimated in-process upload
writes. It is not a hard filesystem or inode reservation and does not account
for concurrent mirror/import jobs, Git writes, other processes, or filesystem
metadata and allocation beyond the estimate. It does not impose a cumulative
or per-user CAS cap. Mounts reported as separate devices are accounted for
separately; do not treat pooled filesystems that share free space as isolated
capacity. Published xorbs, shards and read manifests are not
automatically deleted; a writer can consume upload headroom and prevent other
uploads while the reserve is still intact. For v0.1.0, restrict Xet writes to
trusted writers or disable native Xet with `MELT_XET_ENABLED=0`. A dedicated
filesystem or enforced filesystem quota can isolate CAS usage from other hub
data, but it does not make CAS available to others when full. Do not advertise
availability under untrusted native writers without a separately enforced CAS
budget and abuse controls. Physical admission failure returns `507 Insufficient
Storage` with `X-Error-Code: InsufficientStorage`.

## Other accounting rules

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
