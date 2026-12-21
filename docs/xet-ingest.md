# Xet operator reference

Meltingface accepts native Xet uploads from `huggingface_hub` 2.x clients and
can optionally advertise native Xet downloads for locally verified files.
Ordinary HTTP/LFS downloads remain the default. Upload ingest is enabled by
default; native downloads are opt-in.

The Xet upload path implements the CAS subset used by `huggingface_hub` 2.8.0
with `hf_xet` 1.8.2. Uploads from 0.x/1.x clients continue to use Git LFS.
Tested workflows and client scope are listed in the
[client compatibility notes](api-compat.md).

## Configuration

| Setting | Default | Effect |
| --- | --- | --- |
| `MELT_XET_ENABLED` (environment) | enabled | Set to `0`, `false`, `off`, or `no` to disable native Xet upload/download routes. An unrecognized value also disables them. Restart to apply. |
| `xet_reads_enabled` (TOML) / `MELT_XET_READS_ENABLED` | `false` | Opt in to native Xet read advertisement and read tokens. Requires Xet to be enabled and a reachable external `public_url`. |
| `public_url` / `--public-url` / `MELT_PUBLIC_URL` | derived from listen | Must be the external URL clients use. Token, CAS, and fetch URLs are built from it. |

For example:

```toml
public_url = "https://hf.example.com"
xet_reads_enabled = true
```

In the NixOS module set `publicUrl` and use
`services.meltingface.settings.xet_reads_enabled = true`. To disable Xet
uploads, set `MELT_XET_ENABLED=0` in the service environment.

When Xet uploads are disabled, the write-token route answers `404` and 2.x
uploads fail because the client has no automatic LFS fallback. Either enable
Xet on the server or set `HF_HUB_DISABLE_XET=1` on those clients to use LFS.
Existing Xet files remain on disk; disabling the feature does not delete them
or change ordinary HTTP/LFS downloads.

Write and read tokens are derived from the server secret (`secret.key` or the
configured `secret_key_file`). Rotating that secret invalidates outstanding Xet
tokens and fetch grants. Include it in protected backups.

## Upload ingest

The server exposes only the CAS surface needed by the supported client:

| Request | Behavior |
| --- | --- |
| `GET /api/{models,datasets}/{repo}/xet-write-token/{revision}[?create_pr=1]` | Requires repository write access. Returns `{accessToken, casUrl, exp}` and the `X-Xet-Cas-Url`, `X-Xet-Access-Token`, and `X-Xet-Token-Expiration` headers. `casUrl` is `{public_url}/xet/{repo_uuid}`. Mirrors answer `403`; a disabled server or missing revision answers `404`. |
| `POST /xet/{repo_uuid}/v1/xorbs/{prefix}/{hash}` | Stores a footerless xorb after rebuilding and validating its footer against the URL hash. Returns `200 {"was_inserted": bool}`. |
| `HEAD /xet/{repo_uuid}/v1/xorbs/{prefix}/{hash}` | Reports `200` when this repository holds the xorb, otherwise `404`. |
| `POST /xet/{repo_uuid}/v1/shards` | Validates the shard and its xorb references, then synchronously reconstructs each file into the configured blob store. Returns `200 {"result": 1, "shard_hash": "..."}`. The following Hub commit is what makes reconstructed files downloadable. |
| `POST /xet/{repo_uuid}/v1/telemetry` | Accepts and discards metrics with `200 {}`. |
| `/v1/chunks/...`, `/v1/xorb-grants/...`, `/v2/shards` | Intentionally answer `404` so the client takes its direct v1 upload path. |

Write tokens are HMAC-signed, valid for two hours, and bound to the repository
UUID, target branch or pull request revision, and write scope. The URL's
repository UUID must match the token. CAS requests for a mirror are refused,
and xorb/shard storage is isolated per repository, so one repository cannot
reconstruct files from another repository's xorbs. A reconstructed file gets a
repository-scoped upload grant for the commit that follows.

Payload and size guards:

| Guard | Value |
| --- | --- |
| Maximum xorb body | 96 MiB |
| Maximum shard body | 256 MiB |
| Maximum reconstructed file | 256 GiB |
| Maximum bytes reconstructed per shard | 1 TiB |
| Concurrent xorb ingests | 8 |
| Concurrent shard reconstructions | 2 |
| Concurrent LFS uploads (separate lane) | 4 |
| Maximum admission queue wait | 30 s |
| Upload body idle timeout | 60 s |
| Xorb request body deadline | 15 min |
| Shard request body deadline | 30 min |

The server reserves conservative local disk space before writing any payload
files and holds the reservation through staging and completion:

* LFS reserves the declared payload size before reading the body, including
  S3 local staging.
* Xorb uploads reserve the maximum accepted 96 MiB body plus the maximum
  footer overhead before reading the stream (the declared `Content-Length` is
  not trusted). The rebuilt footer is included in the stored file estimate.
* Shards are read into bounded memory. Before writing files, the server
  reserves space for the raw shard and the full planned reconstruction,
  including S3 local staging. A valid shard with no file entries is
  acknowledged with the usual `200` response but is not persisted.

Reservations check actual target filesystem free space against
`storage_reserve_bytes` (default 1 GiB). Capacity rejection returns `507
Insufficient Storage` with `X-Error-Code: InsufficientStorage`; hf_xet can
retry it as a server error. A saturated Xet admission lane responds with `503`
after its queue wait. A body timeout ends new writes for that body and holds
the lease through cleanup. Already-started filesystem or S3 publication work
can finish after a disconnect. See [physical disk guard](storage-quotas.md#physical-disk-guard)
for the limits of this check and the trusted-writer requirement for v0.1.0.

Oversized payloads answer `413`; malformed xorbs/shards, missing xorbs, hash or
size mismatches, missing sha256 metadata, and body deadlines answer `400`;
quota exhaustion answers `507`. Client validation failures are not `5xx`
because the client retries server errors. Mirrors and disabled repositories do
not accept Xet uploads.

## Native downloads (opt-in)

Enable `xet_reads_enabled` and leave upload ingest enabled. Set `public_url` to
the external URL and make sure clients can reach the token, CAS, and fetch
paths through any reverse proxy.

1. A successful native Xet shard ingest records a verified per-repository read
   manifest tying the file's SHA-256 and size to its Xet file hash and ordered
   xorb chunk ranges. The first verified layout for a given SHA-256 remains
   stable across retries. Git/LFS uploads, imports, mirrors, and older native
   ingests without a manifest stay on HTTP/LFS; raw shards are not indexed.
2. An authorized, non-ranged resolve `HEAD` carrying
   `Accept: application/vnd.xet-fileinfo+json` advertises `X-Xet-Hash` and
   `X-Xet-Refresh-Route` only when a matching local LFS pointer, manifest, and
   backing xorbs are present at their recorded sizes. Tree and paths-info
   responses never include `xetHash`. Normal `GET`, `Range`, `ETag`, and size
   behavior is unchanged.
3. The refresh route repeats normal Hub read authorization, pins the request
   to the exact commit and file, and issues a short-lived (15 minute) read token
   scoped to the repository and file. It records the originating Hub credential
   (or anonymous access) so later CAS requests recheck live repository access,
   token revocation, visibility, and repo-scoped claims.
4. `GET /xet/{repo_uuid}/v1/reconstructions/{file_hash}` returns ordered terms
   and signed fetch URLs valid for up to five minutes. Fetch URLs authorize one
   exact xorb byte range (rounded outward to complete chunks) and require the
   exact `Range` header. Bearer tokens and fetch grants are not interchangeable.
   V2 reconstruction requests answer `404` so clients use v1.

Fallbacks and upgrade behavior:

- Files with more than 8,192 segments, missing or truncated backing xorbs, or
  data without a verified read manifest are not advertised and continue on
  HTTP/LFS.
- Already-signed grants survive a server restart until expiry or until live
  access checks fail. Manifests written by this version persist even if
  advertising is later disabled and are included with durable Xet data in
  backups.
- `HF_HUB_DISABLE_XET=1` on the client selects HTTP/LFS and suppresses the
  negotiated `Accept` header.
- If a client has already selected native Xet and a later fetch fails,
  `huggingface_hub` does not automatically retry over HTTP. Disable Xet on the
  client to retry over HTTP/LFS. The plain HTTP path is subject to the client's
  50 GB download limit; larger downloads require native Xet, and native Xet
  transfers above 50 GB have not been verified.

Native read regressions (separate from the mandatory compatibility gate) cover
uploads, verified native downloads, resumed unaligned streams, exact signed
fetch ranges, pinned revisions, grants across restart, live revocation and
visibility changes, cross-repository/private access, and HTTP/LFS fallbacks.
See [`tests/xet_read/README.md`](../tests/xet_read/README.md).

## Storage, quotas, and operations

Xet state lives under the data directory in per-repository trees:

```text
{data_dir}/xet/repos/{repo_uuid}/
  xorbs/{ab}/{cd}/{64-hex-merklehash}.xorb   validated xorb with rebuilt footer
  shards/{aa}/{bb}/{64-hex-data-hash}        validated raw shard (audit/replay)
  tmp/                                       staging on the same filesystem
                                             (`xorb-<uuid>`, `shard-<uuid>`, `manifest-<uuid>`)
  read-v1/{ab}/{cd}/{sha256}                 verified read manifest, when eligible
```

Reconstructed file payloads are written through the configured LFS blob store,
while Xet xorbs, shards, manifests, and staging stay local even when S3 LFS
storage is configured. See [storage operations](storage.md) for backup,
restore, `fsck`, and `gc` behavior, and [namespace quotas](storage-quotas.md)
for quota accounting.

Operational notes:

- **Disk use and quotas:** raw xorbs and shards remain on disk alongside the
  reconstructed file payload. A newly uploaded file can therefore use roughly
  twice its size before any manual cleanup. Native Xet CAS is not charged to
  namespace storage quotas; the upload guard only reserves in-flight writes
  against actual free space minus `storage_reserve_bytes` (default 1 GiB).
  There is no hard cumulative raw-CAS cap and no automatic retention sweep for
  published Xet CAS, shards, or manifests. `melt gc` only reports recognized
  Xet staging files as candidates and never deletes published Xet data. For a
  hard total disk bound, use a filesystem quota or a dedicated data mount;
  otherwise monitor capacity and plan backups accordingly.
- **Backups:** `melt backup` includes durable Xet data and read manifests and
  skips Xet staging. Keep the server secret with the snapshot; restore and
  verify with the same `melt` version.
- **Reverse proxy:** allow long, unbuffered uploads and shard reconstructions
  on `/xet/`. Proxy read/send timeouts of at least 600 seconds are required;
  the deployment guide uses longer timeouts. See
  [nginx notes](deploy.md#nginx-notes).
- **Logging and credentials:** CAS bearer tokens travel in `Authorization`
  headers and fetch grants in query strings. Treat fetch URLs as credentials;
  exclude query strings and authorization headers from reverse-proxy access
  logs.
