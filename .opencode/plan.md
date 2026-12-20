# 🫠 meltingface — Self-hosted Hugging Face–compatible model hub

Name: **meltingface** (🫠 melting face emoji = logo/favicon; Hugging Face's melted homelab cousin).
Identifiers: crates `meltingface-*`, binary `melt`, NixOS `services.meltingface`, env `MELT_*`, token prefix `melt_`, default host `meltingface`.


## 1. Goal

A Gitea-like, self-hosted hub for ML models and datasets that:

- Speaks the Hugging Face Hub HTTP API well enough that unmodified clients work by
  setting `HF_ENDPOINT=http://meltingface:8080`: `huggingface_hub` (`hf_hub_download`,
  `snapshot_download`, `upload_folder`, `create_repo`, `HfApi.*` read calls),
  `hf` / `huggingface-cli`, `transformers`, `diffusers`, `datasets` (file-based loading),
  `sentence-transformers`, `llama.cpp`/`vllm` loaders that go through `huggingface_hub`.
- Speaks git smart-HTTP + Git LFS so `git clone`, `git lfs pull`, `git push` work.
- Mirrors repos from huggingface.co (or any HF-compatible endpoint) with commit SHAs
  identical to upstream, scheduled resync, include/exclude filters, gated-repo tokens.
- Multi-user, organizations, private repos, scoped access tokens, web UI.

### Non-goals (explicit)

- Spaces runtime, Inference API/Endpoints, dataset viewer/parquet conversion, discussions/PR
  review UI (refs/pr/* are stored and served, but no review workflow), billing, multi-node HA.
- **Serving** downloads through the Xet protocol. We never emit `X-Xet-Hash`,
  `Link: <...>; rel="xet-auth"`, `X-Xet-Refresh-Route` or `xetHash`, so every client version
  downloads over plain `resolve` regardless of `hf_xet`. (Xet *upload* ingest is in scope from
  M3, §4.5 — 2.x cannot be steered back to LFS by the server.)
- Single-node deployment. One process, one data dir, SQLite by default.

### Assumptions

- Clients pinned for compatibility testing: `huggingface_hub` **2.8.0 (primary target)**, plus
  1.33.0 and 0.36.2 for legacy support — all three in CI. 2.x moved to `httpx2`, hard-depends on
  `hf-xet`, and validates ETag/commit charset; 0.x has its own payload quirks (see §4).
  Wire truth: `docs/api-compat.md`.
- Storage sizes: tens of TB possible; individual files up to ~100 GB (large GGUF / shards).
  Note that 1.x/2.x refuse plain-HTTP downloads above 50 GB per file, so such files are served
  but not fetchable by these clients — documented, not worked around (§4.2).
- Users: a handful to a few hundred. Throughput limited by disk/network, not CPU.

## 2. Tech stack (Rust)

| Concern | Choice | Notes |
|---|---|---|
| Runtime / HTTP | `tokio`, `axum`, `tower-http` | trace, request-id, timeouts, body limits, CORS off by default |
| Git object read | `gix` (gitoxide) | tree walking, blob read, commit/ref resolution |
| Git object write | `gix` | tree + commit construction for HF commit API; ref CAS updates |
| Git smart-HTTP | `git upload-pack` / `git receive-pack --stateless-rpc` via `tokio::process` | gix server-side protocol not mature; the `git` binary is a runtime dependency (Nix wrapper pins it) |
| DB | `sqlx` (SQLite default, Postgres feature flag) | compile-time checked queries, migrations in `migrations/` |
| Blob store | own trait over local FS; `object_store` crate for S3 later | content-addressed by sha256 |
| HTTP client | `reqwest` (rustls, stream) | upstream mirroring, range resume |
| Hashing | `sha2`, `sha1` (git blob ids) | streamed hashing during write |
| Auth | `argon2` (passwords), sha256-hashed tokens, `tower-sessions` (UI) | |
| Templates/UI | `askama` + htmx + small CSS; `pulldown-cmark` + `ammonia` (sanitize) | model card rendering |
| YAML | `serde_yaml` (or `serde_norway`) | README frontmatter -> cardData/tags |
| Search | SQLite FTS5 (Postgres: `tsvector`) | repo id, tags, card text |
| Config | `figment` (TOML + `MELT_*` env) | |
| CLI | `clap` | `serve`, `admin user add`, `mirror add`, `gc`, `fsck`, `import` |
| Observability | `tracing`, `tracing-subscriber` JSON, `/metrics` via `metrics-exporter-prometheus` | |
| Packaging | Nix flake (`crane`), NixOS module `services.meltingface` | deploy via `~/.nixos-config` |
| Tests | `cargo nextest`, Python pytest harness with real `huggingface_hub`, `git`, `git-lfs` | |

## 3. Architecture

### 3.1 Workspace layout

```
meltingface/
  Cargo.toml                (workspace)
  flake.nix
  crates/
    meltingface-core/           ids, RepoType, Revision, errors (HF error codes), config types
    meltingface-store/          BlobStore trait, FsBlobStore, LFS pointer parse/emit, tmp+fsync+rename writes
    meltingface-git/            gix wrappers: resolve rev, list tree, read blob, build commit, CAS ref update, smart-HTTP spawn
    meltingface-db/             sqlx models, migrations, queries
    meltingface-auth/           users, orgs, tokens, permission checks (one `authorize(actor, repo, action)` fn)
    meltingface-api/            axum routers: HF API, resolve, LFS batch, git HTTP
    meltingface-mirror/         upstream client, sync engine, job queue + scheduler
    meltingface-xet/            (M3) write tokens, xorb/shard CAS, file reconstruction (§4.5)
    meltingface-web/            UI routes + askama templates + static assets
    melt/                   bin: CLI + server wiring
  migrations/
  tests/
    compat/                 pytest suite (huggingface_hub, git, git-lfs) against a spawned server
    fixtures/
  nix/module.nix
```

### 3.2 Data layout on disk

```
$DATA/
  repos/{models|datasets}/{namespace}/{name}.git     bare git repos (pointer files only for LFS content)
  blobs/sha256/ab/cd/abcd...                          content-addressed LFS objects (immutable, 0444)
  xet/xorbs/..., xet/shards/...                       Xet CAS subset (M3; reconstructed files land in blobs/)
  tmp/                                               in-flight uploads/downloads (same filesystem as blobs/ for atomic rename)
  meltingface.db                                         SQLite (WAL mode)
```

- Repo dir keyed by internal repo id is safer for renames: use `repos/{repo_uuid}.git` and
  map names in DB. **Decision: use UUID paths** (renames/moves become a DB update).
- Blobs shared across all repos (dedupe across mirrors and forks).

### 3.3 What is LFS vs regular

- Mirrored repos: whatever upstream decided (pointer in git => LFS).
- HF commit API uploads: preupload rule identical to HF: LFS if size >= 10 MiB, or matches
  `.gitattributes` LFS patterns of the target revision, or binary sample detection
  (null bytes in first 512 bytes). `size == 0` is forced to `regular` client-side; we do the
  same. `uploadMode` is only ever `lfs` or `regular`. This decision matters even in 2.x, where
  the client then ignores it and uploads via Xet (§4.5) — preupload is still called first and
  `shouldIgnore` still decides what enters the commit.
- git push: client decides via its `.gitattributes`.

### 3.4 Database schema (initial)

- `users(id, username UNIQUE, email, password_hash, is_admin, created_at, disabled)`
- `orgs(id, name UNIQUE, created_at)`; `org_members(org_id, user_id, role: read|write|admin)`
- `namespaces(name UNIQUE, kind: user|org, owner_id)` — single namespace table so user/org names can't collide
- `tokens(id, user_id, name, token_hash UNIQUE, scope: read|write, created_at, last_used_at, expires_at)`
- `repos(id UUID, type: model|dataset, namespace, name, private, gated, disabled, created_at, updated_at, default_branch, mirror_id NULL, card_data JSON, tags, pipeline_tag, library_name, downloads, likes)`
  UNIQUE(type, namespace, name)
- `repo_collaborators(repo_id, user_id, role)`
- `lfs_objects(oid PK, size, created_at, verified_at)`
- `repo_lfs_refs(repo_id, oid)` — which repos reference which blob (for auth on LFS download and GC)
- `xet_xorbs(id PK, size, created_at)`, `xet_shards(id PK, size, created_at)`,
  `xet_chunks(chunk_hash PK, xorb_id, offset, length)` — M3 Xet ingest index; layout and
  semantics in `docs/xet-ingest.md` (reconstruction only, files still land in `blobs/sha256/`)
- `mirrors(id, repo_id, upstream_endpoint, upstream_repo, upstream_type, include_globs, exclude_globs, revisions, token_ref, schedule, last_sync_at, last_upstream_sha JSON, state)`
- `jobs(id, kind, payload JSON, state: queued|running|done|failed, attempts, progress JSON, error, created_at, started_at, finished_at, lease_until)`
- `commits_index(repo_id, sha, parent, author, date, title)` — optional cache for UI log; can be filled lazily from git
- `repos_fts` (FTS5 over id, tags, card text)
- `audit_log(id, actor, action, target, at, details)`

### 3.5 Concurrency model

- Per-repo async mutex (in-process `DashMap<RepoId, Arc<Mutex>>`) around ref updates, plus
  git's own lockfiles. Single node only — documented.
- Ref update = compare-and-swap on old sha; HF `parentCommit` maps directly to the expected old sha.
- Blob writes: stream to `tmp/`, hash while writing, fsync, `rename` into place; if the target
  exists, discard tmp (idempotent, race-free).
- SQLite WAL, a single writer pool connection for writes, read pool for reads.

## 4. HF API compatibility surface

All routes exist for `models` (no prefix in file URLs) and `datasets` (`/datasets/` prefix in
file URLs, `/api/datasets/` in API). Repo ids are `namespace/name`; legacy no-namespace ids
(e.g. `gpt2`, `bert-base-uncased`) must be supported for mirrored canonical repos —
**store them under a reserved empty namespace and route single-segment ids** (route ambiguity
with `/{repo}/resolve` must be handled by matching on `resolve|blob|tree|raw` segment).

Revisions arrive URL-encoded as **one path segment** (`quote(rev, safe="")`: `refs%2Fpr%2F1`,
`main`, 40-char sha, `feature%2Ffoo`). File paths keep literal `/` between segments and encode
everything else (spaces, `#`, `?`, UTF-8). Repo ids are never encoded — the client validates
them, so a bare `gpt2` request really is `/gpt2/resolve/...`.
Resolution order: full sha → branch → tag → `refs/...` literal. Unknown → `RevisionNotFound`.

### 4.1 Read endpoints (M1)

| Endpoint | Used by | Notes |
|---|---|---|
| `GET /api/{models,datasets}/{repo}` | `model_info`, `repo_exists`, `revision_exists` | default branch; `repo_exists` = catching `GatedRepoError` → true, `RepositoryNotFoundError` → false |
| `GET /api/{t}/{repo}/revision/{rev}` | `model_info(revision=)`, `snapshot_download` | **`id` and `sha` are both mandatory** (2.x asserts `sha` and validates it against `[\w-]+`); always return `sha`. `siblings[{rfilename, size?, blobId?, lfs?: {sha256, size, pointerSize}}]` — 0.x builds its whole file list from `siblings`, 1.x/2.x use the tree instead. Honor `?blobs=true` (also `True` from 0.x) and repeated `expand=`; extra keys are harmless |
| `GET /api/{t}/{repo}/tree/{rev}/{path?}` | `list_repo_tree`, `list_repo_files` | `?recursive=`, `?expand=`; bare JSON array of `{type: file\|directory, path, oid, size (files only), lfs?: {oid, size, pointerSize}}` — `type`, `path` and `oid` are hard indexes; **never** send `xetHash` (it seeds the client's tree cache and switches downloads to Xet with no HEAD); paginate with an **absolute** `Link: <...>; rel="next"` — 0.x hands it straight to `requests` |
| `POST /api/{t}/{repo}/paths-info/{rev}` | `get_paths_info`, `HfFileSystem`, `CommitOperationCopy` | **form-encoded only** (`paths` repeated, `expand`), no client sends JSON; same items as the tree endpoint with `blob_id` = git sha1; unknown paths are silently omitted, never a per-path 404. `file_exists` does *not* use this — it HEADs `resolve` |
| `GET /api/{t}/{repo}/refs` | `list_repo_refs` | `{branches, converts: [], tags, pullRequests?}` — **`converts` is a hard index**, omitting it is a `KeyError`; each entry `{name, ref, targetCommit}`; `pullRequests` only when `include_prs=1` |
| `GET /api/{t}/{repo}/commits/{rev}` | `list_repo_commits` | the query key is literally `expand[]`; items `{id, authors[].user, date, title, message}`; absolute `Link` pagination, newest first |
| `GET /api/models`, `GET /api/datasets` | `list_models`, `list_datasets` | `search, author, filter, sort, direction, limit, full, cardData, config, expand`; `filter`/`search` repeatable; remap `last_modified→lastModified`, `trending_score→trendingScore`, `created_at→createdAt`; absolute Link; only visible repos |
| `GET\|HEAD /{repo}/resolve/{rev}/{path}`, `/datasets/{repo}/resolve/...` | all downloads | see 4.2 |
| `GET /api/whoami-v2` | `whoami`, login | `name` and `orgs[]` (each with `name`) are indexed directly; `auth.accessToken.{role, displayName}` optional; 401 for a bad token, 429 is expected and special-cased |

### 4.2 `resolve` semantics (most important; exact headers)

Derivation: `docs/api-compat.md` §1. For HEAD and GET:

| Header | Requirement |
|---|---|
| `X-Repo-Commit` | **MUST** on every 200 **and** every 404/401 for a resolve: resolved 40-char sha. 2.x validates `[\w-]+`. Missing or invalid ⇒ `FileMetadataError` ⇒ `LocalEntryNotFoundError` |
| `ETag` | **MUST** on 200, strong and quoted, matching `[\w-]+`: git blob sha1 for regular files, the real content sha256 for LFS |
| `X-Linked-Etag`, `X-Linked-Size` | LFS files; take precedence over `ETag`/`Content-Length` when present |
| `Content-Length` | **MUST** on every 200. 0.x requires it unconditionally; 1.x/2.x only tolerate its absence when Xet metadata is present, which we never send |
| `Accept-Ranges: bytes` | recommended; enables resume |
| `Content-Disposition` | optional, progress-bar display only |

- HEAD arrives with `Accept-Encoding: identity` — never compress resolve responses. 2.x HEAD
  also sends `Accept: application/vnd.xet-fileinfo+json`; answer 200 with normal headers and
  ignore it (a 406 breaks every download).
- We serve bytes directly (200) instead of 302 to a CDN; huggingface_hub accepts both. If we
  ever 302, the metadata above must sit on the 302 response itself, since the client follows to
  the foreign host without `Authorization`.
- Ranges: `bytes=N-`, `bytes=N-M`, `bytes=-N` → 206 + `Content-Range: bytes N-M/total` (the
  client reads the total from there). A `416` must also carry `Content-Range` — it lands in the
  error message. Answering `Range` with 200 is handled but wasteful.
- Errors: status + `X-Error-Code` + single-line `X-Error-Message` + JSON `{"error": "..."}`
  (the body is cosmetic, the code is functional). `X-Request-Id` surfaces as
  `HfHubHTTPError.request_id`.
  - repo missing or private, anonymous: `401` **with** `X-Error-Code: RepoNotFound`. Both are
    required: the client's 401→`RepositoryNotFoundError` remap is anchored `^https://`, so over
    plain HTTP a bare 401 is a generic `HfHubHTTPError`.
  - repo missing, authenticated: `404` + `RepoNotFound`; a bare 404 without the code is also a
    generic `HfHubHTTPError`.
  - `RevisionNotFound` 404, `EntryNotFound` 404 — still send `X-Repo-Commit` on the 404 so the
    client caches non-existence for that commit; `GatedRepo` 403/401.
  - disabled repo: 403 with `X-Error-Message: Access to this resource is disabled.` — matched on
    that exact string.
  - egress cap: 403/429 + `X-Error-Code: EgressLimitReached` (2.x only → `EgressLimitError`).
  - bad token: 401 with `X-Error-Message: Invalid credentials in Authorization header`; that is
    the message that suppresses the 401→`RepoNotFound` remap.
- `file_exists` is HEAD `resolve` mapped to `False` on `EntryNotFound`/`RevisionNotFound`/
  `RepoNotFound` and re-raises `GatedRepoError`, so the codes above are load-bearing there too.
- Single-file cap: 1.x/2.x refuse plain-HTTP downloads of a file > 50 GB. With Xet never
  advertised this is exactly our case — document the limit.
- Serve via `tokio::fs::File` + `ReaderStream` with a large buffer; consider `sendfile` later if
  CPU shows up in profiling.
- Increment download counter only for a designated file per repo type (HF counts `config.json` /
  a few known files) — keep simple: count GETs on `config.json` / `model_index.json` /
  first `*.gguf`; dataset: any file under `data/` capped once per IP per day. Low priority.
- Symlink tree entries (mode 120000): refuse to serve (404) — avoids path confusion.

### 4.3 Write endpoints (M3)

| Endpoint | Notes |
|---|---|
| `POST /api/repos/create` | body `{name, organization: str\|null, visibility: "public"\|"private", type?}` on 1.x/2.x, `{name, organization, private: bool, type}` on 0.x — **accept both**, map `private` → `visibility`, default a missing `type` to `model`. 2xx + `{"url": ...}` (`d["url"]` is a hard index). `409` when it exists (swallowed by `exist_ok`; `403` is also tolerated). Never put `Cannot create repo: another conflicting operation is in progress` in a 409 body — the client retries forever |
| `DELETE /api/repos/delete` | `{name, organization, type}`; body ignored; `404` + `RepoNotFound` when absent so `missing_ok=True` works |
| `POST /api/repos/move` | `{fromRepo, toRepo, type}` — both ids `ns/name`; DB-only thanks to UUID paths |
| `PUT /api/{t}/{repo}/settings` | accept `{gated, visibility}` (1.x/2.x) and `{gated, private, xetEnabled}` (0.x); ignore `xetEnabled`; the client rejects an empty payload itself, so an empty body is a bug on our side |
| `POST /api/{t}/{repo}/preupload/{rev}` | in `{files:[{path, sample(base64, first 512 B), size}], gitIgnore?}`, out `{files:[{path, uploadMode: lfs\|regular, shouldIgnore}]}`. `shouldIgnore` is a hard index — **MUST** be present on every element. `oid` is optional but **omit it**: the client compares it against a sha256 (`lfs`) or a git blob sha1 (`regular`) and a mismatch silently drops the file from the commit. `size == 0` ⇒ `regular`. `"xet"` is not a valid `uploadMode`. `gitIgnore` is sent only when the commit contains `.gitignore`; otherwise read it from the target revision |
| `POST /{repo}.git/info/lfs/objects/batch` (and `/datasets/...`) | `operation`, `transfers`, `hash_algo: sha256`, optional `ref.name`; always answer `"transfer": "basic"`. Upload actions: `upload` (PUT href) and optional `verify`; **omit `actions` entirely when the object already exists**; per-object failures stay HTTP 200 with `error: {code, message}`; repository-level 401 needs `LFS-Authenticate: Basic realm="..."`, 403 for read-only users on `upload`; download action `download` with working `Range` |
| `PUT /lfs/upload/{oid}` (our href) | stream to tmp, verify sha256 + size, rename; short-lived signed token in the query string — the client sends **no** `Authorization` header on this PUT |
| `POST /lfs/verify` | `{oid, size}` → 200 if present; the client sends auth headers here |
| `POST /api/{t}/{repo}/commit/{rev}` | `application/x-ndjson`, exactly five keys: `header {summary, description, parentCommit?}`, `file {path, content(base64), encoding: "base64"}`, `lfsFile {path, algo: sha256, oid, size?}`, `deletedFile {path}`, `deletedFolder {path}`. There is no `copyFile` key — copies come through `paths-info` + `file`/`lfsFile`, and copied `lfsFile` entries omit `size`, so derive it. `?create_pr=1` ⇒ new `refs/pr/N` off `rev`; response `{commitUrl, commitOid, pullRequestUrl?}` where `commitUrl` **MUST** contain the literal `/commit/` (the client derives `repo_url` with `split("/commit/")[0]`) and `pullRequestUrl` **MUST** match `.*/discussions/(\d+)` (else `RuntimeError: Unexpected response from the hub`) |
| `POST /api/{t}/{repo}/branch/{branch}` / `DELETE` | `startingPoint` (raw, unquoted revision); `409` when it exists; `400` for illegal names such as `refs/pr/5` |
| `POST /api/{t}/{repo}/tag/{rev}` / `DELETE /tag/{tag}` | `{tag, message?}` with the revision in the path; `message` ⇒ annotated tag; `409` when it exists |
| `POST /{repo}.git/info/lfs/locks/verify` | `{"locks": [], "next_cursor": ""}` to silence the `git lfs` warning |

`409` from a `parentCommit` CAS mismatch surfaces as `HfHubHTTPError`, `400` as `BadRequestError`.

2.x's `upload_folder` is a streamed multi-commit pipeline when Xet is available: preupload in
batches of 64, then **one fast-forward commit per adaptive batch** on the same ref (starting at
256 files, message suffix `(part N)`, `retry_on_error`, never `create_pr`). So the commit endpoint
must stay cheap and must accept many rapid sequential fast-forwards on one branch, with
`parentCommit` absent. A no-op upload skips the commit and calls
`repo_info(revision=...)` instead, from which the client synthesises a `CommitInfo` — that
endpoint must be accurate and fast.

Commit construction: load parent tree with gix, apply ops into an in-memory tree editor, write
pointer blobs for `lfsFile` (`version https://git-lfs.github.com/spec/v1\noid sha256:...\nsize N\n`),
verify every referenced LFS oid exists in the blob store, write tree + commit (author = user,
committer = server), CAS the ref. Then: insert `repo_lfs_refs`, reindex card/tags if `README.md`
changed, bump `updated_at`.

### 4.4 Git smart-HTTP (M3, read-only part in M1)

- `GET /{repo}.git/info/refs?service=git-upload-pack|git-receive-pack`
- `POST /{repo}.git/git-upload-pack`, `POST /{repo}.git/git-receive-pack`
- Also accept the HF style URL without `.git` (`git clone http://host/org/model`).
- Auth: HTTP Basic (`username:token`) or Bearer. Anonymous read for public repos.
- Spawn `git {upload,receive}-pack --stateless-rpc <dir>`, stream request body in (handle
  `Content-Encoding: gzip`), stream stdout out. Set `GIT_PROTOCOL` from header for v2.
- Push integration: a `post-receive` hook is awkward cross-process; instead, after
  `receive-pack` exits, the server diffs refs (snapshot before/after) and indexes new commits
  for LFS pointers, card changes, and `repo_lfs_refs`. Reject pushes to mirror repos.
- Missing, wrong-sized, or unclaimed LFS objects reject the whole push **before refs move**.
  Smart HTTP overrides `core.hooksPath` with a private server-owned directory. The pre-receive
  hook checks regular-file pointers in all commits newly reachable from the proposed refs,
  including intermediate commits and merge parents, using Git's quarantine and a read-only
  SQLite connection. It verifies the on-disk size and requires a durable reference or a live,
  size-matched upload grant for this repository. Existing history is not rescanned on every
  push. Deletions need no scan. The check has a time and work budget; split large pushes that
  hit it. `git lfs push` still uploads through the batch API before `git push`.
- `git-lfs` client needs `/{repo}.git/info/lfs/...` and `locks` API — implement `/locks/verify`
  returning empty to avoid the warning; full locking is a non-goal.

### 4.5 Xet upload ingest (M3)

`huggingface_hub` 2.x picks its upload path from `is_xet_available()` alone and `hf-xet` is a hard
dependency of 2.8.0, so on a normal install every `upload_file`, `upload_folder`, `create_commit`
and `preupload_lfs_files` call goes to Xet — **with no server-side veto**. `preupload`'s
`uploadMode` cannot steer it (`"xet"` is not a valid value) and `"xet"` is gone from the LFS
`transfers` list. The only way to keep a 2.x client on LFS is `HF_HUB_DISABLE_XET=1` in its env.

Decision: implement the write half of the protocol instead of shipping an env-var requirement.

- `GET /api/{t}/{repo}/xet-write-token/{rev}[?create_pr=1]` → the three headers the client
  requires: `X-Xet-Cas-Url`, `X-Xet-Access-Token`, `X-Xet-Token-Expiration`. Short-lived token,
  scoped to repo + operation; a failure here aborts the upload with `HfHubHTTPError`/`ValueError`,
  never a silent LFS fallback.
- A CAS subset inside meltingface: accept `xorbs` and `shards`, index chunk metadata, reconstruct
  the serialized file into the sha256 blob store. Every downstream path — resolve, LFS batch, GC,
  fsck, mirroring — then only ever sees plain blobs; git still stores pointer files.
  Dedupe falls out of the existing content-addressed store. The NDJSON commit referencing those
  oids follows immediately, so reconstruction is complete before the commit is applied; an
  unresolvable `lfsFile` oid is a `400`, never a silently broken pointer.
- LFS stays fully supported: 0.x/1.x always, and 2.x with `HF_HUB_DISABLE_XET=1`. `preupload`, the
  batch API and the signed PUT must work in both modes, and CI exercises both.
- Wire details (endpoint shapes, xorb/shard formats, chunk boundaries, reconstruction rules,
  token lifetime) go in `docs/xet-ingest.md`, written in M3 before the code — same rule as
  `docs/api-compat.md`. That doc, not this plan, is the authority on the CAS protocol.
- `GET /api/{t}/{repo}/xet-read-token/{rev}` stays **unimplemented**: downloads never switch to
  Xet because we never emit `X-Xet-Hash` (§4.2).

## 5. Mirroring (M2)

### 5.1 Full mirror algorithm

1. `mirror add <upstream_repo> [--type model|dataset] [--as ns/name] [--include GLOB]... [--exclude GLOB]... [--revision main] [--token-env HF_TOKEN] [--schedule 6h]`
2. Git metadata: `git clone --mirror --bare` (first time) / `git fetch --prune` (resync) from
   `https://huggingface.co/{prefix}{repo}` with `GIT_LFS_SKIP_SMUDGE=1`, `git` auth via
   `http.extraHeader=Authorization: Bearer ...` from a credential file (never on the command line).
   Result: identical commit SHAs, all branches/tags; `refs/pr/*` optional (off by default).
3. Determine wanted LFS objects: for each mirrored revision tip (default: default branch only,
   configurable list or `all`), walk the tree, parse pointer blobs, apply include/exclude globs.
   Historical revisions' LFS objects are NOT fetched by default (sizes explode) — documented.
4. Diff against blob store → missing set.
5. Download each missing object. Preferred: upstream LFS batch API
   (`POST https://huggingface.co/{repo}.git/info/lfs/objects/batch`, operation download) →
   presigned URLs. Fallback for any failure (incl. Xet-backed repos where the LFS bridge
   misbehaves): `GET https://huggingface.co/{prefix}{repo}/resolve/{commit_sha}/{path}` with
   redirects followed. Streaming downloads never need Xet — the resolve path is always available
   (unlike the write path, §4.5). Stream to tmp with sha256 verification; `Range` resume from tmp
   file on retry.
6. Insert `repo_lfs_refs`, update `mirrors.last_upstream_sha`, reindex card.
7. Expose: files excluded by filters or not yet downloaded → resolve returns 404
   `EntryNotFound` with message "not mirrored" (M2), or lazily proxied (M5 proxy mode).

Ordering guarantee: refs are fetched into a staging namespace (`refs/mirror-staging/*`) and only
promoted to `refs/heads/*` after all wanted LFS objects for that tip are present, so clients never
see a commit whose files 404. Pre-existing tips keep serving during sync.

### 5.2 Job system

- DB-backed `jobs` table; N worker tasks claim with `UPDATE ... SET lease_until` (lease renewal
  every 30 s; expired leases re-queued on startup).
- Per-job progress `{bytes_done, bytes_total, files_done, files_total, current}` updated at most
  every 2 s; UI polls via htmx.
- Concurrency limits: global download concurrency (default 4 files), per-host limit, optional
  bandwidth cap (token bucket).
- Retries: exponential backoff, max 5 attempts per object; job fails with partial progress kept.
- Scheduler: tick every minute, enqueue `mirror_sync` for mirrors whose `next_run <= now` and no
  running job. Cheap pre-check: `GET /api/{t}/{repo}/revision/main` upstream sha == last synced →
  skip git fetch.
- Upstream 429 handling: honor `Retry-After`; HF rate limits anonymous use — recommend a token.

### 5.3 Gated / private upstream

- Upstream tokens stored encrypted at rest (key from config/env, `age` or `chacha20poly1305`),
  referenced by name; never returned by API/UI.
- Local mirror of a gated repo defaults to `private: true` + gated locally; admin decides access.
  License propagation is the operator's responsibility — show the upstream license field in UI.

### 5.4 Safety

- Upstream endpoint allowlist in config (default `https://huggingface.co`) to prevent SSRF via
  user-created mirrors. Only admins (or a configured role) can create mirrors.
- Disk space guard: refuse to start a job if free space < required + reserve (configurable).
  Required size known from pointer sizes before downloading.

## 6. Auth & permissions (M3)

- Actors: anonymous, user (session or token), admin.
- Token format: `melt_` + 32 random bytes base62; stored as sha256; shown once.
  Scopes: `read`, `write` (fine-grained later). Client sends `Authorization: Bearer`.
- `authorize(actor, repo, action)` single function; actions: `read`, `write`, `admin`.
  Public repo: read for everyone (gated → read requires grant). Private: owner, org members by
  role, collaborators.
- LFS download auth: blob readable if actor can read *any* repo referencing it
  (`repo_lfs_refs`) — but URLs always go through a repo-scoped path, so check the requesting repo.
- UI: session cookie (HttpOnly, SameSite=Lax), CSRF token on forms, argon2id passwords,
  login rate limiting. Optional: OIDC login (later).
- Registration: config `allow_registration = false` by default; admin CLI creates users.

## 7. Web UI (M4)

Pages: home (recent/trending), search with type/tag filters, user/org profile, repo page
(rendered model card with sanitized HTML, YAML metadata sidebar: license, tags, pipeline,
library), file tree with sizes + LFS badge, file view (text with size limit, raw/download link),
commit log + commit diff (file list + text diff for small files), branches/tags, repo settings
(visibility, gated access list, collaborators, delete/rename), new repo, token management,
admin (users, mirrors dashboard with job progress, storage usage, GC trigger).
Download snippet panel: `HF_ENDPOINT=... hf download ns/name` /
`huggingface-cli download ns/name`, `git clone` URL; plus an `HF_HUB_DISABLE_XET=1` variant for
clients that have not been validated against our Xet ingest (§4.5).

Keep it server-rendered; no SPA build step. Assets embedded with `rust-embed`.

## 8. Operations

- Config (`/etc/meltingface/config.toml`): `listen`, `public_url` (used in hrefs/`Link` headers —
  must be absolute and correct behind a reverse proxy), `data_dir`, `db_url`,
  `allow_registration`, `upstream.allowlist`, `mirror.concurrency`, `mirror.bandwidth`,
  `storage.reserve_bytes`, `xet.enabled`/`xet.token_ttl`/`xet.cas_dir` (M3; default on, 1 h,
  `${data_dir}/xet`), `secret_key_file`.
- Reverse proxy notes (nginx): `client_max_body_size 0`, `proxy_request_buffering off`,
  `proxy_buffering off`, long timeouts (`proxy_read_timeout 1h`), HTTP/1.1 to upstream.
- `melt gc`: mark = union of all LFS oids reachable from all refs of all repos (walk via
  gix, cached by commit in `repo_lfs_refs`), sweep blobs not referenced and older than grace
  period (24 h, protects in-flight uploads). Dry-run default. `git gc` per repo on schedule.
  M3: also mark `xet_*` rows reachable from any unexpired write token or in-flight
  reconstruction, sweep the rest of `xet/` (incomplete uploads, orphaned xorbs) past grace.
- `melt fsck`: verify blob hashes (sampled or full), report pointers without blobs; M3 adds
  reconstruct-and-compare for a sample of Xet-ingested files.
- Backups: SQLite `VACUUM INTO` snapshot + rsync of `repos/`; blobs are immutable so incremental
  copy is cheap. Document restore.
- Metrics: request counts/latency by route, bytes served, job queue depth, mirror bytes,
  blob store size.
- NixOS module: systemd unit with `DynamicUser=false` (dedicated `meltingface` user since data is
  large/persistent), `StateDirectory`, hardening (`ProtectSystem=strict`, `ReadWritePaths=data`,
  `NoNewPrivileges`, `PrivateTmp`), `git` + `git-lfs` in `path`. Option for nginx vhost.

## 9. Security checklist

- Path handling: repo ids validated `^[A-Za-z0-9][A-Za-z0-9._-]{0,95}$` per segment, no `..`,
  no `.git` suffix confusion; file paths only resolved through git trees (never joined to FS).
- Blob paths derived only from validated hex sha256.
- LFS upload: enforce declared size, verify hash before rename; reject oid mismatch.
- Xet ingest (M3): signed write tokens bounded to one repo + operation, reject token replay after
  expiry, cap concurrent CAS uploads per actor, verify shard/xorb hashes before indexing
  (reconstruction reads them back, so garbage must never be indexed).
- Request body limits per route (commit NDJSON inline content capped, e.g. 50 MB total regular
  files per commit; larger must be LFS).
- Model card HTML sanitized (`ammonia`); no raw HTML/JS from repos rendered unsanitized.
- Serve repo raw files with `Content-Type: application/octet-stream` or `text/plain` +
  `X-Content-Type-Options: nosniff`, never `text/html` (stored XSS).
- Git subprocess: fixed args, repo path from DB (UUID), env cleared except needed vars,
  `GIT_CONFIG_NOSYSTEM=1`, `uploadpack.allowFilter=true`, `receive.fsckObjects=true`.
- Secrets: upstream tokens encrypted; access tokens hashed; logs redact `Authorization`.
- SSRF: upstream allowlist, no user-controlled redirects to internal addresses during mirroring
  (validate redirect targets resolve to non-private IPs unless allowlisted).
- Rate limiting on auth endpoints (`tower_governor`).

## 10. Milestones

Effort estimates assume one experienced Rust dev full-time; agent-driven work will be faster per
task but needs the same verification gates. Each milestone ends with its acceptance tests green
in CI (`nix flake check` runs cargo tests + compat pytest).

### M0 — Spike & spec lock (2–3 days)

- [ ] Capture real HF traffic for the pinned clients (2.8.0 primary, 1.33.0, 0.36.2) doing:
      `snapshot_download`, `hf_hub_download` w/ revision, `list_repo_tree`, `upload_folder`
      (small + LFS, with and without `HF_HUB_DISABLE_XET=1`), `create_repo`, `git clone` — via
      `mitmproxy` against huggingface.co. Save as fixtures in `tests/fixtures/hf-traffic/`
      (redacted).
- [x] `docs/api-compat.md` landed — every endpoint, header, status code and `X-Error-Code` we
      must emit, read from `huggingface_hub` source. Keep it in sync as clients move; fixtures
      only cross-check it.
- [ ] Confirm the preupload LFS rule and record the 2.x Xet upload branch (§4.5) — including
      what the client does when `xet-write-token` 404s.
- [ ] Spike: xet write path far enough to size §4.5 (token response, one xorb + one shard
      accepted, file reconstructed) — this decides M3's shape.
- [ ] Spike: gix tree editing + commit + CAS ref update on a bare repo; spike streaming
      `git upload-pack --stateless-rpc` through axum.
- Exit: compat doc reviewed, spikes merged as tests.

### M1 — Read-only hub (2–3 weeks)

- [ ] Workspace skeleton, config, tracing, error type → HF error response mapping.
- [ ] `meltingface-store`: FS blob store, atomic writes, pointer parser (+ fuzz/proptest).
- [ ] `meltingface-git`: rev resolution, tree listing (recursive, paginated), blob read, sizes for
      LFS via pointers.
- [ ] DB + migrations for repos, lfs_objects, repo_lfs_refs (users/tokens tables created but
      unused).
- [ ] `melt import <path-to-git-repo-with-lfs> --as ns/name`: copies bare repo, ingests LFS
      objects from `.git/lfs/objects`, indexes.
- [ ] Endpoints 4.1 + resolve 4.2 (HEAD/GET/Range) for models and datasets, legacy single-segment ids.
- [ ] Git smart-HTTP clone (upload-pack only) + LFS batch `download`.
- [ ] README/card parsing → `cardData`, tags.
- Acceptance:
  - pytest: `snapshot_download`, `hf_hub_download` (main, sha, tag, branch with `/`),
    `allow_patterns`, resume after killed download (Range, incl. `bytes=-N`), `list_repo_files`,
    `list_repo_tree` past the first page (absolute `Link`), `model_info` (`sha` present and
    `[\w-]+`), `file_exists`, 0.x `snapshot_download` via `siblings`,
    errors raise the correct exception classes (`RepositoryNotFoundError`,
    `RevisionNotFoundError`, `EntryNotFoundError`) over **http://** — which only works because
    `X-Error-Code` is set.
  - `transformers.AutoModel.from_pretrained` + `datasets.load_dataset("ns/name")` on fixtures.
  - `git clone` + `git lfs pull` byte-identical.
  - Serve a 20 GB file at ≥ 1 GB/s on local NVMe loopback (sanity, not a hard gate).

### M2 — Mirroring (2 weeks)

- [ ] Upstream client (reqwest): repo info, LFS batch download, resolve fallback, retries,
      429/Retry-After, Range resume.
- [ ] git mirror clone/fetch with credential handling; staging refs + promotion.
- [ ] Wanted-set computation with globs (`globset`), revisions config.
- [ ] Job table, worker pool, leases, progress, scheduler, disk-space guard.
- [ ] CLI: `mirror add|list|sync|remove|status`.
- [ ] Encrypted upstream token storage.
- Acceptance:
  - Mirror `hf-internal-testing/tiny-random-bert` and a tiny dataset; `git rev-parse` of tips
    equals upstream; every blob sha256 equals upstream pointer.
  - Mirror a gated test repo with a token.
  - Resync after upstream change (use a throwaway repo on HF you own) fetches only new blobs.
  - Kill server mid-download → restart → job resumes, no duplicate/corrupt blobs.
  - Filter `--include '*.safetensors' --include '*.json'` → excluded files 404 `EntryNotFound`.

### M3 — Auth & writes (3–5 weeks, ~1–2 of them Xet ingest)

- [ ] Users, orgs, namespaces, tokens, `authorize()`; whoami; admin CLI.
- [ ] Private/gated repo enforcement across API, resolve, git, LFS.
- [ ] create/delete/move repo, settings, branches, tags.
- [ ] preupload, LFS batch upload + signed PUT + verify, NDJSON commit, `create_pr`.
- [ ] Xet upload ingest (§4.5): write `docs/xet-ingest.md`, then `xet-write-token`, CAS subset
      (xorbs + shards), reconstruction into the sha256 blob store, GC/fsck awareness of the CAS
      directory.
- [ ] git push (receive-pack) with post-push indexing; reject on mirrors.
- [ ] Audit log.
- Acceptance:
  - pytest, against **2.8.0 and 1.33.0 and 0.36.2**: `create_repo` (both `visibility` and
    `private` payloads, public and private), `upload_folder` (mix of small + 1 GB LFS files),
    `upload_file`, `delete_file`, `create_branch`, `create_tag`.
  - The same upload matrix runs twice: (a) 2.x native, i.e. Xet ingest, and (b) 2.x with
    `HF_HUB_DISABLE_XET=1`. Both must land identical blob sha256s and identical pointers.
  - `upload_folder` with enough files to force several adaptive batches → many sequential
    fast-forward commits succeed; `parentCommit` mismatch → `409` → `HfHubHTTPError`,
    `create_commit` with a stale `parent_commit` likewise 409.
  - `commitUrl` contains `/commit/`, `pullRequestUrl` matches `.../discussions/<n>`;
    `create_pr=1` produces `refs/pr/N`.
  - Private repo invisible to anon and other users: `401` + `X-Error-Code: RepoNotFound`
    anonymous, `404` + `RepoNotFound` authenticated; disabled repo 403 with the exact
    `Access to this resource is disabled.` message.
  - `git push` with LFS, then `snapshot_download` sees it.
  - Permission matrix test table (actor × repo visibility × action) fully covered.

### M4 — Web UI (2–3 weeks)

- [ ] Layout, auth pages, token UI, new repo, repo page with card, tree, file view, commits,
      diff, branches/tags, settings, search, profiles, admin/mirror dashboard.
- Acceptance: Playwright smoke tests for main flows; XSS test card renders sanitized; works
  without JS for read-only pages.

### M5 — Ops & extras (ongoing, pick by need)

- [ ] NixOS module + deploy to fleet host; nginx vhost; backups doc. (Pull module work earlier
      if you want dogfooding from M1 — recommended.)
- [ ] GC + fsck, scheduled `git gc`.
- [ ] Pull-through proxy mode: unknown repo or un-mirrored file → fetch upstream on demand,
      stream to client while teeing into blob store (single-flight per oid), auto-create
      mirror record.
- [ ] S3/MinIO blob backend (`object_store`), presigned redirects for downloads.
- [ ] `X-Accel-Redirect` download offload to nginx.
- [ ] Quotas per namespace, webhooks on push, OIDC login, download stats charts.
- [ ] `GET /api/models/{repo}/safetensors-metadata/{path}` (`{parameters, total}`-style) so
      `get_safetensors_metadata` works; optional, only if someone asks.
- [ ] Postgres backend parity tests.

Total realistic to a solid M1–M4: ~10–14 weeks of focused human effort (includes ~1–2 weeks of
Xet upload ingest in M3).

## 11. Testing strategy

- Unit: pointer parsing (proptest), rev resolution, path validation (fuzz with `cargo-fuzz`),
  tree editor, permission matrix, glob filtering.
- Integration (Rust): spin server on random port with temp data dir; reqwest-based API tests.
- Compat (Python, the real gate): `tests/compat/` uses `uv` with a pinned
  `huggingface_hub` matrix — **2.8.0 (primary), 1.33.0, 0.36.2** — plus `transformers`,
  `datasets`; fixture repos created via `melt import`. Upload tests run twice per client:
  default (Xet on) and `HF_HUB_DISABLE_XET=1`. Run in Nix devshell / `nix flake check`.
- Wire-shape tests derived from `docs/api-compat.md`: `X-Error-Code` on every error path,
  `Content-Length` + `X-Repo-Commit` + `[\w-]+` ETag on resolve, no `X-Xet-*`/`xetHash` anywhere,
  absolute `Link` URLs, `converts` in `/refs`, `shouldIgnore` in preupload.
- Mirror tests hitting real huggingface.co are marked `network` and run nightly, not per-commit.
- Golden-header tests: for each fixture request recorded in M0, assert our response has the
  same status, required headers, and JSON keys (values may differ).
- Load test (`oha`): concurrent resolve GETs, large-file throughput, many small files listing.

## 12. Risks & mitigations

| Risk | Impact | Mitigation |
|---|---|---|
| HF client changes header/endpoint expectations (httpx2, 2.x validators) | downloads/uploads break after client upgrade | pinned 3-version matrix in CI, golden-header tests, nightly job against latest client release |
| 2.x uploads go through Xet unconditionally (`hf-xet` is a hard dependency, no server veto) | `upload_file`/`upload_folder` fail for 2.x unless the env is patched | Xet write ingest in M3 (§4.5); README documents `HF_HUB_DISABLE_XET=1` as the escape hatch; both modes in CI |
| Xet CAS wire format / chunking harder than expected, or drifts | M3 slips | M0 spike sizes it, `docs/xet-ingest.md` written before code, CAS confined to one crate; LFS + `HF_HUB_DISABLE_XET=1` keeps 2.x working meanwhile |
| Upstream Xet-backed repos not serving LFS batch (download path) | mirror fails | resolve-URL fallback per file — downloads always have it, unlike writes |
| gix write APIs change / gaps | commit API delays | spike in M0; fallback to `git mktree`/`git commit-tree`/`git update-ref` subprocess behind same trait |
| Huge repos (thousands of files, 1 TB) | slow tree listing, long syncs | paginate, cache tree listings per (commit, path) in memory LRU; per-file resumable jobs |
| Disk exhaustion mid-mirror | partial state | space precheck, staging refs, tmp cleanup on startup |
| Legacy single-segment ids route ambiguity | 404s for `gpt2` etc. | explicit router tests for all URL shapes |
| SQLite write contention | latency spikes during big syncs | single writer, batched progress writes, WAL; Postgres option |
| License/legal of mirroring gated models | compliance | gated locally by default; show upstream license; admin-only mirroring |

## 13. Open decisions (defaults chosen; revisit if needed)

1. Repo storage path by UUID (chosen) vs by name (Gitea-style, human-browsable).
2. Default mirrored revisions: default branch only (chosen) vs all branches.
3. Download LFS for historical commits: off (chosen).
4. Anonymous access: public repos readable anonymously (chosen); config to require login.
5. Serve LFS directly (chosen) vs 302 to `/blobs` signed URL (enables nginx offload later).
6. License: AGPL-3.0 or MIT/Apache — owner's call.
7. Xet upload scope: CAS subset + reconstruction into the sha256 store (chosen, M3) vs embedding
   all of `xet-core`; downloads stay plain HTTP either way.
8. `xet.enabled = false` escape hatch: refuse `xet-write-token` so clients must fall back to LFS
   with `HF_HUB_DISABLE_XET=1`. Kept in config, off by default — not needing it is the point of
   §4.5.

## 14. Execution notes for agents

- Assign one isolated worktree and one DeepSeek Flash worker per feature. Workers write code
  and tests but never compile. After each handoff, GPT-6.2-Sol reviews the diff, runs the
  relevant checks, fixes defects and records the tested commit. Reuse Cargo artifacts and
  serialize builds. A quota failure leaves the change pending review. The lead integrates
  reviewed commits and verifies interactions. Sol owns the unslop audit and visual checks.
- No milestone is "done" without the compat pytest suite passing for that milestone's scope.
- Record durable decisions in `~/.config/opencode/memory/-mnt-nvme-1tb-code-src-web-localhf.md`.

## 15. Post-M4 delivery plan (baseline `d5267b0`)

Each numbered item is independently reviewable. Run the three tasks in each wave in
parallel where their contracts allow. Start from the previous wave's integrated commit.

### P0 — Reliability

1. **Compatibility gate.** Build once in CI. Require actual client reads and writes on
   0.x, 1.x, 2.x, native Xet and explicit LFS fallback on 2.x, and authenticated Git push
   followed by snapshot download. Missing inputs, wrong versions and required skips fail.
2. **Storage recovery.** Provide read-only fsck, non-destructive GC inventory and an
   offline backup/restore drill. Distinguish intentional mirror omissions from corruption.
   Include history, outstanding grants, active jobs and staging data. Never delete on an
   incomplete scan. Destructive collection is a separate future decision.
3. **Push integrity.** Validate introduced pointers before publishing refs. Reject missing,
   mismatched or unauthorized bytes atomically. Exercise multi-ref rejection, deletions,
   valid uploads, and unchanged refs after failures using real Git.

### P1 — Mirror management and large downloads

4. **Mirror planner.** Reuse the sync engine's selection logic for an admin preview of
   pinned SHA, files, local hits, missing bytes and reserve. Revalidate before enqueue;
   show progress, retry and the last published revision. Test drift and insufficient disk.
5. **Discovery and watches.** Search configured upstreams explicitly, keeping local and
   remote results distinct. Show added, removed and changed files since the last sync.
   Test token isolation, rate limits, offline local search and unchanged scheduled sync.
6. **Xet reads.** First prove reconstruction and ranged fetch against a real client.
   Account for Git/LFS imports that lack Xet metadata. Advertise Xet only for verified,
   authorized objects. Check byte parity, resume and private access; validate large-file
   behavior separately from small fixtures. Keep HTTP fallback for other clients.

Sol applies the approved unslop direction to current pages and reviews new P1 screens for
keyboard use, long paths, light/dark contrast and narrow layouts. Preserve the brand.

### P2 — Storage and automation

7. **S3.** Remove filesystem assumptions from blob reads/writes first. Exercise both
   backends with the same integrity, range and recovery tests. Keep local storage default.
8. **Quotas.** Define logical per-namespace usage separately from physical deduplication.
   Reserve before accepting bytes, reconcile on completion and expiry, and test concurrent
   uploads, failed jobs and mirrors. Use a common accounting contract across backends.
9. **MCP.** Start with opt-in scoped search, inspection and mirror status. Reuse existing
   authorization, redact secrets and audit requests. Test denied access and revoked tokens.

At each wave boundary run the integrated Rust tests, strict clippy, formatting and client
matrix. Validate the final Nix package with isolated fixture data before deployment.

## 16. Dataset viewer

Add a read-only preview above the dataset card, including on repositories with no
README. Pin navigation and preview requests to a resolved Git commit. Begin with
locally available Parquet, real column types, and paginated rows. Group by config and
split where repository metadata explicitly identifies them; otherwise offer file
selection. Label counts by their scope (file or complete split), and do not report a
partial mirror as an empty dataset.

- Reuse repository read permissions and LFS claim checks before reading metadata or
  rows. Serve private previews to authorized readers only; prevent shared cache reuse.
- Read data through the configured blob store with bounded byte ranges, not upstream
  URLs or browser-supplied paths to the host filesystem. Apply limits to footer size,
  schema, decode memory, rows, cell sizes, response size, and concurrent work. Report
  files that exceed a limit rather than attempting an unbounded decode.
- Do not load dataset scripts or run arbitrary queries. Escape cell text. Distinguish
  no supported data, missing mirrored files, unsupported schema/size, and read errors.
- Gate release on real Parquet fixtures with multiple row groups, nonzero paging
  offsets, two published revisions, escaped values, malformed/oversized inputs,
  partial mirrors, and private access. Verify both local storage and the disposable
  S3 fixture if remote blob storage is advertised as supported.

After Parquet paging is verified, add bounded CSV and JSONL previews. Evaluate
background conversion, media, search, filters, and aggregates separately. Use only
measured data in the stats sidebar; unknown values should remain absent.

## 17. Repository settings

Use the Hugging Face settings reference for information hierarchy on both models and
datasets. Show current visibility and who can access the repository under local policy.
Make mirror-controlled settings read-only and explain why.

- Report Git bytes separately from repository-attributed large-file bytes, with
  explicit units and scope. Do not present deduplicated or S3-backed usage as a
  physical per-repository disk footprint. Link to a paginated large-file inventory.
- Expose rename and transfer through the existing service authorization and quota
  checks. Show the new canonical URL and `git remote set-url` after success. Promise
  old-URL redirects only once browser, Hub API, and Git redirect behavior is tested.
- Expose deletion only in a separate danger section. Require the full repository ID in
  the confirmation, recheck permissions on POST, protect the request with CSRF, and
  use the existing audited operation. Do not offer deletion for read-only mirrors.
- Describe actual Xet upload/read capability, not a decorative per-repo switch. Show
  downloads only after a production counter exists and the semantics are documented.
- Treat gated requests and approvals, collaborators, community contributions, webhooks,
  trusted publishers, and DOI as separate features. Do not render inert settings. Do
  not require users to disclose email just to mirror Hugging Face's interface.

## 18. Models and datasets catalogs

Give Models and Datasets their own top-bar destinations and browse pages. Follow the
Hugging Face reference: a filter rail, a compact results toolbar, and a two-column card
grid that becomes one column on narrow screens. Keep filters, sort, and page in the
URL. Reuse existing local discovery rules; any explicit upstream matches remain a
separate, clearly labeled list.

- Start with name search, recently updated and name sort, and filters backed by stored
  card metadata (such as task, library, tags, and license where available). Compute
  totals and facets over the same authorized result scope as pagination. Never count
  private repositories the viewer cannot see.
- Cards include the repository name, meaningful metadata, and update date. Show a
  viewer badge only if a usable preview exists. Format, row count, parameter count,
  likes, and downloads appear only when known; no fake trending or hardware filters.
- Verify route compatibility with existing repository URLs, filter combinations,
  empty states, pagination, private visibility, and keyboard use on mobile.
