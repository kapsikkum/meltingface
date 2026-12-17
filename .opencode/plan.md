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
  review UI (refs/pr/* are stored and served, but no review workflow), Xet storage protocol
  (we serve plain HTTP/LFS; clients fall back automatically), billing, multi-node HA.
- Single-node deployment. One process, one data dir, SQLite by default.

### Assumptions

- Clients pinned for compatibility testing: `huggingface_hub` latest 2.x (primary, 2.8.0 at time of writing), plus latest 1.x and 0.x lines
  (all three tested in CI; 1.x moved to httpx, header handling must work for all).
- Storage sizes: tens of TB possible; individual files up to ~100 GB (large GGUF / shards).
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
  (null bytes in first 512 bytes) — verify exact rule against the pinned client in M0.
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

Revisions arrive URL-encoded (`refs%2Fpr%2F1`, `main`, 40-char sha, branch with `/`).
Resolution order: full sha → branch → tag → `refs/...` literal. Unknown → `RevisionNotFound`.

### 4.1 Read endpoints (M1)

| Endpoint | Used by | Notes |
|---|---|---|
| `GET /api/{models,datasets}/{repo}` | `model_info`, `repo_exists` | default branch |
| `GET /api/{t}/{repo}/revision/{rev}` | `model_info(revision=)`, `snapshot_download` | returns `id, sha, siblings[{rfilename, size?, blobId?, lfs?}], private, gated, disabled, tags, cardData, lastModified, createdAt, author, downloads, likes, library_name, pipeline_tag`; honor `?blobs=true`, `expand[]=` |
| `GET /api/{t}/{repo}/tree/{rev}/{path?}` | `list_repo_tree`, `list_repo_files` | `?recursive=`, `?expand=`; items `{type: file|directory, oid, size, path, lfs?: {oid, size, pointerSize}}`; paginate with `Link: <...>; rel="next"` + `cursor` |
| `POST /api/{t}/{repo}/paths-info/{rev}` | `get_paths_info`, `file_exists` | form or JSON `paths[]`, `expand` |
| `GET /api/{t}/{repo}/refs` | `list_repo_refs` | `{branches, converts: [], tags, pullRequests?}` |
| `GET /api/{t}/{repo}/commits/{rev}` | `list_repo_commits` | paginated |
| `GET /api/models`, `GET /api/datasets` | `list_models`, `list_datasets` | `search, author, filter, sort, direction, limit`, Link pagination; only visible repos |
| `GET\|HEAD /{repo}/resolve/{rev}/{path}`, `/datasets/{repo}/resolve/...` | all downloads | see 4.2 |
| `GET /api/whoami-v2` | `whoami`, login | `{type: user, name, orgs[], auth: {accessToken: {role}}}` |

### 4.2 `resolve` semantics (most important; exact headers)

For HEAD and GET:

- `X-Repo-Commit: <resolved 40-char sha>` (always).
- Regular file: `ETag: "<git blob sha1>"`, `Content-Length`.
- LFS file: `ETag: "<sha256>"`, `X-Linked-Etag: "<sha256>"`, `X-Linked-Size: <size>`, `Content-Length`.
  We serve bytes directly (200) instead of 302 to a CDN; huggingface_hub accepts both. Optionally
  later: 302 to `/blobs/{sha256}` signed URL to make nginx `X-Accel-Redirect` / sendfile possible.
- `Accept-Ranges: bytes`; `Range: bytes=N-` and `N-M` -> 206 with `Content-Range`. Required for
  resumed downloads.
- `Content-Disposition: inline; filename*=UTF-8''<name>` (ok to include).
- No `X-Xet-Hash` / `Link: ...xet-auth` headers => client uses plain HTTP.
- Errors: status + `X-Error-Code` + `X-Error-Message` + JSON `{"error": "..."}`:
  - repo missing or not visible: `401` (unauthenticated) / `404` with `X-Error-Code: RepoNotFound`
    (HF returns 401 for anonymous to avoid leaking private repo existence; client maps both)
  - `RevisionNotFound` 404, `EntryNotFound` 404, `GatedRepo` 403 (gated + no access), disabled 403.
- Serve via `tokio::fs::File` + `ReaderStream` with a large buffer; consider `sendfile` later if CPU shows up in profiling.
- Increment download counter only for a designated file per repo type (HF counts `config.json` /
  a few known files) — keep simple: count GETs on `config.json` / `model_index.json` /
  first `*.gguf`; dataset: any file under `data/` capped once per IP per day. Low priority.
- Symlink tree entries (mode 120000): refuse to serve (404) — avoids path confusion.

### 4.3 Write endpoints (M3)

| Endpoint | Notes |
|---|---|
| `POST /api/repos/create` | `{name, organization?, type?, private?}`; `exist_ok` handled by client via 409 `{url}` |
| `DELETE /api/repos/delete` | `{name, organization?, type}` |
| `POST /api/repos/move` | `{fromRepo, toRepo, type}` — DB-only thanks to UUID paths |
| `PUT /api/{t}/{repo}/settings` | `private`, `gated` |
| `POST /api/{t}/{repo}/preupload/{rev}` | in `{files:[{path, sample(base64), size}]}`, out `{files:[{path, uploadMode: lfs\|regular, shouldIgnore, oid?}]}`; `shouldIgnore` from `.gitignore` of revision |
| `POST /{repo}.git/info/lfs/objects/batch` (and `/datasets/...`) | `operation: upload\|download`, `transfers: [basic]` (ignore `multipart` → respond `transfer: basic`), `hash_algo: sha256`; upload actions `upload` (PUT href) + `verify`; omit actions if object already exists |
| `PUT /lfs/upload/{oid}` (our href) | stream to tmp, verify sha256 + size, rename; short-lived signed URL token in query so the PUT doesn't need the bearer |
| `POST /lfs/verify` | `{oid, size}` → 200 if present |
| `POST /api/{t}/{repo}/commit/{rev}` | `Content-Type: application/x-ndjson`; lines: `header {summary, description, parentCommit?}`, `file {path, content, encoding: base64}`, `lfsFile {path, algo: sha256, oid, size}`, `deletedFile {path}`, `deletedFolder {path}`, `copyFile {srcPath, srcRevision?, path}`; `?create_pr=1` → new `refs/pr/N`; response `{commitUrl, commitOid, pullRequestUrl?}` |
| `POST /api/{t}/{repo}/branch/{branch}` / `DELETE` | `startingPoint` |
| `POST /api/{t}/{repo}/tag/{rev}` / `DELETE` | lightweight tags (annotated optional) |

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
- Missing LFS objects on push: mirror Gitea's behaviour (accept, flag in `fsck`); `git lfs push`
  normally uploads before the git push via the batch API.
- `git-lfs` client needs `/{repo}.git/info/lfs/...` and `locks` API — implement `/locks/verify`
  returning empty to avoid the warning; full locking is a non-goal.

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
   presigned URLs. Fallback for any failure (incl. Xet-backed repos where the bridge misbehaves):
   `GET https://huggingface.co/{prefix}{repo}/resolve/{commit_sha}/{path}` with redirects followed.
   Stream to tmp with sha256 verification; `Range` resume from tmp file on retry.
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
Download snippet panel: `HF_ENDPOINT=... huggingface-cli download ns/name`, `git clone` URL.

Keep it server-rendered; no SPA build step. Assets embedded with `rust-embed`.

## 8. Operations

- Config (`/etc/meltingface/config.toml`): `listen`, `public_url` (used in hrefs/Link headers —
  must be correct behind reverse proxy), `data_dir`, `db_url`, `allow_registration`,
  `upstream.allowlist`, `mirror.concurrency`, `mirror.bandwidth`, `storage.reserve_bytes`,
  `secret_key_file`.
- Reverse proxy notes (nginx): `client_max_body_size 0`, `proxy_request_buffering off`,
  `proxy_buffering off`, long timeouts (`proxy_read_timeout 1h`), HTTP/1.1 to upstream.
- `melt gc`: mark = union of all LFS oids reachable from all refs of all repos (walk via
  gix, cached by commit in `repo_lfs_refs`), sweep blobs not referenced and older than grace
  period (24 h, protects in-flight uploads). Dry-run default. `git gc` per repo on schedule.
- `melt fsck`: verify blob hashes (sampled or full), report pointers without blobs.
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

- [ ] Capture real HF traffic for the pinned clients (0.3x + 1.x) doing: `snapshot_download`,
      `hf_hub_download` w/ revision, `list_repo_tree`, `upload_folder` (small + LFS),
      `create_repo`, `git clone` — via `mitmproxy` against huggingface.co. Save as fixtures in
      `tests/fixtures/hf-traffic/` (redacted).
- [ ] Write `docs/api-compat.md`: every endpoint + headers + status codes + error codes we must
      emit, derived from fixtures and `huggingface_hub` source (`file_download.py`,
      `hf_api.py`, `_commit_api.py`, `lfs.py`, `utils/_http.py`).
- [ ] Confirm preupload LFS decision rule and multipart/xet fallback behaviour.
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
    `allow_patterns`, resume after killed download (Range), `list_repo_files`, `model_info`,
    `file_exists`, errors raise the correct exception classes (`RepositoryNotFoundError`,
    `RevisionNotFoundError`, `EntryNotFoundError`).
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

### M3 — Auth & writes (2–3 weeks)

- [ ] Users, orgs, namespaces, tokens, `authorize()`; whoami; admin CLI.
- [ ] Private/gated repo enforcement across API, resolve, git, LFS.
- [ ] create/delete/move repo, settings, branches, tags.
- [ ] preupload, LFS batch upload + signed PUT + verify, NDJSON commit, `create_pr`.
- [ ] git push (receive-pack) with post-push indexing; reject on mirrors.
- [ ] Audit log.
- Acceptance:
  - pytest: `create_repo`, `upload_folder` (mix of small + 1 GB LFS files), `upload_file`,
    `delete_file`, `create_commit` with `parent_commit` conflict → 412, `create_branch`,
    `create_tag`, private repo invisible to anon and other users (401/404 parity with HF),
    token scope read cannot write.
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
- [ ] Postgres backend parity tests.

Total realistic to a solid M1–M4: ~9–12 weeks of focused human effort.

## 11. Testing strategy

- Unit: pointer parsing (proptest), rev resolution, path validation (fuzz with `cargo-fuzz`),
  tree editor, permission matrix, glob filtering.
- Integration (Rust): spin server on random port with temp data dir; reqwest-based API tests.
- Compat (Python, the real gate): `tests/compat/` uses `uv` with pinned `huggingface_hub`
  versions matrix [latest 0.3x, latest 1.x], `transformers`, `datasets`; fixture repos created
  via `melt import`. Run in Nix devshell / `nix flake check`.
- Mirror tests hitting real huggingface.co are marked `network` and run nightly, not per-commit.
- Golden-header tests: for each fixture request recorded in M0, assert our response has the
  same status, required headers, and JSON keys (values may differ).
- Load test (`oha`): concurrent resolve GETs, large-file throughput, many small files listing.

## 12. Risks & mitigations

| Risk | Impact | Mitigation |
|---|---|---|
| HF client changes header/endpoint expectations (esp. Xet push, httpx 1.x) | downloads/uploads break after client upgrade | pinned version matrix in CI, golden-header tests, nightly job against latest client release |
| Clients forcing Xet for uploads in future | upload_folder breaks | keep LFS path; monitor `huggingface_hub` changelog; Xet server (`xet-core` CAS) as a later research item |
| Upstream Xet-backed repos not serving LFS batch | mirror fails | resolve-URL fallback per file (works for all public files) |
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

## 14. Execution notes for agents

- Every milestone is delegated per crate to separate workers in separate worktrees; M1
  `meltingface-git` + `meltingface-api` resolve path is correctness-critical → `worker` (Sonnet);
  store/db/CLI boilerplate → `cheap-worker`; UI → `frontend`; docs → `docs`.
- No milestone is "done" without the compat pytest suite passing for that milestone's scope.
- Record durable decisions in `~/.config/opencode/memory/-mnt-nvme-1tb-code-src-web-localhf.md`.
