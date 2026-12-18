# meltingface — Hugging Face Hub wire compatibility spec

Authoritative wire spec for the endpoints `huggingface_hub` (and `git-lfs`) actually
call, derived from reading the client source, not from memory of the Hub.

**Sources examined**

| Ref | Version | Install | Role |
|---|---|---|---|
| `V2` | `huggingface_hub` **2.8.0** | `uv pip install 'huggingface_hub>=2,<3'` | **primary target** |
| `V1` | `huggingface_hub` **1.33.0** | `uv pip install 'huggingface_hub>=1,<2'` | legacy support |
| `V0` | `huggingface_hub` **0.36.2** | `uv pip install 'huggingface_hub<1'` | legacy support |

Citations use `path:line` relative to `site-packages/huggingface_hub/`, tagged with the
version they were read from, e.g. `file_download.py:1862 (V2)`. Unless tagged, a line
number refers to **V2 (2.8.0)**. Behaviour that differs on 1.x/0.x is called out inline
where it affects the server, and summarised in §13.

git-lfs batch API: <https://github.com/git-lfs/git-lfs/blob/main/docs/api/batch.md>
and <https://github.com/git-lfs/git-lfs/blob/main/docs/api/server-discovery.md>.

V2 specifics that drive the whole document:

* `hf-xet>=1.8,<2` is a **mandatory dependency** on x86_64/amd64/arm64/aarch64
  (`huggingface_hub-2.8.0.dist-info/METADATA`), so `is_xet_available()` is **True by
  default**. This changes the upload contract completely (§10).
* The HTTP stack is `httpx2>=2` (client-side only; nothing on the wire changes).
* The client validates `X-Repo-Commit` and `ETag` against `[\w-]+` (ASCII) before using
  them as cache paths (`file_download.py:2221-2230`).

Everything below was verified against source. Anything marked **MUST** causes a client
exception, a silent wrong result, or a broken cache if omitted.

---

## 0. Conventions

### 0.1 URL shapes

```
model:      {EP}/{repo_id}/resolve/{rev}/{path}           API: {EP}/api/models/{repo_id}
dataset:    {EP}/datasets/{repo_id}/resolve/{rev}/{path}   API: {EP}/api/datasets/{repo_id}
lfs batch:  {EP}/{repo_id}.git/info/lfs/objects/batch
            {EP}/datasets/{repo_id}.git/info/lfs/objects/batch
```

`{EP}` is `HF_ENDPOINT` with the trailing `/` stripped (`constants.py:70` V2). The
resolve template is `ENDPOINT + "/{repo_id}/resolve/{revision}/{filename}"`
(`constants.py:71` V2).

Dataset prefixing happens before templating:

```python
# file_download.py:287-288 (V2)
if repo_type in constants.REPO_TYPES_URL_PREFIXES:   # {'dataset': 'datasets/', 'space': 'spaces/', 'kernel': 'kernels/'}
    repo_id = constants.REPO_TYPES_URL_PREFIXES[repo_type] + repo_id
```

`constants.py:125-129` (V2). API paths use the plural repo type (`/api/datasets/...`),
file paths use the bare prefix (`/datasets/...`).

### 0.2 Encoding

```python
# file_download.py:293-295 (V2)
url = HUGGINGFACE_CO_URL_TEMPLATE.format(
    repo_id=repo_id, revision=quote(revision, safe=""), filename=quote(filename)
)
```

* `revision` is **one path segment**, fully percent-encoded (`safe=""`): `refs/pr/1`
  arrives as `refs%2Fpr%2F1`, `feature/foo` as `feature%2Ffoo`. `main` is the default
  (`constants.py:60` V2).
* `filename` uses `quote()` with the default `safe='/'`: directory separators stay
  literal, everything else (spaces, `#`, `?`, non-ASCII UTF-8, `%`) is percent-encoded.
  `subfolder` is joined before quoting (`file_download.py:280-283`).
* `repo_id` is **not** encoded: the client validates it. Allowed:
  `[A-Za-z0-9._-]{1,96}` per segment, `namespace/name` or bare `name`, `--` and `..`
  forbidden (`utils/_validators.py:28-39`, `:94-143` V2). A bare `gpt2` request is
  literally `/gpt2/resolve/...`; route ambiguity with `/{repo}/resolve` must be resolved
  by matching on the `resolve|blob|tree|raw|commit` segment.
* Other API paths quote the same way: `quote(revision, safe='')` for `/revision/{rev}`
  (`hf_api.py:3416`), `quote(branch, safe="")` for `/branch/{branch}`
  (`hf_api.py:7334`), `quote(revision, safe="")` for `/tag/{rev}` (`hf_api.py:7469`),
  `quote(tag, safe="")` for `DELETE /tag/{tag}` (`hf_api.py:7526`).
* Tree paths: a literal `/` followed by a fully-quoted remainder, so `dir/sub dir`
  arrives as `tree/main/dir%2Fsub%20dir` (`hf_api.py:4243-4244`).

### 0.3 Auth and user agent

```python
# utils/_headers.py:112-121 (V2)
{"authorization": f"Bearer {token}", "user-agent": "unknown/None; hf_hub/2.8.0; python/3.13.16; ..."}
```

* `Bearer` only when a token is available; httpx2 sends header names lowercase. Be
  case-insensitive.
* `user-agent` is informational only (`utils/_headers.py:157-201` V2). Never parse it.
* HEAD on resolve forces `Accept-Encoding: identity` (`file_download.py:1719`), so do not
  compress resolve responses. Since V2, HEAD also sends
  `Accept: application/vnd.xet-fileinfo+json` unless Xet is disabled
  (`file_download.py:1720-1723`). Ignoring that `Accept` value is fine; do not answer
  `406`, it would break every download.
* git-lfs uses Basic auth (username + token) or Bearer and needs
  `LFS-Authenticate: Basic realm="..."` on 401 to avoid browser prompts (batch.md).

### 0.4 Error bodies

Error *mapping* uses only status + headers. The JSON body is appended to the
human-readable message:

```python
# utils/_http.py:1049-1110 (V2): reads X-Error-Message, then body "error" (str or list),
# "error_description", or "errors"[].message.
```

`{"error": "..."}` is cosmetic but recommended; `X-Error-Code` is functional.

---

## 1. `resolve` — the download path (M1, most critical)

### 1.1 Request

```
HEAD {EP}/{datasets/}{repo}/resolve/{rev}/{path}
GET  {EP}/{datasets/}{repo}/resolve/{rev}/{path}
```

HEAD is sent with `follow_redirects=False` (`utils/_http.py:741-796` V2), GET is sent
through the shared client which follows redirects (`utils/_http.py:349-361` V2).

### 1.2 Response headers the client reads

```python
# file_download.py:1732-1746 (V2)
commit_hash = headers.get("X-Repo-Commit")
etag        = _normalize_etag(headers.get("X-Linked-Etag") or headers.get("ETag"))
location    = urljoin(str(response.request.url), headers.get("Location", ""))
size        = int(headers.get("X-Linked-Size") or (None if is_redirect else headers.get("Content-Length")))
```

`_normalize_etag` strips `W/` and surrounding quotes (`file_download.py:628-647` V2), so
return a strong quoted ETag: `ETag: "<hash>"`.

| Header | When | Requirement |
|---|---|---|
| `X-Repo-Commit` | every 200 **and** every 404/401 for a resolve | **MUST**. Must match `[\w-]+` ASCII (`file_download.py:1853,2221-2230`). Missing/invalid ⇒ `FileMetadataError` ⇒ `LocalEntryNotFoundError`. Used to build `snapshots/<sha>/` and `.no_exist/<sha>/<path>`. |
| `ETag` | every 200 | **MUST**, and must match `[\w-]+` ASCII. Regular file ⇒ **git blob sha1 (40 hex)**; LFS file ⇒ **sha256 (64 hex)**. |
| `X-Linked-Etag` | LFS files | Optional if `ETag` is already the sha256; takes precedence when present. |
| `Content-Length` | every 200 | Required. V0 requires it unconditionally; V1/V2 tolerate absence only when Xet metadata is present (`file_download.py:1866-1869`). |
| `X-Linked-Size` | LFS files | Optional; overrides `Content-Length`. Must equal the real byte size. |
| `Accept-Ranges: bytes` | 200 | Recommended; enables resume. |
| `Content-Disposition` | 200 | Optional; progress-bar display only (`file_download.py:440-446`). |
| `X-Xet-Hash` | **never** | Switches V2 downloads to the Xet protocol (§10). |

Cache semantics:

* `ETag` is the blob filename in the cache (`blobs/<etag>`) and the skip key
  (`file_download.py:1234`, `:1297-1324` V2).
* `X-Repo-Commit` selects `snapshots/<commit>/<path>` and is written to
  `refs/<revision>` when a branch/tag was requested
  (`file_download.py:1832-1841`, `_snapshot_download.py:444-451` V2).
* V2 `local_dir` mode hashes a local file and compares it to a sha256-shaped ETag when
  metadata is missing (`file_download.py:1489-1496`), so LFS ETags must be the real
  content sha256.

### 1.3 HEAD on an LFS file: 200 vs 302

Both accepted; prefer **200 with bytes**:

* V2 stops redirect-following at a non-Hub host, uses `Location` as the download URL and
  drops `Authorization` when the host differs (`file_download.py:1876-1881`,
  `utils/_http.py:741-823`).
* V0 only follows **relative** redirects on HEAD (`file_download.py:283-303` V0) and
  strips auth for absolute cross-host redirects (`file_download.py:1599-1603` V0).
* A 302 to your own host works in all three versions. A 302 to a foreign CDN requires the
  metadata (`X-Repo-Commit`, `ETag`/`X-Linked-*`) on the 302 response itself.

### 1.4 Range / resume

* `206` + `Content-Range: bytes N-M/total`; the total is read from `Content-Range`
  (`file_download.py:304-322` V2).
* Forms sent: `bytes=N-`, `bytes=N-M`, and `bytes=-N` for caller-supplied suffix
  ranges (`utils/_http.py:1219-1252` V2). Multiple ranges are rejected client-side.
* Answering a `Range` request with `200` is handled by rewinding/truncating
  (`file_download.py:409-425` V2) — correct but wasteful.
* `416` becomes `HfHubHTTPError` and the message includes `Content-Range`
  (`utils/_http.py:1009-1012`), so include it.
* Files > 50 GB (`constants.py:41`) are refused by the plain HTTP path
  (`file_download.py:383-388` V2). Because Xet is always available in V2 this only bites
  non-Xet files, including files without a usable Xet manifest on meltingface.
  See §10.1 for the opt-in native download path.

### 1.5 Errors on resolve

| Situation | Status | `X-Error-Code` | Client result |
|---|---|---|---|
| Repo unknown / private, anonymous | `401` | `RepoNotFound` **MUST for `http://`** | `RepositoryNotFoundError` (`utils/_http.py:953-977` V2) |
| Repo unknown, authenticated | `404` | `RepoNotFound` **MUST** | `RepositoryNotFoundError`; a bare 404 without the header becomes a generic `HfHubHTTPError` |
| Revision unknown | `404` | `RevisionNotFound` | `RevisionNotFoundError` (`utils/_http.py:894-896`) |
| Path unknown | `404` | `EntryNotFound` | `EntryNotFoundError` / `RemoteEntryNotFoundError` (`:898-900`) |
| Gated, no access | `403` or `401` | `GatedRepo` | `GatedRepoError` (subclass of `RepositoryNotFoundError`) |
| Repo disabled | `403` | — | `DisabledRepoError`, matched on `X-Error-Message == "Access to this resource is disabled."` **exact string** (`:914-921`) |
| Egress cap | `403`/`429` | `EgressLimitReached` | `EgressLimitError` (new in V2, `:908-912`) |
| Bad token | `401` | — | `HfHubHTTPError`; send `X-Error-Message: Invalid credentials in Authorization header` to suppress the 401→RepoNotFound remap (`:955`) |

Notes that bite:

* The 401 remap only applies to URLs matching
  `^https://[^/]+(/api/(models|datasets|spaces|kernels)/…|/(.+)/resolve/…)`
  (`utils/_http.py:176-189` V2, unchanged since V0). The scheme is hard-coded to `https`,
  so with `HF_ENDPOINT=http://...` a bare 401 stays a generic `HfHubHTTPError`. Since
  meltingface is normally plain HTTP, `X-Error-Code: RepoNotFound` is mandatory.
* On 404 for a file, still send `X-Repo-Commit`; the client then caches non-existence for
  that commit (`file_download.py:1827-1841` V2).
* HEAD errors degrade silently: anything that is not
  `RepositoryNotFound`/`GatedRepo`/`401`/`RevisionNotFound`/`EntryNotFound` makes V1/V2
  fall back to the local cache (`file_download.py:1997-2030` V2).

---

## 2. Repo info — `model_info` / `dataset_info` / `repo_info` (M1)

```
GET /api/models/{repo_id}                       # revision=None
GET /api/models/{repo_id}/revision/{quote(rev)}  # revision given
GET /api/datasets/{repo_id}[/revision/{rev}]
```

`hf_api.py:3413-3428` (V2). Query params:

| Param | Sent by | Value |
|---|---|---|
| `blobs=true` | `files_metadata=True` | `"true"` (httpx2, V1/V2) / `"True"` (requests, V0) — parse case-insensitively |
| `expand=<p>` (repeated) | `expand=[...]` | e.g. `?expand=author&expand=createdAt`; httpx2 repeats the key |
| `securityStatus=true` | `securityStatus=True` | models only |

`expand` and `blobs` are mutually exclusive client-side (`hf_api.py:3410-3411`).

Response JSON → `ModelInfo(**data)`. Only **`id`** is mandatory
(`hf_api.py:954`, `kwargs.pop("id")` V2). Everything else uses `kwargs.pop(key, None)`,
and unknown keys are swept into the instance (`hf_api.py:1051` V2), so extra fields are
harmless.

Mandatory:

```json
{"id": "org/name", "sha": "0123456789abcdef0123456789abcdef01234567"}
```

`sha` is not a `KeyError`, but `snapshot_download` asserts it and V2 additionally
validates its charset: `_validate_commit_hash(repo_info.sha)`
(`_snapshot_download.py:281-284` V2). Missing `sha` ⇒ `AssertionError`; non-`[\w-]+` ⇒
`FileMetadataError`.

Strongly recommended (parsed, useful, cheap):

```json
{
  "id": "org/name",
  "sha": "0123...4567",
  "author": "org",
  "lastModified": "2026-12-18T00:00:00.000Z",
  "createdAt": "2026-01-01T00:00:00.000Z",
  "private": false,
  "gated": false,
  "disabled": false,
  "downloads": 0,
  "likes": 0,
  "tags": ["safetensors", "text-generation"],
  "pipeline_tag": "text-generation",
  "library_name": "transformers",
  "cardData": {"license": "apache-2.0"},
  "siblings": [
    {"rfilename": "config.json"},
    {"rfilename": "model.safetensors", "size": 12345, "blobId": "abc...", "lfs": {"sha256": "def...", "size": 12345, "pointerSize": 134}}
  ]
}
```

Field map (response key → attribute), all optional except `id`:
`author`, `sha`, `lastModified`, `createdAt`, `private`, `gated`, `disabled`, `downloads`,
`downloadsAllTime`, `likes`, `library_name`, `gguf`, `inference`, `inferenceProviderMapping`
(dict **or** list; anything else raises `ValueError`, `hf_api.py:987-989`), `tags`,
`pipeline_tag`, `mask_token`, `trendingScore`, `usedStorage`, `cardData`, `widgetData`,
`model-index`, `config`, `transformersInfo`, `siblings`, `spaces`, `safetensors`,
`securityRepoStatus`, `evalResults`, `baseModels`, `childrenModelCount`, `resourceGroup`
(`hf_api.py:953-1052` V2).

`siblings` element requirements:

* `rfilename` — **MUST** (`hf_api.py:1013`).
* `size`, `blobId` — optional (`.get`).
* `lfs` — if present **MUST** have `sha256`, `size`, `pointerSize` (`hf_api.py:1016-1022`).
  Note the key names differ from the tree endpoint, which uses `oid`.

V0's `snapshot_download` builds its file list from `siblings` and only falls back to
`list_repo_tree` when it is missing/empty/`> 50000` (`_snapshot_download.py:260-274` V0).
V1 and V2 always use `list_repo_tree` (`_snapshot_download.py:295-299` V2).

`repo_exists` = `repo_info()` catching `GatedRepoError → True`,
`RepositoryNotFoundError → False` (`hf_api.py:3931-3941` V2).
`revision_exists` = same with a revision (`hf_api.py:3981-3987`).

---

## 3. Tree — `list_repo_tree`, `list_repo_files` (M1)

```
GET /api/{repo_type}s/{repo_id}/tree/{quote(rev, safe='')}[/{quote(path, safe='')}]
    ?recursive=true|false&expand=true|false
```

`hf_api.py:4243-4246` (V2); `list_repo_files` is `list_repo_tree(recursive=True)`
filtered to files (`hf_api.py:4051-4085`).

Pagination is GitHub-style `Link: rel="next"`, and the client requests that URL
**verbatim** (`utils/_pagination.py:27-70` V2, `:27-48` V0):

```python
r = http_backoff("GET", next_page, headers=headers)   # V0 requests: a relative URL raises
```

⇒ **Emit an absolute URL** in every `Link`. HF uses `?cursor=<opaque>`; only the URL
matters to the client.

Response: a bare JSON **array**.

```json
[
  {"type": "file", "path": "config.json", "size": 554, "oid": "9e3f...", "lfs": null},
  {"type": "file", "path": "pytorch_model.bin", "size": 548123560, "oid": "64ea...",
   "lfs": {"oid": "9be78e...", "size": 548123560, "pointerSize": 134}},
  {"type": "directory", "path": "checkpoints", "oid": "aa53..."}
]
```

Mandatory per item (`RepoFile`/`RepoFolder`, `hf_api.py:741-803` V2):

* `type` — exactly `"file"` or `"directory"`; anything else is parsed as a folder.
* file: `path`, `size` (int), `oid`.
* folder: `path`, `oid`.
* `lfs`, if present: `oid`, `size`, `pointerSize` (`hf_api.py:751-753`).
* `xetHash` — optional, but **do not send it**: it feeds the on-disk tree cache and, with
  `hf_xet` installed, enables the Xet download path without a HEAD (§10).
* `lastCommit` (with `expand=true`): `{id, title, date}` — read only if present.

`path` is repo-relative without a leading slash. During `snapshot_download` the revision
is already a commit sha (`_snapshot_download.py:295-296` V2).

---

## 4. `paths-info` — `get_paths_info`, `file_exists` (M1)

`file_exists` does **not** use this endpoint: it HEADs `resolve` and maps
`EntryNotFound`/`RevisionNotFound`/`RepoNotFound` to `False`, re-raising `GatedRepoError`
(`hf_api.py:4039-4047` V2). Only `get_paths_info` uses paths-info.

```
POST /api/{repo_type}s/{repo_id}/paths-info/{quote(rev, safe='')}
Content-Type: application/x-www-form-urlencoded

paths=README.md&paths=dir%2Fsub&expand=false
```

`hf_api.py:4553-4565` (V2). The body is **form-encoded** (`data=`), with `paths` repeated
and `expand` as `"false"`/`"False"`. Form parsing is mandatory; accepting JSON too costs
nothing but no version sends it.

Response: JSON array of the same `RepoFile`/`RepoFolder` objects as §3. Non-existent
paths are silently omitted — do not 404 individual unknown paths.

Used by `create_commit` for `CommitOperationCopy` (`_commit_api.py:851-912` V2) and by
`HfFileSystem.info` (`hf_file_system.py:1317-1325` V2). `blob_id` here must be the **git
sha1**; the client compares it with `sha.git_hash` (`_commit_api.py:286-308`).

---

## 5. Refs and commit listings (M1)

### 5.1 `list_repo_refs`

```
GET /api/{repo_type}s/{repo_id}/refs[?include_prs=1]
```

`hf_api.py:4384-4402` (V2).

```json
{
  "branches": [{"name": "main", "ref": "refs/heads/main", "targetCommit": "0123..."}],
  "converts": [],
  "tags": [{"name": "v1.0", "ref": "refs/tags/v1.0", "targetCommit": "4567..."}],
  "pullRequests": [{"name": "refs/pr/1", "ref": "refs/pr/1", "targetCommit": "89ab..."}]
}
```

* `branches`, `converts`, `tags` are **MUST** — indexed with `data["..."]`
  (`hf_api.py:4396-4398`). `converts` is unused; send `[]`.
* `pullRequests` is read only when `include_prs=1` was sent (`hf_api.py:4399-4401`).
* Each element **MUST** have `name`, `ref`, `targetCommit` (`hf_api.py:4393-4394`).

### 5.2 `list_repo_commits`

```
GET /api/{repo_type}s/{repo_id}/commits/{quote(rev, safe='')}[?expand[]=formatted]
```

`hf_api.py:4483-4490` (V2). Paginated with the same `Link` rules. The query key is
literally `expand[]` (`expand%5B%5D`).

```json
[
  {"id": "0123...", "authors": [{"user": "alice"}], "date": "2026-12-18T00:00:00.000Z",
   "title": "commit title", "message": "body",
   "formatted": {"title": "<span>..</span>", "message": "<span>..</span>"}}
]
```

Mandatory per item: `id`, `authors` (each with `user`), `date`, `title`, `message`
(`hf_api.py:4470-4480`); `formatted` optional (`.get`). Newest first.

---

## 6. Listing repos — `list_models` / `list_datasets` (M1)

```
GET /api/models?filter=...&author=...&search=...&sort=...&limit=...&full=true&cardData=true&config=true&expand=...
GET /api/datasets?...
```

`hf_api.py:2641-2700` (V2).

* `filter` and `search` may repeat (`hf_api.py:2646-2653`).
* `sort` is remapped client-side: `last_modified → lastModified`,
  `trending_score → trendingScore`, `created_at → createdAt` (`hf_api.py:2679-2688`).
  `direction` (`asc`/`desc`) is sent by V0 only (`hf_api.py:2076`, `:2296`, `:2400` V0);
  support it anyway.
* Pagination via `Link: rel="next"`, absolute URLs; `limit` also applied client-side
  with `islice` (`hf_api.py:2698-2700`).
* Response: JSON array of objects accepted by `ModelInfo(**item)` / `DatasetInfo(**item)`
  — `id` only is mandatory, and the client injects `siblings=None` when absent
  (`hf_api.py:2702-2704`).
* Filter by visibility server-side; only return repos the caller may read.

---

## 7. `whoami` (M1 for tokens, M3 for real auth)

```
GET /api/whoami-v2
Authorization: Bearer <token>
```

`hf_api.py:2470-2473` (V2). The library returns the raw dict; consumers index it:

```json
{
  "type": "user",
  "id": "65f1...",
  "name": "alice",
  "fullname": "Alice",
  "email": "alice@example.com",
  "emailVerified": true,
  "canPay": false,
  "periodEnd": null,
  "isPro": false,
  "avatarUrl": "http://host/avatars/alice.png",
  "orgs": [{"name": "acme", "fullname": "Acme", "roleInOrg": "admin"}],
  "auth": {"type": "access_token", "accessToken": {"displayName": "cli", "role": "write", "createdAt": "..."}}
}
```

* `name` — **MUST** (`whoami()["name"]`: `_login.py:485`, `cli/auth.py:204`).
* `orgs` — **MUST** be a list; elements need `name` (`cli/auth.py:202`).
* `id` — optional (`.get`, sandbox code).
* `auth.accessToken.role` / `.displayName` — optional (`_login.py:487-492`).
* `401` for a bad token (message rewritten client-side, `hf_api.py:2475-2490`).
* `429` is expected here (the client special-cases it, `hf_api.py:2491-2498`).

---

## 8. Writes (M3)

### 8.1 `POST /api/repos/create`

`hf_api.py:4884-5007` (V2).

```json
// V2 / V1 body  (hf_api.py:4922-4926)
{"name": "name", "organization": "org-or-null", "visibility": "public|private", "type": "model|dataset"}
// V0 body  (hf_api.py:3701-3710 V0)
{"name": "name", "organization": "org-or-null", "private": true, "type": "model"}
```

* `visibility` is V1/V2; `private` is V0. Accept both; treat `private` as
  `visibility=("private" if true else "public")`.
* `organization` may be JSON `null`.
* `type` is omitted when the caller passed `repo_type=None` (`hf_api.py:4925-4926`).
  Default to model.
* Success: any 2xx with JSON `{"url": ...}` — `d["url"]` is a hard index
  (`hf_api.py:5006-5007`).
* Already exists: `409`, swallowed when `exist_ok=True` (`hf_api.py:4988-4990`). `403` is
  also tolerated with `exist_ok` by probing `repo_info` (`:4991-5000`).
* Never put `"Cannot create repo: another conflicting operation is in progress"` in a 409
  body: the client retries forever (`hf_api.py:4974-4981`).

### 8.2 `DELETE /api/repos/delete`

`hf_api.py:5042-5065` (V2). Body `{"name", "organization", "type"}`. `missing_ok=True`
swallows `RepositoryNotFoundError` only. Body ignored.

### 8.3 `POST /api/repos/move`

`hf_api.py:5283-5300` (V2). Body `{"fromRepo": "a/b", "toRepo": "c/d", "type": "model"}`
(`hf_api.py:5278`). Both ids must be `ns/name` (`:5272-5276`). Body ignored.

### 8.4 `PUT /api/{t}s/{repo}/settings`

`hf_api.py:5133-5139` (V2).

```json
// V2 / V1: {"gated": false|"auto"|"manual", "visibility": "public|private"}
// V0:      {"gated": ..., "private": true|false, "xetEnabled": true|false}
```

Empty payload is rejected client-side (`hf_api.py:5127-5128`). Accept the union; ignore
`xetEnabled`.

### 8.5 Branches

```
POST   /api/{t}s/{repo}/branch/{quote(branch, safe='')}   body: {} | {"startingPoint": "<rev>"}
DELETE /api/{t}s/{repo}/branch/{quote(branch, safe='')}
```

`hf_api.py:7336-7350` (create), `:7405-7415` (delete) (V2). `startingPoint` is the raw
revision (`hf_api.py:7340`). `409` swallowed with `exist_ok`; `403` is also tolerated by
falling back to `list_repo_refs` (`:7347-7360`). `400` for illegal names such as
`refs/pr/5`.

### 8.6 Tags

```
POST   /api/{t}s/{repo}/tag/{quote(revision, safe='')}   body: {"tag": "v1.0", "message": "..."?}
DELETE /api/{t}s/{repo}/tag/{quote(tag, safe='')}
```

`hf_api.py:7472-7490` (create), `:7528-7540` (delete) (V2). `message` ⇒ annotated tag.
`409` swallowed with `exist_ok=True`. Creation takes the revision in the path and the tag
in the body; deletion takes the tag in the path.

### 8.7 `preupload` — the LFS/regular decision

```
POST /api/{t}s/{repo}/preupload/{quote(rev, safe='')}[?create_pr=1]
Content-Type: application/json

{"files": [{"path": "a/b.bin", "sample": "<base64 of first 512 bytes>", "size": 12345}],
 "gitIgnore": "<optional .gitignore content>"}
```

`_commit_api.py:755-790` (V2). Batches of 256 files.

The **server** decides; the client validates and applies. Response:

```json
{"files": [{"path": "a/b.bin", "uploadMode": "lfs", "shouldIgnore": false, "oid": "<optional>"}]}
```

* `files` **MUST** be a list; each element `path` + `uploadMode ∈ {"lfs","regular"}`
  (`_commit_api.py:694-707`). Anything else raises `ValueError`. `"xet"` is not a valid
  value.
* `shouldIgnore` **MUST** be present — `file["shouldIgnore"]` is a direct index
  (`_commit_api.py:779`). Ignored files are dropped from the commit payload
  (`:941-949`).
* `oid` is **optional but dangerous**: it is compared to `_local_oid`, which is the
  **sha256 hex for `lfs` files and the git blob sha1 for `regular` files**
  (`_commit_api.py:286-308`, compare at `hf_api.py:5548-5560`). A mismatch silently skips
  the upload *and* drops the file from the commit. **Omit `oid`** until both hashes are
  computed exactly.
* `size == 0` is forced to `regular` client-side (`_commit_api.py:791-793`); do the same.
* `gitIgnore` is sent only when the commit includes a `.gitignore`
  (`hf_api.py:5722-5727`); otherwise read `.gitignore` from the target revision.
  `.gitattributes` is not related to `shouldIgnore` — it drives the LFS decision.
* Rule for `lfs`: size ≥ 10 MiB, or path matches the revision's `.gitattributes` LFS
  patterns, or the 512-byte sample looks binary (contains a NUL).

### 8.8 LFS batch (upload and download)

```
POST {EP}/{datasets/}{repo_id}.git/info/lfs/objects/batch
Accept: application/vnd.git-lfs+json
Content-Type: application/vnd.git-lfs+json
Authorization: Bearer <token>
```

`lfs.py:182-210` (V2). git-lfs builds the same URL by appending `.git/info/lfs` to the
clone URL (server-discovery.md).

Request:

```json
{"operation": "upload",
 "transfers": ["basic", "multipart"],
 "objects": [{"oid": "<sha256 hex>", "size": 12345}],
 "hash_algo": "sha256",
 "ref": {"name": "refs/heads/main"}}
```

* `ref.name` is the **unquoted** revision and is omitted when `revision=None`
  (`lfs.py:196-197`).
* V0 picks the transfer adapter from the response (`"xet"` only if it asked for it);
  V1/V2 ignore `transfer` and always use `basic`/`multipart` here. Return
  `"transfer": "basic"`.
* 200 even for per-object failures (batch.md):

```json
{"transfer": "basic", "hash_algo": "sha256",
 "objects": [
   {"oid": "<sha256>", "size": 12345, "authenticated": true,
    "actions": {"upload": {"href": "http://host/lfs/upload/<oid>?t=...", "expires_in": 3600},
                "verify": {"href": "http://host/lfs/verify?t=..."}}},
   {"oid": "<sha256>", "size": 999, "error": {"code": 404, "message": "Object does not exist"}}
 ]}
```

Client validation (`lfs.py:310-346` V2): `objects` **MUST** be a list; each element `oid`
(str) + `size` (int); `upload`/`verify` **MUST** be `{href: str, header?: dict}`;
per-object `error` **MUST** be `{message: str, code: int}`. Omitted `actions` ⇒ "already
uploaded, skip" (`lfs.py:269-274`).

Mechanics:

* Basic upload = `PUT href` with the raw body and **no auth header** (`lfs.py:364`). Put
  the signature in the query string. 2xx required; 5xx is retried.
* `verify` = `POST href` with `{"oid","size"}` plus auth headers (`lfs.py:300-308`). Omit
  it if unnecessary — that is legal.
* If `upload.header` has numeric part keys plus `chunk_size`, the client runs the HF
  multipart dance (`lfs.py:283-290`, `:368-400`). Do not emit `chunk_size`.
* `href` may point anywhere; `fix_hf_endpoint_in_url` rewrites a `https://huggingface.co`
  prefix to `HF_ENDPOINT` (`utils/_http.py:825-835`). Prefer your own absolute URLs.
* Download: `{"download": {"href": ...}}`, 200 + body, `Range` must work (git-lfs resumes).
  Per-object `404` for missing blobs.
* Auth failures: `401` + `LFS-Authenticate: Basic realm="..."`; `403` for read-only users
  on `operation: upload`.

Server-side rule (meltingface, not visible on the wire): the blob store is shared by every
repository, so an object existing is **not** evidence that a repository may reference it.
A blob becomes claimable by a repository only when (a) that repository redeemed a signed
upload URL for it — the URL's HMAC binds the repository UUID, so a URL minted for repo A can
never store a blob for repo B — (b) the repository already references the blob in
`repo_lfs_refs`, or (c) the repository ingested it through the Xet CAS: a xorb is stored in
that repository's own `{data}/xet/repos/<uuid>` tree, and `POST /xet/{repo_uuid}/v1/shards` reconstructs
the blob and records a repo-scoped upload grant (§10.2). Commits (`lfsFile`), `git push`
indexing, `resolve` and the batch download half all enforce this; knowing a private repo's
sha256 is never enough.

### 8.9 Commit — `POST /api/{t}s/{repo}/commit/{quote(rev, safe='')}?[create_pr=1]`

`_commit_api.py:1020-1090` (V2).

```
Content-Type: application/x-ndjson
```

One JSON object per line, each `{"key": ..., "value": {...}}`
(`_prepare_commit_payload`, `_commit_api.py:916-1018`):

```jsonl
{"key": "header", "value": {"summary": "commit msg", "description": "", "parentCommit": "0123..."}}
{"key": "file", "value": {"content": "<base64>", "path": "a.txt", "encoding": "base64"}}
{"key": "lfsFile", "value": {"path": "w.bin", "algo": "sha256", "oid": "<sha256>", "size": 12345}}
{"key": "deletedFile", "value": {"path": "old.txt"}}
{"key": "deletedFolder", "value": {"path": "dir"}}
```

* Exactly these five `key` values. `parentCommit` is present only when the caller passed
  `parent_commit` (`:936-938`); otherwise the commit is fast-forward from `rev`.
* `file.value.content` is base64 of the whole file; `encoding` is always `"base64"`.
* `lfsFile` has no `content`; the blob must already exist. Copied LFS files arrive
  **without `size`** (`_commit_api.py:996-1004`) — tolerate it and derive the size.
* `?create_pr=1` ⇒ commit to a new `refs/pr/N`, base `rev`; the response must include
  `pullRequestUrl`.
* Empty commits never reach the server (`hf_api.py:5542-5573`).

Response:

```json
{"commitUrl": "http://host/org/name/commit/<sha>",
 "commitOid": "<sha>",
 "pullRequestUrl": "http://host/org/name/discussions/1"}
```

* `commitUrl` **MUST** contain the literal `/commit/` — `repo_url` is derived with
  `split("/commit/")[0]` (`hf_api.py:467`).
* `commitOid` **MUST** be the new sha.
* `pullRequestUrl` is a hard index when `create_pr=1` (`_commit_api.py:1085`) and **MUST**
  match `.*/discussions/(\d+)` or the client raises `RuntimeError: Unexpected response
  from the hub` (`hf_api.py:273`, `:16080-16092`).
* `409` on CAS/`parentCommit` mismatch surfaces as `HfHubHTTPError`; `400` becomes
  `BadRequestError`.

`delete_file` / `delete_files` and `upload_folder` all funnel into this endpoint
(`hf_api.py:6363` delete_file, `:6450` delete_files, `:6125` upload_folder). Note V2's `upload_folder` (§10.3) issues
**multiple** sequential commits to the same ref when Xet is available.

---

## 9. Error mapping summary

`hf_raise_for_status` (`utils/_http.py:838-1018` V2), in order:

1. `X-Error-Code: RevisionNotFound` → `RevisionNotFoundError`
2. `X-Error-Code: EntryNotFound` → `EntryNotFoundError` (concrete class
   `RemoteEntryNotFoundError`, `errors.py:463`)
3. `X-Error-Code: GatedRepo` → `GatedRepoError`
4. `X-Error-Code: EgressLimitReached` → `EgressLimitError` (V2 only, `errors.py:386`)
5. `X-Error-Message == "Access to this resource is disabled."` → `DisabledRepoError`
6. `X-Error-Code: RepoNotFound`, **or** `401` on a repo-shaped **https** URL with a
   different message → `RepositoryNotFoundError`
7. `400` → `BadRequestError`; `403` → `HfHubHTTPError`; `429` → `HfHubHTTPError`;
   `416` → `HfHubHTTPError`; else `HfHubHTTPError`

Rules:

* Always set `X-Error-Code` for the three 404-ish cases and for gated; over `http://` the
  401 remap is dead code.
* Do not invent codes — unknown codes fall through to the status branches.
* `X-Error-Message` single line, no newlines.
* `X-Request-Id` lands in `HfHubHTTPError.request_id` (`errors.py:120-129`).

---

## 10. Xet — how the client decides, how meltingface serves it, and plain HTTP downloads

This is where 2.x changes the contract. Read this section before writing any upload code.

### 10.1 Downloads — still opt-in via response headers

V2 uses Xet **only** when the HEAD/metadata response carries Xet file data *and*
`hf_xet` is installed (True by default):

```python
# utils/_xet.py:54-91 (V2)
file_hash = response.headers["X-Xet-Hash"]                        # required
refresh   = response.links["xet-auth"]["url"] or headers["X-Xet-Refresh-Route"]  # one required
# file_download.py:2082-2088 (V2)
if xet_file_data is not None and is_xet_available(): xet_get(...)
else: http_get(url_to_download, ...)                              # normal 200/206 path
```

`is_xet_available()` is `is_package_available("hf_xet") and not HF_HUB_DISABLE_XET`
(`utils/_runtime.py:157-162` V2, `constants.py:348`).

If it switched, the client `GET`s the refresh route (`xet-read-token`) and requires
`X-Xet-Cas-Url`, `X-Xet-Access-Token`, `X-Xet-Token-Expiration`
(`utils/_xet.py:89-101`, `constants.py:339-341`). There is **no** HTTP fallback for that
file if that call fails.

By default no Xet download headers are emitted, so `hf_hub_download`, `snapshot_download`
and `hf download` use HTTP. With `MELT_XET_READS_ENABLED=true`, a HEAD that opts in with
`Accept: application/vnd.xet-fileinfo+json` can advertise `X-Xet-Hash` and
`X-Xet-Refresh-Route` for an authorized file with verified local Xet metadata. Tree and
paths-info never carry `xetHash`. Git/LFS-only files, mirrors, and old Xet files without a
verified read manifest stay on HTTP. See [Xet ingest §5](xet-ingest.md#5-opt-in-native-downloads-p1).

### 10.2 Uploads — Xet is mandatory on 2.x clients, and meltingface serves it

`_commit_api._upload_files` branches on package availability alone, with **no**
fallback:

```python
# _commit_api.py:379-403 (V2) — verbatim shape
if is_xet_available():
    _upload_xet_files(...)
    return
# legacy LFS path only when hf_xet is absent/disabled
```

* `hf-xet` is a **required** dependency in the 2.8.0 metadata, so on a normal install this
  branch is always taken. Every `upload_file`, `upload_folder`, `create_commit` and
  `preupload_lfs_files` call first does
  `GET /api/{t}s/{repo}/xet-write-token/{rev}[?create_pr=1]` (`_commit_api.py:625-635`,
  `utils/_xet.py:248-280`) and needs the three `X-Xet-*` headers. Anything else aborts the
  upload — the error is `HfHubHTTPError`/`ValueError`/`EnvironmentError`, never a silent
  LFS fallback.
* The server cannot veto this: `"xet"` is gone from the LFS `transfers` list
  (`_commit_api.py:423`) and preupload's `uploadMode` is restricted to `lfs`/`regular`
  (`_commit_api.py:703`), so preupload cannot steer the client either. Preupload is still
  called before every upload (`hf_api.py:5737`), so the endpoint must work even when the
  client then ignores `uploadMode` and goes to Xet.
* **meltingface implements the Xet ingest side**, so an unmodified 2.x upload succeeds:
  * `GET /api/{t}s/{repo}/xet-write-token/{rev}[?create_pr=1]` returns the `CasJWTInfo`
    body (`accessToken`, `casUrl`, `exp`) plus `X-Xet-Cas-Url`, `X-Xet-Access-Token` and
    `X-Xet-Token-Expiration`. The token is HMAC-signed and bound to the repository UUID,
    the revision (branch or PR only; `None` is accepted for `create_pr=1`) and `write`
    scope. Mirrors refuse it with `403`; a disabled server answers `404`.
  * `casUrl` is `{public_url}/xet/{repo_uuid}` so native clients keep separate local shard
    caches for separate repos. `POST|HEAD {casUrl}/v1/xorbs/{prefix}/{hash}`,
    `POST {casUrl}/v1/shards` and `POST {casUrl}/v1/telemetry` require a matching write token.
    Grants, chunk probes and `POST {casUrl}/v2/shards` answer `404` so the client takes the direct v1 path; a
    `5xx` would be retried, so client-caused rejections are `400`/`401`/`403`/`413`.
  * Xorbs are stored per repository (`{data}/xet/repos/<uuid>/xorbs`), and shard
    reconstruction reads only that repository's store, then records a repo-scoped upload
    grant. The following commit's `lfsFile` is what makes the blob downloadable, so
    `resolve`/batch-download keep enforcing §8.8.
  * `MELT_XET_ENABLED` (default on) is the operator switch. When off, `xet-write-token`
    answers `404` and a 2.x upload aborts; the client has no fallback to take.
* **LFS fallback (supported, no longer required):** `HF_HUB_DISABLE_XET=1` makes
  `is_xet_available()` false, restores the whole
  legacy LFS path, disables the `Accept: application/vnd.xet-fileinfo+json` HEAD header,
  and makes `upload_folder` use the single-commit path. It is the only way to force LFS on
  a 2.x client, and the compat gate asserts it explicitly. Not installing `hf_xet` is not
  viable: 2.x pulls it in automatically.
* Read tokens are independent of uploads. The server only issues them for the
  opt-in, file-specific refresh route described in §10.1.
* V0/V1 behaviour, for the legacy note: V0 let the server pick via `transfer: "xet"` (so
  answering `"basic"` defeated Xet even with `hf_xet` installed, `_commit_api.py:378-434`
  V0); V1 and V2 decide client-side (`_commit_api.py:396-412` V1/V2). On 1.x, `hf-xet` is
  an optional extra, so the standard LFS path is used unless the extra is installed.

### 10.3 `upload_folder` in 2.x is a multi-commit streamed pipeline

With Xet available, `upload_folder` does **not** call `create_commit` once. It runs
`_upload_pipeline.pipelined_upload` (`hf_api.py:6323-6343`), which:

1. calls preupload in batches of 64 files (`_upload_pipeline.py:65,500`),
2. uploads chunks to Xet while committing finished batches,
3. issues one `commit` per adaptive batch against the same ref
   (`_upload_pipeline.py:674-690`, message suffix `(part N)`), with
   `retry_on_error=True`, and **never** `create_pr=1` on those batches,
4. if nothing changed, calls `repo_info(revision=...)` and synthesises the commit info
   (`_upload_pipeline.py:701-716`).

Server consequences: the commit endpoint must accept many fast-forward commits in a row
on the same branch, tolerate `parentCommit=None`, and stay fast (the client adapts the
batch size to commit latency, starting at 256 files, `_upload_pipeline.py:68-72`).
`HF_HUB_DISABLE_XET=1` forces the classic single-commit path.

---

## 11. `git-lfs` interoperability

* LFS server URL = clone URL + `.git/info/lfs`; for `http://host/org/name` that is
  `http://host/org/name.git/info/lfs` (server-discovery.md). So the `.git`-suffixed and
  plain clone forms must both resolve.
* Batch request/response exactly as §8.8. `git-lfs` always offers `transfers: ["basic"]`
  and assumes `basic` when `transfer` is absent (batch.md).
* Per-object errors keep the HTTP status at 200; repository-level failures use 401/403/404
  with `{message, request_id?, documentation_url?}`.
* `Accept: application/vnd.git-lfs+json` — return 406 only if you truly cannot.
* `git lfs locks` warning: return `{"locks": [], "next_cursor": ""}` from
  `POST /{repo}.git/info/lfs/locks/verify`.

---

## 12. Checklist

Milestones: **M1** = read-only hub, **M3** = auth + writes. Everything below is required
for V2; V0/V1 additionally need the items marked in §13.

| Endpoint | Method | Milestone | Must-have fields / headers |
|---|---|---|---|
| `/{repo}/resolve/{rev}/{path}` | HEAD, GET | M1 | `X-Repo-Commit` (`[\w-]+`) on 200 **and** 404; `ETag` (`[\w-]+`, blob sha1 / LFS sha256); `Content-Length`; `Accept-Ranges`; 206 + `Content-Range`; JSON + `X-Error-Code` errors; no gzip |
| `/datasets/{repo}/resolve/{rev}/{path}` | HEAD, GET | M1 | same |
| `/api/models/{repo}[/revision/{rev}]` | GET | M1 | `id`, **`sha`**, `siblings[].rfilename`; `lfs.sha256/size/pointerSize` if `lfs` |
| `/api/datasets/{repo}[/revision/{rev}]` | GET | M1 | same |
| `/api/{t}/{repo}/tree/{rev}[/{path}]` | GET | M1 | array of `{type, path, size, oid}`, `lfs{oid,size,pointerSize}`; **no `xetHash`**; absolute `Link rel=next`; bools as `true`/`false` (and `True`/`False` for V0) |
| `/api/{t}/{repo}/paths-info/{rev}` | POST (form) | M1 | `paths` repeated, `expand`; array of RepoFile/RepoFolder; unknown paths omitted |
| `/api/{t}/{repo}/refs` | GET | M1 | `branches`, **`converts`**, `tags` (each `{name, ref, targetCommit}`); `pullRequests` when `include_prs=1` |
| `/api/{t}/{repo}/commits/{rev}` | GET | M1 | `{id, authors[].user, date, title, message}`; `expand[]=formatted` optional |
| `/api/models`, `/api/datasets` | GET | M1 | array of `{id, ...}`; `filter`/`search` repeatable; absolute `Link rel=next` |
| `/api/whoami-v2` | GET | M3 (M1 stub) | `name`, `orgs[].name`; `auth.accessToken.role` optional; 401 for bad token |
| `/{repo}.git/info/lfs/objects/batch` (+`/datasets/`) | POST | M1 download, M3 upload | `objects[].{oid,size}`; `transfer:"basic"`; upload `actions.upload.href` (auth-free PUT) / `verify`; omit `actions` when the object exists; per-object `error{code,message}` |
| `/lfs/upload/{oid}` | PUT | M3 | signed query, no bearer, verify sha256+size, 2xx |
| `/api/repos/create` | POST | M3 | accept `private` **and** `visibility`; `organization` null; 409 on exists; `{"url": ...}` |
| `/api/repos/delete` | DELETE | M3 | body `{name, organization, type}`; 404 + `RepoNotFound` when absent |
| `/api/repos/move` | POST | M3 | `{fromRepo, toRepo, type}`; DB-only |
| `/api/{t}/{repo}/settings` | PUT | M3 | accept `gated` + `visibility`/`private`; ignore `xetEnabled` |
| `/api/{t}/{repo}/branch/{branch}` | POST, DELETE | M3 | `startingPoint`; 409 on exists |
| `/api/{t}/{repo}/tag/{rev}` and `/tag/{tag}` | POST, DELETE | M3 | `{tag, message?}`; 409 on exists |
| `/api/{t}/{repo}/preupload/{rev}` | POST | M3 | `files[].{path, uploadMode, shouldIgnore}` — `shouldIgnore` mandatory, `oid` should be omitted; accept `gitIgnore` |
| `/api/{t}/{repo}/commit/{rev}` | POST (ndjson) | M3 | 5 keys; `parentCommit`; `create_pr=1`; `commitUrl` with `/commit/`, `commitOid`, `pullRequestUrl` matching `/discussions/<n>`; accept many fast-forward commits (V2 pipeline) |
| `/api/{t}/{repo}/xet-write-token/{rev}[?create_pr=1]` | GET | M3 | JSON `{accessToken, casUrl, exp}` + `X-Xet-Cas-Url` / `X-Xet-Access-Token` / `X-Xet-Token-Expiration`; HMAC token bound to repo UUID + branch/PR + write scope; `403` for mirrors, `404` when disabled |
| `/api/{t}/{repo}/xet-read-token/{rev}?file=…` | GET | P1 | opt-in, file-scoped token; `404` when disabled or missing a file selector |
| `/xet/{repo_uuid}/v1/reconstructions/{hash}`, `/xet/{repo_uuid}/v1/fetch_term?grant=…` | GET | P1 | opt-in native reads; read token for reconstruction, signed exact byte range for fetch |
| `/xet/{repo_uuid}/v1/xorbs/{prefix}/{hash}`, `/xet/{repo_uuid}/v1/shards`, `/xet/{repo_uuid}/v1/telemetry` | POST, HEAD | M3 | native Xet CAS ingest: v1 only, repo-scoped URL, token and store; grant/chunk probes and v2 shards answer `404` |
| `GET /api/models/{repo}/safetensors-metadata/{path}` | GET | optional | only if `get_safetensors_metadata` must work; returns `{parameters, total}` style metadata |
| `/api/buckets/...`, `/buckets/{id}/resolve/...` | — | non-goal | V2 bucket API (`X-File-Mode`, xet-based); do not implement |

---

## 13. 2.x vs 1.x vs 0.x

Everything not listed here is identical across the three lines (URLs, JSON shapes, error
codes, pagination, LFS wire format). One server can satisfy all three at once: 0.x/1.x
uploads use LFS, while 2.x uploads need the Xet ingest surface from §10.2 (or
`HF_HUB_DISABLE_XET=1` on the client).

| Area | 0.36.2 (`V0`) | 1.33.0 (`V1`) | 2.8.0 (`V2`) |
|---|---|---|---|
| HTTP stack | `requests` | `httpx` | `httpx2>=2` |
| bool query values | `True`/`False` | `true`/`false` | `true`/`false` |
| `hf_xet` | optional extra | optional extra | **hard dependency** (x86_64/arm64) |
| Xet download trigger | `X-Xet-Hash` + refresh route (`utils/_xet.py:29-70` V0) | same (`file_download.py:2014`) | same + `Accept: application/vnd.xet-fileinfo+json` on HEAD (`file_download.py:1720-1723`) |
| Xet upload selection | **server**: `transfer: "xet"` only if client offered it (`_commit_api.py:378-434` V0) | **client**: `is_xet_available()`, no veto (`_commit_api.py:396-412`) | **client**: same, plus hard dep and bytes/streams also go to Xet (`_commit_api.py:379-403`) |
| LFS upload fallback | automatic when server says `basic` | only if `hf_xet` absent/disabled | only with `HF_HUB_DISABLE_XET=1` |
| `create_repo` privacy | `private: bool` (`hf_api.py:3701-3710`) | `visibility: str` (`hf_api.py:4779-4784`) | `visibility: str` (`hf_api.py:4922-4926`) |
| `update_repo_settings` | `private`, `xetEnabled` (`hf_api.py:3934-3951`) | `visibility` (`hf_api.py:4975-4986`) | `visibility` (`hf_api.py:5119-5124`) |
| `snapshot_download` file list | `repo_info.siblings`, tree only as fallback (`_snapshot_download.py:260-274`) | always `list_repo_tree` (`_snapshot_download.py:401-408`) | always `list_repo_tree`, plus `_validate_commit_hash` on `sha` (`_snapshot_download.py:281-299`) |
| `sha` / `ETag` charset validation | none (`file_download.py:1569-1589`) | none | `[\w-]+` enforced (`file_download.py:1853,1862,2221-2230`) |
| `Content-Length` on resolve | **always required** (`file_download.py:1586-1589`) | required unless Xet metadata | required unless Xet metadata (`file_download.py:1866-1869`) |
| HEAD redirect following | relative only (`file_download.py:283-303`) | same/Hub host (`utils/_http.py:725-775`) | same/Hub host, `Location` resolved with `urljoin` (`file_download.py:1740`) |
| 404 class | `EntryNotFoundError` | `RemoteEntryNotFoundError` (subclass) | same |
| `upload_folder` | one commit | one commit | streamed multi-commit pipeline when Xet available (`hf_api.py:6323-6343`) |
| > 50 GB plain HTTP | allowed with `hf_transfer` (`file_download.py:410-421`) | refused (`file_download.py:378-384`) | refused (`file_download.py:383-388`) |
| `EgressLimitReached` code | n/a | n/a | `EgressLimitError` (`utils/_http.py:908-912`) |
| Buckets API | n/a | n/a | `/api/buckets/...`, `X-File-Mode` (non-goal) |

Practical reading: target V2, keep the V0-only quirks in mind (`private` payloads,
mandatory `Content-Length`, `True`/`False` bools, `siblings`), and serve the native
Xet ingest surface for 2.x. `HF_HUB_DISABLE_XET=1` is the supported fallback that forces
LFS, not a requirement for writes.

---

## 14. Where plan §4/§5 was wrong or incomplete

Verified above; recorded so the plan can be corrected.

1. **Xet upload is mandatory in 2.x; the server must serve it or the client must disable
   it.** Plan §1 asserts "we serve plain HTTP/LFS; clients fall back automatically". True
   for download (no `X-Xet-*` headers ⇒ HTTP). False for upload on 1.x and 2.x: the client
   picks Xet from `is_xet_available()`, and in 2.x `hf-xet` is a hard dependency, so there
   is no automatic LFS fallback. meltingface therefore implements the Xet ingest surface
   (§10.2); `HF_HUB_DISABLE_XET=1` remains the supported way to force the legacy LFS path.
   Nothing in the API can veto the client's choice.
2. **The 401→`RepositoryNotFoundError` remap does not exist over plain HTTP.** The
   client regex is anchored `^https://` (`utils/_http.py:176-189` V2, unchanged since
   V0). Plan §4.2 says HF returns 401 and "the client maps both", which only holds for
   `https`. With `HF_ENDPOINT=http://meltingface:8080` a bare 401 is a generic
   `HfHubHTTPError`; `X-Error-Code: RepoNotFound` is required.
3. **`create_repo` no longer sends `private`** since 1.x — it sends `visibility`. A server
   that only reads `private` silently creates public repos for 1.x/2.x clients.
4. **`update_repo_settings` likewise** (`visibility` vs `private` + `xetEnabled`).
5. **`/api/{t}/{repo}/refs` requires `converts`** — it is a hard `KeyError`, easy to drop.
6. **`preupload` must return `shouldIgnore` for every file** (hard index) and should
   **omit `oid`**; plan §4.3 lists the field without noting the `KeyError` or the
   sha1/sha256 semantics of `oid` that silently drop uploads.
7. **`oid` has two meanings**: sha256 for `lfs`, git sha1 of raw content for `regular`
   (`_commit_api.py:286-308`). Returning the blob sha1 for an LFS upload makes the client
   skip it and omit the file from the commit.
8. **`commitUrl` must contain `/commit/` and `pullRequestUrl` must be
   `.../discussions/N`** — the PR URL is regex-validated and raises `RuntimeError`.
9. **`repo_info` must always return `sha`** (asserted by `snapshot_download`, and charset
   validated in 2.x), and for 0.x it should return `siblings[].rfilename` or every
   snapshot falls back to a tree crawl.
10. **`Content-Length` is mandatory for 0.x** on every resolve, and the LFS `ETag` must be
    the real sha256 (all three versions hash local files against a sha256-shaped etag).
11. **Pagination `Link` must be absolute** — 0.x passes it straight to `requests`.
12. **`Authorization` must not be required on the LFS `upload` PUT**: the client sends the
    body with no auth headers, so the plan's signed-URL approach is required.
13. **`resolve` errors need `X-Error-Code` even for 404**, otherwise `file_exists` raises
    instead of returning `False` and missing repos never produce
    `RepositoryNotFoundError`.
14. **resolve must not gzip**, and 0.x needs `X-Repo-Commit` + `Content-Length` on the
    HEAD itself; `X-Linked-*` only matters when redirecting.
15. **`paths-info` is form-encoded, not JSON**, and `list_repo_files` is implemented as
    `list_repo_tree(recursive=True)`, so the tree endpoint must work for all versions.
16. **2.x `upload_folder` is many commits, not one.** The plan's NDJSON commit endpoint
    must accept a stream of fast-forward commits on the same ref, with no `create_pr`, and
    stay under the client's adaptive batch timing. Also `repo_info` is called after a
    no-op upload to synthesise a `CommitInfo`.
17. **`ETag`/`X-Repo-Commit` must be `[\w-]+`** in 2.x (`file_download.py:2221-2230`);
    quoted-looking or dotted etags now raise `FileMetadataError` instead of just
    producing odd cache paths.
18. **HEAD now advertises `Accept: application/vnd.xet-fileinfo+json`** in 2.x. Return
    normal resolve headers, not `406`. Only add Xet metadata for opt-in verified reads.
