# meltingface HF wire-compatibility gate

Black-box compatibility gate. It drives the **unmodified** `huggingface_hub`
client (plus real `git` / `git-lfs`) against a real `melt serve` process, so it
asserts the wire protocol, not internals. See the
[client compatibility notes](../../docs/api-compat.md) for verified scope.

This suite is **fail-closed**. It is not a smoke test:

* a missing `melt` binary is a failure, never a skip;
* an unbuildable fixture (no `git-lfs`, bad `git`) is a failure;
* a skipped non-`ml` test fails the run;
* a run that collects zero tests fails;
* a resolved `huggingface_hub` major line that does not match
  `MELT_COMPAT_EXPECT_HUB_MAJOR` fails before collection.

Only `test_ml.py` may skip (marker `ml`), and ML is never part of the gate.

## Prerequisites

* a built server binary. CI builds `melt` **once** and every leg reuses that
  artifact; the suite itself never runs `cargo` or `nix build`.
* `git` and `git-lfs` (the flake devshell provides both)
* `uv` (the flake devshell provides it)
* isolated git config and HF caches (see below; CI and `run.sh` create them)

```sh
MELT_BIN=target/debug/melt tests/compat/run.sh                    # full mandatory matrix
```

`run.sh` re-execs into `nix develop` when `git-lfs` is missing, so a Nix host
does not need it globally.

## What the gate runs

The full matrix (`tests/compat/run.sh` with no slice env) runs:

| suite | client line | transport |
|---|---|---|
| read | 0.x (`<1`) | LFS / plain HTTP |
| read | 1.x (`>=1,<2`) | LFS / plain HTTP |
| read | 2.x (`>=2,<3`) | plain HTTP downloads (no `X-Xet-*`) |
| write | 0.x | LFS |
| write | 1.x | LFS |
| write | 2.x | **native Xet CAS** (`/xet/{repo_uuid}/v1/xorbs`, `/xet/{repo_uuid}/v1/shards`) |
| write | 2.x | **explicit LFS fallback** (`HF_HUB_DISABLE_XET=1`) |

Write legs include the authenticated `git push` → `snapshot_download`
regression (`test_push.py`) and prove the transport actually used: the 2.x
native leg requires new xorbs and shards in the server's `{data}/xet/repos`
store, while the LFS legs require it to stay untouched. The transport
regression also uploads identical bytes to two repos in the same client
session. Moving a CAS token to another repo's URL fails, and replaying a
source shard with the target's own token fails until its xorbs are uploaded there.

CI calls `run.sh` once per leg instead of the full matrix:

```sh
MELT_BIN=/path/to/melt MELT_COMPAT_SUITE=write \
  MELT_COMPAT_HUB_SPEC='>=2,<3' MELT_COMPAT_EXPECT_HUB_MAJOR=2 \
  MELT_COMPAT_XET_MODE=native tests/compat/run.sh
```

`MELT_COMPAT_XET_MODE=lfs` sets `HF_HUB_DISABLE_XET=1` before import. The
legacy legs also use this mode: their wheel can install `hf_xet`, but the
gate checks the transport, not the absence of that package.

## Client isolation

`conftest.py` sets a fresh `HOME`, `HF_HOME`, and XDG dirs before importing
`huggingface_hub`; it clears inherited Git, Hub, and Xet overrides. It checks
that the client sees no implicit token and that its cache/token paths are
under the temporary home. Every mandatory client call uses the local endpoint;
the session fixture also patches
`huggingface_hub.constants.ENDPOINT` and sets `HF_ENDPOINT` for the
`transformers`/`datasets` paths that cannot take an endpoint argument.

`run.sh` resolves each mandatory client in an isolated uv environment, not
an overlay on the default 2.x project. Git ignores user/system config,
including in the server's `git upload-pack`/`receive-pack` subprocesses. The
push credential is scoped to the local repo URL in process-only Git config;
it is not part of the URL, a command argument, or an on-disk Git setting.

The 2.x native leg also requires `hf_xet` to be installed; 2.x has no automatic
LFS fallback, so a missing package is a gate failure, not a skip.

## Server contract assumed by the fixtures

```sh
melt serve  --data-dir D --listen 127.0.0.1:PORT --public-url http://127.0.0.1:PORT
# readiness: GET /healthz -> 200

melt import --data-dir D --type model|dataset --as <ns/name or single-segment> <git-working-repo>
# the path must have a real .git/lfs/objects (or be a bare repo with them)
```

The session fixture picks a free port, starts the server on a fresh temp data
dir, imports the fixture repos **while the server is running**, then exposes
`endpoint` / `api` / `melt` (see `conftest.py`). Import order is not asserted.

Write legs use the documented admin CLI contract:

```sh
melt admin user add    --data-dir D --username U --password P --admin
melt admin token create --data-dir D --username U --name N --scope write   # token on stdout
```

Xet ingest is enabled by default (`MELT_XET_ENABLED`, default on). The server
issues write tokens and accepts the v1 CAS subset; read tokens answer `404` and
`resolve` never advertises `X-Xet-*`, so downloads stay plain HTTP/LFS.

## Test modules

| file | scope |
|---|---|
| `test_download.py` | `hf_hub_download` (main/sha/tag/branch-with-slash), LFS vs regular, dataset + legacy ids, `snapshot_download` (+ allow/ignore patterns), cache hits, `.incomplete` resume, raw `Range` 206 |
| `test_metadata.py` | `model_info`/`dataset_info` (`sha`, siblings, `cardData`, tags, `files_metadata`), `list_repo_files`, `list_repo_tree` (recursive/non-recursive/path), `get_paths_info`, `file_exists`, `repo_exists`, `list_repo_refs`, `list_repo_commits`, `list_models` |
| `test_errors.py` | `RepositoryNotFoundError`, `RevisionNotFoundError`, `EntryNotFoundError`; raw `X-Error-Code` |
| `test_headers.py` | `resolve` HEAD/GET headers: `X-Repo-Commit`, `ETag`, `X-Linked-Etag`/`X-Linked-Size`, `Accept-Ranges`, `nosniff`, no Xet headers, `Range` |
| `test_git.py` | `git clone` (with/without `.git`, branch, tag, dataset) + `git lfs pull`, byte-identical |
| `test_ml.py` | Optional: `AutoConfig`, `AutoTokenizer`, `datasets.load_dataset`; marker `ml`, needs the extra, never gates CI |
| `test_write.py` | `create_repo`, `upload_folder` (small + 12 MiB LFS), stale `parent_commit` → 409, branch/tag, `delete_file`, private repo invisibility, read-scope token cannot write, native-Xet vs LFS transport |
| `test_push.py` | authenticated `git push` (small files + 12 MiB LFS) is indexed, then `snapshot_download` serves the pushed content |

Markers: `m3` is deselected by default (`addopts = -m "not m3"`); the gate
passes an explicit `-m` per leg. `ml` tests are skipped unless installed:

```sh
MELT_BIN=target/debug/melt MELT_COMPAT_SUITE=ml \
MELT_COMPAT_HUB_SPEC='>=2,<3' MELT_COMPAT_EXPECT_HUB_MAJOR=2 \
  tests/compat/run.sh
```

(`run.sh` adds `--extra ml` for the `ml` suite.)

## Fixtures

`fixtures.py` builds three repos with real git/real git-lfs in a session temp
dir; `build_fixtures.py OUTDIR` runs the same code standalone (useful when
debugging `melt import`):

| repo | type | contents |
|---|---|---|
| `acme/tiny-model` | model | README with YAML card, tiny `BertConfig`, `vocab.txt`+tokenizer files, 3 MiB `model.safetensors` (LFS), `nested/dir/file.txt`, `.gitattributes`; commit 2 changes `config.json`; branch `dev/feature` (extra file); lightweight tag `v1` at commit 1 |
| `tinygpt` | model | legacy single-segment id, one 1 MiB LFS `model.bin` |
| `acme/tiny-data` | dataset | dataset card, `data/train.csv`, `data/test.jsonl`, 2 MiB `data/blob.bin` (LFS) |

`fixtures.json` (also returned by `build_all_fixtures`) records per revision:
commit sha, and for every file its `blob_sha1` (regular-file ETag), `sha256`
(LFS oid), `size`, `lfs` flag. Tests assert against that, not literals.

```sh
nix develop -c python3 tests/compat/build_fixtures.py /tmp/melt-fixtures
```

## Assumptions / notes for server authors

* `GET /healthz` returns 200 once the HTTP listener is up (the fixture imports
  repos *after* readiness, while the server runs).
* `melt import` is idempotent enough for a fresh data dir; it must ingest LFS
  objects from `.git/lfs/objects` and rewrite pointer files.
* `resolve` serves LFS bytes directly (200) instead of a 302; `huggingface_hub`
  accepts either. `ETag` for LFS is the sha256, for regular files the git blob
  sha1 (`X-Linked-Etag` may be quoted too).
* Revision resolution order: full sha → branch → tag, with URL-encoded `/`
  in branch names (`dev%2Ffeature`).
* Dataset resolve URLs are `/datasets/...`; legacy single-segment ids
  (`tinygpt`) must not be parsed as a namespace.
* `siblings` for LFS entries in `?blobs=true` responses must expose the real
  content `sha256` and `size` (tests assert both).
* Mixed csv/jsonl `data/` dirs cannot be auto-inferred by `datasets`; that one
  client limitation skips instead of failing (`test_load_dataset_repo_auto_inference`).
* No `X-Xet-Hash` / xet-auth `Link` headers on `resolve`: tests fail if any
  `*xet*` response header is advertised. Write tokens and the v1 CAS subset are
  implemented for uploads.
* `--melt-keep-artifacts` keeps the temp data dir + server log (use `-s` or `-rP`
  to see the path) for post-mortems; `MELT_READY_TIMEOUT` (default 120 s) tunes
  server startup.
