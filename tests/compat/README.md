# meltingface HF wire-compatibility gate

Black-box gate for the milestones in `.opencode/plan.md`. It drives the
**unmodified** `huggingface_hub` client (plus real `git` / `git-lfs`) against a
real `melt serve` process, so it asserts the wire protocol, not internals.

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
MELT_BIN=target/debug/melt tests/compat/run.sh -k download -q     # extra args go to pytest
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
| write | 2.x | **native Xet CAS** (`/xet/v1/xorbs`, `/xet/v1/shards`) |
| write | 2.x | **explicit LFS fallback** (`HF_HUB_DISABLE_XET=1`) |

Write legs include the authenticated `git push` → `snapshot_download`
regression (`test_push.py`) and prove the transport actually used: the 2.x
native leg requires the server's `{data}/xet` xorb store to grow, while the
0.x/1.x and LFS-fallback legs require it to stay untouched.

CI calls `run.sh` once per leg instead of the full matrix:

```sh
MELT_COMPAT_SUITE=read|write|all|ml \
MELT_COMPAT_HUB_SPEC='<1'|'>=1,<2'|'>=2,<3' \
MELT_COMPAT_EXPECT_HUB_MAJOR=0|1|2 \
MELT_COMPAT_XET_MODE=native|lfs \
MELT_BIN=/path/to/melt tests/compat/run.sh
```

`MELT_COMPAT_XET_MODE=lfs` is only valid on the 2.x line and sets
`HF_HUB_DISABLE_XET=1` before `huggingface_hub` is imported.

## Client isolation

`conftest.py` sets, **before** `huggingface_hub` is imported: `HF_HOME` (fresh
temp dir), `HF_HUB_DISABLE_TELEMETRY=1`, `HF_HUB_DISABLE_IMPLICIT_TOKEN=1`;
it unsets `HF_TOKEN`, `HUGGING_FACE_HUB_TOKEN`, `HF_ENDPOINT`. Every client call
passes `endpoint=` explicitly; the session fixture also patches
`huggingface_hub.constants.ENDPOINT` and sets `HF_ENDPOINT` for the
`transformers`/`datasets` paths that cannot take an endpoint argument.

`run.sh` additionally gives every variant its own `GIT_CONFIG_GLOBAL` (empty
file), `GIT_CONFIG_SYSTEM=/dev/null`, `GIT_CONFIG_NOSYSTEM=1`,
`XDG_CONFIG_HOME`, `HF_HOME` and `HF_HUB_CACHE`. `conftest.py` repeats that git
isolation for the server's `git upload-pack`/`receive-pack` subprocesses, and
test-created git processes use `harness.git_env()`: no credential helpers, no
user/system config, no inherited `GIT_LFS_SKIP_SMUDGE`.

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

| file | milestone | scope |
|---|---|---|
| `test_download.py` | M1 | `hf_hub_download` (main/sha/tag/branch-with-slash), LFS vs regular, dataset + legacy ids, `snapshot_download` (+ allow/ignore patterns), cache hits, `.incomplete` resume, raw `Range` 206 |
| `test_metadata.py` | M1 | `model_info`/`dataset_info` (`sha`, siblings, `cardData`, tags, `files_metadata`), `list_repo_files`, `list_repo_tree` (recursive/non-recursive/path), `get_paths_info`, `file_exists`, `repo_exists`, `list_repo_refs`, `list_repo_commits`, `list_models` |
| `test_errors.py` | M1 | `RepositoryNotFoundError`, `RevisionNotFoundError`, `EntryNotFoundError`; raw `X-Error-Code` |
| `test_headers.py` | M1 | `resolve` HEAD/GET headers: `X-Repo-Commit`, `ETag`, `X-Linked-Etag`/`X-Linked-Size`, `Accept-Ranges`, `nosniff`, no Xet headers, `Range` |
| `test_git.py` | M1 | `git clone` (with/without `.git`, branch, tag, dataset) + `git lfs pull`, byte-identical |
| `test_ml.py` | optional | `AutoConfig`, `AutoTokenizer`, `datasets.load_dataset`; marker `ml`, needs the extra, never gates CI |
| `test_write.py` | M3 | `create_repo`, `upload_folder` (small + 12 MiB LFS), stale `parent_commit` → 409, branch/tag, `delete_file`, private repo invisibility, read-scope token cannot write, native-Xet vs LFS transport |
| `test_push.py` | M3 | authenticated `git push` (small files + 12 MiB LFS) is indexed, then `snapshot_download` serves the pushed content |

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
* `--melt-keep-artifacts` keeps the temp data dir + server log (path printed in
  the header) for post-mortems; `MELT_READY_TIMEOUT` (default 120 s) tunes
  server startup.
