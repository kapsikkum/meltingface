# meltingface HF wire-compatibility harness

Black-box tests that gate the milestones in `.opencode/plan.md`. They drive the
**unmodified** `huggingface_hub` client (plus real `git` / `git-lfs`) against a
real `melt serve` process, so they assert the wire protocol, not internals.

Everything here fails or skips until the server exists. With no binary present
the whole suite is skipped and exits 0.

## Prerequisites

* run from the repo devshell (`nix develop`) — needs `git` and `git-lfs`
* `uv` (in the devshell)
* a built server: `target/debug/melt`, or `MELT_BIN=/path/to/melt`

```sh
nix develop -c uv run --project tests/compat pytest tests/compat          # default line: huggingface_hub 2.x
bash tests/compat/run.sh                                                  # full matrix, re-execs into nix develop
bash tests/compat/run.sh -k download -q                                   # extra args go to pytest
```

The matrix (`tests/compat/run.sh`) runs three pinned client lines:

```sh
uv run --project tests/compat --with 'huggingface_hub<1'      pytest tests/compat   # 0.3x
uv run --project tests/compat --with 'huggingface_hub>=1,<2'  pytest tests/compat   # 1.x
uv run --project tests/compat --with 'huggingface_hub>=2,<3'  pytest tests/compat   # 2.x (= pyproject default)
```

`tests/compat/pyproject.toml` pins `huggingface_hub>=2,<3`, so a plain
`uv run --project tests/compat` resolves the 2.x line (currently 2.8.0);
`--with` narrows the range for the older lines. Client-specific differences the
helpers absorb: `ModelInfo.cardData` is a dict subclass (`CardData`) in every
line, `RepoFile`/`RepoFolder`/`BlobLfsInfo`/`GitRefs`/`CommitInfo` field names
are unchanged, error classes live in `huggingface_hub.errors` (also re-exported
from `huggingface_hub.utils`), and the 2.x pytest plugin is disabled with
`-p no:huggingface_hub` so a 2.x entry point cannot shadow a 0.3x install.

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

M3 admin CLI contract used by `test_write.py`:

```sh
melt admin user add    --data-dir D --username U --password P --admin
melt admin token create --data-dir D --username U --name N --scope write   # token on stdout
```

## Test modules

| file | milestone | scope |
|---|---|---|
| `test_download.py` | M1 | `hf_hub_download` (main/sha/tag/branch-with-slash), LFS vs regular, dataset + legacy ids, `snapshot_download` (+ allow/ignore patterns), cache hits, `.incomplete` resume, raw `Range` 206 |
| `test_metadata.py` | M1 | `model_info`/`dataset_info` (`sha`, siblings, `cardData`, tags, `files_metadata`), `list_repo_files`, `list_repo_tree` (recursive/non-recursive/path), `get_paths_info`, `file_exists`, `repo_exists`, `list_repo_refs`, `list_repo_commits`, `list_models` |
| `test_errors.py` | M1 | `RepositoryNotFoundError`, `RevisionNotFoundError`, `EntryNotFoundError`; raw `X-Error-Code` |
| `test_headers.py` | M1 | `resolve` HEAD/GET headers: `X-Repo-Commit`, `ETag`, `X-Linked-Etag`/`X-Linked-Size`, `Accept-Ranges`, `nosniff`, no Xet headers, `Range` |
| `test_git.py` | M1 | `git clone` (with/without `.git`, branch, tag, dataset) + `git lfs pull`, byte-identical |
| `test_ml.py` | M1 (opt) | `AutoConfig`, `AutoTokenizer`, `datasets.load_dataset`; marker `ml`, needs the extra |
| `test_write.py` | M3 | `create_repo`, `upload_folder` (small + 12 MiB LFS), stale `parent_commit` → 412, branch/tag, `delete_file`, private repo invisibility, read-scope token cannot write |

Markers: `m3` is deselected by default (`addopts = -m "not m3"`); enable with
`-m m3`. `ml` tests are skipped unless installed:
`uv run --project tests/compat --extra ml pytest tests/compat`.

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
(LFS oid), `size`, `lfs` flag. Tests assert against that, not against literals.

```sh
nix develop -c python3 tests/compat/build_fixtures.py /tmp/melt-fixtures
```

## Client isolation

`conftest.py` sets, **before** `huggingface_hub` is imported: `HF_HOME` (fresh
temp dir), `HF_HUB_DISABLE_TELEMETRY=1`, `HF_HUB_DISABLE_IMPLICIT_TOKEN=1`;
it unsets `HF_TOKEN`, `HUGGING_FACE_HUB_TOKEN`, `HF_ENDPOINT`. Every client call
passes `endpoint=` explicitly; the session fixture also patches
`huggingface_hub.constants.ENDPOINT` and sets `HF_ENDPOINT` for the
`transformers`/`datasets` paths that cannot take an endpoint argument.

`HF_HUB_DISABLE_XET` is deliberately **not** set: the server must work with an
Xet-capable client that is willing to negotiate it. Both pinned client lines
currently hard-depend on `hf-xet`, so the suite always runs with it installed.
To additionally exercise the no-Xet fallback (client without `hf_xet`):

```sh
uv sync --project tests/compat
uv pip uninstall --python tests/compat/.venv hf-xet
uv run --no-sync --project tests/compat pytest tests/compat
```

## Assumptions / notes for server authors

* `GET /healthz` returns 200 once the HTTP listener is up (the fixture imports
  repos *after* readiness, while the server runs).
* `melt import` exits 0 and is idempotent enough for a fresh data dir; it must
  ingest LFS objects from `.git/lfs/objects` and rewrite pointer files.
* `resolve` serves LFS bytes directly (200) instead of a 302; `huggingface_hub`
  accepts either. `ETag` for LFS is the sha256, for regular files the git blob
  sha1, both possibly quoted (`X-Linked-Etag` may be quoted too).
* Revision resolution order: full sha → branch → tag, with URL-encoded `/`
  in branch names (`dev%2Ffeature`).
* Dataset resolve URLs are `/datasets/...`; legacy single-segment ids
  (`tinygpt`) must not be parsed as a namespace.
* `siblings` for LFS entries in `?blobs=true` responses must expose the real
  content `sha256` and `size` (tests assert both).
* Mixed csv/jsonl `data/` dirs cannot be auto-inferred by `datasets`; that one
  client limitation skips instead of failing (`test_load_dataset_repo_auto_inference`).
* No `X-Xet-Hash` / xet-auth `Link` headers: tests fail if any `*xet*` header is
  advertised.
* `--melt-keep-artifacts` keeps the temp data dir + server log (path printed in
  the `HF_HOME` header line) for post-mortems; `MELT_READY_TIMEOUT` (default 120 s)
  tunes server startup.
