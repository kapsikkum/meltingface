# Client compatibility

Meltingface replaces the Hugging Face Hub **server**, not the Python packages
or command-line clients. Set `HF_ENDPOINT` to the instance and use the clients
you already have. A repository and revision must already be hosted or mirrored
locally; missing repositories are not fetched from Hugging Face automatically.

This page describes what the release binary has been tested against. It is not
a promise of compatibility with untested clients, future client releases, or
endpoints outside the verified workflows below.

## Verified client matrix

The mandatory compatibility gate passed against `huggingface_hub` 0.x (`<1`),
1.x (`>=1,<2`), and 2.x (`>=2,<3`), together with real `git` and `git-lfs`:

| Client line | Verified downloads | Verified writes |
| --- | --- | --- |
| `huggingface_hub` 0.x | LFS and plain HTTP | LFS |
| `huggingface_hub` 1.x | LFS and plain HTTP | LFS |
| `huggingface_hub` 2.x | LFS and plain HTTP | Native Xet, plus LFS with `HF_HUB_DISABLE_XET=1` |

The 2.x native Xet leg requires `hf_xet`; 2.x has no automatic LFS fallback
without `HF_HUB_DISABLE_XET=1`. Native Xet download tests use
`huggingface_hub` 2.8.0 with `hf_xet` 1.8.2; see the
[Xet operator reference](xet-ingest.md).

## Tested workflows

The gate exercises these user-facing workflows through unmodified clients and
raw HTTP requests:

- **Downloads and snapshots:** `hf_hub_download` for the default branch, tags,
  full commit SHAs, and branch names containing `/`; regular files and LFS
  files; model and dataset repositories, including legacy single-segment IDs;
  `snapshot_download` with allow/ignore patterns; cache hits; `.incomplete`
  resume; and HTTP `Range` 206 responses.
- **Repository metadata:** `model_info` and `dataset_info` (`sha`, siblings,
  `cardData`, tags, `files_metadata`); `list_repo_files` and `list_repo_tree`
  (recursive, non-recursive, and path-scoped); `get_paths_info`;
  `file_exists`; `repo_exists`; `list_repo_refs`; `list_repo_commits`; and
  `list_models`.
- **Error mapping:** `RepositoryNotFoundError`, `RevisionNotFoundError`, and
  `EntryNotFoundError`, including raw `X-Error-Code` responses. Resolve
  responses expose `X-Repo-Commit`, `ETag`, `Accept-Ranges`, `nosniff`, and
  LFS size/ETag headers; default HTTP responses do not advertise Xet headers.
- **Git and Git LFS:** `git clone` with and without `.git`, branch, tag, and
  dataset repositories, plus `git lfs pull`, with byte-identical content.
- **Writes:** `create_repo`, `upload_folder` (small files and a 12 MiB LFS
  file), `create_commit`, stale `parent_commit` rejection (`409`), branch and
  tag creation, `delete_file`, private-repository invisibility, read-scope
  write rejection, and native Xet versus LFS transport. Authenticated
  `git push` with small and LFS files is indexed and then served by
  `snapshot_download`.
- **2.x transport selection:** native Xet uploads use repository-scoped CAS
  URLs and reject cross-repository token/shard replay; `HF_HUB_DISABLE_XET=1`
  selects the LFS upload path and is required when the server disables Xet
  upload ingest.

The optional ML smoke tests check `AutoConfig.from_pretrained()`,
`AutoTokenizer.from_pretrained()`, and `datasets.load_dataset()` with explicit
data files on `huggingface_hub` 2.x. They are not part of the mandatory gate.

## Other clients and limitations

- **`hfutils`:** not tested end to end. Do not assume its filesystem, archive,
  or CLI workflows are drop-in compatible.
- **Transformers:** `AutoConfig` and `AutoTokenizer` smoke tests passed. Full
  model-weight loading and inference have not been verified.
- **Diffusers:** direct pipeline loading from a Meltingface repository ID is
  unverified. Downloading a compatible pipeline with `snapshot_download()` and
  passing the local directory to `DiffusionPipeline.from_pretrained()` is the
  supported path to try; it has not been verified as a drop-in workflow.
- **Out of scope:** Spaces, hosted inference, and the Hub bucket API.
- **Transfer size:** native Xet downloads are opt-in on the server. Plain HTTP
  remains the default download path, and `huggingface_hub` refuses plain HTTP
  downloads above 50 GB; larger downloads require native Xet, and native Xet
  transfers above 50 GB have not been verified. Legacy LFS uploads are capped
  at 64 GiB per object by the server; native Xet file reconstruction is capped
  at 256 GiB (see the [Xet operator reference](xet-ingest.md)).

## Connection notes

Set `HF_ENDPOINT` to the external URL of the instance. Private repositories use
a `melt_`-prefixed token as `HF_TOKEN`; read scope is enough for downloads and
`write` scope is required for uploads and pushes. Git remotes use the same
base URL (`git clone https://hf.example.com/org/repo`).

For 2.x uploads, native Xet is selected by the client whenever `hf_xet` is
installed. If the server has Xet uploads disabled, or you need the legacy LFS
path, set `HF_HUB_DISABLE_XET=1` on the client. Native Xet downloads are only
used when the server opts in and verifies the file; otherwise downloads stay
on plain HTTP/LFS automatically. If a client has already selected native Xet
and a fetch fails, it does not automatically retry over HTTP; disable Xet on
the client to use HTTP.

On plain `http://` endpoints the client's 401-to-`RepositoryNotFoundError`
remap does not run, so Meltingface returns the functional `X-Error-Code`
headers (`RepoNotFound`, `RevisionNotFound`, `EntryNotFound`, `GatedRepo`) that
the clients use to classify missing or inaccessible repositories and files.

See the [client compatibility test matrix](../tests/compat/README.md) for the
gate harness and test inventory, and the [Xet operator reference](xet-ingest.md)
for upload/download configuration and storage details.
