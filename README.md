# 🫠 meltingface

A self-hosted Hugging Face Hub–compatible server for models and datasets. Think Gitea for model weights: keep repositories, revision history, and large files on your own hardware, and use the clients you already have.

![Meltingface library with real model repositories](docs/screenshots/library.png)

## Screenshots

<details>
<summary>Browse a model card and its files</summary>

![Model card rendered from the repository README, with metadata and download commands](docs/screenshots/model.png)

![Repository file browser showing model weights, file sizes and Git LFS tracking](docs/screenshots/files.png)

</details>

<details>
<summary>Find a model on Hugging Face and mirror selected weights</summary>

Search locally or include a configured upstream. Here, `BAAI/bge-small-en-v1.5` is already available locally alongside matches from Hugging Face.

![Local and remote search results for BAAI embedding models](docs/screenshots/discovery.png)

The mirror preview pins the Git revision and shows which files will transfer. This sync selected `model.safetensors` and skipped the ONNX export.

![Mirror planner showing the pinned revision, disk requirements and selected files](docs/screenshots/planner.png)

The completed job published revision `5c38ec7` after downloading 127.3 MiB of weights.

![Completed BAAI mirror job with its published commit and transfer progress](docs/screenshots/progress.png)

</details>

## Quick start

With Nix flakes enabled, build the server and run it locally:

```sh
nix build .#melt
./result/bin/melt serve --data-dir ./data \
  --listen 127.0.0.1:8080 --public-url http://127.0.0.1:8080
```

In another terminal, import a local Git repository with its LFS objects, or queue a mirror of a public upstream:

```sh
./result/bin/melt import --data-dir ./data --type model \
  --as acme/my-model /path/to/local-git-repo

# Or mirror an upstream repository; the running server processes the job.
./result/bin/melt mirror add --data-dir ./data \
  --as acme/my-model hf-internal-testing/tiny-random-bert
```

Open `http://127.0.0.1:8080` to browse the repo. Set `HF_ENDPOINT` before starting Python or the HF CLI:

```sh
export HF_ENDPOINT=http://127.0.0.1:8080
hf download acme/my-model
```

For a private repo, set `HF_TOKEN` to a Meltingface token. Keep any upstream Hugging Face token separate. Set up your first admin and TLS using the [deployment guide](docs/deploy.md).

## Client compatibility

Meltingface replaces the Hub **server**, not the Python packages. A repository and revision must already be hosted or mirrored locally. A request for a missing repo does not automatically fetch it from Hugging Face.

| Client | Verified scope |
| --- | --- |
| `huggingface_hub` / `hf` | The release binary passed the 0.x, 1.x, and 2.x client matrix. Tested workflows include model and dataset downloads, pinned snapshots, metadata, Git/LFS interoperability, and writes via LFS and native Xet. |
| `hfutils` | Not tested end to end. Do not assume its filesystem, archive, and CLI workflows are drop-in compatible. |
| Transformers | `AutoConfig.from_pretrained()` and `AutoTokenizer.from_pretrained()` have passed smoke tests. Full model-weight loading and inference have not been verified. |
| Diffusers | Direct pipeline loading from a Meltingface repo ID is unverified. For a complete compatible pipeline repo, try `snapshot_download()` and pass the downloaded directory to `DiffusionPipeline.from_pretrained()`. |

See the [API compatibility notes](docs/api-compat.md) and [client test matrix](tests/compat/README.md) for details. Spaces and hosted inference are out of scope.

## What’s included

- **Repositories:** real Git history, smart-HTTP clone and push, Git LFS, model cards, and a web file browser. Pushes cannot publish refs that introduce missing or unauthorized LFS objects.
- **Mirrors:** scheduled sync, upstream discovery, a visual file selector, and pinned upstream commit IDs. Filters and tip-only LFS mirroring can leave some files or historical LFS payloads unavailable.
- **Access:** private repositories, users, organizations, and scoped tokens. Optional [read-only MCP](docs/mcp.md) for local search, repository inspection, and mirror status.
- **Storage:** SQLite and local blob storage by default, optional [S3-compatible LFS storage](docs/storage.md), [namespace quotas](docs/storage-quotas.md), offline integrity checks and recovery for local storage. GC reports candidates without deleting them.
- **Large files:** native Xet uploads and opt-in [native Xet downloads](docs/xet-ingest.md) for verified ingests. Ordinary HTTP remains the default download path. Transfers above 50 GB have not been verified.

## Development

```sh
nix develop -c cargo test --workspace --locked
nix develop -c cargo build --locked -p melt
MELT_BIN="$PWD/target/debug/melt" nix develop -c bash tests/compat/run.sh
```

See [deployment](docs/deploy.md) for the NixOS module, [storage operations](docs/storage.md) for recovery and S3, and the [project plan](.opencode/plan.md) for design history.
