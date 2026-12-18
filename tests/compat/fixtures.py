"""Build deterministic git fixture repositories for the meltingface compat suite.

This module is deliberately free of any Hugging Face client imports so it can be
run standalone (see ``build_fixtures.py``) with the devshell's ``python3``, and so
``conftest`` can build fixtures before any hub client is imported.

Every repository is created with real ``git`` + ``git lfs`` (both come from the
flake devshell).  LFS objects are produced by the git-lfs clean filter and land in
``.git/lfs/objects/<aa>/<bb>/<oid>`` -- exactly what ``melt import`` must read.

Returned metadata is JSON-serializable and carries, per revision:

  * the commit sha
  * every file with its git blob sha1 (regular-file ETag), sha256 (LFS oid), size
    and whether it is an LFS pointer
"""

from __future__ import annotations

import hashlib
import json
import os
import random
import subprocess
from pathlib import Path
from typing import Any

#: Fixed author/committer date => stable commit shas across runs.
FIXED_GIT_DATE = "2026-01-01T00:00:00+0000"
GIT_AUTHOR = ("Melt Fixtures", "fixtures@melt.test")

LFS_POINTER_PREFIX = b"version https://git-lfs.github.com/spec/v1"

GITATTRIBUTES_MODEL = """\
*.safetensors filter=lfs diff=lfs merge=lfs -text
*.bin filter=lfs diff=lfs merge=lfs -text
*.gguf filter=lfs diff=lfs merge=lfs -text
"""

GITATTRIBUTES_DATASET = """\
*.bin filter=lfs diff=lfs merge=lfs -text
*.parquet filter=lfs diff=lfs merge=lfs -text
"""

MODEL_SERVER_SIZE = 3 * 1024 * 1024
DATASET_BLOB_SIZE = 2 * 1024 * 1024
LEGACY_BIN_SIZE = 1 * 1024 * 1024


class FixtureBuildError(RuntimeError):
    """Raised when git/git-lfs cannot build the fixtures (e.g. not in devshell)."""


# --------------------------------------------------------------------------- #
# subprocess helpers
# --------------------------------------------------------------------------- #


def _clean_env() -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    env.update(
        {
            "GIT_AUTHOR_NAME": GIT_AUTHOR[0],
            "GIT_AUTHOR_EMAIL": GIT_AUTHOR[1],
            "GIT_COMMITTER_NAME": GIT_AUTHOR[0],
            "GIT_COMMITTER_EMAIL": GIT_AUTHOR[1],
            "GIT_AUTHOR_DATE": FIXED_GIT_DATE,
            "GIT_COMMITTER_DATE": FIXED_GIT_DATE,
            "GIT_TERMINAL_PROMPT": "0",
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_CONFIG_GLOBAL": os.devnull,
            "TZ": "UTC",
        }
    )
    return env


def _run(args: list[Any], cwd: Path, *, binary: bool = False) -> bytes | str:
    proc = subprocess.run(
        [str(a) for a in args],
        cwd=str(cwd),
        env=_clean_env(),
        capture_output=True,
        check=False,
    )
    if proc.returncode != 0:
        raise FixtureBuildError(
            "command failed: {}\n  cwd: {}\n  rc: {}\n  stderr: {}".format(
                " ".join(str(a) for a in args),
                cwd,
                proc.returncode,
                proc.stderr.decode("utf-8", "replace")[-4000:],
            )
        )
    return proc.stdout if binary else proc.stdout.decode("utf-8", "replace")


def _git(repo: Path, *args: Any, binary: bool = False) -> bytes | str:
    return _run(["git", *args], repo, binary=binary)


def require_tools() -> None:
    """Fail with an actionable message when git-lfs is unavailable."""
    try:
        subprocess.run(
            ["git", "lfs", "version"], capture_output=True, check=True, env=_clean_env()
        )
    except (OSError, subprocess.CalledProcessError) as exc:  # pragma: no cover
        raise FixtureBuildError(
            "git-lfs is required to build compat fixtures; run the suite from the "
            "flake devshell: `nix develop -c uv run --project tests/compat pytest "
            "tests/compat` ({})".format(exc)
        ) from exc


def _rand_bytes(size: int, seed: str) -> bytes:
    rng = random.Random(seed)
    return rng.randbytes(size)


# --------------------------------------------------------------------------- #
# repository helpers
# --------------------------------------------------------------------------- #


def _init_repo(repo: Path, gitattributes: str) -> None:
    repo.mkdir(parents=True, exist_ok=True)
    _git(repo, "init", "-q", "-b", "main")
    _git(repo, "config", "user.name", GIT_AUTHOR[0])
    _git(repo, "config", "user.email", GIT_AUTHOR[1])
    _git(repo, "config", "commit.gpgsign", "false")
    _git(repo, "config", "tag.gpgsign", "false")
    _git(repo, "lfs", "install", "--local")
    _write(repo / ".gitattributes", gitattributes)


def _write(path: Path, text: str | bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if isinstance(text, bytes):
        path.write_bytes(text)
    else:
        path.write_text(text, encoding="utf-8", newline="\n")


def _commit(repo: Path, message: str) -> str:
    _git(repo, "add", "-A")
    _git(repo, "commit", "-q", "-m", message)
    return str(_git(repo, "rev-parse", "HEAD")).strip()


def _assert_lfs_objects(repo: Path, expected_oids: list[str]) -> None:
    for oid in expected_oids:
        obj = repo / ".git" / "lfs" / "objects" / oid[0:2] / oid[2:4] / oid
        if not obj.is_file():
            raise FixtureBuildError(
                "git-lfs did not store object {} in {}".format(oid, obj)
            )


def _file_meta(content: bytes, blob_sha1: str) -> dict[str, Any]:
    if content.startswith(LFS_POINTER_PREFIX):
        fields: dict[str, str] = {}
        for line in content.decode("utf-8", "replace").splitlines():
            key, _, value = line.partition(" ")
            fields[key] = value
        oid = fields.get("oid", "")
        if not oid.startswith("sha256:"):
            raise FixtureBuildError("unparseable LFS pointer: {!r}".format(content))
        return {
            "lfs": True,
            "sha256": oid[len("sha256:") :],
            "size": int(fields["size"]),
            "blob_sha1": blob_sha1,
        }
    return {
        "lfs": False,
        "sha256": hashlib.sha256(content).hexdigest(),
        "size": len(content),
        "blob_sha1": blob_sha1,
    }


def _revision_files(repo: Path, rev: str) -> dict[str, dict[str, Any]]:
    """Map path -> {sha256, size, lfs, blob_sha1} for every blob reachable at rev."""
    raw = _git(repo, "ls-tree", "-r", "-z", "--full-tree", rev, binary=True)
    assert isinstance(raw, bytes)
    files: dict[str, dict[str, Any]] = {}
    for entry in raw.split(b"\0"):
        if not entry:
            continue
        meta, _, path_b = entry.partition(b"\t")
        mode, otype, sha = meta.decode().split()
        path = path_b.decode()
        if otype != "blob":
            continue
        content = _git(repo, "cat-file", "blob", sha, binary=True)
        assert isinstance(content, bytes)
        files[path] = _file_meta(content, sha)
    return dict(sorted(files.items()))


def _refs(repo: Path) -> dict[str, dict[str, str]]:
    def listing(prefix: str) -> dict[str, str]:
        out = str(
            _git(
                repo,
                "for-each-ref",
                "--format=%(refname:short) %(objectname)",
                prefix,
            )
        )
        refs = {}
        for line in out.splitlines():
            name, _, sha = line.partition(" ")
            if name and sha:
                refs[name] = sha
        return refs

    return {"branches": listing("refs/heads"), "tags": listing("refs/tags")}


def _repo_metadata(
    repo: Path,
    *,
    repo_id: str,
    repo_type: str,
    revisions: dict[str, str],
    commits: dict[str, list[str]],
    default_branch: str = "main",
) -> dict[str, Any]:
    return {
        "id": repo_id,
        "repo_type": repo_type,
        "path": str(repo),
        "default_branch": default_branch,
        "revisions": revisions,
        "commits": commits,
        "refs": _refs(repo),
        "files": {name: _revision_files(repo, rev) for name, rev in revisions.items()},
    }


# --------------------------------------------------------------------------- #
# model fixture: acme/tiny-model
# --------------------------------------------------------------------------- #

_TINY_BERT_CONFIG: dict[str, Any] = {
    "architectures": ["BertForSequenceClassification"],
    "attention_probs_dropout_prob": 0.1,
    "hidden_act": "gelu",
    "hidden_dropout_prob": 0.1,
    "hidden_size": 32,
    "initializer_range": 0.02,
    "intermediate_size": 37,
    "layer_norm_eps": 1e-12,
    "max_position_embeddings": 64,
    "model_type": "bert",
    "num_attention_heads": 2,
    "num_hidden_layers": 2,
    "pad_token_id": 0,
    "torch_dtype": "float32",
    "transformers_version": "4.40.0",
    "type_vocab_size": 2,
    "vocab_size": 128,
}

_SPECIAL_TOKENS = ["[PAD]", "[UNK]", "[CLS]", "[SEP]", "[MASK]"]


def _vocab() -> str:
    tokens = list(_SPECIAL_TOKENS) + ["tok{}".format(i) for i in range(123)]
    assert len(tokens) == 128
    return "\n".join(tokens) + "\n"


def build_model_repo(repo: Path, repo_id: str = "acme/tiny-model") -> dict[str, Any]:
    """Model repo: two commits on main, tag v1, branch dev/feature, 3 MiB LFS file."""
    _init_repo(repo, GITATTRIBUTES_MODEL)

    _write(
        repo / "README.md",
        """---
license: mit
tags:
  - test
  - meltingface
pipeline_tag: text-classification
library_name: transformers
---

# Tiny Model

Fixture model card for the meltingface compatibility suite.
""",
    )
    _write(repo / "config.json", json.dumps(_TINY_BERT_CONFIG, indent=2) + "\n")
    _write(repo / "vocab.txt", _vocab())
    _write(
        repo / "tokenizer_config.json",
        json.dumps(
            {
                "tokenizer_class": "BertTokenizer",
                "do_lower_case": True,
                "model_max_length": 64,
                "unk_token": "[UNK]",
                "pad_token": "[PAD]",
                "cls_token": "[CLS]",
                "sep_token": "[SEP]",
                "mask_token": "[MASK]",
            },
            indent=2,
        )
        + "\n",
    )
    _write(
        repo / "special_tokens_map.json",
        json.dumps(
            {
                "unk_token": "[UNK]",
                "pad_token": "[PAD]",
                "cls_token": "[CLS]",
                "sep_token": "[SEP]",
                "mask_token": "[MASK]",
            },
            indent=2,
        )
        + "\n",
    )
    weights = _rand_bytes(MODEL_SERVER_SIZE, "model.safetensors")
    _write(repo / "model.safetensors", weights)
    _write(repo / "nested" / "dir" / "file.txt", "nested fixture file\n")

    first = _commit(repo, "Initial commit")
    _git(repo, "tag", "v1")

    # Second commit: config.json changes, so tag/sha revisions differ in content.
    config_v2 = dict(_TINY_BERT_CONFIG)
    config_v2["id2label"] = {"0": "NEGATIVE", "1": "POSITIVE"}
    _write(repo / "config.json", json.dumps(config_v2, indent=2) + "\n")
    second = _commit(repo, "Add id2label mapping")

    _git(repo, "checkout", "-q", "-b", "dev/feature")
    _write(repo / "feature_notes.md", "feature branch fixture\n")
    third = _commit(repo, "Feature branch note")
    _git(repo, "checkout", "-q", "main")

    _assert_lfs_objects(
        repo, [hashlib.sha256(weights).hexdigest()]
    )

    return _repo_metadata(
        repo,
        repo_id=repo_id,
        repo_type="model",
        revisions={"main": second, "v1": first, "dev/feature": third},
        commits={"main": [second, first], "dev/feature": [third, second, first]},
    )


# --------------------------------------------------------------------------- #
# legacy single-segment model fixture: tinygpt
# --------------------------------------------------------------------------- #


def build_legacy_model_repo(repo: Path, repo_id: str = "tinygpt") -> dict[str, Any]:
    _init_repo(repo, GITATTRIBUTES_MODEL)
    _write(
        repo / "README.md",
        """---
license: apache-2.0
tags:
  - test
  - meltingface
library_name: transformers
---

# tinygpt

Legacy single-segment repo id fixture (no namespace).
""",
    )
    _write(
        repo / "config.json",
        json.dumps(
            {
                "architectures": ["GPT2LMHeadModel"],
                "model_type": "gpt2",
                "n_embd": 32,
                "n_head": 2,
                "n_layer": 2,
                "n_positions": 64,
                "vocab_size": 128,
            },
            indent=2,
        )
        + "\n",
    )
    blob = _rand_bytes(LEGACY_BIN_SIZE, "tinygpt/model.bin")
    _write(repo / "model.bin", blob)
    _write(repo / "notes.txt", "legacy single-segment fixture\n")
    sha = _commit(repo, "Initial commit")

    _assert_lfs_objects(repo, [hashlib.sha256(blob).hexdigest()])
    return _repo_metadata(
        repo,
        repo_id=repo_id,
        repo_type="model",
        revisions={"main": sha},
        commits={"main": [sha]},
    )


# --------------------------------------------------------------------------- #
# dataset fixture: acme/tiny-data
# --------------------------------------------------------------------------- #

_TRAIN_ROWS = [(i % 2, "fixture text number {}".format(i)) for i in range(30)]
_TEST_ROWS = [{"text": "test text {}".format(i), "label": i % 2} for i in range(10)]


def build_dataset_repo(repo: Path, repo_id: str = "acme/tiny-data") -> dict[str, Any]:
    _init_repo(repo, GITATTRIBUTES_DATASET)
    _write(
        repo / "README.md",
        """---
license: mit
task_categories:
  - tabular-classification
tags:
  - test
  - meltingface
---

# Tiny Data

Fixture dataset card for the meltingface compatibility suite.
""",
    )
    csv_lines = ["label,text"] + [
        '{label},"{text}"'.format(label=label, text=text) for label, text in _TRAIN_ROWS
    ]
    _write(repo / "data" / "train.csv", "\n".join(csv_lines) + "\n")
    jsonl = "\n".join(json.dumps(row) for row in _TEST_ROWS) + "\n"
    _write(repo / "data" / "test.jsonl", jsonl)
    blob = _rand_bytes(DATASET_BLOB_SIZE, "acme/tiny-data/data/blob.bin")
    _write(repo / "data" / "blob.bin", blob)
    sha = _commit(repo, "Initial commit")

    _assert_lfs_objects(repo, [hashlib.sha256(blob).hexdigest()])
    return _repo_metadata(
        repo,
        repo_id=repo_id,
        repo_type="dataset",
        revisions={"main": sha},
        commits={"main": [sha]},
    )


# --------------------------------------------------------------------------- #
# entry point
# --------------------------------------------------------------------------- #

REPO_BUILDERS = (
    ("acme/tiny-model", "model"),
    ("tinygpt", "model"),
    ("acme/tiny-data", "dataset"),
)


def build_all_fixtures(outdir: Path | str) -> dict[str, Any]:
    """Build all fixture repos under ``outdir/<repo-slug>`` and return metadata.

    Layout:
        outdir/acme--tiny-model/        working repo (has .git + .git/lfs/objects)
        outdir/tinygpt/
        outdir/acme--tiny-data/
        outdir/fixtures.json            metadata (same dict as the return value)
    """
    outdir = Path(outdir)
    outdir.mkdir(parents=True, exist_ok=True)
    require_tools()

    repos: dict[str, dict[str, Any]] = {}
    for repo_id, repo_type in REPO_BUILDERS:
        dest = outdir / repo_id.replace("/", "--")
        if dest.exists():
            raise FixtureBuildError("fixture dir already exists: {}".format(dest))
        if repo_type == "dataset":
            meta = build_dataset_repo(dest, repo_id)
        elif repo_id == "tinygpt":
            meta = build_legacy_model_repo(dest, repo_id)
        else:
            meta = build_model_repo(dest, repo_id)
        repos[repo_id] = meta

    metadata = {
        "fixture_version": 1,
        "outdir": str(outdir),
        "repos": repos,
    }
    (outdir / "fixtures.json").write_text(
        json.dumps(metadata, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    return metadata
