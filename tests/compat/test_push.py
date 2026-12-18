"""M3: authenticated `git push` is indexed and then served by `snapshot_download`.

This is the regression that ties the two write surfaces together: a real
smart-HTTP push (with git-lfs uploading a large object through the LFS batch
API) must update repo metadata, and the *unmodified* hub client must be able to
snapshot the pushed commit afterwards.  It catches both "push accepted but not
indexed" and "LFS pointer indexed but blob not downloadable" bugs.
"""

from __future__ import annotations

import base64
import hashlib
from pathlib import Path

import pytest

import harness

pytestmark = pytest.mark.m3

REPO_ID = "compatadmin/push-model"
LFS_SIZE = 12 * 1024 * 1024
LFS_POINTER_PREFIX = b"version https://git-lfs.github.com/spec/v1"


def payload() -> bytes:
    """12 MiB of deterministic bytes, above the 10 MiB LFS threshold."""
    pattern = bytes(range(256))
    body = pattern * (LFS_SIZE // len(pattern))
    return b"push:" + body[len(b"push:") :]


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def test_authenticated_push_then_snapshot_download(
    melt, write_api, admin_token, cache_dir, tmp_path
):
    write_api.create_repo(REPO_ID, repo_type="model", private=True)

    work = tmp_path / "push-src"
    work.mkdir()
    env = harness.git_env()
    harness.git(work, "init", "-q", "-b", "main", env=env)
    harness.git(work, "config", "user.name", "Melt Fixtures", env=env)
    harness.git(work, "config", "user.email", "fixtures@melt.test", env=env)
    # Installs the filter config and the pre-push hook locally; the harness env
    # additionally ignores the runner's global/system git configuration.
    harness.git(work, "lfs", "install", "--local", env=env)

    readme = "---\ntags:\n  - pushed-by-git\n---\n# pushed fixture\n"
    config = b'{"model_type": "bert", "vocab_size": 8}\n'
    big = payload()

    (work / ".gitattributes").write_text(
        "*.bin filter=lfs diff=lfs merge=lfs -text\n", encoding="utf-8"
    )
    (work / "README.md").write_text(readme, encoding="utf-8")
    (work / "config.json").write_bytes(config)
    (work / "big.bin").write_bytes(big)

    harness.git(work, "add", "-A", env=env)
    harness.git(work, "commit", "-q", "-m", "push fixture", env=env)
    head = harness.git(work, "rev-parse", "HEAD", env=env).stdout.strip()

    # The 12 MiB file must have gone through the git-lfs clean filter; a commit
    # that inlined it would not exercise the push -> LFS indexing path at all.
    stored = harness.git(work, "cat-file", "-p", "HEAD:big.bin", env=env).stdout
    assert stored.startswith(LFS_POINTER_PREFIX.decode())

    # Pass the Basic header through process-local Git config, not a URL,
    # command argument, or on-disk config. Both Git and its LFS hook use it.
    remote = melt.url(f"/{REPO_ID}.git")
    denied = harness.git(work, "push", "-q", remote, "HEAD:refs/heads/main", env=env, check=False)
    assert denied.returncode != 0, "anonymous push to private repo succeeded"
    basic = base64.b64encode(f"compatadmin:{admin_token}".encode()).decode("ascii")
    push_env = harness.git_env(((f"http.{remote}.extraHeader", f"Authorization: Basic {basic}"),))
    harness.git(
        work,
        "push",
        "-q",
        remote,
        "HEAD:refs/heads/main",
        env=push_env,
        timeout=300,
        redact=(admin_token, basic),
    )

    info = write_api.model_info(REPO_ID)
    assert info.sha == head, "post-push indexing did not move the repo tip"
    assert "pushed-by-git" in info.tags, "model card was not indexed after push"
    commits = list(write_api.list_repo_commits(REPO_ID))
    assert commits and commits[0].commit_id == head

    root = Path(harness.snapshot(melt, REPO_ID, cache_dir=cache_dir, token=admin_token))
    assert root.name == head
    assert (root / ".gitattributes").is_file()
    assert (root / "README.md").read_text(encoding="utf-8") == readme
    assert (root / "config.json").read_bytes() == config

    weights = (root / "big.bin").read_bytes()
    assert len(weights) == len(big), "snapshot served the LFS pointer, not content"
    assert not weights.startswith(LFS_POINTER_PREFIX)
    assert sha256_bytes(weights) == sha256_bytes(big)
    print(f"authenticated Git/LFS push and snapshot: commit {head}, {len(weights)} verified bytes")
