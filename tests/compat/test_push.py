"""M3: authenticated `git push` is indexed and then served by `snapshot_download`.

This is the regression that ties the two write surfaces together: a real
smart-HTTP push (with git-lfs uploading a large object through the LFS batch
API) must update repo metadata, and the *unmodified* hub client must be able to
snapshot the pushed commit afterwards.  It catches both "push accepted but not
indexed" and "LFS pointer indexed but blob not downloadable" bugs.
"""

from __future__ import annotations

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
    write_api.create_repo(REPO_ID, repo_type="model", exist_ok=True)

    work = tmp_path / "push-src"
    work.mkdir()
    env = harness.git_env()
    harness.git(work, "init", "-q", "-b", "main", env=env)
    # Installs the filter config and the pre-push hook locally; the harness env
    # additionally ignores the runner's global/system git configuration.
    harness.git(work, "lfs", "install", "--local", env=env)

    readme = "# pushed fixture\n"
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

    # git sends HTTP Basic <username>:<token>; the server treats the token in
    # the password field as the credential (the username is advisory).
    auth_endpoint = melt.endpoint.replace(
        "://", "://compatadmin:{}@".format(admin_token), 1
    )
    remote = "{}/{}".format(auth_endpoint, REPO_ID)
    harness.git(
        work,
        "push",
        "-q",
        remote,
        "HEAD:refs/heads/main",
        env=env,
        timeout=300,
    )

    info = write_api.model_info(REPO_ID)
    assert info.sha == head, "post-push indexing did not move the repo tip"
    commits = list(write_api.list_repo_commits(REPO_ID))
    assert commits and commits[0].commit_id == head

    root = Path(harness.snapshot(melt, REPO_ID, cache_dir=cache_dir))
    assert (root / ".gitattributes").is_file()
    assert (root / "README.md").read_text(encoding="utf-8") == readme
    assert (root / "config.json").read_bytes() == config

    weights = (root / "big.bin").read_bytes()
    assert len(weights) == len(big), "snapshot served the LFS pointer, not content"
    assert not weights.startswith(LFS_POINTER_PREFIX)
    assert sha256_bytes(weights) == sha256_bytes(big)
