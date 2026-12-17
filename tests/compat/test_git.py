"""M1: git smart-HTTP clone + Git LFS batch download (real git, real git-lfs)."""

from __future__ import annotations

import hashlib
import os
import shutil
import subprocess
from pathlib import Path

import pytest


MODEL = "acme/tiny-model"
DATASET = "acme/tiny-data"

pytestmark = pytest.mark.skipif(
    shutil.which("git") is None or shutil.which("git-lfs") is None,
    reason="git and git-lfs are required (run inside `nix develop`)",
)


def git_env() -> dict[str, str]:
    env = dict(os.environ)
    env.update(
        {
            "GIT_TERMINAL_PROMPT": "0",
            "GIT_ASKPASS": "true",
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_CONFIG_GLOBAL": os.devnull,  # no credential helpers / user config
            "GIT_LFS_SKIP_SMUDGE": "",  # never inherit from the outer shell
            # Equivalent of `git lfs install`, injected per process so the
            # test does not depend on (or touch) any user/system git config.
            "GIT_CONFIG_COUNT": "4",
            "GIT_CONFIG_KEY_0": "filter.lfs.clean",
            "GIT_CONFIG_VALUE_0": "git-lfs clean -- %f",
            "GIT_CONFIG_KEY_1": "filter.lfs.smudge",
            "GIT_CONFIG_VALUE_1": "git-lfs smudge -- %f",
            "GIT_CONFIG_KEY_2": "filter.lfs.process",
            "GIT_CONFIG_VALUE_2": "git-lfs filter-process",
            "GIT_CONFIG_KEY_3": "filter.lfs.required",
            "GIT_CONFIG_VALUE_3": "true",
        }
    )
    return env


def git(cwd: Path, *args: str, env: dict[str, str] | None = None, check: bool = True):
    proc = subprocess.run(
        ["git", *args],
        cwd=str(cwd),
        capture_output=True,
        text=True,
        env=env or git_env(),
    )
    if check and proc.returncode != 0:
        raise AssertionError(
            "git {} failed (rc={})\nstdout: {}\nstderr: {}".format(
                " ".join(args), proc.returncode, proc.stdout[-2000:], proc.stderr[-4000:]
            )
        )
    return proc


def head_sha(repo: Path) -> str:
    return git(repo, "rev-parse", "HEAD").stdout.strip()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def assert_worktree_matches(melt, repo: Path, revision: str | None = None) -> None:
    repo_id = MODEL
    expected = melt.files(repo_id, revision)
    for name, meta in expected.items():
        path = repo / name
        assert path.is_file() or path.is_symlink(), "missing {}".format(name)
        assert path.stat().st_size == meta["size"], "{} size".format(name)
        assert sha256_file(path) == meta["sha256"], "{} sha256".format(name)


def clone(melt, tmp_path: Path, url: str, *extra: str, env=None) -> Path:
    dest = tmp_path / "clone"
    git(
        tmp_path,
        "clone",
        *extra,
        url,
        str(dest),
        env=env,
    )
    return dest


def test_clone_without_git_suffix(melt, tmp_path):
    url = "{}/{}".format(melt.endpoint, MODEL)
    repo = clone(melt, tmp_path, url)
    assert head_sha(repo) == melt.revision(MODEL, "main")
    assert_worktree_matches(melt, repo)
    assert (repo / ".gitattributes").is_file()


def test_clone_with_git_suffix(melt, tmp_path):
    url = "{}/{}.git".format(melt.endpoint, MODEL)
    repo = clone(melt, tmp_path, url)
    assert head_sha(repo) == melt.revision(MODEL, "main")
    assert_worktree_matches(melt, repo)


def test_clone_branch_with_slash(melt, tmp_path):
    url = "{}/{}".format(melt.endpoint, MODEL)
    repo = clone(melt, tmp_path, url, "--branch", "dev/feature")
    assert head_sha(repo) == melt.revision(MODEL, "dev/feature")
    assert_worktree_matches(melt, repo, "dev/feature")
    assert (repo / "feature_notes.md").is_file()


def test_clone_tag(melt, tmp_path):
    url = "{}/{}.git".format(melt.endpoint, MODEL)
    repo = clone(melt, tmp_path, url, "--branch", "v1")
    assert head_sha(repo) == melt.revision(MODEL, "v1")
    assert_worktree_matches(melt, repo, "v1")


def test_clone_then_git_lfs_pull(melt, tmp_path):
    """Clone with smudge disabled, then fetch LFS objects through the batch API."""
    url = "{}/{}".format(melt.endpoint, MODEL)
    env = git_env()
    env["GIT_LFS_SKIP_SMUDGE"] = "1"
    repo = clone(melt, tmp_path, url, env=env)

    meta = melt.file(MODEL, "model.safetensors")
    weights = repo / "model.safetensors"
    assert weights.is_file()
    assert weights.read_bytes().startswith(b"version https://git-lfs.github.com/spec/v1")

    pull_env = {k: v for k, v in env.items() if k != "GIT_LFS_SKIP_SMUDGE"}
    git(repo, "lfs", "pull", env=pull_env)
    assert weights.stat().st_size == meta["size"]
    assert sha256_file(weights) == meta["sha256"]


def test_clone_dataset(melt, tmp_path):
    url = "{}/datasets/{}".format(melt.endpoint, DATASET)
    repo = clone(melt, tmp_path, url)
    assert head_sha(repo) == melt.revision(DATASET, "main")
    for name, meta in melt.files(DATASET).items():
        path = repo / name
        assert path.stat().st_size == meta["size"], name
        assert sha256_file(path) == meta["sha256"], name
