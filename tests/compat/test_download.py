"""M1: resolve/download semantics through huggingface_hub (byte-identical)."""

from __future__ import annotations

import hashlib
import os
from pathlib import Path

import pytest
import requests

import harness

MODEL = "acme/tiny-model"
DATASET = "acme/tiny-data"
LEGACY = "tinygpt"

LFS_POINTER_PREFIX = b"version https://git-lfs.github.com/spec/v1"


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def assert_matches(path: str | Path, meta: dict, *, label: str = "") -> None:
    file_path = Path(path)
    assert file_path.is_file(), "{}: {} is not a file".format(label, file_path)
    assert file_path.stat().st_size == meta["size"], "{}: size mismatch".format(label)
    assert sha256_of(file_path) == meta["sha256"], "{}: sha256 mismatch".format(label)
    if meta["lfs"]:
        head = file_path.open("rb").read(len(LFS_POINTER_PREFIX))
        assert head != LFS_POINTER_PREFIX, "{}: got an LFS pointer, want content".format(
            label
        )


# --------------------------------------------------------------------------- #
# hf_hub_download by revision
# --------------------------------------------------------------------------- #


def test_download_main_regular_file(melt, cache_dir):
    meta = melt.file(MODEL, "config.json")
    path = harness.download(melt, MODEL, "config.json", cache_dir=cache_dir)
    assert_matches(path, meta, label="main/config.json")
    assert not meta["lfs"]


def test_download_main_lfs_file(melt, cache_dir):
    meta = melt.file(MODEL, "model.safetensors")
    assert meta["lfs"] and meta["size"] == 3 * 1024 * 1024
    path = harness.download(melt, MODEL, "model.safetensors", cache_dir=cache_dir)
    assert_matches(path, meta, label="main/model.safetensors")


def test_download_nested_file(melt, cache_dir):
    meta = melt.file(MODEL, "nested/dir/file.txt")
    path = harness.download(melt, MODEL, "nested/dir/file.txt", cache_dir=cache_dir)
    assert_matches(path, meta, label="main/nested/dir/file.txt")


def test_download_by_commit_sha(melt, cache_dir):
    sha = melt.revision(MODEL, "main")
    meta = melt.file(MODEL, "config.json")
    path = harness.download(melt, MODEL, "config.json", revision=sha, cache_dir=cache_dir)
    assert_matches(path, meta, label="sha/config.json")


def test_download_by_tag_differs_from_main(melt, cache_dir):
    tag_sha = melt.revision(MODEL, "v1")
    assert tag_sha != melt.revision(MODEL, "main")
    meta = melt.file(MODEL, "config.json", "v1")
    assert meta["sha256"] != melt.file(MODEL, "config.json", "main")["sha256"]
    path = harness.download(melt, MODEL, "config.json", revision="v1", cache_dir=cache_dir)
    assert_matches(path, meta, label="v1/config.json")
    # revision must be resolved to the tag's commit, not the default branch.
    body = Path(path).read_text()
    assert "id2label" not in body


def test_download_by_branch_with_slash(melt, cache_dir):
    assert "dev/feature" in melt.repo(MODEL)["refs"]["branches"]
    meta = melt.file(MODEL, "feature_notes.md", "dev/feature")
    path = harness.download(
        melt, MODEL, "feature_notes.md", revision="dev/feature", cache_dir=cache_dir
    )
    assert_matches(path, meta, label="dev/feature/feature_notes.md")


def test_download_file_missing_on_tag(melt, cache_dir):
    """feature_notes.md only exists on dev/feature, not at the v1 tag."""
    entry = harness.hub_errors()["EntryNotFoundError"]
    with pytest.raises(entry):
        harness.download(
            melt, MODEL, "feature_notes.md", revision="v1", cache_dir=cache_dir
        )


# --------------------------------------------------------------------------- #
# repo types
# --------------------------------------------------------------------------- #


def test_download_dataset_files(melt, cache_dir):
    for name in ("data/train.csv", "data/test.jsonl"):
        meta = melt.file(DATASET, name)
        path = harness.download(
            melt, DATASET, name, repo_type="dataset", cache_dir=cache_dir
        )
        assert_matches(path, meta, label="dataset/" + name)


def test_download_dataset_lfs_blob(melt, cache_dir):
    meta = melt.file(DATASET, "data/blob.bin")
    assert meta["lfs"] and meta["size"] == 2 * 1024 * 1024
    path = harness.download(
        melt, DATASET, "data/blob.bin", repo_type="dataset", cache_dir=cache_dir
    )
    assert_matches(path, meta, label="dataset/data/blob.bin")


def test_download_legacy_single_segment_id(melt, cache_dir):
    path = harness.download(melt, LEGACY, "config.json", cache_dir=cache_dir)
    assert_matches(path, melt.file(LEGACY, "config.json"), label="tinygpt/config.json")
    lfs_path = harness.download(melt, LEGACY, "model.bin", cache_dir=cache_dir)
    assert_matches(
        lfs_path, melt.file(LEGACY, "model.bin"), label="tinygpt/model.bin"
    )


def test_download_legacy_metadata_endpoint(melt, api):
    info = api.model_info(LEGACY)
    assert info.sha == melt.revision(LEGACY, "main")


# --------------------------------------------------------------------------- #
# snapshot_download
# --------------------------------------------------------------------------- #


def walk_files(root: Path) -> set[str]:
    return {
        str(path.relative_to(root))
        for path in root.rglob("*")
        if (path.is_file() or path.is_symlink()) and ".cache/huggingface" not in str(path)
    }


def test_snapshot_download_full(melt, cache_dir):
    root = Path(harness.snapshot(melt, MODEL, cache_dir=cache_dir))
    expected = melt.files(MODEL)
    for name, meta in expected.items():
        assert_matches(root / name, meta, label="snapshot/" + name)
    # A cached snapshot only contains the repo files (no stray blobs/refs).
    assert walk_files(root) == set(expected)


def test_snapshot_download_dataset(melt, cache_dir):
    root = Path(harness.snapshot(melt, DATASET, repo_type="dataset", cache_dir=cache_dir))
    for name, meta in melt.files(DATASET).items():
        assert_matches(root / name, meta, label="snapshot-ds/" + name)


def test_snapshot_download_allow_patterns(melt, tmp_path):
    local_dir = tmp_path / "snap"
    harness.snapshot(
        melt,
        MODEL,
        local_dir=local_dir,
        allow_patterns=["*.json", "nested/*"],
    )
    found = walk_files(local_dir)
    assert found == {
        "config.json",
        "tokenizer_config.json",
        "special_tokens_map.json",
        "nested/dir/file.txt",
    }
    assert "model.safetensors" not in found


def test_snapshot_download_ignore_patterns(melt, tmp_path):
    local_dir = tmp_path / "snap"
    harness.snapshot(
        melt,
        MODEL,
        local_dir=local_dir,
        ignore_patterns=["*.safetensors", "nested/*"],
    )
    found = walk_files(local_dir)
    assert found == {
        ".gitattributes",
        "README.md",
        "config.json",
        "special_tokens_map.json",
        "tokenizer_config.json",
        "vocab.txt",
    }


# --------------------------------------------------------------------------- #
# cache behaviour
# --------------------------------------------------------------------------- #


def test_second_download_hits_cache(melt, cache_dir):
    meta = melt.file(MODEL, "model.safetensors")
    first = harness.download(melt, MODEL, "model.safetensors", cache_dir=cache_dir)
    stat_first = os.stat(first)
    second = harness.download(melt, MODEL, "model.safetensors", cache_dir=cache_dir)
    stat_second = os.stat(second)
    assert first == second
    # Same inode + unchanged mtime => the blob was not rewritten.
    assert (stat_first.st_ino, stat_first.st_mtime_ns) == (
        stat_second.st_ino,
        stat_second.st_mtime_ns,
    )
    assert_matches(second, meta, label="cached/model.safetensors")


def test_local_files_only_serves_from_cache(melt, cache_dir):
    path = harness.download(melt, MODEL, "vocab.txt", cache_dir=cache_dir)
    # Unreachable endpoint proves no network is used with local_files_only.
    offline = harness.download(
        melt,
        MODEL,
        "vocab.txt",
        cache_dir=cache_dir,
        local_files_only=True,
        endpoint="http://127.0.0.1:1",
    )
    assert offline == path
    assert_matches(offline, melt.file(MODEL, "vocab.txt"), label="offline/vocab.txt")


# --------------------------------------------------------------------------- #
# resume
# --------------------------------------------------------------------------- #


def test_resume_from_partial_incomplete(melt, cache_dir):
    """Seed a truncated `.incomplete` blob; the finished file must be intact.

    Both client lines keep the partial file at ``<blobs>/<etag>.incomplete``.
    huggingface_hub 0.3x resumes it with a Range request; 1.x downloads into a
    process-unique temp file and ignores the seed. Either way the final content
    must match the fixture byte-for-byte (the raw 206 gate lives in
    ``test_range_get_*`` below).
    """
    meta = melt.file(MODEL, "model.safetensors")
    pointer = Path(harness.download(melt, MODEL, "model.safetensors", cache_dir=cache_dir))
    full = pointer.read_bytes()
    blob = Path(os.path.realpath(pointer))
    assert blob.parent.name == "blobs"

    pointer.unlink()
    blob.unlink()
    incomplete = Path(str(blob) + ".incomplete")
    incomplete.write_bytes(full[: 1024 * 1024])
    assert incomplete.stat().st_size == 1024 * 1024

    path = harness.download(melt, MODEL, "model.safetensors", cache_dir=cache_dir)
    assert_matches(path, meta, label="resumed/model.safetensors")
    assert Path(path).read_bytes() == full


def test_range_get_lfs_open_ended(melt):
    meta = melt.file(MODEL, "model.safetensors")
    url = melt.resolve_url(MODEL, "main", "model.safetensors")
    full = requests.get(url, timeout=30).content
    assert len(full) == meta["size"]
    assert hashlib.sha256(full).hexdigest() == meta["sha256"]

    offset = 1024 * 1024
    resp = requests.get(url, headers={"Range": "bytes={}-".format(offset)}, timeout=30)
    assert resp.status_code == 206, resp.text[:400]
    assert resp.headers["Content-Range"] == "bytes {}-{}/{}".format(
        offset, meta["size"] - 1, meta["size"]
    )
    assert resp.headers.get("Accept-Ranges") == "bytes"
    assert resp.content == full[offset:]


def test_range_get_regular_closed_range(melt):
    meta = melt.file(MODEL, "vocab.txt")
    url = melt.resolve_url(MODEL, "main", "vocab.txt")
    full = requests.get(url, timeout=30).content
    resp = requests.get(url, headers={"Range": "bytes=5-24"}, timeout=30)
    assert resp.status_code == 206, resp.text[:400]
    assert resp.headers["Content-Range"] == "bytes 5-24/{}".format(meta["size"])
    assert resp.headers["Content-Length"] == "20"
    assert resp.content == full[5:25]
