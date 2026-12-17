"""M1: exact `resolve` response headers (plan §4.2) via raw requests."""

from __future__ import annotations

import pytest
import requests

import harness

MODEL = "acme/tiny-model"
DATASET = "acme/tiny-data"
LEGACY = "tinygpt"


def _no_xet_headers(resp: requests.Response) -> None:
    offenders = sorted(name for name in harness.header_names(resp) if "xet" in name)
    assert not offenders, "Xet headers must not be advertised: {}".format(offenders)
    assert "xet" not in (resp.headers.get("Link") or "").lower()


def _assert_common(resp: requests.Response, sha: str) -> None:
    assert resp.status_code == 200, resp.text[:400]
    assert resp.headers.get("X-Repo-Commit") == sha
    assert resp.headers.get("Accept-Ranges") == "bytes"
    assert (resp.headers.get("X-Content-Type-Options") or "").lower() == "nosniff"
    _no_xet_headers(resp)


def test_head_regular_file(melt):
    meta = melt.file(MODEL, "config.json")
    sha = melt.revision(MODEL, "main")
    resp = requests.head(melt.resolve_url(MODEL, "main", "config.json"), timeout=10)
    _assert_common(resp, sha)
    assert harness.unquote_etag(resp.headers.get("ETag")) == meta["blob_sha1"]
    assert resp.headers.get("Content-Length") == str(meta["size"])
    assert resp.headers.get("X-Linked-Etag") is None
    assert resp.headers.get("X-Linked-Size") is None


def test_head_lfs_file(melt):
    meta = melt.file(MODEL, "model.safetensors")
    sha = melt.revision(MODEL, "main")
    resp = requests.head(
        melt.resolve_url(MODEL, "main", "model.safetensors"), timeout=10
    )
    _assert_common(resp, sha)
    assert harness.unquote_etag(resp.headers.get("ETag")) == meta["sha256"]
    assert harness.unquote_etag(resp.headers.get("X-Linked-Etag")) == meta["sha256"]
    assert resp.headers.get("X-Linked-Size") == str(meta["size"])
    assert resp.headers.get("Content-Length") == str(meta["size"])


def test_head_resolves_tag_to_tag_commit(melt):
    sha = melt.revision(MODEL, "v1")
    resp = requests.head(melt.resolve_url(MODEL, "v1", "config.json"), timeout=10)
    _assert_common(resp, sha)


def test_head_resolves_branch_with_slash(melt):
    sha = melt.revision(MODEL, "dev/feature")
    resp = requests.head(
        melt.resolve_url(MODEL, "dev/feature", "feature_notes.md"), timeout=10
    )
    _assert_common(resp, sha)


def test_head_resolves_full_sha(melt):
    sha = melt.revision(MODEL, "main")
    resp = requests.head(melt.resolve_url(MODEL, sha, "README.md"), timeout=10)
    _assert_common(resp, sha)
    assert harness.unquote_etag(resp.headers.get("ETag")) == melt.file(
        MODEL, "README.md"
    )["blob_sha1"]


def test_get_regular_file_headers_and_body(melt):
    meta = melt.file(MODEL, "vocab.txt")
    sha = melt.revision(MODEL, "main")
    resp = requests.get(melt.resolve_url(MODEL, "main", "vocab.txt"), timeout=10)
    _assert_common(resp, sha)
    assert resp.headers.get("Content-Length") == str(meta["size"])
    assert len(resp.content) == meta["size"]
    assert harness.unquote_etag(resp.headers.get("ETag")) == meta["blob_sha1"]


def test_get_lfs_file_headers_and_body(melt):
    meta = melt.file(MODEL, "model.safetensors")
    resp = requests.get(
        melt.resolve_url(MODEL, "main", "model.safetensors"), timeout=30
    )
    _assert_common(resp, melt.revision(MODEL, "main"))
    assert len(resp.content) == meta["size"]
    assert harness.unquote_etag(resp.headers.get("X-Linked-Etag")) == meta["sha256"]


def test_dataset_resolve_headers(melt):
    meta = melt.file(DATASET, "data/train.csv")
    resp = requests.head(
        melt.resolve_url(DATASET, "main", "data/train.csv"), timeout=10
    )
    _assert_common(resp, melt.revision(DATASET, "main"))
    assert harness.unquote_etag(resp.headers.get("ETag")) == meta["blob_sha1"]


def test_dataset_lfs_resolve_headers(melt):
    meta = melt.file(DATASET, "data/blob.bin")
    resp = requests.head(
        melt.resolve_url(DATASET, "main", "data/blob.bin"), timeout=10
    )
    _assert_common(resp, melt.revision(DATASET, "main"))
    assert harness.unquote_etag(resp.headers.get("X-Linked-Etag")) == meta["sha256"]
    assert resp.headers.get("X-Linked-Size") == str(meta["size"])


def test_legacy_single_segment_resolve_headers(melt):
    """`/tinygpt/resolve/...` must not be confused with a namespace route."""
    meta = melt.file(LEGACY, "config.json")
    resp = requests.head(melt.resolve_url(LEGACY, "main", "config.json"), timeout=10)
    _assert_common(resp, melt.revision(LEGACY, "main"))
    assert harness.unquote_etag(resp.headers.get("ETag")) == meta["blob_sha1"]


@pytest.mark.parametrize(
    ("start", "end"),
    [(0, 99), (1000, 1099), (1024 * 1024, 1024 * 1024 + 511)],
)
def test_range_response_headers(melt, start, end):
    meta = melt.file(MODEL, "model.safetensors")
    resp = requests.get(
        melt.resolve_url(MODEL, "main", "model.safetensors"),
        headers={"Range": "bytes={}-{}".format(start, end)},
        timeout=30,
    )
    assert resp.status_code == 206, resp.text[:400]
    assert resp.headers.get("Content-Range") == "bytes {}-{}/{}".format(
        start, end, meta["size"]
    )
    assert resp.headers.get("Content-Length") == str(end - start + 1)
    assert resp.headers.get("X-Repo-Commit") == melt.revision(MODEL, "main")
    assert resp.headers.get("Accept-Ranges") == "bytes"
    _no_xet_headers(resp)
