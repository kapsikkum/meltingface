"""M1: error mapping to the exception classes huggingface_hub raises."""

from __future__ import annotations

import pytest
import requests

import harness

MODEL = "acme/tiny-model"
DATASET = "acme/tiny-data"

ERRORS = harness.hub_errors()


def test_error_classes_available():
    missing = [
        name
        for name in ("RepositoryNotFoundError", "RevisionNotFoundError", "EntryNotFoundError")
        if name not in ERRORS
    ]
    assert not missing, "client exposes no {}".format(missing)


def test_missing_model_repo(api):
    with pytest.raises(ERRORS["RepositoryNotFoundError"]):
        api.model_info("acme/does-not-exist")


def test_missing_dataset_repo(api):
    with pytest.raises(ERRORS["RepositoryNotFoundError"]):
        api.dataset_info("acme/does-not-exist")


def test_missing_legacy_repo(api):
    with pytest.raises(ERRORS["RepositoryNotFoundError"]):
        api.model_info("definitely-not-imported")


def test_missing_revision_model_info(api):
    with pytest.raises(ERRORS["RevisionNotFoundError"]):
        api.model_info(MODEL, revision="no-such-branch")


def test_missing_revision_download(melt, cache_dir):
    with pytest.raises(ERRORS["RevisionNotFoundError"]):
        harness.download(
            melt, MODEL, "config.json", revision="no-such-branch", cache_dir=cache_dir
        )


def test_missing_file_download(melt, cache_dir):
    with pytest.raises(ERRORS["EntryNotFoundError"]):
        harness.download(
            melt, MODEL, "no-such-file.bin", cache_dir=cache_dir
        )


def test_missing_file_in_subfolder(melt, cache_dir):
    with pytest.raises(ERRORS["EntryNotFoundError"]):
        harness.download(
            melt, MODEL, "nested/dir/no-such-file.txt", cache_dir=cache_dir
        )


def test_missing_file_in_dataset(melt, cache_dir):
    with pytest.raises(ERRORS["EntryNotFoundError"]):
        harness.download(
            melt,
            DATASET,
            "data/nope.csv",
            repo_type="dataset",
            cache_dir=cache_dir,
        )


def test_missing_file_list_repo_tree_path(api):
    with pytest.raises(ERRORS["EntryNotFoundError"]):
        list(api.list_repo_tree(MODEL, path_in_repo="no-such-dir"))


# --------------------------------------------------------------------------- #
# raw error contract (status + X-Error-Code), see plan §4.2
# --------------------------------------------------------------------------- #


def _error(resp: requests.Response) -> tuple[int, str]:
    return resp.status_code, (resp.headers.get("X-Error-Code") or "")


def test_raw_missing_repo_error(melt):
    resp = requests.get(
        melt.url("/api/models/acme/does-not-exist"), timeout=10
    )
    # 401 for anonymous callers is allowed to avoid leaking private repo existence.
    assert resp.status_code in (401, 404)
    assert resp.headers.get("X-Error-Code") == "RepoNotFound"
    assert resp.json()["error"]


def test_raw_missing_revision_error(melt):
    resp = requests.get(
        melt.url("/api/models/{}/revision/no-such-branch".format(MODEL)), timeout=10
    )
    assert _error(resp)[0] == 404
    assert _error(resp)[1] == "RevisionNotFound"


def test_raw_missing_entry_error(melt):
    resp = requests.get(
        melt.resolve_url(MODEL, "main", "no-such-file.bin"), timeout=10
    )
    assert _error(resp)[0] == 404
    assert _error(resp)[1] == "EntryNotFound"
