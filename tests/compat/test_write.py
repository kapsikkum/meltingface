"""M3: authenticated write paths (create_repo, uploads, commits, refs, deletes).

Deselected by default via ``-m "not m3"`` in pyproject.toml.  Enable with::

    uv run --project tests/compat pytest tests/compat -m m3

Requires the documented admin CLI contract::

    melt admin user add --data-dir D --username U --password P --admin
    melt admin token create --data-dir D --username U --name N --scope write
"""

from __future__ import annotations

import hashlib
import os
from pathlib import Path

import pytest
import requests

import harness

pytestmark = pytest.mark.m3

LFS_SIZE = 12 * 1024 * 1024


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def big_payload() -> bytes:
    """12 MiB => above the 10 MiB LFS threshold on the upload path."""
    pattern = bytes(range(256))
    return pattern * (LFS_SIZE // len(pattern))


@pytest.fixture(scope="session")
def write_api(melt, admin_token):
    from huggingface_hub import HfApi

    return HfApi(endpoint=melt.endpoint, token=admin_token)


@pytest.fixture(scope="session")
def anon_api(melt):
    from huggingface_hub import HfApi

    return HfApi(endpoint=melt.endpoint, token=False)


def test_create_repo_and_upload_folder(melt, write_api, cache_dir, tmp_path):
    repo_id = "compatadmin/write-model"
    write_api.create_repo(repo_id, repo_type="model", exist_ok=True)

    folder = tmp_path / "upload"
    (folder / "nested").mkdir(parents=True)
    small = b"small fixture file\n"
    config = b'{"model_type": "bert", "vocab_size": 8}\n'
    big = big_payload()
    (folder / "small.txt").write_bytes(small)
    (folder / "config.json").write_bytes(config)
    (folder / "nested" / "a.json").write_bytes(b'{"a": 1}\n')
    (folder / "big.bin").write_bytes(big)

    commit = write_api.upload_folder(
        repo_id=repo_id,
        folder_path=folder,
        commit_message="compat upload_folder",
    )
    assert commit.oid
    assert commit.commit_url

    info = write_api.model_info(repo_id, files_metadata=True)
    siblings = {harness.sibling_name(s): s for s in info.siblings}
    assert set(siblings) == {"small.txt", "config.json", "nested/a.json", "big.bin"}
    lfs = harness.lfs_info(siblings["big.bin"])
    assert lfs is not None, "12 MiB upload must land in LFS"
    assert lfs == (sha256_bytes(big), LFS_SIZE)
    assert harness.lfs_info(siblings["small.txt"]) is None

    for name, payload in (
        ("small.txt", small),
        ("config.json", config),
        ("nested/a.json", b'{"a": 1}\n'),
        ("big.bin", big),
    ):
        path = harness.download(melt, repo_id, name, cache_dir=cache_dir)
        assert sha256_bytes(open(path, "rb").read()) == sha256_bytes(payload), name


def test_create_commit_parent_conflict(write_api):
    from huggingface_hub import CommitOperationAdd

    repo_id = "compatadmin/conflict-model"
    write_api.create_repo(repo_id, repo_type="model", exist_ok=True)

    first = write_api.create_commit(
        repo_id=repo_id,
        operations=[
            CommitOperationAdd(path_in_repo="a.txt", path_or_fileobj=b"one\n")
        ],
        commit_message="add a.txt",
    )
    second = write_api.create_commit(
        repo_id=repo_id,
        operations=[
            CommitOperationAdd(path_in_repo="b.txt", path_or_fileobj=b"two\n")
        ],
        commit_message="add b.txt",
        parent_commit=first.oid,
    )
    assert second.oid != first.oid

    errors = harness.hub_errors()
    with pytest.raises(errors["HfHubHTTPError"]) as excinfo:
        write_api.create_commit(
            repo_id=repo_id,
            operations=[
                CommitOperationAdd(path_in_repo="c.txt", path_or_fileobj=b"three\n")
            ],
            commit_message="stale parent",
            parent_commit=first.oid,  # no longer the branch tip
        )
    # The Hub answers 409 for a stale `parentCommit` (api-compat §8.9); both 409
    # and 412 surface as HfHubHTTPError client-side, so this pins the wire code.
    assert excinfo.value.response.status_code == 409


def test_create_branch_and_tag(write_api):
    repo_id = "compatadmin/refs-model"
    write_api.create_repo(repo_id, repo_type="model", exist_ok=True)
    from huggingface_hub import CommitOperationAdd

    commit = write_api.create_commit(
        repo_id=repo_id,
        operations=[
            CommitOperationAdd(path_in_repo="README.md", path_or_fileobj=b"# refs\n")
        ],
        commit_message="init",
    )

    write_api.create_branch(repo_id, branch="dev/x", revision=commit.oid)
    write_api.create_tag(repo_id, tag="v0.1", revision=commit.oid)

    refs = write_api.list_repo_refs(repo_id)
    branches = {ref.name: ref.target_commit for ref in refs.branches}
    tags = {ref.name: ref.target_commit for ref in refs.tags}
    assert branches.get("dev/x") == commit.oid
    assert tags.get("v0.1") == commit.oid


def test_delete_file(write_api):
    repo_id = "compatadmin/delete-model"
    write_api.create_repo(repo_id, repo_type="model", exist_ok=True)
    from huggingface_hub import CommitOperationAdd

    write_api.create_commit(
        repo_id=repo_id,
        operations=[
            CommitOperationAdd(path_in_repo="keep.txt", path_or_fileobj=b"keep\n"),
            CommitOperationAdd(path_in_repo="drop.txt", path_or_fileobj=b"drop\n"),
        ],
        commit_message="add two files",
    )
    write_api.delete_file("drop.txt", repo_id, commit_message="drop it")
    assert write_api.file_exists(repo_id, "drop.txt") is False
    assert write_api.file_exists(repo_id, "keep.txt") is True


def test_private_repo_invisible(write_api, anon_api, melt, other_token):
    repo_id = "compatadmin/private-model"
    write_api.create_repo(repo_id, repo_type="model", private=True, exist_ok=True)

    info = write_api.model_info(repo_id)
    assert info.private is True

    errors = harness.hub_errors()
    with pytest.raises(errors["RepositoryNotFoundError"]):
        anon_api.model_info(repo_id)

    from huggingface_hub import HfApi

    other = HfApi(endpoint=melt.endpoint, token=other_token)
    with pytest.raises(errors["RepositoryNotFoundError"]):
        other.model_info(repo_id)


def test_read_scope_token_cannot_write(melt, write_api, other_token):
    from huggingface_hub import HfApi

    # `other_token` guarantees the account exists regardless of test order.
    assert other_token
    read_token = melt.create_token("compatother", "compat-read-only", "read")
    reader = HfApi(endpoint=melt.endpoint, token=read_token)

    errors = harness.hub_errors()
    with pytest.raises(errors["HfHubHTTPError"]) as excinfo:
        reader.create_repo("compatother/nope-not-allowed", repo_type="model")
    assert excinfo.value.response.status_code in (401, 403)


def test_upload_transport_is_native_xet_or_lfs(
    melt, write_api, admin_token, cache_dir, tmp_path
):
    """Prove *which* ingest path a write took, not merely that it succeeded.

    ``huggingface_hub`` 2.x uploads through the Xet CAS and has no automatic LFS
    fallback, so a 2.x native-mode upload must create xorbs under the server's
    ``{data}/xet`` tree.  0.x/1.x (and 2.x with ``HF_HUB_DISABLE_XET=1``) must
    use the LFS batch path and leave that tree untouched.

    The token routes are asserted at the same time: write tokens are issued,
    read tokens are not (downloads stay plain HTTP/LFS).
    """
    repo_id = "compatadmin/transport-model"
    write_api.create_repo(repo_id, repo_type="model", exist_ok=True)

    headers = {"Authorization": "Bearer {}".format(admin_token)}
    token_url = melt.url(
        "/api/models/{}/xet-write-token/main".format(repo_id)
    )
    token_resp = requests.get(token_url, headers=headers, timeout=10)
    assert token_resp.status_code == 200, token_resp.text[:400]
    assert token_resp.headers.get("X-Xet-Cas-Url") == melt.endpoint + "/xet"
    assert token_resp.headers.get("X-Xet-Access-Token")
    assert token_resp.headers.get("X-Xet-Token-Expiration")

    read_resp = requests.get(
        melt.url("/api/models/{}/xet-read-token/main".format(repo_id)),
        headers=headers,
        timeout=10,
    )
    assert read_resp.status_code == 404, "downloads must stay on plain HTTP/LFS"

    payload = big_payload()
    local = tmp_path / "transport.bin"
    local.write_bytes(payload)

    before = harness.xet_xorb_files(melt)
    commit = write_api.upload_file(
        path_or_fileobj=local,
        path_in_repo="transport.bin",
        repo_id=repo_id,
        commit_message="compat upload transport",
    )
    assert commit.oid
    after = harness.xet_xorb_files(melt)

    native_xet = (
        harness.hub_major() == 2
        and os.environ.get("MELT_COMPAT_XET_MODE", "native") == "native"
    )
    if native_xet:
        assert after > before, (
            "huggingface_hub 2.x in native mode must upload through the Xet CAS "
            "(/xet/v1/xorbs); the server's xorb store did not grow"
        )
    else:
        assert after == before, (
            "the LFS fallback path must not create Xet xorbs (client major {}, "
            "MELT_COMPAT_XET_MODE={})".format(
                harness.hub_major(),
                os.environ.get("MELT_COMPAT_XET_MODE", "native"),
            )
        )

    info = write_api.model_info(repo_id, files_metadata=True)
    siblings = {harness.sibling_name(s): s for s in info.siblings}
    assert harness.lfs_info(siblings["transport.bin"]) == (
        sha256_bytes(payload),
        len(payload),
    )

    path = harness.download(
        melt, repo_id, "transport.bin", cache_dir=cache_dir
    )
    got = Path(path).read_bytes()
    assert not got.startswith(b"version https://git-lfs.github.com/spec/v1")
    assert got == payload
