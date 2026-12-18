"""M3: authenticated write paths (create_repo, uploads, commits, refs, deletes).

Deselected by default via ``-m "not m3"`` in pyproject.toml.  Enable with::

    uv run --project tests/compat pytest tests/compat -m m3

Requires the documented admin CLI contract::

    melt admin user add --data-dir D --username U --password P --admin
    melt admin token create --data-dir D --username U --name N --scope write
"""

from __future__ import annotations

import hashlib
import random
from pathlib import Path
from uuid import UUID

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

    before = harness.xet_files(melt)
    commit = write_api.upload_folder(
        repo_id=repo_id,
        folder_path=folder,
        commit_message="compat upload_folder",
    )
    assert commit.oid
    assert commit.commit_url
    harness.assert_upload_transport(melt, before)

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


def xet_write_token(melt, repo_id, hub_headers):
    token_url = melt.url(f"/api/models/{repo_id}/xet-write-token/main")
    response = requests.get(token_url, headers=hub_headers, timeout=10)
    assert response.status_code == 200, "Xet write-token request failed"

    token = response.json()
    cas_url = response.headers["X-Xet-Cas-Url"]
    repo_uuid = UUID(cas_url.rsplit("/", 1)[-1])
    assert cas_url == token["casUrl"] == f"{melt.endpoint}/xet/{repo_uuid}"
    assert response.headers["X-Xet-Access-Token"] == token["accessToken"]
    assert response.headers["X-Xet-Token-Expiration"] == str(token["exp"])
    return cas_url, {"Authorization": f"Bearer {token['accessToken']}"}


def test_same_payload_upload_to_distinct_repos(
    melt, write_api, admin_token, cache_dir, tmp_path
):
    """Upload identical content to another repository in the same client session.

    ``huggingface_hub`` 2.x uploads through the Xet CAS and has no automatic LFS
    fallback, so a 2.x native-mode upload must create xorbs under the server's
    ``{data}/xet`` tree.  0.x/1.x (and 2.x with ``HF_HUB_DISABLE_XET=1``) must
    use the LFS batch path and leave that tree untouched.

    The token routes are asserted at the same time: write tokens are issued,
    read tokens are not (downloads stay plain HTTP/LFS).
    """
    repo_id = "compatadmin/transport-model"
    write_api.create_repo(repo_id, repo_type="model", exist_ok=True)

    headers = {"Authorization": f"Bearer {admin_token}"}
    target_cas, target_headers = xet_write_token(melt, repo_id, headers)

    read_resp = requests.get(
        melt.url("/api/models/{}/xet-read-token/main".format(repo_id)),
        headers=headers,
        timeout=10,
    )
    assert read_resp.status_code == 404, "downloads must stay on plain HTTP/LFS"

    # Use a different object than upload_folder and seed it here so the
    # regression does not depend on pytest selection or execution order.
    payload = random.Random("transport regression").randbytes(LFS_SIZE)
    local = tmp_path / "transport.bin"
    local.write_bytes(payload)
    source_repo = "compatadmin/transport-source"
    write_api.create_repo(source_repo, repo_type="model", private=True)
    source_cas, source_headers = xet_write_token(melt, source_repo, headers)
    assert source_cas != target_cas

    # A valid CAS token cannot be moved to a different repo's URL, even when
    # the caller is authorized to mint a write token for both repos.
    xorb_path = f"/v1/xorbs/default/{'a' * 64}"
    for method, endpoint in (
        ("HEAD", xorb_path),
        ("POST", xorb_path),
        ("POST", "/v1/shards"),
        ("POST", "/v1/telemetry"),
    ):
        response = requests.request(
            method, target_cas + endpoint, headers=source_headers, timeout=10
        )
        assert response.status_code == 401
    unscoped = requests.post(
        melt.url("/xet/v1/shards"), headers=source_headers, timeout=10
    )
    assert unscoped.status_code == 404

    before = harness.xet_files(melt)
    source_commit = write_api.upload_file(
        path_or_fileobj=local,
        path_in_repo="transport.bin",
        repo_id=source_repo,
        commit_message="seed transport fixture",
    )
    assert source_commit.oid
    harness.assert_upload_transport(melt, before)

    source_receipts = harness.xet_files(melt)
    source_xorbs, source_shards = (new - old for old, new in zip(before, source_receipts))
    cas_root = melt.data_dir / "xet" / "repos"
    source_store = cas_root / source_cas.rsplit("/", 1)[-1]
    target_store = cas_root / target_cas.rsplit("/", 1)[-1]
    # In the mandatory native leg the transport assertion above requires both
    # receipt sets. LFS legs have neither and still exercise token binding.
    if source_xorbs:
        assert all(
            path.is_relative_to(source_store) for path in source_xorbs | source_shards
        )
        xorb_path = f"/v1/xorbs/default/{min(source_xorbs).stem}"
        for cas, auth, status in (
            (source_cas, source_headers, 200),
            (source_cas, target_headers, 401),
            (target_cas, target_headers, 404),
        ):
            response = requests.head(cas + xorb_path, headers=auth, timeout=10)
            assert response.status_code == status

        # The target's own token must not let it claim chunks by hash alone.
        # Replay the real source shard before uploading any bytes to the target.
        for shard in source_shards:
            response = requests.post(
                target_cas + "/v1/shards",
                headers=target_headers,
                data=shard.read_bytes(),
                timeout=10,
            )
            assert response.status_code == 400
            assert "referenced by the shard is not stored" in response.json()["error"]
        assert harness.xet_files(melt) == source_receipts

    commit = write_api.upload_file(
        path_or_fileobj=local,
        path_in_repo="transport.bin",
        repo_id=repo_id,
        commit_message="compat upload transport",
    )
    assert commit.oid
    harness.assert_upload_transport(melt, source_receipts)
    for old, new in zip(source_receipts, harness.xet_files(melt)):
        assert all(path.is_relative_to(target_store) for path in new - old)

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
