"""Explicitly run with huggingface_hub 2.x and the actual hf_xet wheel."""

import hashlib
import random
import sqlite3
from pathlib import Path

import pytest
import requests

import harness
from fixtures import build_all_fixtures


NOTE = {"Accept": "application/vnd.xet-fileinfo+json"}


def bearer(token):
    return {"Authorization": "Bearer " + token}


def head(url, token=None):
    return requests.head(url, headers={**NOTE, **(bearer(token) if token else {})}, timeout=10)


def info_for(metadata, token=None):
    resp = requests.get(metadata.headers["X-Xet-Refresh-Route"],
                        headers=bearer(token) if token else {}, timeout=10)
    assert resp.status_code == 200
    info = resp.json()
    assert resp.headers["X-Xet-Access-Token"] == info["accessToken"]
    return info


def layout(info, hash_, range_=None):
    hdrs = bearer(info["accessToken"])
    if range_ is not None:
        hdrs["Range"] = range_
    return requests.get(f"{info['casUrl']}/v1/reconstructions/{hash_}", headers=hdrs, timeout=10)


def get_grant(reconstruction):
    entry = next(iter(reconstruction["fetch_info"].values()))[0]
    offsets = entry["url_range"]
    return entry["url"], f"bytes={offsets['start']}-{offsets['end']}"


def get_range(url, range_):
    return requests.get(url, headers={"Range": range_}, timeout=10)


def download_native(env, repo, path, token, tmp_path, monkeypatch):
    from huggingface_hub import file_download

    def no_http(*args, **kwargs):
        raise AssertionError("verified download used plain HTTP instead of hf_xet")

    with monkeypatch.context() as patch:
        patch.setattr(file_download, "http_get", no_http)
        return Path(harness.download(env, repo, path, token=token, cache_dir=tmp_path,
                                     force_download=True))


def test_native_quota_rejection_releases_capacity_for_retry(start, tmp_path, monkeypatch):
    from huggingface_hub import HfApi, hf_hub_url

    env = start()
    env.add_user("xetquota", "xet-test-password")
    token = env.create_token("xetquota", "owner")
    api = HfApi(endpoint=env.endpoint, token=token)
    repo, path = "xetquota/quota", "weights.safetensors"
    api.create_repo(repo, private=True)
    data = random.Random(538).randbytes(12 * 1024 * 1024)

    def quota(command, *args):
        response = env.cli("admin", "quota", command, "--data-dir", str(env.data_dir),
                           "--namespace", "xetquota", *args)
        return dict(part.split("=") for part in response.stdout.split())

    quota("set", "--bytes", "0")
    before = harness.xet_files(env)
    with pytest.raises(ConnectionError, match=r"507 Insufficient Storage.*?/v1/shards"):
        api.upload_file(repo_id=repo, path_in_repo=path, path_or_fileobj=data)
    assert harness.xet_files(env)[0] - before[0], "must reach native Xet xorb ingest"
    url = hf_hub_url(repo, path, endpoint=env.endpoint)
    denied = head(url, token)
    assert denied.status_code == 404 and "X-Xet-Hash" not in denied.headers
    usage = quota("inspect")
    assert (usage["used_bytes"], usage["reserved_bytes"]) == ("0", "0")

    quota("set", "--bytes", str(len(data)))
    api.upload_file(repo_id=repo, path_in_repo=path, path_or_fileobj=data)
    usage = quota("inspect")
    assert (usage["used_bytes"], usage["reserved_bytes"]) == (str(len(data)), "0")
    assert download_native(env, repo, path, token, tmp_path / "quota-retry", monkeypatch).read_bytes() == data


def test_verified_reads(start, tmp_path, monkeypatch):
    import hf_xet
    from huggingface_hub import HfApi, constants

    fixtures = build_all_fixtures(tmp_path / "git")
    env = start(enabled=False, fixtures=fixtures)
    env.add_user("xetowner", "xet-test-password")
    owner = env.create_token("xetowner", "owner")
    reader = env.create_token("xetowner", "reader", "read")
    env.add_user("xetstranger", "xet-test-password", admin=False)
    stranger = env.create_token("xetstranger", "stranger", "read")
    api = HfApi(endpoint=env.endpoint, token=owner)
    repo, path = "xetowner/native", "nested/weights #1.safetensors"
    legacy_repo = "xetowner/lfs-only"
    api.create_repo(repo, private=True)
    api.create_repo(legacy_repo)
    data = random.Random(537).randbytes(12 * 1024 * 1024)
    other_path = "other.safetensors"
    before = harness.xet_files(env)
    api.upload_file(repo_id=repo, path_in_repo=path, path_or_fileobj=data)
    api.upload_file(repo_id=repo, path_in_repo=other_path, path_or_fileobj=data[::-1])
    assert all(new - old for new, old in zip(harness.xet_files(env), before, strict=True))

    # Same SHA-256 in another repository via ordinary LFS must not adopt the
    # private repository's Xet metadata, even though the raw blob is shared.
    with monkeypatch.context() as patch:
        patch.setattr(constants, "HF_HUB_DISABLE_XET", True)
        api.upload_file(repo_id=legacy_repo, path_in_repo=path, path_or_fileobj=data)
    from huggingface_hub import hf_hub_url

    url = hf_hub_url(repo, path, endpoint=env.endpoint)
    legacy_url = hf_hub_url(legacy_repo, path, endpoint=env.endpoint)
    assert "X-Xet-Hash" not in head(url, owner).headers
    harness.stop_env(env)
    env = start()

    metadata = head(url, reader)
    assert metadata.status_code == 200
    file_hash = metadata.headers["X-Xet-Hash"]
    assert len(file_hash) == 64 and file_hash != hashlib.sha256(data).hexdigest()
    other_hash = head(hf_hub_url(repo, other_path, endpoint=env.endpoint), reader).headers["X-Xet-Hash"]
    assert other_hash != file_hash
    ordinary = requests.head(url, headers=bearer(reader), timeout=10)
    assert "X-Xet-Hash" not in ordinary.headers
    assert ordinary.headers["Vary"] == metadata.headers["Vary"] == "Accept, Authorization"
    assert metadata.headers["Cache-Control"] == "private, no-store"
    for range_ in ("bytes=0-19", "\xff"):
        ranged = requests.head(url, headers={**NOTE, **bearer(reader), "Range": range_}, timeout=10)
        assert "X-Xet-Hash" not in ranged.headers
    for rejected, status in ((None, 401), (stranger, 404)):
        denied = head(url, rejected)
        assert denied.status_code == status and "X-Xet-Hash" not in denied.headers
        resp = requests.get(metadata.headers["X-Xet-Refresh-Route"],
                            headers=bearer(rejected) if rejected else {}, timeout=10)
        assert resp.status_code == status and "X-Xet-Access-Token" not in resp.headers
        assert resp.headers["Cache-Control"] == "private, no-store"

    assert download_native(env, repo, path, reader, tmp_path / "native", monkeypatch).read_bytes() == data
    info = info_for(metadata, reader)
    assert layout(info, other_hash).status_code == 401
    assert requests.get(f"{info['casUrl']}/v1/reconstructions/{file_hash}", timeout=10).status_code == 401
    assert layout(info, file_hash, f"bytes={len(data)}-").status_code == 416
    cut = 517_123  # deliberately not chunk-aligned
    partial = layout(info, file_hash, f"bytes={cut}-{cut+19}")
    assert partial.status_code == 200
    reconstruction = partial.json()
    assert reconstruction["offset_into_first_range"] > 0
    assert len(reconstruction["terms"]) == 1
    fetch, exact = get_grant(reconstruction)
    result = get_range(fetch, exact)
    assert result.status_code == 206
    assert result.headers["Content-Range"].startswith(exact.replace("=", " ") + "/")
    assert len(result.content) == int(result.headers["Content-Length"])
    assert get_range(fetch, "bytes=0-").status_code == 416
    assert get_range(fetch.split("?", 1)[0], exact).status_code == 401
    foreign = requests.get(f"{env.endpoint}/api/models/{legacy_repo}/xet-write-token/main",
                           headers=bearer(owner), timeout=10)
    foreign.raise_for_status()
    foreign_cas = foreign.json()["casUrl"]
    assert foreign_cas != info["casUrl"]
    assert get_range(fetch.replace(info["casUrl"], foreign_cas), exact).status_code == 401
    assert layout({**info, "casUrl": foreign_cas}, file_hash).status_code == 401

    # Resume actual hf_xet streams by reopening from the persisted offset. The
    # pinned 1.8.2 wheel doesn't expose automatic on-disk resume in its Python API.
    session = hf_xet.XetSession()
    xet_file = hf_xet.XetFileInfo(file_hash, len(data))

    def group():
        return session.new_download_stream_group(
            endpoint=info["casUrl"], token=info["accessToken"], token_expiry_unix_secs=info["exp"],
        )

    output = tmp_path / "resumed"
    with group() as stream_group, output.open("wb") as out:
        for block in stream_group.download_stream(xet_file, end=cut):
            out.write(block)
    assert output.read_bytes() == data[:cut]
    with group() as stream_group, output.open("ab") as out:
        for block in stream_group.download_stream(xet_file, start=out.tell()):
            out.write(block)
    assert output.read_bytes() == data

    env.cli("admin", "token", "revoke", "--data-dir", str(env.data_dir),
            "--username", "xetowner", "--name", "reader")
    assert layout(info, file_hash).status_code == 401
    assert get_range(fetch, exact).status_code == 401

    # An already-minted anonymous grant stops working when the repo goes private.
    # The production settings route requires a browser session (API tokens are
    # capped below admin). Change visibility in this isolated test database.
    def set_private(private):
        with sqlite3.connect(env.data_dir / "meltingface.db") as db:
            updated = db.execute("UPDATE repos SET private = ? WHERE id = ?",
                                 (private, info["casUrl"].rsplit("/", 1)[1]))
            assert updated.rowcount == 1

    set_private(False)
    public_info = info_for(head(url))
    public_layout = layout(public_info, file_hash, "bytes=0-19")
    assert public_layout.status_code == 200
    public_fetch, public_range = get_grant(public_layout.json())
    assert get_range(public_fetch, public_range).status_code == 206
    set_private(True)
    assert layout(public_info, file_hash).status_code == 401
    assert get_range(public_fetch, public_range).status_code == 401

    # Plain HTTP/LFS range and old data fallback still work on the opted-in server.
    assert "X-Xet-Hash" not in head(legacy_url).headers
    assert Path(harness.download(env, legacy_repo, path, cache_dir=tmp_path / "lfs")).read_bytes() == data
    with monkeypatch.context() as patch:
        patch.setattr(constants, "HF_HUB_DISABLE_XET", True)
        assert Path(harness.download(env, repo, path, token=owner,
                                     cache_dir=tmp_path / "disabled")).read_bytes() == data
    response = requests.get(url, headers={**NOTE, **bearer(owner), "Range": f"bytes={cut}-"}, timeout=10)
    assert response.status_code == 206 and response.content == data[cut:]
    assert "X-Xet-Hash" not in response.headers
    assert response.headers["Vary"] == metadata.headers["Vary"]
    assert response.headers["Cache-Control"] == "private, no-store"

    # Resolve metadata pins the original commit, not whatever HEAD points to
    # when a client next refreshes a grant. Already-signed grants survive restart.
    pinned = head(url, owner)
    pinned_info = info_for(pinned, owner)
    pinned_fetch, pinned_range = get_grant(layout(pinned_info, file_hash, "bytes=0-19").json())
    api.upload_file(repo_id=repo, path_in_repo=path, path_or_fileobj=data[::-1])
    assert head(url, owner).headers["X-Xet-Hash"] == other_hash
    harness.stop_env(env)
    # Graceful shutdown drains the activity queue. For the native repository
    # only the HTTP fallback above counts, not native reads, refreshes or HEADs.
    with sqlite3.connect(env.data_dir / "meltingface.db") as db:
        assert db.execute(
            "SELECT file_responses FROM repo_activity_totals WHERE repo_id = ?",
            (info["casUrl"].rsplit("/", 1)[1],),
        ).fetchone() == (1,)
    env = start()
    assert layout(pinned_info, file_hash, "bytes=0-19").status_code == 200
    assert get_range(pinned_fetch, pinned_range).status_code == 206
    assert layout(info_for(pinned, owner), file_hash, "bytes=0-19").status_code == 200
    url = hf_hub_url(repo, path, revision=pinned.headers["X-Repo-Commit"], endpoint=env.endpoint)

    repo_store = env.data_dir / "xet" / "repos" / info["casUrl"].rsplit("/", 1)[1]
    xorb_hash = next(iter(reconstruction["fetch_info"]))
    xorb = repo_store / "xorbs" / xorb_hash[:2] / xorb_hash[2:4] / f"{xorb_hash}.xorb"
    missing = xorb.rename(xorb.with_suffix(".missing"))
    try:
        assert "X-Xet-Hash" not in head(url, owner).headers
        assert requests.get(url, headers=bearer(owner), timeout=10).content == data
    finally:
        missing.rename(xorb)
    assert head(url, owner).headers["X-Xet-Hash"] == file_hash
    manifest, = repo_store.glob(f"read-v1/*/*/{hashlib.sha256(data).hexdigest()}")
    manifest.unlink()  # emulate a pre-P1 native ingest: xorbs + shard, no receipt
    assert "X-Xet-Hash" not in head(url, owner).headers
    assert Path(harness.download(env, repo, path, token=owner, revision=pinned.headers["X-Repo-Commit"],
                                 cache_dir=tmp_path / "old")).read_bytes() == data

    git_path = "model.safetensors"
    git_meta = fixtures["repos"]["acme/tiny-model"]["files"]["main"][git_path]
    assert git_meta["lfs"]
    git_url = hf_hub_url("acme/tiny-model", git_path, endpoint=env.endpoint)
    git_head = head(git_url)
    assert git_head.status_code == 200 and "X-Xet-Hash" not in git_head.headers
    git_download = harness.download(env, "acme/tiny-model", git_path, cache_dir=tmp_path / "git-cache")
    assert hashlib.sha256(Path(git_download).read_bytes()).hexdigest() == git_meta["sha256"]
