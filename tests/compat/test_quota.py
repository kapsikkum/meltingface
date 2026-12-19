"""Quota rejects a signed ingest before store access and never grants global blobs."""

import hashlib

import pytest
import requests


pytestmark = pytest.mark.m3


def test_signed_lfs_quota_and_retry(melt, write_api, admin_token):
    source = "compatadmin/quota-upload-source"
    other = "compatadmin/quota-upload-other"
    write_api.create_repo(source, private=True)
    write_api.create_repo(other, private=True)
    body = b"logical quota regression fixture"
    wrong = b"x" * len(body)
    oid = hashlib.sha256(body).hexdigest()

    def batch(repo):
        response = requests.post(
            melt.url(f"/{repo}.git/info/lfs/objects/batch"),
            headers={"Authorization": f"Bearer {admin_token}"},
            json={"operation": "upload", "objects": [{"oid": oid, "size": len(body)}]},
            timeout=10,
        )
        response.raise_for_status()
        return response.json()["objects"][0]

    def quota(command, *extra):
        return melt.cli(
            "admin", "quota", command, "--data-dir", str(melt.data_dir),
            "--namespace", "compatadmin", *extra,
        ).stdout

    initial = dict(part.split("=") for part in quota("inspect").strip().split())
    base = int(initial["used_bytes"]) + int(initial["reserved_bytes"])
    try:
        actions = batch(source)["actions"]
        upload = actions["upload"]["href"]
        quota("set", "--bytes", str(base))
        # Wrong bytes distinguish a pre-ingest quota rejection from hash validation.
        assert requests.put(upload, data=wrong, timeout=10).status_code == 507

        quota("set", "--bytes", str(base + len(body)))
        assert requests.put(upload, data=wrong, timeout=10).status_code == 400
        assert f"reserved_bytes={initial['reserved_bytes']}" in quota("inspect")
        assert requests.put(upload, data=body, timeout=10).status_code == 200
        assert "actions" not in batch(source)

        # Same namespace: dedup the charge but do not grant the other repo access.
        second = batch(other)["actions"]
        verify_body = {"oid": oid, "size": len(body)}
        assert requests.post(second["verify"]["href"], json=verify_body, timeout=10).status_code == 404
        assert requests.put(second["upload"]["href"], data=body, timeout=10).status_code == 200
        assert f"reserved_bytes={int(initial['reserved_bytes']) + len(body)}" in quota("inspect")
    finally:
        if initial["limit_bytes"] == "unlimited":
            quota("remove")
        else:
            quota("set", "--bytes", initial["limit_bytes"])
        write_api.delete_repo(source, missing_ok=True)
        write_api.delete_repo(other, missing_ok=True)
