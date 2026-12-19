"""Separate opt-in suite; never alter the mandatory compatibility gate."""

import os
import sys
import uuid
from pathlib import Path
from urllib.parse import urlsplit

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "compat"))
import harness


@pytest.fixture
def start(tmp_path, monkeypatch):
    for name in tuple(os.environ):
        if name.startswith(("HF_", "HUGGINGFACE_", "XET_", "GIT_", "GITLFS_")) or name in (
            "HUGGING_FACE_HUB_TOKEN", "NETRC", "MELT_DB_URL", "MELT_SECRET_KEY_FILE",
        ):
            monkeypatch.delenv(name, raising=False)
    for name, value in {
        "HOME": str(tmp_path),
        "HF_HOME": str(tmp_path / "hf"),
        "XDG_CACHE_HOME": str(tmp_path / "cache"),
        "HF_HUB_DISABLE_IMPLICIT_TOKEN": "1",
        "HF_HUB_DISABLE_TELEMETRY": "1",
        "HF_XET_CHUNK_CACHE_SIZE_BYTES": "0",
        # The quota test deliberately returns 507, which the native client
        # treats as retryable. Keep that retry cheap on loopback.
        "HF_XET_CLIENT_RETRY_MAX_ATTEMPTS": "2",
        "HF_XET_CLIENT_RETRY_BASE_DELAY": "100ms",
        "HF_XET_CLIENT_RETRY_MAX_DURATION": "1s",
        "GIT_CONFIG_GLOBAL": os.devnull,
        "GIT_CONFIG_NOSYSTEM": "1",
        "NO_PROXY": "localhost,127.0.0.1",
        "no_proxy": "localhost,127.0.0.1",
        "MELT_XET_ENABLED": "true",
        "MELT_STORAGE_RESERVE_BYTES": "0",
    }.items():
        monkeypatch.setenv(name, value)

    if addr := os.environ.get("MELTFACE_TEST_S3_ADDR"):
        endpoint = urlsplit(f"http://{addr}")
        assert endpoint.hostname in ("127.0.0.1", "::1") and endpoint.port
        assert endpoint.netloc == addr and not endpoint.path and not endpoint.query
        assert not endpoint.username and not endpoint.fragment
        assert os.environ.get("AWS_ACCESS_KEY_ID") == "melt-test-key"
        assert os.environ.get("AWS_SECRET_ACCESS_KEY") == "melt-test-secret"
        assert "AWS_SESSION_TOKEN" not in os.environ
        for name, value in {
            "BUCKET": "melt-test",
            "REGION": "us-east-1",
            "PREFIX": f"xet-quota/{uuid.uuid4()}",
            "ENDPOINT": f"http://{addr}",
            "ALLOW_HTTP": "true",
        }.items():
            monkeypatch.setenv(f"MELT_LFS_S3__{name}", value)

    from huggingface_hub.utils._runtime import is_xet_available

    assert harness.hub_major() == 2 and is_xet_available(), "need native huggingface_hub 2.x + hf_xet"
    assert harness.binary_available(), harness.missing_binary_reason()
    port = harness.free_port()
    envs = []

    def launch(*, enabled=True, fixtures=None):
        monkeypatch.setenv("MELT_XET_READS_ENABLED", "true" if enabled else "false")
        env = harness.start_env(
            binary=harness.resolve_binary(), data_dir=tmp_path / "data",
            fixtures_dir=tmp_path / "fixtures", fixtures=fixtures or {}, port=port,
            import_repos=fixtures is not None,
        )
        envs.append(env)
        return env

    yield launch
    for env in reversed(envs):
        harness.stop_env(env)
