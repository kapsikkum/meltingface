"""Separate disk-heavy native download and server RSS check (Linux)."""

import hashlib
import os
import random
import shutil
from threading import Event, Thread

import harness
from native_reads import download_native, head


MIB = 1024 * 1024


def test_large_native_download(start, tmp_path, monkeypatch):
    from huggingface_hub import HfApi, hf_hub_url

    size = int(os.environ.get("MELT_XET_LARGE_BYTES", str(1024 * MIB)))
    assert size >= 512 * MIB, "large lane must span multiple xorbs and exceed the RSS budget"
    assert shutil.disk_usage(tmp_path).free > size * 5, "large lane needs more scratch disk"
    env = start()
    env.add_user("xetlarge", "xet-test-password")
    owner = env.create_token("xetlarge", "upload")
    api = HfApi(endpoint=env.endpoint, token=owner)
    repo, name = "xetlarge/large", "model.safetensors"
    api.create_repo(repo)

    source = tmp_path / name
    rng = random.Random(622)
    expected = hashlib.sha256()
    with source.open("wb") as f:
        for start_byte in range(0, size, 4 * MIB):
            block = rng.randbytes(min(4 * MIB, size - start_byte))
            f.write(block)
            expected.update(block)
    api.upload_file(repo_id=repo, path_in_repo=name, path_or_fileobj=source)
    assert len(harness.xet_files(env)[0]) > 1
    harness.stop_env(env)
    env = start()

    def sample_rss():
        with open(f"/proc/{env.proc.pid}/status") as status:
            return next(int(line.split()[1]) * 1024 for line in status if line.startswith("VmRSS:"))

    baseline = sample_rss()
    done = Event()
    sample = {"peak": baseline, "count": 0}

    def monitor():
        while not done.wait(0.02):
            sample["peak"] = max(sample["peak"], sample_rss())
            sample["count"] += 1

    monitor_thread = Thread(target=monitor)
    monitor_thread.start()
    try:
        assert "X-Xet-Hash" in head(hf_hub_url(repo, name, endpoint=env.endpoint)).headers
        downloaded = download_native(env, repo, name, False, tmp_path / "large-cache", monkeypatch)
    finally:
        done.set()
        monitor_thread.join()

    assert downloaded.stat().st_size == size
    with downloaded.open("rb") as f:
        assert hashlib.file_digest(f, "sha256").digest() == expected.digest()
    delta = sample["peak"] - baseline
    print(f"native {size} bytes: peak server RSS {sample['peak'] // MIB} MiB; growth {delta // MIB} MiB")
    assert sample["count"] > 0 and delta < 192 * MIB
