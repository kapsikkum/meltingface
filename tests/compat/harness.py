"""Server lifecycle + client helpers for the meltingface compat suite.

No Hugging Face imports at module import time: ``conftest`` sets HF env vars
first, then tests import hub symbols through this module.  Everything here is
version-agnostic across ``huggingface_hub`` 0.3x and 1.x.
"""

from __future__ import annotations

import os
import re
import shutil
import socket
import subprocess
import sys
import time
from dataclasses import dataclass, field
from importlib.metadata import PackageNotFoundError, version as dist_version
from pathlib import Path
from typing import Any
from urllib.parse import quote

import requests

# --------------------------------------------------------------------------- #
# binary discovery
# --------------------------------------------------------------------------- #

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_BINARY = REPO_ROOT / "target" / "debug" / "melt"


def resolve_binary() -> Path:
    """MELT_BIN (absolute or repo-root relative) or target/debug/melt."""
    raw = os.environ.get("MELT_BIN") or str(DEFAULT_BINARY)
    path = Path(raw).expanduser()
    if not path.is_absolute():
        path = (REPO_ROOT / path).resolve()
    return path


def binary_available() -> bool:
    binary = resolve_binary()
    return binary.is_file() and os.access(binary, os.X_OK)


def missing_binary_reason() -> str:
    return (
        "mandatory compat gate: the meltingface server binary is missing at {}. "
        "Build it once (`cargo build -p melt` or `nix build .#melt`) and point "
        "MELT_BIN at the executable. This suite fails closed; it never skips "
        "because of a missing binary.".format(resolve_binary())
    )


# --------------------------------------------------------------------------- #
# client identity
# --------------------------------------------------------------------------- #


def hub_version() -> str | None:
    """Installed `huggingface_hub` version, or None when it is absent."""
    try:
        return dist_version("huggingface_hub")
    except PackageNotFoundError:
        return None


def hub_major() -> int | None:
    raw = hub_version()
    if not raw:
        return None
    try:
        return int(raw.split(".", 1)[0])
    except ValueError:  # pragma: no cover - impossible for a released version
        return None


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


# --------------------------------------------------------------------------- #
# errors
# --------------------------------------------------------------------------- #


class HarnessError(RuntimeError):
    """Server could not start, fixture could not be imported, etc."""


# --------------------------------------------------------------------------- #
# session object
# --------------------------------------------------------------------------- #


@dataclass
class MeltEnv:
    binary: Path
    data_dir: Path
    fixtures_dir: Path
    fixtures: dict[str, Any]
    endpoint: str
    port: int
    proc: subprocess.Popen[bytes]
    log_path: Path
    _admin_tokens: dict[str, str] = field(default_factory=dict)

    # -- fixture metadata ---------------------------------------------------

    def repo(self, repo_id: str) -> dict[str, Any]:
        try:
            return self.fixtures["repos"][repo_id]
        except KeyError:  # pragma: no cover - typo guard
            raise KeyError(
                "unknown fixture repo {!r}; known: {}".format(
                    repo_id, sorted(self.fixtures["repos"])
                )
            ) from None

    def revision(self, repo_id: str, rev: str | None = None) -> str:
        meta = self.repo(repo_id)
        name = rev or meta["default_branch"]
        return meta["revisions"][name]

    def files(self, repo_id: str, rev: str | None = None) -> dict[str, dict[str, Any]]:
        meta = self.repo(repo_id)
        name = rev or meta["default_branch"]
        return meta["files"][name]

    def file(self, repo_id: str, path: str, rev: str | None = None) -> dict[str, Any]:
        return self.files(repo_id, rev)[path]

    # -- urls ---------------------------------------------------------------

    def url(self, path: str) -> str:
        return "{}/{}".format(self.endpoint, path.lstrip("/"))

    def resolve_url(self, repo_id: str, rev: str, path: str) -> str:
        """resolve URL for model/dataset/legacy repos (datasets get /datasets/)."""
        repo_type = self.repo(repo_id)["repo_type"]
        prefix = "/datasets" if repo_type == "dataset" else ""
        return self.url(
            "{}/{}/resolve/{}/{}".format(
                prefix, repo_id, quote(rev, safe=""), quote(path, safe="/")
            )
        )

    # -- CLI ----------------------------------------------------------------

    def cli(
        self, *args: str, check: bool = True, timeout: float = 120.0, env: dict | None = None
    ) -> subprocess.CompletedProcess[str]:
        cmd = [str(self.binary), *args]
        run_env = dict(os.environ)
        if env:
            run_env.update(env)
        proc = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=timeout,
            cwd=self.data_dir,
            env=run_env,
        )
        if check and proc.returncode != 0:
            raise HarnessError(
                "`{}` failed (rc={})\nstdout:\n{}\nstderr:\n{}".format(
                    " ".join(cmd), proc.returncode, proc.stdout[-4000:], proc.stderr[-4000:]
                )
            )
        return proc

    def import_repo(self, meta: dict[str, Any]) -> None:
        proc = self.cli(
            "import",
            "--data-dir",
            str(self.data_dir),
            "--type",
            meta["repo_type"],
            "--as",
            meta["id"],
            meta["path"],
            timeout=300.0,
        )
        if proc.returncode != 0:  # pragma: no cover - cli() already raises
            raise HarnessError("import failed for {}".format(meta["id"]))

    def add_user(self, username: str, password: str, admin: bool = True) -> None:
        args = [
            "admin",
            "user",
            "add",
            "--data-dir",
            str(self.data_dir),
            "--username",
            username,
            "--password",
            password,
        ]
        if admin:
            args.append("--admin")
        proc = self.cli(*args, check=False)
        if proc.returncode != 0 and "exist" not in (proc.stdout + proc.stderr).lower():
            raise HarnessError(
                "`melt admin user add` failed (rc={}): {}".format(
                    proc.returncode, (proc.stderr or proc.stdout)[-2000:]
                )
            )

    def create_token(self, username: str, name: str, scope: str = "write") -> str:
        proc = self.cli(
            "admin",
            "token",
            "create",
            "--data-dir",
            str(self.data_dir),
            "--username",
            username,
            "--name",
            name,
            "--scope",
            scope,
            check=False,
        )
        if proc.returncode != 0:
            raise HarnessError(
                "`melt admin token create` failed (rc={}): {}".format(
                    proc.returncode, (proc.stderr or proc.stdout)[-2000:]
                )
            )
        match = re.search(r"melt_[A-Za-z0-9._-]+", proc.stdout)
        if match:
            return match.group(0)
        lines = [line.strip() for line in proc.stdout.splitlines() if line.strip()]
        if not lines:
            raise HarnessError("token create printed nothing on stdout")
        return lines[-1]

    # -- diagnostics ---------------------------------------------------------

    def log_tail(self, lines: int = 60) -> str:
        try:
            text = self.log_path.read_text(encoding="utf-8", errors="replace")
        except OSError:
            return "<no server log>"
        return "\n".join(text.splitlines()[-lines:])

    def alive(self) -> bool:
        return self.proc.poll() is None


# --------------------------------------------------------------------------- #
# start / stop
# --------------------------------------------------------------------------- #


def _wait_ready(endpoint: str, proc: subprocess.Popen[bytes], log_path: Path) -> None:
    deadline = time.monotonic() + float(os.environ.get("MELT_READY_TIMEOUT", "120"))
    url = endpoint + "/healthz"
    last_error = "no attempt"
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            break
        try:
            resp = requests.get(url, timeout=2)
            if resp.status_code == 200:
                return
            last_error = "GET /healthz -> {}".format(resp.status_code)
        except requests.RequestException as exc:
            last_error = "{}: {}".format(type(exc).__name__, exc)
        time.sleep(0.25)
    log_text = ""
    try:
        log_text = "\n".join(
            log_path.read_text(encoding="utf-8", errors="replace").splitlines()[-80:]
        )
    except OSError:
        pass
    raise HarnessError(
        "melt serve did not become ready at {} ({})\n--- server log ---\n{}".format(
            endpoint, last_error, log_text or "<empty>"
        )
    )


def start_env(
    *,
    binary: Path,
    data_dir: Path,
    fixtures_dir: Path,
    fixtures: dict[str, Any],
    port: int | None = None,
    import_repos: bool = True,
) -> MeltEnv:
    data_dir.mkdir(parents=True, exist_ok=True)
    fixtures_dir.mkdir(parents=True, exist_ok=True)
    port = port or free_port()
    endpoint = "http://127.0.0.1:{}".format(port)
    log_path = data_dir.parent / "logs" / "melt-serve.log"
    log_path.parent.mkdir(parents=True, exist_ok=True)

    cmd = [
        str(binary),
        "serve",
        "--data-dir",
        str(data_dir),
        "--listen",
        "127.0.0.1:{}".format(port),
        "--public-url",
        endpoint,
    ]
    with log_path.open("wb") as log_file:
        proc = subprocess.Popen(
            cmd,
            stdout=log_file,
            stderr=subprocess.STDOUT,
            cwd=str(data_dir),
            # Do not enable request traces: LFS action URLs are signed.
            env={**os.environ, "NO_COLOR": "1", "RUST_LOG": "info"},
        )
    try:
        _wait_ready(endpoint, proc, log_path)
    except HarnessError:
        stop_proc(proc)
        raise

    env = MeltEnv(
        binary=binary,
        data_dir=data_dir,
        fixtures_dir=fixtures_dir,
        fixtures=fixtures,
        endpoint=endpoint,
        port=port,
        proc=proc,
        log_path=log_path,
    )
    try:
        if import_repos:
            for repo_id in sorted(fixtures["repos"]):
                env.import_repo(fixtures["repos"][repo_id])
    except BaseException:
        stop_proc(proc)
        raise
    return env


def stop_proc(proc: subprocess.Popen[bytes], timeout: float = 30.0) -> None:
    if proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:  # pragma: no cover
        proc.kill()
        proc.wait(timeout=timeout)


def cleanup_tree(path: Path) -> None:
    shutil.rmtree(path, ignore_errors=True)


def xet_files(env: MeltEnv) -> tuple[set[Path], set[Path]]:
    """Server CAS receipts: footered xorbs (.xorb) and raw shards (no suffix)."""
    root = env.data_dir / "xet" / "repos"
    return (
        {p for p in root.glob("*/xorbs/*/*/*.xorb") if p.is_file()},
        {p for p in root.glob("*/shards/*/*/*") if p.is_file() and len(p.name) == 64},
    )


def assert_upload_transport(env: MeltEnv, before: tuple[set[Path], set[Path]]) -> None:
    after = xet_files(env)
    native = os.environ.get("MELT_COMPAT_XET_MODE", "native") == "native" and hub_major() == 2
    if native:
        xorbs, shards = (new - old for old, new in zip(before, after))
        assert xorbs, "native Xet upload stored no xorbs"
        assert shards, "native Xet upload stored no shards"
        print(f"native Xet evidence: {len(xorbs)} new xorb(s), {len(shards)} new shard(s)")
    else:
        assert after == before, "LFS upload unexpectedly wrote to the native Xet store"
        print("LFS evidence: no new xorbs or shards")


# --------------------------------------------------------------------------- #
# git helpers (isolated from the caller's global/system git config)
# --------------------------------------------------------------------------- #

#: `git lfs install` equivalent injected per process, so tests never depend on
#: (or modify) the runner's git configuration.
LFS_FILTER_CONFIG = (
    ("filter.lfs.clean", "git-lfs clean -- %f"),
    ("filter.lfs.smudge", "git-lfs smudge -- %f"),
    ("filter.lfs.process", "git-lfs filter-process"),
    ("filter.lfs.required", "true"),
)


def git_env(config: tuple[tuple[str, str], ...] = ()) -> dict[str, str]:
    """Environment for every test-created git process.

    Ignores the runner's global/system config, disables credential prompts and
    asks git-lfs not to inherit a smudge setting from the outer shell.
    """
    env = dict(os.environ)
    config = LFS_FILTER_CONFIG + config
    env.update(
        {
            "GIT_TERMINAL_PROMPT": "0",
            "GIT_ASKPASS": "true",
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_CONFIG_GLOBAL": os.devnull,
            "GIT_LFS_SKIP_SMUDGE": "",
            "GIT_CONFIG_COUNT": str(len(config)),
        }
    )
    for index, (key, value) in enumerate(config):
        env["GIT_CONFIG_KEY_{}".format(index)] = key
        env["GIT_CONFIG_VALUE_{}".format(index)] = value
    return env


def git(
    cwd: Path,
    *args: str,
    env: dict[str, str] | None = None,
    check: bool = True,
    timeout: float = 300.0,
    redact: tuple[str, ...] = (),
) -> subprocess.CompletedProcess[str]:
    proc = subprocess.run(
        ["git", *args],
        cwd=str(cwd),
        capture_output=True,
        text=True,
        env=env or git_env(),
        timeout=timeout,
    )
    if check and proc.returncode != 0:
        stdout, stderr = proc.stdout, proc.stderr
        for secret in redact:
            stdout = stdout.replace(secret, "[redacted]")
            stderr = stderr.replace(secret, "[redacted]")
        raise HarnessError(
            "git {} failed (rc={})\nstdout: {}\nstderr: {}".format(
                " ".join(args), proc.returncode, stdout[-2000:], stderr[-4000:]
            )
        )
    return proc


# --------------------------------------------------------------------------- #
# hub-client helpers (version agnostic)
# --------------------------------------------------------------------------- #


def hub_errors() -> dict[str, type[BaseException]]:
    """Import the error classes the active client version exposes."""
    names = (
        "EntryNotFoundError",
        "RepositoryNotFoundError",
        "RevisionNotFoundError",
        "HfHubHTTPError",
        "LocalEntryNotFoundError",
    )
    found: dict[str, type[BaseException]] = {}
    try:
        from huggingface_hub import errors as _errors  # type: ignore[attr-defined]
    except Exception:  # pragma: no cover - very old clients
        _errors = None
    try:
        from huggingface_hub import utils as _utils  # type: ignore[attr-defined]
    except Exception:  # pragma: no cover
        _utils = None
    for name in names:
        for mod in (_errors, _utils):
            if mod is not None and hasattr(mod, name):
                found[name] = getattr(mod, name)
                break
    return found


def lfs_info(sibling: Any) -> tuple[str, int] | None:
    """(sha256, size) of an LFS sibling entry, or None for regular files."""
    lfs = getattr(sibling, "lfs", None)
    if lfs is None:
        return None
    if isinstance(lfs, dict):
        sha, size = lfs.get("sha256"), lfs.get("size")
    else:
        sha, size = getattr(lfs, "sha256", None), getattr(lfs, "size", None)
    if sha is None or size is None:
        return None
    return str(sha), int(size)


def sibling_name(sibling: Any) -> str:
    return str(getattr(sibling, "rfilename", getattr(sibling, "path", "")))


def item_path(item: Any) -> str:
    return str(getattr(item, "path", ""))


def is_folder(item: Any) -> bool:
    """RepoFolder (0.3x/1.x) vs RepoFile without importing either class."""
    if type(item).__name__ == "RepoFolder":
        return True
    return hasattr(item, "tree_id") and not hasattr(item, "size")


def item_size(item: Any) -> int | None:
    size = getattr(item, "size", None)
    return None if size is None else int(size)


def unquote_etag(value: str | None) -> str | None:
    if value is None:
        return None
    value = value.strip()
    if value.startswith("W/"):
        value = value[2:]
    return value.strip('"')


def header_names(resp: requests.Response) -> set[str]:
    return {name.lower() for name in resp.headers}


def download(
    env: MeltEnv,
    repo_id: str,
    filename: str,
    *,
    revision: str | None = None,
    repo_type: str | None = None,
    cache_dir: str | Path | None = None,
    local_files_only: bool = False,
    **kwargs: Any,
) -> str:
    """``hf_hub_download`` pinned to the fixture server, no implicit auth."""
    from huggingface_hub import hf_hub_download

    params: dict[str, Any] = {
        "repo_id": repo_id,
        "filename": filename,
        "endpoint": env.endpoint,
        "token": False,
        "local_files_only": local_files_only,
    }
    for key, value in (
        ("revision", revision),
        ("repo_type", repo_type),
        ("cache_dir", cache_dir),
    ):
        if value is not None:
            params[key] = value
    params.update(kwargs)
    return hf_hub_download(**params)


def snapshot(
    env: MeltEnv,
    repo_id: str,
    *,
    revision: str | None = None,
    repo_type: str | None = None,
    cache_dir: str | Path | None = None,
    local_dir: str | Path | None = None,
    local_files_only: bool = False,
    **kwargs: Any,
) -> str:
    """``snapshot_download`` pinned to the fixture server."""
    from huggingface_hub import snapshot_download

    params: dict[str, Any] = {
        "repo_id": repo_id,
        "endpoint": env.endpoint,
        "token": False,
        "local_files_only": local_files_only,
    }
    for key, value in (
        ("revision", revision),
        ("repo_type", repo_type),
        ("cache_dir", cache_dir),
        ("local_dir", local_dir),
    ):
        if value is not None:
            params[key] = value
    params.update(kwargs)
    return snapshot_download(**params)


def stop_env(env: MeltEnv) -> None:
    stop_proc(env.proc)


# --------------------------------------------------------------------------- #
# tiny utility used by build script / fixtures
# --------------------------------------------------------------------------- #


def eprint(*args: Any) -> None:  # pragma: no cover
    print(*args, file=sys.stderr)
