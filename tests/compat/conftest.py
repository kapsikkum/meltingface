"""Session fixtures for the meltingface HF wire-compatibility suite.

Ordering matters: all ``HF_*`` environment variables are set at *module import*
time, i.e. before any test module imports ``huggingface_hub`` (whose constants
module snapshots the environment at import).  The server port is only known at
session start, so tests always pass ``endpoint=`` explicitly to client calls and
the session fixture additionally patches the client's constants for the
``transformers``/``datasets`` code paths that cannot take an endpoint.
"""

from __future__ import annotations

import atexit
import os
import shutil
import sys
import tempfile
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))

# --------------------------------------------------------------------------- #
# client-environment isolation (must run before huggingface_hub is imported)
# --------------------------------------------------------------------------- #

_HF_HOME = Path(tempfile.mkdtemp(prefix="melt-compat-hf-home-"))
os.environ["HF_HOME"] = str(_HF_HOME)
os.environ["HF_HUB_DISABLE_TELEMETRY"] = "1"
os.environ["HF_HUB_DISABLE_IMPLICIT_TOKEN"] = "1"
os.environ["HF_HUB_ETAG_TIMEOUT"] = os.environ.get("HF_HUB_ETAG_TIMEOUT", "10")
# Deliberately *not* set: HF_HUB_DISABLE_XET / HF_HUB_DISABLE_SYMLINKS.
# The server must work for a client that is willing to use Xet.
os.environ.pop("HF_HUB_DISABLE_XET", None)
for _var in ("HF_TOKEN", "HUGGING_FACE_HUB_TOKEN", "HF_ENDPOINT", "HF_HUB_TOKEN"):
    os.environ.pop(_var, None)
atexit.register(shutil.rmtree, _HF_HOME, ignore_errors=True)

import harness  # noqa: E402
from fixtures import FixtureBuildError, build_all_fixtures  # noqa: E402

# --------------------------------------------------------------------------- #
# options / headers
# --------------------------------------------------------------------------- #


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption(
        "--melt-keep-artifacts",
        action="store_true",
        default=False,
        help="keep the temp data dir, server log and HF cache after the session",
    )


def _hub_version() -> str:
    try:
        import huggingface_hub

        return getattr(huggingface_hub, "__version__", "unknown")
    except Exception:  # pragma: no cover
        return "not installed"


def pytest_report_header(config: pytest.Config) -> list[str]:
    binary = harness.resolve_binary()
    state = "found" if harness.binary_available() else "MISSING -> suite will skip"
    return [
        "melt binary: {} ({})".format(binary, state),
        "huggingface_hub: {}".format(_hub_version()),
        "HF_HOME: {}".format(os.environ.get("HF_HOME")),
        "MELT_BIN can override the binary path; run inside `nix develop` for git-lfs",
    ]


def pytest_collection_modifyitems(
    config: pytest.Config, items: list[pytest.Item]
) -> None:
    """Skip everything when the server binary is absent (exit code 0, no errors)."""
    if harness.binary_available():
        return
    marker = pytest.mark.skip(reason=harness.skip_reason())
    for item in items:
        item.add_marker(marker)


# --------------------------------------------------------------------------- #
# hub endpoint patching
# --------------------------------------------------------------------------- #


def _patch_hub_endpoint(endpoint: str) -> None:
    """Point constants-based code paths (transformers/datasets) at the fixture."""
    try:
        from huggingface_hub import constants as hub_constants
    except Exception:  # pragma: no cover
        return
    for attr in ("ENDPOINT", "HF_ENDPOINT"):
        if hasattr(hub_constants, attr):
            setattr(hub_constants, attr, endpoint)
    # 0.x bakes ENDPOINT into these at import time (and `hf_hub_url` only swaps
    # in `endpoint=` when the URL still starts with `constants.ENDPOINT`), so
    # patching ENDPOINT alone leaves downloads and `file_exists` on huggingface.co.
    template = endpoint + "/{repo_id}/resolve/{revision}/{filename}"
    if hasattr(hub_constants, "HUGGINGFACE_CO_URL_TEMPLATE"):
        hub_constants.HUGGINGFACE_CO_URL_TEMPLATE = template
    if hasattr(hub_constants, "HUGGINGFACE_CO_URL_HOME"):
        hub_constants.HUGGINGFACE_CO_URL_HOME = endpoint + "/"
    # Some client versions copy the constant into sibling modules; patch those too.
    for module_name in (
        "huggingface_hub.hf_api",
        "huggingface_hub.file_download",
        "huggingface_hub.hub_mixin",
        "huggingface_hub._commit_api",
    ):
        try:
            module = __import__(module_name, fromlist=["_"])
        except Exception:
            continue
        for attr in ("ENDPOINT", "HF_ENDPOINT"):
            if hasattr(module, attr):
                setattr(module, attr, endpoint)
        if hasattr(module, "HUGGINGFACE_CO_URL_TEMPLATE"):
            module.HUGGINGFACE_CO_URL_TEMPLATE = template


# --------------------------------------------------------------------------- #
# session fixtures
# --------------------------------------------------------------------------- #


@pytest.fixture(scope="session")
def melt(request: pytest.FixtureRequest, tmp_path_factory: pytest.TempPathFactory) -> harness.MeltEnv:
    """Build fixtures, start the server, import every fixture repo."""
    if not harness.binary_available():
        pytest.skip(harness.skip_reason())

    root = tmp_path_factory.mktemp("melt-compat")
    fixtures_dir = root / "fixtures"
    try:
        metadata = build_all_fixtures(fixtures_dir)
    except FixtureBuildError as exc:
        pytest.skip("could not build git fixtures: {}".format(exc))

    try:
        env = harness.start_env(
            binary=harness.resolve_binary(),
            data_dir=root / "data",
            fixtures_dir=fixtures_dir,
            fixtures=metadata,
        )
    except harness.HarnessError as exc:
        pytest.fail(str(exc), pytrace=False)

    os.environ["HF_ENDPOINT"] = env.endpoint
    _patch_hub_endpoint(env.endpoint)

    yield env

    harness.stop_env(env)
    if not request.config.getoption("--melt-keep-artifacts"):
        harness.cleanup_tree(root)


@pytest.fixture(scope="session")
def endpoint(melt: harness.MeltEnv) -> str:
    return melt.endpoint


@pytest.fixture(scope="session")
def fx(melt: harness.MeltEnv) -> dict:
    """Fixture metadata: revisions, refs and per-revision file hashes/sizes."""
    return melt.fixtures


@pytest.fixture(scope="session")
def api(melt: harness.MeltEnv):
    from huggingface_hub import HfApi

    return HfApi(endpoint=melt.endpoint, token=False)


@pytest.fixture
def cache_dir(tmp_path: Path) -> Path:
    """Per-test isolated download cache (keeps cache-hit assertions honest)."""
    path = tmp_path / "hf-cache"
    path.mkdir()
    return path


@pytest.fixture(scope="session")
def admin_token(melt: harness.MeltEnv) -> str:
    """Admin token from the documented `melt admin` CLI contract (M3)."""
    try:
        melt.add_user("compatadmin", "compat-password", admin=True)
        token = melt.create_token("compatadmin", "compat-admin", "write")
    except (harness.HarnessError, OSError) as exc:
        pytest.skip("`melt admin` CLI not usable yet: {}".format(exc))
    melt._admin_tokens["compatadmin"] = token
    return token


@pytest.fixture(scope="session")
def other_token(melt: harness.MeltEnv) -> str:
    """Token of a non-admin second user (private-repo visibility checks, M3)."""
    try:
        melt.add_user("compatother", "compat-password", admin=False)
        token = melt.create_token("compatother", "compat-other", "write")
    except (harness.HarnessError, OSError) as exc:
        pytest.skip("`melt admin` CLI not usable yet: {}".format(exc))
    melt._admin_tokens["compatother"] = token
    return token
