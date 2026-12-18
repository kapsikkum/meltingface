"""Session fixtures for the meltingface HF wire-compatibility gate.

This suite is a **mandatory gate**, not an optional smoke test: a missing
server binary, an unbuildable fixture, an empty selection, a skipped required
test or a client line that does not match the requested one all fail the run.
The only tolerated skips are the optional ML tests (marker ``ml``).

Ordering matters: all ``HF_*`` environment variables are set at *module import*
time, i.e. before any test module imports ``huggingface_hub`` (whose constants
module snapshots the environment at import).  The server port is only known at
session start, so tests always pass ``endpoint=`` explicitly to client calls and
the session fixture additionally patches the client's constants for the
``transformers``/``datasets`` code paths that cannot take an endpoint.
"""

from __future__ import annotations

import atexit
import importlib.util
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
atexit.register(shutil.rmtree, _HF_HOME, ignore_errors=True)
for _var in tuple(os.environ):
    if _var.startswith(("HF_", "HUGGINGFACE_", "GIT_", "GITLFS_", "XET_")) or _var in (
        "HUGGING_FACE_HUB_TOKEN", "TRANSFORMERS_CACHE", "NETRC",
    ):
        os.environ.pop(_var)
os.environ.update(
    HOME=str(_HF_HOME),
    XDG_CACHE_HOME=str(_HF_HOME / "cache"),
    XDG_DATA_HOME=str(_HF_HOME / "data"),
    XDG_STATE_HOME=str(_HF_HOME / "state"),
    HF_HOME=str(_HF_HOME),
    HF_HUB_DISABLE_TELEMETRY="1",
    HF_HUB_DISABLE_IMPLICIT_TOKEN="1",
    HF_HUB_ETAG_TIMEOUT="10",
    GIT_CONFIG_GLOBAL=os.devnull,
    GIT_CONFIG_SYSTEM=os.devnull,
    GIT_CONFIG_NOSYSTEM="1",
    GIT_TERMINAL_PROMPT="0",
    XDG_CONFIG_HOME=str(_HF_HOME / "config"),
    NO_PROXY="127.0.0.1,localhost",
    no_proxy="127.0.0.1,localhost",
)

# Set before the client snapshots its environment on import. Legacy legs also
# select LFS explicitly, independent of whether they install hf_xet.
_XET_MODES = ("native", "lfs")
_XET_MODE = os.environ.get("MELT_COMPAT_XET_MODE", "native").strip().lower()
if _XET_MODE not in _XET_MODES:
    raise pytest.UsageError(
        "MELT_COMPAT_XET_MODE must be one of {}, got {!r}".format(
            ", ".join(_XET_MODES), _XET_MODE
        )
    )
if _XET_MODE == "lfs":
    os.environ["HF_HUB_DISABLE_XET"] = "1"

_EXPECT_HUB_MAJOR = os.environ.get("MELT_COMPAT_EXPECT_HUB_MAJOR", "").strip()
if _EXPECT_HUB_MAJOR and _EXPECT_HUB_MAJOR not in ("0", "1", "2"):
    raise pytest.UsageError(
        "MELT_COMPAT_EXPECT_HUB_MAJOR must be 0, 1 or 2, got {!r}".format(
            _EXPECT_HUB_MAJOR
        )
    )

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
    return harness.hub_version() or "not installed"


def pytest_report_header(config: pytest.Config) -> list[str]:
    binary = harness.resolve_binary()
    state = "found" if harness.binary_available() else "MISSING -> gate fails"
    return [
        "melt binary: {} ({})".format(binary, state),
        "huggingface_hub: {} (expected line: {})".format(
            _hub_version(), _EXPECT_HUB_MAJOR or "unconstrained"
        ),
        "xet mode: {} (HF_HUB_DISABLE_XET={})".format(
            _XET_MODE, os.environ.get("HF_HUB_DISABLE_XET", "unset")
        ),
        "HF_HOME: {}".format(os.environ.get("HF_HOME")),
        "MELT_BIN selects the built binary; the gate never builds one itself",
    ]


# --------------------------------------------------------------------------- #
# fail-closed preconditions
# --------------------------------------------------------------------------- #


def pytest_sessionstart(session: pytest.Session) -> None:
    """Fail before collection when the gate cannot be trusted.

    This suite is the mandatory compatibility gate, so an absent binary, an
    unexpected client line or a broken Xet mode is an error, never a skip.
    """
    if not harness.binary_available():
        pytest.exit(harness.missing_binary_reason(), returncode=1)

    major = harness.hub_major()
    if _EXPECT_HUB_MAJOR:
        if major is None:
            pytest.exit(
                "mandatory compat gate: huggingface_hub is not installed; the "
                "{} line was requested".format(_EXPECT_HUB_MAJOR),
                returncode=1,
            )
        if str(major) != _EXPECT_HUB_MAJOR:
            pytest.exit(
                "client line mismatch: requested huggingface_hub {}.x line, "
                "resolved {}. Refusing to run the gate against the wrong "
                "client.".format(_EXPECT_HUB_MAJOR, _hub_version()),
                returncode=1,
            )

    if _XET_MODE == "native" and major == 2:
        # 2.x has no LFS fallback; without hf_xet the upload tests would either
        # skip or exercise the wrong path. Fail instead.
        if importlib.util.find_spec("hf_xet") is None:
            pytest.exit(
                "2.x native-Xet gate requires the hf_xet package (a hard "
                "dependency of huggingface_hub 2.x); it is not installed",
                returncode=1,
            )

    from huggingface_hub import __version__ as imported_version, constants, get_token

    if imported_version != harness.hub_version():
        pytest.exit("client line mismatch: imported version differs from distribution", returncode=1)
    for key in ("HF_HOME", "HF_HUB_CACHE", "HF_XET_CACHE", "HF_ASSETS_CACHE", "HF_TOKEN_PATH"):
        value = getattr(constants, key, None)
        if value is not None and not Path(value).resolve().is_relative_to(_HF_HOME):
            pytest.exit(f"client path {key} escaped the isolated test home", returncode=1)
    if get_token() is not None:
        pytest.exit("client has an unexpected implicit credential", returncode=1)
    if major == 2 and constants.HF_HUB_DISABLE_XET != (_XET_MODE == "lfs"):
        pytest.exit("2.x client did not honor the selected Xet mode", returncode=1)


#: Skips that would hide a regression. ``ml`` tests are optional by design.
_REQUIRED_SKIPS: list[str] = []


def pytest_runtest_logreport(report: pytest.TestReport) -> None:
    if not report.skipped or report.keywords.get("ml"):
        return
    reason = ""
    if isinstance(report.longrepr, tuple) and len(report.longrepr) == 3:
        reason = str(report.longrepr[2])
    else:  # pragma: no cover - pytest always reports the 3-tuple here
        reason = str(report.longrepr)
    _REQUIRED_SKIPS.append("{}: {}".format(report.nodeid, reason))


def pytest_collection_finish(session: pytest.Session) -> None:
    if not session.items:
        pytest.exit(
            "mandatory compat gate collected zero tests; check the -m/-k "
            "selection and that tests/compat still contains test modules",
            returncode=1,
        )


def pytest_collectreport(report: pytest.CollectReport) -> None:
    # A module-level importorskip hides every test in that module; it is not
    # reported by pytest_runtest_logreport.
    if report.skipped and Path(report.nodeid).name != "test_ml.py":
        _REQUIRED_SKIPS.append("{}: {}".format(report.nodeid, report.longrepr))


def pytest_sessionfinish(session: pytest.Session, exitstatus: int) -> None:
    if not _REQUIRED_SKIPS:
        return
    reporter = session.config.pluginmanager.get_plugin("terminalreporter")
    lines = [
        "mandatory compat gate: a required test was skipped",
        *("  " + item for item in _REQUIRED_SKIPS[:25]),
    ]
    if len(_REQUIRED_SKIPS) > 25:
        lines.append("  ... and {} more".format(len(_REQUIRED_SKIPS) - 25))
    text = "\n".join(lines)
    if reporter is not None:
        reporter.write_sep("=", "REQUIRED TEST SKIPPED", red=True)
        reporter.write_line(text)
    else:  # pragma: no cover - terminal reporter is always present
        print(text, file=sys.stderr)
    if session.exitstatus == 0:
        session.exitstatus = 1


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
def melt(request: pytest.FixtureRequest, tmp_path_factory: pytest.TempPathFactory):
    """Build fixtures, start the server, import every fixture repo."""
    if not harness.binary_available():
        pytest.fail(harness.missing_binary_reason(), pytrace=False)

    root = tmp_path_factory.mktemp("melt-compat")
    fixtures_dir = root / "fixtures"
    try:
        metadata = build_all_fixtures(fixtures_dir)
    except FixtureBuildError as exc:
        pytest.fail(
            "mandatory compat gate could not build the git fixtures: {}".format(exc),
            pytrace=False,
        )

    expected_repos = {"acme/tiny-model", "tinygpt", "acme/tiny-data"}
    missing = expected_repos - set(metadata.get("repos", {}))
    if missing:
        pytest.fail(
            "mandatory compat gate is missing fixture repos: {}".format(
                ", ".join(sorted(missing))
            ),
            pytrace=False,
        )
    for repo_id, meta in metadata["repos"].items():
        if not meta.get("revisions") or not meta.get("files"):
            pytest.fail(
                "fixture repo {!r} has no revisions/files; the fixture build is "
                "incomplete".format(repo_id),
                pytrace=False,
            )

    try:
        env = harness.start_env(
            binary=harness.resolve_binary(),
            data_dir=root / "data",
            fixtures_dir=fixtures_dir,
            fixtures=metadata,
        )
    except harness.HarnessError as exc:
        pytest.fail(str(exc), pytrace=False)

    try:
        os.environ["HF_ENDPOINT"] = env.endpoint
        _patch_hub_endpoint(env.endpoint)
        yield env
    finally:
        harness.stop_env(env)
        if request.config.getoption("--melt-keep-artifacts"):
            print(f"compat server data/logs: {root}")
        else:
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


@pytest.fixture(scope="session")
def write_api(melt, admin_token):
    from huggingface_hub import HfApi

    return HfApi(endpoint=melt.endpoint, token=admin_token)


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
        pytest.fail(
            "the documented `melt admin` CLI is required by the write gate: "
            "{}".format(exc),
            pytrace=False,
        )
    melt._admin_tokens["compatadmin"] = token
    return token


@pytest.fixture(scope="session")
def other_token(melt: harness.MeltEnv) -> str:
    """Token of a non-admin second user (private-repo visibility checks, M3)."""
    try:
        melt.add_user("compatother", "compat-password", admin=False)
        token = melt.create_token("compatother", "compat-other", "write")
    except (harness.HarnessError, OSError) as exc:
        pytest.fail(
            "the documented `melt admin` CLI is required by the write gate: "
            "{}".format(exc),
            pytrace=False,
        )
    melt._admin_tokens["compatother"] = token
    return token
