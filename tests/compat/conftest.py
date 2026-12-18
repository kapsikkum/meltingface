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
os.environ["HF_HOME"] = str(_HF_HOME)
os.environ["HF_HUB_DISABLE_TELEMETRY"] = "1"
os.environ["HF_HUB_DISABLE_IMPLICIT_TOKEN"] = "1"
os.environ["HF_HUB_ETAG_TIMEOUT"] = os.environ.get("HF_HUB_ETAG_TIMEOUT", "10")
for _var in ("HF_TOKEN", "HUGGING_FACE_HUB_TOKEN", "HF_ENDPOINT", "HF_HUB_TOKEN"):
    os.environ.pop(_var, None)

#: ``native`` (default): the 2.x client must upload through the Xet CAS; on
#: 0.x/1.x the client is expected to use LFS.  ``lfs``: force the explicit
#: ``HF_HUB_DISABLE_XET=1`` fallback on a 2.x client, replacing the legacy LFS
#: path.  The mode is read before any hub import because the client snapshots
#: ``HF_HUB_DISABLE_XET`` in ``constants``.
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
else:
    os.environ.pop("HF_HUB_DISABLE_XET", None)

_EXPECT_HUB_MAJOR = os.environ.get("MELT_COMPAT_EXPECT_HUB_MAJOR", "").strip()
if _EXPECT_HUB_MAJOR and _EXPECT_HUB_MAJOR not in ("0", "1", "2"):
    raise pytest.UsageError(
        "MELT_COMPAT_EXPECT_HUB_MAJOR must be 0, 1 or 2, got {!r}".format(
            _EXPECT_HUB_MAJOR
        )
    )

atexit.register(shutil.rmtree, _HF_HOME, ignore_errors=True)

# Isolate git for every subprocess the session starts, including the `git
# upload-pack`/`receive-pack` children spawned by `melt serve`. Tests that create
# their own repositories use `harness.git_env()` on top of this.
_GIT_HOME = Path(tempfile.mkdtemp(prefix="melt-compat-git-home-"))
(_GIT_HOME / "git").mkdir()
(_GIT_HOME / "xdg").mkdir()
(_GIT_HOME / "git" / "config").touch()
os.environ["GIT_CONFIG_GLOBAL"] = str(_GIT_HOME / "git" / "config")
os.environ["GIT_CONFIG_SYSTEM"] = os.devnull
os.environ["GIT_CONFIG_NOSYSTEM"] = "1"
os.environ["XDG_CONFIG_HOME"] = str(_GIT_HOME / "xdg")
atexit.register(shutil.rmtree, _GIT_HOME, ignore_errors=True)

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

    if _XET_MODE == "lfs":
        if major != 2:
            pytest.exit(
                "MELT_COMPAT_XET_MODE=lfs only applies to the 2.x client line "
                "(resolved {})".format(_hub_version()),
                returncode=1,
            )
    elif major == 2:
        # 2.x has no LFS fallback; without hf_xet the upload tests would either
        # skip or exercise the wrong path. Fail instead.
        if importlib.util.find_spec("hf_xet") is None:
            pytest.exit(
                "2.x native-Xet gate requires the hf_xet package (a hard "
                "dependency of huggingface_hub 2.x); it is not installed",
                returncode=1,
            )
    elif major == 1 and importlib.util.find_spec("hf_xet") is not None:
        # 1.x picks Xet from `is_xet_available()` too, so an hf_xet install
        # would silently stop the 1.x leg from covering the LFS path.
        pytest.exit(
            "the 1.x LFS gate must not have hf_xet installed; uninstall the "
            "optional extra so the client uses LFS",
            returncode=1,
        )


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
def melt(request: pytest.FixtureRequest, tmp_path_factory: pytest.TempPathFactory) -> harness.MeltEnv:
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
