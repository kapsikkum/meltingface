#!/usr/bin/env python3
"""Build the compat fixture git repositories standalone.

Usage:
    python build_fixtures.py OUTDIR

Writes ``OUTDIR/<repo>/`` working repos (with real ``.git/lfs/objects``) and
``OUTDIR/fixtures.json`` metadata. Prints a one-line summary per repo.

Requires ``git`` and ``git-lfs`` on PATH: run inside the repo devshell, e.g.
``nix develop -c python3 tests/compat/build_fixtures.py /tmp/melt-fixtures``.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from fixtures import FixtureBuildError, build_all_fixtures  # noqa: E402


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        print(__doc__)
        return 2
    outdir = Path(argv[1]).resolve()
    try:
        meta = build_all_fixtures(outdir)
    except FixtureBuildError as exc:
        print("fixture build failed: {}".format(exc), file=sys.stderr)
        return 1

    for repo_id, repo in meta["repos"].items():
        files = repo["files"][repo["default_branch"]]
        lfs = sum(1 for f in files.values() if f["lfs"])
        print(
            "{:<18} {:<8} files={} lfs={} main={} tags={} branches={}".format(
                repo_id,
                repo["repo_type"],
                len(files),
                lfs,
                repo["revisions"][repo["default_branch"]][:12],
                ",".join(repo["refs"]["tags"]) or "-",
                ",".join(repo["refs"]["branches"]),
            )
        )
    print("metadata: {}".format(outdir / "fixtures.json"))
    print(json.dumps({"built": sorted(meta["repos"])}, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
