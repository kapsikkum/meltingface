#!/usr/bin/env bash
set -euo pipefail

sqlite_installed() {
  dpkg-query -W -f='${Status}\n' libsqlite3-0 2>/dev/null | grep -qx 'install ok installed'
}

# Hosted runners may already have everything. Avoid making each matrix leg
# depend on an apt mirror when the required runtime is already available.
if ! git lfs version >/dev/null 2>&1 || ! sqlite_installed; then
  sudo apt-get -o Acquire::Retries=3 -o APT::Update::Error-Mode=any update -qq
  sudo apt-get -o Acquire::Retries=3 install -y --no-install-recommends git-lfs libsqlite3-0
fi

git lfs version
sqlite_installed
