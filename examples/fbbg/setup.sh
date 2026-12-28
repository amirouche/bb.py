#!/usr/bin/env bash
# setup.sh — set up a working environment for the bb store in this directory.
#
#   - creates ./.venv (a Python virtual environment) if missing
#   - makes sure the bb CLI is version 0.11.0; when it is missing or outdated,
#     installs it with `uv tool`. The PyPI package is `beyondbabel` (it
#     provides the `bb` command); 0.11.0 is not on PyPI yet, so the bb.py
#     checkout this store lives in is the default source.
#   - points BB_DIRECTORY at this directory and runs `bb init`
#
# Usage:
#   ./setup.sh
#   source .venv/bin/activate     # the venv stays active in that shell
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$HERE/../.." && pwd)"   # the bb.py checkout this store lives in
BB_WANT_VERSION="0.11.0"

export BB_DIRECTORY="$HERE"

# --- venv --------------------------------------------------------------------
if [ ! -d "$HERE/.venv" ]; then
  echo "==> creating venv at $HERE/.venv"
  python3 -m venv "$HERE/.venv"
fi
# shellcheck disable=SC1091
source "$HERE/.venv/bin/activate"

# --- bb CLI -------------------------------------------------------------------
bb_version() {
  local bin py
  bin="$(command -v bb 2>/dev/null)" || return 1
  py="$(sed -n '1s/^#!//p' "$bin")"
  [ -x "$py" ] || py="$(command -v python3)"
  "$py" -c 'from importlib.metadata import version; print(version("beyondbabel"))' 2>/dev/null
}

if [ "$(bb_version || true)" != "$BB_WANT_VERSION" ]; then
  if command -v uv >/dev/null 2>&1; then
    # local checkout by default; override with BB_TOOL_SOURCE (path or spec)
    source="${BB_TOOL_SOURCE:-$REPO_ROOT}"
    echo "==> beyondbabel $BB_WANT_VERSION not found; installing with uv tool from $source"
    uv tool install --force "$source"
    export PATH="$HOME/.local/bin:$PATH"
  else
    echo "error: beyondbabel $BB_WANT_VERSION (the package behind the bb command) is unavailable and uv is not installed." >&2
    echo "install uv (https://docs.astral.sh/uv/) or run: uv tool install --force $REPO_ROOT" >&2
    exit 1
  fi
fi
echo "==> using bb $(bb_version) ($(command -v bb))"

# --- the store -----------------------------------------------------------------
bb init

echo
echo "Store ready: $BB_DIRECTORY"
echo "This shell: venv active, BB_DIRECTORY set."
echo "New shell:  cd $HERE && ./setup.sh"
