#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

if [[ ! -x ".venv/bin/python" ]]; then
  if command -v uv >/dev/null 2>&1; then
    uv venv .venv --python 3.12
    uv pip install --python .venv/bin/python -e ".[dev]"
  else
    python3 -m venv .venv
    .venv/bin/python -m pip install --upgrade pip
    .venv/bin/python -m pip install -e ".[dev]"
  fi
fi

STATE_ROOT="${HOME}/.sis-kit"
mkdir -p "$STATE_ROOT"

.venv/bin/sis eval --small-file-count 20 --skew-fact-rows 1000
echo "Bootstrap complete. State root: ${STATE_ROOT}"
