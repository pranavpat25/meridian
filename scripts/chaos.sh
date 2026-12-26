#!/usr/bin/env bash
# Kill services mid-load and check that nothing is lost or stored twice.
# Uses its own copy of the stack; see scripts/isolated.sh.
set -eu
cd "$(dirname "$0")/.."
scripts/isolated.sh docker compose up -d --build --wait
CHAOS=1 scripts/isolated.sh .venv/bin/pytest -m chaos -s -v "$@"
