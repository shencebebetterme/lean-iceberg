#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "$0")/.."
if (( $# > 1 )) || [[ $# == 1 && $1 != "--live" ]]; then
    echo 'Usage: scripts/check.sh [--live]' >&2
    exit 2
fi
export LEAN_NUM_THREADS="${LEAN_NUM_THREADS:-4}"
lake --wfail build
lake env lean -DwarningAsError=true tests/Audit.lean
lake env leanchecker --verbose Iceberg Iceberg.Positions Iceberg.Upgrade Iceberg.Equality
python3 -S scripts/test_offline.py -v
python3 -S scripts/test_upgrade.py -v
python3 -S scripts/test_equality.py -v
if [[ ${1:-} == "--live" ]]; then
    "${PYTHON:-.venv/bin/python}" scripts/test_live.py -v
    "${PYTHON:-.venv/bin/python}" scripts/test_upgrade_live.py -v
    "${PYTHON:-.venv/bin/python}" scripts/test_equality_live.py -v
fi
