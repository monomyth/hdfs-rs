#!/usr/bin/env bash
# Select checks for one push.
# Docs, README, and LIMITS only: print a selection of none.
# Otherwise print a shell env (source it) of gates and a nextest filter.
#   selection=precise   coverage intersection plus jevtest static must-runs
#   selection=reach     every test in reached crates, via rdeps(...)
#   selection=all       every PR 16 gate and all() tests (pre-review)
#   selection=harness   journal gates when JournalNode or verify/ changed
#   selection=none
# Keyless. Unsets TypeSafe and AI gateway keys before jevtest.
set -euo pipefail

REPO=""
BASE=""
HEAD=""
MAP_DIR=""
ALL=0
UNCOMMITTED=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    --repo)
      REPO="$2"
      shift 2
      ;;
    --base)
      BASE="$2"
      shift 2
      ;;
    --head)
      HEAD="$2"
      shift 2
      ;;
    --map-dir)
      MAP_DIR="$2"
      shift 2
      ;;
    --all)
      ALL=1
      shift
      ;;
    --uncommitted)
      UNCOMMITTED=1
      shift
      ;;
    -h | --help)
      sed -n '2,12p' "$0" >&2
      exit 0
      ;;
    *)
      echo "unknown argument: $1" >&2
      exit 2
      ;;
  esac
done

REPO="${REPO:-$(cd "$(dirname "$0")/.." && pwd)}"
if [[ -z "$MAP_DIR" && -n "${HDFS_RS_TEST_MAP_DIR:-}" ]]; then
  MAP_DIR="$HDFS_RS_TEST_MAP_DIR"
fi
# cargo-jevtest installs into CARGO_HOME/bin; GitHub-hosted images do not
# put that directory on PATH until a Rust action runs.
export PATH="${CARGO_HOME:-$HOME/.cargo}/bin:${PATH}"
export AFFECTED_REPO="$REPO"
export AFFECTED_BASE="$BASE"
export AFFECTED_HEAD="$HEAD"
export AFFECTED_MAP_DIR="$MAP_DIR"
export AFFECTED_ALL="$ALL"
export AFFECTED_UNCOMMITTED="$UNCOMMITTED"
unset TYPESAFE_API_KEY AI_GATEWAY_API_KEY || true
exec python3 "$(dirname "$0")/affected.py"
